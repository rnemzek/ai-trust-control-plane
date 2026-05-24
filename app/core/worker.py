# Asynchronous execution & verification worker
"""Asynchronous execution worker.

Drives an authorized :class:`ExecutionRequest` through the request lifecycle:
policy evaluation -> (human approval) -> tool execution -> ledger update. Every
state transition is appended to an :class:`AuditLedger` and emitted as a flat
JSON log line, and execution metrics (duration, status) are captured.

The ledger interface is deliberately decoupled from the database layer: the
default :class:`InMemoryAuditLedger` keeps the worker testable without Postgres,
while a real repository can implement the same async ``record`` contract.
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.core.lifecycle import (
    ApprovalDecision,
    HumanApproval,
    RequestState,
    SystemResponse,
    can_transition,
)
from app.core.policy import PolicyEffect, PolicyEngine, default_engine
from app.core.tools_base import (
    BaseToolProvider,
    ExecutionRequest,
    ExecutionStatus,
)
from app.logging_utils import log_transition

logger = logging.getLogger(__name__)


class AuditEvent(BaseModel):
    """A single append-only audit-ledger record."""

    model_config = ConfigDict(extra="forbid")

    event_type: str
    transaction_id: UUID
    agent_id: UUID | None = None
    from_state: RequestState | None = None
    to_state: RequestState | None = None
    payload_metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=datetime.utcnow)


class AuditLedger(ABC):
    """Append-only sink for lifecycle and execution audit events."""

    @abstractmethod
    async def record(self, event: AuditEvent) -> None:
        """Persist a single audit event."""
        raise NotImplementedError


class InMemoryAuditLedger(AuditLedger):
    """In-process audit ledger; used for tests and local runs."""

    def __init__(self) -> None:
        self.events: list[AuditEvent] = []

    async def record(self, event: AuditEvent) -> None:
        self.events.append(event)


class ExecutionWorker:
    """Processes authorized requests through the full lifecycle pipeline."""

    def __init__(
        self,
        provider: BaseToolProvider,
        policy_engine: PolicyEngine | None = None,
        ledger: AuditLedger | None = None,
    ) -> None:
        self._provider = provider
        self._policy = policy_engine or default_engine
        self._ledger = ledger or InMemoryAuditLedger()

    @property
    def ledger(self) -> AuditLedger:
        return self._ledger

    async def _transition(
        self,
        transaction_id: UUID,
        agent_id: UUID,
        from_state: RequestState,
        to_state: RequestState,
        **metadata: Any,
    ) -> RequestState:
        """Validate, log, and audit a single lifecycle state transition."""
        if not can_transition(from_state, to_state):
            raise ValueError(
                f"illegal transition {from_state.value} -> {to_state.value}"
            )
        log_transition(logger, transaction_id, from_state, to_state, **metadata)
        await self._ledger.record(
            AuditEvent(
                event_type="state_transition",
                transaction_id=transaction_id,
                agent_id=agent_id,
                from_state=from_state,
                to_state=to_state,
                payload_metadata=metadata,
            )
        )
        return to_state

    def submit(
        self,
        request: ExecutionRequest,
        approval: HumanApproval | None = None,
    ) -> "asyncio.Task[SystemResponse]":
        """Schedule :meth:`process` on the running event loop as a background task."""
        return asyncio.create_task(self.process(request, approval))

    async def process(
        self,
        request: ExecutionRequest,
        approval: HumanApproval | None = None,
    ) -> SystemResponse:
        """Run the request through policy, approval, and execution stages."""
        state = RequestState.RECEIVED
        await self._ledger.record(
            AuditEvent(
                event_type="request_received",
                transaction_id=request.transaction_id,
                agent_id=request.agent_id,
                to_state=state,
                payload_metadata={"tool_name": request.tool_name},
            )
        )

        # --- Policy evaluation ------------------------------------------------
        state = await self._transition(
            request.transaction_id,
            request.agent_id,
            state,
            RequestState.POLICY_CHECKING,
        )
        decision = self._policy.evaluate(request)

        if decision.effect is PolicyEffect.DENY:
            state = await self._transition(
                request.transaction_id,
                request.agent_id,
                state,
                RequestState.FAILED,
                reason=decision.reason,
                matched_rule=decision.matched_rule,
            )
            return SystemResponse(
                transaction_id=request.transaction_id,
                state=state,
                error=f"denied by policy: {decision.reason}",
            )

        # --- Human-in-the-loop gate ------------------------------------------
        if decision.effect is PolicyEffect.REQUIRE_APPROVAL:
            if approval is None:
                state = await self._transition(
                    request.transaction_id,
                    request.agent_id,
                    state,
                    RequestState.AWAITING_APPROVAL,
                    reason=decision.reason,
                    matched_rule=decision.matched_rule,
                )
                return SystemResponse(
                    transaction_id=request.transaction_id,
                    state=state,
                )

            state = await self._transition(
                request.transaction_id,
                request.agent_id,
                state,
                RequestState.AWAITING_APPROVAL,
                reason=decision.reason,
                matched_rule=decision.matched_rule,
            )
            if approval.decision is ApprovalDecision.REJECTED:
                state = await self._transition(
                    request.transaction_id,
                    request.agent_id,
                    state,
                    RequestState.FAILED,
                    reviewer=approval.reviewer,
                    decision=approval.decision.value,
                )
                return SystemResponse(
                    transaction_id=request.transaction_id,
                    state=state,
                    error="rejected by reviewer",
                )

            state = await self._transition(
                request.transaction_id,
                request.agent_id,
                state,
                RequestState.EXECUTING_TOOL,
                reviewer=approval.reviewer,
                decision=approval.decision.value,
            )
        else:
            # ALLOW: proceed straight to execution.
            state = await self._transition(
                request.transaction_id,
                request.agent_id,
                state,
                RequestState.EXECUTING_TOOL,
                matched_rule=decision.matched_rule,
            )

        # --- Tool execution ---------------------------------------------------
        result = await self._provider.execute(request)
        await self._ledger.record(
            AuditEvent(
                event_type="tool_executed",
                transaction_id=request.transaction_id,
                agent_id=request.agent_id,
                payload_metadata={
                    "tool_name": request.tool_name,
                    "status": result.status.value,
                    "provider": result.provider,
                    "duration_ms": result.duration_ms,
                },
            )
        )

        if result.status is ExecutionStatus.SUCCESS:
            state = await self._transition(
                request.transaction_id,
                request.agent_id,
                state,
                RequestState.COMPLETED,
                duration_ms=result.duration_ms,
            )
            return SystemResponse(
                transaction_id=request.transaction_id,
                state=state,
                result=result.output,
            )

        state = await self._transition(
            request.transaction_id,
            request.agent_id,
            state,
            RequestState.FAILED,
            error=result.error,
            duration_ms=result.duration_ms,
        )
        return SystemResponse(
            transaction_id=request.transaction_id,
            state=state,
            error=result.error,
        )
