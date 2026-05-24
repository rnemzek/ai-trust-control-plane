# State Machine for requests
"""Request lifecycle state machine and the data contracts that flow through it."""

from datetime import datetime
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


class RequestState(str, Enum):
    """Discrete states an agent request transitions through.

    The flow is: RECEIVED -> POLICY_CHECKING -> (AWAITING_APPROVAL) ->
    EXECUTING_TOOL -> COMPLETED. Terminal failure states are FAILED and
    EXPIRED.
    """

    RECEIVED = "RECEIVED"
    POLICY_CHECKING = "POLICY_CHECKING"
    AWAITING_APPROVAL = "AWAITING_APPROVAL"
    EXECUTING_TOOL = "EXECUTING_TOOL"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


# Allowed transitions enforced by the lifecycle layer.
TERMINAL_STATES: frozenset[RequestState] = frozenset(
    {RequestState.COMPLETED, RequestState.FAILED, RequestState.EXPIRED}
)

ALLOWED_TRANSITIONS: dict[RequestState, frozenset[RequestState]] = {
    RequestState.RECEIVED: frozenset(
        {RequestState.POLICY_CHECKING, RequestState.FAILED}
    ),
    RequestState.POLICY_CHECKING: frozenset(
        {
            RequestState.AWAITING_APPROVAL,
            RequestState.EXECUTING_TOOL,
            RequestState.FAILED,
        }
    ),
    RequestState.AWAITING_APPROVAL: frozenset(
        {RequestState.EXECUTING_TOOL, RequestState.FAILED, RequestState.EXPIRED}
    ),
    RequestState.EXECUTING_TOOL: frozenset(
        {RequestState.COMPLETED, RequestState.FAILED}
    ),
    RequestState.COMPLETED: frozenset(),
    RequestState.FAILED: frozenset(),
    RequestState.EXPIRED: frozenset(),
}


def can_transition(current: RequestState, target: RequestState) -> bool:
    """Return whether moving from ``current`` to ``target`` is permitted."""
    return target in ALLOWED_TRANSITIONS.get(current, frozenset())


class ApprovalDecision(str, Enum):
    """Out-of-band human decision for a request awaiting approval."""

    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


class AgentRequest(BaseModel):
    """Incoming request from an agent to invoke a tool."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID = Field(default_factory=uuid4)
    agent_id: UUID
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=datetime.utcnow)


class HumanApproval(BaseModel):
    """Out-of-band approval or rejection submitted by a human reviewer."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    decision: ApprovalDecision
    reviewer: str
    reason: str | None = None
    decided_at: datetime = Field(default_factory=datetime.utcnow)


class SystemResponse(BaseModel):
    """Structured response returned to the caller for a given transaction."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    state: RequestState
    result: dict[str, Any] | None = None
    error: str | None = None
    updated_at: datetime = Field(default_factory=datetime.utcnow)
