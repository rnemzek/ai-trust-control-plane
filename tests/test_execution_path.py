"""Mock execution-path verification for the UOW 02 policy + worker pipeline.

Uses ``asyncio.run`` directly so the suite does not depend on the
pytest-asyncio plugin. A fake provider stands in for any concrete adapter.
"""

import asyncio
from uuid import uuid4

from app.core.lifecycle import (
    ApprovalDecision,
    HumanApproval,
    RequestState,
)
from app.core.policy import PolicyEffect, PolicyEngine, PolicyRule
from app.core.tools_base import (
    BaseToolProvider,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    ToolDefinition,
)
from app.core.worker import ExecutionWorker, InMemoryAuditLedger


class FakeToolProvider(BaseToolProvider):
    """Deterministic in-memory provider for exercising the worker."""

    provider_name = "fake"

    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail
        self.calls: list[ExecutionRequest] = []

    async def list_tools(self) -> list[ToolDefinition]:
        return [ToolDefinition(name="get_user", provider=self.provider_name)]

    async def get_tool(self, tool_name: str) -> ToolDefinition | None:
        return ToolDefinition(name=tool_name, provider=self.provider_name)

    async def execute(self, request: ExecutionRequest) -> ExecutionResult:
        self.calls.append(request)
        if self._fail:
            return ExecutionResult(
                transaction_id=request.transaction_id,
                tool_name=request.tool_name,
                status=ExecutionStatus.ERROR,
                error="boom",
                provider=self.provider_name,
                duration_ms=1.0,
            )
        return ExecutionResult(
            transaction_id=request.transaction_id,
            tool_name=request.tool_name,
            status=ExecutionStatus.SUCCESS,
            output={"echo": request.arguments},
            provider=self.provider_name,
            duration_ms=1.0,
        )


def _request(tool_name: str, **arguments) -> ExecutionRequest:
    return ExecutionRequest(agent_id=uuid4(), tool_name=tool_name, arguments=arguments)


def test_allow_path_executes_and_completes() -> None:
    provider = FakeToolProvider()
    worker = ExecutionWorker(provider=provider, ledger=InMemoryAuditLedger())
    req = _request("get_user", id="123")

    resp = asyncio.run(worker.process(req))

    assert resp.state is RequestState.COMPLETED
    assert resp.result == {"echo": {"id": "123"}}
    assert len(provider.calls) == 1


def test_deny_path_blocks_execution() -> None:
    provider = FakeToolProvider()
    worker = ExecutionWorker(provider=provider, ledger=InMemoryAuditLedger())
    req = _request("delete_account", id="123")

    resp = asyncio.run(worker.process(req))

    assert resp.state is RequestState.FAILED
    assert "denied by policy" in (resp.error or "")
    assert provider.calls == []


def test_require_approval_pauses_without_decision() -> None:
    provider = FakeToolProvider()
    worker = ExecutionWorker(provider=provider, ledger=InMemoryAuditLedger())
    req = _request("create_invoice", amount=10)

    resp = asyncio.run(worker.process(req))

    assert resp.state is RequestState.AWAITING_APPROVAL
    assert provider.calls == []


def test_require_approval_executes_when_approved() -> None:
    provider = FakeToolProvider()
    worker = ExecutionWorker(provider=provider, ledger=InMemoryAuditLedger())
    req = _request("create_invoice", amount=10)
    approval = HumanApproval(
        transaction_id=req.transaction_id,
        decision=ApprovalDecision.APPROVED,
        reviewer="ops@example.com",
    )

    resp = asyncio.run(worker.process(req, approval))

    assert resp.state is RequestState.COMPLETED
    assert len(provider.calls) == 1


def test_require_approval_fails_when_rejected() -> None:
    provider = FakeToolProvider()
    worker = ExecutionWorker(provider=provider, ledger=InMemoryAuditLedger())
    req = _request("create_invoice", amount=10)
    approval = HumanApproval(
        transaction_id=req.transaction_id,
        decision=ApprovalDecision.REJECTED,
        reviewer="ops@example.com",
    )

    resp = asyncio.run(worker.process(req, approval))

    assert resp.state is RequestState.FAILED
    assert provider.calls == []


def test_execution_failure_marks_failed() -> None:
    provider = FakeToolProvider(fail=True)
    worker = ExecutionWorker(provider=provider, ledger=InMemoryAuditLedger())
    req = _request("get_user", id="1")

    resp = asyncio.run(worker.process(req))

    assert resp.state is RequestState.FAILED
    assert resp.error == "boom"


def test_custom_policy_engine_allows_specific_tool() -> None:
    provider = FakeToolProvider()
    engine = PolicyEngine(
        rules=(
            PolicyRule(
                name="allow-create-invoice",
                effect=PolicyEffect.ALLOW,
                tool_names=frozenset({"create_invoice"}),
            ),
        ),
        default_effect=PolicyEffect.DENY,
    )
    worker = ExecutionWorker(provider=provider, policy_engine=engine)
    req = _request("create_invoice", amount=10)

    resp = asyncio.run(worker.process(req))

    assert resp.state is RequestState.COMPLETED


def test_ledger_records_transitions() -> None:
    provider = FakeToolProvider()
    ledger = InMemoryAuditLedger()
    worker = ExecutionWorker(provider=provider, ledger=ledger)
    req = _request("get_user", id="1")

    asyncio.run(worker.process(req))

    event_types = [e.event_type for e in ledger.events]
    assert "request_received" in event_types
    assert "tool_executed" in event_types
    assert any(e.to_state is RequestState.COMPLETED for e in ledger.events)
