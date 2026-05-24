"""UOW 03 egress-path verification (Task 3.3 / Task 3.5 circle).

Exercises the gateway egress worker and the integrations result publisher with
in-memory fakes so no live Redis/Postgres is required. Uses ``asyncio.run``
directly to avoid a pytest-asyncio dependency, matching the existing suite.
"""

import asyncio
from typing import Any

from services.gateway.egress import EgressWorker
from services.integrations.main import _process
from shared.tools_base import ExecutionRequest


class FakeStatusStore:
    """Dict-backed stand-in for the Redis status store."""

    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}

    async def initialize(self, trace_id: str, **fields: Any) -> None:
        self.records[trace_id] = {"trace_id": trace_id, **fields}

    async def update(self, trace_id: str, **fields: Any) -> None:
        self.records.setdefault(trace_id, {"trace_id": trace_id})
        self.records[trace_id].update(fields)

    async def get(self, trace_id: str) -> dict[str, Any] | None:
        return self.records.get(trace_id)


class FakeResponse:
    def __init__(self, status_code: int = 200) -> None:
        self.status_code = status_code


class FakeHTTP:
    """Captures webhook POSTs instead of making network calls."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def post(self, url: str, json: dict[str, Any]) -> FakeResponse:
        self.calls.append((url, json))
        return FakeResponse(200)


class FakeBroker:
    """Captures published events keyed by stream."""

    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        self.published.append((stream, payload))
        return f"{stream}-{len(self.published)}"


def _worker(status: FakeStatusStore, http: FakeHTTP) -> EgressWorker:
    return EgressWorker(broker=None, status_store=status, db=None, http=http)


def test_allow_verdict_moves_to_executing() -> None:
    status = FakeStatusStore()
    http = FakeHTTP()
    asyncio.run(status.initialize("t1", state="RECEIVED", callback_url=None))
    worker = _worker(status, http)

    asyncio.run(worker._handle_verdict({"trace_id": "t1", "effect": "ALLOW"}))

    assert status.records["t1"]["state"] == "EXECUTING_TOOL"
    assert http.calls == []  # not terminal; no webhook yet


def test_deny_verdict_is_terminal_and_fires_webhook() -> None:
    status = FakeStatusStore()
    http = FakeHTTP()
    asyncio.run(
        status.initialize("t2", state="RECEIVED", callback_url="https://cb.example/hook")
    )
    worker = _worker(status, http)

    asyncio.run(
        worker._handle_verdict(
            {"trace_id": "t2", "effect": "DENY", "reason": "blocked"}
        )
    )

    rec = status.records["t2"]
    assert rec["state"] == "FAILED"
    assert "denied by policy" in rec["error"]
    assert len(http.calls) == 1
    assert http.calls[0][0] == "https://cb.example/hook"


def test_result_completes_and_dispatches_webhook() -> None:
    status = FakeStatusStore()
    http = FakeHTTP()
    asyncio.run(
        status.initialize("t3", state="EXECUTING_TOOL", callback_url="https://cb/x")
    )
    worker = _worker(status, http)

    asyncio.run(
        worker._handle_result(
            {"trace_id": "t3", "status": "SUCCESS", "output": {"echo": {"id": 1}}}
        )
    )

    rec = status.records["t3"]
    assert rec["state"] == "COMPLETED"
    assert rec["result"] == {"echo": {"id": 1}}
    assert len(http.calls) == 1
    assert http.calls[0][1]["state"] == "COMPLETED"


def test_result_error_marks_failed() -> None:
    status = FakeStatusStore()
    http = FakeHTTP()
    asyncio.run(status.initialize("t4", state="EXECUTING_TOOL", callback_url=None))
    worker = _worker(status, http)

    asyncio.run(
        worker._handle_result(
            {"trace_id": "t4", "status": "ERROR", "error": "boom"}
        )
    )

    rec = status.records["t4"]
    assert rec["state"] == "FAILED"
    assert rec["error"] == "boom"
    assert http.calls == []  # no callback configured


def test_integrations_publishes_result_with_trace_id() -> None:
    broker = FakeBroker()
    req = ExecutionRequest(
        agent_id="agent-1", tool_name="get_user", arguments={"id": "9"}, trace_id="t5"
    )

    asyncio.run(_process(broker, req.model_dump(mode="json")))

    assert len(broker.published) == 1
    stream, event = broker.published[0]
    assert stream.endswith("results")
    assert event["trace_id"] == "t5"
    assert event["status"] == "SUCCESS"
    assert event["output"]["echo"] == {"id": "9"}


def test_full_async_circle() -> None:
    """RECEIVED -> ALLOW -> tool result -> COMPLETED, end to end."""
    status = FakeStatusStore()
    http = FakeHTTP()
    broker = FakeBroker()
    worker = _worker(status, http)

    # Ingress seeds RECEIVED.
    asyncio.run(
        status.initialize("t6", state="RECEIVED", callback_url="https://cb/done")
    )
    # Policy ALLOW verdict observed by egress.
    asyncio.run(worker._handle_verdict({"trace_id": "t6", "effect": "ALLOW"}))
    assert status.records["t6"]["state"] == "EXECUTING_TOOL"

    # Integrations executes and publishes a result.
    req = ExecutionRequest(
        agent_id="agent-1", tool_name="get_user", arguments={"id": "1"}, trace_id="t6"
    )
    asyncio.run(_process(broker, req.model_dump(mode="json")))
    _stream, result_event = broker.published[0]

    # Egress observes the result and finalizes the request.
    asyncio.run(worker._handle_result(result_event))
    assert status.records["t6"]["state"] == "COMPLETED"
    assert http.calls[-1][1]["state"] == "COMPLETED"
