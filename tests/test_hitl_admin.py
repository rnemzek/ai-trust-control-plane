"""UOW 04 admin-surface verification (Task 4.2 / 4.4).

Exercises the HITL approval decision path and the metrics aggregation with
in-memory fakes — no live Redis/Postgres required, matching the existing suite's
``asyncio.run`` style.
"""

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from services.gateway import shell
from services.gateway.routers import admin
from shared.config import settings


class FakeStatusStore:
    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}

    async def get(self, trace_id: str) -> dict[str, Any] | None:
        return self.records.get(trace_id)

    async def update(self, trace_id: str, **fields: Any) -> None:
        self.records.setdefault(trace_id, {"trace_id": trace_id}).update(fields)

    async def list_records(
        self, *, state: str | None = None, limit: int = 1000
    ) -> list[dict[str, Any]]:
        out = [
            r
            for r in self.records.values()
            if state is None or r.get("state") == state
        ]
        return out[:limit]


class FakeBroker:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        self.published.append((stream, payload))
        return f"{stream}-{len(self.published)}"


def _request(store: FakeStatusStore, broker: FakeBroker) -> SimpleNamespace:
    state = SimpleNamespace(status_store=store, broker=broker)
    return SimpleNamespace(app=SimpleNamespace(state=state))


def test_approve_releases_execution_and_advances_state() -> None:
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records["t1"] = {
        "trace_id": "t1",
        "state": admin.AWAITING,
        "agent_id": "agent-1",
        "tool_name": "send_email",
        "arguments": {"to": "x@y.z", "body": "hi"},
        "created_at": "1.0",
    }
    req = _request(store, broker)

    result = asyncio.run(
        admin.decide_approval("t1", admin.ApprovalDecision(decision="ALLOW"), req)
    )

    assert result["decision"] == "ALLOW"
    streams = [s for s, _ in broker.published]
    assert settings.execute_stream in streams  # held action released onto bus
    # ALLOW is not routed through the verdict stream (avoids a state-regression
    # race with the tool result); it advances status directly.
    assert settings.verdict_stream not in streams
    exec_req = next(p for s, p in broker.published if s == settings.execute_stream)
    assert exec_req["tool_name"] == "send_email"
    assert exec_req["arguments"] == {"to": "x@y.z", "body": "hi"}
    assert store.records["t1"]["state"] == "EXECUTING_TOOL"
    assert store.records["t1"]["decision_source"] == "hitl"


def test_deny_publishes_verdict_without_execution() -> None:
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records["t2"] = {
        "trace_id": "t2",
        "state": admin.AWAITING,
        "agent_id": "agent-1",
        "tool_name": "delete_db",
        "arguments": {},
        "created_at": "1.0",
    }
    req = _request(store, broker)

    result = asyncio.run(
        admin.decide_approval("t2", admin.ApprovalDecision(decision="DENY"), req)
    )

    assert result["decision"] == "DENY"
    streams = [s for s, _ in broker.published]
    assert settings.verdict_stream in streams
    assert settings.execute_stream not in streams  # nothing executes on DENY
    assert store.records["t2"]["state"] == "FAILED"


def test_decide_unknown_and_wrong_state() -> None:
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records["done"] = {"trace_id": "done", "state": "COMPLETED"}
    req = _request(store, broker)

    with pytest.raises(HTTPException) as missing:
        asyncio.run(
            admin.decide_approval(
                "nope", admin.ApprovalDecision(decision="ALLOW"), req
            )
        )
    assert missing.value.status_code == 404

    with pytest.raises(HTTPException) as wrong:
        asyncio.run(
            admin.decide_approval(
                "done", admin.ApprovalDecision(decision="ALLOW"), req
            )
        )
    assert wrong.value.status_code == 409


def test_list_approvals_filters_and_orders() -> None:
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records = {
        "a": {"trace_id": "a", "state": admin.AWAITING, "created_at": "2.0"},
        "b": {"trace_id": "b", "state": admin.AWAITING, "created_at": "1.0"},
        "c": {"trace_id": "c", "state": "COMPLETED", "created_at": "0.5"},
    }
    req = _request(store, broker)

    out = asyncio.run(admin.list_approvals(req))
    assert out["count"] == 2
    assert [r["trace_id"] for r in out["approvals"]] == ["b", "a"]  # FIFO


def test_metrics_aggregates_distribution_and_cost() -> None:
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records = {
        "a": {
            "trace_id": "a",
            "state": "COMPLETED",
            "effect": "ALLOW",
            "token_footprint": "100",
            "policy_latency_ms": "2.0",
            "created_at": "1.0",
        },
        "b": {
            "trace_id": "b",
            "state": "AWAITING_APPROVAL",
            "effect": "REQUIRE_APPROVAL",
            "token_footprint": "50",
            "policy_latency_ms": "4.0",
            "created_at": "2.0",
        },
        "c": {
            "trace_id": "c",
            "state": "FAILED",
            "effect": "DENY",
            "token_footprint": "10",
            "created_at": "3.0",
        },
    }
    req = _request(store, broker)

    out = asyncio.run(admin.metrics(req))
    assert out["policy_distribution"] == {
        "ALLOW": 1,
        "DENY": 1,
        "REQUIRE_APPROVAL": 1,
    }
    assert out["tokens"]["total"] == 160
    assert out["latency"]["avg_ms"] == 3.0
    assert out["samples"][-1]["cumulative_cost_usd"] == pytest.approx(
        160 / 1000 * settings.cost_per_1k_tokens, rel=1e-6
    )


def test_shell_authorize_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    # Open when no token configured (local dev).
    monkeypatch.setattr(shell.settings, "admin_shell_token", None)
    assert shell.authorize(None) is True
    assert shell.authorize("anything") is True

    # Gated when a token is configured.
    monkeypatch.setattr(shell.settings, "admin_shell_token", "s3cret")
    assert shell.authorize(None) is False
    assert shell.authorize("wrong") is False
    assert shell.authorize("s3cret") is True
