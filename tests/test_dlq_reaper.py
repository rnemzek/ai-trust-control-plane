"""UOW 05 dead-letter queue reaper verification (Task 5.3).

Exercises the pure stale-classification logic and the timeout sweep with
in-memory fakes — no live Redis/Postgres — using ``asyncio.run`` to match the
existing suite.
"""

import asyncio
from typing import Any

from services.workflow.reaper import DLQReaper, classify_stale
from shared.config import settings


# ---------------------------------------------------------------------------
# Pure classification
# ---------------------------------------------------------------------------
def _rec(state: str, age: float, now: float = 1_000_000.0) -> dict[str, Any]:
    return {"trace_id": "t", "state": state, "updated_at": str(now - age)}


def test_classify_awaiting_uses_approval_timeout() -> None:
    now = 1_000_000.0
    # Hung well past 24h -> reapable.
    assert classify_stale(
        _rec("AWAITING_APPROVAL", 90_000, now), now,
        approval_timeout=86_400, stale_timeout=172_800,
    )
    # Fresh approval within the window -> safe.
    assert classify_stale(
        _rec("AWAITING_APPROVAL", 60, now), now,
        approval_timeout=86_400, stale_timeout=172_800,
    ) is None


def test_classify_generic_state_uses_stale_timeout() -> None:
    now = 1_000_000.0
    assert classify_stale(
        _rec("EXECUTING_TOOL", 200_000, now), now,
        approval_timeout=86_400, stale_timeout=172_800,
    )
    assert classify_stale(
        _rec("EXECUTING_TOOL", 100, now), now,
        approval_timeout=86_400, stale_timeout=172_800,
    ) is None


def test_classify_terminal_and_undated_are_never_reaped() -> None:
    now = 1_000_000.0
    for state in ("COMPLETED", "FAILED", "EXPIRED"):
        assert classify_stale(
            _rec(state, 999_999, now), now,
            approval_timeout=1, stale_timeout=1,
        ) is None
    assert classify_stale(
        {"trace_id": "t", "state": "RECEIVED"}, now,
        approval_timeout=1, stale_timeout=1,
    ) is None


# ---------------------------------------------------------------------------
# Timeout sweep
# ---------------------------------------------------------------------------
class FakeStatusStore:
    def __init__(self) -> None:
        self.records: dict[str, dict[str, Any]] = {}

    async def get(self, trace_id: str) -> dict[str, Any] | None:
        return self.records.get(trace_id)

    async def update(self, trace_id: str, **fields: Any) -> None:
        self.records.setdefault(trace_id, {"trace_id": trace_id}).update(fields)

    async def list_records(self, *, state: str | None = None, limit: int = 1000):
        return [
            r for r in self.records.values()
            if state is None or r.get("state") == state
        ]


class FakeBroker:
    def __init__(self) -> None:
        self.published: list[tuple[str, dict[str, Any]]] = []
        self.client = None  # disables the poison (XPENDING) sweep in tests

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        self.published.append((stream, payload))
        return f"{stream}-{len(self.published)}"


def test_sweep_expires_stale_and_publishes_to_dlq() -> None:
    now = 2_000_000.0
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records = {
        # Hung approval -> expired.
        "old": {
            "trace_id": "old", "state": "AWAITING_APPROVAL",
            "tool_name": "send_email", "agent_id": "a1",
            "updated_at": str(now - 90_000),
        },
        # Fresh approval -> untouched.
        "fresh": {
            "trace_id": "fresh", "state": "AWAITING_APPROVAL",
            "updated_at": str(now - 10),
        },
        # Already terminal -> untouched.
        "done": {"trace_id": "done", "state": "COMPLETED", "updated_at": str(now)},
    }
    reaper = DLQReaper(broker=broker, status_store=store, db=None)

    reaped = asyncio.run(reaper.sweep(now=now))

    assert reaped == 1
    assert store.records["old"]["state"] == "EXPIRED"
    assert store.records["old"]["dlq"] is True
    assert "dlq_reason" in store.records["old"]
    assert store.records["fresh"]["state"] == "AWAITING_APPROVAL"
    assert store.records["done"]["state"] == "COMPLETED"

    # The expired transaction was published onto the DLQ stream for inspection.
    dlq = [p for s, p in broker.published if s == settings.dlq_stream]
    assert len(dlq) == 1
    assert dlq[0]["trace_id"] == "old"
    assert dlq[0]["previous_state"] == "AWAITING_APPROVAL"


def test_sweep_noop_when_nothing_stale() -> None:
    now = 2_000_000.0
    store = FakeStatusStore()
    broker = FakeBroker()
    store.records = {
        "a": {"trace_id": "a", "state": "RECEIVED", "updated_at": str(now - 5)},
    }
    reaper = DLQReaper(broker=broker, status_store=store, db=None)
    assert asyncio.run(reaper.sweep(now=now)) == 0
    assert broker.published == []
