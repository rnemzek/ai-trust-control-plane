"""Admin persona router (UOW 04).

Operator/control-plane surface backing the standalone admin UI:

* **HITL queue** (Task 4.2) — list requests paused at ``AWAITING_APPROVAL`` and
  ``POST /approvals/{trace_id}/decide`` to publish an unblocking decision back
  onto the stream bus: ``ALLOW`` releases the held :class:`ExecutionRequest`
  onto the execute stream; ``DENY`` publishes a terminal verdict the egress
  worker turns into a ``FAILED`` status (plus audit + webhook). The decided
  state is stamped *before* anything is published so a later result event can
  never regress it.
* **Metrics** (Task 4.4) — aggregate token footprint, cumulative cost, policy
  latency, and the ALLOW/DENY/HITL policy distribution for the dashboards.
* **Browser terminal** (Task 4.3) — ``WS /shell`` bridges a constrained pty.
"""

import logging
from typing import Any, Literal

from fastapi import APIRouter, HTTPException, Request, WebSocket
from pydantic import BaseModel, ConfigDict

from services.gateway import shell
from shared.config import settings
from shared.tools_base import ExecutionRequest

logger = logging.getLogger("gateway.admin")

router = APIRouter(prefix="/v1/admin", tags=["admin"])

AWAITING = "AWAITING_APPROVAL"
# Mirror the egress effect->state map so the UI updates instantly on decision.
_DECISION_STATE = {"ALLOW": "EXECUTING_TOOL", "DENY": "FAILED"}
_DECISION_VERB = {"ALLOW": "allowed", "DENY": "denied"}


@router.get("/ping")
async def ping() -> dict[str, str]:
    """Confirm the admin persona surface is mounted and reachable."""
    return {"persona": "admin", "status": "ok"}


# ---------------------------------------------------------------------------
# HITL approval queue (Task 4.2)
# ---------------------------------------------------------------------------
class ApprovalDecision(BaseModel):
    """Operator verdict on a paused agent action."""

    model_config = ConfigDict(extra="forbid")

    decision: Literal["ALLOW", "DENY"]
    decided_by: str = "admin"
    reason: str | None = None


def _status_store(request: Request):
    store = getattr(request.app.state, "status_store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="status backend unavailable")
    return store


async def _record_audit(request: Request, event_type: str, trace_id: str, **meta: Any) -> None:
    """Best-effort immutable audit row (mirrors the ingress audit pattern)."""
    db = getattr(request.app.state, "db", None)
    if db is None:
        return
    try:
        await db.record_audit(event_type, trace_id, metadata=meta)
    except Exception:  # audit must never crash the decision path
        logger.debug("audit_skipped", extra={"context": {"trace_id": trace_id}})


@router.get("/approvals")
async def list_approvals(request: Request) -> dict[str, Any]:
    """List agent actions paused at the ``AWAITING_APPROVAL`` lifecycle stage."""
    store = _status_store(request)
    records = await store.list_records(state=AWAITING)
    # Oldest first: a FIFO review queue.
    records.sort(key=lambda r: float(r.get("created_at", 0) or 0))
    return {"count": len(records), "approvals": records}


@router.post("/approvals/{trace_id}/decide")
async def decide_approval(
    trace_id: str, payload: ApprovalDecision, request: Request
) -> dict[str, Any]:
    """Publish an unblocking ALLOW/DENY decision back onto the stream bus."""
    store = _status_store(request)
    broker = getattr(request.app.state, "broker", None)
    if broker is None:
        raise HTTPException(status_code=503, detail="broker unavailable")

    record = await store.get(trace_id)
    if record is None:
        raise HTTPException(status_code=404, detail="unknown trace_id")
    if record.get("state") != AWAITING:
        raise HTTPException(
            status_code=409,
            detail=f"request is not awaiting approval (state={record.get('state')})",
        )

    effect = payload.decision
    reason = payload.reason or f"{_DECISION_VERB[effect]} by {payload.decided_by}"
    agent_id = str(record.get("agent_id", ""))
    tool_name = str(record.get("tool_name", ""))

    # Stamp the decided state FIRST so it is committed before any event is on the
    # bus. For ALLOW this guarantees EXECUTING_TOOL precedes the tool result, so
    # the egress COMPLETED transition can never be regressed by a stale writer.
    await store.update(
        trace_id,
        state=_DECISION_STATE[effect],
        effect=effect,
        reason=reason,
        decided_by=payload.decided_by,
        decision_source="hitl",
    )

    execute_message_id: str | None = None
    if effect == "ALLOW":
        # Release the held action onto the bus; egress marks COMPLETED on result.
        execution_request = ExecutionRequest(
            agent_id=agent_id,
            tool_name=tool_name,
            arguments=record.get("arguments") or {},
            trace_id=trace_id,
        )
        execute_message_id = await broker.publish(
            settings.execute_stream, execution_request.model_dump(mode="json")
        )
        # No verdict is published for ALLOW, so record the decision audit here.
        await _record_audit(
            request,
            "APPROVAL_DECISION",
            trace_id,
            effect=effect,
            reason=reason,
            decided_by=payload.decided_by,
            source="hitl",
        )
    else:
        # DENY is terminal: publish a verdict the egress worker turns into a
        # FAILED status (with its own audit row + webhook). No result follows,
        # so there is no regression risk in routing it through the bus.
        verdict_event = {
            "trace_id": trace_id,
            "agent_id": agent_id,
            "tool_name": tool_name,
            "effect": effect,
            "reason": reason,
            "matched_rule": "hitl-approval",
            "source": "hitl",
            "decided_by": payload.decided_by,
        }
        await broker.publish(settings.verdict_stream, verdict_event)

    logger.info(
        "approval_decided",
        extra={
            "context": {
                "event": "approval_decision",
                "trace_id": trace_id,
                "decision": effect,
                "decided_by": payload.decided_by,
                "execute_message_id": execute_message_id,
            }
        },
    )
    return {
        "trace_id": trace_id,
        "decision": effect,
        "status": "published",
        "execute_message_id": execute_message_id,
    }


# ---------------------------------------------------------------------------
# Activity feed + metrics (Task 4.4)
# ---------------------------------------------------------------------------
@router.get("/requests")
async def list_requests(request: Request, limit: int = 100) -> dict[str, Any]:
    """Return recent tracked requests (newest first) for the activity view."""
    store = _status_store(request)
    records = await store.list_records()
    records.sort(
        key=lambda r: float(r.get("updated_at") or r.get("created_at", 0) or 0),
        reverse=True,
    )
    return {"count": len(records), "requests": records[: max(limit, 0)]}


def _as_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


@router.get("/metrics")
async def metrics(request: Request) -> dict[str, Any]:
    """Aggregate AI-native operational metrics for the dashboard charts."""
    store = _status_store(request)
    records = await store.list_records()

    by_state: dict[str, int] = {}
    distribution = {"ALLOW": 0, "DENY": 0, "REQUIRE_APPROVAL": 0}
    total_tokens = 0.0
    latencies: list[float] = []
    samples: list[dict[str, Any]] = []

    for record in records:
        state = str(record.get("state", "UNKNOWN"))
        by_state[state] = by_state.get(state, 0) + 1

        # AWAITING_APPROVAL is the HITL bucket regardless of the raw effect value.
        effect = str(record.get("effect", "")).upper()
        if state == AWAITING:
            distribution["REQUIRE_APPROVAL"] += 1
        elif effect in distribution:
            distribution[effect] += 1

        tokens = _as_float(record.get("token_footprint"))
        total_tokens += tokens
        latency = _as_float(record.get("policy_latency_ms"))
        if latency:
            latencies.append(latency)

        ts = _as_float(record.get("created_at"))
        samples.append(
            {
                "trace_id": record.get("trace_id"),
                "ts": ts,
                "tool_name": record.get("tool_name"),
                "effect": effect or None,
                "state": state,
                "tokens": tokens,
                "latency_ms": latency,
                "cost_usd": round(tokens / 1000.0 * settings.cost_per_1k_tokens, 6),
            }
        )

    samples.sort(key=lambda s: s["ts"])
    cumulative = 0.0
    for sample in samples:
        cumulative += sample["cost_usd"]
        sample["cumulative_cost_usd"] = round(cumulative, 6)

    avg_latency = round(sum(latencies) / len(latencies), 3) if latencies else 0.0
    return {
        "totals": {
            "requests": len(records),
            "by_state": by_state,
        },
        "policy_distribution": distribution,
        "tokens": {
            "total": int(total_tokens),
            "cumulative_cost_usd": round(cumulative, 6),
            "cost_per_1k_tokens": settings.cost_per_1k_tokens,
        },
        "latency": {
            "avg_ms": avg_latency,
            "max_ms": round(max(latencies), 3) if latencies else 0.0,
        },
        "samples": samples[-200:],
    }


# ---------------------------------------------------------------------------
# Workflow runs + dead-letter queue inspection (UOW 05)
# ---------------------------------------------------------------------------
@router.get("/workflows")
async def list_workflows(request: Request, limit: int = 100) -> dict[str, Any]:
    """List recent workflow runs (newest first) for the orchestration view."""
    store = getattr(request.app.state, "workflow_store", None)
    if store is None:
        raise HTTPException(status_code=503, detail="workflow backend unavailable")
    records = await store.list_records()
    records.sort(
        key=lambda r: float(r.get("updated_at") or r.get("created_at", 0) or 0),
        reverse=True,
    )
    return {"count": len(records), "workflows": records[: max(limit, 0)]}


@router.get("/dlq")
async def list_dlq(request: Request) -> dict[str, Any]:
    """List dead-lettered (``EXPIRED``) transactions for administrator review.

    The reaper transitions stagnant requests to ``EXPIRED`` and stamps
    ``dlq=true`` with a ``dlq_reason``; this surfaces them newest-first.
    """
    store = _status_store(request)
    records = await store.list_records(state="EXPIRED")
    records.sort(
        key=lambda r: float(r.get("expired_at") or r.get("updated_at", 0) or 0),
        reverse=True,
    )
    return {"count": len(records), "dead_letters": records}


# ---------------------------------------------------------------------------
# Browser terminal (Task 4.3)
# ---------------------------------------------------------------------------
@router.websocket("/shell")
async def admin_shell(websocket: WebSocket) -> None:
    """Bridge a constrained pty session to the browser (Xterm.js)."""
    await shell.attach(websocket)
