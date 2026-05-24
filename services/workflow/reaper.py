"""Dead-letter queue (DLQ) reaper worker (UOW 05 Task 5.3).

A background management routine that tracks stagnant transactions on the Redis
stream bus and reclaims them so the plane never silently wedges. Two passes:

* **Timeout sweep** — scans the request status store for non-terminal records
  that have stalled. A request hanging in ``AWAITING_APPROVAL`` past the approval
  timeout (24h by default) or stuck in any other live state past the generic
  stale ceiling is marked ``EXPIRED``, an immutable audit event is emitted, and a
  ``request.expired`` record is published onto the DLQ stream for administrator
  inspection (surfaced via ``GET /v1/admin/dlq``).

* **Poison sweep** — inspects pending (delivered-but-unacked) entries on the
  core streams via ``XPENDING``. Anything redelivered past ``max_delivery_attempts``
  ("fails repeatedly") is routed to the DLQ and acked so it stops looping.

The reapability decision is factored into the pure :func:`classify_stale` so it
is unit-testable without a live Redis.
"""

import asyncio
import logging
import time
from typing import Any

from shared.config import settings
from shared.database import Database
from shared.logging_utils import log_event
from shared.redis_broker import RedisStreamBroker

logger = logging.getLogger("workflow.reaper")

# Lifecycle states from which there is nothing left to reap.
TERMINAL_STATES = frozenset({"COMPLETED", "FAILED", "EXPIRED"})
AWAITING = "AWAITING_APPROVAL"

# (stream-setting, consumer-group) pairs whose pending entries the poison sweep
# inspects. Mirrors the groups the live workers register.
_PENDING_TARGETS = (
    ("agent_stream", "policy-workers"),
    ("execute_stream", "integrations-workers"),
    ("verdict_stream", "gateway-egress"),
    ("result_stream", "gateway-egress"),
)


def _as_float(value: Any) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return 0.0


def classify_stale(
    record: dict[str, Any],
    now: float,
    *,
    approval_timeout: float,
    stale_timeout: float,
) -> str | None:
    """Return a DLQ reason if ``record`` is reapable, else ``None``.

    Pure function: age is measured from the last transition (``updated_at``,
    falling back to ``created_at``). ``AWAITING_APPROVAL`` uses the dedicated
    approval timeout; every other non-terminal state uses the generic ceiling.
    """
    state = str(record.get("state", ""))
    if state in TERMINAL_STATES:
        return None
    last = _as_float(record.get("updated_at") or record.get("created_at"))
    if last <= 0:
        return None
    age = now - last
    if state == AWAITING:
        if age >= approval_timeout:
            return f"hung in AWAITING_APPROVAL for {int(age)}s (> {int(approval_timeout)}s)"
        return None
    if age >= stale_timeout:
        return f"stalled in {state} for {int(age)}s (> {int(stale_timeout)}s)"
    return None


class DLQReaper:
    """Sweeps stagnant transactions into the dead-letter queue."""

    def __init__(
        self,
        *,
        broker: RedisStreamBroker,
        status_store: Any,
        db: Database | None = None,
    ) -> None:
        self._broker = broker
        self._status = status_store
        self._db = db

    async def _record_audit(self, event: str, trace_id: str, **meta: Any) -> None:
        if self._db is None:
            return
        try:
            await self._db.record_audit(event, trace_id, metadata=meta)
        except Exception:  # audit is best-effort
            logger.debug("audit_skipped", extra={"context": {"trace_id": trace_id}})

    async def _to_dlq(
        self, trace_id: str, record: dict[str, Any], reason: str, *, now: float
    ) -> None:
        """Mark a record EXPIRED, audit it, and publish it onto the DLQ stream."""
        previous_state = record.get("state")
        try:
            await self._status.update(
                trace_id,
                state="EXPIRED",
                dlq=True,
                dlq_reason=reason,
                previous_state=previous_state,
                expired_at=str(now),
            )
        except Exception as exc:
            logger.error(
                "dlq_status_update_failed",
                extra={
                    "context": {
                        "event": "reaper_error",
                        "trace_id": trace_id,
                        "error": str(exc),
                    }
                },
            )
        await self._record_audit(
            "REQUEST_EXPIRED",
            trace_id,
            reason=reason,
            previous_state=previous_state,
        )
        await self._broker.publish(
            settings.dlq_stream,
            {
                "trace_id": trace_id,
                "reason": reason,
                "previous_state": previous_state,
                "agent_id": record.get("agent_id"),
                "tool_name": record.get("tool_name"),
                "workflow_id": record.get("workflow_id"),
                "expired_at": now,
            },
        )
        log_event(
            logger,
            "request_dead_lettered",
            trace_id=trace_id,
            reason=reason,
            previous_state=previous_state,
        )

    async def sweep(self, *, now: float | None = None) -> int:
        """Timeout sweep: expire stalled non-terminal status records."""
        now = time.time() if now is None else now
        try:
            records = await self._status.list_records()
        except Exception as exc:
            logger.error(
                "reaper_scan_failed",
                extra={"context": {"event": "reaper_error", "error": str(exc)}},
            )
            return 0
        reaped = 0
        for record in records:
            reason = classify_stale(
                record,
                now,
                approval_timeout=settings.approval_timeout_seconds,
                stale_timeout=settings.stale_timeout_seconds,
            )
            if reason is None:
                continue
            trace_id = str(record.get("trace_id", ""))
            if not trace_id:
                continue
            await self._to_dlq(trace_id, record, reason, now=now)
            reaped += 1
        if reaped:
            log_event(logger, "reaper_sweep_completed", reaped=reaped)
        return reaped

    async def sweep_pending(self) -> int:
        """Poison sweep: DLQ entries redelivered past the attempt ceiling."""
        client = getattr(self._broker, "client", None)
        if client is None:
            return 0
        now = time.time()
        reaped = 0
        for stream_attr, group in _PENDING_TARGETS:
            stream = getattr(settings, stream_attr)
            try:
                pending = await client.xpending_range(
                    stream, group, min="-", max="+", count=100
                )
            except Exception:  # group/stream may not exist yet
                continue
            for entry in pending:
                if int(entry.get("times_delivered", 0)) < settings.max_delivery_attempts:
                    continue
                message_id = entry["message_id"]
                try:
                    rng = await client.xrange(stream, min=message_id, max=message_id)
                    trace_id = ""
                    if rng:
                        import json

                        _id, fields = rng[0]
                        payload = json.loads(fields.get("data", "{}"))
                        trace_id = str(payload.get("trace_id", message_id))
                    else:
                        trace_id = str(message_id)
                    record = {}
                    if self._status is not None:
                        record = await self._status.get(trace_id) or {}
                    await self._to_dlq(
                        trace_id,
                        record,
                        f"poison message on {stream}: redelivered "
                        f"{entry.get('times_delivered')} times",
                        now=now,
                    )
                    # Clear the stuck entry so it stops being redelivered forever.
                    await client.xack(stream, group, message_id)
                    reaped += 1
                except Exception as exc:
                    logger.error(
                        "reaper_pending_failed",
                        extra={
                            "context": {
                                "event": "reaper_error",
                                "stream": stream,
                                "message_id": str(message_id),
                                "error": str(exc),
                            }
                        },
                    )
        return reaped

    async def run(self) -> None:
        """Sweep on a fixed interval, forever."""
        log_event(
            logger,
            "dlq_reaper_started",
            interval_s=settings.reaper_interval_seconds,
            approval_timeout_s=settings.approval_timeout_seconds,
            stale_timeout_s=settings.stale_timeout_seconds,
            dlq_stream=settings.dlq_stream,
        )
        while True:
            try:
                await self.sweep()
                await self.sweep_pending()
            except Exception as exc:  # the reaper must never crash the service
                logger.error(
                    "reaper_cycle_failed",
                    extra={"context": {"event": "reaper_error", "error": str(exc)}},
                )
            await asyncio.sleep(settings.reaper_interval_seconds)
