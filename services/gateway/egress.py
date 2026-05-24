"""Decoupled egress worker (Task 3.3).

An out-of-band consumer co-located with the gateway that watches two broker
streams and drives the async response path:

* ``verdict_stream`` — policy decisions. Advances request status
  (``POLICY_CHECKING`` ➡️ ``EXECUTING_TOOL`` / ``AWAITING_APPROVAL`` / denied)
  and records the ``POLICY_CHECKING`` audit transition.
* ``result_stream`` — finished tool results from the integrations service.
  Advances status to ``COMPLETED`` / ``FAILED``, records the terminal audit
  transition, and pushes the result to the caller's webhook callback URL.

Runs as an asyncio task inside the gateway process (started from its lifespan)
but is also runnable standalone via ``python -m services.gateway.egress``. Each
stream is drained by its own consumer coroutine so a slow webhook never stalls
verdict processing.
"""

import asyncio
import logging
from typing import Any

import httpx

from services.gateway.status_store import StatusStore
from shared.config import settings
from shared.database import Database
from shared.logging_utils import configure_logging, log_event
from shared.redis_broker import RedisStreamBroker

logger = logging.getLogger("gateway.egress")

GROUP = "gateway-egress"

# Verdict effect -> request status mapping.
_EFFECT_STATE = {
    "ALLOW": "EXECUTING_TOOL",
    "REQUIRE_APPROVAL": "AWAITING_APPROVAL",
    "DENY": "FAILED",
}
# Effects that terminate the async path with no tool execution to follow.
_TERMINAL_EFFECTS = frozenset({"DENY"})


class EgressWorker:
    """Bridges broker stream events to the status store + caller webhooks."""

    def __init__(
        self,
        *,
        broker: RedisStreamBroker,
        status_store: StatusStore,
        db: Database | None = None,
        http: httpx.AsyncClient | None = None,
    ) -> None:
        self._broker = broker
        self._status = status_store
        self._db = db
        self._http = http

    async def _record_audit(self, event_type: str, trace_id: str, **meta: Any) -> None:
        if self._db is None:
            return
        try:
            await self._db.record_audit(event_type, trace_id, metadata=meta)
        except Exception:  # audit is best-effort
            logger.debug("audit_skipped", extra={"context": {"trace_id": trace_id}})

    async def _dispatch_webhook(self, trace_id: str, body: dict[str, Any]) -> None:
        """Push a terminal payload to the caller's callback URL, if any."""
        record = await self._status.get(trace_id)
        callback_url = (record or {}).get("callback_url")
        if not callback_url or self._http is None:
            return
        try:
            resp = await self._http.post(callback_url, json=body)
            log_event(
                logger,
                "webhook_dispatched",
                trace_id=trace_id,
                callback_url=callback_url,
                status_code=resp.status_code,
            )
        except Exception as exc:
            logger.error(
                "webhook_dispatch_failed",
                extra={
                    "context": {
                        "event": "egress_error",
                        "trace_id": trace_id,
                        "callback_url": callback_url,
                        "error": str(exc),
                    }
                },
            )

    async def _handle_verdict(self, payload: dict[str, Any]) -> None:
        trace_id = payload.get("trace_id")
        if not trace_id:
            return
        effect = str(payload.get("effect", ""))
        reason = payload.get("reason")
        # "policy" for engine verdicts, "hitl" for admin approval decisions.
        source = payload.get("source") or "policy"
        state = _EFFECT_STATE.get(effect, "POLICY_CHECKING")

        fields: dict[str, Any] = {
            "state": state,
            "effect": effect,
            "reason": reason,
            "decision_source": source,
        }
        # Persist policy telemetry (token footprint + latency) when present so the
        # metrics dashboard can aggregate it straight off the status records.
        for key in ("token_footprint", "policy_latency_ms", "matched_rule"):
            value = payload.get(key)
            if value is not None:
                fields[key] = value
        if effect in _TERMINAL_EFFECTS:
            denier = "admin" if source == "hitl" else "policy"
            fields["error"] = (
                f"denied by {denier}: {reason}" if reason else f"denied by {denier}"
            )
        await self._status.update(trace_id, **fields)

        # HITL decisions carry their own audit semantics vs engine verdicts.
        audit_event = "APPROVAL_DECISION" if source == "hitl" else "POLICY_CHECKING"
        await self._record_audit(
            audit_event, trace_id, state=state, effect=effect, reason=reason, source=source
        )
        log_event(
            logger,
            "verdict_observed",
            trace_id=trace_id,
            effect=effect,
            state=state,
            source=source,
        )

        if effect in _TERMINAL_EFFECTS:
            await self._dispatch_webhook(
                trace_id,
                {"trace_id": trace_id, "state": state, "effect": effect, "reason": reason},
            )

    async def _handle_result(self, payload: dict[str, Any]) -> None:
        trace_id = payload.get("trace_id")
        if not trace_id:
            return
        status = str(payload.get("status", "")).upper()
        completed = status == "SUCCESS"
        state = "COMPLETED" if completed else "FAILED"
        output = payload.get("output")
        error = payload.get("error")

        await self._status.update(
            trace_id, state=state, result=output, error=error
        )
        await self._record_audit(
            state, trace_id, status=status, tool_name=payload.get("tool_name")
        )
        log_event(
            logger,
            "result_observed",
            trace_id=trace_id,
            state=state,
            tool_name=payload.get("tool_name"),
        )

        await self._dispatch_webhook(
            trace_id,
            {
                "trace_id": trace_id,
                "state": state,
                "result": output,
                "error": error,
            },
        )

    async def _drain(self, stream: str, handler) -> None:
        async for message in self._broker.consume(
            stream, group=GROUP, consumer=settings.service_name
        ):
            try:
                await handler(message.payload)
            except Exception as exc:  # a poison event must not stall the stream
                logger.error(
                    "egress_handle_failed",
                    extra={
                        "context": {
                            "event": "egress_error",
                            "stream": stream,
                            "message_id": message.message_id,
                            "error": str(exc),
                        }
                    },
                )
            finally:
                await self._broker.ack(stream, GROUP, message.message_id)

    async def run(self) -> None:
        """Drain the verdict and result streams concurrently, forever."""
        log_event(
            logger,
            "egress_worker_started",
            verdict_stream=settings.verdict_stream,
            result_stream=settings.result_stream,
            group=GROUP,
        )
        await asyncio.gather(
            self._drain(settings.verdict_stream, self._handle_verdict),
            self._drain(settings.result_stream, self._handle_result),
        )


async def run_standalone() -> None:
    """Entrypoint for running the egress worker as its own process."""
    configure_logging(service=settings.service_name, level=settings.log_level)
    broker = RedisStreamBroker(settings.redis_url)
    status_store = StatusStore(
        settings.redis_url,
        prefix=settings.status_key_prefix,
        ttl_seconds=settings.status_ttl_seconds,
    )
    while True:
        try:
            await broker.connect()
            await status_store.connect()
            break
        except Exception as exc:
            logger.error(
                "egress_connect_retry",
                extra={"context": {"event": "startup_error", "error": str(exc)}},
            )
            await asyncio.sleep(2)

    db: Database | None = None
    if settings.database_url:
        db = Database(settings.database_url)
        try:
            await db.connect()
        except Exception:
            db = None  # audit degrades gracefully

    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as http:
        worker = EgressWorker(
            broker=broker, status_store=status_store, db=db, http=http
        )
        try:
            await worker.run()
        finally:
            await broker.close()
            await status_store.close()
            if db is not None:
                await db.close()


if __name__ == "__main__":
    asyncio.run(run_standalone())
