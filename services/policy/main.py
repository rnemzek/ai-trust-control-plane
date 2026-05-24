"""Decoupled policy service worker.

Consumes inbound agent-request events off the shared stream bus, evaluates each
against the rule-based trust engine, and stamps an explicit ``ALLOW`` / ``DENY``
/ ``REQUIRE_APPROVAL`` (HITL) verdict. Every verdict is published back onto the
broker so downstream services can react asynchronously: ``ALLOW`` additionally
emits a normalized :class:`ExecutionRequest` onto the integrations execute
stream. Each evaluation emits structured JSON telemetry capturing policy latency
and an approximate request token footprint.
"""

import asyncio
import json
import logging
import time

from shared.config import settings
from shared.logging_utils import configure_logging, log_event
from shared.redis_broker import RedisStreamBroker
from shared.tools_base import ExecutionRequest

from services.policy.engine import PolicyEffect, PolicyRequest, default_engine

configure_logging(service=settings.service_name, level=settings.log_level)
logger = logging.getLogger("policy")

GROUP = "policy-workers"

# Coarse heuristic: ~4 characters per token for the serialized request payload.
# Good enough for relative footprint telemetry without a real tokenizer.
_CHARS_PER_TOKEN = 4


def _estimate_tokens(payload: dict) -> int:
    """Approximate the token footprint of an inbound request payload."""
    serialized = json.dumps(payload, separators=(",", ":"), default=str)
    return max(1, len(serialized) // _CHARS_PER_TOKEN)


async def _connect_with_retry(broker: RedisStreamBroker) -> None:
    """Block until the broker is reachable, surviving slow dependency start."""
    while True:
        try:
            await broker.connect()
            return
        except Exception as exc:
            logger.error(
                "broker_connect_retry",
                extra={"context": {"event": "startup_error", "error": str(exc)}},
            )
            await asyncio.sleep(2)


async def _evaluate_and_dispatch(
    broker: RedisStreamBroker, payload: dict
) -> None:
    """Evaluate one agent request, publish the verdict, and route ALLOWs."""
    trace_id = payload.get("trace_id")
    agent_id = str(payload.get("agent_id", ""))
    tool_name = str(payload.get("tool_name", ""))
    arguments = payload.get("arguments") or {}

    token_footprint = _estimate_tokens(payload)

    started = time.perf_counter()
    decision = default_engine.evaluate(
        PolicyRequest(agent_id=agent_id, tool_name=tool_name)
    )
    latency_ms = (time.perf_counter() - started) * 1000.0

    verdict_event = {
        "trace_id": trace_id,
        "agent_id": agent_id,
        "tool_name": tool_name,
        "effect": decision.effect.value,
        "reason": decision.reason,
        "matched_rule": decision.matched_rule,
        # Carry telemetry forward so egress can persist it for the dashboard.
        "token_footprint": token_footprint,
        "policy_latency_ms": round(latency_ms, 3),
        "source": "policy",
    }
    verdict_message_id = await broker.publish(
        settings.verdict_stream, verdict_event
    )

    # ALLOW verdicts are immediately routed to the integrations execute stream
    # as a normalized ExecutionRequest. DENY / REQUIRE_APPROVAL stop here.
    execute_message_id: str | None = None
    if decision.effect is PolicyEffect.ALLOW:
        execution_request = ExecutionRequest(
            agent_id=agent_id,
            tool_name=tool_name,
            arguments=arguments,
            trace_id=trace_id,
        )
        execute_message_id = await broker.publish(
            settings.execute_stream,
            execution_request.model_dump(mode="json"),
        )

    # Structured telemetry: policy latency + approximate token footprint.
    log_event(
        logger,
        "policy_evaluated",
        trace_id=trace_id,
        agent_id=agent_id,
        tool_name=tool_name,
        effect=decision.effect.value,
        matched_rule=decision.matched_rule,
        reason=decision.reason,
        policy_latency_ms=round(latency_ms, 3),
        token_footprint=token_footprint,
        verdict_message_id=verdict_message_id,
        execute_message_id=execute_message_id,
    )


async def run() -> None:
    broker = RedisStreamBroker(settings.redis_url)
    await _connect_with_retry(broker)
    log_event(
        logger,
        "policy_worker_started",
        stream=settings.agent_stream,
        verdict_stream=settings.verdict_stream,
        execute_stream=settings.execute_stream,
        group=GROUP,
        consumer=settings.service_name,
    )
    try:
        async for message in broker.consume(
            settings.agent_stream, group=GROUP, consumer=settings.service_name
        ):
            try:
                await _evaluate_and_dispatch(broker, message.payload)
            except Exception as exc:  # a poison message must not stall the loop
                logger.error(
                    "policy_evaluation_failed",
                    extra={
                        "context": {
                            "event": "policy_error",
                            "message_id": message.message_id,
                            "trace_id": message.payload.get("trace_id"),
                            "error": str(exc),
                        }
                    },
                )
            finally:
                await broker.ack(
                    settings.agent_stream, GROUP, message.message_id
                )
    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(run())
