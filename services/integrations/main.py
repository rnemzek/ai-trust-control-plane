"""Integrations service worker.

Subscribes to the execution stream over the shared broker facade and dispatches
authorized tool calls. Each finished call is normalized into an
:class:`ExecutionResult` and published back onto the result stream so the
gateway's egress worker can advance request status and fire webhook callbacks.

When no concrete provider is configured the worker simulates a successful
execution (echoing arguments) so the full async circle is exercisable end-to-end
without external provider credentials; wiring a real :class:`BaseToolProvider`
swaps in live execution without touching this loop.
"""

import asyncio
import logging
import time

from shared.config import settings
from shared.logging_utils import configure_logging, log_event
from shared.redis_broker import RedisStreamBroker
from shared.tools_base import (
    BaseToolProvider,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
)

configure_logging(service=settings.service_name, level=settings.log_level)
logger = logging.getLogger("integrations")

GROUP = "integrations-workers"


def _build_provider() -> BaseToolProvider | None:
    """Select the live Composio provider when keyed, else simulation mode."""
    if not settings.composio_api_key:
        return None
    from services.integrations.composio_adapter import build_composio_provider

    return build_composio_provider(
        api_key=settings.composio_api_key,
        entity_id=settings.composio_entity_id,
    )


# Concrete provider when COMPOSIO_API_KEY is configured; None => simulation.
# Built lazily in run() (not at import) so importing the worker stays side-effect
# free for tests and never instantiates the live SDK before the worker starts.
provider: BaseToolProvider | None = None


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


async def _execute(request: ExecutionRequest) -> ExecutionResult:
    """Run the tool through the configured provider, or simulate success."""
    if provider is not None:
        return await provider.execute(request)
    # Simulation: deterministic SUCCESS echoing the arguments.
    started = time.perf_counter()
    return ExecutionResult(
        transaction_id=request.transaction_id,
        tool_name=request.tool_name,
        status=ExecutionStatus.SUCCESS,
        output={"echo": request.arguments, "simulated": True},
        provider="simulator",
        duration_ms=(time.perf_counter() - started) * 1000.0,
    )


async def _process(broker: RedisStreamBroker, payload: dict) -> None:
    """Execute one normalized request and publish its result back on the bus."""
    request = ExecutionRequest.model_validate(payload)
    result = await _execute(request)

    result_event = result.model_dump(mode="json")
    # Carry the edge correlation id so egress can key the result by trace.
    result_event["trace_id"] = request.trace_id
    result_message_id = await broker.publish(settings.result_stream, result_event)

    log_event(
        logger,
        "execution_completed",
        trace_id=request.trace_id,
        transaction_id=str(request.transaction_id),
        tool_name=request.tool_name,
        status=result.status.value,
        provider=result.provider,
        duration_ms=result.duration_ms,
        result_message_id=result_message_id,
    )


async def run() -> None:
    global provider
    provider = _build_provider()
    broker = RedisStreamBroker(settings.redis_url)
    await _connect_with_retry(broker)
    log_event(
        logger,
        "integrations_worker_started",
        stream=settings.execute_stream,
        result_stream=settings.result_stream,
        group=GROUP,
        consumer=settings.service_name,
        mode=("live:composio" if provider is not None else "simulation"),
    )
    try:
        async for message in broker.consume(
            settings.execute_stream, group=GROUP, consumer=settings.service_name
        ):
            try:
                await _process(broker, message.payload)
            except Exception as exc:  # a poison message must not stall the loop
                logger.error(
                    "execution_failed",
                    extra={
                        "context": {
                            "event": "integrations_error",
                            "message_id": message.message_id,
                            "trace_id": message.payload.get("trace_id"),
                            "error": str(exc),
                        }
                    },
                )
            finally:
                await broker.ack(
                    settings.execute_stream, GROUP, message.message_id
                )
    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(run())
