"""Workflow service entrypoint (UOW 05).

Boots the broker, the workflow run-state store, the shared request status store,
and (best-effort) the Postgres audit ledger, then runs two long-lived workers
concurrently in one container:

* :class:`WorkflowRunner` — the DAG orchestrator (Tasks 5.1 / 5.2).
* :class:`DLQReaper`      — the dead-letter queue reaper (Task 5.3).

Both share the broker connection and degrade gracefully if Postgres is absent.
"""

import asyncio
import logging

import httpx

from services.gateway.status_store import StatusStore
from services.workflow.reaper import DLQReaper
from services.workflow.runner import WorkflowRunner
from services.workflow.store import WorkflowStore
from shared.config import settings
from shared.database import Database
from shared.logging_utils import configure_logging, log_event
from shared.redis_broker import RedisStreamBroker

configure_logging(service=settings.service_name, level=settings.log_level)
logger = logging.getLogger("workflow")


async def _connect_with_retry(*resources) -> None:
    """Block until every Redis-backed resource connects, surviving slow deps."""
    while True:
        try:
            for resource in resources:
                await resource.connect()
            return
        except Exception as exc:
            logger.error(
                "workflow_connect_retry",
                extra={"context": {"event": "startup_error", "error": str(exc)}},
            )
            await asyncio.sleep(2)


async def run() -> None:
    broker = RedisStreamBroker(settings.redis_url)
    workflow_store = WorkflowStore(
        settings.redis_url,
        prefix=settings.workflow_key_prefix,
        ttl_seconds=settings.workflow_ttl_seconds,
    )
    status_store = StatusStore(
        settings.redis_url,
        prefix=settings.status_key_prefix,
        ttl_seconds=settings.status_ttl_seconds,
    )
    await _connect_with_retry(broker, workflow_store, status_store)

    db: Database | None = None
    if settings.database_url:
        db = Database(settings.database_url)
        try:
            await db.connect()
            log_event(logger, "database_connected")
        except Exception:  # audit degrades gracefully
            db = None

    async with httpx.AsyncClient(timeout=settings.webhook_timeout_seconds) as http:
        runner = WorkflowRunner(
            broker=broker,
            workflow_store=workflow_store,
            status_store=status_store,
            db=db,
            http=http,
        )
        reaper = DLQReaper(broker=broker, status_store=status_store, db=db)
        log_event(logger, "workflow_service_started")
        try:
            await asyncio.gather(runner.run(), reaper.run())
        finally:
            await broker.close()
            await workflow_store.close()
            await status_store.close()
            if db is not None:
                await db.close()


if __name__ == "__main__":
    asyncio.run(run())
