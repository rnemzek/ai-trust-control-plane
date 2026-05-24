"""Ingress gateway microservice.

Runs on port 8100 and exposes persona-scoped API surfaces
(``/v1/agent``, ``/v1/client``, ``/v1/admin``). The agent path onboards tenants,
registers agents, ingests requests (stamping a Trace-ID and dropping events onto
the broker), and exposes status polling. A co-located egress worker watches the
verdict/result streams to advance request status and fire webhook callbacks.
``/healthz`` reports a connection-health matrix across the underlying
dependencies (Redis broker, Postgres).
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from services.gateway.egress import EgressWorker
from services.gateway.routers import admin, agent, client
from services.gateway.status_store import StatusStore
from services.workflow.store import WorkflowStore
from shared.config import settings
from shared.database import Database
from shared.logging_utils import configure_logging, log_event
from shared.redis_broker import RedisStreamBroker

configure_logging(service=settings.service_name, level=settings.log_level)
logger = logging.getLogger("gateway")


@asynccontextmanager
async def lifespan(app: FastAPI):
    broker = RedisStreamBroker(settings.redis_url)
    try:
        await broker.connect()
        log_event(logger, "broker_connected", redis_url=settings.redis_url)
    except Exception as exc:
        logger.error(
            "broker_connect_failed",
            extra={"context": {"event": "startup_error", "error": str(exc)}},
        )
    app.state.broker = broker

    status_store = StatusStore(
        settings.redis_url,
        prefix=settings.status_key_prefix,
        ttl_seconds=settings.status_ttl_seconds,
    )
    try:
        await status_store.connect()
    except Exception as exc:
        logger.error(
            "status_store_connect_failed",
            extra={"context": {"event": "startup_error", "error": str(exc)}},
        )
    app.state.status_store = status_store

    # Workflow run-state store (UOW 05): submission seeds it, polling reads it.
    workflow_store = WorkflowStore(
        settings.redis_url,
        prefix=settings.workflow_key_prefix,
        ttl_seconds=settings.workflow_ttl_seconds,
    )
    try:
        await workflow_store.connect()
    except Exception as exc:
        logger.error(
            "workflow_store_connect_failed",
            extra={"context": {"event": "startup_error", "error": str(exc)}},
        )
    app.state.workflow_store = workflow_store

    # Postgres registry + audit ledger (best-effort: edge stays up without it).
    db: Database | None = None
    if settings.database_url:
        db = Database(settings.database_url)
        try:
            await db.connect()
            log_event(logger, "database_connected")
        except Exception as exc:
            logger.error(
                "database_connect_failed",
                extra={"context": {"event": "startup_error", "error": str(exc)}},
            )
            db = None
    app.state.db = db

    # Co-located egress worker: verdict/result streams -> status + webhooks.
    http = httpx.AsyncClient(timeout=settings.webhook_timeout_seconds)
    app.state.http = http
    egress = EgressWorker(broker=broker, status_store=status_store, db=db, http=http)
    egress_task = asyncio.create_task(egress.run(), name="egress-worker")
    app.state.egress_task = egress_task

    log_event(logger, "gateway_startup", port=settings.port)
    yield

    egress_task.cancel()
    try:
        await egress_task
    except asyncio.CancelledError:
        pass
    await http.aclose()
    await broker.close()
    await status_store.close()
    await workflow_store.close()
    if db is not None:
        await db.close()
    log_event(logger, "gateway_shutdown")


app = FastAPI(title="AI-TCP Ingress Gateway", lifespan=lifespan)

# The standalone admin UI talks to the gateway via the Vite dev proxy in normal
# operation; permissive CORS keeps direct browser calls working in local dev too.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(agent.router)
app.include_router(client.router)
app.include_router(admin.router)


@app.get("/healthz")
async def healthz() -> JSONResponse:
    """Report connection health to every underlying dependency."""
    broker_ok = await app.state.broker.ping()
    db = getattr(app.state, "db", None)
    db_ok = await db.ping() if db is not None else (settings.database_url is None)
    dependencies: dict[str, str] = {
        "redis": "up" if broker_ok else "down",
        "postgres": "up" if db_ok else "down",
    }
    healthy = broker_ok and db_ok
    body: dict[str, Any] = {
        "service": settings.service_name,
        "status": "healthy" if healthy else "degraded",
        "dependencies": dependencies,
    }
    return JSONResponse(status_code=200 if healthy else 503, content=body)
