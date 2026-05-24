# FastAPI application entrypoint
"""FastAPI application entrypoint for the AI Trust Control Plane."""

import logging

from fastapi import FastAPI

from app.config import settings
from app.logging_utils import configure_logging

# Configure the root logger to intercept stdout with flat JSON records before
# the application is constructed so startup events are captured too.
configure_logging(level=logging.DEBUG if settings.debug else logging.INFO)

logger = logging.getLogger(__name__)

app = FastAPI(title=settings.app_name)


@app.on_event("startup")
async def on_startup() -> None:
    logger.info(
        "application_startup",
        extra={"context": {"event": "startup", "environment": settings.environment}},
    )


@app.get("/health")
async def health() -> dict[str, str]:
    """Basic liveness probe."""
    return {"status": "ok"}
