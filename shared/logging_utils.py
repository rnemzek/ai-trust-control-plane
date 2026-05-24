"""Unified structured-logging utilities shared by every microservice.

Emits flat, single-line JSON records to stdout so each service's state
transitions are machine-parseable by a single observability pipeline regardless
of which container produced them.
"""

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any
from uuid import UUID


def _coerce(value: Any) -> Any:
    """Make values JSON-serializable without surprising the formatter."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value


class JsonFormatter(logging.Formatter):
    """Format every log record as a flat JSON object, tagged with the service."""

    def __init__(self, service: str | None = None) -> None:
        super().__init__()
        self._service = service

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if self._service:
            payload["service"] = self._service

        # Merge any structured extras attached to the record.
        extras = getattr(record, "context", None)
        if isinstance(extras, dict):
            for key, value in extras.items():
                payload[key] = _coerce(value)

        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=_coerce, separators=(",", ":"))


def configure_logging(service: str | None = None, level: str | int = "INFO") -> None:
    """Configure the root logger to emit JSON to stdout for a given service.

    Existing handlers are replaced so stdout interception is deterministic.
    ``level`` accepts either a level name (``"INFO"``) or numeric constant.
    """
    if isinstance(level, str):
        level = getattr(logging, level.upper(), logging.INFO)

    root = logging.getLogger()
    root.setLevel(level)
    for handler in list(root.handlers):
        root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service=service))
    root.addHandler(handler)


def log_event(logger: logging.Logger, event: str, **fields: Any) -> None:
    """Emit a flat JSON record describing a discrete service event."""
    context: dict[str, Any] = {"event": event}
    context.update(fields)
    logger.info(event, extra={"context": context})
