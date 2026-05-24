"""Lightweight structured-logging utilities.

Emits flat, single-line JSON records to stdout so every state transition is
machine-parseable by the observability pipeline.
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
    """Format every log record as a flat JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        # Merge any structured extras attached to the record.
        extras = getattr(record, "context", None)
        if isinstance(extras, dict):
            for key, value in extras.items():
                payload[key] = _coerce(value)

        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=_coerce, separators=(",", ":"))


def configure_logging(level: int = logging.INFO) -> None:
    """Configure the root logger to emit JSON to stdout.

    Existing handlers are replaced so stdout interception is deterministic.
    """
    root = logging.getLogger()
    root.setLevel(level)
    for handler in list(root.handlers):
        root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)


def log_transition(
    logger: logging.Logger,
    transaction_id: Any,
    from_state: Any,
    to_state: Any,
    **fields: Any,
) -> None:
    """Emit a flat JSON record describing a lifecycle state transition."""
    context: dict[str, Any] = {
        "event": "state_transition",
        "transaction_id": transaction_id,
        "from_state": getattr(from_state, "value", from_state),
        "to_state": getattr(to_state, "value", to_state),
    }
    context.update(fields)
    logger.info("state_transition", extra={"context": context})
