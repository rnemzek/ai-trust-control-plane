"""Redis-backed workflow run-state store (UOW 05).

Persists each workflow run as a TTL'd Redis hash so the run survives a runner
restart (the runner rehydrates in-flight runs on boot), the gateway polling
endpoint can read aggregate progress back, and the DLQ reaper can inspect it.

Kept deliberately separate from the per-request :class:`StatusStore` (different
key prefix) so workflow *container* records never pollute the single-request
metrics/activity aggregations. The individual step records still flow through
the normal status store, so each step remains visible in the admin UI.
"""

import json
import time
from typing import Any

import redis.asyncio as redis

# Fields holding structured JSON that must round-trip through json.loads on read.
_JSON_FIELDS = frozenset(
    {"definition", "completed", "failed", "step_states", "result"}
)


class WorkflowStore:
    """Stores per-workflow run state as a TTL'd Redis hash."""

    def __init__(
        self, url: str, *, prefix: str = "workflow", ttl_seconds: int = 604_800
    ) -> None:
        self._url = url
        self._prefix = prefix
        self._ttl = ttl_seconds
        self._client: redis.Redis | None = None

    @property
    def client(self) -> redis.Redis:
        if self._client is None:
            raise RuntimeError("workflow store not connected; call connect() first")
        return self._client

    def _key(self, workflow_id: str) -> str:
        return f"{self._prefix}:{workflow_id}"

    async def connect(self) -> None:
        if self._client is None:
            self._client = redis.from_url(self._url, decode_responses=True)
        await self._client.ping()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    @staticmethod
    def _encode(fields: dict[str, Any]) -> dict[str, str]:
        encoded: dict[str, str] = {}
        for key, value in fields.items():
            if value is None:
                continue
            if key in _JSON_FIELDS or isinstance(value, (dict, list)):
                encoded[key] = json.dumps(value, default=str)
            else:
                encoded[key] = str(value)
        return encoded

    @staticmethod
    def _decode(raw: dict[str, str]) -> dict[str, Any]:
        decoded: dict[str, Any] = {}
        for key, value in raw.items():
            if key in _JSON_FIELDS:
                try:
                    decoded[key] = json.loads(value)
                    continue
                except (json.JSONDecodeError, TypeError):
                    pass
            decoded[key] = value
        return decoded

    async def initialize(self, workflow_id: str, **fields: Any) -> None:
        record = {"workflow_id": workflow_id, "created_at": str(time.time())}
        record.update(fields)
        key = self._key(workflow_id)
        await self.client.hset(key, mapping=self._encode(record))
        await self.client.expire(key, self._ttl)

    async def update(self, workflow_id: str, **fields: Any) -> None:
        record = dict(fields)
        record["updated_at"] = str(time.time())
        key = self._key(workflow_id)
        await self.client.hset(key, mapping=self._encode(record))
        await self.client.expire(key, self._ttl)

    async def get(self, workflow_id: str) -> dict[str, Any] | None:
        raw = await self.client.hgetall(self._key(workflow_id))
        if not raw:
            return None
        return self._decode(raw)

    async def list_records(
        self, *, state: str | None = None, limit: int = 1000
    ) -> list[dict[str, Any]]:
        """Scan workflow run records, optionally filtered by state."""
        records: list[dict[str, Any]] = []
        async for key in self.client.scan_iter(
            match=f"{self._prefix}:*", count=200
        ):
            raw = await self.client.hgetall(key)
            if not raw:
                continue
            record = self._decode(raw)
            if state is not None and record.get("state") != state:
                continue
            records.append(record)
            if len(records) >= limit:
                break
        return records
