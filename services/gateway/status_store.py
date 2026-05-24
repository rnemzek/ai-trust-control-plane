"""Redis-backed request status store for the async egress path.

The ingress endpoint seeds a status record keyed by ``Trace-ID``; the egress
worker advances it as verdicts and tool results arrive; the polling endpoint
reads it back. This is deliberately a thin key/value concern kept *outside* the
:class:`BaseEventBroker` facade (which models streaming pub/sub, not point
lookups), so it owns its own short-lived Redis connection.

Records self-expire via a TTL so the store needs no separate reaper.
"""

import json
import time
from typing import Any

import redis.asyncio as redis

# Complex fields are JSON-encoded into the hash; everything else is stored as a
# plain string. These keys round-trip through json.loads on read.
_JSON_FIELDS = frozenset({"result", "arguments"})


class StatusStore:
    """Stores per-trace request status as a TTL'd Redis hash."""

    def __init__(self, url: str, *, prefix: str = "status", ttl_seconds: int = 86_400) -> None:
        self._url = url
        self._prefix = prefix
        self._ttl = ttl_seconds
        self._client: redis.Redis | None = None

    @property
    def client(self) -> redis.Redis:
        if self._client is None:
            raise RuntimeError("status store not connected; call connect() first")
        return self._client

    def _key(self, trace_id: str) -> str:
        return f"{self._prefix}:{trace_id}"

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

    async def initialize(self, trace_id: str, **fields: Any) -> None:
        """Seed the initial status record and stamp creation time + TTL."""
        record = {"trace_id": trace_id, "created_at": str(time.time())}
        record.update(fields)
        key = self._key(trace_id)
        await self.client.hset(key, mapping=self._encode(record))
        await self.client.expire(key, self._ttl)

    async def update(self, trace_id: str, **fields: Any) -> None:
        """Merge new fields into an existing record and refresh its TTL."""
        record = dict(fields)
        record["updated_at"] = str(time.time())
        key = self._key(trace_id)
        await self.client.hset(key, mapping=self._encode(record))
        await self.client.expire(key, self._ttl)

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

    async def get(self, trace_id: str) -> dict[str, Any] | None:
        """Return the decoded status record, or ``None`` if unknown/expired."""
        raw = await self.client.hgetall(self._key(trace_id))
        if not raw:
            return None
        return self._decode(raw)

    async def list_records(
        self, *, state: str | None = None, limit: int = 1000
    ) -> list[dict[str, Any]]:
        """Scan and return decoded status records, optionally filtered by state.

        Used by the admin HITL queue (``state="AWAITING_APPROVAL"``) and the
        metrics dashboard (no filter). Bounded by ``limit`` to keep the scan
        cheap; records are TTL'd so the keyspace stays naturally small.
        """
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
