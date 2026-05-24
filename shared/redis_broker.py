"""Redis Streams driver implementing the :class:`BaseEventBroker` facade.

Encapsulates all Redis-specific publish/consume mechanics (XADD, consumer
groups, XREADGROUP, XACK) behind the provider-agnostic broker contract so the
rest of the platform stays decoupled from Redis.
"""

import json
from collections.abc import AsyncIterator
from typing import Any

import redis.asyncio as redis
from redis.exceptions import ResponseError

from shared.comms import BaseEventBroker, BrokerMessage


class RedisStreamBroker(BaseEventBroker):
    """Concrete event broker backed by Redis Streams + consumer groups."""

    def __init__(self, url: str, *, maxlen: int = 10_000) -> None:
        self._url = url
        self._maxlen = maxlen
        self._client: redis.Redis | None = None

    @property
    def client(self) -> redis.Redis:
        if self._client is None:
            raise RuntimeError("broker not connected; call connect() first")
        return self._client

    async def connect(self) -> None:
        if self._client is None:
            self._client = redis.from_url(self._url, decode_responses=True)
        # Fail fast if the broker is unreachable.
        await self._client.ping()

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        fields = {"data": json.dumps(payload, separators=(",", ":"))}
        return await self.client.xadd(
            stream, fields, maxlen=self._maxlen, approximate=True
        )

    async def _ensure_group(self, stream: str, group: str) -> None:
        """Create the consumer group, tolerating an already-existing one."""
        try:
            await self.client.xgroup_create(stream, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def consume(
        self,
        stream: str,
        *,
        group: str,
        consumer: str,
        block_ms: int = 5000,
        count: int = 10,
    ) -> AsyncIterator[BrokerMessage]:
        await self._ensure_group(stream, group)
        while True:
            response = await self.client.xreadgroup(
                group, consumer, {stream: ">"}, count=count, block=block_ms
            )
            if not response:
                continue
            for _stream_name, messages in response:
                for message_id, fields in messages:
                    raw = fields.get("data", "{}")
                    try:
                        payload = json.loads(raw)
                    except json.JSONDecodeError:
                        payload = {"_raw": raw}
                    yield BrokerMessage(
                        message_id=message_id, stream=stream, payload=payload
                    )

    async def ack(self, stream: str, group: str, message_id: str) -> None:
        await self.client.xack(stream, group, message_id)

    async def ping(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:
            return False
