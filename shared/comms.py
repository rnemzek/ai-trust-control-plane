"""Abstracted inter-service event broker interface facade.

Defines the provider-agnostic :class:`BaseEventBroker` contract that every
service uses to publish and consume cross-service events. Concrete drivers (for
example Redis Streams) implement this contract so business code never depends on
a specific broker technology.
"""

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class BrokerMessage(BaseModel):
    """A single normalized message consumed from a broker stream."""

    model_config = ConfigDict(extra="forbid")

    message_id: str
    stream: str
    payload: dict[str, Any] = Field(default_factory=dict)


class BaseEventBroker(ABC):
    """Provider-agnostic publish/subscribe facade over a streaming broker."""

    @abstractmethod
    async def connect(self) -> None:
        """Establish the underlying connection and verify reachability."""
        raise NotImplementedError

    @abstractmethod
    async def close(self) -> None:
        """Release the underlying connection."""
        raise NotImplementedError

    @abstractmethod
    async def publish(self, stream: str, payload: dict[str, Any]) -> str:
        """Append ``payload`` to ``stream`` and return the broker message id."""
        raise NotImplementedError

    @abstractmethod
    def consume(
        self,
        stream: str,
        *,
        group: str,
        consumer: str,
        block_ms: int = 5000,
        count: int = 10,
    ) -> AsyncIterator[BrokerMessage]:
        """Yield messages from ``stream`` for a consumer ``group`` member."""
        raise NotImplementedError

    @abstractmethod
    async def ack(self, stream: str, group: str, message_id: str) -> None:
        """Acknowledge successful processing of ``message_id``."""
        raise NotImplementedError

    @abstractmethod
    async def ping(self) -> bool:
        """Return whether the broker is currently reachable."""
        raise NotImplementedError
