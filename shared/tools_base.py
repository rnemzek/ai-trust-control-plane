"""Provider-agnostic tool integration interfaces shared across microservices.

Defines the abstract :class:`BaseToolProvider` contract together with the
normalized Pydantic v2 schemas (:class:`ToolDefinition`,
:class:`ExecutionRequest`, :class:`ExecutionResult`) that decouple every service
from any single provider's native tool catalog or execution format.
"""

from abc import ABC, abstractmethod
from datetime import datetime, timezone
from enum import Enum
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


def _utcnow() -> datetime:
    """Timezone-aware UTC timestamp, matching the shared logging convention."""
    return datetime.now(timezone.utc)


class ToolParameter(BaseModel):
    """A single normalized parameter accepted by a tool."""

    model_config = ConfigDict(extra="forbid")

    name: str
    type: str = "string"
    description: str | None = None
    required: bool = False


class ToolDefinition(BaseModel):
    """Provider-agnostic description of an invokable tool."""

    model_config = ConfigDict(extra="forbid")

    name: str
    description: str = ""
    parameters: list[ToolParameter] = Field(default_factory=list)
    provider: str
    # Opaque provider-native identifier the adapter uses to dispatch execution.
    provider_tool_id: str | None = None
    tags: list[str] = Field(default_factory=list)


class ExecutionRequest(BaseModel):
    """Normalized request to execute a tool through some provider."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID = Field(default_factory=uuid4)
    agent_id: str
    tool_name: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    # Optional explicit provider hint; resolved by the active adapter otherwise.
    provider: str | None = None
    # Correlation id stamped at the edge; carried end-to-end for tracing.
    trace_id: str | None = None
    created_at: datetime = Field(default_factory=_utcnow)


class ExecutionStatus(str, Enum):
    """Terminal outcome status of a single tool execution."""

    SUCCESS = "SUCCESS"
    ERROR = "ERROR"


class ExecutionResult(BaseModel):
    """Normalized result of a tool execution."""

    model_config = ConfigDict(extra="forbid")

    transaction_id: UUID
    tool_name: str
    status: ExecutionStatus
    output: dict[str, Any] | None = None
    error: str | None = None
    provider: str | None = None
    # Wall-clock duration of the provider call, in milliseconds.
    duration_ms: float | None = None
    completed_at: datetime = Field(default_factory=_utcnow)


class BaseToolProvider(ABC):
    """Abstract base for third-party tool integration adapters.

    Concrete providers translate between their native tool catalog/execution
    signatures and the normalized schemas defined above so the rest of the
    control plane never depends on a provider-specific format.
    """

    #: Stable provider identifier (e.g. ``"composio"``). Overridden by subclasses.
    provider_name: str = "base"

    @abstractmethod
    async def list_tools(self) -> list[ToolDefinition]:
        """Return the provider's available tools as normalized definitions."""
        raise NotImplementedError

    @abstractmethod
    async def get_tool(self, tool_name: str) -> ToolDefinition | None:
        """Return a single normalized tool definition, or ``None`` if unknown."""
        raise NotImplementedError

    @abstractmethod
    async def execute(self, request: ExecutionRequest) -> ExecutionResult:
        """Execute a tool and return a normalized :class:`ExecutionResult`."""
        raise NotImplementedError
