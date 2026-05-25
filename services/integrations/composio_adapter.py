"""Composio provider adapter.

Subclasses :class:`BaseToolProvider` and maps Composio's native action schemas
and execution signatures onto the control plane's normalized tool schemas.

The adapter never imports the ``composio`` SDK at module load. A client may be
injected (used by tests and for dependency inversion); otherwise a real
``ComposioToolSet`` is constructed lazily on first use. The injected client only
needs to satisfy :class:`SupportsComposio`.
"""

import time
from typing import Any, Protocol, runtime_checkable
from uuid import UUID

from shared.tools_base import (
    BaseToolProvider,
    ExecutionRequest,
    ExecutionResult,
    ExecutionStatus,
    ToolDefinition,
    ToolParameter,
)


@runtime_checkable
class SupportsComposio(Protocol):
    """Minimal surface the adapter requires from a Composio client.

    Mirrors ``composio.ComposioToolSet`` so the real SDK satisfies it
    structurally, while tests can supply a lightweight fake.
    """

    def get_action_schemas(
        self, actions: list[str] | None = None
    ) -> list[Any]:  # pragma: no cover - structural contract
        ...

    def execute_action(
        self, action: str, params: dict[str, Any], entity_id: str = "default"
    ) -> dict[str, Any]:  # pragma: no cover - structural contract
        ...


def _field(obj: Any, key: str, default: Any = None) -> Any:
    """Read ``key`` from either a mapping or an attribute-bearing object.

    Composio schema objects may arrive as Pydantic models or plain dicts;
    this normalizes access across both.
    """
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def _map_tool_definition(raw: Any) -> ToolDefinition:
    """Convert a single Composio action schema into a :class:`ToolDefinition`."""
    name = _field(raw, "name", "")
    description = _field(raw, "description", "") or ""

    # Composio packs arguments in a JSON-schema-like ``parameters`` object.
    params_schema = _field(raw, "parameters", {}) or {}
    properties = _field(params_schema, "properties", {}) or {}
    required = set(_field(params_schema, "required", []) or [])

    parameters: list[ToolParameter] = []
    for param_name, spec in properties.items():
        parameters.append(
            ToolParameter(
                name=param_name,
                type=_field(spec, "type", "string") or "string",
                description=_field(spec, "description"),
                required=param_name in required,
            )
        )

    tags = list(_field(raw, "tags", []) or [])
    app_name = _field(raw, "appName") or _field(raw, "app")
    if app_name and app_name not in tags:
        tags.append(app_name)

    return ToolDefinition(
        name=name,
        description=description,
        parameters=parameters,
        provider=ComposioToolProvider.provider_name,
        provider_tool_id=name,
        tags=tags,
    )


def _map_execution_result(
    transaction_id: UUID,
    tool_name: str,
    raw: dict[str, Any],
    duration_ms: float | None = None,
) -> ExecutionResult:
    """Convert a Composio ``execute_action`` payload into an ExecutionResult."""
    successful = bool(_field(raw, "successful", _field(raw, "success", False)))
    data = _field(raw, "data")
    error = _field(raw, "error")

    if successful:
        output = data if isinstance(data, dict) else {"data": data}
        return ExecutionResult(
            transaction_id=transaction_id,
            tool_name=tool_name,
            status=ExecutionStatus.SUCCESS,
            output=output,
            provider=ComposioToolProvider.provider_name,
            duration_ms=duration_ms,
        )

    return ExecutionResult(
        transaction_id=transaction_id,
        tool_name=tool_name,
        status=ExecutionStatus.ERROR,
        error=str(error) if error else "composio execution failed",
        provider=ComposioToolProvider.provider_name,
        duration_ms=duration_ms,
    )


class ComposioToolProvider(BaseToolProvider):
    """Adapter exposing Composio actions through the normalized provider API."""

    provider_name: str = "composio"

    def __init__(
        self,
        client: SupportsComposio | None = None,
        entity_id: str = "default",
    ) -> None:
        self._client = client
        self._entity_id = entity_id

    def _resolve_client(self) -> SupportsComposio:
        """Return the injected client, lazily constructing the real SDK once."""
        if self._client is not None:
            return self._client
        try:
            from composio import ComposioToolSet  # type: ignore
        except ImportError:  # pragma: no cover - depends on env
            # Composio v3 (the ``composio`` >=1.0 client) dropped ``ComposioToolSet``;
            # fall back to the v3 shim so callers don't need the legacy SDK.
            self._client = ComposioV3Client()
            return self._client
        self._client = ComposioToolSet()
        return self._client

    async def list_tools(self) -> list[ToolDefinition]:
        client = self._resolve_client()
        raw_schemas = client.get_action_schemas()
        return [_map_tool_definition(raw) for raw in raw_schemas]

    async def get_tool(self, tool_name: str) -> ToolDefinition | None:
        client = self._resolve_client()
        raw_schemas = client.get_action_schemas(actions=[tool_name])
        for raw in raw_schemas:
            if _field(raw, "name") == tool_name:
                return _map_tool_definition(raw)
        return None

    async def execute(self, request: ExecutionRequest) -> ExecutionResult:
        client = self._resolve_client()
        started = time.perf_counter()
        try:
            raw = client.execute_action(
                action=request.tool_name,
                params=request.arguments,
                entity_id=self._entity_id,
            )
        except Exception as exc:  # noqa: BLE001 - normalize provider failures
            duration_ms = (time.perf_counter() - started) * 1000.0
            return ExecutionResult(
                transaction_id=request.transaction_id,
                tool_name=request.tool_name,
                status=ExecutionStatus.ERROR,
                error=f"{type(exc).__name__}: {exc}",
                provider=self.provider_name,
                duration_ms=duration_ms,
            )
        duration_ms = (time.perf_counter() - started) * 1000.0
        return _map_execution_result(
            request.transaction_id, request.tool_name, raw, duration_ms
        )


def _to_dict(obj: Any) -> dict[str, Any]:
    """Best-effort coerce a Pydantic model / SDK object into a plain dict."""
    if isinstance(obj, dict):
        return obj
    if hasattr(obj, "model_dump"):
        return obj.model_dump()
    return dict(obj)


class ComposioV3Client:
    """Adapts the Composio **v3** client (``composio`` >=1.0) to
    :class:`SupportsComposio`.

    The legacy ``ComposioToolSet`` (``get_action_schemas`` / ``execute_action``)
    was removed in v3 in favor of a ``Composio()`` client exposing
    ``tools.get_raw_composio_tools`` / ``tools.execute`` with different shapes.
    This shim re-exposes the two legacy methods the adapter depends on, mapping
    the entity concept onto v3's ``user_id`` and normalizing responses back to
    the ``{successful, data, error}`` shape :func:`_map_execution_result` reads.

    The real SDK is imported lazily so importing this module never requires the
    ``composio`` package to be installed.
    """

    def __init__(self, client: Any | None = None, api_key: str | None = None) -> None:
        self._client = client
        self._api_key = api_key

    def _resolve(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            from composio import Composio  # type: ignore
        except ImportError as exc:  # pragma: no cover - depends on env
            raise RuntimeError(
                "composio (v3) is not installed; `pip install composio`."
            ) from exc
        # api_key falls back to the COMPOSIO_API_KEY env var inside the SDK.
        self._client = Composio(api_key=self._api_key) if self._api_key else Composio()
        return self._client

    def get_action_schemas(self, actions: list[str] | None = None) -> list[Any]:
        """Return raw v3 tool schemas mapped onto the legacy schema shape."""
        client = self._resolve()
        raw = client.tools.get_raw_composio_tools(tools=actions)
        schemas: list[dict[str, Any]] = []
        for tool in raw:
            td = _to_dict(tool)
            toolkit = _to_dict(td.get("toolkit") or {})
            schemas.append(
                {
                    # v3 dispatches on ``slug``; expose it as the legacy ``name``.
                    "name": td.get("slug") or td.get("name"),
                    "description": td.get("description", "") or "",
                    "parameters": td.get("input_parameters") or {},
                    "tags": td.get("tags") or [],
                    "appName": toolkit.get("slug") or toolkit.get("name"),
                }
            )
        return schemas

    def execute_action(
        self, action: str, params: dict[str, Any], entity_id: str = "default"
    ) -> dict[str, Any]:
        """Execute via the v3 client, returning the legacy result envelope."""
        client = self._resolve()
        resp = client.tools.execute(
            action,
            params or {},
            # The legacy "entity" is v3's per-user account scope; Composio
            # resolves the connected account for the action's toolkit from it.
            user_id=entity_id,
            # Manual execution requires an explicit toolkit version; skipping the
            # check pins "whatever is current". Production should set
            # COMPOSIO_TOOLKIT_VERSION_<TOOLKIT> instead.
            dangerously_skip_version_check=True,
        )
        return _to_dict(resp)


def build_composio_provider(
    api_key: str | None = None, entity_id: str = "default"
) -> ComposioToolProvider:
    """Construct a live Composio provider backed by the v3 client shim."""
    return ComposioToolProvider(
        client=ComposioV3Client(api_key=api_key), entity_id=entity_id
    )
