"""Environment-sourced configuration shared across microservices.

Every service reads the same strongly-typed settings object so connection
strings, stream names, and log levels stay consistent across the mesh.
"""

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class ServiceSettings(BaseSettings):
    """Per-service runtime configuration parsed from the environment."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # Identity / observability
    service_name: str = Field(default="ai-tcp-service")
    log_level: str = Field(default="INFO")

    # Ingress
    port: int = Field(default=8100)

    # Underlying dependencies
    redis_url: str = Field(default="redis://localhost:6379/0")
    database_url: str | None = Field(default=None)

    # Inter-service stream names
    agent_stream: str = Field(default="agent.requests")
    verdict_stream: str = Field(default="policy.verdicts")
    execute_stream: str = Field(default="integrations.execute")
    result_stream: str = Field(default="integrations.results")
    # Multi-step workflow orchestration (UOW 05)
    workflow_stream: str = Field(default="workflow.requests")
    # Dead-letter queue for stagnant/expired transactions (UOW 05).
    dlq_stream: str = Field(default="requests.dlq")

    # Workflow run state store (Redis), mirrors the status store conventions.
    workflow_key_prefix: str = Field(default="workflow")
    workflow_ttl_seconds: int = Field(default=604_800)  # 7 days

    # DLQ reaper boundaries (UOW 05 Task 5.3).
    # How long a request may sit AWAITING_APPROVAL before it is expired (24h).
    approval_timeout_seconds: int = Field(default=86_400)
    # Generic non-terminal stall ceiling before a request is reaped.
    stale_timeout_seconds: int = Field(default=172_800)  # 48h
    # Max broker delivery attempts before a "fails repeatedly" reap (XPENDING).
    max_delivery_attempts: int = Field(default=5)
    # How often the reaper sweeps for stagnant transactions.
    reaper_interval_seconds: int = Field(default=300)

    # Async egress: status store (Redis) + webhook dispatch
    status_key_prefix: str = Field(default="status")
    status_ttl_seconds: int = Field(default=86_400)
    webhook_timeout_seconds: float = Field(default=10.0)

    # Audit ledger retention boundary (days) for the temporal purge.
    audit_retention_days: int = Field(default=90)

    # Live tool provider (Composio). When the API key is set the integrations
    # worker swaps simulation mode for the real provider; the entity id is the
    # per-user account scope Composio resolves connected accounts from.
    composio_api_key: str | None = Field(default=None)
    composio_entity_id: str = Field(default="default")

    # Admin "eye candy" surfaces (UOW 04)
    # Browser terminal (WS /v1/admin/shell): the constrained pty backend.
    admin_shell_enabled: bool = Field(default=True)
    # Optional shared secret gating the WS shell; when unset, open for local dev.
    admin_shell_token: str | None = Field(default=None)
    # Override the spawned shell command; defaults resolve bash -> sh at runtime.
    admin_shell_command: str | None = Field(default=None)
    # Working directory the constrained shell session is pinned to.
    admin_shell_cwd: str = Field(default="/tmp")
    # Metrics dashboard cost model: USD per 1K request tokens.
    cost_per_1k_tokens: float = Field(default=0.003)


@lru_cache
def get_settings() -> ServiceSettings:
    """Return a cached singleton of the service settings."""
    return ServiceSettings()


settings = get_settings()
