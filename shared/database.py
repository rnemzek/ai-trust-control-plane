"""Centralized data-access layer hooking into the containerized Postgres.

Owns the asyncpg connection pool and exposes three concerns used across the
control plane:

* Tenant onboarding + agent registration writes (UOW 03 Task 3.1).
* An immutable audit ledger that records every lifecycle transition
  (``RECEIVED`` ➡️ ``POLICY_CHECKING`` ➡️ ``COMPLETED``) as an append-only row.
* A database-native temporal purge that drops audit rows past the 90-day
  retention boundary, runnable as a background script (``python -m
  shared.database``).

``SCHEMA_SQL`` is an idempotent runtime bootstrap mirroring the canonical
migrations under ``app/database/migrations/`` (001 + 002) so a freshly built
service container is self-sufficient without mounting the migration files.
"""

import asyncio
import json
import logging
import secrets
from datetime import datetime
from typing import Any
from uuid import UUID, uuid5, NAMESPACE_URL

import asyncpg

from shared.config import settings
from shared.logging_utils import log_event

logger = logging.getLogger("database")

# Idempotent schema bootstrap. Mirrors app/database/migrations/001 + 002 so the
# DDL travels inside every image (the migration files are not COPY'd in).
SCHEMA_SQL = """
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS clients (
    id                 UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    name               TEXT         NOT NULL,
    email              TEXT         NOT NULL UNIQUE,
    registration_token TEXT         NOT NULL UNIQUE,
    is_active          BOOLEAN      NOT NULL DEFAULT FALSE,
    onboarded_at       TIMESTAMPTZ,
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS agents (
    id                 UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    client_id          UUID         NOT NULL REFERENCES clients (id) ON DELETE CASCADE,
    name               TEXT         NOT NULL,
    capabilities       JSONB        NOT NULL DEFAULT '[]'::jsonb,
    access_token       TEXT         UNIQUE,
    operational_status TEXT         NOT NULL DEFAULT 'inactive',
    created_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (client_id, name)
);

-- access_token may pre-date this column on older deployments.
ALTER TABLE agents ADD COLUMN IF NOT EXISTS access_token TEXT;

CREATE TABLE IF NOT EXISTS audit_ledger (
    id               BIGSERIAL,
    event_type       TEXT         NOT NULL,
    transaction_id   UUID         NOT NULL,
    client_id        UUID         REFERENCES clients (id) ON DELETE SET NULL,
    agent_id         UUID         REFERENCES agents (id) ON DELETE SET NULL,
    payload_metadata JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ  NOT NULL DEFAULT (NOW() + INTERVAL '90 days'),
    PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_audit_ledger_transaction_id ON audit_ledger (transaction_id);
CREATE INDEX IF NOT EXISTS idx_audit_ledger_expires_at ON audit_ledger (expires_at);

-- Database-native temporal purge: drop everything past its retention boundary.
CREATE OR REPLACE FUNCTION purge_expired_audit_ledger()
RETURNS BIGINT
LANGUAGE plpgsql
AS $$
DECLARE
    purged BIGINT;
BEGIN
    DELETE FROM audit_ledger WHERE expires_at < NOW();
    GET DIAGNOSTICS purged = ROW_COUNT;
    RETURN purged;
END;
$$;
"""


def _as_uuid(value: Any) -> UUID:
    """Coerce an arbitrary correlation id into a stable UUID.

    Trace ids minted at the edge are already ``uuid4`` strings; anything else
    (e.g. a caller-supplied Trace-ID header) is folded into a deterministic
    UUID5 so the ``audit_ledger.transaction_id`` UUID column never rejects it.
    """
    if isinstance(value, UUID):
        return value
    text = str(value)
    try:
        return UUID(text)
    except (ValueError, AttributeError, TypeError):
        return uuid5(NAMESPACE_URL, text)


class Database:
    """asyncpg pool owner exposing onboarding, registration, and audit writes."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._pool: asyncpg.Pool | None = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("database not connected; call connect() first")
        return self._pool

    async def connect(self, *, bootstrap: bool = True) -> None:
        """Open the pool and (optionally) apply the idempotent schema."""
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn, min_size=1, max_size=10, command_timeout=10
            )
        if bootstrap:
            await self.ensure_schema()

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    async def ensure_schema(self) -> None:
        """Apply the idempotent bootstrap DDL."""
        async with self.pool.acquire() as conn:
            await conn.execute(SCHEMA_SQL)

    async def ping(self) -> bool:
        try:
            async with self.pool.acquire() as conn:
                await conn.execute("SELECT 1;")
            return True
        except Exception:
            return False

    # -- Tenant onboarding (Task 3.1) ------------------------------------

    async def onboard_client(self, name: str, email: str) -> dict[str, Any]:
        """Create (or re-fetch) a tenant and return its registration token."""
        token = secrets.token_urlsafe(32)
        row = await self.pool.fetchrow(
            """
            INSERT INTO clients (name, email, registration_token, is_active,
                                 onboarded_at)
            VALUES ($1, $2, $3, TRUE, NOW())
            ON CONFLICT (email) DO UPDATE
                SET name = EXCLUDED.name, updated_at = NOW()
            RETURNING id, name, email, registration_token, is_active;
            """,
            name,
            email,
            token,
        )
        return dict(row)

    async def client_by_token(self, registration_token: str) -> dict[str, Any] | None:
        row = await self.pool.fetchrow(
            "SELECT id, name, email, is_active FROM clients "
            "WHERE registration_token = $1;",
            registration_token,
        )
        return dict(row) if row else None

    # -- Agent registration (Task 3.1) ----------------------------------

    async def register_agent(
        self,
        client_id: UUID,
        name: str,
        capabilities: list[str],
    ) -> dict[str, Any]:
        """Register an agent under a tenant with a fresh secure access token."""
        access_token = secrets.token_urlsafe(32)
        row = await self.pool.fetchrow(
            """
            INSERT INTO agents (client_id, name, capabilities, access_token,
                                operational_status)
            VALUES ($1, $2, $3::jsonb, $4, 'active')
            ON CONFLICT (client_id, name) DO UPDATE
                SET capabilities = EXCLUDED.capabilities,
                    access_token = EXCLUDED.access_token,
                    operational_status = 'active',
                    updated_at = NOW()
            RETURNING id, client_id, name, capabilities, access_token,
                      operational_status;
            """,
            client_id,
            name,
            json.dumps(capabilities),
            access_token,
        )
        return dict(row)

    # -- Audit ledger (Task 3.4) ----------------------------------------

    async def record_audit(
        self,
        event_type: str,
        transaction_id: Any,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Append one immutable audit row for a lifecycle transition.

        ``agent_id``/``client_id`` FKs are intentionally left null: the edge
        correlation id is an opaque string, so identifying context is stored in
        ``payload_metadata`` instead of forcing a foreign-key resolution.
        """
        await self.pool.execute(
            """
            INSERT INTO audit_ledger (event_type, transaction_id, payload_metadata)
            VALUES ($1, $2, $3::jsonb);
            """,
            event_type,
            _as_uuid(transaction_id),
            json.dumps(metadata or {}, default=str),
        )

    # -- Temporal purge (Task 3.4) --------------------------------------

    async def purge_expired(self) -> int:
        """Invoke the database-native purge and return the deleted row count."""
        purged = await self.pool.fetchval("SELECT purge_expired_audit_ledger();")
        return int(purged or 0)


async def _purge_main() -> None:
    """Background script skeleton: connect, purge, report, disconnect."""
    if not settings.database_url:
        raise SystemExit("DATABASE_URL is not configured")
    db = Database(settings.database_url)
    await db.connect()
    try:
        purged = await db.purge_expired()
        log_event(
            logger,
            "audit_ledger_purged",
            retention_days=settings.audit_retention_days,
            purged_rows=purged,
            ran_at=datetime.utcnow().isoformat(),
        )
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(_purge_main())
