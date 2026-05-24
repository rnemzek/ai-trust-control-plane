-- Migration 001: Initial schema for the AI Trust Control Plane.
-- Raw PostgreSQL DDL. Idempotent so it can be re-applied safely.

-- Required extension for gen_random_uuid().
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ---------------------------------------------------------------------------
-- clients: tenant onboarding, registration tokens, and active status.
-- ---------------------------------------------------------------------------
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

CREATE INDEX IF NOT EXISTS idx_clients_registration_token ON clients (registration_token);
CREATE INDEX IF NOT EXISTS idx_clients_is_active ON clients (is_active);

-- ---------------------------------------------------------------------------
-- agents: registered agents mapped to a client, with capabilities + status.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS agents (
    id               UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    client_id        UUID         NOT NULL REFERENCES clients (id) ON DELETE CASCADE,
    name             TEXT         NOT NULL,
    capabilities     JSONB        NOT NULL DEFAULT '[]'::jsonb,
    operational_status TEXT       NOT NULL DEFAULT 'inactive',
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (client_id, name)
);

CREATE INDEX IF NOT EXISTS idx_agents_client_id ON agents (client_id);
CREATE INDEX IF NOT EXISTS idx_agents_operational_status ON agents (operational_status);

-- ---------------------------------------------------------------------------
-- audit_ledger: append-only event record with a 90-day retention baseline.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit_ledger (
    id               BIGSERIAL,
    event_type       TEXT         NOT NULL,
    transaction_id   UUID         NOT NULL,
    client_id        UUID         REFERENCES clients (id) ON DELETE SET NULL,
    agent_id         UUID         REFERENCES agents (id) ON DELETE SET NULL,
    payload_metadata JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- 90-day retention baseline; rows past this point are eligible for purge.
    expires_at       TIMESTAMPTZ  NOT NULL DEFAULT (NOW() + INTERVAL '90 days'),
    PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS idx_audit_ledger_transaction_id ON audit_ledger (transaction_id);
CREATE INDEX IF NOT EXISTS idx_audit_ledger_event_type ON audit_ledger (event_type);
CREATE INDEX IF NOT EXISTS idx_audit_ledger_expires_at ON audit_ledger (expires_at);
