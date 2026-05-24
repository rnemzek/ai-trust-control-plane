-- Migration 002: Audit ledger retention + agent access tokens (UOW 03).
-- Raw PostgreSQL DDL. Idempotent so it can be re-applied safely.
-- Canonical source-of-truth; shared/database.py carries a runtime mirror of
-- this DDL so service containers can self-bootstrap without the file mounted.

-- ---------------------------------------------------------------------------
-- agents: secure access tokens minted at registration time.
-- ---------------------------------------------------------------------------
ALTER TABLE agents ADD COLUMN IF NOT EXISTS access_token TEXT;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'agents_access_token_key'
    ) THEN
        ALTER TABLE agents ADD CONSTRAINT agents_access_token_key
            UNIQUE (access_token);
    END IF;
END;
$$;

-- ---------------------------------------------------------------------------
-- audit_ledger: database-native temporal purge for the 90-day retention
-- boundary. Rows carry an `expires_at` (NOW() + 90 days) set at insert time;
-- this function drops everything past that boundary in a single set-based
-- statement and returns the number of rows reclaimed. Intended to be invoked
-- on a schedule (cron / pg_cron) or via `python -m shared.database`.
--
-- Production evolution path: range-partition audit_ledger by month on
-- created_at and DROP whole partitions instead of row-wise DELETE.
-- ---------------------------------------------------------------------------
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
