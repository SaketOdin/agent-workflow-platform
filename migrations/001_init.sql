-- Idempotent schema for the run store. Applied on startup by PostgresRunStore.

-- A run is stored as a JSONB document (its checkpoint) plus the columns we filter,
-- index or update out-of-band (status, lease, cancel flag, version for CAS).
CREATE TABLE IF NOT EXISTS runs (
    id                TEXT PRIMARY KEY,
    tenant_id         TEXT             NOT NULL,
    status            TEXT             NOT NULL,
    version           INT              NOT NULL DEFAULT 0,
    client_request_id TEXT,
    cancel_requested  BOOLEAN          NOT NULL DEFAULT FALSE,
    lease_owner       TEXT,
    lease_expires_at  DOUBLE PRECISION,
    doc               JSONB            NOT NULL,
    created_at        DOUBLE PRECISION NOT NULL,
    updated_at        DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS runs_tenant_created_idx ON runs (tenant_id, created_at DESC);
-- Recovery sweeper scans only non-terminal runs: a small partial index.
CREATE INDEX IF NOT EXISTS runs_active_idx ON runs (updated_at)
    WHERE status IN ('queued', 'running');
-- Idempotent run creation (Idempotency-Key header).
CREATE UNIQUE INDEX IF NOT EXISTS runs_client_request_idx ON runs (tenant_id, client_request_id)
    WHERE client_request_id IS NOT NULL;

-- Results of executed tool calls keyed by idempotency key (run_id:tool_use_id).
CREATE TABLE IF NOT EXISTS tool_results (
    key        TEXT PRIMARY KEY,
    run_id     TEXT  NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    outcome    JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Outbox for the send_report tool; the unique key makes delivery idempotent.
CREATE TABLE IF NOT EXISTS reports (
    id              TEXT PRIMARY KEY,
    tenant_id       TEXT NOT NULL,
    run_id          TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    title           TEXT NOT NULL,
    body            TEXT NOT NULL,
    created_at      DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS reports_tenant_idx ON reports (tenant_id, created_at DESC);
