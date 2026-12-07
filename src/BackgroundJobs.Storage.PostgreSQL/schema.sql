-- Run this once before switching to PostgreSQL storage (safe to re-run: every statement is IF NOT EXISTS).
--   psql "$CONNECTION_STRING" -f src/BackgroundJobs.Storage.PostgreSQL/schema.sql

CREATE TABLE IF NOT EXISTS background_jobs (
    id                     TEXT PRIMARY KEY,
    type_name              TEXT NOT NULL,
    method_name            TEXT NOT NULL,
    parameter_type_names   TEXT NOT NULL,
    arguments_json         TEXT NOT NULL,
    queue                  TEXT NOT NULL DEFAULT 'default',
    priority               INT  NOT NULL DEFAULT 1,
    status                 INT  NOT NULL DEFAULT 0,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    scheduled_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at             TIMESTAMPTZ,
    completed_at           TIMESTAMPTZ,
    retry_count            INT NOT NULL DEFAULT 0,
    max_retries            INT NOT NULL DEFAULT 3,
    last_error             TEXT,
    recurring_job_id       TEXT,
    idempotency_key        TEXT UNIQUE,
    claimed_by             TEXT,
    lease_expires_at       TIMESTAMPTZ,
    lease_token            UUID
);

-- Fencing token, new on every claim (for tables created before the column existed).
ALTER TABLE background_jobs ADD COLUMN IF NOT EXISTS lease_token UUID;

-- Partial index for due work (status 0 = Scheduled, 4 = AwaitingRetry).
-- Only indexes rows the worker actually cares about, so polling stays fast
-- even with millions of completed jobs in the table.
CREATE INDEX IF NOT EXISTS idx_bg_jobs_poll
    ON background_jobs (queue, status, scheduled_at)
    WHERE status IN (0, 4);

-- Partial index for lease re-claim (status 1 = Processing, ordered by lease expiry).
CREATE INDEX IF NOT EXISTS idx_bg_jobs_lease
    ON background_jobs (lease_expires_at)
    WHERE status = 1;

CREATE TABLE IF NOT EXISTS background_jobs_recurring (
    id                     TEXT PRIMARY KEY,
    type_name              TEXT NOT NULL,
    method_name            TEXT NOT NULL,
    parameter_type_names   TEXT NOT NULL,
    arguments_json         TEXT NOT NULL,
    cron_expression        TEXT NOT NULL,
    timezone_id            TEXT NOT NULL DEFAULT 'UTC',
    queue                  TEXT NOT NULL DEFAULT 'default',
    next_run_at            TIMESTAMPTZ,
    last_run_at            TIMESTAMPTZ
);
