-- Idempotent terminal outcome log for filtered/invalid items and silver.rejections feed (D8, §5.1, TASK-29).

CREATE TABLE IF NOT EXISTS ops.outcome_log (
    outcome_key TEXT PRIMARY KEY,
    hour TIMESTAMPTZ NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ingest_path TEXT NOT NULL CHECK (ingest_path IN ('live', 'backfill')),
    outcome_kind TEXT NOT NULL CHECK (outcome_kind IN ('filtered', 'invalid')),
    reason_code TEXT NOT NULL,
    stage TEXT NOT NULL DEFAULT 'validate',
    source_id TEXT NOT NULL,
    host TEXT,
    raw_url TEXT,
    article_id TEXT,
    emitted_key TEXT,
    bronze_pointer TEXT,
    quarantine_pointer TEXT,
    detail TEXT,
    pipeline_version TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outcome_log_hour_kind
    ON ops.outcome_log (hour, outcome_kind);

CREATE INDEX IF NOT EXISTS idx_outcome_log_occurred_at
    ON ops.outcome_log (occurred_at);

CREATE INDEX IF NOT EXISTS idx_outcome_log_emitted_key
    ON ops.outcome_log (emitted_key)
    WHERE emitted_key IS NOT NULL;
