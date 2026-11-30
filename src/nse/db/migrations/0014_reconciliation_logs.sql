-- Reconciliation logs at every pipeline stage (§5.1, TASK-31).
-- Adds ops.emitted_log, ops.lake_applied_log, ops.staged_log.emitted_key,
-- and a retention/tie-out timestamp index on ops.indexed_log.

-- 1. Emitter reconciliation log (feed-poller, article-fetcher, backfill).
-- Written as 'emitted' in the same transaction as the writer's ctl checkpoint
-- before the SQS send, and marked 'sent' on the broker ack.
CREATE TABLE IF NOT EXISTS ops.emitted_log (
    emitted_key TEXT PRIMARY KEY,
    hour TIMESTAMPTZ NOT NULL,
    emitted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at TIMESTAMPTZ,
    state TEXT NOT NULL CHECK (state IN ('emitted', 'sent')),
    emitter TEXT NOT NULL CHECK (emitter IN ('feed_poller', 'article_fetcher', 'backfill')),
    ingest_path TEXT NOT NULL CHECK (ingest_path IN ('live', 'backfill')),
    source_id TEXT NOT NULL,
    article_id TEXT,
    raw_url TEXT,
    bronze_pointer TEXT,
    sqs_message_id TEXT
);

CREATE INDEX IF NOT EXISTS idx_emitted_log_hour_state
    ON ops.emitted_log (hour, state);

CREATE INDEX IF NOT EXISTS idx_emitted_log_emitted_at
    ON ops.emitted_log (emitted_at);

-- 2. Lake committer reconciliation log (per silver table).
-- Written right after each table's Iceberg commit and backfilled from the
-- table's snapshot watermark (nse.staging_watermark) on restart.
CREATE TABLE IF NOT EXISTS ops.lake_applied_log (
    table_name TEXT NOT NULL CHECK (
        table_name IN ('url_aliases', 'article_bodies', 'articles', 'rejections')
    ),
    staging_key TEXT NOT NULL,
    article_id TEXT,
    version BIGINT CHECK (version IS NULL OR version > 0),
    hour TIMESTAMPTZ NOT NULL,
    snapshot_id BIGINT,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    backfilled BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (table_name, staging_key)
);

CREATE INDEX IF NOT EXISTS idx_lake_applied_log_hour_table
    ON ops.lake_applied_log (hour, table_name);

CREATE INDEX IF NOT EXISTS idx_lake_applied_log_applied_at
    ON ops.lake_applied_log (applied_at);

-- 3. Deterministic T1 intake tie-out join key on ops.staged_log.
ALTER TABLE ops.staged_log
    ADD COLUMN IF NOT EXISTS emitted_key TEXT;

CREATE INDEX IF NOT EXISTS idx_staged_log_emitted_key
    ON ops.staged_log (emitted_key)
    WHERE emitted_key IS NOT NULL;

-- 4. Timestamp index on ops.indexed_log for 7-day retention cleanup and T2 tie-out.
CREATE INDEX IF NOT EXISTS idx_indexed_log_indexed_at
    ON ops.indexed_log (indexed_at);
