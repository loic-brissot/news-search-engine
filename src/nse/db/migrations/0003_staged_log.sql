-- Staging intent state machine log (Invariant 1, §4.1, §5.1).

CREATE TABLE IF NOT EXISTS ops.staged_log (
    staging_key TEXT PRIMARY KEY,
    article_id TEXT NOT NULL REFERENCES ctl.article_registry(article_id),
    version BIGINT NOT NULL CHECK (version > 0),
    hour TIMESTAMPTZ NOT NULL,
    path TEXT NOT NULL CHECK (path IN ('live', 'backfill')),
    state TEXT NOT NULL CHECK (state IN ('intended', 'written', 'abandoned')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    written_at TIMESTAMPTZ,
    UNIQUE (article_id, version)
);

CREATE INDEX IF NOT EXISTS idx_staged_log_state_created_at
    ON ops.staged_log (state, created_at);

CREATE INDEX IF NOT EXISTS idx_staged_log_hour_state
    ON ops.staged_log (hour, state);

CREATE INDEX IF NOT EXISTS idx_staged_log_article_id_version
    ON ops.staged_log (article_id, version DESC);
