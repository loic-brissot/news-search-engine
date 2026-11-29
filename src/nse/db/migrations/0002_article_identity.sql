-- Immutable article identity registry and URL alias table (D7, §4.1, §4.2).

CREATE TABLE IF NOT EXISTS ctl.article_registry (
    article_id TEXT PRIMARY KEY,
    published_day DATE NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL,
    source_id TEXT NOT NULL,
    raw_url TEXT NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    last_staged_key TEXT,
    inflight_staging_key TEXT,
    phase2_state TEXT CHECK (
        phase2_state IS NULL OR phase2_state IN ('pending', 'enqueued', 'done', 'skipped')
    ),
    phase2_due_at TIMESTAMPTZ,
    superseded_by TEXT,
    feed_fingerprint TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ctl.url_aliases (
    alias_hash TEXT PRIMARY KEY,
    url TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('raw', 'redirect', 'canonical')),
    article_id TEXT NOT NULL REFERENCES ctl.article_registry(article_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_url_aliases_article_id
    ON ctl.url_aliases (article_id);

CREATE INDEX IF NOT EXISTS idx_article_registry_published_day
    ON ctl.article_registry (published_day);
