-- Per-feed conditional GET poll state and seen-item fingerprints (D2, D5, TASK-8).

CREATE TABLE IF NOT EXISTS ctl.feed_poll_state (
    feed_url TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    etag TEXT,
    last_modified TEXT,
    last_body_sha256 TEXT,
    last_polled_at TIMESTAMPTZ,
    last_http_status INT,
    next_poll_at TIMESTAMPTZ,
    poll_interval_s INT NOT NULL DEFAULT 300,
    consecutive_failures INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ctl.feed_seen_items (
    feed_url TEXT NOT NULL REFERENCES ctl.feed_poll_state(feed_url) ON DELETE CASCADE,
    item_key TEXT NOT NULL,
    item_fingerprint TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (feed_url, item_key)
);

CREATE INDEX IF NOT EXISTS idx_feed_poll_state_source_id
    ON ctl.feed_poll_state (source_id);

CREATE INDEX IF NOT EXISTS idx_feed_poll_state_next_poll_at
    ON ctl.feed_poll_state (next_poll_at);

CREATE INDEX IF NOT EXISTS idx_feed_seen_items_last_seen_at
    ON ctl.feed_seen_items (last_seen_at);
