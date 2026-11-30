-- Takedown blocklist for URLs and normalized hosts (D4, §4.4, TASK-23, TASK-36).

CREATE TABLE IF NOT EXISTS ctl.blocklist (
    kind TEXT NOT NULL CHECK (kind IN ('host', 'url')),
    value TEXT NOT NULL CHECK (btrim(value) <> ''),
    reason TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (kind, value)
);

CREATE INDEX IF NOT EXISTS idx_blocklist_created_at
    ON ctl.blocklist (created_at);
