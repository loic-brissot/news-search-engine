-- Adaptive scheduling and feed health columns for ctl.feed_poll_state (D5, D8, §6, TASK-22).

ALTER TABLE ctl.feed_poll_state
    ADD COLUMN IF NOT EXISTS poll_interval_seconds INT NOT NULL DEFAULT 300,
    ADD COLUMN IF NOT EXISTS next_poll_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS is_stale BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS first_4xx_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_http_status INT,
    ADD COLUMN IF NOT EXISTS disabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS disabled_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS disabled_reason TEXT;

UPDATE ctl.feed_poll_state
SET poll_interval_seconds = poll_interval_s
WHERE poll_interval_seconds <> poll_interval_s;

UPDATE ctl.feed_poll_state
SET next_poll_at = COALESCE(next_poll_at, updated_at, now())
WHERE next_poll_at IS NULL;

ALTER TABLE ctl.feed_poll_state
    ALTER COLUMN next_poll_at SET DEFAULT now(),
    ALTER COLUMN next_poll_at SET NOT NULL;

CREATE INDEX IF NOT EXISTS idx_feed_poll_state_disabled_next_poll_at
    ON ctl.feed_poll_state (disabled, next_poll_at);

CREATE INDEX IF NOT EXISTS idx_feed_poll_state_first_4xx_at
    ON ctl.feed_poll_state (first_4xx_at)
    WHERE NOT disabled AND first_4xx_at IS NOT NULL;
