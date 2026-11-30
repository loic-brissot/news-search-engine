-- Per-host politeness state: robots.txt cache, TDM opt-out, atomic slot spacing, and circuit breaker (D4, D5, §4.1, TASK-21).

CREATE TABLE IF NOT EXISTS ctl.host_state (
    host TEXT PRIMARY KEY CHECK (
        btrim(host) <> ''
        AND host = lower(btrim(host))
        AND right(host, 1) <> '.'
    ),
    robots_txt TEXT,
    robots_fetched_at TIMESTAMPTZ,
    robots_expires_at TIMESTAMPTZ,
    crawl_delay_s DOUBLE PRECISION NOT NULL DEFAULT 5.0 CHECK (crawl_delay_s >= 0.0),
    tdm_reserved BOOLEAN NOT NULL DEFAULT FALSE,
    tdm_checked_at TIMESTAMPTZ,
    tdm_expires_at TIMESTAMPTZ,
    tdm_source TEXT CHECK (tdm_source IS NULL OR tdm_source IN ('well_known', 'header', 'none')),
    tdmrep_json TEXT,
    next_allowed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_claimed_at TIMESTAMPTZ,
    consecutive_failures INT NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    breaker_open_until TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_host_state_next_allowed_at
    ON ctl.host_state (next_allowed_at);

CREATE INDEX IF NOT EXISTS idx_host_state_breaker_open_until
    ON ctl.host_state (breaker_open_until)
    WHERE breaker_open_until IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_host_state_tdm_reserved
    ON ctl.host_state (tdm_reserved)
    WHERE tdm_reserved;
