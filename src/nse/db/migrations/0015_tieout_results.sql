-- Hourly reconciliation tie-out results (T1-T4) for /v1/stats and alerting (§5.1, TASK-32).
-- Kept for 7 days alongside other ops reconciliation logs.

CREATE TABLE IF NOT EXISTS ops.tieout_results (
    hour TIMESTAMPTZ NOT NULL,
    tieout TEXT NOT NULL CHECK (tieout IN ('T1', 'T2', 'T3', 'T4')),
    evaluated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    total_keys BIGINT NOT NULL DEFAULT 0 CHECK (total_keys >= 0),
    terminal_count BIGINT NOT NULL DEFAULT 0 CHECK (terminal_count >= 0),
    in_flight_count BIGINT NOT NULL DEFAULT 0 CHECK (in_flight_count >= 0),
    divergent_count BIGINT NOT NULL DEFAULT 0 CHECK (divergent_count >= 0),
    divergence_threshold DOUBLE PRECISION NOT NULL DEFAULT 5.0,
    recon_divergence BOOLEAN NOT NULL DEFAULT FALSE,
    replayed_count BIGINT NOT NULL DEFAULT 0 CHECK (replayed_count >= 0),
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (hour, tieout)
);

CREATE INDEX IF NOT EXISTS idx_tieout_results_hour_tieout
    ON ops.tieout_results (hour DESC, tieout);
