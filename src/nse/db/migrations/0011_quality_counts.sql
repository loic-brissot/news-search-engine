-- Per-publisher/language quality counters and outcome reason counters (D8, §5.2, TASK-26, TASK-29, TASK-37).

CREATE TABLE IF NOT EXISTS ops.quality_counts (
    day DATE NOT NULL,
    source_id TEXT NOT NULL,
    lang TEXT NOT NULL,
    pages_fetched BIGINT NOT NULL DEFAULT 0 CHECK (pages_fetched >= 0),
    bodies_stored BIGINT NOT NULL DEFAULT 0 CHECK (bodies_stored >= 0),
    body_too_short BIGINT NOT NULL DEFAULT 0 CHECK (body_too_short >= 0),
    empty_extractions BIGINT NOT NULL DEFAULT 0 CHECK (empty_extractions >= 0),
    lang_disagreement BIGINT NOT NULL DEFAULT 0 CHECK (lang_disagreement >= 0),
    unsupported_language BIGINT NOT NULL DEFAULT 0 CHECK (unsupported_language >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (day, source_id, lang)
);

CREATE INDEX IF NOT EXISTS idx_quality_counts_source_day
    ON ops.quality_counts (source_id, day DESC);

CREATE TABLE IF NOT EXISTS ops.reason_counts (
    day DATE NOT NULL,
    outcome_kind TEXT NOT NULL CHECK (outcome_kind IN ('filtered', 'invalid', 'failed')),
    reason_code TEXT NOT NULL,
    source_id TEXT NOT NULL,
    total_count BIGINT NOT NULL DEFAULT 0 CHECK (total_count >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (day, outcome_kind, reason_code, source_id)
);

CREATE INDEX IF NOT EXISTS idx_reason_counts_day_outcome
    ON ops.reason_counts (day DESC, outcome_kind, reason_code);
