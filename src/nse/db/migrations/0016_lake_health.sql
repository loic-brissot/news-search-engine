-- Per-table Iceberg lake health metrics recorded on daily maintenance and commit runs (§4.4, §6, TASK-34).
-- Read by /v1/stats (TASK-37) and CloudWatch metrics (TASK-38).

CREATE TABLE IF NOT EXISTS ops.lake_health (
    table_name TEXT PRIMARY KEY CHECK (table_name IN ('articles', 'article_bodies', 'url_aliases', 'fetch_log', 'rejections')),
    measured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    watermark TIMESTAMPTZ,
    watermark_lag_hours DOUBLE PRECISION,
    snapshot_count INT NOT NULL DEFAULT 0 CHECK (snapshot_count >= 0),
    closed_partition_max_files INT NOT NULL DEFAULT 0 CHECK (closed_partition_max_files >= 0),
    closed_partition_file_counts JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_compacted_day DATE,
    last_vacuumed_at TIMESTAMPTZ,
    last_ctl_dump_key TEXT,
    last_ctl_dump_at TIMESTAMPTZ
);
