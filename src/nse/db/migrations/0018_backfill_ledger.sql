-- Resumable CC-NEWS WARC backfill ledger (D3, §4.1, TASK-40).

CREATE TABLE IF NOT EXISTS ctl.backfill_ledger (
    warc_path        TEXT PRIMARY KEY CHECK (btrim(warc_path) <> ''),
    crawl_day        DATE NOT NULL,
    status           TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'running', 'done', 'failed')),
    attempts         INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_until      TIMESTAMPTZ,
    records_read     BIGINT CHECK (records_read IS NULL OR records_read >= 0),
    records_matched  BIGINT CHECK (records_matched IS NULL OR records_matched >= 0),
    records_staged   BIGINT CHECK (records_staged IS NULL OR records_staged >= 0),
    records_filtered BIGINT CHECK (records_filtered IS NULL OR records_filtered >= 0),
    records_invalid  BIGINT CHECK (records_invalid IS NULL OR records_invalid >= 0),
    last_error       TEXT,
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_backfill_ledger_status_day
    ON ctl.backfill_ledger (status, crawl_day, lease_until);
