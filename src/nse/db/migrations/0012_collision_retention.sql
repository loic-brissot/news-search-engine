-- Collision retention timestamp and partial index for 90-day loser cleanup (D7, §4.4, TASK-28).

ALTER TABLE ctl.article_registry
    ADD COLUMN IF NOT EXISTS superseded_at TIMESTAMPTZ;

UPDATE ctl.article_registry
SET superseded_at = COALESCE(updated_at, created_at, now())
WHERE superseded_by IS NOT NULL
  AND superseded_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_article_registry_superseded_at
    ON ctl.article_registry (superseded_at)
    WHERE superseded_by IS NOT NULL;
