-- Phase 2 outbox lifecycle, re-check scheduling, and content_hash tracking (D5, §4.1, TASK-24).

DO $$
DECLARE
    constraint_name TEXT;
BEGIN
    FOR constraint_name IN
        SELECT c.conname
        FROM pg_constraint AS c
        JOIN pg_class AS t ON t.oid = c.conrelid
        JOIN pg_namespace AS n ON n.oid = t.relnamespace
        WHERE n.nspname = 'ctl'
          AND t.relname = 'article_registry'
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) LIKE '%phase2_state%'
    LOOP
        EXECUTE format('ALTER TABLE ctl.article_registry DROP CONSTRAINT %I;', constraint_name);
    END LOOP;
END $$;

ALTER TABLE ctl.article_registry
    ADD CONSTRAINT article_registry_phase2_state_check CHECK (
        phase2_state IS NULL
        OR phase2_state IN (
            'none',
            'pending',
            'enqueued',
            'done',
            'recheck_enqueued',
            'frozen',
            'skipped'
        )
    );

ALTER TABLE ctl.article_registry
    ADD COLUMN IF NOT EXISTS phase2_due_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS phase2_enqueued_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS phase2_updated_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS phase2_recheck_done BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS last_body_content_hash TEXT;

UPDATE ctl.article_registry
SET phase2_updated_at = COALESCE(updated_at, created_at, now())
WHERE phase2_state IS NOT NULL
  AND phase2_updated_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_article_registry_phase2_state_updated_at
    ON ctl.article_registry (phase2_state, phase2_updated_at)
    WHERE superseded_by IS NULL
      AND phase2_state IN ('pending', 'enqueued', 'recheck_enqueued');

CREATE INDEX IF NOT EXISTS idx_article_registry_phase2_due_at
    ON ctl.article_registry (phase2_due_at)
    WHERE superseded_by IS NULL
      AND phase2_state = 'done'
      AND NOT phase2_recheck_done
      AND phase2_due_at IS NOT NULL;
