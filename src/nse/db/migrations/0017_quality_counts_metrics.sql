-- Additive quality counter columns on ops.quality_counts for complete §5.2 coverage (TASK-37):
-- articles_staged, lang_checks, summary coverage mix, and date source mix.

ALTER TABLE ops.quality_counts
    ADD COLUMN IF NOT EXISTS articles_staged BIGINT NOT NULL DEFAULT 0 CHECK (articles_staged >= 0),
    ADD COLUMN IF NOT EXISTS lang_checks BIGINT NOT NULL DEFAULT 0 CHECK (lang_checks >= 0),
    ADD COLUMN IF NOT EXISTS summary_rss BIGINT NOT NULL DEFAULT 0 CHECK (summary_rss >= 0),
    ADD COLUMN IF NOT EXISTS summary_meta_description BIGINT NOT NULL DEFAULT 0 CHECK (summary_meta_description >= 0),
    ADD COLUMN IF NOT EXISTS summary_none BIGINT NOT NULL DEFAULT 0 CHECK (summary_none >= 0),
    ADD COLUMN IF NOT EXISTS date_jsonld BIGINT NOT NULL DEFAULT 0 CHECK (date_jsonld >= 0),
    ADD COLUMN IF NOT EXISTS date_html_meta BIGINT NOT NULL DEFAULT 0 CHECK (date_html_meta >= 0),
    ADD COLUMN IF NOT EXISTS date_feed BIGINT NOT NULL DEFAULT 0 CHECK (date_feed >= 0),
    ADD COLUMN IF NOT EXISTS date_warc_date BIGINT NOT NULL DEFAULT 0 CHECK (date_warc_date >= 0),
    ADD COLUMN IF NOT EXISTS date_first_seen BIGINT NOT NULL DEFAULT 0 CHECK (date_first_seen >= 0);
