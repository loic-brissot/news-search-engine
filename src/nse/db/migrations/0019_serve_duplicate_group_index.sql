-- Index serve.articles(duplicate_group_id) for fast duplicate-group lookup in search (D13, TASK-42).

CREATE INDEX IF NOT EXISTS idx_serve_articles_duplicate_group_id
    ON serve.articles (duplicate_group_id)
    WHERE duplicate_group_id IS NOT NULL;
