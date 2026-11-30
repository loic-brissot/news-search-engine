-- Serving index projection (serve.articles), per-language unaccented FTS configs,
-- and indexer reconciliation log (ops.indexed_log) (D11, Invariant 5, §4.1, §5.1).

-- 1. Unaccented text-search configurations matching seeds/languages.yaml (en, fr, de).
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_ts_config c
        JOIN pg_namespace n ON n.oid = c.cfgnamespace
        WHERE n.nspname = 'public' AND c.cfgname = 'english_unaccent'
    ) THEN
        CREATE TEXT SEARCH CONFIGURATION public.english_unaccent (COPY = pg_catalog.english);
        ALTER TEXT SEARCH CONFIGURATION public.english_unaccent
            ALTER MAPPING FOR hword, hword_part, word
            WITH unaccent, english_stem;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_ts_config c
        JOIN pg_namespace n ON n.oid = c.cfgnamespace
        WHERE n.nspname = 'public' AND c.cfgname = 'french_unaccent'
    ) THEN
        CREATE TEXT SEARCH CONFIGURATION public.french_unaccent (COPY = pg_catalog.french);
        ALTER TEXT SEARCH CONFIGURATION public.french_unaccent
            ALTER MAPPING FOR hword, hword_part, word
            WITH unaccent, french_stem;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_ts_config c
        JOIN pg_namespace n ON n.oid = c.cfgnamespace
        WHERE n.nspname = 'public' AND c.cfgname = 'german_unaccent'
    ) THEN
        CREATE TEXT SEARCH CONFIGURATION public.german_unaccent (COPY = pg_catalog.german);
        ALTER TEXT SEARCH CONFIGURATION public.german_unaccent
            ALTER MAPPING FOR hword, hword_part, word
            WITH unaccent, german_stem;
    END IF;
END
$$;

-- 2. Disposable serving projection table partitioned weekly by RANGE (published_day).
-- Columns, types, nullability, PK, and partitioning match schemas/postgres/serve_articles.json.
CREATE TABLE IF NOT EXISTS serve.articles (
    article_id TEXT NOT NULL,
    published_day DATE NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    schema_version INTEGER NOT NULL,
    raw_url TEXT NOT NULL,
    canonical_url TEXT,
    url_host TEXT,
    source_id TEXT NOT NULL,
    feed_guid TEXT,
    categories TEXT[] NOT NULL DEFAULT '{}',
    lang TEXT NOT NULL,
    lang_confidence DOUBLE PRECISION NOT NULL,
    lang_source TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT,
    summary_source TEXT NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    published_at_source TEXT NOT NULL,
    updated_at TIMESTAMPTZ,
    first_seen_at TIMESTAMPTZ NOT NULL,
    fetched_at TIMESTAMPTZ,
    staged_at TIMESTAMPTZ NOT NULL,
    indexed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    content_hash TEXT,
    content_quality INTEGER NOT NULL,
    tdm_reserved BOOLEAN NOT NULL DEFAULT false,
    ingest_path TEXT NOT NULL,
    bronze_pointer TEXT NOT NULL,
    feed_bronze_pointer TEXT,
    embedding halfvec(384) NOT NULL,
    embedding_model TEXT NOT NULL,
    embedding_input TEXT NOT NULL,
    search_tsv tsvector NOT NULL,
    duplicate_group_id TEXT,
    pipeline_version TEXT NOT NULL,
    PRIMARY KEY (article_id, published_day)
) PARTITION BY RANGE (published_day);

-- Partitioned indexes automatically propagated to every weekly child partition.
CREATE INDEX IF NOT EXISTS idx_serve_articles_search_tsv
    ON serve.articles USING gin (search_tsv);

CREATE INDEX IF NOT EXISTS idx_serve_articles_embedding_hnsw
    ON serve.articles USING hnsw (embedding halfvec_cosine_ops);

CREATE INDEX IF NOT EXISTS idx_serve_articles_lang_published_at
    ON serve.articles (lang, published_at DESC);

CREATE INDEX IF NOT EXISTS idx_serve_articles_source_published_at
    ON serve.articles (source_id, published_at DESC);

CREATE INDEX IF NOT EXISTS idx_serve_articles_published_at
    ON serve.articles (published_at DESC);

-- 3. Reconciliation log for indexer decisions (written in the same transaction as serve.articles).
CREATE TABLE IF NOT EXISTS ops.indexed_log (
    staging_key TEXT PRIMARY KEY,
    article_id TEXT NOT NULL,
    version BIGINT NOT NULL CHECK (version > 0),
    decision TEXT NOT NULL CHECK (decision IN ('applied', 'deleted', 'skipped_stale')),
    indexed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_indexed_log_article_id_version
    ON ops.indexed_log (article_id, version DESC);
