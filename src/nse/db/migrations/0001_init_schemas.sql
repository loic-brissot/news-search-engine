-- Initial extensions and schemas for News Search Engine (D11).
-- ctl: control plane (feeds, host state, article registry, URL aliases, API keys, backfill ledger)
-- serve: serving index projection (articles with FTS + pgvector)
-- ops: reconciliation logs and quality counters

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS unaccent;

CREATE SCHEMA IF NOT EXISTS ctl;
CREATE SCHEMA IF NOT EXISTS serve;
CREATE SCHEMA IF NOT EXISTS ops;
