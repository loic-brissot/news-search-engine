# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
as described in [CONTRIBUTING.md](CONTRIBUTING.md#versioning--releases).

## [Unreleased]

## [0.0.0] - 2026-11-29

### Added
- Repository scaffolding, Python 3.13/uv tooling, static checks, and GitHub Actions CI (#1)
- Local development stack (Postgres 16 + pgvector, moto S3/SQS with staging notifications, local Iceberg SQL catalog), numbered SQL migrations, and single-image container setup (#2)
- Pydantic v2 data contracts with generated JSON Schema, Iceberg, and Postgres schemas, plus drift and additive-compatibility checks (#3)
- Configuration-driven publisher seed and language analyzer loader (`seeds/publishers.yaml`, `seeds/languages.yaml`) (#4)
- Deterministic URL normalization and immutable `article_id` / frozen `published_day` identity registry (#5)
- Local ONNX int8 `intfloat/multilingual-e5-small` embedding module with idempotent export (#6)
- Single-commit-point S3 staging state machine (`ops.staged_log`) and stale-intent sweeper (#7)
- Conditional-GET RSS/Atom feed-poller with content-addressed S3 bronze archive (#8)
- Phase 1 feed-item processor staging searchable snapshots with fingerprint deduplication (#9)
- Serving indexer projecting `written` snapshots into weekly-partitioned `serve.articles` (per-language unaccented FTS + `halfvec(384)` HNSW) (#10)
- `nse-admin` CLI and constant-time SHA-256 Bearer API key management in `ctl.api_keys` (#11)
- FastAPI hybrid search API (`GET /v1/search` with RRF `k=60`, zero query logging) and `GET /healthz` (#12)
- Hourly PyIceberg lake committer with per-table `nse.staging_watermark` snapshots, `lake_gap` guard, and embedded staging-intent sweeper (#13)
- Full M0 local Compose stack (`make dev`), end-to-end vertical-slice integration test, and `v0.0.0` release (#14)

[Unreleased]: https://github.com/loic-brissot/news-search-engine/compare/v0.0.0...HEAD
[0.0.0]: https://github.com/loic-brissot/news-search-engine/releases/tag/v0.0.0
