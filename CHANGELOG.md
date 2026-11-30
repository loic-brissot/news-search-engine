# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
as described in [CONTRIBUTING.md](CONTRIBUTING.md#versioning--releases).

## [Unreleased]

## [5.0.0] - 2026-11-30

### Added
- Public CloudFront HTTPS distribution (`*.cloudfront.net`) forwarding `/v1/*`, `/healthz`, and `/` with dynamic caching disabled, `Authorization` and query-string forwarding, and `make public-url` (#50)
- CloudFront-only EC2 origin security group (AWS managed prefix list) and Terraform-managed `/nse/origin_verify_secret` custom header injection (#50)
- Constant-time `X-Origin-Verify` header enforcement (`HTTP 403` on mismatch/missing) and per-API-key / per-IP token-bucket rate limiting (`HTTP 429` with `Retry-After`) in FastAPI (#51)
- External evaluator sharing workflow: `make rotate-ui-credentials` (SSM + atomic `.env` update without Terraform redeploy), public HTTPS checks in `make smoke`, and [`docs/runbooks/public-sharing.md`](docs/runbooks/public-sharing.md) (#52)

### Changed
- Polished `README.md` for public portfolio release with end-to-end Mermaid diagram, live CloudFront quickstart, concrete `src/nse/` engineering-pillar pointers, measured AWS M4/M5 results, security boundary, and Tier 1–3 evolution path (#53)

## [4.0.0] - 2026-11-30

### Added
- Resumable CC-NEWS backfill (`backfill prepare` WARC ledger + host `robots.txt`/TDM pre-resolution, and `backfill run` streaming with `stale_in_crawl` filtering) (#43, #44)
- Exact-duplicate grouping by body `content_hash` in Postgres `serve.articles` (#45)
- Full `GET /v1/search` hybrid ranking with pushed-down filters (`lang`, `source`, `from`, `to`), RRF + recency + source prior, host cap, cursor pagination, `debug=true`, and `GET /v1/articles/{id}` (#46)
- In-process TTL caches for search results (2 min) and query embeddings (24 h) with zero raw-query retention (#47)
- Golden-query ranking regression suite (`tests/ranking/golden.yaml`, `make test-ranking`) verifying recall@10, nDCG@10, and exact-duplicate collapse (#48)
- Basic-auth server-rendered search UI (Jinja + HTMX) behind constant-time SSM credentials (#49)

### Changed
- Refreshed `README.md` with Tier 1 built status, API/UI quickstarts, deferred scope summary, and verified internal documentation links across `README.md`, `CONTRIBUTING.md`, and `docs/`

## [3.0.0] - 2026-11-30

### Added
- Reconciliation logs (`ops.emitted_log`, `ops.indexed_log`, `ops.lake_applied_log`) at every pipeline stage (#34)
- Hourly tie-outs `T1`–`T4` with automatic `T2` serving replay and `ops.tieout_results` persistence (#35)
- Lake crash-replay safety (per-table watermarks, `lake_applied_log` backfill) and manual `nse-admin lake replay --hour` (#36)
- Daily lake maintenance at 03:05 UTC: partition compaction, Iceberg retention deletes, Athena `VACUUM`, `ops.lake_health` metrics, and daily `ctl` dump to S3 (#37)
- Postgres retention (`serve.articles` weekly `DROP PARTITION`, `ctl` > 90d cleanup, `ops` > 7d cleanup) and `nse-admin serve rebuild` / `nse-admin ctl restore` (#38)
- Takedown by URL or host (`ctl.blocklist`, tombstones across `serve` and `silver`, bronze/quarantine/staging S3 deletion, and `blocked` filtering on replay) (#39)
- Quality counters (`ops.quality_counts`) and authenticated `GET /v1/stats` observability endpoint (#40)
- CloudWatch custom metrics (`NewsSearchEngine`), Tier 1 alarms, and freshness/queue-age `make smoke` checks (#41)

## [2.0.0] - 2026-11-30

### Added
- Full curated publisher seed (`79` publishers, `165` RSS/Atom feeds across `en`, `fr`, and `de`) (#23)
- Politeness library with `robots.txt` (`protego`), TDM reservation opt-out detection, atomic Postgres host start slots (`ctl.host_state`), and per-host circuit breakers (#24)
- `article-fetcher` worker with atomic host-slot spacing (`max(Crawl-delay, 5s)`), SQS `DelaySeconds` deferrals, and `host_budget_exceeded` cap (#26)
- Phase 2 outbox state machine (`ctl.article_registry.phase2_state`), outbox sweeper, and +24h correction re-checks (#27)
- HTML extraction (`trafilatura`, JSON-LD, meta tags, D3 HTTP/meta/`charset-normalizer` decoding with `ISO-8859-1` → `windows-1252`) and golden publisher fixtures (#28)
- Language identification with fastText `lid.176.ftz` and confidence/declared/seed fallback rules (#29)
- Field merge rules and Phase 2 enrichment of the same `article_id` (`content_quality = 3`, body storage, preserved RSS summary and `published_day`) (#30)
- Identity collision resolution, survivor choice, alias repointing, and tombstones across `serve.articles` and Iceberg `silver` (#31)
- Phase-aware validation, `ops.outcome_log`, `ops.quality_counts`, `ops.reason_counts`, and filtered/invalid/DLQ outcome routing (#32)

### Changed
- Adaptive feed-poller scheduling (2–10 min healthy interval, 60 min error backoff), unparsable feed quarantine, and feed health tracking (#25)

## [1.0.0] - 2026-11-30

### Added
- Terraform remote state bootstrap (`nse-tfstate-*`), `aws_profile` / MFA verification (`scripts/check_aws_auth.sh`), infrastructure linting (`terraform fmt`, `validate`, `tflint`, `trivy`), and tag enforcement (`scripts/check_tags.py`) (#18)
- Terraform S3 buckets (`bronze`, `staging`, `quarantine`, `lake`) with Block Public Access, SSE-S3, lifecycle rules, S3-to-SQS staging notifications (`nse-index-live`, `nse-index-backfill`), SQS queues with DLQs, and AWS Glue `silver` database (#19)
- Terraform VPC/egress-only security group, encrypted EC2 `t4g.medium` runtime node (`eu-west-1`) with SSM Session Manager access, scoped IAM instance role, ECR repository, SSM secrets, CloudWatch log groups/alarms, and $20/week AWS Budget (#20)
- Production Docker Compose runtime (`deploy/compose.yaml`) and AWS operator CLI tooling (`make deploy`, `make tunnel`, `make smoke`, `make cost`, `make logs`, `make admin`, `make ui-credentials`, `make destroy`) with deployment runbooks (#21)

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

[Unreleased]: https://github.com/loic-brissot/news-search-engine/compare/v5.0.0...HEAD
[5.0.0]: https://github.com/loic-brissot/news-search-engine/compare/v4.0.0...v5.0.0
[4.0.0]: https://github.com/loic-brissot/news-search-engine/compare/v3.0.0...v4.0.0
[3.0.0]: https://github.com/loic-brissot/news-search-engine/compare/v2.0.0...v3.0.0
[2.0.0]: https://github.com/loic-brissot/news-search-engine/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/loic-brissot/news-search-engine/compare/v0.0.0...v1.0.0
[0.0.0]: https://github.com/loic-brissot/news-search-engine/releases/tag/v0.0.0
