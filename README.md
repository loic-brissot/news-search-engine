# Project overview

A news search engine for humans and AI agents.

Executive summary:

- Indexes English, French and German news from ~60 curated publishers (RSS, live) and 1–2 days of [Common Crawl CC-NEWS](https://commoncrawl.org/blog/news-dataset-available) (backfill).
- Targets: p95 search latency < 1 s server-side, articles searchable < 15 min after they appear in a publisher feed, ≤ $20/week of AWS.
- Serves a REST API for agents (API keys) and a minimal web UI (Basic auth), plus `/v1/stats` for pipeline observability.
- The accent is on the data layer: stable article identity across ingestion phases, an idempotent pipeline with one commit point, explicit error routing, layer-to-layer reconciliation, an Iceberg lakehouse with per-table idempotent, resumable commits and maintenance, and retention and takedown by design.

Status: **M3 (`v3.0.0`) — Data hygiene, reconciliation, takedown, lake maintenance, `/v1/stats`, and CloudWatch alarms on AWS** (hourly tie-outs `T1`–`T4`, daily Iceberg compaction/`VACUUM`, Postgres retention & rebuild/restore, URL/host takedown, and `NewsSearchEngine` alarms via `make deploy && make tunnel`). Documentation:
- [Tier 1 architecture](docs/architecture.md), what gets built;
- [next steps](docs/architecture-next-steps.md);
- [production candidates](docs/architecture-production.md);
- [decision log](docs/decision-log.md).

# Core design decisions

- **Curated seed instead of an open crawl**: quality and politeness by construction. Request starts per host are spaced by an interval claimed atomically in Postgres; robots.txt and TDM opt-outs are respected.
- **Two-phase indexing**: an article is searchable from its feed item within minutes, then enriched with full text when its page is fetched. Its ID is assigned once from the first URL seen; later URL forms (redirects, `rel=canonical`) become aliases.
- **One commit point**: every processed article is staged to S3 as a write-once full snapshot, under a staging intent committed in Postgres first; consumers apply only intents marked `written`. S3 events feed the search indexer. The lake committer reads closed staging hours and stores its progress inside each Iceberg commit.
- **Reconciliation**: hourly tie-outs between emitted items, staged snapshots, indexed rows and lake rows, with automatic replay on divergence.
- **The search index is disposable**: Postgres `serve.articles` is a projection of the Iceberg silver layer and can be rebuilt from it (API keys live in `ctl` and survive a rebuild).
- **Three outcomes for bad input**: filtered (counter), invalid (quarantine with reason code), failed (dead-letter queue).
- **Legal posture**: full text is kept internally for 30 days for indexing only. Users get title, link, source, date and a publisher-authored summary (RSS description or meta description, never the article body).
- **Lean runtime**: one EC2 node running Docker Compose workers, with real S3, SQS + DLQs and Glue, and no public ingress (access through SSM port forwarding).
- **Hybrid retrieval**: Postgres full-text search + multilingual embeddings (local e5 model), fused with RRF, re-scored for recency and source quality. Identical copies are collapsed.

# Architecture overview

```
RSS feeds ──▶ feed-poller ──▶ SQS process ──▶ processor ──▶ S3 staging (commit point)
                                   ▲              │               │              │
publisher pages ◀── article-fetcher ◀── SQS article-fetch      S3 event     hourly, watermark
CC-NEWS ──▶ backfill (one-off job) ─────────────────────────────▶│              │
                                                                  ▼              ▼
                                              indexer ──▶ Postgres FTS    Iceberg silver
                                                          + pgvector      (Glue + S3)
                                                              │
                                  SSM port forwarding ──▶ FastAPI: REST · UI · /v1/stats

All workers, Postgres and the API run as Docker Compose services on one EC2 node.
```

More details in [docs/architecture.md](docs/architecture.md).

# Project structure

```
docs/       architecture (Tier 1, next steps, production), decision log, requirements, runbooks
infra/      Terraform (bootstrap, envs/dev, modules)
deploy/     Docker Compose file and entrypoints
seeds/      publisher, feed and article-host list
src/nse/    contracts, urls, embeddings, workers, backfill, lake, api, admin
tests/      unit, contracts, integration, ranking, fixtures
backlog/    Backlog.md tasks
```

Contribution workflow, testing and release process: [CONTRIBUTING.md](CONTRIBUTING.md).
