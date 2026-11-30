# Project overview

A news search engine for humans and AI agents.

Executive summary:

- Indexes English, French and German news from ~60 curated publishers (RSS, live) and 1–2 days of [Common Crawl CC-NEWS](https://commoncrawl.org/blog/news-dataset-available) (backfill).
- Targets: p95 search latency < 1 s server-side, articles searchable < 15 min after they appear in a publisher feed, ≤ $20/week of AWS.
- Serves a REST API for agents (API keys) and a minimal web UI (Basic auth), plus `/v1/stats` for pipeline observability.
- The accent is on the data layer: stable article identity across ingestion phases, an idempotent pipeline with one commit point, explicit error routing, layer-to-layer reconciliation, an Iceberg lakehouse with per-table idempotent, resumable commits and maintenance, and retention and takedown by design.

Status: **Tier 1 built (M0–M4, `v4.0.0`)** — live RSS/Atom collection (79 publishers, 165 feeds across `en`/`fr`/`de`), 1–2 days of Common Crawl `CC-NEWS` backfill, two-phase indexing with exact-duplicate grouping, hybrid FTS + `e5-small` RRF ranking, Basic-auth search UI, `/v1/stats`, hourly reconciliation (`T1`–`T4`), Iceberg lake maintenance, retention & takedown, and CloudWatch alarms on AWS. Documentation:
- [Tier 1 architecture](docs/architecture.md), what is built;
- [next steps](docs/architecture-next-steps.md), what to build next when a Tier 1 limit is hit;
- [production candidates](docs/architecture-production.md);
- [decision log](docs/decision-log.md);
- [brief](docs/brief.md).

# Quickstart

Tier 1 has no public ingress; access the AWS node over SSM port forwarding (`localhost:8000`). For local development against Docker Compose, run `make dev` instead of `make tunnel`.

## API quickstart

1. Open an SSM tunnel to the node (in one terminal):
   ```bash
   make tunnel
   ```
2. Create an API key (shown once):
   ```bash
   make admin ARGS="apikey create --owner agent-demo"
   ```
3. Search or inspect pipeline health with `curl`:
   ```bash
   curl -fsS -H "Authorization: Bearer <API_KEY>" \
     "http://localhost:8000/v1/search?q=european+economy&lang=en&limit=5"

   curl -fsS -H "Authorization: Bearer <API_KEY>" \
     "http://localhost:8000/v1/stats"
   ```

## UI quickstart

1. Open the SSM tunnel (`localhost:8000`):
   ```bash
   make tunnel
   ```
2. Print the HTTP Basic auth credentials generated in SSM Parameter Store:
   ```bash
   make ui-credentials
   ```
3. Open [http://localhost:8000/](http://localhost:8000/) in a browser and sign in with those credentials.

# What was left out (and why)

In line with the [brief](docs/brief.md), Tier 1 focuses on data hygiene, identity, idempotency, reconciliation, and cost control (≤ $20/week). The following capabilities were deliberately deferred and are documented with their adoption triggers in [docs/architecture-next-steps.md](docs/architecture-next-steps.md):

- **Public HTTPS ingress & user accounts**: Tier 1 exposes no public ports (`make tunnel` over SSM) and uses HTTP Basic auth + Bearer API keys. CloudFront HTTPS, per-key rate limiting, and Cognito/OIDC are deferred until sharing an external demo URL ([D17](docs/architecture-next-steps.md#d17-ui-and-access), [D16](docs/architecture-next-steps.md#d16-api)).
- **Near-duplicate & cross-language story clustering**: Tier 1 collapses exact wire copies by body `content_hash`. Cosine near-duplicate grouping, syndication boost, and cross-language story clustering require threshold calibration and labelled pairs ([D13](docs/architecture-next-steps.md#d13-grouping), [D12](docs/architecture-next-steps.md#d12-retrieval-and-ranking)).
- **7–30 day backfill & dedicated `us-east-1` workers**: Tier 1 backfills 1–2 days of `CC-NEWS` on the live node (capped at 1 vCPU) to stay within the budget and avoid cross-region infrastructure ([D3](docs/architecture-next-steps.md#d3-backfill), [D1](docs/architecture-next-steps.md#d1-region)).
- **Cross-encoder reranking, ParadeDB BM25 & larger embedding models**: Local `multilingual-e5-small` ONNX + Postgres `tsvector` FTS meet the < 1 s latency target with zero per-query inference cost ([D11](docs/architecture-next-steps.md#d11-serving-store), [D12](docs/architecture-next-steps.md#d12-retrieval-and-ranking), [D14](docs/architecture-next-steps.md#d14-embeddings)).
- **JavaScript rendering, paywall bypass, media, personalization & multi-node HA**: Out of scope for Tier 1; polite static HTML + RSS respects publisher TDM/robots posture and keeps operations on a single `t4g.medium` node ([Tier 1 scope](docs/architecture.md#1-context-and-constraints), [D6](docs/architecture-next-steps.md#d6-runtime)).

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
docs/       architecture (Tier 1, next steps, production), decision log, brief, runbooks
infra/      Terraform (bootstrap, envs/dev, modules)
deploy/     Docker Compose file and entrypoints
seeds/      publisher, feed and article-host list
src/nse/    contracts, urls, embeddings, workers, backfill, lake, api, admin
tests/      unit, contracts, integration, ranking, fixtures
backlog/    Backlog.md tasks
```

Contribution workflow, testing and release process: [CONTRIBUTING.md](CONTRIBUTING.md).
