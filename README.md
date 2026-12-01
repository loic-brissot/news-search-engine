# News Search Engine

A multilingual news search engine (`en`, `fr`, `de`) built on an idempotent data pipeline and an Apache Iceberg lakehouse, running on AWS within a $20/week budget (~$10.80/week on-demand list price).

The service collects live RSS/Atom feeds from **79 publishers (165 feeds)** and runs a resumable **Common Crawl `CC-NEWS`** backfill. All inputs pass through a single S3 staging commit point, commit hourly to an Iceberg silver lakehouse on AWS Glue, and project into a disposable PostgreSQL + `pgvector` hybrid search index served over public CloudFront HTTPS.

> **Status:** **M0–M5 complete (`v5.0.0`)** — Tier 1 pipeline, CloudFront HTTPS ingress, origin-locked EC2, per-key rate limiting, and SSM-only credential management.

## Architecture

```mermaid
flowchart LR
  FEEDS(["165 RSS/Atom Feeds"]) --> FP["feed-poller<br/>(adaptive 2–10m)"]
  SITES(["Publisher Pages"]) --> AF["article-fetcher<br/>(robots · TDM · host slots)"]
  CC(["CC-NEWS WARCs"]) --> BF["backfill<br/>(one-off, 1 vCPU)"]

  FP & AF -- raw bytes --> BR[("S3 bronze")]
  FP & AF -- 1 msg/item --> QP[["SQS process"]] --> PR["processor<br/>(langid · trafilatura · e5)"]
  PR -- Phase 2 outbox --> QA[["SQS article-fetch"]] --> AF

  PR & BF -- "Tx1 intent -> PUT -> Tx2 written" --> ST[("S3 staging<br/>COMMIT POINT")]
  PR & BF -- invalid --> QU[("S3 quarantine")]
  QP & QA & QI -. poison .-> DLQ[["SQS DLQs"]]

  ST -- S3 event --> QI[["SQS index"]] --> IDX["indexer"] --> PG[("Postgres 16 + pgvector<br/>ctl · serve · ops")]
  ST -- closed hours + watermark --> LC["lake-committer<br/>(+ T1–T4 & compaction)"] --> ICE[("Iceberg silver<br/>Glue + S3")]

  CLIENT(["AI Agent / Browser"]) -- HTTPS --> CF["CloudFront<br/>(X-Origin-Verify)"] --> API["FastAPI<br/>/v1/search · /v1/stats · UI"] --- PG
  OP(["Operator (AWS MFA + SSM)"]) -. "make admin / rotate" .-> API
```

All workers, PostgreSQL, and FastAPI run as Docker Compose services on a single `t4g.medium` EC2 instance in `eu-west-1`. S3, SQS with DLQs, AWS Glue, SSM Parameter Store, CloudWatch, and CloudFront provide the managed infrastructure.

---

## Live Public Demo Quickstart

External users and AI agents reach the service through **CloudFront HTTPS** (`https://<distribution>.cloudfront.net`).

### 1. API Quickstart (`curl` / AI Agents)

Fetch the live endpoint URL (or use the URL shared with you) and query with a Bearer API key issued via `make admin`:

```bash
export PUBLIC_URL="$(make public-url)"   # live: https://<distribution>.cloudfront.net
export API_KEY="<your-nse-api-key>"

# Hybrid FTS + dense e5-small search (en / fr / de)
curl -fsS -H "Authorization: Bearer ${API_KEY}" \
  "${PUBLIC_URL}/v1/search?q=european+economy&lang=en&limit=3"
```

Sample response (`GET /v1/search` never logs or echoes raw query text, and never returns article body text):

```json
{
  "results": [
    {
      "id": "a1b2c3d4e5f67890",
      "url": "https://www.bbc.com/news/articles/c0example",
      "title": "Eurozone inflation eases as energy prices stabilize",
      "summary": "Consumer prices across the bloc rose 2.1% year-on-year in November, slightly below consensus forecasts.",
      "summary_source": "rss",
      "source": "bbc-news",
      "lang": "en",
      "published_at": "2026-11-30T14:22:00Z",
      "duplicates": [],
      "score": 0.031842
    }
  ],
  "total_candidates": 42,
  "limit": 3,
  "next_cursor": "eyJ2IjoxLCJvZmZzZXQiOjMsInJlZl90cyI6MTc2NDUxMjUyMC4wLCJoIjoiYTFiMmMzZDRlNWY2Nzg5MCJ9"
}
```

Pass `debug=true` on `GET /v1/search` to inspect RRF, recency decay, and source prior score components. Check pipeline health, corpus counts, and reconciliation status with `/v1/stats`:

```bash
curl -fsS -H "Authorization: Bearer ${API_KEY}" \
  "${PUBLIC_URL}/v1/stats"
```

### 2. Web UI Quickstart

1. Open `${PUBLIC_URL}/` in a browser (printed by `make public-url`).
2. Sign in with the HTTP Basic auth credentials (`make ui-credentials` for the operator).
3. Search across `en`, `fr`, and `de` with language, source, and date-range filters. Sort by relevance or date, and expand collapsed exact wire-copy duplicates.

> **Local development:** Run `make up && make dev` to start PostgreSQL + `pgvector`, `moto` S3/SQS, a local Iceberg catalog, all workers, and the API/UI at `http://localhost:8000` with no AWS account.

---

## Core Engineering Design

Code under `src/nse/` enforces each architectural invariant:

| Design Pillar | Guarantee | Key Modules |
|---|---|---|
| **Immutable `article_id` and URL aliases** | Assigns a deterministic ID from the first normalized URL. Redirects and `rel=canonical` updates append to `url_aliases`, resolve collisions with tombstones, and freeze `published_day` at first sight. | [`urls/normalize.py`](src/nse/urls/normalize.py), [`urls/identity.py`](src/nse/urls/identity.py), [`staging/merge.py`](src/nse/staging/merge.py) |
| **Single S3 staging commit point** | Uses a PostgreSQL `ops.staged_log` intent state machine (`intended` -> write-once S3 `PUT` with `If-None-Match: *` -> `written`), plus stale-intent and Phase 2 outbox sweepers. Workers never hold a DB transaction across S3 I/O. | [`staging/commit.py`](src/nse/staging/commit.py), [`staging/sweeper.py`](src/nse/staging/sweeper.py), [`staging/phase2_outbox.py`](src/nse/staging/phase2_outbox.py) |
| **Filtered, quarantine, and DLQ routing** | Records expected drops in `ops.quality_counts` and `ops.reason_counts`. Sends schema and extraction failures to S3 quarantine with typed reason codes, and routes only transient or poison failures to SQS DLQs. | [`validation/validators.py`](src/nse/validation/validators.py), [`validation/routing.py`](src/nse/validation/routing.py), [`contracts/reasons.py`](src/nse/contracts/reasons.py), [`admin/quarantine.py`](src/nse/admin/quarantine.py), [`admin/dlq.py`](src/nse/admin/dlq.py) |
| **T1–T4 reconciliation and auto-replay** | Runs hourly tie-outs across emitted items, staged snapshots, indexed rows, and Iceberg lake rows (`ops.tieout_results`). Automatically replays T2 serving gaps and makes lake crash-replays idempotent. | [`reconciliation/logs.py`](src/nse/reconciliation/logs.py), [`reconciliation/tieouts.py`](src/nse/reconciliation/tieouts.py), [`admin/lake.py`](src/nse/admin/lake.py) |
| **Iceberg silver lakehouse** | Commits closed staging hours hourly and stores per-table `nse.staging_watermark` snapshots in Iceberg metadata (`articles`, `article_bodies`, `url_aliases`, `rejections`). Blocks skipped expired hours with `lake_gap` and runs daily compaction and `VACUUM`. | [`lake/committer.py`](src/nse/lake/committer.py), [`lake/tables.py`](src/nse/lake/tables.py), [`lake/maintenance.py`](src/nse/lake/maintenance.py) |
| **30-day body TTL, takedown, and rebuild** | Retains full article text internally for 30 days only and omits it from API responses. Drops expired weekly partitions, deletes blocked URLs/hosts across `serve`, `silver`, and S3 via `nse-admin takedown`, and rebuilds `serve.articles` from `silver` via `nse-admin rebuild serve`. | [`db/retention.py`](src/nse/db/retention.py), [`db/partitions.py`](src/nse/db/partitions.py), [`db/blocklist.py`](src/nse/db/blocklist.py), [`admin/takedown.py`](src/nse/admin/takedown.py), [`admin/rebuild.py`](src/nse/admin/rebuild.py) |
| **Polite collection and hybrid retrieval** | Enforces atomic PostgreSQL host-slot spacing (`max(Crawl-delay, 5s)`), `robots.txt`, and TDM opt-out checks. Combines local ONNX int8 `multilingual-e5-small` embeddings with PostgreSQL FTS using RRF (`k=60`) and collapses exact `content_hash` duplicates. | [`politeness/`](src/nse/politeness/), [`embeddings/e5.py`](src/nse/embeddings/e5.py), [`api/search.py`](src/nse/api/search.py), [`workers/indexer.py`](src/nse/workers/indexer.py) |

---

## Measured AWS Results

Measurements taken on the live `eu-west-1` `t4g.medium` deployment at M4/M5 verification (`v4.0.0` / `v5.0.0`):

| Metric | Measured on AWS | Tier 1 Target / SLO | Notes |
|---|---|---|---|
| **Indexed articles (`en` / `fr` / `de`)** | **8,771** (`de`: 3,889 · `fr`: 3,154 · `en`: 1,728) | 50k–100k over 1 week | 8,220 live RSS + 551 from 1-day `CC-NEWS` backfill (8/8 WARCs `done`, 331,727 records scanned, 681 matched, 610 staged) |
| **Search latency (cache miss)** | **p50 = 344.72 ms · p95 = 397.90 ms** | p95 < 1,000 ms | Hybrid FTS + `halfvec(384)` HNSW + RRF |
| **Search latency (cache hit)** | **p50 = 22.13 ms · p95 = 34.36 ms** | p95 < 50 ms | In-process 2-min result TTL + 24-h query-embedding cache |
| **Freshness (`pipeline_lag_p95`)** | **9.3 s** | < 2 min (E2E < 15 min) | Adaptive 2–10 min RSS polling + S3 event -> SQS -> indexer |
| **Reconciliation and smoke** | **T1–T4 green · DLQs empty** | Zero unrecovered divergence | Verified by `make smoke` over CloudFront HTTPS |
| **Weekly AWS cost** | **$0.00 WTD** (Free Tier / credits) | <= $20.00 / week | Unsubsidized on-demand list-price run rate is **~$10.80 / week** ([cost model](docs/architecture.md#8-cost-model)) |

---

## Security and Credential Management

- **Public HTTPS only**: External traffic enters only through CloudFront (`*.cloudfront.net`). Two layers block direct HTTP traffic to EC2 port `8000`: the security group accepts ingress only from the AWS CloudFront origin-facing managed prefix list, and FastAPI returns `HTTP 403` when `X-Origin-Verify` is missing or fails constant-time comparison.
- **Rate limiting and zero query retention**: Per-API-key and per-client-IP token-bucket limiters return `HTTP 429` with `Retry-After`. FastAPI never logs raw query strings or full Bearer tokens.
- **No public credential endpoints**: No HTTP route creates, lists, rotates, or revokes API keys or UI passwords. All credential operations require AWS MFA (`news-search-engine-mfa`) and SSM:
  - `make admin ARGS="apikey create --owner <name>"` / `apikey revoke`
  - `make ui-credentials` / `make rotate-ui-credentials`
- Full procedures live in [`docs/runbooks/public-sharing.md`](docs/runbooks/public-sharing.md).

---

## Architecture Evolution Path

| Tier | Scope | Status | Documentation |
|---|---|---|---|
| **Tier 1 (Built)** | Curated RSS + 1–2d `CC-NEWS` backfill, single `t4g.medium` Compose node, S3 staging commit point, Iceberg silver, PostgreSQL FTS + `pgvector`, CloudFront HTTPS | **Built (`v5.0.0`)** | [`docs/architecture.md`](docs/architecture.md) |
| **Tier 2 (Next Steps)** | `us-east-1` Fargate Spot backfill, 7–30d `CC-NEWS`, ParadeDB BM25, cosine near-duplicate grouping + syndication boost, cross-encoder rerank, Cognito/WAF, MCP server | **Trigger-gated** | [`docs/architecture-next-steps.md`](docs/architecture-next-steps.md) |
| **Tier 3 (Production Scale)** | Custom crawler and frontier, licensed wires (AFP/Reuters), Kafka (MSK), Flink streaming Iceberg writers, Vespa/sharded OpenSearch, GPU embedding inference | **Reference design** | [`docs/architecture-production.md`](docs/architecture-production.md) |

Additional references: [`docs/decision-log.md`](docs/decision-log.md) · [`docs/runbooks/`](docs/runbooks/) · [`CHANGELOG.md`](CHANGELOG.md) · [`CONTRIBUTING.md`](CONTRIBUTING.md).

---

## Project Structure

```text
docs/       architecture (Tier 1, next steps, production), decision log, runbooks
infra/      Terraform (bootstrap, envs/dev, CloudFront, S3/SQS/Glue, EC2/IAM/Budgets)
deploy/     Docker Compose definitions (dev, prod, local stack) and entrypoints
seeds/      curated publisher, RSS/Atom feed, and language analyzer configs
schemas/    generated JSON Schema, Iceberg, Postgres, and released schema snapshots
src/nse/    contracts, urls, politeness, extraction, langid, embeddings, staging,
            workers, backfill, lake, reconciliation, db, api, admin, metrics, ranking
tests/      unit, contracts, integration, ranking, golden extraction fixtures
backlog/    Backlog.md tasks and milestones
```
