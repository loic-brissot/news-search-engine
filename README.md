# News Search Engine

**A production-grade, agent-ready multilingual news search engine (`en` / `fr` / `de`) built on an idempotent, lakehouse-backed data pipeline — for <= $20/week on AWS.**

Designed for AI agents and human researchers who need fresh, verifiable news results with strict copyright/TDM hygiene, deterministic article identity, and full layer-to-layer auditability. Live RSS/Atom collection across **79 curated publishers (165 feeds)** plus resumable **Common Crawl `CC-NEWS`** backfill feed a single-commit-point S3 staging layer, an Iceberg silver lakehouse, and a disposable Postgres + `pgvector` hybrid retrieval index served over public HTTPS.

> **Status:** **M0–M5 complete (`v5.0.0`)** — Tier 1 data platform + public CloudFront HTTPS ingress, origin-locked EC2, per-key rate limiting, and SSM-only credential management.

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

All workers, Postgres, and FastAPI run as Docker Compose services on a single `t4g.medium` EC2 instance in `eu-west-1`, backed by managed S3, SQS + DLQs, AWS Glue, SSM Parameter Store, CloudWatch, and CloudFront.

---

## Live Public Demo Quickstart

External evaluators and agents access the service exclusively over **CloudFront HTTPS** (`https://<distribution>.cloudfront.net`).

### 1. API Quickstart (AI Agents / `curl`)

Obtain the live endpoint URL (or use the URL shared with you) and query with a Bearer API key issued by the operator via `make admin`:

```bash
export PUBLIC_URL="$(make public-url)"   # live: https://<distribution>.cloudfront.net
export API_KEY="<your-nse-api-key>"

# Hybrid FTS + dense e5-small search (en / fr / de)
curl -fsS -H "Authorization: Bearer ${API_KEY}" \
  "${PUBLIC_URL}/v1/search?q=european+economy&lang=en&limit=3"
```

Sample response (`GET /v1/search` never echoes raw query text and never returns full article bodies):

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
  "next_cursor": "eyJzIjogMC4wMzE4NDIsICJpZCI6ICJhMWIyYzNkNGU1ZjY3ODkwIn0="
}
```

Inspect pipeline health, corpus counts, and reconciliation status:

```bash
curl -fsS -H "Authorization: Bearer ${API_KEY}" \
  "${PUBLIC_URL}/v1/stats"
```

### 2. Web UI Quickstart

1. Open `${PUBLIC_URL}/` in a browser (printed by `make public-url`).
2. Sign in with the HTTP Basic auth credentials (`make ui-credentials` for the operator).
3. Search across `en`, `fr`, and `de` with language/source/date-range filters, relevance or date sorting, `debug=true` score breakdowns (RRF, recency decay, source prior), and collapsed exact wire-copy duplicates.

> **Local development:** Run `make up && make dev` to start Postgres + pgvector, moto S3/SQS, a local Iceberg catalog, all workers, and the API/UI at `http://localhost:8000` with no AWS account required.

---

## Core Data-Engineering Pillars

Every architectural invariant is enforced in code under `src/nse/`:

| Pillar | What it guarantees | Key modules |
|---|---|---|
| **Immutable `article_id` & URL aliases** | Deterministic ID from first-seen normalized URL; redirects and `rel=canonical` updates append to `url_aliases`, collide/merge cleanly via tombstones, and freeze `published_day` at first sight. | [`urls/normalize.py`](src/nse/urls/normalize.py), [`urls/identity.py`](src/nse/urls/identity.py), [`staging/merge.py`](src/nse/staging/merge.py) |
| **Single S3 staging commit point** | Postgres `ops.staged_log` intent state machine (`intended` -> S3 write-once `PUT` with `If-None-Match: *` -> `written`), plus stale-intent & Phase 2 outbox sweepers. No transaction is held across S3 I/O. | [`staging/commit.py`](src/nse/staging/commit.py), [`staging/sweeper.py`](src/nse/staging/sweeper.py), [`staging/phase2_outbox.py`](src/nse/staging/phase2_outbox.py) |
| **Filtered / Quarantine / DLQ routing** | Expected drops increment counters (`ops.quality_counts`, `ops.reason_counts`), schema/extraction failures land in S3 quarantine with typed reason codes, and only transient/poison failures go to SQS DLQs. | [`validation/validators.py`](src/nse/validation/validators.py), [`validation/routing.py`](src/nse/validation/routing.py), [`contracts/reasons.py`](src/nse/contracts/reasons.py), [`admin/quarantine.py`](src/nse/admin/quarantine.py), [`admin/dlq.py`](src/nse/admin/dlq.py) |
| **T1–T4 reconciliation & auto-replay** | Hourly tie-outs compare emitted items, staged snapshots, indexed rows, and Iceberg lake rows (`ops.tieout_results`). T2 serving gaps trigger automatic replay; lake crash-replays are idempotent. | [`reconciliation/logs.py`](src/nse/reconciliation/logs.py), [`reconciliation/tieouts.py`](src/nse/reconciliation/tieouts.py), [`admin/lake.py`](src/nse/admin/lake.py) |
| **Iceberg silver lakehouse** | Hourly commits of closed staging hours store per-table `nse.staging_watermark` snapshots inside Iceberg metadata (`articles`, `article_bodies`, `url_aliases`), with `lake_gap` protection and daily compaction + `VACUUM`. | [`lake/committer.py`](src/nse/lake/committer.py), [`lake/tables.py`](src/nse/lake/tables.py), [`lake/maintenance.py`](src/nse/lake/maintenance.py) |
| **30-day body TTL, takedown & rebuild** | Full text is retained internally for 30 days only (never returned in API responses); weekly partition drops purge expired data; `nse-admin takedown` tombstones across `serve` + `silver` + S3; `serve.articles` is rebuildable from `silver`. | [`db/retention.py`](src/nse/db/retention.py), [`db/partitions.py`](src/nse/db/partitions.py), [`db/blocklist.py`](src/nse/db/blocklist.py), [`admin/takedown.py`](src/nse/admin/takedown.py), [`admin/rebuild.py`](src/nse/admin/rebuild.py) |
| **Polite collection & hybrid retrieval** | Atomic Postgres host-slot spacing (`max(Crawl-delay, 5s)`), `robots.txt` + TDM opt-out checks, local ONNX int8 `multilingual-e5-small` + Postgres FTS fused with RRF (`k=60`), and exact `content_hash` duplicate collapse. | [`politeness/`](src/nse/politeness/), [`embeddings/e5.py`](src/nse/embeddings/e5.py), [`api/search.py`](src/nse/api/search.py), [`workers/indexer.py`](src/nse/workers/indexer.py) |

---

## Measured Results (Live AWS Deployment)

Measured on the live `eu-west-1` `t4g.medium` deployment at M4/M5 verification (`v4.0.0` / `v5.0.0`):

| Metric | Measured on AWS | Tier 1 Target / SLO | Notes |
|---|---|---|---|
| **Indexed articles (`en` / `fr` / `de`)** | **8,771** (`de`: 3,889 · `fr`: 3,154 · `en`: 1,728) | 50k–100k over full week | 8,220 live RSS + 551 from 1-day `CC-NEWS` backfill (8/8 WARCs `done`, 331,727 records scanned, 681 matched, 610 staged) |
| **Search latency (cache miss)** | **p50 = 344.72 ms · p95 = 397.90 ms** | p95 < 1,000 ms | Hybrid FTS + `halfvec(384)` HNSW + RRF |
| **Search latency (cache hit)** | **p50 = 22.13 ms · p95 = 34.36 ms** | p95 < 50 ms | In-process 2-min result TTL + 24-h query-embedding cache |
| **Freshness (`pipeline_lag_p95`)** | **9.3 s** | < 2 min (E2E < 15 min) | Adaptive 2–10 min RSS polling + S3 event -> SQS -> indexer |
| **Reconciliation & smoke** | **T1–T4 green · DLQs empty** | Zero unrecovered divergence | Verified by `make smoke` over CloudFront HTTPS |
| **Weekly AWS cost** | **$0.00 WTD** (Free Tier) | <= $20.00 / week | Enforced by AWS Budget alert + single `t4g.medium` footprint |

---

## Security Boundary & Credential Hygiene

- **Public HTTPS only**: External traffic enters solely via CloudFront (`*.cloudfront.net`). Direct HTTP requests to the EC2 origin on port `8000` are blocked at two layers: the EC2 security group accepts ingress only from the AWS CloudFront origin-facing managed prefix list, and FastAPI rejects any request missing a constant-time-verified `X-Origin-Verify` header (`HTTP 403`).
- **Rate limiting & zero query retention**: Per-API-key (and per-client-IP fallback for UI/`/healthz`) token-bucket rate limiting returns `HTTP 429` with `Retry-After`. Raw query strings and full Bearer tokens are never logged.
- **No public credential surface**: There are no HTTP endpoints for creating, listing, rotating, or revoking API keys or UI passwords. All credential management requires AWS MFA (`news-search-engine-mfa`) + SSM:
  - `make admin ARGS="apikey create --owner <name>"` / `apikey revoke`
  - `make ui-credentials` / `make rotate-ui-credentials`
- Full operational procedures: [`docs/runbooks/public-sharing.md`](docs/runbooks/public-sharing.md).

---

## Architectural Evolution Path

| Tier | Scope | Status | Documentation |
|---|---|---|---|
| **Tier 1 (Built)** | Curated RSS + 1–2d `CC-NEWS` backfill, single `t4g.medium` Compose runtime, S3 staging commit point, Iceberg silver, Postgres FTS + `pgvector`, CloudFront HTTPS | **Built (`v5.0.0`)** | [`docs/architecture.md`](docs/architecture.md) |
| **Tier 2 (Next Steps)** | `us-east-1` Fargate Spot backfill, 7–30d `CC-NEWS`, ParadeDB BM25, cosine near-duplicate grouping + syndication boost, cross-encoder rerank, Cognito/WAF, MCP server | **Trigger-gated** | [`docs/architecture-next-steps.md`](docs/architecture-next-steps.md) |
| **Tier 3 (Production Scale)** | Custom crawler and frontier, licensed wires (AFP/Reuters), Kafka (MSK), Flink streaming Iceberg writers, Vespa/sharded OpenSearch, GPU embedding inference | **Reference design** | [`docs/architecture-production.md`](docs/architecture-production.md) |

Additional references: [`docs/decision-log.md`](docs/decision-log.md) · [`docs/brief.md`](docs/brief.md) · [`docs/runbooks/`](docs/runbooks/) · [`CHANGELOG.md`](CHANGELOG.md) · [`CONTRIBUTING.md`](CONTRIBUTING.md).

---

## Project Structure

```text
docs/       architecture (Tier 1, next steps, production), decision log, brief, runbooks
infra/      Terraform (bootstrap, envs/dev, CloudFront, S3/SQS/Glue, EC2/IAM/Budgets)
deploy/     Docker Compose definitions (dev, prod, local stack) and entrypoints
seeds/      curated publisher, RSS/Atom feed, and language analyzer configs
schemas/    generated JSON Schema, Iceberg, Postgres, and released schema snapshots
src/nse/    contracts, urls, politeness, extraction, langid, embeddings, staging,
            workers, backfill, lake, reconciliation, db, api, admin, metrics, ranking
tests/      unit, contracts, integration, ranking, golden extraction fixtures
backlog/    Backlog.md tasks and milestones
```
