# News Search Engine

A search engine over live and backfilled news, built for AI agents with a light web UI on top. Most of the work is in the data pipeline behind it: polite collection of news articles, stable article identity, a single commit point for every write, hourly reconciliation between layers, and an Apache Iceberg lake from which the search index can be rebuilt.

It currently collects 165 RSS/Atom feeds from 79 publishers, plus a one-off Common Crawl `CC-NEWS` backfill, and runs on one `t4g.medium` EC2 instance with managed S3, SQS, Glue, and CloudFront. The budget target is under $20/week; the on-demand list-price estimate is about $10.80/week.

## Reading guide

For a 20-minute review, read in this order:

1. [Architecture summary](docs/architecture.md#summary): general architecture and target envelope.
2. [Architecture §4.1](docs/architecture.md#41-contract-artefacts): how the data model and commit state machine prevent worker drift.
3. [Architecture §5.1](docs/architecture.md#51-reconciliation): how each layer is checked against the previous one.
4. [Architecture §10](docs/architecture.md#10-known-gaps-and-lessons): what does not work yet, and what I would change.
5. [Decision log](docs/decision-log.md): the design questions and rejected alternatives.

## Agentic development process

1. Initial architecture design through a structured prompt and Q&A with an agent.
2. Several rounds of adversarial review with separate agents to pressure-test failure modes and cut scope.
3. Implementation planning with an agent, breaking the work into milestones and tasks in [`backlog/`](backlog/) using `MrLesk/Backlog.md`.
4. For each milestone a supervisor agent delegates tasks sequentially to sub-agents. Sequential execution is slower than parallelising but cheaper (no coordination overhead, no merge conflicts to resolve).
5. Between milestones I run live verification and inspect the data to check that the system stays on track. Feature branches and tagged releases allow review while the next milestone is in progress.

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

The workers, PostgreSQL, and FastAPI run as Docker Compose services on the EC2 instance in `eu-west-1`.

## Using the Search Engine: API and GUI

### API
The service is reachable over CloudFront HTTPS. The operator prints the URL with `make public-url` and issues API keys with `make admin` ([runbook](docs/runbooks/public-sharing.md)).

```bash
export PUBLIC_URL="<shared URL, or: make public-url>"
export API_KEY="<your nse_ API key>"

curl -fsS -H "Authorization: Bearer ${API_KEY}" \
  "${PUBLIC_URL}/v1/search?q=european+economy&lang=en&limit=3"
```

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

Results never include article body text, because of the press publishers' right ([architecture D4](docs/architecture.md#d4-legal-posture-france-and-eu-not-legal-advice)). An agent that needs the full text must follow `url`.

Endpoints (all `/v1/*` routes require `Authorization: Bearer <key>` and enforce per-key rate limits returning `429` with `Retry-After`):

- `GET /v1/search`: hybrid search (`q`, `lang`, `source`, `from`, `to`, `sort=relevance|date`, `recency_bias`, `limit` 1–50, `cursor`, `debug=true` for RRF/recency/prior score breakdown).
- `GET /v1/articles/{id}`: fetch metadata for one `article_id`.
- `GET /v1/stats`: freshness, volumes, queue depths, lake health, and reconciliation status.
- `GET /healthz`: unauthenticated liveness check and version.

### GUI
The web UI is at `${PUBLIC_URL}/` behind HTTP Basic auth (`make ui-credentials`). It supports language, source, and date filters, sorting by relevance or date, and expanding collapsed wire copies.

### Local
To run everything locally without an AWS account: `make up && make dev`. This starts PostgreSQL + `pgvector`, `moto` for S3/SQS, a local Iceberg catalog, all workers, and the API/UI on `http://localhost:8000`.

## Design invariants

| Invariant | How it holds | Code |
|---|---|---|
| An article keeps one `article_id` for life | The ID is the hash of the first normalized URL seen. Redirects and `rel=canonical` become aliases. Collisions merge through tombstones. | [`urls/identity.py`](src/nse/urls/identity.py), [`staging/merge.py`](src/nse/staging/merge.py) |
| Every write goes through one commit point | A Postgres intent (`intended`) is committed before a write-once S3 `PUT`, then marked `written`. A sweeper resolves crashes between the two. No transaction is held across S3 I/O. | [`staging/commit.py`](src/nse/staging/commit.py), [`staging/sweeper.py`](src/nse/staging/sweeper.py) |
| Every input ends in a known state | Expected drops are counted, invalid inputs go to S3 quarantine with a reason code, and only transient failures go to a DLQ. | [`validation/routing.py`](src/nse/validation/routing.py), [`contracts/reasons.py`](src/nse/contracts/reasons.py) |
| Layers agree with each other | Hourly tie-outs compare emitted, staged, indexed, and lake rows per key. Serving gaps replay automatically. | [`reconciliation/tieouts.py`](src/nse/reconciliation/tieouts.py) |
| The lake never skips or duplicates an hour | Each Iceberg table stores its own staging watermark in snapshot metadata. An expired, uncommitted hour raises `lake_gap`. | [`lake/committer.py`](src/nse/lake/committer.py) |
| The search index is disposable | `serve.articles` can be rebuilt from silver. API keys live in `ctl`, so a rebuild does not drop them. | [`admin/rebuild.py`](src/nse/admin/rebuild.py) |
| Content can be removed everywhere | Takedown by URL or host deletes from Postgres, Iceberg, and every S3 prefix, and blocks replays. Article bodies expire after 30 days. | [`admin/takedown.py`](src/nse/admin/takedown.py), [`db/retention.py`](src/nse/db/retention.py) |

Retrieval is hybrid: PostgreSQL full-text search and `multilingual-e5-small` embeddings (local ONNX int8), fused with RRF (`k=60`), then weighted by recency and a per-publisher prior. Exact wire copies (same body hash) collapse into one result.

## Measured results

| Metric | Target | At `v5.0.0` release (2026-11-30) | Latest (2026-12-01 06:35 UTC) |
|---|---|---|---|
| Indexed articles | 50k–100k after one week | 8,771 | 10,599 (10,048 live, 551 backfill) |
| New live articles, steady state | 5–15k/day | — | ~5.6k/day |
| Live articles with body text | — | — | 71% (7,186 of 10,055) |
| Search latency, cache miss | p95 < 1 s | p50 345 ms, p95 398 ms | p50 98 ms, p95 316 ms |
| Search latency, cache hit | p95 < 50 ms | p50 22 ms, p95 34 ms | p50 20 ms, p95 24 ms |
| Pipeline lag, last hour | p95 < 2 min | p95 9.3 s | p50 4.6 s, p95 8.9 s |
| Pipeline lag, last 24 hours | p95 < 2 min | — | **p50 124 s, p95 1,304 s** (go-live backlog) |
| Reconciliation T1–T4 | no unresolved divergence | green | **T1 divergent every evaluated hour**, T2–T4 green |
| DLQs | empty | empty | empty |
| AWS spend | ≤ $20/week | $0.00 | $0.97 week-to-date, $3.41 projected for 7 days |

The latest column comes from [`/v1/stats`](docs/evidence/stats-2026-12-01T0635Z.json), Postgres queries on the node, and `make cost`. Latency is server-side: 40 distinct queries, each sent twice, from the node to the local API. The release column comes from `make smoke` and the M4/M5 verification tasks; its pipeline lag covers only the last hour. Spend is account-level, because the `project` cost-allocation tag is not active in AWS Billing yet. The unsubsidized run rate is about $10.80/week ([cost model](docs/architecture.md#8-cost-model)).

## Known issues

- **Bursts drain slowly.** At go-live, the first feed polls emitted 5,882 items between 11:00 and 13:00 UTC on 2026-11-30. Indexing them took a p95 of 24 to 44 minutes. Every hour since then has a p95 of 22 s or less. The 24-hour p95 in `/v1/stats` stays above target until the burst leaves the window. Any similar burst, such as a new publisher or a restart after an outage, will break the 2-minute target again.
- **T1 intake divergence.** Since the T1 logs went live at 15:00 UTC on 2026-11-30, 9–13% of emitted keys in every hour stay in flight and then count as divergent after 6 hours. T2–T4 are green and the DLQs are empty. The steady rate points to a gap in how T1 matches keys rather than to lost data, but this is not confirmed. T1 has no automatic replay, and the [runbook](docs/runbooks/t1-reconciliation-remediation.md) still requires building SQS messages by hand.
- **Volume is at the low end of the envelope.** Steady-state intake is about 5.6k new articles per day. With the go-live backlog, one week reaches about 45k, below the 50k target.
- **Backfill yield is low.** Eight `CC-NEWS` WARCs (331,727 records) produced 610 staged articles and no French articles. The design estimate was 10–25k. `CC-NEWS` covers the seed publishers poorly, so backfill cannot fill the volume gap.
- **29% of live articles have no body text.** 26% are searchable on title and RSS summary only, and 3% on title only. Page fetches were refused 2,398 times by `robots.txt`, 1,129 times by TDM opt-out, and 654 times by the per-host budget.
- **Lake lag in `/v1/stats` is stale.** `articles_watermark_lag_hours` is refreshed only by the daily 03:05 UTC maintenance job. T3 tie-outs show the lake committing every hour.
- **Ranking quality is not measured on live data.** The golden-query suite (32 queries over 53 synthetic articles) catches regressions but does not measure relevance.

Details and planned fixes are in [architecture §10](docs/architecture.md#10-known-gaps-and-lessons).

## What I left out

I put the depth in the data pipeline, because that is the role this targets. These were left out on purpose:

- **Query understanding.** No date parsing ("yesterday"), entity recognition, spelling correction, or LLM query rewriting. Agents pass `lang`, `source`, `from`, and `to` as explicit parameters; LLM rewriting was rejected for latency and cost ([decision log](docs/decision-log.md#rejected-alternatives)).
- **Advanced ranking.** Tier 1 stops at hybrid Postgres FTS + `e5-small` RRF weighted by recency decay and source prior. BM25, cross-encoder reranking, and learned ranking are deferred with triggers in [next steps](docs/architecture-next-steps.md#d12-retrieval-and-ranking).
- **Near-duplicates and stories.** Only exact wire copies collapse. Rewritten versions of the same wire story still appear as separate results.
- **Content I cannot legally return or fetch.** No body text in responses, no paywalled pages, no JavaScript rendering.
- **An MCP server.** Agents use the REST API.
- **Production operations.** One node, one environment, one IAM role for all containers, no high availability.
- **Usage data.** Queries are never stored. That protects users, but it also means ranking cannot learn from usage.

## Security

- Public traffic enters only through CloudFront. The EC2 security group accepts port `8000` only from the CloudFront origin-facing prefix list, and FastAPI returns `403` when the `X-Origin-Verify` header is missing or wrong.
- The CloudFront-to-EC2 hop is plain HTTP. Bearer tokens and Basic auth credentials cross that hop unencrypted. Origin TLS or a CloudFront VPC origin is listed as a [next step](docs/architecture-next-steps.md#d17-ui-and-access).
- Per-key and per-IP token buckets return `429` with `Retry-After`. Raw query strings and full tokens are never logged.
- No HTTP route manages credentials. API keys and UI passwords are created, rotated, and revoked over SSM with an MFA AWS session (`make admin`, `make rotate-ui-credentials`). See [`docs/runbooks/public-sharing.md`](docs/runbooks/public-sharing.md).

## Scaling path

| Tier | Scope | Document |
|---|---|---|
| Tier 1 (built) | Curated RSS, 1–2 days of `CC-NEWS`, one Compose node, Iceberg silver, Postgres FTS + `pgvector` | [`docs/architecture.md`](docs/architecture.md) |
| Tier 2 (next, each item has a trigger) | Backfill workers in `us-east-1`, BM25, near-duplicate grouping, reranking, MCP server, managed auth | [`docs/architecture-next-steps.md`](docs/architecture-next-steps.md) |
| Tier 3 (reference only) | Own crawler and frontier, licensed wires, Kafka, streaming Iceberg writers, Vespa or sharded OpenSearch | [`docs/architecture-production.md`](docs/architecture-production.md) |

Also: [`docs/decision-log.md`](docs/decision-log.md), [`docs/runbooks/`](docs/runbooks/), [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Project structure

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
