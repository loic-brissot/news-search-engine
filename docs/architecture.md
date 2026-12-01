# Architecture — News Search Engine (Tier 1)

Design history and rejected alternatives live in [decision-log.md](decision-log.md).

## Summary

The News Search Engine searches live and backfilled news articles in English, French, and German. The design prioritizes data collection and transformation: polite collection, immutable identity, single-commit-point idempotency, typed error routing, an Iceberg lakehouse, and bounded retention.

| Scale envelope (Tier 1) | Target | Observed (2026-12-01) |
|---|---|---|
| Sources | 79 curated publishers, 165 RSS/Atom feeds (French over-weighted) + 1–2 days of CC-NEWS backfill | 165 feeds enabled, 1 stale. Backfill: 8 WARCs, 610 staged |
| Volume | ~5–15k new articles/day, ~50–100k searchable by the end of the week | 10,599 indexed, ~5.6k new articles/day in steady state |
| Search latency | p95 < 1 s server-side (cache miss), < 50 ms (cache hit) | p95 316 ms / 24 ms |
| Freshness | p95 < 15 min from publisher feed update to searchable | Pipeline lag p95 8.9 s over the last hour. Bursts break the target (§10) |
| Cost | ≤ $20/week budget ceiling (on-demand list-price estimate ~$10.80/week, §8) | $0.97 week-to-date, $3.41 projected for 7 days |

```mermaid
flowchart LR
  FEEDS(["165 RSS/Atom Feeds"]) --> FP["feed-poller"]
  SITES(["Publisher pages"]) --> AF["article-fetcher"]
  CC(["CC-NEWS over HTTPS"]) --> BF["backfill (one-off)"]
  FP & AF -- raw bytes --> BR[("S3 bronze")]
  FP & AF -- 1 msg per item/page --> QP[["SQS process"]] --> PR["processor"]
  PR -- Phase 2 via outbox --> QA[["SQS article-fetch"]] --> AF
  PR & BF -- write-once snapshot --> ST[("S3 staging = COMMIT POINT")]
  PR & BF -- invalid --> QU[("S3 quarantine")]
  ST -- S3 event --> QI[["SQS index-live / index-backfill"]] --> IDX["indexer"] --> PG[("Postgres ctl · serve · ops")]
  ST -- closed hours + watermark --> LC["lake-committer"] --> ICE[("Iceberg silver, Glue + S3")]
  CLIENT(["AI Agent / Browser"]) -- HTTPS --> CF["CloudFront (X-Origin-Verify)"] --> API["FastAPI"] --- PG
  OP(["Operator (AWS MFA + SSM)"]) -. "make admin / tunnel" .-> API
  QP & QA & QI -. poison .-> DLQ[["DLQs"]]
```

### Infrastructure

All the services are hosted on AWS in `eu-west-1`.

- All workers, the PostgreSQL database, and FastAPI run inside Docker containers on one `t4g.medium` EC2 instance.
- Other managed services: S3, SQS + DLQs, AWS Glue, SSM Parameter Store, CloudWatch, and CloudFront.

### Data management principles

1. **Single commit point**: Workers stage an article as a write-once full snapshot only after committing a staging intent in PostgreSQL. Only intents marked `written` are read by the indexer (via S3 event notifications) and the lake committer (via closed staging hours). No worker dual-writes can happen after staging.
2. **Immutable** `article_id` **with URL aliases**: The pipeline computes `article_id` once from the first normalized URL. Redirect and canonical URLs become aliases, duplicate IDs merge through tombstones, and `published_day` is frozen at first sight.
3. **Filtered / invalid / failed routing**: Expected drops increment counters, invalid inputs go to S3 quarantine with a reason code, and transient or unhandled processing failures go to a DLQ. Operators redrive DLQs after a fix ([runbook](runbooks/dlq-redrive.md)).
4. **Lake watermark inside the Iceberg snapshot**: Each silver table stores its last committed staging hour in its snapshot metadata. Per-table watermarks make commits idempotent and resumable without duplicates or skipped hours. The `articles` watermark tracks overall lake progress.
5. **Disposable serving index**: PostgreSQL serves a projection that can be rebuilt from the silver Iceberg tables (full fidelity within the 30-day body retention window). API keys live in `ctl`, not in `serve`.

## 1. Context and constraints

- **Hard limits**: ≤ $20/week on AWS, CLI profile `news-search-engine-mfa`, Terraform IaC, every taggable resource tagged `project = news-search-engine`, and region `eu-west-1`.
- **Languages**: Adding a language requires editing `seeds/languages.yaml` and `seeds/publishers.yaml`, with no code changes.
- **Out of scope**: JavaScript rendering, paywalled content, media storage, personalization, multiple environments, and multi-node high availability.

## 2. Scale envelope

### 2.1 Measured inputs (2026-11-29)

| Fact | Value | How measured |
|---|---|---|
| CC-NEWS WARC files | ~11 per day, 1.07 GB each (~12 GB/day) | `warc.paths.gz` for 2026/10–11 + `HEAD` |
| Records | ~23k per GB → **~270k articles/day, all languages** | First 60 MB of one WARC |
| Language mix | `en` ≈ 25 %, `de` ≈ 5 %, `fr` < 3 % (`<html lang>`) | Same sample |
| Publication delay | Newest file closed ~4.5h before the check | File timestamps |

Consequences: CC-NEWS serves as a backfill source only, the RSS seed over-weights French publishers, and backfill filters CC-NEWS records on seed `article_hosts` before parsing HTML.

### 2.2 Freshness definitions

- `discovery_lag = first_seen_at − published_at` depends on the publisher and our polling interval.
- `pipeline_lag = indexed_at − first_seen_at` is our internal latency, with a target of p95 < 2 min. The feed poller checks healthy feeds every 2–10 min. A worst-case 10-min discovery wait plus the 2-min pipeline target stays inside the 15-min SLO. Failing feeds back off to 60 min and appear as stale outside the SLO.
- `discovery_lag` currently includes items that were already in a feed when it was first polled, so its 24-hour p95 (~24 days on 2026-12-01) measures feed backlog, not polling delay. The metric must exclude items published before the feed's first successful poll before it can be used against the SLO (§10).

## 3. Tier 1 design

The record of question rounds, architecture reviews, and rejected options is in [decision-log.md](decision-log.md).

### D1 Region

`eu-west-1` only.

Alternatives: [next steps](architecture-next-steps.md#d1-region), [rejected](decision-log.md#rejected-alternatives).

### D2 Live sources

Curated RSS/Atom feeds support conditional GET and provide structured title, link, date, and summary fields. Because feeds and articles often live on different hosts, each publisher entry declares both:

```yaml
publishers:
  - { id: bbc-news, name: BBC News, lang: en, tier: 1,          # tier → source_prior in ranking
      feeds: [https://feeds.bbci.co.uk/news/rss.xml, https://feeds.bbci.co.uk/news/world/rss.xml],
      article_hosts: [www.bbc.co.uk, www.bbc.com],              # CC-NEWS filter, politeness, takedown scope
      article_path_allow: ["^/news/"] }                         # optional, drops non-article pages
```

Alternatives: [next steps](architecture-next-steps.md#d2-live-sources), [production](architecture-production.md#sources).

### D3 Backfill

The backfill processes 1–2 days of CC-NEWS filtered on `article_hosts` as a one-off container. The design estimate was ~10–25k articles. The measured run (8 WARCs, 331,727 records) matched 681 records and staged 610, with no French articles: CC-NEWS crawls few of the seed publishers. It runs in two steps:

1. `backfill prepare --days N` writes one ledger row per WARC (§4.1). It also resolves `robots.txt` and TDM reservations (`/.well-known/tdmrep.json`, `tdm-reservation` header) per `article_host`, since WARC records omit both signals.
2. `backfill run` streams one WARC at a time and resumes from the ledger.

Per WARC record, cheapest checks run first:

1. Require `WARC-Type == response`.
2. Require `host ∈ article_hosts` and an allowed path (over 90% of records stop here).
3. Require HTTP 200, HTML content, and `robots.txt` permission.
4. Decode with `warcio` to strip chunked encoding and inner `Content-Encoding`. Resolve charset in order: HTTP `charset` → `<meta charset>` → `charset-normalizer`, decoding `ISO-8859-1` as `windows-1252`.
5. Extract and merge fields (D8), using `WARC-Date` as the date fallback. Filter pages published more than 30 days before `WARC-Date` as `stale_in_crawl`.

Bronze stores a pointer rather than copying WARC bytes: `warc://crawl-data/CC-NEWS/…warc.gz#offset=…&length=…`. Seven-day backfill is a [next step](architecture-next-steps.md#d3-backfill).

### D4 Legal posture (France and EU, not legal advice)

The press publishers' neighbouring right (Directive 2019/790 art. 15, CPI L.218-1) permits only links, individual words, and very short extracts. The TDM exception (art. 4, CPI L.122-5-3) permits internal copies only until the publisher opts out in a machine-readable way and only while needed. GDPR requires a takedown path. Therefore:

- **Returned**: title, link, source, date, language, and a **publisher-authored** summary truncated to ~200 chars. The summary uses the RSS description first, then `<meta name="description">` or `og:description`, recorded in `summary_source ∈ {rss, meta_description, none}`. The API never derives summaries from the body.
- **Stored internally**: full text for 30 days unless the publisher opted out of TDM. Opted-out publishers receive metadata-only indexing (no page fetch, no body).

### D5 Polite collection and re-checks

- **Policy**: The crawler identifies itself as `NewsSearchEngineBot/0.1 (+repo URL; contact)`, caches `robots.txt` for 24h (`protego`), and never bypasses paywalls, logins, or JavaScript. Workers honour `Retry-After` on 429/503 responses and open a per-host circuit breaker for 1h after 5 consecutive failures.
- **Spacing**: request starts to one host are spaced by at least `max(Crawl-delay, 5 s)`.
  - The `article-fetcher` claims a start slot with one atomic conditional `UPDATE` (§4.1), so spacing holds across any number of fetcher tasks. This spaces request *starts* rather than guaranteeing that a slow fetch finishes before the next slot opens.
  - When a slot is busy, the fetcher re-sends the SQS message with `DelaySeconds = min(wait, 900)` and deletes the original. The new message starts with a fresh `ReceiveCount`, so deferrals never reach the DLQ.
  - After 12 deferrals, the fetcher drops the fetch (`host_budget_exceeded`) and leaves the article at `content_quality = 2`.
  - *Rejected*: SQS FIFO with `MessageGroupId = host`. It serializes one message per host but enforces no cooldown and supports no per-message delay.
- **Two-phase indexing**: Phase 1 stages the feed item (title and RSS summary, `content_quality = 2`), making the article searchable within minutes. Phase 2 fetches the HTML page and enriches the same `article_id` (`content_quality = 3`).
- **Phase 2 outbox**:
  - In staging transaction Tx1 (§4.1), before the S3 `PUT`, the processor sets `phase2_state = 'pending'` in `ctl.article_registry`. After Tx2 marks the intent `written`, it sends the fetch message and updates the row to `enqueued`.
  - A sweeper runs every 5 min to send `pending` rows whose Phase 1 intent is `written`, and to re-send rows stuck in `pending` > 5 min or `enqueued` > 2h. A crash between the S3 `PUT` and enqueue therefore only delays Phase 2.
  - The sweeper can re-send a fetch message while the original message is still deferring. That duplicate fetch is harmless because HTTP `GET` is read-only and Phase 2 merging is idempotent on `article_id`, `content_hash`, and snapshot `version`. At worst, a duplicate creates an extra bronze object.
  - `phase2_due_at` also schedules a +24h correction re-check.

| Object | Re-check trigger | Skip rule |
|---|---|---|
| Feed | Adaptive interval: × 0.5 on new items, × 1.5 otherwise, **bounded 2–10 min**. Failing feeds back off to 60 min | HTTP 304, or unchanged feed body hash |
| Feed item | Normalized URL absent from `ctl.url_aliases` | Known URL with identical fingerprint (`title + summary + updated`) |
| Article page | Phase 2 after Phase 1, then one re-check at +24h before freezing | Unchanged body `content_hash` creates no new version |
| Backfill WARC | Ledger status not `done` | Resumes per WARC file |

### D6 Runtime

One `t4g.medium` EC2 instance runs Docker Compose services from one container image: `feed-poller` (with the Phase 2 outbox sweeper), `article-fetcher`, `processor`, `indexer`, `lake-committer` (with the staging-intent sweeper, reconciliation, and daily maintenance), `api`, and `postgres`. Each service sets explicit restart policies and CPU/memory limits. S3, SQS + DLQs, and Glue run as managed AWS services.

Operators run backfill via `docker compose run backfill` (`make backfill`), capped at 1 vCPU, with its own staging prefix and index queue (`nse-index-backfill`). The indexer drains `nse-index-live` first. Running backfill on the live node avoids a second machine for cost and build simplicity while isolating work via container limits and separate queues. Alternatives: [next steps](architecture-next-steps.md#d6-runtime), [production](architecture-production.md#ingestion-and-streaming).

### D7 Article identity

`article_id = sha256(first observed normalized URL)`, assigned once and never recomputed. *Rejected*: `sha256(canonical_url)`. Because the canonical URL is unknown in Phase 1, the ID would change in Phase 2 and leave orphan rows across moving partitions.

1. **Normalize**: Lowercase scheme and host, drop fragments and default ports, strip tracking parameters (`utm_`*, `xtor`, `at_medium`, `fbclid`, `gclid`, `ocid`, `ns_*`, ...), and sort remaining query parameters.
2. **First sight**: Look up every URL form in `ctl.url_aliases`. On a miss, create the ID, insert a `raw` alias, and freeze `published_day` in `ctl.article_registry`. On a hit, reuse the existing ID. Both values travel in every snapshot, so the lake committer never queries PostgreSQL for identity. `published_day = date(first_seen_at)` is an ingestion and retention partition key rather than a publication-date guarantee. Search date filters query `published_at` directly without relying on partition pruning.
3. **Phase 2 and backfill**: Final redirect URLs and `rel=canonical` URLs append as aliases of the **same** ID. Phase 2 messages carry `article_id` and `raw_url`.
4. **Collision**: When an alias already maps to another ID, the older `first_seen_at` survives (tie-break: smaller ID). The losing ID receives a tombstone (`op = delete`, `superseded_by`), its aliases repoint to the survivor, and its registry row stays for 90 days to redirect late messages.

### D8 Pipeline stages and validation

| Stage | Where | Output | On failure |
|---|---|---|---|
| 1. Fetch: feed parse (`feedparser`), polite page fetch, WARC read | `feed-poller`, `article-fetcher`, `backfill` | Raw bytes → bronze (or `warc://` pointer) plus one `process` message per item/page | Backoff and retries. Unparsable feed → quarantine. Persistent failure → DLQ |
| 2. Extract (`trafilatura`, meta tags, JSON-LD) | `processor`, `backfill` | Body, dates, `rel=canonical`, description | Enrichment quarantined, article keeps prior version |
| 3. Language identification | `processor`, `backfill` | `lang`, `lang_confidence`, `lang_source` (§5.2) | Deterministic |
| 4. Identity and merge onto last `written` snapshot | `processor`, `backfill` | Merged fields without `version` (§4.3) | Retry |
| 5. Validate (Pydantic contract) | `processor`, `backfill` | Valid snapshot or typed reason code | Quarantine |
| 6. Embed (`e5-small` ONNX) | `processor`, `backfill` | 384-d float vector | Retry |
| 7. Stage (intent, write-once `PUT`, confirm) | `processor`, `backfill` | `staging/v1/path=…/dt=…/hour=…/{article_id}-{version}.json.gz` (§4.1) | Sweeper resolves intent |
| 8. Index and lake commit | `indexer`, `lake-committer` | `serve.articles` upsert where `version` is higher, and hourly Iceberg commits (D10) for `written` intents | Redelivery then DLQ / next hour |

In staging keys, `dt` and `hour` represent the UTC date and hour of `staged_at`, independent of `published_day`.

Validation is phase-aware:

- The **≥ 200-char body check applies only to HTML page extraction**. Shorter bodies are not stored, the article remains at `content_quality = 2` (or `1` without summary) with reason `body_too_short`, and nothing goes to quarantine.
- Phase 1 requires a non-empty title and a valid URL.
- Dates more than 1h in the future fall back to the next date source (§4.3).
- Languages outside `en`, `fr`, and `de` are filtered.

| Outcome | Examples | Destination |
|---|---|---|
| **Filtered** | Unsupported language, robots/TDM opt-out, `body_too_short`, `stale_in_crawl`, `host_budget_exceeded`, `blocked` | Counter (`ops`) + silver `rejections`, not retried |
| **Invalid** | Unparsable XML, missing title, bad URL, absurd date, `encoding_error`, empty extraction | S3 quarantine (pointer + reason) + `rejections`, replayed after parser fix |
| **Failed** | Timeout, 5xx, unhandled exception | SQS DLQ after 5 receives (14-day retention), alarmed, redriven after fix |

### D9 Bronze

S3 stores one gzipped object per fetched document, content-addressed under `bronze/v1/kind={feed|article}/host={host}/dt={day}/{sha256}.gz`. Placing `host` before `dt` lets a host takedown delete one prefix.

### D10 Lake (silver)

Apache Iceberg tables sit on the AWS Glue Data Catalog, written by `pyiceberg` (copy-on-write) with `lake-committer` as the single writer.

Silver is the system of record. It has three consumers: rebuilding `serve.articles` after a node loss or a schema change, re-embedding the corpus when the embedding model changes, and offline analysis (ranking evaluation, publisher quality) through Athena. Without it, the search index would be the only copy of the data.

- **Hourly commits**: Silver sits off the live freshness path. Running 24 commits/day creates 12× less copy-on-write churn than a 5-min cadence. Each hour selects `ops.staged_log` rows in state `written` (§4.1) after letting the sweeper resolve remaining `intended` rows in that hour. Keeping only the latest version per `article_id` within an hour collapses Phase 1 and Phase 2 into one insert when they land in the same hour.
- **Per-table watermark**: Iceberg commits are atomic per table, not cross-table.
  - The committer commits `url_aliases`, `article_bodies`, and `articles` in order (plus `rejections` for that hour), recording `nse.staging_watermark` in each table's snapshot metadata.
  - A crash between tables leaves earlier tables one hour ahead. This is safe because bodies and aliases without a matching `articles` row are never queried, and restarts resume from each table's watermark.
  - Reported lake progress is the `articles` watermark.
- **Never skip an hour**: Because an expired staging hour looks identical to an empty hour once S3 lifecycle deletes objects, the committer raises `lake_gap` instead of advancing past an expired uncommitted hour (§6).
- **Upserts**: Each day partition group executes `overwrite(df_d, published_day = d AND article_id IN (…))` so only files holding updated IDs rewrite. Freezing `published_day` bounds rewrite cost despite random-hash IDs.
- **Append-only tables**: `article_bodies`, `url_aliases`, and `rejections` anti-join on `(article_id, content_hash)`, `alias_hash`, and `rejection_id` during replays.
- **Daily maintenance at 03:05 UTC**: Compacts yesterday's closed partition into one file, runs partition-aligned retention deletes, runs Athena `VACUUM` per table (expiring snapshots > 24h while keeping 3), records `ops.lake_health` metrics, and uploads `pg_dump -n ctl` to S3.

### D11 Serving store

PostgreSQL 16 + `pgvector` runs in Docker with three schemas:

- `serve`: Holds `articles` with per-language `tsvector` configs and a HNSW index, partitioned weekly on `published_day` (part of the primary key).
- `ctl`: Holds the control plane (feeds, host state, article registry, URL aliases, backfill ledger, blocklist, and `api_keys`), ensuring a rebuild of `serve.articles` never drops API keys.
- `ops`: Holds reconciliation logs, tie-out results, lake health, and quality counters.

On the 4 GB node (`deploy/compose.yaml`), Postgres allocates `shared_buffers=512MB` within a `1024m` container limit (~77 MB of vectors + HNSW graph at Tier 1 scale), while ONNX worker/API containers use ~150 MB per model copy. Alternatives: [next steps](architecture-next-steps.md#d11-serving-store), [production](architecture-production.md#serving-and-retrieval).

### D12 Retrieval and ranking

The API parses and normalizes the query, then pushes all filters (`lang`, `source`, `from`, `to`) into both candidate queries before `LIMIT 100`. It never post-filters an already truncated candidate list. When `lang` is set, the lexical branch uses that language's `tsvector` config (`CASE` dispatch across languages when unset), while the dense branch searches cross-lingually under the same filters. The top 100 lexical candidates (`websearch_to_tsquery` + `ts_rank_cd`) and top 100 dense candidates (cosine distance on `e5` `query:` embeddings) fuse via RRF (`k = 60`), then score as `rrf × recency × source_prior`, where `recency = 0.5 ^ (recency_bias × age_h / 48)` and `source_prior ∈ [0.8, 1.2]` comes from seed `tier`. Exact duplicates collapse (D13), and the top 10 allow at most 3 results per host. `debug=true` returns each score component.

`make test-ranking` runs 32 golden queries against a 53-article synthetic corpus. It guards against regressions (a required result dropping out of the top 10, duplicates both showing) but says nothing about relevance on the live corpus. A labelled live evaluation is the first item in §10.

### D13 Grouping

Tier 1 collapses exact duplicates only. Articles sharing a body `content_hash` (identical wire copies) receive the same `duplicate_group_id` from the indexer in Postgres. Silver tables do not store serving duplicate groups. Near-duplicate and story clustering: [next steps](architecture-next-steps.md#d13-grouping).

### D14 Embeddings

`intfloat/multilingual-e5-small` (384-d, MIT) runs locally as int8 ONNX via `onnxruntime` inside `processor`, `backfill`, and `api` (~20–40 ms per query, zero per-call API cost). Input is title + summary (Phase 1) or title + first ~300 body tokens. Every row stores `embedding_model` and `embedding_input`.

### D15 Caching

The API keeps in-process TTL caches for search results (2 min, preserving the freshness SLO) and query embeddings (24h). Cache keys use SHA-256 hashes, and raw queries are never stored or logged.

### D16 API

Endpoints: `GET /v1/search` (`q`, `lang`, `source`, `from`, `to`, `sort`, `recency_bias`, `limit`, `cursor`, `debug`), `GET /v1/articles/{id}`, `GET /v1/stats`, and `GET /healthz`. Search results return `id`, `url`, `title`, `summary`, `summary_source`, `source`, `lang`, `published_at`, `duplicates[]`, and `score`.

Bearer API keys live in `ctl.api_keys` (D11) as SHA-256 hashes (`owner`, `revoked_at`, `last_used_at`) and are managed only through `nse-admin apikey create|list|revoke`. In-process token-bucket rate limiters enforce per-API-key limits on `/v1/*` and per-IP limits on UI/`/healthz` (default 120 req/min, burst 30, returning `HTTP 429` with `Retry-After`).

### D17 UI and access

FastAPI serves a Jinja2 + HTMX search UI on `/` and `/ui/search` behind HTTP Basic auth, comparing credentials stored in SSM Parameter Store in constant time. Public HTTPS traffic enters through Amazon CloudFront (`*.cloudfront.net`, `PriceClass_100`, caching disabled, forwarding `Authorization` and query strings). CloudFront injects the shared `X-Origin-Verify` secret from SSM (`/nse/origin_verify_secret`) on every origin request. The CloudFront-to-EC2 hop is plain HTTP, so credentials are encrypted only between the client and CloudFront. Operator shell access and `nse-admin` commands go through AWS SSM (`make tunnel`, `make admin`).

### D18 Observability

`GET /v1/stats` reports freshness (`discovery_lag`, `pipeline_lag` p50/p95), counts by path and language, reason counters, SQS queue depths, lake health (watermark lag, file counts, snapshots), reconciliation status (§5.1), feed health, and per-publisher quality (§5.2). Workers emit 8 low-cardinality custom metrics every 60 seconds via `PutMetricData` in the `NewsSearchEngine` namespace (up to 9 series when `backfill` emits `articles_indexed`). CloudWatch alarms cover the failure modes in §6.

## 4. Data model and contracts

Pydantic models in `src/nse/contracts/` are the single source of truth. Tests verify that generated JSON Schemas, Iceberg schemas, and PostgreSQL schemas in `schemas/` stay in sync and remain additive across releases.

### 4.1 Contract artefacts

Staged snapshot of an article in S3 (the commit point, `staging/v1/path=live/dt=2026-11-29/hour=18/9f2c…-3.json.gz`):

```json
{
  "schema_version": 2, "op": "upsert", "article_id": "9f2c41…e41a", "version": 3,
  "published_day": "2026-11-29", "ingest_path": "live", "source_id": "bbc-news",
  "raw_url": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
  "canonical_url": "https://www.bbc.com/news/articles/c4g7xk2v9q1o",
  "lang": "en", "lang_confidence": 0.97, "lang_source": "detected",
  "title": "…", "summary": "…", "summary_source": "rss",
  "published_at": "2026-11-29T18:42:00Z", "published_at_source": "jsonld",
  "first_seen_at": "2026-11-29T18:47:12Z", "staged_at": "2026-11-29T18:58:03Z",
  "content_quality": 3, "content_hash": "b71e…", "body_text": "… (internal, 30 days)",
  "bronze_pointer": "s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/5d1a….gz",
  "embedding_model": "multilingual-e5-small@<revision>", "embedding_input": "title_body",
  "embedding": [0.0123, -0.0456, 0.0789],
  "aliases": [],
  "pipeline_version": "5.0.0"
}
```

(The `embedding` array above illustrates 3 of 384 floats. Every element is a finite float per the Pydantic contract.)

Articles definition in the silver layer (`silver.articles`, illustrative Athena DDL):

```sql
CREATE TABLE silver.articles (
  article_id string, published_day date, version bigint, schema_version int,
  raw_url string, canonical_url string, url_host string, source_id string,
  feed_guid string, categories array<string>, lang string, lang_confidence double, lang_source string,
  title string, summary string, summary_source string,
  published_at timestamp with time zone, published_at_source string, updated_at timestamp with time zone,
  first_seen_at timestamp with time zone, fetched_at timestamp with time zone, staged_at timestamp with time zone,
  content_hash string, content_quality int, tdm_reserved boolean, ingest_path string,
  bronze_pointer string, feed_bronze_pointer string,
  embedding array<float>, embedding_model string, embedding_input string, pipeline_version string)
PARTITIONED BY (published_day) LOCATION 's3://<lake-bucket>/silver/articles/'
TBLPROPERTIES ('table_type' = 'ICEBERG', 'format' = 'parquet',
  'vacuum_max_snapshot_age_seconds' = '86400', 'vacuum_min_snapshots_to_keep' = '3');
```

Other silver tables: `article_bodies (article_id, published_day, content_hash, body_text, staged_at)`, `url_aliases (alias_hash, url, kind, article_id, created_at)`, `fetch_log`, and `rejections`.

`ctl.backfill_ledger`:

```sql
CREATE TABLE ctl.backfill_ledger (
  warc_path    text PRIMARY KEY,                -- crawl-data/CC-NEWS/2026/11/CC-NEWS-…warc.gz
  crawl_day    date NOT NULL,
  status       text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','running','done','failed')),
  attempts     int  NOT NULL DEFAULT 0,         -- give up after 5
  lease_until  timestamptz,                     -- expired lease on 'running' → claimable again
  records_read bigint, records_matched bigint, records_staged bigint,
  records_filtered bigint, records_invalid bigint,
  last_error   text, started_at timestamptz, finished_at timestamptz
);
```

Host slot claim: Returns a row only when a request to `host` may *start* now:

```sql
UPDATE ctl.host_state
SET    next_allowed_at = now() + make_interval(secs => greatest(crawl_delay_s, 5)),
       last_claimed_at = now()
WHERE  host = $1 AND next_allowed_at <= now()
  AND  (breaker_open_until IS NULL OR breaker_open_until <= now())
RETURNING host;
```

Version allocation and staging intent (`processor`, `backfill`). Because no PostgreSQL transaction can span an S3 `PUT`, staging uses an explicit state machine in `ops.staged_log` (`staging_key` PK, `article_id`, `version`, `hour`, `path`, `state ∈ {intended, written, abandoned}`, `created_at`, `written_at`). Consumers trust `ops.staged_log.state`, not the mere presence of an S3 object. The writer prepares merged fields from `last_staged_key` (the last `written` snapshot), then runs:

1. **Tx1 — allocate version and commit intent before the S3** `PUT`:

```sql
BEGIN;
SELECT last_staged_key, inflight_staging_key, published_day, superseded_by
FROM   ctl.article_registry WHERE article_id = $1 FOR UPDATE;
-- inflight_staging_key NOT NULL → another writer holds an unresolved intent:
-- roll back and let SQS redeliver later (staging_in_progress). No version is burned.
UPDATE ctl.article_registry
SET    version = version + 1, inflight_staging_key = $2   -- $2 = {article_id}-{new version}
RETURNING version;                                        -- Phase 1 also sets phase2_state = 'pending' here
INSERT INTO ops.staged_log (staging_key, article_id, version, hour, path, state)
VALUES ($2, $1, <new version>, $3, $4, 'intended');
COMMIT;
```

2. **S3** `PUT`: Upload the serialized snapshot (carrying its allocated `version`) with `If-None-Match: `*. Because the intent is already durable, a crash cannot lose track of the upload.
3. **Tx2 — confirm**: Update `ops.staged_log` to `state = 'written', written_at = now()` and update `ctl.article_registry` (`last_staged_key = $2, inflight_staging_key = NULL`) in one short transaction. For Phase 1, the processor then sends the `article-fetch` SQS message and sets `phase2_state = 'enqueued'`. Consumers act only on `written` intents. When the indexer receives an S3 event for an `intended` row, it leaves the message for redelivery (`staging_not_ready`).
4. **Staging-intent sweeper**: Runs every minute inside `lake-committer` and resolves `intended` rows older than 5 min by checking S3. If the object exists (crash between `PUT` and Tx2), the sweeper performs Tx2 itself. If the object is absent (crash between Tx1 and `PUT`), it marks the intent `abandoned` and clears `inflight_staging_key` so redelivery allocates a fresh version. Version gaps are valid because consumers require only monotonic `version` increases (§4.3).

### 4.2 Identity

Defined in D7: `article_id` and frozen `published_day` live in `ctl.article_registry`, with all URL forms in `ctl.url_aliases` (mirrored in silver for rebuilds). `published_day = date(first_seen_at)` acts as an ingestion and retention partition key rather than a publication-date claim. Search date filters evaluate `published_at` directly without relying on partition pruning. Thus, the 30-day and 90-day retention windows in §4.4 run from first sight even if `published_at` updates later.

### 4.3 Merge rules

Every snapshot is a full record. Consumers apply a snapshot only when its `version` exceeds the version they hold.

| Field                                 | Phase 1 (feed)          | Phase 2 (HTML)                     | Backfill (WARC)                  | Rule                                                                                                                                            |
| ------------------------------------- | ----------------------- | ---------------------------------- | -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `title`                               | Feed title              | `og:title` / `<title>`             | Same as Phase 2                  | Keep existing non-empty                                                                                                                         |
| `summary`, `summary_source`           | RSS description         | — (never the body)                 | Meta / `og:description`          | `rss` > `meta_description` > `none`, never downgraded                                                                                           |
| `published_at`, `published_at_source` | Feed date               | JSON-LD / `article:published_time` | Same, else `WARC-Date`           | `jsonld`/`html_meta` > `feed` > `warc_date` > `first_seen`. Dates > 1h in the future fall to the next source. `published_day` **never changes** |
| `updated_at`                          | Feed `<updated>`        | `article:modified_time`            | Same as Phase 2                  | Latest                                                                                                                                          |
| `canonical_url`                       | —                       | Final URL + `rel=canonical`        | `rel=canonical`, else target URI | Set by HTML sources                                                                                                                             |
| Body, `content_hash`                  | —                       | If ≥ 200 chars and no TDM opt-out  | Same                             | Set when available                                                                                                                              |
| `content_quality`                     | 2, or 1 without summary | 3 if a body is stored              | 3 / 2 / 1                        | Maximum                                                                                                                                         |
| `lang*`                               | §5.2 on title + summary | §5.2 on body                       | §5.2 on body                     | Highest confidence                                                                                                                              |
| `feed_guid`, `categories`             | Feed                    | —                                  | `article:section`                | Feed values kept                                                                                                                                |
| `embedding`                           | Title + summary         | Title + body                       | Title + body, else description   | Recomputed when input changes                                                                                                                   |

### 4.4 Retention, takedown, rebuild

| Layer | Retention | Mechanism |
|---|---|---|
| Bronze (live) / backfill | 30 days / pointer to Common Crawl | S3 lifecycle / no copy |
| Staging | 7 days (> max tolerated lake outage of 72h, §6) | S3 lifecycle, configurable via Terraform variable |
| Quarantine | 30 days, key `quarantine/v1/host={host}/dt=…/` | S3 lifecycle |
| Silver `articles`, `url_aliases` / `article_bodies`, `fetch_log`, `rejections` | 90 days / 30 days | Daily partition-aligned delete |
| Iceberg snapshots | 24h, keep 3 | Daily `VACUUM` (time travel disabled) |
| Postgres `serve` / `ctl` registry + aliases / `ops` logs | 30 / 90 / 7 days | Weekly `DROP PARTITION` / daily deletes / daily `ctl` dump to S3 (7 days) |
| DLQ / query logs / CloudWatch logs | 14 days / never stored / 14 days | SQS max / zero retention / log group retention |

**Takedown** (GDPR or publisher request, by URL or host):

1. Add the URL or host to `ctl.blocklist`. Every writer and replay command checks it and filters matches as `blocked`.
2. Stage content-free tombstones (`op = delete`). The indexer and lake committer delete matching rows across `serve.articles` and all silver tables.
3. Delete matching S3 prefixes: bronze and quarantine by host (or article key for URL takedowns), and staging snapshots across the 7-day retention window while keeping tombstones.
4. Daily `VACUUM` removes deleted Parquet files physically within ~48h.

**Rebuilding** `serve.articles` **from silver** preserves full fidelity only inside the 30-day body retention window. A deploy-time config check enforces `lake_bodies_retention_days >= serve_retention_days`. Rebuilding rows older than 30 days recovers title, summary, and stored embedding without body FTS.

### 4.5 Schema evolution

Every snapshot carries `schema_version`. In-place changes must remain additive and nullable (Iceberg field IDs keep renames safe). Breaking changes require a new table version and replay. PostgreSQL migrations are numbered SQL files run at deploy.

## 5. Data quality

### 5.1 Reconciliation

Reconciliation is per-key and **eventually consistent**. Because no database transaction can span an SQS send or an S3 write, each `ops` log documents what is atomic and how gaps resolve. Logs (`emitted_log`, `outcome_log`, `staged_log`, `indexed_log`, `lake_applied_log`) are idempotent and retained for 7 days.

| Log | Atomic with | Not atomic with — resolution |
|---|---|---|
| `emitted_log` (`feed-poller`, `article-fetcher`, `backfill`) | The writer's `ctl` checkpoint (feed poll state or ledger row) | SQS send. Written as `emitted` before send and updated to `sent` on ack. Unsent rows rediscover on the next feed poll or ledger resume |
| `outcome_log` (`processor`) | `ops` reason and quality counters in the same transaction | Silver `rejections`. Outcomes are terminal in `ops` immediately and land in silver on the next hourly lake commit (T3 covers the interval) |
| `staged_log` (§4.1) | Version allocation (Tx1 `intended`, Tx2 `written`) | S3 object presence. The sweeper checks S3 and transitions stale intents to `written` or `abandoned` |
| `indexed_log` (`indexer`) | `serve.articles` upsert or skip in the same Postgres transaction | — |
| `lake_applied_log` (`lake-committer`) | Written immediately after each table's Iceberg commit | The Iceberg commit itself. On restart after a crash, the committer backfills missing rows from that snapshot's watermark before tie-outs run |

Hourly tie-outs classify every key as **terminal**, **in-flight**, or **divergent**. Reporting for hour `H` runs at `H + 2h`, and a key counts as divergent only once it is older than **6h** (above the ~3h max politeness deferral chain plus retry slack) and neither terminal nor in-flight. In-flight keys at any age (queued messages, deferrals, unresolved intents, DLQ items, or Phase 2 rows inside sweeper deadlines) never trigger divergence.

| Tie-out | Left side | Right side (terminal states) | In-flight examples |
|---|---|---|---|
| T1 intake | Emitted keys (`emitted_log`) | `written` staged snapshot, filtered, or invalid (`outcome_log`) | Queued or deferred message, DLQ item, item awaiting poll |
| T2 serving | `written` staging keys (`staged_log`) | Applied or skipped as stale (`indexed_log`) | S3 event queued, indexer deferred on `intended` intent |
| T3 lake | `written` staging keys for hour H | Keys recorded in `lake_applied_log` (`article_id` + `version`) | Hour not yet committed, committer behind (watermark lag, §6) |
| T4 Phase 2 | Registry rows `pending` / `enqueued` | Fetch emitted for the article | Inside sweeper deadlines (D5), active deferral chain |

Divergence above **max(5 records, 0.5%)** in an hour sets `recon_divergence = 1` (alarm, §6) and surfaces in `/v1/stats` for 24 hours alongside in-flight counts. Remediation:

- **T2**: `lake-committer` automatically replays hour H's staging keys to the index queue.
- **T3**: Run `nse-admin lake replay --hour H` (idempotent overwrite by key and anti-join on append-only tables).
- **T1**: Inspect DLQs and quarantine, then replay from the bronze snapshot ([runbook](runbooks/t1-reconciliation-remediation.md)).

### 5.2 Language identification and extraction quality

Stage 3 (D8) identifies language using fastText `lid.176.ftz` (~1 MB, 176 languages) on title + summary, or on the body when extracted:

| Situation | Result (`lang_source`) |
|---|---|
| Detector confidence ≥ 0.80 | Detected language (`detected`) |
| Lower confidence with declared language (feed `<language>`, `<html lang>`, `og:locale`) | Declared (`declared`) |
| Text < 20 chars and no declaration | Seed publisher `lang` (`seed`) |
| Declared and detected disagree with detector ≥ 0.80 | Detected wins, increments `lang_disagreement` for publisher |

`ops.quality_counts` aggregates daily per publisher × language counters in Postgres (avoiding high-cardinality publisher dimensions in CloudWatch): pages fetched, extraction success (`bodies_stored / pages_fetched`), `body_too_short` rate, empty extractions, `lang_disagreement` rate, summary coverage, and date source mix. `/v1/stats` flags a publisher as **degraded** when 24h extraction success drops below 60% or falls more than 20 percentage points below its 7-day median.

Golden extraction fixtures under `tests/fixtures/extraction/<source_id>/` pair recorded publisher HTML with expected title, date, language, and body bounds. CI fails on regression. Fixtures exist for 12 of the 79 publishers. The other publishers rely on the runtime `degraded` flag only.

## 6. Structural risks and alarms

| Risk | Containment | Signal (warn / critical) |
|---|---|---|
| **Staging expires during lake outage** | Staging 7d > 72h tolerated outage. Alarm fires at 6h lag. Beyond 72h, raise `staging_retention_days`. Beyond 7d, regenerate staging from bronze (30d). Committer raises `lake_gap` instead of skipping expired hours | Watermark lag > 2h / > 6h, `lake_gap` |
| Phase 2 enqueue lost after staging `PUT` | Outbox + sweeper (D5) | T4 divergent > 0 |
| Layers drift apart | Hourly reconciliation (§5.1) | `recon_divergence` |
| Publisher template change | Per-publisher yield + golden fixtures (§5.2) | Publisher `degraded` |
| Wrong language metadata | Detector + fallback rules (§5.2) | `lang_disagreement` > 10% |
| Copy-on-write churn | Hourly commits, in-batch dedup, partition-scoped overwrite, append-only bodies | Commit duration > 60 s / > 240 s |
| Small files / metadata growth | Daily compaction and `VACUUM` | > 50 files in closed partition, snapshots > 100 |
| Body expires before serving window | Deploy check enforces `lake_bodies_retention_days >= serve_retention_days` | Deploy fails |
| Hot host | Deferral cap → `host_budget_exceeded` | > 5% of fetches |
| Unbounded control-plane state | Daily delete > 90 days | `ctl` > 2 GB |
| Single node failure | EC2 auto-recovery, rebuild `serve.articles` from silver, restore `ctl` from daily 03:05 UTC S3 dump (24h RPO: API keys, blocklist takedowns, and registry entries since the last dump must be re-applied) | Status check failed |
| CPU credits (`t4g`) | Backfill capped at 1 vCPU, run off-peak | Credit balance < 30% / < 10% |
| Dead feeds | Daily feed-health job disables after 7 days of 4xx | > 10% stale / > 25% |
| Poison messages | Redrive after fix (runbook) | DLQ depth > 0 |

`/v1/stats` exposes all operational metrics. **Tier 1 alarms** notify `alert_email` via SNS:

| Alarm | Condition |
|---|---|
| `nse-dlq-not-empty` | `ApproximateNumberOfMessagesVisible > 0` across the 4 DLQs for 5 min |
| `nse-ingestion-stopped` | Custom `articles_indexed` (`ingest_path=live`) ≤ 0 over 30 min |
| `nse-lake-behind` | `lake_watermark_lag_hours > 6` or `lake_gap >= 1` |
| `nse-recon-divergence` | `recon_divergence >= 1` |
| `nse-api-5xx-rate` | `api_5xx_errors / api_requests > 5%` over 10 min |
| `nse-ec2-auto-recovery` | `StatusCheckFailed_System >= 1` for 2 min → triggers EC2 recover + SNS |
| `nse-weekly-cost-ceiling` | AWS Budget (`$80/month`, equivalent to `$20/week`) at 50/80/100% forecasted and 100% actual |

## 7. Security baseline

The deployment allows no SSH and no `0.0.0.0/0` ingress. Operators connect through SSM Session Manager only (`make tunnel`, `make admin`). The EC2 security group permits inbound port `8000` only from the AWS CloudFront origin-facing managed prefix list (`com.amazonaws.global.cloudfront.origin-facing`), and CloudFront injects the `X-Origin-Verify` shared secret (`/nse/origin_verify_secret`) on every request. IMDSv2 is required with hop limit `2` for container IAM access. EBS volumes are encrypted, and all S3 buckets enforce Block Public Access, TLS-only bucket policies, and SSE-S3. Secrets (Postgres password, UI Basic auth credentials, and origin-verify secret) live in SSM `SecureString` parameters. One instance role, scoped to project buckets, queues, `/nse/*` parameters, CloudWatch namespace `NewsSearchEngine`, and the `silver` Glue database, serves all containers. Any container can therefore act with the permissions of every other container; per-workload roles need ECS or Lambda ([next steps](architecture-next-steps.md#security)).

Known weaknesses: the CloudFront-to-origin hop is unencrypted (D17), and the crawler `User-Agent` contact address is a placeholder, so a publisher cannot reach the operator.

## 8. Cost model

Unsubsidized on-demand list-price estimate in `eu-west-1` (USD before tax, 168 hours/week):

| Item (`eu-west-1`, per week)                              | Rate & Usage Basis                                                                                                                                                                                        | Weekly Estimate    |
| --------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------ |
| EC2 `t4g.medium` on-demand                                | `$0.0368/hr × 168h` (Linux shared tenancy)                                                                                                                                                                | **$6.18**          |
| EBS `gp3` (40 GB) + Public IPv4 (egress + CF origin)      | `40 GB × $0.088/GB-mo × 7/30.44` (`$0.81`) + `$0.005/hr × 168h` (`$0.84`)                                                                                                                                 | **$1.65**          |
| S3 (`bronze`, `staging`, `quarantine`, `lake`, `tfstate`) | ~30–40k `PUT`/day (`$0.005/1k`), `GET`/`LIST`, ~10–30 GB (`$0.023/GB-mo`)                                                                                                                                 | **~$1.50**         |
| SQS + Glue Data Catalog + Athena `VACUUM`                 | ~3.6M SQS req/mo after 1M free (`$0.40/1M`), Glue < 1M free, Athena `5 tables/day × 10 MB min` (`$5/TB`)                                                                                                  | **~$0.25**         |
| CloudWatch + ECR + SSM + Budgets + SNS                    | 8 metrics / up to 9 series (`$0.30/mo`), `PutMetricData` every 60s (`$0.01/1k`), 6 alarms / 11 metric-alarms (`$0.10/mo`), 14-day logs (`$0.57/GB` above 5 GB/mo free tier), ECR `< 1 GB` (`$0.10/GB-mo`) | **~$1.20**         |
| CloudFront (`PriceClass_100`, `*.cloudfront.net`)         | Always Free Tier covers 1 TB/mo egress + 10M req/mo. EC2-to-CloudFront origin egress is `$0.00/GB`                                                                                                        | **$0.00**          |
| CC-NEWS transfer (`data.commoncrawl.org` HTTPS)           | EC2 internet ingress is `$0.00/GB` (cross-region S3 fallback would be `$0.02/GB` ≈ `$0.24–$0.47` one-off)                                                                                                 | **$0.00**          |
| **Total (on-demand list price)**                          | Inside the $20/week (`$80/month`) AWS Budget ceiling                                                                                                                                                      | **~$10.78 / week** |

Week-to-date spend reported by `make cost` during M4/M5 verification was $0.00 because of AWS Free Tier allowances and account credits. The ~$10.80/week total above is the unsubsidized steady-state run rate.

Avoided on purpose to control cost: NAT Gateway (~$8/week), ALB (~$4.50/week), AWS WAFv2 (~$6+/month), managed OpenSearch, Bedrock API calls, and multi-region deployment.

## 9. Build order

Work progressed through six milestones (`M0`–`M5`) with explicit exit criteria:

| Milestone | Scope | Exit criterion |
|---|---|---|
| **M0 Tier 0 slice** (`v0.0.0`) | Contracts, URL normalization + identity, one feed → Phase 1 → staging → indexer (FTS + embedding) → `/v1/search`, hourly Iceberg commit with watermark | Search returns article, one silver row written, feed re-poll creates no new version |
| **M1 Deploy the slice** (`v1.0.0`) | Terraform: remote state, S3 buckets + SQS notifications, SQS + DLQs, Glue DB, EC2 + SSM + IAM role, AWS Budget | M0 exit criterion passes on AWS via `make tunnel` |
| **M2 Live path** (`v2.0.0`) | 79 publishers (165 feeds), `article-fetcher` (host slots, deferrals), outbox sweeper, merge rules, fastText `langid`, phase-aware validation, quarantine | Phase 2 enriches same `article_id`, politeness integration test passes |
| **M3 Data hygiene** (`v3.0.0`) | Reconciliation T1–T4, daily lake maintenance, retention, takedown, CloudWatch alarms, `/v1/stats` | Takedown and crash-replay tests pass, tie-outs green for 24 consecutive hours (not yet met, §10) |
| **M4 Backfill + UI** (`v4.0.0`) | 1–2 days of CC-NEWS backfill, hybrid ranking + duplicate collapse, TTL caches, Basic-auth Jinja2 + HTMX UI | Backfill ledger `done`, golden-query ranking suite passes |
| **M5 Public demo + security** (`v5.0.0`) | CloudFront HTTPS ingress, CloudFront-only origin SG + `X-Origin-Verify`, per-key / per-IP rate limiting, UI credential rotation (`make rotate-ui-credentials`) | Public HTTPS API + UI verified without AWS creds, direct origin blocked, rate limits + key revocation verified |

## 10. Known gaps and lessons

### 10.1 Gaps observed on AWS

Source: [`/v1/stats`](evidence/stats-2026-12-01T0635Z.json) and Postgres queries on the node, 2026-12-01 at 06:35 UTC, about 26 hours after the first live article.

| Gap | Evidence | Impact |
|---|---|---|
| Bursts drain slowly | The go-live burst (5,882 items, 2026-11-30 11:00–13:00 UTC) was indexed with a p95 of 24–44 min. Every later hour has p95 ≤ 22 s, and the last hour has p95 8.9 s. The 24-hour p95 is 1,304 s | The 2-min target holds in steady state only. A new publisher or a restart after an outage breaks it |
| T1 intake divergence | Every evaluated hour since T1 started (2026-11-30 15:00 UTC): 9–13% of emitted keys stay in flight, then count as divergent after 6 h. T2–T4 green, DLQs empty | Either T1 misclassifies some keys (for example deferred fetches) or feed items are lost before staging. Not diagnosed yet |
| T1 has no replay tool | The [T1 runbook](runbooks/t1-reconciliation-remediation.md) ends with building `ProcessMessage` payloads by hand | Remediation is slow and error-prone |
| `discovery_lag` mixes in feed backlog | 24-hour p50 2.6 h, p95 ~24 days. Last hour: p50 6 min | The 24-hour value cannot be used against the SLO (§2.2) |
| Volume at the low end | ~5.6k new live articles/day in steady state | One week reaches ~45k with the go-live backlog, below the 50k target |
| Low backfill yield | 610 staged from 331,727 records, 0 French | Backfill cannot close the volume gap |
| 29% of live articles have no body | 2,595 at `content_quality = 2` (title + RSS summary), 274 at 1 (title only), 7,186 at 3. Cumulative refusals: 2,398 `robots_disallowed`, 1,129 `tdm_opt_out`, 654 `host_budget_exceeded` | These articles match on title and summary only. `/v1/stats` does not report body coverage |
| Stale lake lag in `/v1/stats` | `articles_watermark_lag_hours` comes from `ops.lake_health`, written once a day at 03:05 UTC. T3 is green every hour | The endpoint shows the lag as of 03:05, not the current lag |
| Stage timestamps are overwritten | `serve.articles.staged_at` holds the latest version, while `indexed_at` keeps the first | Pipeline lag cannot be split by stage from the serving table |
| Ranking quality not measured live | The golden suite is synthetic (D12) | Ranking changes cannot be compared on real queries |
| Unencrypted origin hop | CloudFront to EC2 uses HTTP (D17) | Bearer tokens and Basic auth credentials cross that hop in clear text |

### 10.2 Next fixes, in order

1. **Live relevance evaluation.** Label ~50 agent-style queries per language on the live corpus (entity lookups, "what happened with X this week", cross-lingual queries) and track nDCG@10 and recall@50 per release. Retrieval quality is what an agent consumes. Today it has the least evidence behind it.
2. **Find the T1 root cause and add `nse-admin replay emitted --hour H`.** Start from the keys that stay in flight, and check whether they are deferred fetches. The command rebuilds process messages from bronze, so the runbook becomes one command.
3. **Drain bursts faster.** Record the first `staged_at` per article so lag can be split by stage, then batch embeddings or add `processor` replicas for the slow stage. Report a per-hour lag p95 next to the 24-hour value in `/v1/stats`.
4. **Fix `discovery_lag`.** Exclude items published before the feed's first successful poll.
5. **Report body coverage and current lake lag.** Add the share of articles at `content_quality = 3` per publisher to `/v1/stats`, and compute the watermark lag on read instead of at 03:05.
6. **Encrypt the origin hop.** Use origin TLS or a CloudFront VPC origin ([next steps](architecture-next-steps.md#d17-ui-and-access)).

### 10.3 Lessons

- Most of the effort went into write-path correctness: the commit point, identity, and reconciliation. That work found a real problem within a day (T1). For an agent-facing product the larger risks are coverage and relevance, and those got the least measurement. With a second pass I would build the live evaluation set before the M4 ranking work.
- The backfill estimate came from the record density of all CC-NEWS languages (§2.1), not from the match rate on seed hosts. Measuring the seed-host match rate on one WARC would have shown the low yield before the work started.
- The legal posture (D4) is correct, but its cost is visible in the data: 29% of live articles carry no body text. At Tier 1 the only full fix is licensed content (Tier 3).
- The release freshness check used a one-hour window and missed the go-live burst. Freshness should be reported both over the last hour and per hour over 24 hours, so a burst is visible without hiding the steady state.
