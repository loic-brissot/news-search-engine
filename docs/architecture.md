# Architecture — News Search Engine (Tier 1)

> **Status: DRAFT v3.** This document describes only what is built (Tier 1). Tier 2: [architecture-next-steps.md](architecture-next-steps.md). Tier 3: [architecture-production.md](architecture-production.md). History and rejected alternatives: [decision-log.md](decision-log.md).

## Summary

**Mission** ([brief](brief.md)): search any query, get back ranked news articles in English, French and German. The accent is on data management: collection hygiene, identity, idempotency, error routing, lakehouse, retention.

| Scale envelope (Tier 1) | Target |
|---|---|
| Sources | ~60 publishers, ~150 RSS/Atom feeds (French over-weighted) + 1–2 days of CC-NEWS backfill |
| Volume | ~5–15k new articles/day; ~50–100k searchable by the end of the week |
| Search latency | p95 < 1 s server-side (cache miss), < 50 ms (cache hit) |
| Freshness | p95 < 15 min from publisher feed update to searchable |
| Cost | ≤ $20/week (estimate ~$10–12, §8) |

```mermaid
flowchart LR
  FEEDS(["Publisher feeds"]) --> FP["feed-poller"]
  SITES(["Publisher pages"]) --> AF["article-fetcher"]
  CC(["CC-NEWS over HTTPS"]) --> BF["backfill (one-off)"]
  FP & AF -- raw bytes --> BR[("S3 bronze")]
  FP & AF -- 1 msg per item/page --> QP[["SQS process"]] --> PR["processor"]
  PR -- Phase 2 via outbox --> QA[["SQS article-fetch"]] --> AF
  PR & BF -- write-once snapshot --> ST[("S3 staging = COMMIT POINT")]
  PR & BF -- invalid --> QU[("S3 quarantine")]
  ST -- S3 event --> QI[["SQS index-live / index-backfill"]] --> IDX["indexer"] --> PG[("Postgres ctl · serve · ops")]
  ST -- closed hours + watermark --> LC["lake-committer"] --> ICE[("Iceberg silver, Glue + S3")]
  OP(["Operator / agent via SSM port forwarding"]) --> API["FastAPI"] --- PG
  QP & QA & QI -. poison .-> DLQ[["DLQs"]]
```

All boxes except S3, SQS and Glue are Docker Compose services on one EC2 t4g.medium in eu-west-1.

**Five invariants** (everything else is negotiable):

1. **Single commit point.** An article is staged as a write-once full snapshot (`If-None-Match: *`) only after a staging intent has been committed in Postgres (§4.1). The indexer (via S3 event notifications) and the lake committer (via closed staging hours) consume only intents marked `written`, independently; nobody dual-writes after that.
2. **Immutable `article_id` with URL aliases.** The ID comes from the first observed URL and never changes. Redirect and canonical URLs become aliases, duplicate IDs merge through tombstones, and `published_day` is frozen at first sight.
3. **Filtered / invalid / failed routing.** Expected drops go to counters, bad input goes to quarantine with a reason code, and only processing failures go to a DLQ.
4. **Lake watermark inside the Iceberg snapshot.** Each table's commit carries the last staging hour it contains. Per-table watermarks make commits idempotent and resumable without duplicates or skipped hours; the `articles` watermark is the progress of record (D10).
5. **Disposable serving index.** Postgres `serve.articles` is a projection, rebuilt from silver (full fidelity within the body retention window, §4.4). API keys are not in `serve`; they live in `ctl` (D11).

**Decisions**: the record of the question rounds and reviews, and every rejected alternative, is in [decision-log.md](decision-log.md).

## 1. Context and constraints

- **Hard limits**: ≤ $20/week of AWS, profile `news-search-engine-mfa`, Terraform, every resource tagged `project = news-search-engine`, region `eu-west-1`. The brief suggests ~4h: a Tier 0 vertical slice fits that, and the full Tier 1 is sized for < 12h (§9).
- **Languages**: adding one is a configuration change (seed list + analyzer mapping), not a code change.
- **Out of scope**: JavaScript rendering, paywalled content, media, personalization, multiple environments, high availability.

## 2. Scale envelope

### 2.1 Measured inputs (2026-11-29)

| Fact | Value | How measured |
|---|---|---|
| CC-NEWS WARC files | ~11 per day, 1.07 GB each (~12 GB/day) | `warc.paths.gz` for 2026/10–11 + `HEAD` |
| Records | ~23k per GB → **~270k articles/day, all languages** | First 60 MB of one WARC |
| Language mix | `en` ≈ 25 %, `de` ≈ 5 %, `fr` < 3 % (`<html lang>`) | Same sample |
| Publication delay | Newest file closed ~4.5h before the check | File timestamps |

Consequences: CC-NEWS is a backfill source only; the RSS seed must over-weight French; CC-NEWS is filtered on seed hosts before any parsing.

### 2.2 Freshness definitions

`discovery_lag = first_seen_at − published_at` depends on the publisher and on our poll interval. `pipeline_lag = indexed_at − first_seen_at` is fully ours, with a target of p95 < 2 min. Healthy feeds are polled **every 2–10 min** (D5): a worst-case 10-min discovery wait plus the 2-min pipeline target stays inside the 15-min SLO. Failing feeds back off to 60 min and are reported as stale, outside the SLO.

## 3. Tier 1 design

Each decision shows the chosen option only; alternatives are linked.

### D1 Region

`eu-west-1` only. The backfill reads CC-NEWS over HTTPS: inbound traffic is free, and the worst case is $0.02/GB ≈ $0.24 per day of CC-NEWS. Alternatives: [next steps](architecture-next-steps.md#d1-region), [rejected](decision-log.md#rejected-alternatives).

### D2 Live sources

Curated RSS/Atom feeds: publisher-sanctioned, conditional GET (`ETag`, `If-Modified-Since` → 304), structured title/link/date/summary. Feeds and articles often live on different hosts, so the seed declares both:

```yaml
publishers:
  - { id: bbc-news, name: BBC News, lang: en, tier: 1,          # tier → source_prior in ranking
      feeds: [https://feeds.bbci.co.uk/news/rss.xml, https://feeds.bbci.co.uk/news/world/rss.xml],
      article_hosts: [www.bbc.co.uk, www.bbc.com],              # CC-NEWS filter, politeness, takedown scope
      article_path_allow: ["^/news/"] }                         # optional, drops non-article pages
```

Alternatives: [next steps](architecture-next-steps.md#d2-live-sources), [production](architecture-production.md#sources).

### D3 Backfill

**1–2 days of CC-NEWS filtered on `article_hosts`** (~10–25k articles), as a one-off container in two commands:

1. `backfill prepare --days N` writes one ledger row per WARC (§4.1). It also pre-resolves, per article host, `robots.txt` for our user agent and the TDM reservation (`/.well-known/tdmrep.json`, `tdm-reservation` header). Neither signal is inside WARC records.
2. `backfill run` streams one WARC at a time and resumes from the ledger.

Per record, cheapest checks first:

1. `WARC-Type == response`.
2. Host ∈ `article_hosts` and path allowed (over 90 % of records stop here).
3. HTTP 200, HTML, robots allows the path.
4. Decode with `warcio` (removes chunked encoding and the inner `Content-Encoding`). Charset order: HTTP `charset` → `<meta charset>` → `charset-normalizer`, with `ISO-8859-1` decoded as `windows-1252`.
5. Extract and merge (D8), with `WARC-Date` as the date fallback. Pages published more than 30 days before their `WARC-Date` are filtered (`stale_in_crawl`).

Bronze is a pointer, not a copy: `warc://crawl-data/CC-NEWS/…warc.gz#offset=…&length=…`. Seven days is a [next step](architecture-next-steps.md#d3-backfill).

### D4 Legal posture (France / EU, not legal advice)

The press publishers' neighbouring right (Directive 2019/790 art. 15, CPI L.218-1) allows only links, individual words and very short extracts. The TDM exception (art. 4, CPI L.122-5-3) allows internal copies unless the publisher opted out in a machine-readable way, and only for as long as needed. GDPR requires a takedown path. Therefore:

- **Returned**: title, link, source, date, language, and a **publisher-authored** summary truncated to ~200 chars. The summary is the RSS description, else `<meta name="description">` / `og:description`, recorded in `summary_source ∈ {rss, meta_description, none}`. The body is never a summary source.
- **Stored internally**: full text for 30 days, unless the publisher opted out of TDM. Opted-out publishers get metadata-only indexing (no fetch, no body).

### D5 Polite collection and re-checks

- **Policy**: user agent `NewsSearchEngineBot/0.1 (+repo URL; contact)`; `robots.txt` cached 24h (`protego`); no paywall bypass, login or JavaScript; 429/503 honour `Retry-After`; per-host circuit breaker after 5 consecutive failures (1h).
- **Request starts are spaced by at least `max(Crawl-delay, 5 s)`.**
  - The article-fetcher claims a start slot with one atomic conditional `UPDATE` (§4.1), so the spacing holds with any number of fetcher tasks. This spaces request *starts*; it does not promise that a slow fetch has finished before the next start becomes due.
  - If the slot is taken, the message is re-sent with `DelaySeconds = min(wait, 900)` and the original is deleted. The new message starts with a fresh `ReceiveCount`, so deferrals never reach the DLQ.
  - After 12 deferrals the fetch is dropped (`host_budget_exceeded`) and the article stays at `content_quality = 2`.
  - *Rejected*: SQS FIFO with `MessageGroupId = host`. It gives one in-flight message per host but no cooldown, and FIFO has no per-message delay.
- **Two-phase indexing**: Phase 1 stages the feed item (title + RSS summary, `content_quality = 2`), so the article is searchable within minutes. Phase 2 fetches the page and enriches the same `article_id` (`content_quality = 3`).
- **Phase 2 outbox**:
  - In staging transaction Tx1 (§4.1), which commits **before** the S3 `PUT`, the processor sets `phase2_state = 'pending'` in `ctl.article_registry`. After the intent is marked `written`, it sends the fetch message and marks the row `enqueued`.
  - A sweeper (every 5 min) sends rows that are `pending` with a `written` Phase 1 intent, and re-sends rows stuck in `pending` > 5 min or in `enqueued` > 2h. A crash between the staging `PUT` and the enqueue therefore only delays Phase 2.
  - The sweeper may re-send an article-fetch message for an article whose original fetch is still working through its deferral chain. This duplicate is harmless: fetching is read-only, and Phase 2 merging is idempotent (same `article_id`, the `content_hash` check in the re-check table below, and the consumer version check), so a duplicate fetch creates at most an extra bronze object — never a second article or a divergent version.
  - `phase2_due_at` also schedules the +24h correction re-check.

| Object | Re-check trigger | Skip rule |
|---|---|---|
| Feed | Adaptive interval, × 0.5 on new items, × 1.5 otherwise, **bounded 2–10 min**; 60 min while failing | 304, or unchanged feed body hash |
| Feed item | Normalized URL not in `ctl.url_aliases` | Known URL with the same fingerprint (`title + summary + updated`) |
| Article page | Phase 2 after Phase 1; re-check at +24h, then frozen | Same body `content_hash` → no new version |
| Backfill WARC | Not `done` in the ledger | Resumable per file |

### D6 Runtime

One EC2 t4g.medium runs Docker Compose services from **one image**: feed-poller (plus the Phase 2 outbox sweeper), article-fetcher, processor, indexer, lake-committer (plus the staging-intent sweeper, reconciliation and maintenance), API and Postgres. Each service has its own restart policy and CPU/memory limits. S3, SQS + DLQs and Glue are the real managed services.

The backfill is `docker compose run backfill`, capped at 1 vCPU, with its own staging prefix and index queue; the indexer drains `index-live` first. Running backfill on the live machine **deviates from the initial "different machines" requirement**, for cost and build time; isolation comes from containers and queues. Alternatives: [next steps](architecture-next-steps.md#d6-runtime), [production](architecture-production.md#ingestion-and-streaming).

### D7 Article identity

`article_id = sha256(first observed normalized URL)`, assigned once and never recomputed. *Rejected*: `sha256(canonical_url)`. The canonical URL is unknown in Phase 1, so the ID would change in Phase 2, leaving orphan rows and a moving partition.

1. **Normalize**: lowercase scheme and host; drop the fragment and default ports; strip configured tracking parameters (`utm_*`, `xtor`, `at_medium`, `fbclid`, `gclid`, `ocid`, `ns_*`, …); sort the remaining query parameters.
2. **First sight**: look up every available URL form in `ctl.url_aliases`. On a miss, create the ID, register a `raw` alias and freeze `published_day` in `ctl.article_registry`; on a hit, reuse the ID. Both values travel in every snapshot, so the lake committer never reads Postgres. `published_day = date(first_seen_at)` at first sight; it is an ingestion/retention partition key, not a claim about publication date. Search date filters always use `published_at` and do not rely on partition pruning for correctness.
3. **Phase 2 / backfill**: the final URL (after redirects) and `rel=canonical` become aliases of the **same** ID; the Phase 2 message carries `article_id` and `raw_url`.
4. **Collision** (an alias already points to another ID): the survivor is the earliest `first_seen_at` (tie-break: smaller ID). The loser gets a tombstone (`op = delete`, `superseded_by`), its aliases are repointed, and its registry row is kept 90 days to redirect late messages.

### D8 Pipeline stages and validation

| Stage | Where | Output | On failure |
|---|---|---|---|
| 1. Fetch: feed + parse (`feedparser`), polite page fetch, WARC read | feed-poller, article-fetcher, backfill | Raw bytes → bronze (or `warc://` pointer); one `process` message per new/changed item or page | Backoff and retries; unparsable feed → quarantine; then DLQ |
| 2. Extract (`trafilatura`, meta tags, JSON-LD) | processor, backfill | Body, dates, `rel=canonical`, description | Enrichment quarantined; the article keeps its previous version |
| 3. **Language identification** | processor, backfill | `lang`, `lang_confidence`, `lang_source` (§5.2) | Deterministic |
| 4. Identity + merge (onto the last `written` snapshot) | processor, backfill | Merged fields, still without `version` (§4.3) | Retry |
| 5. Validate (Pydantic contract) | processor, backfill | Valid snapshot or reason code | Quarantine |
| 6. Embed (e5-small ONNX) | processor, backfill | 384-d vector | Retry |
| 7. Stage (intent, write-once `PUT`, confirm) | processor, backfill | `staging/v1/path=…/dt=…/hour=…/{article_id}-{version}.json.gz`, via the §4.1 state machine | Sweeper resolves the intent |
| 8. Index / lake commit | indexer / lake-committer | `serve.articles` upsert where `version` is higher / hourly Iceberg commits (D10), only for intents marked `written` | Redelivery then DLQ / next hour |

In staging keys, `dt` and `hour` are the UTC date/hour of `staged_at`; they are unrelated to `published_day`.

Validation is phase-aware:
- The **≥ 200-char body check applies only to page extraction**. Below it, the body is not stored, the row stays at `content_quality` 2 (or 1 without summary), and the reason is `body_too_short`; nothing is quarantined.
- Phase 1 requires a title and a valid URL.
- A date more than 1h in the future falls to the next date source (§4.3).
- Languages other than en/fr/de are filtered.

| Outcome | Examples | Destination |
|---|---|---|
| **Filtered** | Other language, robots/TDM, `body_too_short`, `stale_in_crawl`, `host_budget_exceeded`, `blocked` | Counter (`ops`) + silver `rejections`; not retried |
| **Invalid** | Unparsable XML, no title, bad URL, absurd date, `encoding_error`, empty extraction | S3 quarantine (pointer + reason) + `rejections`; replayed after a parser fix |
| **Failed** | Timeout, 5xx, unhandled exception | DLQ after 5 receives (14 days), alarmed; redriven after a fix |

### D9 Bronze

S3, one gzip object per fetched document, content-addressed, with key `bronze/v1/kind={feed|article}/host={host}/dt={day}/{sha256}.gz`. Putting `host` first makes a takedown one prefix delete.

### D10 Lake (silver)

Iceberg on the Glue Data Catalog, written by `pyiceberg` (copy-on-write only), with the lake-committer as the single writer.

- **Hourly commits**: silver is off the freshness path, and 24 commits/day mean 12× less copy-on-write churn than a 5-min cadence. The committer builds an hour's input from `ops.staged_log` rows in state `written` (§4.1); before advancing an hour it lets the sweeper resolve that hour's remaining `intended` rows, so a snapshot confirmed just after the hour closes is not skipped. Each hour keeps only the latest version per `article_id`, so Phase 1 + Phase 2 usually land as one insert.
- **Per-table watermark**: Iceberg atomicity is per table.
  - `url_aliases`, `article_bodies` and `articles` are committed in that order, each storing `nse.staging_watermark` in its own snapshot and resuming from it.
  - A crash between commits leaves earlier tables one hour ahead. This is harmless: bodies and aliases without an `articles` row are never read.
  - Reported lake progress is the `articles` watermark.
- **Never skip an hour**: an hour older than the staging lifecycle cutoff cannot be told apart from an empty hour, so the committer raises `lake_gap` instead of advancing (§6).
- **Upserts**: one `overwrite(df_d, published_day = d AND article_id IN (…))` per day group, which rewrites only the files holding updated IDs. The frozen `published_day` bounds the cost, since random-hash IDs defeat min/max pruning.
- **Append-only tables**: `article_bodies` and `url_aliases`, keyed `(article_id, content_hash)` and `alias_hash`. Replays anti-join on the key.
- **Daily maintenance at 03:05** (after the hourly commit): compact yesterday's partition into one file; partition-aligned retention deletes; one Athena `VACUUM` per table (snapshots > 24h, keep 3); lake health metrics; `pg_dump -n ctl` to S3.

### D11 Serving store

PostgreSQL 16 + `pgvector` + FTS in Docker, with three schemas: **`serve`** (only `articles`: a per-language `tsvector` — english/french/german + `unaccent` — and a `halfvec(384)` HNSW index; weekly partitions on `published_day`, which is part of the primary key), **`ctl`** (control plane — feeds, host state, article registry, URL aliases, backfill ledger — **plus API keys**, so a rebuild of `serve.articles` can never destroy them) and **`ops`** (reconciliation and quality counters). Memory on 4 GB: ~77 MB of vectors plus the graph, ~150 MB per ONNX model copy, `shared_buffers` 1 GB. Alternatives: [next steps](architecture-next-steps.md#d11-serving-store), [production](architecture-production.md#serving-and-retrieval).

### D12 Retrieval and ranking

The query is parsed and normalized. **Filters (`lang`, `source`, `from`, `to`) are pushed into both candidate queries before `LIMIT 100`** — they are never post-filters on an already-truncated candidate list. The `lang` filter selects the per-language `tsvector` configuration for the lexical branch; the dense branch stays cross-language but is subject to the same filters. The top 100 lexical candidates (`websearch_to_tsquery`) and the top 100 dense candidates (cosine on e5 `query:` embeddings) are fused with RRF (`k = 60`), then re-scored as `rrf × recency × source_prior`, where `recency = 0.5 ^ (age_h / 48)` (overridable via `recency_bias`) and `source_prior` ∈ [0.8, 1.2] comes from the seed `tier`. Identical copies are collapsed (D13), with at most 3 results per host in the top 10. `debug=true` returns the score components.

### D13 Grouping

Exact duplicates only: articles with the same body `content_hash` (identical wire copies) share a group, computed by the indexer in Postgres and never written to silver. Near-duplicate and story grouping: [next steps](architecture-next-steps.md#d13-grouping).

### D14 Embeddings

`intfloat/multilingual-e5-small` (384-d, MIT), ONNX int8 with `onnxruntime`, in the processor, backfill and API (~20–40 ms per query, no per-call cost). The input is title + summary (Phase 1) or title + first ~300 body tokens. `embedding_model` (name + revision) and `embedding_input` are stored on every row.

### D15 Caching

In-process TTL cache in the API: results 2 min (keeps the freshness SLO), query embeddings 24h. Keys are hashes; raw queries are never stored (zero retention).

### D16 API

Endpoints: `GET /v1/search` (`q, lang, source, from, to, sort, recency_bias, limit, cursor, debug`), `GET /v1/articles/{id}`, `GET /v1/stats`, `GET /healthz`. Results contain `id, url, title, summary, summary_source, source, lang, published_at, duplicates[], score`. Each user has one unlimited Bearer API key, stored in `ctl.api_keys` (D11) as a SHA-256 hash (`owner`, `revoked_at`, `last_used_at`) and managed by `nse-admin apikey create|revoke`.

### D17 UI and access

A server-rendered search page (Jinja + HTMX) in the API container, behind HTTP Basic auth; credentials are in SSM Parameter Store and compared in constant time. Public HTTPS access is served through an Amazon CloudFront distribution (`*.cloudfront.net`, `PriceClass_100`, caching disabled, forwarding `Authorization` and query strings) that injects a secret `X-Origin-Verify` header from SSM (`/nse/origin_verify_secret`) on every origin request. Operators and admin tasks continue to use SSM (`make tunnel`, `make admin`).

### D18 Observability

`/v1/stats` reports freshness (`discovery_lag`, `pipeline_lag` p50/p95), volumes per path and language, reason counters, queues, lake health (watermark lag, files, snapshots), reconciliation (§5.1) and per-publisher quality (§5.2). Workers publish ~8 low-cardinality custom metrics once per minute with `PutMetricData` (the Docker `awslogs` driver does not support Embedded Metric Format). The alarms are listed in §6.

## 4. Data model and contracts

The Pydantic models in `src/nse/contracts/` are the single source of truth. Iceberg schemas, Postgres columns and the staged JSON Schema are generated from them and drift-checked in CI. The artefacts below are illustrative copies.

### 4.1 Contract artefacts

**Staged snapshot**, the commit point (`staging/v1/path=live/dt=2026-11-29/hour=18/9f2c…-3.json.gz`):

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
  "pipeline_version": "0.3.0"
}
```

(The `embedding` array shows its first 3 of 384 floats; every element is a float, as the Pydantic contract requires.)

**`silver.articles`** (equivalent Athena DDL; created by `src/nse/lake/tables.py` from the contract). It holds no serving-computed field (`indexed_at`, duplicate groups):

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

Other silver tables: `article_bodies (article_id, published_day, content_hash, body_text, staged_at)`, `url_aliases (alias_hash, url, kind, article_id, created_at)`, `fetch_log`, `rejections`.

**`ctl.backfill_ledger`**:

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

**Host slot claim** (article-fetcher, D5). It returns a row only if a request to this host may *start* now (start spacing, D5):

```sql
UPDATE ctl.host_state
SET    next_allowed_at = now() + make_interval(secs => greatest(crawl_delay_s, 5)),
       last_claimed_at = now()
WHERE  host = $1 AND next_allowed_at <= now()
  AND  (breaker_open_until IS NULL OR breaker_open_until <= now())
RETURNING host;
```

**Version allocation and staging intent** (processor, backfill). No Postgres transaction can span an S3 `PUT`, so staging is an explicit state machine in `ops.staged_log` (`staging_key` PK, `article_id`, `version`, `hour`, `path`, `state ∈ {intended, written, abandoned}`, `created_at`, `written_at`). Consumers trust the intent state, not the mere presence of an S3 object. The processor prepares the merged fields (without `version`) from the registry's `last_staged_key` — the last snapshot in state `written` — then:

1. **Tx1 — allocate and commit the intent, before any S3 write.** Short transaction, row lock held only for milliseconds:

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

2. **S3 `PUT`** of the serialized snapshot (now carrying its `version`) to the intent's key, with `If-None-Match: *`. The intent is already durable, so a crash no longer loses track of this write.
3. **Tx2 — confirm.** `UPDATE ops.staged_log SET state = 'written', written_at = now()` and `UPDATE ctl.article_registry SET last_staged_key = $2, inflight_staging_key = NULL`, in one short transaction. For Phase 1, the processor then sends the article-fetch message and marks `phase2_state = 'enqueued'`. Only `written` snapshots are visible to consumers: the indexer, on an S3 event, looks the key up in `staged_log` — `written` → apply; still `intended` → leave the message for redelivery (`staging_not_ready`), never count it as indexed; the lake committer builds each hour's input from `written` rows only (D10).
4. **Staging-intent sweeper** (in the lake-committer, every minute) resolves `intended` rows older than 5 min: it checks S3 for the key. Object exists (crash between the `PUT` and Tx2) → it performs Tx2 itself; the snapshot counts exactly once, under its committed intent. Object absent (crash between Tx1 and the `PUT`) → it marks the intent `abandoned` and clears `inflight_staging_key`; the redelivered input allocates a fresh version. Version numbers may therefore have gaps; consumers only require monotonicity (`version` higher than the one they hold, §4.3).

No transaction is ever held across a network call, no S3 object exists without a committed intent behind it, and an unresolved intent blocks only its own article, never the pipeline.

### 4.2 Identity

Defined in D7: `article_id` and the frozen `published_day` live in `ctl.article_registry`, and all URL forms in `ctl.url_aliases` (mirrored in silver for rebuilds). `published_day = date(first_seen_at)` at first sight; it is an ingestion/retention partition key, not a claim about publication date. Search date filters always use `published_at` and do not rely on partition pruning for correctness. Consequently, the 30/90-day retention windows in §4.4 run from first sight, and an article whose `published_at` is later corrected keeps its original partition.

### 4.3 Merge rules

Every snapshot is a full record; consumers apply it only if its `version` is higher than the one they hold.

| Field | Phase 1 (feed) | Phase 2 (HTML) | Backfill (WARC) | Rule |
|---|---|---|---|---|
| `title` | Feed title | `og:title` / `<title>` | Same as Phase 2 | Keep existing non-empty |
| `summary`, `summary_source` | RSS description | — (never the body) | Meta / `og:description` | `rss` > `meta_description` > `none`; never downgraded |
| `published_at`, `published_at_source` | Feed date | JSON-LD / `article:published_time` | Same, else `WARC-Date` | `jsonld`/`html_meta` > `feed` > `warc_date` > `first_seen`. A date > 1h after the reference time (now, or `WARC-Date`) falls to the next source. **`published_day` never changes** |
| `updated_at` | Feed `<updated>` | `article:modified_time` | Same as Phase 2 | Latest |
| `canonical_url` | — | Final URL + `rel=canonical` | `rel=canonical`, else target URI | Set by HTML sources |
| Body, `content_hash` | — | If ≥ 200 chars and no TDM opt-out | Same | Set when available |
| `content_quality` | 2, or 1 without summary | 3 if a body is stored | 3 / 2 / 1 | Maximum |
| `lang*` | §5.2 on title + summary | §5.2 on body | §5.2 on body | Highest confidence |
| `feed_guid`, `categories` | Feed | — | `article:section` | Feed values kept |
| `embedding` | Title + summary | Title + body | Title + body, else description | Recomputed when the input changes |

### 4.4 Retention, takedown, rebuild

| Layer | Retention | Mechanism |
|---|---|---|
| Bronze (live) / backfill | 30 days / pointer to Common Crawl | S3 lifecycle / no copy |
| Staging | 7 days (> max tolerated lake outage of 72h, §6) | S3 lifecycle; Terraform variable, can be raised during an incident |
| Quarantine | 30 days, key `quarantine/v1/host={host}/dt=…/` | S3 lifecycle |
| Silver `articles`, `url_aliases` / `article_bodies`, `fetch_log`, `rejections` | 90 days / 30 days | Daily partition-aligned delete |
| Iceberg snapshots | 24h, keep 3 | Daily `VACUUM` (no time travel) |
| Postgres `serve` / `ctl` registry + aliases / `ops` logs | 30 / 90 / 7 days | Weekly `DROP PARTITION` / daily deletes; daily `ctl` dump to S3 (7 days) |
| DLQ / query logs / CloudWatch logs | 14 days / never stored / 14 days | SQS maximum / zero retention / log group retention |

**Takedown** (GDPR or publisher request, by URL or host):
1. Add the URL or host to `ctl.blocklist`. Every writer checks it, including replays from bronze, staging, quarantine or silver (filtered as `blocked`).
2. Stage tombstones; the indexer and the lake committer delete the rows in every silver table.
3. Delete the S3 prefixes: bronze and quarantine by host, staging snapshots listed over the 7-day window by `article_id`. Tombstones carry no content and are kept.
4. The daily `VACUUM` makes the Iceberg deletion physical within ~48h. This is why time travel is disabled.

**Rebuild of `serve.articles` from silver** is full-fidelity only while bodies are retained. A deploy-time config check enforces body retention (30 days) ≥ serving window (30 days). A late rebuild recovers older rows from title, summary and stored embedding only, without body FTS.

### 4.5 Schema evolution

Every record carries `schema_version`. Only additive, nullable changes are made in place (Iceberg field IDs make renames safe); breaking changes mean a new table version and a replay. Postgres migrations are numbered SQL files applied at deploy.

## 5. Data quality

### 5.1 Reconciliation

Reconciliation is per-key and **eventually consistent**: no log can share a transaction with an SQS send or an S3 write, so the design states, per log, what *is* atomic and how the rest is resolved — instead of claiming a shared transaction that cannot exist. Logs live in `ops` (`emitted_log`, `outcome_log`, `staged_log`, `indexed_log`, `lake_applied_log`), are idempotent (keyed by item or staging key), and are kept 7 days.

| Log | Atomic with | Not atomic with — and how it is resolved |
|---|---|---|
| `emitted_log` (feed-poller, article-fetcher, backfill) | The writer's own Postgres checkpoint in `ctl` (feed poll state, ledger row) | The SQS send. The row is written as `emitted` before the send and marked `sent` on the broker ack; an `emitted` row that is never `sent` is in-flight, and the next feed poll (or ledger resume) rediscovers the item |
| `outcome_log` (processor) | The `ops` reason/quality counters, in the same transaction | Silver `rejections`: a filtered/invalid outcome is terminal in `ops` immediately; its silver row lands with the next lake commit of that hour (T3 covers the gap) |
| `staged_log` (§4.1) | Version allocation (Tx1 marks `intended`; Tx2 marks `written`) | Presence of the S3 object. The sweeper resolves `intended` rows by checking S3 (object → `written`; no object → `abandoned`) |
| `indexed_log` (indexer) | The `serve.articles` upsert or skip decision — same Postgres database, same transaction | — |
| `lake_applied_log` (lake-committer) | Written in Postgres right after each *table's* Iceberg commit | The Iceberg commit itself. A crash in between leaves the row missing while the table's watermark has advanced; the committer backfills the row from that snapshot's watermark on restart before the tie-out runs |

Every tie-out classifies each key as **terminal** (explained), **in-flight** (not terminal, but a plausible mechanism is still working on it), or **divergent** (neither). Evaluation runs hourly: hour H is reported at H + 2h, but a key raises divergence only once it is older than **6h** — longer than the maximum politeness deferral chain (~3h) plus processing and retry slack — and is neither terminal nor in-flight. In-flight at any age is never divergence: a message still being deferred, an intent still `intended`, work parked in a DLQ awaiting redrive (alarmed separately, §6), or a Phase 2 row inside its sweeper deadline.

| Tie-out | Left side | Right side (terminal states) | In-flight examples |
|---|---|---|---|
| T1 intake | Emitted keys (`emitted_log`) | A `written` staged snapshot, filtered, or invalid (`outcome_log`) | Message in queue or being deferred; parked in DLQ; item awaiting its next poll |
| T2 serving | `written` staging keys (`staged_log`) | Applied or skipped as stale (`indexed_log`) | S3 event still queued; indexer saw `intended` and left the message for redelivery |
| T3 lake | `written` staging keys for hour H | Keys the lake commit applied (`lake_applied_log`, by `article_id` + `version`) | Hour not yet committed; committer down (watermark lag, §6) |
| T4 Phase 2 | Registry rows `pending` / `enqueued` | Fetch emitted for the article | Inside the sweeper deadlines (D5); deferral chain still running (duplicate re-sends are harmless, D5) |

Divergence beyond **max(5 records, 0.5 %)** of the hour's keys sets `recon_divergence` (alarm, §6) and appears in `/v1/stats` for the last 24 hours, alongside the in-flight counts (so an operator can see *why* an hour is not yet fully terminal). Remediation:
- **T2**: automatic replay of hour H's staging keys into the index queue (idempotent through the version check).
- **T3**: `nse-admin lake replay --hour H` (idempotent: overwrite-by-key, and anti-joins on the append-only tables).
- **T1**: inspect the DLQ and quarantine, then replay from the bronze feed snapshot (runbook).

### 5.2 Language identification and extraction quality

**Language identification** (stage 3, D8) uses fastText `lid.176.ftz` (~1 MB, 176 languages, so unsupported languages are detected rather than forced into en/fr/de). It runs on title + summary, or on the body when one exists:

| Situation | Result (`lang_source`) |
|---|---|
| Detector confidence ≥ 0.80 | Detected language (`detected`) |
| Lower confidence and a declared language (feed `<language>`, `<html lang>`, `og:locale`) | Declared (`declared`) |
| Text < 20 chars and no declaration | Seed publisher `lang` (`seed`) |
| Declared and detected disagree, detector ≥ 0.80 | Detected wins; counted as `lang_disagreement` for the publisher |

**Quality counters** live in `ops.quality_counts`, per day × publisher × language (in Postgres, because publisher is too high-cardinality for CloudWatch): pages fetched, extraction success (body stored / pages fetched), `body_too_short` rate, empty extractions, `lang_disagreement` rate, summary coverage and date source mix. `/v1/stats` flags a publisher as **degraded** when extraction success is below 60 % over 24h, or drops by more than 20 points against its 7-day median, the usual sign of a template change.

**Golden extraction fixtures**: one directory per publisher template, `tests/fixtures/extraction/<source_id>/`, with an HTML page and the expected title, date, language and body prefix/length. CI fails on regression.

## 6. Structural risks and alarms

| Risk | Containment | Signal (warn / critical) |
|---|---|---|
| **Staging expires during a lake outage** (gap = data loss) | Staging 7d > tolerated outage 72h. Watermark-lag alarm at 6h. Beyond 72h, raise `staging_retention_days` (runbook). Beyond 7d, regenerate staging from bronze (30d). The committer raises `lake_gap` instead of skipping an expired hour | Watermark lag > 2h / > 6h; `lake_gap` |
| Phase 2 enqueue lost after the staging `PUT` | Outbox + sweeper (D5) | T4 divergent > 0 |
| Layers drift apart | Hourly reconciliation (§5.1) | `recon_divergence` |
| Publisher template change degrades extraction | Per-publisher yield + golden fixtures (§5.2) | Publisher `degraded` |
| Wrong language metadata | Detector + fallback rules (§5.2) | `lang_disagreement` > 10 % for a publisher |
| Copy-on-write churn | Hourly commits, in-batch dedup, partition-scoped overwrite, append-only bodies | Commit duration > 60 s / > 240 s |
| Small files / metadata growth | Daily compaction and `VACUUM` | > 50 files in a closed partition; snapshots > 100 |
| Body expires before the serving window | Config check: body retention ≥ serving window | Deploy fails |
| Hot host | Deferral cap → `host_budget_exceeded` | > 5 % of fetches |
| Unbounded control-plane state | Daily delete > 90 days | `ctl` > 2 GB |
| Single node | EC2 auto-recovery; rebuild `serve.articles` from silver, `ctl` from the dump | Status check failed |
| CPU credits (t4g) | Backfill capped at 1 vCPU, run off-peak | Credit balance < 30 % / < 10 % |
| Dead feeds | Daily feed-health job (disable after 7 days of 4xx) | > 10 % stale / > 25 % |
| Poison messages | Redrive after fix (runbook) | DLQ depth > 0 |

All signals are in `/v1/stats`. **Alarms built in Tier 1** (SNS e-mail to `alert_email`):

| Alarm | Condition |
|---|---|
| DLQ not empty | `ApproximateNumberOfMessagesVisible` > 0 on any DLQ for 5 min |
| Ingestion stopped | Custom `articles_indexed` (live) = 0 over 30 min |
| Lake behind | `lake_watermark_lag_hours` > 6, or `lake_gap` = 1 |
| Reconciliation divergence | `recon_divergence` = 1 |
| API errors | 5xx rate > 5 % over 10 min |
| Node down | `StatusCheckFailed_System` → EC2 recover action |
| Cost | AWS Budget forecast > $20/week (50 / 80 / 100 %) |

## 7. Security baseline

No SSH and no `0.0.0.0/0` inbound rules: operator shell and admin access go only through SSM Session Manager (`make tunnel`, `make admin`). The EC2 security group allows inbound origin traffic on port 8000 strictly from the AWS CloudFront origin-facing managed prefix list (`com.amazonaws.global.cloudfront.origin-facing`), and CloudFront injects the shared `X-Origin-Verify` secret (`/nse/origin_verify_secret`) on every request. IMDSv2 is required with hop limit 2, so containers can reach the instance role. EBS is encrypted, and every bucket has S3 Block Public Access and SSE-S3. Secrets (Postgres password, Basic auth credentials, origin-verify secret) are in SSM `SecureString`. One instance role, scoped to the project buckets, queues, `/nse/*` parameters and Glue database, is shared by all containers.

## 8. Cost model

| Item (per week, eu-west-1) | Estimate |
|---|---|
| EC2 t4g.medium on demand | ~$6.2 |
| EBS gp3 40 GB + public IPv4 (egress only) | ~$1.6 |
| S3 requests and storage (~40k `PUT`/day across bronze and staging) | ~$1.5 |
| SQS, Glue catalog, Athena `VACUUM` | ~$0.3 |
| CloudWatch (~8 custom metrics, 6 alarms, logs) + ECR, Budgets, SSM | ~$1.2 |
| CC-NEWS transfer (expected $0 over HTTPS; worst case 1–2 days ≈ $0.24–0.47) | $0–0.5 |
| CloudFront (`PriceClass_100`, HTTPS on `*.cloudfront.net`) | ~$0 (AWS Free Tier: 1 TB/mo, 10M reqs/mo) |
| **Total** | **~$10–12** |

Avoided on purpose: NAT gateway, ALB, WAFv2 (~$6+/month), managed search, Bedrock, a second region. Repository layout: see [README](../README.md#project-structure).

## 9. Build order

The build is ordered by milestones with exit criteria, not hour estimates. M0 is the Tier 0 vertical slice that fits the ~4h brief; M0–M4 make up Tier 1 (< 12h).

| Milestone | Scope | Exit criterion |
|---|---|---|
| **M0 Tier 0 slice** (local, `make up`) | Contracts, URL normalization + identity, one feed → Phase 1 → staging → indexer (FTS + embedding) → `/v1/search`, one hourly Iceberg commit with watermark | Search returns the article; one silver row; re-polling the feed creates no new version |
| M1 Deploy the slice | Terraform: state bucket, buckets + S3 notifications, SQS + DLQs, Glue database, EC2 + SSM + role, budget | M0's criterion on AWS through `make tunnel` |
| M2 Live path | All seed feeds, article-fetcher (host slot, deferral), outbox sweeper, merge rules, language identification, phase-aware validation, quarantine | Phase 2 enriches the same ID; politeness integration test passes |
| M3 Data hygiene | Reconciliation, maintenance, retention, takedown, alarms, `/v1/stats` | Takedown and crash-replay tests pass; tie-outs green for 24h |
| M4 Backfill + UI | 1–2 days of CC-NEWS, ranking, Basic-auth UI, README | Ledger `done`; golden-query ranking test passes |
