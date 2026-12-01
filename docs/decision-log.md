# Decision log

History of the design decisions behind [architecture.md](architecture.md), and the alternatives that were rejected.

Decision numbers (D1–D18) and section numbers refer to the current architecture document.

## Round 1 — Questionnaire (Q) and follow-up (R)

| # | Question | Decision |
|---|---|---|
| Q1 | Region | eu-west-1 (backfill in us-east-1 superseded by V5) |
| Q2 | What we return | Title, link, source, date, language + publisher-authored summary ≤ ~200 chars (extended by V3) |
| Q3 | Full-text fetch | Yes, two-phase (metadata first, full text enriches) |
| Q4 | Backfill scope | 7 days, seed hosts only (reduced to 1–2 days in Tier 1 by W3) |
| Q5 | Seed list | Drafted by the assistant (~60 publishers / ~150 feeds), reviewed by the author |
| Q6 | Live runtime | ~~Lambda + SQS (FIFO per host) + DynamoDB~~ → superseded by V7 |
| Q7 | Lake | Iceberg on Glue catalog + S3 (maintenance simplified by V6) |
| Q8 | Serving store | Postgres 16 + pgvector + FTS on EC2 |
| Q9 | Embeddings | Local `multilingual-e5-small` (ONNX, CPU) |
| Q10 | Grouping | ~~Cross-language stories~~ → exact duplicates only in Tier 1 (V8, W2) |
| Q11 | Ranking default | Balanced relevance × recency × source quality (syndication boost removed by W2) |
| Q12 | GUI login | ~~App-native accounts (argon2id)~~ → HTTP Basic auth in Tier 1 (V8) |
| Q13 | GUI | FastAPI + Jinja + HTMX |
| Q14 | Agent extras | `debug=true` scores kept; MCP and rate limits → next step (V8, V9) |
| Q15 | Observability | CloudWatch, reduced alarm set + budget + `/v1/stats` (V8, W6, W9) |
| Q16 | Query logs | Zero retention |
| Q17 | Domain | ~~Default `*.cloudfront.net`~~ → no public ingress in Tier 1 (W5) |
| Q19 | Terraform | Upgrade to ≥ 1.10, S3 native state locking |
| Q20 | Git hosting | Private GitHub repository |
| Q21 | Cut from the build | Cognito |
| R1 | Repository | `loic-brissot/news-search-engine`, private |
| R2 | Deployment | Manual `make deploy` from a laptop with the MFA profile; CI holds no AWS credentials |
| R3 | Alert e-mail | Terraform variable `alert_email`, in an uncommitted `terraform.tfvars` |
| R4 | Seed list focus | Public broadcasters and wire-fed outlets first, plus business and tech press; mostly paywalled publishers excluded |

## Round 2 — Architecture review (V)

| # | Remark | Decision |
|---|---|---|
| V1 | `sha256(canonical_url)` breaks under two-phase indexing | Immutable `article_id` from the first observed URL, `url_aliases`, tombstone merges (D7) |
| V2 | Serving-computed fields in silver | `indexed_at` and grouping IDs only in Postgres; silver has `staged_at` (§4.1, D13) |
| V3 | Summary for HTML-only inputs | Publisher-authored meta description for CC-NEWS, RSS summary never overwritten, `summary_source` column (D4, §4.3) |
| V4 | Feed parsing granularity, FIFO politeness, CC-NEWS gaps, validation edge cases | Feed-poller parses and fans out (D8); host slot claim + `DelaySeconds` (D5); `article_hosts`, `bronze_pointer`, `WARC-Date` fallback, TDM pre-resolution, WARC decoding (D2, D3); phase-aware validation, new columns, copy-on-write strategy (D8, D10, §4.1) |
| V5 | Single region, no Fargate | eu-west-1 only; backfill as a one-off container on the node (D1, D6) |
| V6 | Simplify lake maintenance | Daily maintenance in the lake committer, one Athena `VACUUM` (D10) |
| V7 | Single-node runtime | Compose workers on EC2 with real S3, SQS + DLQs, Glue; control plane in Postgres (D6) |
| V8 | Non-data features | Stories, MCP, dashboard + full alarm set, ops page, account lifecycle → next step; Basic auth for the UI (D13, D16, D17, D18) |
| V9 | Rate limiting | Unlimited per-user API keys; rate limiting → next step (D16) |

## Round 3 — Simplification and data-management review (W)

| # | Remark | Decision |
|---|---|---|
| W1 | Document too long to skim | Tier 1 only in `architecture.md`; Tier 2 in [architecture-next-steps.md](architecture-next-steps.md), Tier 3 in [architecture-production.md](architecture-production.md), history and rejected options here |
| W2 | Near-duplicate grouping by cosine is not essential | Tier 1 collapses exact `content_hash` duplicates only; cosine groups and `syndication_boost` → next step (D12, D13) |
| W3 | Backfill commitment | Tier 1 = 1–2 days on seed hosts; 7 days → next step (D3) |
| W4 | Cost estimates from price constants | Unit economics removed from `/v1/stats` → next step (D18) |
| W5 | CloudFront adds build time | No public ingress in Tier 1, access through SSM port forwarding; CloudFront → next step (D17) |
| W6 | No layer-to-layer tie-out | Hourly reconciliation T1–T4 from idempotent per-key logs, divergence alarm, replay remediation (§5.1) |
| W7 | Contracts described only in prose | Staged snapshot, `silver.articles` DDL, `backfill_ledger` DDL, host-slot claim and version allocation SQL (§4.1) |
| W8 | No language identification stage, no extraction quality signal | fastText detector with declared/seed fallback, per-publisher quality counters, golden extraction fixtures (§5.2, D8) |
| W9 | Staging can expire during a lake outage | Staging 7d > tolerated outage 72h, watermark-lag alarm at 6h, `lake_gap` instead of skipping, regeneration from bronze (§4.4, §6) |
| W10 | Inconsistencies | Polling bounded 2–15 min (D5); Phase 2 outbox + sweeper (D5); version allocation under row lock + write-once staging keys (§4.1); per-table lake watermark (D10); takedown purges staging and quarantine, blocklist checked on replay (§4.4); rebuild claim limited by body retention (§4.4) |
| W11 | Build estimates not credible | Build order by milestones with exit criteria, starting with a Tier 0 vertical slice (§9) |

## Round 4 — Consistency review of the restructured documents (X)

| # | Remark | Decision |
|---|---|---|
| X1 | A Postgres transaction held across the S3 `PUT` cannot make the write atomic; a crash leaves an orphan snapshot with no committed `staged_log` row (supersedes the W10 staging wording) | Staging state machine: Tx1 commits a version allocation + `intended` intent before the `PUT`, Tx2 marks it `written`, a sweeper resolves stale intents against S3 (`written` if the object exists, `abandoned` if not). Consumers apply only `written` intents (§4.1) |
| X2 | Sweeper re-sending an `enqueued` Phase 2 row can duplicate a fetch still in its deferral chain | Documented as harmless: fetching is read-only and Phase 2 merging is idempotent, so a duplicate costs at most an extra bronze object (D5) |
| X3 | Reconciliation claimed logs are written "in the same transaction" as SQS sends / S3 writes, which is impossible; T1 also closed before long deferral chains settle | Per-log atomicity table (what is atomic, what the sweeper/resume resolves), keys classified terminal / in-flight / divergent, divergence only after 6h (§5.1) |
| X4 | `published_day` was frozen but never defined | `published_day = date(first_seen_at)`; an ingestion/retention partition key, not a publication-date claim. Search filters use `published_at` without relying on partition pruning (D7, §4.2) |
| X5 | Staging `dt`/`hour` were undefined | `dt`/`hour` are the UTC date/hour of `staged_at`, unrelated to `published_day` (D8) |
| X6 | The host-slot claim spaces request *starts*, not completions | Claim weakened everywhere: request starts are spaced by at least `max(Crawl-delay, 5 s)` (D5, §4.1) |
| X7 | "Exactly-once lake commits" contradicted per-table Iceberg atomicity | Wording aligned with D10: per-table watermarks, idempotent and resumable, `articles` watermark is the progress of record (summary, README) |
| X8 | API keys in `serve` conflicted with the disposable-index invariant | API keys moved to `ctl`; only `serve.articles` is disposable (D11) |
| X9 | Freshness arithmetic: 15-min poll bound + 2-min pipeline exceeded the 15-min SLO | Healthy poll bound reduced to 2–10 min (supersedes W10); failing feeds still back off to 60 min outside the SLO (§2.2, D5) |
| X10 | Query filters could have been post-filters on truncated candidate lists | Filters are pushed into both candidate queries before `LIMIT 100`; `lang` selects the lexical `tsvector` configuration (D12) |
| X11 | Contract artefacts were not contract-clean | Staged JSON embedding is a valid float array (first 3 of 384 shown); Iceberg DDL uses `timestamp with time zone` throughout (§4.1) |

## Rejected alternatives

Options that were considered and discarded, by decision. Options kept for later
are in the next-steps and production documents.

| Decision | Rejected option | Reason |
|---|---|---|
| D1 Region | eu-west-3 (Paris) | Some services arrive later; slightly more expensive |
| D1 Region | us-east-1 only | Weak GDPR / data residency story |
| D2 Live sources | Commercial news APIs (NewsAPI, GNews, Event Registry) | Cost; terms usually forbid storage and redistribution; skips the data engineering being assessed |
| D3 Backfill | CC-NEWS for all EN/FR/DE hosts | ~550k mostly low-authority docs per week; needs a quality model |
| D3 Backfill | GDELT historical URLs + fetch from publishers | Bulk fetching from publishers is impolite and slow at 1 req/host |
| D4 Legal | Title + link only | Agents get too little context |
| D4 Legal | Summary from body sentences, or extracts around query terms | Reuses body text we may not redistribute |
| D4 Legal | Full article text | Infringes the press publishers' neighbouring right without a license |
| D5 Politeness | SQS FIFO with `MessageGroupId = host` | One in-flight message per host but no cooldown; no per-message delay on FIFO |
| D5 Politeness | Hold messages in memory and extend visibility | Bounded buffer and in-memory state; release + re-receive increments `ReceiveCount` |
| D6 Runtime | Single asyncio process for all workers | No isolation between ingestion and indexing |
| D6 Runtime | Long-running ECS Fargate services | Always-on cost for ~0.2 docs/s |
| D6 Runtime | Managed Airflow (MWAA) | ~$350/month minimum; batch-oriented |
| D7 Identity | `sha256(canonical_url)` | Canonical URL unknown in Phase 1: the ID would change in Phase 2 |
| D7 Identity | `sha256(feed guid)` | Not unique across feeds, missing in CC-NEWS |
| D7 Identity | Hash of title + date | Titles are edited after publication |
| D9 Bronze | Kinesis Firehose → S3 | Extra cost and indirection for ~0.2 docs/s |
| D10 Lake | Step Functions + hourly Athena `OPTIMIZE` / `VACUUM` | More Terraform for little gain at this volume |
| D10 Lake | Iceberg on S3 Tables | Lake Formation integration step for Athena; less visibility over maintenance |
| D10 Lake | Plain Parquet + Hive partitions | No atomic commits, no upserts, small-file chaos |
| D10 Lake | Delta Lake (delta-rs) | Weaker AWS-native integration |
| D10 Lake | DuckLake | Too young for a production-hygiene story |
| D10 Lake | Postgres only, no lake | Couples serving and storage of record; no cheap reprocessing |
| D11 Serving | RDS PostgreSQL | ~$5.4/week on top of the node; backups not needed (rebuildable) |
| D11 Serving | OpenSearch managed, single t3.small node | 2 GB RAM, fragile with kNN; still needs a database for the control plane |
| D11 Serving | OpenSearch Serverless | Minimum OCUs ≈ $40+/week |
| D11 Serving | Aurora Serverless v2 | 0.5 ACU minimum ≈ $12/week; resume from zero breaks the latency SLO |
| D11 Serving | Meilisearch / Typesense | Less control over ranking; another stateful system |
| D12 Ranking | Lexical only | No cross-language recall, weak on paraphrases |
| D12 Ranking | LLM query rewriting | +0.5–2 s latency, per-query cost |
| D14 Embeddings | Bedrock Titan Text Embeddings v2 | Per-call cost and network hop on every query; unusable in offline tests |
| D14 Embeddings | Cohere Embed Multilingual v3 on Bedrock | 5× the price of Titan |
| D15 Caching | CloudFront edge caching of search responses | Authenticated responses; low hit rate for free-text queries |
| D16 API | API Gateway REST API with usage plans | $3.50 per 1M requests, extra latency, still needs an origin |
| D16 API | Cognito machine-to-machine | Per-client and per-token charges |
| D17 UI | Streamlit | Weak auth story, not a product surface |
| D18 Observability | Self-hosted Prometheus + Grafana | RAM on a 4 GB node, operations |
