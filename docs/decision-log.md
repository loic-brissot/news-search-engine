# Decision log

History of design decisions behind [architecture.md](architecture.md) and rejected alternatives.

Decision numbers (`D1`–`D18`) and section numbers match the current Tier 1 architecture document. Each round below is one design review: the remark that was raised, and what changed in the design.

## Round 1 — Questionnaire (Q) and follow-up (R)

| # | Question | Decision |
|---|---|---|
| Q1 | Region | `eu-west-1` (backfill in `us-east-1` superseded by V5) |
| Q2 | Returned fields | Title, link, source, date, language, and publisher-authored summary ≤ ~200 chars (extended by V3) |
| Q3 | Full-text fetch | Yes, two-phase (metadata first, full text enriches) |
| Q4 | Backfill scope | 7 days on seed hosts (reduced to 1–2 days in Tier 1 by W3) |
| Q5 | Seed list | Initial draft (~60 publishers / ~150 feeds), expanded to 79 publishers / 165 feeds in M2 |
| Q6 | Live runtime | ~~Lambda + SQS (FIFO per host) + DynamoDB~~ → superseded by V7 |
| Q7 | Lake | Iceberg on Glue Data Catalog + S3 (maintenance simplified by V6) |
| Q8 | Serving store | Postgres 16 + `pgvector` + FTS on EC2 |
| Q9 | Embeddings | Local `multilingual-e5-small` (ONNX, CPU) |
| Q10 | Grouping | ~~Cross-language stories~~ → exact duplicates only in Tier 1 (V8, W2) |
| Q11 | Ranking default | Balanced relevance × recency × source prior (syndication boost removed by W2) |
| Q12 | GUI login | ~~App-native accounts (argon2id)~~ → HTTP Basic auth in Tier 1 (V8) |
| Q13 | GUI | FastAPI + Jinja2 + HTMX |
| Q14 | Agent extras | `debug=true` scores kept. MCP → next step (V8). Rate limiting added in M5 (superseding V9) |
| Q15 | Observability | CloudWatch reduced alarm set + AWS Budget + `/v1/stats` (V8, W6, W9) |
| Q16 | Query logs | Zero retention |
| Q17 | Domain | ~~Default `*.cloudfront.net`~~ → deferred in W5, then implemented in M5 (`*.cloudfront.net`) |
| Q19 | Terraform | Upgrade to ≥ 1.10 with S3 native state locking |
| Q20 | Git hosting | GitHub repository (`loic-brissot/news-search-engine`), private during the build, public after M5 |
| Q21 | Cut from build | Cognito |
| R1 | Repository | `loic-brissot/news-search-engine` |
| R2 | Deployment | Manual `make deploy` from operator workstation with MFA profile. CI holds no AWS credentials |
| R3 | Alert e-mail | Terraform variable `alert_email` in uncommitted `terraform.tfvars` |
| R4 | Seed list focus | Public broadcasters and wire-fed outlets first, plus business and tech press. Paywalled publishers excluded |

## Round 2 — Architecture review (V)

| # | Remark | Decision |
|---|---|---|
| V1 | `sha256(canonical_url)` breaks under two-phase indexing | Immutable `article_id` from first observed URL, `url_aliases`, tombstone merges (D7) |
| V2 | Serving-computed fields in silver | `indexed_at` and grouping IDs live only in Postgres. Silver stores `staged_at` (§4.1, D13) |
| V3 | Summary for HTML-only inputs | Publisher-authored meta description for CC-NEWS, RSS summary never overwritten, `summary_source` column (D4, §4.3) |
| V4 | Feed parsing granularity, FIFO politeness, CC-NEWS gaps, validation edge cases | `feed-poller` parses and fans out (D8). Host slot claim + `DelaySeconds` (D5). `article_hosts`, `bronze_pointer`, `WARC-Date` fallback, TDM pre-resolution, WARC decoding (D2, D3). Phase-aware validation and copy-on-write strategy (D8, D10, §4.1) |
| V5 | Single region, no Fargate | `eu-west-1` only. Backfill runs as a one-off container on the node (D1, D6) |
| V6 | Simplify lake maintenance | Daily maintenance runs inside `lake-committer` with one Athena `VACUUM` per table (D10) |
| V7 | Single-node runtime | Compose workers on EC2 with real S3, SQS + DLQs, and Glue. Control plane in Postgres (D6) |
| V8 | Non-data features | Stories, MCP, dashboard + full alarm set, ops page, account lifecycle → next step. Basic auth for the UI (D13, D16, D17, D18) |
| V9 | Rate limiting | ~~Unlimited per-user API keys~~ → superseded by M5 (per-key and per-IP token-bucket rate limiting in D16) |

## Round 3 — Simplification and data-management review (W)

| # | Remark | Decision |
|---|---|---|
| W1 | Document too long to skim | Tier 1 only in `architecture.md`. Tier 2 in [architecture-next-steps.md](architecture-next-steps.md), Tier 3 in [architecture-production.md](architecture-production.md), history here |
| W2 | Near-duplicate grouping by cosine not essential | Tier 1 collapses exact `content_hash` duplicates only. Cosine groups and `syndication_boost` → next step (D12, D13) |
| W3 | Backfill commitment | Tier 1 = 1–2 days on seed hosts. 7 days → next step (D3) |
| W4 | Cost estimates from price constants | Unit economics removed from `/v1/stats` → next step (D18) |
| W5 | CloudFront adds build time | ~~No public ingress in Tier 1~~ → superseded by M5 (CloudFront HTTPS added for public access, D17) |
| W6 | No layer-to-layer tie-out | Hourly reconciliation T1–T4 from idempotent per-key logs, divergence alarm, replay remediation (§5.1) |
| W7 | Contracts described only in prose | Staged snapshot, `silver.articles` DDL, `backfill_ledger` DDL, host-slot claim, and version allocation SQL (§4.1) |
| W8 | No language identification stage or extraction quality signal | fastText detector with declared/seed fallback, per-publisher quality counters, golden extraction fixtures (§5.2, D8) |
| W9 | Staging can expire during a lake outage | Staging 7d > 72h tolerated outage, watermark-lag alarm at 6h, `lake_gap` guard, bronze regeneration (§4.4, §6) |
| W10 | Inconsistencies | Polling bounded 2–15 min (reduced to 2–10 min in X9). Phase 2 outbox + sweeper (D5). Version allocation under row lock + write-once keys (§4.1). Per-table lake watermark (D10). Takedown purges staging and quarantine (§4.4). Rebuild limited by body retention (§4.4) |
| W11 | Build estimates not credible | Ordered by milestones with exit criteria, starting with a Tier 0 vertical slice (§9) |

## Round 4 — Consistency review of restructured documents (X)

| # | Remark | Decision |
|---|---|---|
| X1 | A Postgres transaction cannot span an S3 `PUT` | Staging state machine: Tx1 commits version + `intended` before `PUT`, Tx2 marks `written`, sweeper resolves stale intents against S3. Consumers read only `written` intents (§4.1) |
| X2 | Sweeper re-sending `enqueued` Phase 2 rows can duplicate an active fetch | Harmless: HTTP fetch is read-only and Phase 2 merge is idempotent, costing at most an extra bronze object (D5) |
| X3 | Reconciliation logs cannot share transactions with SQS/S3, and T1 closed before deferrals settled | Per-log atomicity table, keys classified terminal / in-flight / divergent, divergence flagged only after 6h (§5.1) |
| X4 | `published_day` frozen but undefined | `published_day = date(first_seen_at)` as ingestion/retention partition key. Search filters query `published_at` directly (D7, §4.2) |
| X5 | Staging `dt`/`hour` undefined | `dt`/`hour` reflect UTC date/hour of `staged_at`, independent of `published_day` (D8) |
| X6 | Host-slot claim spaces starts, not completions | Wording updated everywhere: request starts are spaced by at least `max(Crawl-delay, 5 s)` (D5, §4.1) |
| X7 | "Exactly-once lake commits" contradicted per-table Iceberg atomicity | Aligned with D10: per-table watermarks, idempotent and resumable, `articles` watermark tracks progress |
| X8 | API keys in `serve` conflicted with disposable-index invariant | API keys moved to `ctl`. Only `serve.articles` is disposable (D11) |
| X9 | 15-min poll bound + 2-min pipeline exceeded 15-min SLO | Healthy poll bound reduced to 2–10 min (superseding W10). Failing feeds back off to 60 min (§2.2, D5) |
| X10 | Query filters could act as post-filters after `LIMIT 100` | Filters push into both candidate queries before `LIMIT 100`. `lang` selects lexical `tsvector` config (D12) |
| X11 | Contract artefacts not contract-clean | Staged JSON shows valid float array (3 of 384). Iceberg DDL uses `timestamp with time zone` (§4.1) |

## Round 5 — Public demo and security hardening (M5)

| # | Remark | Decision |
|---|---|---|
| M5-1 | Public access needs HTTPS without an ALB (~$4.50/week) | Added CloudFront (`*.cloudfront.net`, `PriceClass_100`, Free Tier), restricted EC2 port `8000` SG ingress to the CloudFront origin-facing prefix list, and enforced constant-time `X-Origin-Verify` header validation (supersedes Q17/W5, D17, §7) |
| M5-2 | Public endpoint needs abuse protection without WAFv2 (~$6+/month) | Added in-process per-key (`/v1/*`) and per-IP (UI/`/healthz`) token-bucket rate limiters returning `429` with `Retry-After` (supersedes V9, D16) |
| M5-3 | Sharing access with external users requires credential rotation without Terraform redeploy | Added `make public-url`, `make rotate-ui-credentials` (SSM update + atomic `/opt/nse/.env` reload), and `ignore_changes = [value]` on `/nse/ui_basic_auth_password` |

## Rejected alternatives

Options evaluated and discarded, by decision. Deferred options live in [architecture-next-steps.md](architecture-next-steps.md) and [architecture-production.md](architecture-production.md).

| Decision | Rejected option | Reason |
|---|---|---|
| D1 Region | `eu-west-3` (Paris) | Some services arrive later and cost slightly more |
| D1 Region | `us-east-1` only | Weaker GDPR / EU data residency posture |
| D2 Live sources | Commercial news APIs (NewsAPI, GNews, Event Registry) | Cost, restrictive redistribution terms, and skips core data engineering |
| D3 Backfill | CC-NEWS for all EN/FR/DE hosts | ~550k mostly low-authority docs/week requiring a quality filter |
| D3 Backfill | GDELT historical URLs + publisher fetch | Bulk fetching from publishers is impolite and slow at 1 req/5s/host |
| D4 Legal | Title + link only | Too little context for search agents |
| D4 Legal | Body snippets or extractive summaries | Reuses body text we do not license for redistribution |
| D4 Legal | Full article text in responses | Infringes press publishers' neighbouring right without a license |
| D5 Politeness | SQS FIFO with `MessageGroupId = host` | Serializes one message per host without cooldown or per-message `DelaySeconds` |
| D5 Politeness | Hold messages in memory and extend visibility | Bounded memory buffer, and releasing increments `ReceiveCount` toward DLQ |
| D6 Runtime | Single asyncio process for all workers | No isolation between ingestion and indexing |
| D6 Runtime | Always-on ECS Fargate services | Unnecessary fixed cost for ~0.2 docs/s |
| D6 Runtime | Managed Airflow (MWAA) | ~$350/month minimum and batch-oriented |
| D7 Identity | `sha256(canonical_url)` | Canonical URL unknown in Phase 1, causing ID changes in Phase 2 |
| D7 Identity | `sha256(feed guid)` | Not unique across feeds and missing in CC-NEWS |
| D7 Identity | Hash of title + date | Titles change after publication |
| D9 Bronze | Kinesis Data Firehose → S3 | Extra cost and indirection at ~0.2 docs/s |
| D10 Lake | Step Functions + hourly Athena `OPTIMIZE` / `VACUUM` | Extra Terraform for little gain at this volume |
| D10 Lake | Iceberg on S3 Tables | Extra Lake Formation setup and less control over maintenance |
| D10 Lake | Plain Parquet + Hive partitions | No atomic commits, no upserts, small-file accumulation |
| D10 Lake | Delta Lake (`delta-rs`) | Weaker AWS Glue / Athena integration |
| D10 Lake | DuckLake | Too immature for a production-hygiene design |
| D10 Lake | Postgres only, no lake | Couples serving index with durable storage of record |
| D11 Serving | RDS PostgreSQL | ~$5.4/week extra on top of EC2, unnecessary since `serve` is rebuildable |
| D11 Serving | Managed OpenSearch (`t3.small` single node) | 2 GB RAM, fragile with kNN, still requires a DB for control plane |
| D11 Serving | OpenSearch Serverless | Minimum OCUs cost ~$40+/week |
| D11 Serving | Aurora Serverless v2 | 0.5 ACU minimum ≈ $12/week, scale-to-zero breaks latency SLO |
| D11 Serving | Meilisearch / Typesense | Less control over hybrid ranking, extra stateful system |
| D12 Ranking | Lexical only | No cross-language recall, weak on paraphrases |
| D12 Ranking | LLM query rewriting | +0.5–2 s latency and per-query cost |
| D14 Embeddings | Bedrock Titan Text Embeddings v2 | Per-call cost, network hop on every query, unusable offline |
| D14 Embeddings | Cohere Embed Multilingual v3 on Bedrock | 5× the price of Titan |
| D15 Caching | CloudFront edge caching of search responses | Authenticated responses and low hit rate on free-text queries |
| D16 API | API Gateway REST API with usage plans | $3.50 per 1M requests, extra latency, still needs an origin |
| D16 API | Cognito machine-to-machine | Per-client and per-token charges |
| D17 UI | Streamlit | Weak auth story, not a clean HTTP product surface |
| D18 Observability | Self-hosted Prometheus + Grafana | RAM overhead on a 4 GB node plus extra operations |
