# Architecture — Next steps (Tier 2)

Status: `next step` — changes to make when a Tier 1 limit is reached.

Sections follow the decision numbers in [decision-log.md](decision-log.md). Each option lists the **trigger** that justifies building it.

Tier 2 envelope: ~100k articles/day, 10–30M documents, 1–5k hosts, ~$300–1,000/month.

## D1 Region

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Backfill workers in `us-east-1` next to Common Crawl (second provider alias, ECS cluster) | Free in-region S3 reads, faster streaming, backfill runs on separate machines | Cross-region writes, more Terraform | Backfill > 7 days, or live and backfill contend for CPU on the node |

## D2 Live sources

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Google News sitemaps (`news:news`, last 48h) | Covers publishers without feeds and includes language and date | Larger files to poll, requires `robots.txt` `Sitemap:` discovery | Seed publishers without usable feeds |
| GDELT 2.0 horizon discovery (15-min URL lists) | Global coverage, free candidate list for seed promotion | URLs only so every article requires fetching, noisy | Seed growth beyond manual curation |

## D3 Backfill

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **7 days of CC-NEWS** on seed hosts (~50–100k articles, ~82 GB streamed) | One week of history at launch | ~6× Tier 1 runtime and CPU credit usage on the single node | Tier 1 backfill of 1–2 days passes with green tie-outs |
| 30 days of CC-NEWS | 4× more history | ~330 GB streamed, requires `us-east-1` workers (D1) | Users request monthly history |
| Step Functions backfill orchestration | Visual run history, per-state retries | Extra Terraform for little gain at ~80 files | Backfill splits across multiple workers |

## D5 Politeness

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Postgres frontier table instead of `article-fetch` SQS queue | Explicit priorities and per-host scheduling | Requires custom retry and dead-letter logic | Deferral re-sends dominate SQS request volume |

## D6 Runtime

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Lambda + SQS + DynamoDB fan-out | Scales per stage, ~$0 idle, native partial batch failure | ~1 GB container images for ONNX, cold starts, 6+ IAM roles, and control plane moves to DynamoDB | Volume exceeds one node, or load becomes bursty |
| ECS Fargate Spot backfill in `us-east-1` | Separate machines, Spot pricing, shards per WARC file | Second region and ECS cluster | Same as D1 |

## D10 Lake

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Glue table optimizers (managed compaction, retention, orphan deletion) | Removes custom maintenance code | Billed per DPU-hour, less visibility | Maintenance code becomes an operational burden |
| Spark or Glue jobs with merge-on-read deletes | Avoids copy-on-write rewrites on updates | Spark runtime and job cost | Commit duration alarm fires regularly |

## D11 Serving store

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| ParadeDB (`pg_search`, BM25 in Postgres) | True BM25 with language tokenizers in the same DB | Extension maturity, custom Docker image | Lexical relevance limited by `ts_rank_cd` |
| Dedicated Postgres + read replicas off the worker node | Isolates serving from ingestion load | +$5–15/week | CPU credit or latency alarms under load |
| OpenSearch cluster (3+ nodes) | Horizontal scaling, mature analyzers and hybrid search | ~$300+/month | Index grows beyond ~10M documents |

## D12 Retrieval and ranking

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **`syndication_boost = 1 + 0.1 × ln(1 + group_size)`** on near-duplicate groups (needs D13) | Ranks wire stories carried by multiple outlets higher | Depends on accurate near-duplicate grouping | Near-duplicate grouping is active |
| Cross-encoder rerank of top-k (for example Cohere Rerank on Bedrock, ~$0.002/query) | Large relevance gain | +150–300 ms latency, per-query cost | Offline eval identifies ranking as bottleneck |
| Labelled live evaluation (~50 agent-style queries × 3 languages, nDCG@10, recall@50) | Measures relevance on the real corpus, not on synthetic fixtures | Manual labelling effort | Already met: first fix in [architecture §10.2](architecture.md#102-next-fixes-in-order) |

## D13 Grouping

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **Near-duplicate groups by cosine ≥ τ_dup within 48h (`pgvector`)** at index time | Groups wire copies with minor byline or boilerplate edits | Requires threshold calibration since `e5` cosines cluster tightly | Exact-hash collapse leaves visible duplicates in results |
| SimHash / MinHash near-duplicates | Fast copy detection without an embedding threshold | Second mechanism to maintain | Cosine grouping proves too noisy |
| Online cross-language story clustering (72h centroids) + ~100-pair labelled eval | Groups different articles about the same event across languages | Order-dependent, centroid drift, calibration effort | Users request story-level grouping |
| Periodic batch re-clustering (HDBSCAN) | Corrects online centroid drift | Story IDs shift without a mapping layer | Story clustering is active |

## D14 Embeddings

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Embedding cache keyed by `(model, sha256(text))` | Saves CPU on wire copies and replays | Little gain at ~40 ms/document | Replays or volume make embedding CPU-bound |
| Larger multilingual model (`e5-base`/`large`, `bge-m3`), batch GPU backfill | Higher recall and grouping precision | Requires GPU job or slower CPU inference | Eval identifies dense recall as bottleneck |

## D15 Caching

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| ElastiCache / Valkey | Shared cache across multiple API replicas | ~$3+/week | Running more than one API replica |

## D16 API

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Per-key usage metering and cost attribution (extending Tier 1 rate limits) | Tracks request volume and cost per API consumer | Extra metering storage and aggregation | Billing or quota enforcement per external user |
| AWS WAF rate-based rule on CloudFront | Edge filtering before traffic hits the origin | ~$6+/month | Volumetric abuse bypasses origin capacity |
| MCP server (`search_news`, `get_article`) in the FastAPI app | Native agent tool integration | Extra surface to maintain and test | Agent clients request MCP instead of REST |

## D17 UI and access

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| CloudFront VPC origin or origin TLS (encrypting the CloudFront-to-EC2 hop) | Private or TLS-encrypted origin traffic (Tier 1 uses HTTP + `X-Origin-Verify` + SG prefix list) | Extra certificate or VPC origin setup | Already met: credentials are shared with external users over this hop |
| App-native accounts (argon2id, sessions, CSRF, login throttling) | Per-user accounts and logout | Session security surface | More than a few UI users |
| Cognito managed login (OIDC) | Managed identity provider with MFA | Terraform and callback setup | External user self-service |
| Ops page rendering `/v1/stats` | Visual pipeline status | UI work | Non-technical operators |
| React SPA | Richer interactive UX | Separate build and deploy pipeline | Product UI outgrows server-rendered templates |

## D18 Observability

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **Cost unit economics in `/v1/stats`** (`cost_per_1k_articles_indexed`, `cost_per_1k_requests_served`) | Shows unit costs alongside volumes via Cost Explorer | Price constants drift, Cost Explorer lags ~24h | Cost drives scaling or pricing decisions |
| CloudWatch dashboard + full alarm set (warn/critical on every §6 signal) | Single-screen operational view | ~15 alarms and extra metrics | More than one operator |
| Grafana Cloud free tier | Better dashboards | External account dependency | Same |
| OpenTelemetry traces | Per-article end-to-end latency breakdown | Collector setup | Freshness debugging requires trace spans |

## Security

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Per-workload IAM roles (ECS task roles or Lambda) | Least privilege per worker | Requires ECS or Lambda (D6) | Moving off the single EC2 node |
