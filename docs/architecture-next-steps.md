# Architecture — Next steps (Tier 2)

Status of everything here: `next step`, meaning the first change to make when a
Tier 1 limit is hit. The Tier 1 design is in [architecture.md](architecture.md);
Tier 3 is in [architecture-production.md](architecture-production.md). Sections
use the decision numbers of the Tier 1 document. Each option lists the
**trigger** that would justify building it.

Tier 2 envelope: ~100k articles/day, 10–30M documents, 1–5k hosts, about
$300–1,000/month.

## D1 Region

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Backfill workers in us-east-1 next to Common Crawl (second provider alias, ECS cluster) | Free in-region reads, faster streaming, backfill on separate machines (restores the initial requirement) | Cross-region writes, more Terraform | Backfill > 7 days, or live and backfill contend for CPU on the node |

## D2 Live sources

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Google News sitemaps (`news:news`, last 48h) | Covers publishers without good RSS; carries language and date | Discovery via `robots.txt` `Sitemap:` lines; larger files to poll | Seed publishers without usable feeds |
| GDELT 2.0 as horizon discovery (15-min URL lists) | Global coverage, free; candidates for seed promotion | URLs only: every article must be fetched; noisy | Seed growth beyond manual curation |

## D3 Backfill

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **7 days of CC-NEWS** on seed hosts (~50–100k articles, ~82 GB streamed) | One week of history at launch | ~6× the Tier 1 run time and CPU credits on the node | Tier 1 backfill of 1–2 days validated (tie-outs green, yields normal) |
| 30 days of CC-NEWS | 4× more history | ~330 GB streamed; needs the us-east-1 workers (D1) | Users ask for monthly history |
| Step Functions orchestration of backfill runs | Visual history, per-state retries | More Terraform for little gain at ~80 files | Backfill split across many workers |

## D5 Politeness

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Postgres frontier table instead of the `article-fetch` queue | Natural priorities and per-host scheduling | Retries and dead-lettering are hand-made | Deferral re-sends become a significant share of SQS traffic |

## D6 Runtime

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Lambda + SQS + DynamoDB fan-out | Scales per step, ~$0 idle, native partial batch failure | ~1 GB images with the ONNX model and cold starts; 6+ IAM roles; Lambdas outside a VPC cannot reach Postgres, so the control plane moves to DynamoDB | Volume beyond one node, or bursty load |
| ECS Fargate Spot backfill in us-east-1 | Separate machines, Spot pricing, shards by WARC file | Second region, ECS cluster | Same as D1 |

## D10 Lake

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Glue table optimizers (managed compaction, retention, orphan deletion) | No maintenance code | Billed per DPU-hour; less visible | Maintenance script becomes a burden |
| Spark/Glue jobs with merge-on-read deletes | No copy-on-write rewrites on updates | Spark runtime and cost | Commit duration alarm fires regularly |

## D11 Serving store

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| ParadeDB (`pg_search`, real BM25 in Postgres) | True BM25 with language tokenizers, same database | Extension maturity; custom image | Lexical relevance limited by `ts_rank` |
| Dedicated Postgres + read replicas (off the worker node) | Separates serving from ingestion load | +$5–15/week | CPU credit or latency alarms under load |
| OpenSearch cluster (3+ nodes) | Horizontal scaling, mature analyzers and hybrid search | ~$300+/month | Index beyond ~10M documents |

## D12 Retrieval and ranking

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **`syndication_boost = 1 + 0.1 × ln(1 + group_size)`** on near-duplicate groups (needs D13 below) | Wire stories carried by many outlets rank higher | Depends on reliable near-duplicate groups | Near-duplicate grouping in place |
| Cross-encoder rerank of the top-k (e.g. Cohere Rerank on Bedrock, ~$0.002/query) | Large relevance gain | +150–300 ms, per-query cost | Offline eval shows ranking as the bottleneck |
| Offline eval set (~30 queries × 3 languages, nDCG@10) | Measures ranking changes instead of guessing | Labelling time | Before any ranking change beyond Tier 1 |

## D13 Grouping

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **Near-duplicate groups by cosine ≥ τ_dup within 48h (pgvector)**, at index time | Groups wire copies that differ by bylines or boilerplate, which exact hashes miss | One threshold to calibrate; e5 cosines are compressed in a narrow band | Exact-hash collapse leaves visible duplicates in results |
| SimHash/MinHash near-duplicates | Precise for copies, no model needed | Second mechanism to maintain | Same as above, if cosine grouping is too noisy |
| Online cross-language story clustering (centroids over 72h) + ~100-pair labelled calibration | Groups different articles about one event, across languages | Order-dependent; centroid drift; calibration work | Users want "the story", not the article |
| Periodic batch re-clustering (HDBSCAN) | Fixes online drift | Story IDs change → stable ID mapping | Story clustering in place |

## D14 Embeddings

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Embedding cache keyed by `(model, sha256(text))` | Saves CPU on wire copies and replays | Not worth it at ~40 ms/document | Replays or volume make embedding the CPU bottleneck |
| Larger multilingual model (e5-base/large, bge-m3), batch GPU job for backfill | Better recall and grouping | GPU job or slower CPU | Eval shows dense recall as the bottleneck |

## D15 Caching

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| ElastiCache / Valkey | Cache shared across API replicas | ~$3+/week | More than one API replica |

## D16 API

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Per-key token-bucket rate limit and usage metering | Protects the node; per-key cost attribution | Not needed for 1–2 users | More than a handful of API users |
| AWS WAF rate-based rule on CloudFront | Edge protection without code | ~$6/month | Public exposure (D17) |
| MCP server (`search_news`, `get_article`) in the same app | Native agent integration | Extra surface to build and test | Agent clients beyond plain REST |

## D17 UI and access

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **CloudFront in front of the node**: TLS on `*.cloudfront.net`, origin security group limited to the CloudFront origin-facing prefix list, secret origin header checked by the app | Public HTTPS without an ALB (free tier) | CloudFront → EC2 hop is HTTP; ~1h of Terraform | Before sharing a demo URL |
| CloudFront VPC origin, or origin TLS | Encrypted, private origin | More network setup | With public exposure |
| App-native accounts (argon2id, sessions, CSRF, login throttling) | Per-user accounts, logout | Session security code | More than a couple of UI users |
| Cognito managed login (OIDC) | Real identity provider, MFA | Terraform and callback setup | External users |
| Ops page rendering `/v1/stats` | Visual pipeline health | UI work | Non-technical operators |
| React SPA | Rich UX | Separate build and deploy | Product UI beyond a search box |

## D18 Observability

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| **Cost unit economics in `/v1/stats`** (`cost_per_1k_articles_indexed`, `cost_per_1k_requests_served`) from Cost Explorer by tag, plus a real-time estimate from usage | Unit costs visible next to volumes | Hand-maintained price constants drift; Cost Explorer lags ~24h | Cost becomes a decision input (pricing, scaling) |
| CloudWatch dashboard + full alarm set (warn/critical on every §6 signal) | One-glance health | ~15 alarms and the metrics behind them | More than one operator |
| Grafana Cloud free tier | Better dashboards | External account | Same |
| OpenTelemetry traces | End-to-end latency per article | Collector setup | Freshness debugging needs per-article traces |

## Security

| Option | Pros | Cons | Trigger |
|---|---|---|---|
| Per-workload IAM roles (ECS task roles or Lambda) | Least privilege per worker | Needs ECS or Lambda (D6) | Leaving the single-node runtime |
