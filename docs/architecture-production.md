# Architecture — Production candidates (Tier 3)

Status: `production candidate` — millions of articles per day, billions of documents.

Tier 3 envelope: 1M+ articles/day, 1B+ documents.

## Sources

| Option | Pros | Cons |
|---|---|---|
| Custom crawler: curated seed hosts, in-site frontier, horizon of un-crawled hosts, host-partitioned fetchers, and PageRank over the link graph | Full control over coverage and freshness while filtering spam by link authority | Months of engineering, concurrency sized via Little's Law (tens of thousands of connections) |
| Licensed wires (AFP, Reuters, dpa) and publisher partnerships | Legally clean full text, high authority, no neighbouring-right snippet limits | Licensing contracts and recurring cost |
| Fastlane recrawling: poll high-velocity roots every minute and trigger on-demand recrawls | Sub-minute freshness for breaking news | Deliberate spend of per-host crawl budget |

## Ingestion and streaming

| Option | Pros | Cons |
|---|---|---|
| Kafka (MSK) + stream processors partitioned by host | Replayable log, high throughput, per-host ordering | ≥ $100/month minimum plus cluster operations, unnecessary below ~100 docs/s |
| Sharded frontier index keyed by host (`due URLs grouped by host`) | Scalable politeness and freshness scheduling | Distributed state store to operate |
| Bronze WARC bundles per worker per minute with an offset index | Standard archive format, eliminates S3 small files, cheap listing | Offset index to maintain |

## Lake

| Option | Pros | Cons |
|---|---|---|
| Iceberg with streaming writers (Flink) and merge-on-read deletes | Minute-level lake freshness without copy-on-write rewrites | Flink operational overhead |
| Dedicated Spark maintenance cluster for compaction, snapshot expiry, and orphan cleanup | Predictable maintenance at petabyte scale | Cluster cost |

## Serving and retrieval

| Option | Pros | Cons |
|---|---|---|
| Vespa or sharded OpenSearch | Native hybrid search, custom ranking expressions, grouping, and real-time updates at scale | Steep operational learning curve |
| Learned sparse retrieval | Inverted-index speed with learned term expansion | Multilingual coverage verification, GPU inference |
| GPU embedding inference service | Lower cost per token at scale, supports larger models | GPU fleet operations |
| Learned ranking from agent feedback (clicks, citations, task success) | Tunes ranking on real usage | Feedback pipeline and privacy constraints (zero query retention) |

## Grouping

| Option | Pros | Cons |
|---|---|---|
| Entity-based event detection (NER + time windows) | Higher precision and labelled events | NER inference cost per language |

## Observability

| Option | Pros | Cons |
|---|---|---|
| Datadog (APM, logs, metrics) | Unified tracing, log correlation, and dashboards | ~$15+/host/month plus log ingestion volume |
