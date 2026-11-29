# Architecture — Production candidates (Tier 3)

Status of everything here: `production candidate`, meaning what we would run at
production scale (millions of articles per day, billions of documents). The
Tier 1 design is in [architecture.md](architecture.md); Tier 2 is in
[architecture-next-steps.md](architecture-next-steps.md).

## Sources

| Option | Pros | Cons |
|---|---|---|
| Own crawler: a seed of chosen hosts, a frontier inside them, a horizon of seen-but-not-crawled hosts; host-partitioned fetchers; PageRank over the link graph to promote horizon hosts | Full control of coverage and freshness; spam filtered by link authority | Months of work; concurrency sized with Little's Law (tens of thousands of connections) |
| Licensed wires (AFP, Reuters, dpa) | Legally clean full text, high authority, no neighbouring-right limits on what is returned | Contracts and cost |
| Freshlane / fastlane: fast-moving roots re-fetched every minute, on-demand recrawl | Minute-level freshness where it matters | Deliberate over-spend of the per-host budget |

## Ingestion and streaming

| Option | Pros | Cons |
|---|---|---|
| Kafka (MSK) + stream processor, partitioned by host | Replayable log, high throughput, ordering per host key | ≥ $100/month minimum and operational load; unnecessary below ~100 docs/s |
| Sharded frontier index keyed by host (crawl = "due URLs grouped by host" query) | Politeness and freshness scheduling at scale | A distributed store to operate |
| Bronze as WARC bundles per worker per minute, with an offset index | Standard format, no small-file problem, cheap listing | Offset index to maintain |

## Lake

| Option | Pros | Cons |
|---|---|---|
| Iceberg with streaming writers (Flink) and merge-on-read deletes | Minute-level lake freshness, no copy-on-write rewrites | Flink operations |
| Dedicated maintenance cluster (Spark) for compaction, snapshot expiry and orphan removal | Predictable maintenance at petabyte scale | Cluster cost |

## Serving and retrieval

| Option | Pros | Cons |
|---|---|---|
| Vespa (or a sharded OpenSearch) | Native hybrid search, ranking expressions, grouping, real-time updates at scale | Steep learning curve, cluster operations |
| Learned sparse retrieval | Inverted-index efficiency with learned term expansion | Multilingual coverage to verify; GPU inference |
| GPU embedding inference service | Cost per token at scale, larger models | GPU operations |
| Learned ranking from agent feedback (clicks, citations, task success) | Ranking tuned on real usage | Feedback pipeline, privacy constraints (zero data retention) |

## Grouping

| Option | Pros | Cons |
|---|---|---|
| Entity-based event detection (NER + time windows) | Higher precision, labelled events | NER cost per language |

## Observability

| Option | Pros | Cons |
|---|---|---|
| Datadog (APM, logs, metrics) | Best-in-class tooling | ~$15+/host/month plus log volume |
