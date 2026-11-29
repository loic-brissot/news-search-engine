---
id: m-0
title: "M0 Tier 0 slice (local)"
---

## Description

**Specific**: on a laptop (`make up` + `make dev`), one RSS feed flows through feed-poller → processor (Phase 1) → S3 staging commit point → indexer (FTS + embedding) → `/v1/search`, and one hourly Iceberg commit carries the staging watermark.
**Measurable (exit criterion)**: an integration test shows (1) `/v1/search` returns the fixture article, (2) exactly one `silver.articles` row exists for it, (3) re-polling the same feed creates no new version.
**Achievable**: fits the ~4h brief; no AWS needed (moto + local Iceberg SQL catalog).
**Relevant**: proves invariants 1 (single commit point), 2 (immutable `article_id`) and 4 (lake watermark) end to end.
**Time-bound**: Release `v0.0.0`.

Source: docs/architecture.md §9.
