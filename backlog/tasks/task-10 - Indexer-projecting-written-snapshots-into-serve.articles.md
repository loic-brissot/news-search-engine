---
id: TASK-10
title: Indexer projecting written snapshots into serve.articles
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - indexer
  - serving
milestone: m-0
dependencies:
  - TASK-3
  - TASK-7
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 10000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
S3 event notifications on staging feed the index-live queue (index-backfill later). Invariant 5: `serve.articles` is a disposable projection. The indexer applies only intents marked `written`, and only when the snapshot version is higher than the one it holds (sections 4.1 and 4.3). D11: per-language tsvector (english / french / german + unaccent), `halfvec(384)` HNSW index, weekly partitions on `published_day`, which is part of the primary key.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 An S3 event for a `written` key upserts the row; for a key still `intended` the message is left for redelivery (`staging_not_ready`) and not counted as indexed
- [ ] #2 A snapshot whose version is lower than or equal to the stored version is skipped
- [ ] #3 A tombstone (`op = delete`) removes the row
- [ ] #4 The tsvector uses the configuration mapped from the row language; the embedding is stored as `halfvec(384)` with an HNSW index
- [ ] #5 `serve.articles` is partitioned weekly on `published_day` and the partition for an incoming week exists before it is needed
- [ ] #6 Redelivered messages are idempotent (integration test)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
