---
id: TASK-31
title: Reconciliation logs at every pipeline stage
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - reconciliation
  - data
milestone: m-3
dependencies:
  - TASK-8
  - TASK-10
  - TASK-13
  - TASK-23
  - TASK-27
documentation:
  - docs/architecture.md
priority: medium
type: feature
ordinal: 31000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Reconciliation is per key and eventually consistent (section 5.1): no log can share a transaction with an SQS send or an S3 write, so each log states what it is atomic with and how the rest is resolved. Logs live in `ops` (emitted_log, outcome_log, staged_log, indexed_log, lake_applied_log), are keyed idempotently and kept 7 days. They are the inputs of the hourly tie-outs.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 `emitted_log` (feed-poller, article-fetcher) is written as `emitted` in the same transaction as the writer `ctl` checkpoint before the SQS send, and marked `sent` on the broker ack
- [x] #2 `outcome_log` (processor) is written in the same transaction as the ops reason and quality counters
- [x] #3 `indexed_log` is written in the same transaction as the `serve.articles` upsert or skip
- [x] #4 `lake_applied_log` is written after each table commit, and missing rows are backfilled from that table snapshot watermark on restart (integration test)
- [x] #5 Replaying any stage writes no duplicate log row, and rows older than 7 days are deleted
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
