---
id: TASK-37
title: Quality counters and /v1/stats observability endpoint
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - observability
  - quality
  - api
milestone: m-3
dependencies:
  - TASK-25
  - TASK-26
  - TASK-31
  - TASK-32
documentation:
  - docs/architecture.md
priority: medium
type: feature
ordinal: 37000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D18 and section 5.2. All signals are visible in `/v1/stats`. Quality counters live in `ops.quality_counts` per day, publisher and language (publisher is too high-cardinality for CloudWatch). A publisher is flagged degraded when its extraction success drops, the usual sign of a template change. Freshness is split into discovery_lag (publisher plus poll interval) and pipeline_lag (ours, target p95 under 2 minutes).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `ops.quality_counts` records pages fetched, extraction success, body_too_short rate, empty extractions, lang_disagreement rate, summary coverage and date source mix per day, publisher and language
- [ ] #2 `/v1/stats` reports discovery_lag and pipeline_lag p50 / p95, volumes per path and language, reason counters, queue depths, lake health, the last 24h of tie-outs with in-flight counts and per-publisher quality
- [ ] #3 A publisher is flagged degraded when extraction success is under 60 % over 24h or drops more than 20 points below its 7-day median (unit test)
- [ ] #4 `/v1/stats` requires an API key
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
