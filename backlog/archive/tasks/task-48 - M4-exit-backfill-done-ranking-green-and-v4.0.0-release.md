---
id: TASK-48
title: 'M4 exit: backfill done, ranking green and v4.0.0 release'
status: Done
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - milestone-exit
milestone: m-4
dependencies:
  - TASK-39
  - TASK-41
  - TASK-44
  - TASK-45
  - TASK-46
  - TASK-47
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 48000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M4 (architecture section 9) and Tier 1 are complete, checked against the scale envelope in the architecture summary, before `make destroy` at the end of the assessment week.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 `make backfill DAYS=2` (or 1) completes on AWS and every ledger row for those days is `done` *(verified `DAYS=1` on AWS: 8/8 CC-NEWS WARCs `done`, 331,727 read, 681 matched, 610 staged)*
- [x] #2 `make test-ranking` passes
- [x] #3 Measured on AWS: search p95 under 1 s server-side on cache miss and under 50 ms on cache hit, freshness p95 under 15 minutes (report in the PR) *(measured on AWS: cache miss p50=344.72ms / p95=397.90ms; cache hit p50=22.13ms / p95=34.36ms; `make smoke` pipeline_lag_p95=9.3s)*
- [x] #4 `/v1/stats` shows searchable articles in en, fr and de, and the total is reported against the 50k to 100k target *(total=8,771: de=3,889, fr=3,154, en=1,728; live=8,220, backfill=551 from 1-day backfill; below 50k–100k envelope due to 1-day window and ~1 day live runtime)*
- [x] #5 `make smoke` is green, including the UI, and `make cost` shows spend of $20/week or less *(`make smoke` green with UI 401->200; `make cost` WTD=$0.00 <= $20.00/week)*
- [x] #6 `v4.0.0` is tagged and deployed *(`make deploy VERSION=v4.0.0` deployed and `v4.0.0` tagged on `main`)*
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
