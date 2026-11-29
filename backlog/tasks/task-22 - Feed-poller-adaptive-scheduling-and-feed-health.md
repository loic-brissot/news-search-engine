---
id: TASK-22
title: Feed-poller adaptive scheduling and feed health
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - ingestion
  - freshness
milestone: m-2
dependencies:
  - TASK-8
  - TASK-20
  - TASK-21
documentation:
  - docs/architecture.md
priority: medium
type: enhancement
ordinal: 22000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Freshness SLO: p95 under 15 minutes from feed update to searchable (section 2.2). Healthy feeds are polled every 2 to 10 minutes so the worst-case discovery wait plus the 2-minute pipeline target stays inside the SLO; failing feeds back off to 60 minutes and are reported stale (D5). Unparsable feeds are invalid input (D8). Dead feeds are disabled after 7 days of 4xx (section 6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The interval is multiplied by 0.5 on new items and 1.5 otherwise, bounded to 2 to 10 minutes (unit tests)
- [ ] #2 A failing feed backs off to 60 minutes and is flagged stale
- [ ] #3 Unparsable XML is written to quarantine `quarantine/v1/host={host}/dt=…/` with a reason code
- [ ] #4 A daily job disables feeds that returned 4xx for 7 days
- [ ] #5 Feed polling respects robots.txt and the host circuit breaker
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
