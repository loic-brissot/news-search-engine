---
id: TASK-29
title: Phase-aware validation, reason codes and filtered / invalid / failed routing
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - quality
  - data
  - errors
milestone: m-2
dependencies:
  - TASK-9
  - TASK-13
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 29000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Invariant 3 (D8). Filtered (expected drops) go to ops counters and silver rejections and are not retried; invalid input goes to S3 quarantine with a pointer and reason code plus rejections, and is replayed after a parser fix; failures go to a DLQ after 5 receives, are alarmed and redriven after a fix. Validation is phase-aware: Phase 1 needs a title and a valid URL; the 200-character body check applies only to page extraction and never quarantines.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every filtered and invalid reason code listed in D8 has a unit test that produces it
- [ ] #2 A short body in Phase 2 keeps `content_quality = 2` with reason `body_too_short` and is not quarantined
- [ ] #3 Invalid input lands in `quarantine/v1/host={host}/dt=…/` with pointer and reason code (integration test)
- [ ] #4 An injected exception lands in the DLQ after 5 receives (integration test)
- [ ] #5 Filtered and invalid outcomes appear in silver `rejections` after the lake commit of their hour
- [ ] #6 `nse-admin` replays quarantined items and redrives a DLQ to its source queue, each documented in `docs/runbooks/`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
