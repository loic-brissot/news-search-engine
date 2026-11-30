---
id: TASK-48
title: 'M4 exit: backfill done, ranking green and v4.0.0 release'
status: To Do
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
- [ ] #1 `make backfill DAYS=2` (or 1) completes on AWS and every ledger row for those days is `done` *(pending `news-search-engine-mfa` AWS MFA session refresh)*
- [x] #2 `make test-ranking` passes
- [ ] #3 Measured on AWS: search p95 under 1 s server-side on cache miss and under 50 ms on cache hit, freshness p95 under 15 minutes (report in the PR) *(pending `news-search-engine-mfa` AWS MFA session refresh)*
- [ ] #4 `/v1/stats` shows searchable articles in en, fr and de, and the total is reported against the 50k to 100k target *(pending `news-search-engine-mfa` AWS MFA session refresh)*
- [ ] #5 `make smoke` is green, including the UI, and `make cost` shows spend of $20/week or less *(pending `news-search-engine-mfa` AWS MFA session refresh)*
- [ ] #6 `v4.0.0` is tagged and deployed *(release prep `4.0.0` committed; `make deploy VERSION=v4.0.0` and `git tag v4.0.0` pending `news-search-engine-mfa` AWS MFA session refresh)*
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
