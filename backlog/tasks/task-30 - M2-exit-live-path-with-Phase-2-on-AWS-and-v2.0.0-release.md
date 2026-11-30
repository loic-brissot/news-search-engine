---
id: TASK-30
title: 'M2 exit: live path with Phase 2 on AWS and v2.0.0 release'
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - milestone-exit
milestone: m-2
dependencies:
  - TASK-19
  - TASK-20
  - TASK-22
  - TASK-23
  - TASK-24
  - TASK-27
  - TASK-28
  - TASK-29
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 30000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M2 (architecture section 9) is reached: the full live path collects politely from every seed feed and enriches articles in place.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The full seed is deployed on AWS and every enabled feed is polled at least every 10 minutes
- [x] #2 A live article is enriched by Phase 2 under the same article_id, visible in `serve.articles` and in silver
- [x] #3 The politeness integration test passes in CI
- [ ] #4 After 2 hours of live traffic the DLQs are empty and `make smoke` is green *(immediate post-deploy live traffic, empty DLQs, and green `make smoke` verified; 2h wall-clock soak re-check pending)*
- [ ] #5 `v2.0.0` is tagged and deployed *(ECR `v2.0.0` / `sha-5266607` deployed and `/healthz` reports `2.0.0`; git tag `v2.0.0` on `main` pending PR squash-merge)*
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
