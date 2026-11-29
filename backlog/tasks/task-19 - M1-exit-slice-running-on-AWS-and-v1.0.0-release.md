---
id: TASK-19
title: 'M1 exit: slice running on AWS and v1.0.0 release'
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - milestone-exit
milestone: m-1
dependencies:
  - TASK-18
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 19000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M1 (architecture section 9) is reached: the M0 slice runs on real S3, SQS and Glue inside the cost envelope.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `make deploy` from a clean checkout succeeds and `make smoke` is green
- [ ] #2 Through `make tunnel`, search returns a live article, exactly one row exists for it in the Glue silver table, and re-polling its feed creates no new version
- [ ] #3 `make tf-plan` shows no changes right after the deploy, and the tag check passes
- [ ] #4 `make cost` shows week-to-date spend on track for $20/week or less
- [ ] #5 `v1.0.0` is tagged and deployed
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
