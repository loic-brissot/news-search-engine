---
id: TASK-14
title: 'M0 exit: local end-to-end slice and v0.0.0 release'
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - milestone-exit
milestone: m-0
dependencies:
  - TASK-8
  - TASK-9
  - TASK-10
  - TASK-12
  - TASK-13
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 14000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M0 (architecture section 9) is reached: the Tier 0 vertical slice that fits the ~4h brief works end to end on a laptop and proves invariants 1, 2 and 4.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `make up && make dev` runs feed-poller, processor, indexer, lake-committer and API locally
- [ ] #2 An integration test polls a fixture feed and `/v1/search` returns the article
- [ ] #3 After the hourly commit, exactly one `silver.articles` row exists for the article
- [ ] #4 Re-polling the same feed creates no new version in `ops.staged_log`, `serve.articles` or silver
- [ ] #5 `v0.0.0` is tagged following the CONTRIBUTING release checklist
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
