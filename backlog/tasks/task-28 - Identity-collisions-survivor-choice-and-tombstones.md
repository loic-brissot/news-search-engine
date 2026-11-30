---
id: TASK-28
title: Identity collisions, survivor choice and tombstones
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - identity
  - data
milestone: m-2
dependencies:
  - TASK-13
  - TASK-27
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 28000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D7 step 4. When a Phase 2 or backfill URL is already an alias of another ID, the two articles are the same. The survivor is the earliest first_seen_at (tie-break: smaller ID); the loser gets a tombstone (`op = delete`, `superseded_by`), its aliases are repointed, and its registry row is kept 90 days to redirect late messages.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 A Phase 2 rel=canonical colliding with an existing article merges the two IDs and leaves no orphan row in Postgres or Iceberg (integration test)
- [x] #2 Survivor choice follows earliest first_seen_at, then smaller ID (table-driven test)
- [x] #3 The aliases of the loser point to the survivor after the merge
- [x] #4 A late message for the loser ID is applied to the survivor
- [x] #5 Loser registry rows are kept 90 days
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
