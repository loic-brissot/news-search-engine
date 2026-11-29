---
id: TASK-42
title: Exact-duplicate grouping by content hash
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - ranking
  - serving
milestone: m-4
dependencies:
  - TASK-10
  - TASK-27
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 42000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D13: identical wire copies (same body content_hash) share a group, computed by the indexer in Postgres and never written to silver. Search shows one result per group and lists the others in `duplicates[]` (D16). Near-duplicate and story grouping are out of scope for Tier 1.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Articles with the same body `content_hash` share a group in `serve`
- [ ] #2 Groups stay correct on upsert, version change and tombstone (integration test)
- [ ] #3 Silver holds no grouping field (contract test)
- [ ] #4 Search returns one result per group, with the other members in `duplicates[]`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
