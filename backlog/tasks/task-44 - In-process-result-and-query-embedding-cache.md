---
id: TASK-44
title: In-process result and query-embedding cache
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - api
  - performance
milestone: m-4
dependencies:
  - TASK-43
documentation:
  - docs/architecture.md
priority: medium
type: feature
ordinal: 44000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D15 and the latency targets (p95 under 1 s on cache miss, under 50 ms on cache hit). Results are cached 2 minutes so the 15-minute freshness SLO holds; query embeddings 24h. Keys are hashes and raw queries are never stored (zero retention).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A repeated identical request within 2 minutes is served from cache
- [ ] #2 Cached results expire after 2 minutes and query embeddings after 24 hours
- [ ] #3 Cache keys are hashes, and no raw query appears in cache keys, logs or storage (test)
- [ ] #4 The cache has a bounded memory size
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
