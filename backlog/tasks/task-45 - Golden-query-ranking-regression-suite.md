---
id: TASK-45
title: Golden-query ranking regression suite
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - ranking
  - quality
milestone: m-4
dependencies:
  - TASK-42
  - TASK-43
documentation:
  - CONTRIBUTING.md
  - docs/architecture.md
priority: medium
type: task
ordinal: 45000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
CONTRIBUTING test level 5 is required for any retrieval, ranking, grouping or embedding change, and its report is attached to ranking PRs. It runs golden queries in en, fr and de, including cross-language queries, against a fixture corpus.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `tests/ranking/golden.yaml` holds at least 30 queries (at least 8 per language and 6 cross-language), each with must-have results, over a committed fixture corpus
- [ ] #2 `make test-ranking` reports recall@10 and nDCG@10 and runs without network
- [ ] #3 It fails when a must-have result leaves the top 10
- [ ] #4 It fails when two articles with the same `content_hash` both appear in the top 10
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
