---
id: TASK-43
title: Hybrid ranking with pushed-down filters and the full v1 search API
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - ranking
  - api
milestone: m-4
dependencies:
  - TASK-12
  - TASK-42
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 43000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D12 and D16. Filters (lang, source, from, to) must be pushed into both candidate queries before LIMIT 100, never applied to an already-truncated list. The lang filter selects the tsvector configuration; the dense branch stays cross-language under the same filters. Score = RRF (k = 60) x recency x source_prior, with recency = 0.5 ^ (age_h / 48), overridable by recency_bias, and source_prior in [0.8, 1.2] from the seed tier. At most 3 results per host in the top 10. Date filters use published_at.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `GET /v1/search` accepts q, lang, source, from, to, sort, recency_bias, limit, cursor and debug
- [ ] #2 A filter matching only documents outside the unfiltered top 100 still returns them (test)
- [ ] #3 Scores follow RRF x recency x source_prior as specified, and `debug=true` returns each component
- [ ] #4 The top 10 never holds more than 3 results from one host
- [ ] #5 Cursor pagination returns no duplicate and no gap across pages
- [ ] #6 `GET /v1/articles/{id}` returns the article and 404 for unknown or tombstoned IDs
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
