---
id: TASK-12
title: Minimal hybrid search API and healthz
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - api
  - ranking
milestone: m-0
dependencies:
  - TASK-6
  - TASK-10
  - TASK-11
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 12000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Agents and humans search through FastAPI. M0 needs `GET /v1/search` returning indexed articles from lexical (`websearch_to_tsquery`) and dense (e5 `query:`) candidates fused with RRF, and `GET /healthz` exposing the version. Full ranking, filters, pagination and caching come in M4 (D12, D15, D16). Legal posture (D4): only title, link, source, date, language and a publisher-authored summary truncated to about 200 characters are returned; the body never is.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `GET /v1/search?q=…&lang=…&limit=…` returns id, url, title, summary, summary_source, source, lang, published_at and score
- [ ] #2 Results fuse the top 100 lexical and top 100 dense candidates with RRF (k = 60)
- [ ] #3 The returned summary is at most about 200 characters and the body is never returned
- [ ] #4 A request without a valid Bearer API key gets 401
- [ ] #5 `GET /healthz` returns the `pyproject.toml` version without authentication
- [ ] #6 Raw query text is never logged or stored (test)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
