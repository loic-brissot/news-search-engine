---
id: TASK-5
title: URL normalization and immutable article identity
status: To Do
assignee: []
created_date: '2026-11-29T10:42:00Z'
labels:
  - identity
  - data
milestone: m-0
dependencies:
  - TASK-2
  - TASK-3
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 5000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Invariant 2: `article_id = sha256(first observed normalized URL)`, assigned once and never recomputed; later URL forms become aliases; `published_day = date(first_seen_at)` is frozen at first sight (D7, section 4.2). Deriving the ID from the canonical URL was rejected because the canonical URL is unknown in Phase 1. Collision merging is a separate M2 task.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Normalization lowercases scheme and host, drops the fragment and default ports, strips the configured tracking parameters (utm_*, xtor, at_medium, fbclid, gclid, ocid, ns_*) and sorts the remaining query parameters; table-driven unit tests cover each rule
- [ ] #2 Two URLs that differ only by tracking parameters resolve to the same article_id
- [ ] #3 An alias miss creates the ID, a raw alias in `ctl.url_aliases` and a `ctl.article_registry` row with `published_day = date(first_seen_at)`
- [ ] #4 An alias hit reuses the existing ID and never changes `published_day`
- [ ] #5 Two concurrent first sights of the same URL produce exactly one article_id (integration test)
- [ ] #6 Registry and alias tables are created by numbered migrations
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
