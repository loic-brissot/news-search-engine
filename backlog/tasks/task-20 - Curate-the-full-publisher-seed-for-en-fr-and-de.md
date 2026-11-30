---
id: TASK-20
title: Curate the full publisher seed for en, fr and de
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - ingestion
  - config
milestone: m-2
dependencies:
  - TASK-4
documentation:
  - docs/architecture.md
priority: high
type: task
ordinal: 20000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Scale envelope: about 60 publishers and 150 RSS/Atom feeds, with French over-weighted because French is under 3 % of CC-NEWS (architecture section 2.1). Each publisher declares feeds, article hosts, optional article path allow-list, language and tier (D2); tier drives source_prior in ranking and article_hosts drives the backfill filter.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `seeds/publishers.yaml` lists at least 55 publishers and 140 feeds across en, fr and de
- [ ] #2 French has the most publishers of the three languages, and each language has at least 12 publishers
- [ ] #3 Every publisher has lang, tier and article_hosts set
- [ ] #4 A one-off validation run fetches and parses every feed; failing feeds are fixed or removed and the report is attached to the PR
- [ ] #5 The validation run uses the D5 user agent and spaces request starts per host by at least 5 seconds
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
