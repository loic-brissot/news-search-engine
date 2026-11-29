---
id: TASK-4
title: Seed configuration schema and loader
status: To Do
assignee: []
created_date: '2026-11-29T10:42:00Z'
labels:
  - ingestion
  - config
milestone: m-0
dependencies:
  - TASK-1
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 4000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Feeds and article pages often live on different hosts, so each publisher declares id, name, lang, tier, feeds, article_hosts and optional article_path_allow (D2). `tier` drives source_prior in ranking; `article_hosts` drives the CC-NEWS filter, politeness and takedown scope. Adding a language must be a configuration change (seed + analyzer mapping), not a code change (section 1). M0 needs one publisher; the full seed is curated in M2.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `seeds/publishers.yaml` follows the D2 schema and is validated at startup; an unknown language, a duplicate id, a publisher without article_hosts or an invalid path regex fails with a clear message
- [ ] #2 The language to text-search configuration mapping (en english, fr french, de german, all with unaccent) is configuration and covered by a unit test
- [ ] #3 The seed contains at least one working publisher used by the M0 slice
- [ ] #4 Unit tests cover valid and invalid seed files
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
