---
id: TASK-33
title: Lake crash-replay safety and manual hour replay
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - lake
  - data
milestone: m-3
dependencies:
  - TASK-13
  - TASK-31
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 33000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Iceberg atomicity is per table, so a crash between the url_aliases, article_bodies and articles commits leaves earlier tables one hour ahead; per-table watermarks must make the restart produce no duplicate and no gap (D10). T3 divergence is fixed with `nse-admin lake replay --hour H` (section 5.1). A lake outage longer than 72h needs `staging_retention_days` raised; beyond 7 days staging is regenerated from bronze (section 6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Integration test: a crash after each of the three table commits, then a restart, yields no duplicate and no skipped hour in any table
- [x] #2 `nse-admin lake replay --hour H` re-applies an hour idempotently (overwrite by key, anti-join on append-only tables)
- [x] #3 A runbook in `docs/runbooks/` covers a lake outage: watermark lag, raising `staging_retention_days`, regenerating staging from bronze, and `lake_gap`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
