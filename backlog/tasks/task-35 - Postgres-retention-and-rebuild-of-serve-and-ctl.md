---
id: TASK-35
title: Postgres retention and rebuild of serve and ctl
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - retention
  - serving
  - data
milestone: m-3
dependencies:
  - TASK-10
  - TASK-13
  - TASK-34
documentation:
  - docs/architecture.md
priority: medium
type: feature
ordinal: 35000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Retention (section 4.4): `serve` 30 days by weekly DROP PARTITION, `ctl` registry and aliases 90 days, `ops` logs 7 days. Invariant 5: `serve.articles` is rebuilt from silver, with full fidelity only while bodies are retained, so a deploy-time check enforces body retention (30 days) at least equal to the serving window (30 days). `ctl` is restored from the daily dump (section 6, single node).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Expired weekly `serve` partitions are dropped, `ctl` registry and alias rows older than 90 days and `ops` rows older than 7 days are deleted (integration test)
- [x] #2 A deploy fails when body retention is shorter than the serving window
- [x] #3 `nse-admin rebuild serve` recreates `serve.articles` from silver with the same article IDs and versions as before (integration test)
- [x] #4 `nse-admin restore ctl` restores `ctl` from the latest dump, and API keys survive a `serve` rebuild
- [x] #5 Runbooks for the rebuild and the restore are in `docs/runbooks/`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
