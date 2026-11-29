---
id: TASK-7
title: Staging commit point with intent state machine and sweeper
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - staging
  - data
milestone: m-0
dependencies:
  - TASK-2
  - TASK-3
  - TASK-5
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 7000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Invariant 1 (single commit point). No Postgres transaction can span an S3 PUT, so staging is an explicit state machine in `ops.staged_log` (intended, then written or abandoned): Tx1 allocates the version and commits the intent (setting `inflight_staging_key` on the registry), then a write-once PUT with `If-None-Match: *`, then Tx2 confirms (architecture section 4.1). A sweeper resolves intents still `intended` after 5 minutes by checking S3. Consumers trust the intent state, never the mere presence of an object. Shared by the processor and the backfill.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Snapshots are written to `staging/v1/path={live|backfill}/dt=…/hour=…/{article_id}-{version}.json.gz`, where dt and hour are the UTC date and hour of `staged_at`
- [ ] #2 No S3 object is written without a committed `intended` row, and no transaction is open during the PUT
- [ ] #3 A second writer for an article with an unresolved intent backs off as `staging_in_progress` without burning a version
- [ ] #4 Crash after the PUT and before Tx2: the sweeper marks the intent `written` and the snapshot counts exactly once (integration test)
- [ ] #5 Crash before the PUT: the sweeper marks the intent `abandoned`, clears the in-flight key, and the redelivered input allocates a fresh version (integration test)
- [ ] #6 Versions are strictly increasing per article; gaps are allowed
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
