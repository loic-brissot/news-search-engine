---
id: TASK-24
title: Phase 2 outbox and sweeper with +24h re-check
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - processing
  - data
milestone: m-2
dependencies:
  - TASK-7
  - TASK-9
  - TASK-23
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 24000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
A crash between the Phase 1 staging PUT and the article-fetch enqueue must only delay Phase 2, never lose it (D5). The processor sets `phase2_state = pending` in Tx1, then sends the fetch message and marks it `enqueued` once the intent is `written`. A sweeper every 5 minutes sends pending rows with a written Phase 1 intent and re-sends rows stuck pending over 5 minutes or enqueued over 2 hours; duplicate fetches are harmless. `phase2_due_at` also schedules one correction re-check at +24h, after which the page is frozen.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A crash between Phase 1 staging and the enqueue is recovered by the sweeper (integration test)
- [ ] #2 Rows pending over 5 minutes or enqueued over 2 hours are re-sent
- [ ] #3 A duplicate fetch with an unchanged body `content_hash` creates no new version
- [ ] #4 Each article gets exactly one re-check at +24h and none afterwards
- [ ] #5 The sweeper runs inside the feed-poller service
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
