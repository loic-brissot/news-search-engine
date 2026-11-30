---
id: TASK-23
title: Article-fetcher with atomic host slot and SQS deferral
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - ingestion
  - politeness
milestone: m-2
dependencies:
  - TASK-3
  - TASK-21
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 23000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Phase 2 fetches the article page (D5). When the host slot is taken, the message is re-sent with `DelaySeconds = min(wait, 900)` and the original deleted, so the new message starts with a fresh receive count and deferrals never reach the DLQ. After 12 deferrals the fetch is dropped as `host_budget_exceeded` and the article stays at content_quality 2. SQS FIFO with one group per host was rejected (no cooldown, no per-message delay). The message carries article_id and raw_url.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Two fetches for the same host start at least the host delay apart, with any number of fetcher tasks (politeness integration test)
- [x] #2 A deferred message is re-sent with `DelaySeconds = min(wait, 900)` and never moves to the DLQ (integration test)
- [x] #3 The 13th deferral drops the fetch with reason `host_budget_exceeded`
- [x] #4 Robots-disallowed, TDM-reserved, blocked or breaker-open hosts are not fetched
- [x] #5 Page bytes are stored at `bronze/v1/kind=article/host={host}/dt={day}/{sha256}.gz`, then one process message carries article_id, raw_url, final URL and bronze pointer
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
