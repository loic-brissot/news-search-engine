---
id: TASK-9
title: 'Processor Phase 1: stage feed items as searchable snapshots'
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - processing
milestone: m-0
dependencies:
  - TASK-3
  - TASK-5
  - TASK-6
  - TASK-7
  - TASK-8
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 9000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Two-phase indexing (D5): Phase 1 stages the feed item (title + RSS summary) so the article is searchable within minutes, before its page is fetched. The summary must be publisher-authored (`summary_source = rss`), never the body (D4). In M0, `lang` comes from the seed publisher; language detection, Phase 2, merge rules and full validation routing arrive in M2.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 A process message for a new feed item yields one staged snapshot with `content_quality` 2 (1 without summary), `summary_source`, `published_at` from the feed, the frozen `published_day`, and an embedding of title + summary
- [ ] #2 Processing the same message twice yields one version (integration test)
- [ ] #3 A known URL with the same fingerprint (title + summary + updated) creates no new version
- [ ] #4 A Phase 1 item without a title or with an invalid URL is not staged
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
