---
id: TASK-21
title: 'Politeness library: robots.txt, TDM opt-out, host slots and circuit breaker'
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - politeness
  - compliance
milestone: m-2
dependencies:
  - TASK-2
  - TASK-4
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 21000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Polite and legal collection (D4, D5). robots.txt is cached 24h for our user agent; a machine-readable TDM reservation (`/.well-known/tdmrep.json` or `tdm-reservation` header) means metadata-only indexing for that publisher (no fetch, no body); 429/503 honour Retry-After; a per-host circuit breaker opens for 1h after 5 consecutive failures; request starts per host are spaced by at least max(Crawl-delay, 5 s) through one atomic conditional UPDATE on `ctl.host_state` (section 4.1). Used by the feed-poller, article-fetcher and backfill.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 robots.txt is fetched at most once per host per 24h, and disallowed paths are never fetched
- [x] #2 A TDM reservation (file or header) marks the publisher as opted out, and opted-out publishers are never fetched for bodies
- [x] #3 The host slot claim succeeds only when `next_allowed_at` has passed and the breaker is closed; two concurrent claims for one host never both succeed (integration test)
- [x] #4 Start spacing equals max(Crawl-delay, 5 s)
- [x] #5 5 consecutive failures open the breaker for 1h, and a 429/503 with Retry-After pushes `next_allowed_at`
- [x] #6 Each rule has a unit test
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
