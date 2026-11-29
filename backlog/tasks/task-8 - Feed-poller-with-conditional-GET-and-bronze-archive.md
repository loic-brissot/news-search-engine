---
id: TASK-8
title: Feed-poller with conditional GET and bronze archive
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - ingestion
milestone: m-0
dependencies:
  - TASK-2
  - TASK-4
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 8000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The live source is curated RSS/Atom feeds (D2). Conditional GET (ETag, If-Modified-Since) keeps polling cheap; raw bytes go to bronze, content-addressed, with the host first in the key so a takedown is one prefix delete (D9). One process message per new or changed item. Adaptive intervals, backoff and feed health come in M2. The user agent is defined in D5.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Requests use the `NewsSearchEngineBot/0.1 (+repo URL; contact)` user agent and send ETag / If-Modified-Since; a 304 emits no message
- [ ] #2 An unchanged feed body hash emits no message
- [ ] #3 Raw feed bytes are stored gzipped at `bronze/v1/kind=feed/host={host}/dt={day}/{sha256}.gz`
- [ ] #4 Each new or changed item emits exactly one process message carrying the bronze pointer; re-polling an unchanged feed emits zero messages
- [ ] #5 Per-feed poll state lives in `ctl`; unit tests run on recorded RSS and Atom fixtures
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
