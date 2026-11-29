---
id: TASK-40
title: 'Backfill prepare: WARC ledger and host policy pre-resolution'
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - backfill
  - politeness
milestone: m-4
dependencies:
  - TASK-2
  - TASK-21
documentation:
  - docs/architecture.md
priority: medium
type: feature
ordinal: 40000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D3: 1 to 2 days of CC-NEWS (about 11 WARC files of 1.07 GB per day, section 2.1), read over HTTPS from eu-west-1 so inbound transfer is free. Neither robots.txt nor the TDM reservation is inside WARC records, so `backfill prepare --days N` resolves both per seed article host before any processing, and writes one `ctl.backfill_ledger` row per WARC (schema in section 4.1) so the run is resumable.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `backfill prepare --days N` writes one `ctl.backfill_ledger` row per CC-NEWS WARC of the N most recent complete days, with status `pending`
- [ ] #2 Running prepare twice adds no duplicate row
- [ ] #3 robots.txt and the TDM reservation are resolved and stored for every seed article host
- [ ] #4 CC-NEWS is read over HTTPS, and the user agent follows D5
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
