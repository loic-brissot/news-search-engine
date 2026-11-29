---
id: TASK-41
title: 'Backfill run: resumable streaming of CC-NEWS WARCs'
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - backfill
  - processing
milestone: m-4
dependencies:
  - TASK-7
  - TASK-25
  - TASK-26
  - TASK-27
  - TASK-29
  - TASK-31
  - TASK-40
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 41000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D3 and D6. `backfill run` streams one WARC at a time and resumes from the ledger. Per record, cheapest checks first: response record; host in article_hosts and path allowed (over 90 % of records stop here); HTTP 200, HTML, robots allows; decode with warcio and the D3 charset order; extract and merge with WARC-Date as the date fallback; pages published more than 30 days before their WARC-Date are `stale_in_crawl`. Bronze is a `warc://` pointer, not a copy. It runs on the live node as a one-off container capped at 1 vCPU, with its own staging prefix and index queue; the indexer drains index-live first.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Ledger leases make the run resumable: an expired `running` lease is claimable again, a file is given up after 5 attempts, and per-file counters (read, matched, staged, filtered, invalid) are filled
- [ ] #2 Records are checked in the D3 order, and records from non-seed hosts are skipped before any parsing
- [ ] #3 WARC fixtures with non-response records, gzip Content-Encoding and windows-1252 / mislabelled ISO-8859-1 pages pass
- [ ] #4 Pages older than 30 days before their WARC-Date are filtered as `stale_in_crawl`
- [ ] #5 Bronze pointers have the form `warc://crawl-data/CC-NEWS/…warc.gz#offset=…&length=…`, and snapshots stage under `path=backfill` and are indexed through index-backfill after index-live
- [ ] #6 Integration test: the same article seen live and in the backfill converges on one row, merged field by field
- [ ] #7 `make backfill DAYS=2` runs prepare then run as a one-off container capped at 1 vCPU
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
