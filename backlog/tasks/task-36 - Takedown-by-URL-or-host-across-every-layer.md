---
id: TASK-36
title: Takedown by URL or host across every layer
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - retention
  - compliance
milestone: m-3
dependencies:
  - TASK-10
  - TASK-13
  - TASK-28
  - TASK-29
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 36000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
GDPR and publisher requests need a takedown path (D4, section 4.4). The URL or host goes into `ctl.blocklist`, which every writer checks, including replays from bronze, staging, quarantine or silver (filtered as `blocked`). Tombstones remove rows from Postgres and every silver table; S3 prefixes are deleted (bronze and quarantine by host, staging snapshots by article_id over the 7-day window); tombstones carry no content and are kept; daily VACUUM makes the Iceberg deletion physical within ~48h.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `nse-admin takedown --url U` and `--host H` add the entry to `ctl.blocklist` and stage tombstones
- [ ] #2 Integration test: an article taken down by host disappears from Postgres, Iceberg, bronze, staging and quarantine
- [ ] #3 Integration test: replaying the bronze object of a taken-down article is filtered as `blocked`
- [ ] #4 Every writer (feed-poller, article-fetcher, processor, backfill) checks the blocklist
- [ ] #5 The takedown procedure is documented in `docs/runbooks/`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
