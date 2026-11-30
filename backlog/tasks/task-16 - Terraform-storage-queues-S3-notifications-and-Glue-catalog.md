---
id: TASK-16
title: Terraform storage, queues, S3 notifications and Glue catalog
status: In Progress
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - infra
  - data
  - retention
milestone: m-1
dependencies:
  - TASK-15
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 16000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
S3, SQS and Glue are the real managed services (D6). Retention (section 4.4): bronze 30 days, staging 7 days through the variable `staging_retention_days` (raised during an incident; must stay above the 72h tolerated lake outage, section 6), quarantine 30 days. Failed messages reach a DLQ after 5 receives and are kept 14 days (D8). Staging S3 events feed index-live and index-backfill by prefix (D6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Every bucket has S3 Block Public Access and SSE-S3
- [x] #2 Lifecycle rules expire bronze after 30 days, staging after `staging_retention_days` (default 7) and quarantine after 30 days
- [x] #3 Validation rejects a `staging_retention_days` value of 3 or less
- [x] #4 Queues process, article-fetch, index-live and index-backfill each have a DLQ with maxReceiveCount 5 and 14-day retention
- [x] #5 Objects under `staging/v1/path=live/` notify index-live and objects under `staging/v1/path=backfill/` notify index-backfill
- [x] #6 A Glue database for the silver tables exists
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
