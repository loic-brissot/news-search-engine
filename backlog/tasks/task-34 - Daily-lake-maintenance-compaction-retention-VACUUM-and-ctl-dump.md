---
id: TASK-34
title: 'Daily lake maintenance: compaction, retention, VACUUM and ctl dump'
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - lake
  - retention
milestone: m-3
dependencies:
  - TASK-13
  - TASK-17
documentation:
  - docs/architecture.md
priority: medium
type: feature
ordinal: 34000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Daily at 03:05 after the hourly commit (D10): compact yesterday partition into one file; partition-aligned retention deletes (articles and url_aliases 90 days; article_bodies, fetch_log and rejections 30 days); one Athena VACUUM per table (snapshots older than 24h, keep 3), which is what makes a takedown physical within ~48h since time travel is disabled; lake health metrics; `pg_dump -n ctl` to S3, kept 7 days (section 4.4). Small files and metadata growth are a structural risk (section 6).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 After the job, yesterday partition of each silver table has one data file
- [ ] #2 Partitions past their retention are deleted (integration test on the local catalog)
- [ ] #3 After VACUUM each table keeps at most 3 snapshots plus any younger than 24h
- [ ] #4 Watermark lag, files per closed partition and snapshot count are recorded in `ops`
- [ ] #5 A `ctl` dump lands in S3 daily and dumps older than 7 days expire
- [ ] #6 Any AWS resource the job needs (for example an Athena workgroup) is in Terraform and tagged
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
