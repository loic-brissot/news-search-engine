---
id: TASK-13
title: 'Lake committer: hourly Iceberg commits with per-table watermarks'
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - lake
  - data
milestone: m-0
dependencies:
  - TASK-2
  - TASK-3
  - TASK-7
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 13000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Invariant 4 and D10. pyiceberg (copy-on-write) with the lake committer as the single writer, on the local SQL catalog in dev and Glue on AWS. Each hour: input from `ops.staged_log` rows in state `written`, latest version per article_id, commits to url_aliases, then article_bodies, then articles, each storing `nse.staging_watermark` in its own snapshot. Upserts are `overwrite(published_day = d AND article_id IN (…))` per day group; append-only tables anti-join on their key. The service also hosts the staging-intent sweeper. An hour older than the staging lifecycle cannot be told apart from an empty hour, so it must raise `lake_gap` rather than be skipped.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Silver tables are created from the contracts in the configured catalog (local SQL catalog or Glue)
- [ ] #2 Only closed hours are committed, only from `written` rows, and an hour is not advanced while it still has unresolved `intended` rows
- [ ] #3 Each table snapshot carries `nse.staging_watermark`; a restart resumes from each table watermark
- [ ] #4 Committing the same hour twice creates no duplicate in any table (integration test)
- [ ] #5 Several versions of one article in the same hour land as one row with the highest version
- [ ] #6 A tombstone deletes the article rows from every silver table
- [ ] #7 An hour older than the staging retention cutoff raises `lake_gap` instead of advancing
- [ ] #8 The staging-intent sweeper runs every minute inside this service
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
