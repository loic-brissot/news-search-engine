---
id: TASK-3
title: Pydantic data contracts with generated schemas and drift checks
status: To Do
assignee: []
created_date: '2026-11-29T10:42:00Z'
labels:
  - contracts
  - data
milestone: m-0
dependencies:
  - TASK-1
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 3000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The Pydantic models in `src/nse/contracts/` are the single source of truth: the staged JSON Schema, the Iceberg schemas and the expected Postgres columns are generated from them and drift-checked in CI (architecture section 4). Without this, processor, indexer, lake committer and backfill drift apart. Schema changes must be additive and nullable; breaking changes need a new table version and a replay (section 4.5).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Contracts cover the staged snapshot (upsert, and tombstone `op = delete` with `superseded_by`), the process, article-fetch and index messages, and every rejection reason code listed in D8
- [ ] #2 The section 4.1 example snapshot validates; a snapshot whose `embedding` is not exactly 384 floats is rejected
- [ ] #3 Generated JSON Schema, Iceberg schemas (articles, article_bodies, url_aliases, fetch_log, rejections) and expected Postgres columns are committed under `schemas/`
- [ ] #4 `make test-contracts` fails when a model changes without regenerating the artefacts
- [ ] #5 `make test-contracts` fails on a non-additive change (removed or renamed field, nullable field made required) compared with the last released snapshot
- [ ] #6 mypy strict passes on `src/nse/contracts/`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
