---
id: TASK-2
title: Local stack with Postgres, moto and a local Iceberg catalog
status: To Do
assignee: []
created_date: '2026-11-29T10:42:00Z'
labels:
  - tooling
  - local-stack
milestone: m-0
dependencies:
  - TASK-1
documentation:
  - CONTRIBUTING.md
  - docs/architecture.md
priority: high
type: chore
ordinal: 2000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Integration tests and local development must run without AWS. CONTRIBUTING promises `make up` (Postgres 16 + pgvector, a moto server for S3 and SQS including S3 event notifications to SQS, and a local Iceberg SQL catalog on the filesystem) and `make dev` (all Compose services from one image). Postgres schema changes are numbered SQL migrations applied at deploy (architecture section 4.5); the three schemas are ctl, serve and ops (D11).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `make up` starts Postgres 16 with the `pgvector` and `unaccent` extensions, a moto server and a filesystem Iceberg SQL catalog, all reporting healthy
- [ ] #2 An integration test PUTs an object under a staging prefix in moto S3 and receives the S3 event notification in the matching SQS queue
- [ ] #3 Numbered SQL migrations create the `ctl`, `serve` and `ops` schemas; applying them twice is a no-op
- [ ] #4 One container image serves every service role, and `make dev` starts the services that exist so far against the local stack
- [ ] #5 `make test-integration` provides fixtures for Postgres, S3, SQS and the Iceberg catalog that reset state between tests
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
