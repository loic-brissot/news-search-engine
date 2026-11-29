---
id: TASK-11
title: nse-admin CLI and API key management
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - api
  - admin
  - security
milestone: m-0
dependencies:
  - TASK-2
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 11000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Each user has one unlimited Bearer API key, stored as a SHA-256 hash in `ctl.api_keys` with owner, revoked_at and last_used_at (D16). Keys live in `ctl`, not `serve`, so rebuilding the index can never destroy them (invariant 5, D11). `nse-admin` is also the entry point later used for takedown, lake replay, DLQ redrive and rebuilds.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `nse-admin apikey create --owner X` prints the key once and stores only its SHA-256 hash
- [ ] #2 After `nse-admin apikey revoke`, the key fails authentication immediately
- [ ] #3 `last_used_at` is updated on successful use
- [ ] #4 Key verification is constant-time
- [ ] #5 Dropping and recreating the `serve` schema leaves `ctl.api_keys` intact (integration test)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
