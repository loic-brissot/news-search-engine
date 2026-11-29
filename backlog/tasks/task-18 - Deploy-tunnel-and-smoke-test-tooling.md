---
id: TASK-18
title: Deploy, tunnel and smoke-test tooling
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - infra
  - deploy
milestone: m-1
dependencies:
  - TASK-14
  - TASK-17
documentation:
  - CONTRIBUTING.md
  - docs/architecture.md
priority: high
type: chore
ordinal: 18000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Deployments are manual from a laptop with the MFA profile; CI holds no AWS credentials (CONTRIBUTING). Each Compose service has its own restart policy and CPU / memory limits (D6) and logs to CloudWatch. Tier 1 has no public ingress, so operators and agents reach the API with SSM port forwarding (D17). `make smoke` is required after every deploy and later milestones extend it.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `make deploy [VERSION=…]` builds the arm64 image tagged with git SHA and version, pushes it to ECR, applies Terraform, pulls and restarts Compose and runs migrations through SSM, then runs `make smoke`
- [ ] #2 `deploy/compose.yaml` gives every service a restart policy, CPU and memory limits and the awslogs log driver
- [ ] #3 `make tunnel` forwards the node API to `localhost:8000`
- [ ] #4 `make logs SERVICE=…`, `make cost` and `make destroy` (which keeps the state bucket) behave as documented in CONTRIBUTING
- [ ] #5 `make smoke` checks `/healthz`, an authenticated `/v1/search`, every Compose service healthy and empty DLQs, and exits non-zero on any failure
- [ ] #6 `make deploy VERSION=<previous tag>` rolls back successfully
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
