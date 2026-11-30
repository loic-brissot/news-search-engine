---
id: TASK-51
title: External user sharing workflow, UI credential rotation and public smoke checks
status: To Do
assignee: []
created_date: '2026-11-30T13:48:00Z'
labels:
  - ops
  - security
  - docs
milestone: m-5
dependencies:
  - TASK-49
  - TASK-50
documentation:
  - docs/runbooks/deploy-and-rollback.md
  - docs/architecture.md
priority: medium
type: feature
ordinal: 51000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
With CloudFront live, the operator needs a clean, repeatable workflow to onboard and offboard external users (API keys and/or UI Basic-auth credentials) exclusively over SSM/tunnel without any public self-service or credential-creation surface, and to verify the public HTTPS endpoint on every deploy.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Operator can issue, list, and revoke per-user API keys strictly via make admin (SSM) and rotate the SSM UI Basic-auth password (e.g. make rotate-ui-credentials or documented SSM command + compose restart) without redeploying Terraform or opening public endpoints
- [ ] #2 make smoke verifies the public CloudFront HTTPS endpoint: /healthz returns 200, /v1/search requires Bearer auth and returns results, the Basic-auth UI answers over HTTPS, and direct origin requests without X-Origin-Verify fail
- [ ] #3 docs/runbooks/public-sharing.md documents how to issue/revoke API keys for external evaluators, share UI Basic-auth credentials safely, rotate secrets after sharing, and verify that credential management requires AWS MFA + SSM
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
