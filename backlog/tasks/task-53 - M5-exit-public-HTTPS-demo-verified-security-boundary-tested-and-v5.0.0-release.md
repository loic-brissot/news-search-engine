---
id: TASK-53
title: >-
  M5 exit: public HTTPS demo verified, security boundary tested and v5.0.0
  release
status: To Do
assignee: []
created_date: '2026-11-30T13:48:00Z'
labels:
  - milestone-exit
milestone: m-5
dependencies:
  - TASK-49
  - TASK-50
  - TASK-51
  - TASK-52
documentation:
  - docs/architecture-next-steps.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 53000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M5 is complete: an external user without AWS credentials can query the search API and use the Web UI over public HTTPS with issued credentials, credential creation remains locked behind SSM/tunnel, and the repository README is portfolio-ready.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 From a network without AWS credentials, an external user can query GET https://<dist>.cloudfront.net/v1/search with a Bearer API key issued via make admin and load the search UI behind Basic auth
- [ ] #2 Direct requests to the EC2 public IP or without the valid X-Origin-Verify header are blocked (security group / 403), unauthenticated /v1/search returns 401, and burst requests trigger 429 rate limiting
- [ ] #3 Verified that no public HTTP endpoint can create, list, or revoke API keys or UI credentials; revoking the test external key via make admin immediately blocks subsequent public requests
- [ ] #4 make smoke, make tf-plan (no drift), and make cost (<= $20/week) are green
- [ ] #5 v5.0.0 is tagged and deployed, and the README live-demo section and screenshots reflect the working public deployment
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
