---
id: TASK-56
title: Encrypt CloudFront-to-EC2 origin hop (VPC origin or origin TLS)
status: To Do
assignee: []
created_date: '2026-12-01T11:02:00Z'
labels:
  - security
  - infra
  - terraform
milestone: m-6
dependencies: []
documentation:
  - docs/architecture.md
  - docs/architecture-next-steps.md
  - docs/runbooks/public-sharing.md
priority: high
type: enhancement
ordinal: 56000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Eliminate plaintext HTTP between Amazon CloudFront and the EC2 origin so Bearer API keys and UI Basic auth credentials are encrypted end-to-end. Evaluate and implement the lowest-cost option that fits the $20/week budget (CloudFront VPC origin or origin TLS with a valid certificate), keeping direct public origin access blocked and X-Origin-Verify enforced.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 CloudFront communicates with the origin over TLS or a private CloudFront VPC origin (zero plaintext credential transit over public internet)
- [ ] #2 Direct HTTP/HTTPS requests to the EC2 origin bypassing CloudFront remain blocked at security-group and application layers
- [ ] #3 Terraform plan/apply is clean, passes tflint/trivy/check_tags, and keeps projected weekly AWS cost <= $20/week
- [ ] #4 make smoke verifies encrypted end-to-end public access and docs/architecture.md D17/§7/§10 plus docs/runbooks/public-sharing.md are updated
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
