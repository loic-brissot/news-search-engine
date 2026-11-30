---
id: TASK-49
title: Terraform CloudFront HTTPS distribution and origin-locked ingress
status: To Do
assignee: []
created_date: '2026-11-30T13:48:00Z'
labels:
  - infra
  - security
milestone: m-5
dependencies:
  - TASK-48
documentation:
  - docs/architecture-next-steps.md
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 49000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Tier 1 deliberately avoided public ingress, restricting access to SSM port forwarding (make tunnel). To let external reviewers and AI agents query the search engine or open the UI without AWS IAM credentials, we need a public HTTPS entry point that keeps the EC2 node shielded from direct internet traffic and stays within the $20/week budget.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 CloudFront distribution serves HTTPS on *.cloudfront.net forwarding /v1/*, /healthz, and / (UI) to the EC2 origin with caching disabled for dynamic responses and Authorization/query-string forwarding enabled
- [ ] #2 EC2 security group allows inbound origin traffic strictly from the AWS CloudFront origin-facing managed prefix list and never from 0.0.0.0/0, while SSH remains disabled
- [ ] #3 Terraform generates a secret origin-verification token in SSM Parameter Store (/nse/origin_verify_secret) and CloudFront injects it as a custom origin header on every origin request
- [ ] #4 Terraform outputs expose cloudfront_domain_name and public_base_url, and make public-url prints the live HTTPS endpoint
- [ ] #5 make lint (including tflint, trivy, and tag check) and make tf-plan pass, and incremental AWS cost remains within the $20/week ceiling
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
