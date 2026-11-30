---
id: TASK-15
title: Terraform bootstrap and infrastructure lint guardrails
status: In Progress
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - infra
milestone: m-1
dependencies:
  - TASK-1
documentation:
  - CONTRIBUTING.md
  - docs/architecture.md
priority: high
type: chore
ordinal: 15000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Hard limits (architecture section 1): Terraform, AWS profile `news-search-engine-mfa`, region eu-west-1, every resource tagged `project = news-search-engine`. State lives in an S3 bucket with native locking (Terraform 1.10 or later). CONTRIBUTING requires terraform fmt / validate, tflint, trivy config and `scripts/check_tags.py` in `make lint`, and AWS make targets that fail fast on an expired MFA session.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 `make tf-bootstrap` creates a versioned, encrypted state bucket with S3 native locking
- [x] #2 `infra/envs/dev` sets provider `default_tags` (`project = news-search-engine`) and region eu-west-1; `alert_email` comes from a git-ignored `terraform.tfvars`
- [x] #3 `make lint` runs terraform fmt -check, terraform validate, tflint, trivy config and `scripts/check_tags.py`; an untagged taggable resource makes it fail
- [x] #4 AWS make targets set `AWS_PROFILE=news-search-engine-mfa` and fail fast with a clear message when the MFA session is expired
- [x] #5 `make tf-plan` prints the count of resources added, changed and destroyed
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
