---
id: TASK-17
title: Terraform compute, IAM, secrets, alerting and budget
status: To Do
assignee: []
created_date: '2026-11-29T10:43:00Z'
labels:
  - infra
  - security
  - cost
milestone: m-1
dependencies:
  - TASK-15
  - TASK-16
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 17000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Security baseline (section 7), runtime (D6) and cost model (section 8). One EC2 t4g.medium with no inbound port and no SSH, reachable only through SSM; IMDSv2 with hop limit 2 so containers can use the instance role; encrypted 40 GB gp3; one instance role scoped to the project resources; secrets in SSM SecureString; EC2 auto-recovery; SNS e-mail alerts; a budget on the $20/week ceiling. Weekly cost estimate is about $10 to $12; NAT gateway, ALB and CloudFront are avoided on purpose.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The security group has no inbound rule; an SSM session to the instance works and SSH is impossible
- [ ] #2 IMDSv2 is required with hop limit 2, and a container on the node obtains the instance role credentials
- [ ] #3 The instance role can reach only the project buckets, queues, Glue database, ECR repository, project SSM parameters and log groups
- [ ] #4 The Postgres password and the UI Basic auth credentials are generated into SSM SecureString parameters
- [ ] #5 An ECR repository, CloudWatch log groups with 14-day retention, an SNS topic subscribed by `alert_email` and an EC2 `StatusCheckFailed_System` recover action exist
- [ ] #6 An AWS Budget alerts `alert_email` at 50, 80 and 100 % of the $20/week ceiling (AWS Budgets has no weekly period, so the PR states the period and threshold used)
- [ ] #7 `make tf-plan` contains no always-on resource outside the section 8 cost model
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
