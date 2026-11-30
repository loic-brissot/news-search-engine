---
id: TASK-17
title: Terraform compute, IAM, secrets, alerting and budget
status: In Progress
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
- [x] #1 The security group has no inbound rule; an SSM session to the instance works and SSH is impossible (verified via config/plan; live SSM session verified on deploy in TASK-18/19)
- [x] #2 IMDSv2 is required with hop limit 2, and a container on the node obtains the instance role credentials (verified via config/plan/tftest; live container IMDS verified on deploy in TASK-18/19)
- [x] #3 The instance role can reach only the project buckets, queues, Glue database, ECR repository, project SSM parameters and log groups
- [x] #4 The Postgres password and the UI Basic auth credentials are generated into SSM SecureString parameters
- [x] #5 An ECR repository, CloudWatch log groups with 14-day retention, an SNS topic subscribed by `alert_email` and an EC2 `StatusCheckFailed_System` recover action exist
- [x] #6 An AWS Budget alerts `alert_email` at 50, 80 and 100 % of the $20/week ceiling (AWS Budgets has no weekly period, so the PR states the period and threshold used)
- [x] #7 `make tf-plan` contains no always-on resource outside the section 8 cost model
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->

## Implementation Notes

<!-- SECTION:NOTES:BEGIN -->
- Minimal dedicated VPC (`10.0.0.0/16`), public subnet (`10.0.1.0/24`), IGW, route table, and egress-only `aws_security_group.node` (zero inbound rules; egress TCP 443/80 + VPC DNS 53 + Amazon Time Sync NTP 123). No NAT Gateway, ALB, CloudFront, or VPC endpoints.
- EC2 `t4g.medium` using AL2023 ARM64 SSM AMI, no `key_name`, IMDSv2 required with `http_put_response_hop_limit = 2`, encrypted 40 GB `gp3` root volume, and `user_data` installing/enabling Docker, Docker Compose v2 plugin, AWS CLI v2, SSM agent, and `/opt/nse`.
- Single IAM role (`nse-node-role`) with `AmazonSSMManagedInstanceCore` and scoped inline policy for project S3 buckets, SQS queues + DLQs, Glue `silver` database/tables (+ Athena `primary` workgroup for daily `VACUUM`), ECR pull, SSM `/nse/*` + `kms:Decrypt` (`ViaService = ssm`), CloudWatch Logs `/nse/*`, and `PutMetricData` (`NewsSearchEngine` namespace).
- Secrets generated via `random_password` (`special = false`) into SSM `SecureString` parameters (`/nse/postgres_password`, `/nse/ui_basic_auth_username`, `/nse/ui_basic_auth_password`); parameter names (not values) exported in `outputs.tf`.
- AWS Budget `nse-weekly-cost-ceiling` uses `time_unit = "MONTHLY"` with `limit_amount = "80"` USD (4 weeks x $20/week) and notifies `alert_email` at 50%, 80%, and 100% forecasted spend (plus 100% actual).
- Live SSM session and container IMDS credential retrieval will be verified end-to-end on first deploy in TASK-18/TASK-19.
<!-- SECTION:NOTES:END -->
