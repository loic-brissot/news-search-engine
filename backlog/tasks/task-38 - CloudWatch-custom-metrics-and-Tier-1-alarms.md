---
id: TASK-38
title: CloudWatch custom metrics and Tier 1 alarms
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - observability
  - infra
milestone: m-3
dependencies:
  - TASK-17
  - TASK-37
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 38000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Workers publish about 8 low-cardinality custom metrics once per minute with PutMetricData (the Docker awslogs driver does not support Embedded Metric Format), and Tier 1 alarms notify `alert_email` through SNS (D18, section 6). `make smoke` must also check freshness and queue age after every deploy (CONTRIBUTING).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Workers publish at most 10 custom metrics once per minute, including `articles_indexed`, `lake_watermark_lag_hours`, `lake_gap` and `recon_divergence`
- [ ] #2 Alarms exist for: any DLQ not empty for 5 min; live `articles_indexed` = 0 over 30 min; lake watermark lag over 6h or `lake_gap` = 1; `recon_divergence` = 1; API 5xx rate over 5 % over 10 min
- [ ] #3 Each alarm is triggered once in a controlled test and its e-mail is received (evidence in the PR)
- [ ] #4 `make smoke` also checks `/v1/stats` freshness below the SLO and that live queues hold no message older than 15 minutes
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
