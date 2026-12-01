---
id: TASK-58
title: >-
  M6 exit: T1 green for 24h, live relevance baseline recorded, encrypted origin
  verified, and v6.0.0 release
status: To Do
assignee: []
created_date: '2026-12-01T11:02:00Z'
labels:
  - milestone-exit
milestone: m-6
dependencies:
  - TASK-54
  - TASK-55
  - TASK-56
  - TASK-57
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 58000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M6 is complete: T1–T4 reconciliation tie-outs stay green for 24 consecutive hours on AWS, live relevance evaluation baseline (nDCG@10 and recall@50 across en/fr/de) is recorded, CloudFront-to-origin traffic is encrypted end-to-end, documentation link checks cover CHANGELOG.md, and v6.0.0 is tagged and deployed.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 T1–T4 reconciliation tie-outs report zero unresolved divergence for 24 consecutive hours on AWS and DLQs are empty
- [ ] #2 Live relevance evaluation baseline (nDCG@10, recall@50 across en/fr/de) is committed under docs/evidence/ and summarized in README.md and docs/architecture.md
- [ ] #3 CloudFront-to-EC2 origin hop is encrypted end-to-end and direct origin access remains blocked
- [ ] #4 make check, make smoke, make tf-plan (no drift), and make cost (<= $20/week) are green
- [ ] #5 v6.0.0 is bumped, tagged on main, deployed with make deploy VERSION=v6.0.0, and reflected in CHANGELOG.md
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
