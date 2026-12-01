---
id: TASK-54
title: >-
  Diagnose and fix T1 intake reconciliation divergence and add nse-admin replay
  emitted
status: To Do
assignee: []
created_date: '2026-12-01T11:02:00Z'
labels:
  - reconciliation
  - data-quality
  - ops
milestone: m-6
dependencies: []
documentation:
  - docs/architecture.md
  - docs/runbooks/t1-reconciliation-remediation.md
priority: high
type: bug
ordinal: 54000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Investigate the 9–13% hourly T1 intake divergence observed on AWS since 2026-11-30 15:00 UTC (where T2–T4 are green and DLQs are empty). Determine whether keys in ops.emitted_log are misclassified (e.g. deferred fetches, fingerprint skips, or body_too_short paths missing ops.outcome_log) or genuinely dropped before staging, fix the root cause, and add an idempotent `nse-admin replay emitted --hour H` command so T1 remediation no longer requires crafting SQS messages by hand.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Root cause of the 9–13% T1 divergence is documented with evidence from ops.emitted_log / ops.staged_log / ops.outcome_log on AWS
- [ ] #2 Fix eliminates the false divergence or data drop, backed by unit and integration regression tests
- [ ] #3 `nse-admin replay emitted --hour <ISO-hour> [--dry-run] [--json]` rebuilds and enqueues missing ProcessMessage payloads from bronze idempotently while respecting ctl.blocklist
- [ ] #4 docs/runbooks/t1-reconciliation-remediation.md and docs/architecture.md §10 are updated to use `nse-admin replay emitted`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
