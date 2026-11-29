---
id: TASK-32
title: Hourly tie-outs T1 to T4 with automatic serving replay
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - reconciliation
  - observability
milestone: m-3
dependencies:
  - TASK-31
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 32000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Tie-outs (section 5.1): T1 intake, T2 serving, T3 lake, T4 Phase 2. Each key is terminal (explained), in-flight (a mechanism is still working on it: deferral, intended intent, DLQ awaiting redrive, sweeper deadline) or divergent. Hour H is reported at H+2h, but a key raises divergence only once older than 6h (longer than the ~3h deferral chain plus slack). Divergence beyond max(5 records, 0.5 %) of the hour sets `recon_divergence`. T2 is remediated automatically by replaying the hour staging keys into the index queue.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Every key of an hour is classified terminal, in-flight or divergent following the section 5.1 tables, and in-flight keys never count as divergent
- [ ] #2 Only keys older than 6h can be divergent, and `recon_divergence` is set when divergent keys exceed max(5, 0.5 % of the hour keys)
- [ ] #3 Integration test: an indexer that drops one snapshot makes T2 diverge, and the automatic replay closes the gap
- [ ] #4 Results for the last 24 hours, with in-flight counts, are stored for `/v1/stats`
- [ ] #5 The T1 remediation (inspect DLQ and quarantine, replay from the bronze feed snapshot) is documented in `docs/runbooks/`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
