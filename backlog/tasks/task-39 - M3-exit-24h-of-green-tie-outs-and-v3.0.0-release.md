---
id: TASK-39
title: 'M3 exit: 24h of green tie-outs and v3.0.0 release'
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - milestone-exit
milestone: m-3
dependencies:
  - TASK-30
  - TASK-32
  - TASK-33
  - TASK-34
  - TASK-35
  - TASK-36
  - TASK-38
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 39000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M3 (architecture section 9) is reached: the data-hygiene guarantees hold under real traffic.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 The takedown and lake crash-replay integration tests pass in CI
- [ ] #2 On AWS, tie-outs T1 to T4 report zero divergent keys for 24 consecutive hours (`/v1/stats` output in the PR) *(immediate post-deploy tie-outs T1–T4 verified green with `recon_divergence: false` and `divergent_count: 0`; 24h consecutive wall-clock observation window in progress while M4 proceeds)*
- [x] #3 No alarm is firing, the DLQs are empty and `make smoke` is green
- [x] #4 `docs/runbooks/` covers takedown, DLQ redrive, quarantine replay, lake outage and replay, `serve` rebuild and `ctl` restore
- [ ] #5 `v3.0.0` is tagged and deployed
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
