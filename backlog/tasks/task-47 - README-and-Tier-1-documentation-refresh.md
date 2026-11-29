---
id: TASK-47
title: README and Tier 1 documentation refresh
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - docs
milestone: m-4
dependencies:
  - TASK-41
  - TASK-43
  - TASK-46
documentation:
  - README.md
  - docs/architecture.md
  - docs/brief.md
priority: medium
type: docs
ordinal: 47000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The brief asks to say what was deliberately left out. The README still says "design stage", and the architecture document links `requirements.md` although the brief lives in `docs/brief.md`. Users and agents need a short quickstart for the API and the UI.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The README status describes Tier 1 as built and gives an API quickstart (curl with an API key) and a UI quickstart (`make tunnel`)
- [ ] #2 The README lists what was left out and why, linking the next-steps document
- [ ] #3 Every internal link in README, CONTRIBUTING and `docs/` resolves (including the brief link)
- [ ] #4 `CHANGELOG.md` covers every release up to `v4.0.0`
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
