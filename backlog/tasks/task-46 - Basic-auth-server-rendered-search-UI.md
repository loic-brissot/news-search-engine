---
id: TASK-46
title: Basic-auth server-rendered search UI
status: To Do
assignee: []
created_date: '2026-11-29T10:45:00Z'
labels:
  - ui
  - security
milestone: m-4
dependencies:
  - TASK-17
  - TASK-43
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: medium
type: feature
ordinal: 46000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D17: a server-rendered search page (Jinja + HTMX) in the API container for human users, behind HTTP Basic auth with credentials from SSM Parameter Store compared in constant time. Tier 1 has no public ingress, so it is reached through `make tunnel`. The page shows the same legally returnable fields as the API (D4).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 The page offers a query box and lang, source and date filters, and lists title (linked), source, date, language, summary and duplicates
- [ ] #2 Every UI route requires Basic auth, compared in constant time with the SSM credentials
- [ ] #3 `make ui-credentials` prints the credentials stored in SSM
- [ ] #4 `make smoke` checks that the UI answers behind Basic auth
- [ ] #5 Screenshots are attached to the PR
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
