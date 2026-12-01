---
id: TASK-57
title: Extend documentation link tests to cover CHANGELOG.md and clean stray docs
status: To Do
assignee: []
created_date: '2026-12-01T11:02:00Z'
labels:
  - docs
  - ci
  - testing
milestone: m-6
dependencies: []
documentation:
  - tests/unit/test_docs_links.py
  - CHANGELOG.md
priority: low
type: chore
ordinal: 57000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Include CHANGELOG.md in tests/unit/test_docs_links.py so broken internal links or heading anchors in release notes fail CI alongside README.md, CONTRIBUTING.md, and docs/*.md. Remove any stray duplicate files in docs/ (such as untracked docs/2026-12-01 stats.json) and verify all internal links resolve.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 tests/unit/test_docs_links.py scans CHANGELOG.md in addition to README.md, CONTRIBUTING.md, and docs/**/*.md
- [ ] #2 No duplicate or stray stats files exist outside docs/evidence/
- [ ] #3 make check passes with zero broken markdown links or anchors
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
