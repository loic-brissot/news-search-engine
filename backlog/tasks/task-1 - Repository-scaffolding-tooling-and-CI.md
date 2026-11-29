---
id: TASK-1
title: Repository scaffolding, tooling and CI
status: To Do
assignee: []
created_date: '2026-11-29T10:42:00Z'
labels:
  - tooling
  - ci
milestone: m-0
dependencies: []
documentation:
  - CONTRIBUTING.md
  - README.md
priority: high
type: chore
ordinal: 1000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Only documentation exists today. Every later task relies on the commands CONTRIBUTING.md promises (make setup, make lint, make test, make test-contracts, make test-integration, make check) and on CI running test levels 1 to 4 on every PR. Python 3.13 managed with uv; the package is `nse` under `src/nse/`, laid out as in the README project structure.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `make setup` on a fresh clone installs dependencies with uv (Python 3.13 pinned in `.python-version`) and installs the pre-commit hooks
- [ ] #2 `make lint` runs ruff check, ruff format --check and mypy (strict on `src/nse/contracts/`) and fails on a deliberate violation
- [ ] #3 `make test` runs `pytest tests/unit` with network disabled (pytest-socket); a unit test that opens a socket fails
- [ ] #4 `make check` chains lint, test and test-contracts
- [ ] #5 GitHub Actions runs lint, unit, contract and integration tests on every PR to main and blocks the merge on failure
- [ ] #6 The version lives in `pyproject.toml` and a `CHANGELOG.md` exists
- [ ] #7 The directory layout matches the README project structure (docs, infra, deploy, seeds, src/nse, tests, backlog)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
