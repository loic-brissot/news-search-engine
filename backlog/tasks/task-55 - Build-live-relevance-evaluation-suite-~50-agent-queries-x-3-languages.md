---
id: TASK-55
title: Build live relevance evaluation suite (~50 agent queries x 3 languages)
status: To Do
assignee: []
created_date: '2026-12-01T11:02:00Z'
labels:
  - ranking
  - evaluation
  - search
milestone: m-6
dependencies: []
documentation:
  - docs/architecture.md
  - docs/architecture-next-steps.md
priority: high
type: feature
ordinal: 55000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Add a labelled live-corpus relevance evaluation harness covering ~50 agent-style queries per language (en, fr, de — entity lookups, recent-event queries, and cross-lingual queries) so retrieval and ranking changes are measured on real news rather than only the 53-article synthetic fixture.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Evaluation dataset contains ~50 labelled agent-style queries per language (en, fr, de) with graded relevance judgements
- [ ] #2 CLI/Make target computes and reports nDCG@10 and recall@50 overall, per language, and segmented by content_quality (with vs without body text)
- [ ] #3 Baseline metrics against the live corpus are recorded under docs/evidence/ and referenced from docs/architecture.md §10
- [ ] #4 Evaluation script is covered by unit tests on metric calculation and fixture parsing
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
