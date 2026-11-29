---
id: TASK-26
title: Language identification with fallback rules
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - processing
  - quality
milestone: m-2
dependencies:
  - TASK-3
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 26000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Pipeline stage 3 (D8, section 5.2). fastText lid.176.ftz (about 1 MB, 176 languages) so unsupported languages are detected rather than forced into en, fr or de. Runs on title + summary, or on the body when one exists. Only en, fr and de are indexed. Disagreement between declared and detected language feeds the per-publisher quality counters.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 Confidence 0.80 or more gives the detected language with `lang_source = detected`
- [ ] #2 Lower confidence with a declared language (feed language, html lang, og:locale) gives the declared language with `lang_source = declared`
- [ ] #3 Text under 20 characters without a declaration gives the seed publisher language with `lang_source = seed`
- [ ] #4 When declared and detected disagree with confidence 0.80 or more, detected wins and `lang_disagreement` is counted for the publisher
- [ ] #5 Languages other than en, fr and de are filtered with a counted reason
- [ ] #6 Each rule has a unit test and the model ships inside the image
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
