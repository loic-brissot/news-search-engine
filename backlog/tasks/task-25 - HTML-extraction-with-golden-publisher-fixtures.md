---
id: TASK-25
title: HTML extraction with golden publisher fixtures
status: In Progress
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - processing
  - quality
milestone: m-2
dependencies:
  - TASK-3
  - TASK-20
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 25000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Pipeline stage 2 (D8) and extraction quality (section 5.2). trafilatura, meta tags and JSON-LD provide body, dates, rel=canonical, description and title. Charset order (D3, shared with the backfill): HTTP charset, then meta charset, then charset-normalizer, with ISO-8859-1 decoded as windows-1252. The body is never a summary source (D4). Golden fixtures per publisher template catch template changes in CI.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Extraction returns title, body, published_at with its source (jsonld or html_meta), updated_at, rel=canonical and the meta / og description
- [x] #2 Decoding follows the D3 charset order, and a mislabelled ISO-8859-1 page decodes as windows-1252 (fixture)
- [x] #3 `tests/fixtures/extraction/<source_id>/` holds golden fixtures (HTML plus expected title, date, language and body prefix / length) for at least 10 publishers covering en, fr and de, and CI fails on a regression
- [x] #4 A body under 200 characters is reported as `body_too_short`, not as an error
- [x] #5 An empty extraction and an encoding failure produce their invalid reason codes
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
