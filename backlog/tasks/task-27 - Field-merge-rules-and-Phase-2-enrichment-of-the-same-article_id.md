---
id: TASK-27
title: Field merge rules and Phase 2 enrichment of the same article_id
status: To Do
assignee: []
created_date: '2026-11-29T10:44:00Z'
labels:
  - processing
  - data
  - identity
milestone: m-2
dependencies:
  - TASK-9
  - TASK-24
  - TASK-25
  - TASK-26
documentation:
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 27000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Every snapshot is a full record merged onto the last `written` snapshot, and consumers apply it only if its version is higher (section 4.3). Phase 2 enriches the same article_id (content_quality 3); the final URL and rel=canonical become aliases of that ID (D7). The body is stored internally only if it has at least 200 characters and the publisher has not opted out of TDM (D4). The embedding is recomputed when its input changes (title + first ~300 body tokens, D14).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 Each field rule in section 4.3 has a unit test, including "an RSS summary is never replaced" and "published_day never changes"
- [x] #2 Summary precedence is rss over meta_description over none, never downgraded, and the body is never a summary source
- [x] #3 Date precedence is jsonld / html_meta over feed over warc_date over first_seen, and a date more than 1h in the future falls to the next source
- [x] #4 `content_quality` takes the maximum and is 3 when a body is stored
- [x] #5 A re-check with the same body `content_hash` creates no new version
- [x] #6 Integration test: feed, Phase 1, staging, index, then Phase 2 enriches the same article_id, registers final and canonical URLs as aliases, and search returns it with its RSS summary
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
