---
id: TASK-52
title: Polish README and documentation for public portfolio release
status: To Do
assignee: []
created_date: '2026-11-30T13:48:00Z'
labels:
  - docs
  - portfolio
milestone: m-5
dependencies:
  - TASK-47
  - TASK-51
documentation:
  - README.md
  - docs/architecture.md
  - docs/decision-log.md
  - docs/architecture-next-steps.md
  - docs/architecture-production.md
priority: high
type: docs
ordinal: 52000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
The repository is intended as a flagship portfolio project for a senior/staff data engineer applying to an agentic web-search startup. Once the public HTTPS endpoint is live, the README needs to immediately demonstrate both the working product (API and Web UI quickstarts) and the underlying data engineering depth (commit-point architecture, immutable identity, Iceberg lakehouse, reconciliation, legal posture, hybrid retrieval, and cost discipline) with real AWS metrics and zero stale references.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 README opens with a crisp positioning statement tailored to agentic news search, a visual end-to-end architecture diagram, and a live public demo quickstart (curl against the CloudFront HTTPS URL with an API key, sample JSON response, and Web UI instructions with a screenshot)
- [ ] #2 README highlights the core data-engineering pillars with concrete pointers into the codebase: immutable article_id across redirects/canonicals, single S3 staging commit point with Postgres intent state machine, filtered/quarantine/DLQ error routing, T1-T4 reconciliation with auto-replay, Iceberg silver lakehouse with resumable watermarks and compaction, and 30-day body TTL/takedown
- [ ] #3 README includes a Measured Results section populated from the live AWS deployment (indexed articles across en/fr/de, search p50/p95 latency, freshness lag, reconciliation status, and weekly AWS cost <= $20/week)
- [ ] #4 README documents the architectural evolution path (Tier 1 built, Tier 2 next steps, Tier 3 production scale) and explicit security boundary (public HTTPS via CloudFront, credential issuance restricted to SSM)
- [ ] #5 Every internal link across README.md, CONTRIBUTING.md, docs/, and CHANGELOG.md resolves cleanly and CHANGELOG.md covers releases through v5.0.0
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
