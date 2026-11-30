---
id: TASK-50
title: Origin verification, per-key rate limiting and credential boundary hardening
status: To Do
assignee: []
created_date: '2026-11-30T13:48:00Z'
labels:
  - api
  - security
milestone: m-5
dependencies:
  - TASK-49
  - TASK-46
documentation:
  - docs/architecture-next-steps.md
  - docs/architecture.md
  - CONTRIBUTING.md
priority: high
type: feature
ordinal: 50000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Exposing the FastAPI service behind CloudFront means the node must reject requests that bypass CloudFront, protect the single t4g.medium instance from burst or abusive external traffic, and guarantee that credential creation and revocation remain strictly unreachable over HTTP. External users should only be able to query /v1/* and the Basic-auth UI, while API key creation/revocation and UI credential management stay exclusively on the SSM/tunnel-only admin path.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 When NSE_ORIGIN_VERIFY_SECRET is configured, the API rejects any request missing a matching X-Origin-Verify header (compared in constant time) with HTTP 403, while local dev without the env var continues to work
- [ ] #2 scripts/deploy.py and deploy/compose.yaml wire /nse/origin_verify_secret from SSM Parameter Store into the api container without echoing secret values and bind the API origin port only as required for CloudFront
- [ ] #3 Per-API-key (and per-client-IP fallback for Basic-auth UI and /healthz) in-process token-bucket rate limiting returns HTTP 429 with Retry-After when exceeded, with zero retention of raw query text or full tokens in logs
- [ ] #4 No HTTP route exists to create, list, or revoke API keys or UI credentials; unit and integration tests verify 403 on bad origin headers, 429 on rate-limit bursts, and that credential management remains exclusive to nse-admin via make admin/SSM
- [ ] #5 Existing auth behavior holds over the public path: /v1/search and /v1/articles/{id} require Bearer API keys, /v1/stats requires a Bearer API key, and UI routes require constant-time Basic auth
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
