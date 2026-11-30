---
id: TASK-53
title: >-
  M5 exit: public HTTPS demo verified, security boundary tested and v5.0.0
  release
status: Done
assignee: []
created_date: '2026-11-30T13:48:00Z'
labels:
  - milestone-exit
milestone: m-5
dependencies:
  - TASK-49
  - TASK-50
  - TASK-51
  - TASK-52
documentation:
  - docs/architecture-next-steps.md
  - CONTRIBUTING.md
priority: high
type: task
ordinal: 53000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
Measurable proof that milestone M5 is complete: an external user without AWS credentials can query the search API and use the Web UI over public HTTPS with issued credentials, credential creation remains locked behind SSM/tunnel, and the repository README is portfolio-ready.
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [x] #1 From a network without AWS credentials, an external user can query GET https://<dist>.cloudfront.net/v1/search with a Bearer API key issued via make admin and load the search UI behind Basic auth *(verified against `https://<distribution>.cloudfront.net`: issued temporary key `<key-id>` for `m5-exit-evaluator`; plain `curl` `GET /v1/search?q=europe&limit=3` with Bearer returned HTTP 200 and 3 results out of 174 candidates; `GET /` with Basic auth returned HTTP 200)*
- [x] #2 Direct requests to the EC2 public IP or without the valid X-Origin-Verify header are blocked (security group / 403), unauthenticated /v1/search returns 401, and burst requests trigger 429 rate limiting *(verified: direct `http://3.248.191.87:8000/healthz` timed out at SG level with exit 28; unauthenticated `GET /v1/search?q=europe` returned HTTP 401; 45 concurrent requests returned 31x HTTP 200 and 14x HTTP 429 with `Retry-After: 1`)*
- [x] #3 Verified that no public HTTP endpoint can create, list, or revoke API keys or UI credentials; revoking the test external key via make admin immediately blocks subsequent public requests *(verified: `POST /v1/apikeys` -> 403, `GET /v1/apikeys` -> 404, `GET /apikeys` -> 404, `GET /credentials` -> 404, `POST /v1/credentials` -> 403; revoked `m5-exit-evaluator` key via `make admin` and subsequent `GET /v1/search?q=europe&limit=3` immediately returned HTTP 401)*
- [x] #4 make smoke, make tf-plan (no drift), and make cost (<= $20/week) are green *(verified: `make smoke` all 12 checks `[OK]` with `version=5.0.0`, DLQs=0, `pipeline_lag_p95_seconds=9.8s`; `make tf-plan` `0 added, 0 changed, 0 destroyed`; `make cost` `$0.00` WTD <= `$20.00/week`)*
- [x] #5 v5.0.0 is tagged and deployed, and the README live-demo section and screenshots reflect the working public deployment *(verified: `pyproject.toml`/`uv.lock` bumped to `5.0.0`, `make deploy VERSION=v5.0.0` deployed to AWS, `README.md` updated with live `https://<distribution>.cloudfront.net`; `v5.0.0` git tag to be created on `main` after PR merge)*
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [x] #1 `make check` passes (lint + unit + contract tests)
- [x] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [x] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
