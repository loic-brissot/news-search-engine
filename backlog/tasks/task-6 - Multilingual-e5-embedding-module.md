---
id: TASK-6
title: Multilingual e5 embedding module
status: To Do
assignee: []
created_date: '2026-11-29T10:42:00Z'
labels:
  - embeddings
milestone: m-0
dependencies:
  - TASK-1
documentation:
  - docs/architecture.md
priority: high
type: feature
ordinal: 6000
---

## Description

<!-- SECTION:DESCRIPTION:BEGIN -->
D14: intfloat/multilingual-e5-small (384 dimensions, MIT) as ONNX int8 with onnxruntime, used by the processor, the backfill and the API, with no per-call cost. Every row stores `embedding_model` (name + revision) and `embedding_input`. `make setup` downloads and exports the model (CONTRIBUTING).
<!-- SECTION:DESCRIPTION:END -->

## Acceptance Criteria
<!-- AC:BEGIN -->
- [ ] #1 `make setup` downloads and exports the int8 ONNX model; a rerun is a no-op
- [ ] #2 Passages are embedded with the `passage:` prefix and queries with the `query:` prefix; vectors are 384-d and L2-normalized
- [ ] #3 The module exposes the model name + revision used as `embedding_model`
- [ ] #4 Offline unit test: a French sentence and its English translation are closer to each other than to an unrelated sentence
- [ ] #5 Single-query embedding latency is measured and reported in the PR (target 20 to 40 ms)
<!-- AC:END -->

## Definition of Done
<!-- DOD:BEGIN -->
- [ ] #1 `make check` passes (lint + unit + contract tests)
- [ ] #2 Every CONTRIBUTING suite that applies to the change passes and its output is in the PR (`make test-integration` / `make test-ranking` / `make tf-plan`)
- [ ] #3 PR from a typed branch (feat/ fix/ data/ infra/ refactor/ chore/ docs/) references the task ID and is squash-merged into main
- [ ] #4 Docs and runbooks affected by the change are updated in the same PR
<!-- DOD:END -->
