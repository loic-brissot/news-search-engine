---
id: m-6
title: "M6 Production hardening + Relevance eval"
---

## Description

**Specific**: Close the 9–13% hourly T1 intake reconciliation divergence (and add one-command emitted replay), build a labelled live relevance evaluation suite (~50 agent queries × 3 languages), encrypt the CloudFront-to-EC2 origin hop, and extend documentation link checks to CHANGELOG.md.
**Measurable (exit criterion)**: T1–T4 tie-outs stay green for 24 consecutive hours on AWS; live relevance baseline (nDCG@10, recall@50) is recorded across en/fr/de; CloudFront-to-origin traffic is encrypted end-to-end with direct HTTP blocked; `make check`, `make smoke`, `make tf-plan`, and `make cost` (≤ $20/week) are green.
**Achievable**: Focused fixes on existing reconciliation, ranking evaluation, Terraform CloudFront/origin config, and unit tests within the $20/week budget.
**Relevant**: Addresses the top post-M5 gaps identified in live AWS telemetry and architectural review for an agentic web-search product.
**Time-bound**: After M5 (`v5.0.0`). Release `v6.0.0`.

Source: docs/architecture.md#102-next-fixes-in-order, docs/architecture-next-steps.md#d12-retrieval-and-ranking, #d17-ui-and-access.
