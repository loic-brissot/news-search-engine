---
id: m-4
title: "M4 Backfill + UI"
---

## Description

**Specific**: 1–2 days of CC-NEWS filtered on seed `article_hosts` (`backfill prepare` / `backfill run`), full hybrid ranking with filters and duplicate collapsing, API caching, Basic-auth search UI, golden-query ranking suite, README.
**Measurable (exit criterion)**: every `ctl.backfill_ledger` row for the chosen days is `done`; `make test-ranking` passes (must-have results in the top 10, no two same-`content_hash` articles in the top 10); search p95 < 1 s server-side on cache miss.
**Achievable**: backfill capped at 1 vCPU on the same node; ~10–25k articles.
**Relevant**: completes the search experience for humans (UI) and agents (API) over ~50–100k articles.
**Time-bound**: Before `make destroy` at the end of the assessment week. Release `v4.0.0`.

Source: docs/architecture.md §9, D3, D12–D17.
