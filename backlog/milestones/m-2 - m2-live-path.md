---
id: m-2
title: "M2 Live path"
---

## Description

**Specific**: all ~60 publishers / ~150 seed feeds, article-fetcher with atomic host slot and deferral, Phase 2 outbox sweeper, merge rules, language identification, extraction, phase-aware validation and filtered / invalid / failed routing (quarantine, DLQ).
**Measurable (exit criterion)**: Phase 2 enriches the same `article_id` (integration test and on AWS); the politeness integration test passes (same-host request starts spaced ≥ host delay, deferrals never reach the DLQ).
**Achievable**: reuses the M0 commit point and M1 infrastructure unchanged.
**Relevant**: delivers the freshness SLO (p95 < 15 min) and full-text enrichment with polite, legal collection (D4, D5).
**Time-bound**: Release `v2.0.0`.

Source: docs/architecture.md §9, D2, D5, D7, D8, §4.3, §5.2.
