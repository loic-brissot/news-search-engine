---
id: m-3
title: "M3 Data hygiene"
---

## Description

**Specific**: reconciliation logs and hourly tie-outs T1–T4 with automatic T2 replay, lake crash-replay and `lake_gap`, daily lake maintenance, Postgres and S3 retention, takedown, rebuild of `serve.articles` from silver, `/v1/stats`, CloudWatch metrics and alarms, runbooks.
**Measurable (exit criterion)**: the takedown and crash-replay integration tests pass; on AWS, tie-outs T1–T4 report zero divergent keys for 24 consecutive hours.
**Achievable**: build by 2026-12-03, then 24h of observation while M4 proceeds.
**Relevant**: the data-management accent of the brief (identity, idempotency, error routing, lakehouse, retention).
**Time-bound**: Release `v3.0.0`.

Source: docs/architecture.md §9, §4.4, §5.1, §6, D10, D18.
