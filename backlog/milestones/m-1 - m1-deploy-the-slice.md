---
id: m-1
title: "M1 Deploy the slice"
---

## Description

**Specific**: Terraform for the state bucket, S3 buckets + S3 event notifications, SQS queues + DLQs, Glue database, EC2 t4g.medium + SSM + instance role, ECR and an AWS budget; `make deploy`, `make tunnel` and `make smoke`.
**Measurable (exit criterion)**: the M0 exit criterion passes on AWS through `make tunnel`; `make smoke` is green; every taggable resource has `project = news-search-engine`.
**Achievable**: one node, no NAT/ALB; weekly cost ≤ $20 (estimate ~$10–12).
**Relevant**: real S3/SQS/Glue semantics (events, DLQs, catalog) replace the mocks.
**Time-bound**: Release `v1.0.0`.

Source: docs/architecture.md §9, §7, §8.
