---
id: m-5
title: "M5 Public demo + Portfolio polish"
---

## Description

**Specific**: CloudFront HTTPS distribution in front of the EC2 node with strict origin-only ingress and a secret origin header, per-key rate limiting, tunnel/SSM-only credential management, public sharing runbook, and a portfolio-grade README for a senior/staff data engineer showcase.
**Measurable (exit criterion)**: an external user with an issued API key or UI Basic-auth credentials can query `https://<dist>.cloudfront.net` over HTTPS; direct EC2 ingress is blocked; no credential-creation path exists outside SSM/`make tunnel`; `make smoke` and `make cost` (≤ $20/week) are green.
**Achievable**: ~1h of Terraform + lightweight FastAPI middleware using CloudFront free tier ($0 incremental cost).
**Relevant**: makes the live search engine safely shareable as a public demo and positions the repository as a portfolio piece for an agentic web-search startup.
**Time-bound**: After M4 (`v4.0.0`). Release `v5.0.0`.

Source: docs/architecture-next-steps.md#d16-api, #d17-ui-and-access.
