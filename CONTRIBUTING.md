# Contributing

Design and trade-offs: [`docs/architecture.md`](docs/architecture.md) (Tier 1), with [next steps](docs/architecture-next-steps.md), [production candidates](docs/architecture-production.md) and the [decision log](docs/decision-log.md).
Operational procedures: [`docs/runbooks/`](docs/runbooks/).

# Roadmap & Task Tracking

Work is tracked in [`backlog/`](backlog/) using [Backlog.md](https://github.com/MrLesk/Backlog.md).

- Run `backlog task list` to see prioritized work and milestones.
- Reference the task ID (for example `TASK-1`) in your branch name, PR title, or PR description when applicable.

# Prerequisites

| Tool | Version | Install |
|---|---|---|
| Python | 3.13 (pinned in `.python-version`) | `uv python install 3.13` |
| uv | ≥ 0.10 | `brew install uv` |
| Docker | ≥ 24 | Docker Desktop |
| Terraform | ≥ 1.10 (S3 native state locking) | `brew tap hashicorp/tap && brew install hashicorp/tap/terraform` |
| tflint | ≥ 0.60 | `brew install tflint` |
| trivy | ≥ 0.60 | `brew install trivy` |
| AWS CLI | v2 | `brew install awscli` |

AWS access uses the profile `news-search-engine-mfa`. Refresh its MFA session
before any command that touches AWS (`make tf-plan`, `make deploy`, `make smoke`,
`make cost`). Every `make` target that calls AWS sets `AWS_PROFILE` for you and
fails fast if the session is expired.

```bash
make setup     # uv sync, pre-commit hooks, download and export the e5 ONNX model
make up        # local stack: Postgres + pgvector, moto (S3 + SQS), local Iceberg SQL catalog
make dev       # all Compose services (workers + API + UI on http://localhost:8000) against the local stack
make down      # tear down the local stack and dev services (resets local volumes and Iceberg catalog)
```

# Branching & Pull Request Workflow

1. **Always branch off `main`** — never commit or push directly to `main`.
   - Use short, descriptive branch names with a type prefix:
     - `feat/<slug>` — new user-facing capability (API, UI, new source)
     - `fix/<slug>` — bug fix
     - `data/<slug>` — data contract, table schema, migration, or retention change
     - `infra/<slug>` — Terraform-only change
     - `refactor/<slug>` — internal restructuring without behavior change
     - `chore/<slug>` — build, tooling, dependencies
     - `docs/<slug>` — documentation-only updates
2. **Keep PRs focused and small** — one logical change per pull request. Infrastructure and application changes that must ship together are the only exception.
3. **Open a Pull Request against `main`** with:
   - A concise summary of **what** changed and **why**.
   - The Backlog task ID (if any) and verification output (`make check`, `make test-integration`, etc.).
   - For `infra/` or stateful changes: the `make tf-plan` summary (resources added / changed / destroyed).
   - For `data/` changes: the schema diff and the migration or replay plan.
   - For ranking changes: the `make test-ranking` report before and after.
   - Screenshots for UI changes.
4. **Merge strategy** — squash-merge PRs into `main` once CI passes and review is complete, then delete the feature branch.

# Testing Protocol

All PRs must pass the applicable suites. CI (GitHub Actions) runs levels 1–4 on every PR.

## 1. Static checks (required on every change)

```bash
make lint
```

- Python: `ruff check`, `ruff format --check`, `mypy` (strict on `src/nse/contracts/`).
- Terraform: `terraform fmt -check`, `terraform validate`, `tflint`, `trivy config infra/`.
- `scripts/check_tags.py`: every taggable resource in the plan carries `project = news-search-engine`.

## 2. Unit tests (required on every code change)

```bash
make test
```

Runs `pytest tests/unit`. Network access is disabled (`pytest-socket`).

- Parsers are tested against recorded fixtures in `tests/fixtures/` (feeds, small WARCs). WARC fixtures include non-`response` records, gzip `Content-Encoding` and `windows-1252` / mislabelled `ISO-8859-1` pages.
- **Golden extraction fixtures**: one directory per publisher template, `tests/fixtures/extraction/<source_id>/`, with an HTML page and the expected title, date, language and body prefix/length ([data quality](docs/architecture.md#52-language-identification-and-extraction-quality)). A publisher template change means refreshing the fixture and the extractor in the same PR.
- Language identification covers the fallback rules (low confidence → declared language, very short text → seed language, disagreement counted).
- URL normalization (tracking parameters, ports, fragments) and identity rules (alias hit, alias miss, collision and survivor choice) have table-driven tests.
- [Merge rules](docs/architecture.md#43-merge-rules) have one test per field, including "an RSS summary is never replaced" and "`published_day` never changes".
- Every **rejection reason code** (filtered, invalid) has a test that produces it, and phase-aware validation is covered (a short body in Phase 2 keeps `content_quality = 2` instead of being quarantined).
- Politeness rules (robots.txt, TDM opt-out, host slot claim, deferral cap, circuit breaker) and the feed polling interval logic have unit tests.
- Every bug fix includes a regression test that fails without the fix.

## 3. Contract tests (required for `data/` changes)

```bash
make test-contracts
```

- Pydantic contracts in `src/nse/contracts/` generate the staged-document JSON Schema, the Iceberg schemas and the expected Postgres columns. Run `make generate-schemas` after editing a contract model; the test fails if any committed artefact under `schemas/` drifts.
- Schema changes must be **additive and nullable**. The test compares against the last released schema snapshot in `schemas/released/`. A breaking change needs a new table version and a replay plan in the PR.

## 4. Integration tests (required for pipeline, indexer, lake, or API changes)

```bash
make test-integration
```

Runs against the local stack (`make up`): Postgres + pgvector, moto server for S3 and SQS (including S3 event notifications to SQS), and a local Iceberg SQL catalog on the filesystem. It verifies, end to end on fixtures:

- feed → Phase 1 → staging → index, then Phase 2 enrichment of the **same** `article_id`, and a search that returns the article with its RSS summary;
- a Phase 2 `rel=canonical` that collides with an existing article merges the two IDs and leaves no orphan row in Postgres or Iceberg;
- live/backfill overlap of the same article converges on one row, merged field by field;
- **idempotency**: the same message processed twice yields one version; a crash after the staging `PUT` but before the intent is marked `written` is resolved by the sweeper (S3 check finds the object, the intent becomes `written`, the snapshot is applied exactly once), and a crash before the `PUT` leaves an `intended` intent with no object, which the sweeper marks `abandoned` so the redelivery allocates a fresh version — no transaction is ever held across the `PUT`;
- **lake crash replay**: a crash between the `url_aliases`, `article_bodies` and `articles` commits, then a restart, yields no duplicate and no gap (per-table watermarks); an hour older than the staging retention raises `lake_gap` instead of being skipped;
- **Phase 2 outbox**: a crash between the Phase 1 staging and the `article-fetch` enqueue is recovered by the sweeper;
- **reconciliation**: an indexer that drops one snapshot makes tie-out T2 diverge, and the automatic replay closes the gap;
- politeness: two fetches for the same host are spaced by at least the host delay, and deferrals never move a message to the DLQ;
- routing: invalid input lands in quarantine, an injected exception lands in the DLQ;
- retention: dropping an expired partition in Postgres and in Iceberg;
- takedown: an article deleted by host disappears from Postgres, Iceberg, bronze, staging and quarantine, and a replay of its bronze object is filtered as `blocked`.

## 5. Ranking regression (required for retrieval, ranking, grouping, or embedding changes)

```bash
make test-ranking
```

Runs the golden queries in `tests/ranking/golden.yaml` (EN/FR/DE, including cross-language queries) against a fixture corpus. It reports recall@10 and nDCG@10 and fails if a must-have result drops out of the top 10, or if two articles with the same `content_hash` both appear in the top 10.

## 6. Infrastructure changes (required for `infra/`)

```bash
make tf-plan
```

- Attach the plan summary to the PR.
- Any **replace or destroy** of a stateful resource (S3 buckets, Glue tables, the EC2 instance or its data volume) must be called out explicitly in the PR description.
- Check the cost impact against the $20/week budget ([cost model](docs/architecture.md#8-cost-model)) for any new always-on resource.

## 7. Post-deploy smoke test (required after every deploy)

```bash
make smoke
```

Checks `/healthz`, an authenticated `/v1/search` returning at least one result per language, the UI behind Basic auth, `/v1/stats` freshness below the SLO, every Compose service healthy, and that the live queues have no message older than 15 minutes and the DLQs are empty.

# Infrastructure Setup

Terraform lives in `infra/`, in a single region (`eu-west-1`). All resources are tagged through provider `default_tags` (`project = news-search-engine`). The runtime is one EC2 node running Docker Compose (`deploy/compose.yaml`), with S3, SQS and the Glue catalog as managed services.

Deployments are manual, from a laptop with the MFA profile. CI does not hold AWS credentials.

Local, uncommitted configuration goes in `infra/envs/dev/terraform.tfvars` (git-ignored; copy from `infra/envs/dev/terraform.tfvars.example`), for example `alert_email`, which receives CloudWatch alarms and AWS Budget notifications. Confirm the SNS subscription e-mail after the first deploy.

First-time setup (once per AWS account):

```bash
make tf-bootstrap   # creates the Terraform state bucket (versioned, encrypted, S3 native locking)
make tf-plan        # review
make deploy         # build and push the image to ECR, terraform apply, pull + restart Compose and run Postgres migrations through SSM, smoke test
make ui-credentials # prints the UI Basic auth credentials generated by Terraform into SSM
make admin ARGS="apikey create --owner agent-demo"  # API key (unlimited), shown once
```

Day-to-day:

| Command | What it does |
|---|---|
| `make deploy` | Builds the image tagged with the git SHA, pushes it to ECR, applies Terraform, restarts the Compose services on the node, runs migrations, runs `make smoke` |
| `make tunnel` | Opens an SSM port forward to the node's API and UI on `localhost:8000` (Tier 1 has no public ingress) |
| `make backfill DAYS=2` | Runs `backfill prepare` then `backfill run` as a one-off container on the node (1 vCPU cap). Tier 1 runs 1–2 days; 7 days is a [next step](docs/architecture-next-steps.md#d3-backfill) |
| `make cost` | Week-to-date cost by service for tag `project = news-search-engine`, and the unit costs |
| `make logs SERVICE=<name>` | Tails the CloudWatch logs of one Compose service |
| `make destroy` | Tears everything down except the state bucket (end of the assessment week) |

Admin operations (API key create/revoke, DLQ redrive, takedown, rebuild of `serve.articles` from silver and of `ctl` from the daily dump) go through `nse-admin`, run on the node over SSM Session Manager. There is no SSH access. Procedures are in [`docs/runbooks/`](docs/runbooks/).

# Versioning & Releases

The project uses milestone-driven **[Semantic Versioning](https://semver.org/)** (`MAJOR.MINOR.PATCH`):

- `MAJOR` (`X.0.0`) — reaching a roadmap milestone (`m-0` → `v0.0.0`, `m-1` → `v1.0.0`, `m-2` → `v2.0.0`, …), or a breaking change to the public API (`/v1` → `/v2`) or to a data contract.
- `MINOR` (`X.Y.0`) — intermediary features delivered between milestones.
- `PATCH` (`X.Y.Z`) — backwards-compatible bug fixes and polish.

The version lives in `pyproject.toml` and is exposed by `/healthz`. The container image is tagged with both the git SHA and the version.

## Release Checklist

1. Bump `version` in `pyproject.toml` and update `CHANGELOG.md` in a dedicated release PR (`chore/release-vX.Y.Z`).
2. Run the full verification suite:
   ```bash
   make check              # lint + test + test-contracts
   make test-integration
   make test-ranking
   make tf-plan            # must show no unexpected changes
   ```
3. Merge the release PR to `main`.
4. Tag the merge commit on `main` and push the tag:
   ```bash
   git tag -a vX.Y.Z -m "news-search-engine vX.Y.Z"
   git push origin vX.Y.Z
   ```
5. Deploy the tag and verify: `make deploy VERSION=vX.Y.Z` (runs `make smoke`).
6. Publish a GitHub Release for `vX.Y.Z` with release notes following the format below.

**Rollback**: `make deploy VERSION=<previous tag>`. Data migrations are forward-only and additive (see Contract tests), so the previous version can always read the current schema.

# Release Notes Format

Keep release notes succinct, user-facing, and scannable. Group entries under **Added**, **Changed**, and **Fixed** (omit empty sections), and **link every bullet to its supporting PR**:

```markdown
# What's Changed

## Added
- Collapse wire copies of the same story in search results (#12)
- Backfill 2 days of CC-NEWS for seed publishers (#15)

## Fixed
- Keep the RSS summary when an article page is fetched (#18)

**Full Changelog**: https://github.com/loic-brissot/news-search-engine/compare/v0.1.0...v0.2.0
```
