# Contributing

All trade-offs and design questions are documented in the [`decision log`](docs/decision-log.md). The architecture documentation is split into 3 tiers: [`architecture`](docs/architecture.md) (Tier 1), [`next steps`](docs/architecture-next-steps.md) (Tier 2), and [`production candidates`](docs/architecture-production.md) (Tier 3). Operational procedures live in [`docs/runbooks/`](docs/runbooks/).

## Roadmap and Task Tracking

Backlog tasks and milestones live in [`backlog/`](backlog/) using [Backlog.md](https://github.com/MrLesk/Backlog.md).

- Run `backlog task list` to list prioritized tasks and milestones.
- Include the task ID (for example `TASK-1`) in your branch name, PR title, or PR description when applicable.

## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Python | 3.13 (pinned in `.python-version`) | `uv python install 3.13` |
| uv | ≥ 0.10 | `brew install uv` |
| Docker | ≥ 24 | Docker Desktop |
| Terraform | ≥ 1.10 (S3 native state locking) | `brew tap hashicorp/tap && brew install hashicorp/tap/terraform` |
| tflint | ≥ 0.60 | `brew install tflint` |
| trivy | ≥ 0.60 | `brew install trivy` |
| AWS CLI | v2 | `brew install awscli` |

AWS access requires profile `news-search-engine-mfa`. Refresh your MFA session before running any command that accesses AWS (`make tf-plan`, `make deploy`, `make smoke`, `make cost`). Every AWS `make` target exports `AWS_PROFILE` and fails immediately if the MFA session is missing or expired.

```bash
make setup     # uv sync, pre-commit hooks, download and export the e5 ONNX model
make up        # local stack: Postgres + pgvector, moto (S3 + SQS), local Iceberg SQL catalog
make dev       # all Compose services (workers + API + UI on http://localhost:8000) against local stack
make down      # stop the local stack and dev services (resets local volumes and Iceberg catalog)
```

## Branching and Pull Request Workflow

1. **Always branch off `main`** — never commit or push directly to `main`.
   - Use short branch names with a type prefix:
     - `feat/<slug>` — new user-facing capability (API, UI, new source)
     - `fix/<slug>` — bug fix
     - `data/<slug>` — data contract, table schema, migration, or retention change
     - `infra/<slug>` — Terraform-only change
     - `refactor/<slug>` — internal restructuring without behavior change
     - `chore/<slug>` — build, tooling, dependencies
     - `docs/<slug>` — documentation-only updates
2. **Keep PRs focused and small** — one logical change per pull request unless infrastructure and application changes must ship together.
3. **Open a Pull Request against `main`** with:
   - A concise summary of **what** changed and **why**.
   - The Backlog task ID (if any) and verification output (`make check`, `make test-integration`, etc.).
   - For `infra/` or stateful changes: the `make tf-plan` summary (resources added, changed, or destroyed).
   - For `data/` changes: the schema diff and the migration or replay plan.
   - For ranking changes: the `make test-ranking` report before and after.
   - Screenshots for UI changes.
4. **Merge strategy** — squash-merge PRs into `main` once CI passes and review completes, then delete the feature branch.

## Testing Protocol

All PRs must pass the applicable suites. GitHub Actions CI runs levels 1–4 on every PR.

### 1. Static checks (required on every change)

```bash
make lint
```

- Python: `ruff check`, `ruff format --check`, and `mypy` (strict on `src/nse/contracts/`).
- Terraform: `terraform fmt -check`, `terraform validate`, `tflint`, and `trivy config infra/`.
- `scripts/check_tags.py`: verifies every taggable resource in the plan carries `project = news-search-engine`.

### 2. Unit tests (required on every code change)

```bash
make test
```

Runs `pytest tests/unit` with network access disabled (`pytest-socket`).

- Recorded fixtures in `tests/fixtures/` test feed and WARC parsers (including non-`response` records, gzip `Content-Encoding`, and `windows-1252` / mislabelled `ISO-8859-1` pages).
- **Golden extraction fixtures**: a covered publisher has a directory `tests/fixtures/extraction/<source_id>/` holding an HTML page and expected title, date, language, and body bounds ([data quality](docs/architecture.md#52-language-identification-and-extraction-quality)). 12 of the 79 publishers are covered. Update both the fixture and the extractor in the same PR when a publisher changes its HTML template, and add a fixture when you fix extraction for an uncovered publisher.
- Language identification tests cover fallback rules (low confidence → declared language, short text → seed language, disagreement counting).
- URL normalization (tracking parameters, ports, fragments) and identity rules (alias hit, alias miss, collision survivor choice) use table-driven tests.
- [Merge rules](docs/architecture.md#43-merge-rules) test every field, including keeping RSS summaries intact and freezing `published_day`.
- Tests cover every rejection reason code (`filtered` and `invalid`) and phase-aware validation (a short body in Phase 2 keeps `content_quality = 2` instead of going to quarantine).
- Unit tests cover politeness rules (`robots.txt`, TDM opt-out, host slot claim, deferral cap, circuit breaker) and adaptive feed polling intervals.
- Every bug fix includes a regression test that fails without the fix.

### 3. Contract tests (required for `data/` changes)

```bash
make test-contracts
```

- Pydantic contracts in `src/nse/contracts/` generate the staged-document JSON Schema, Iceberg schemas, and expected Postgres columns.
- Run `make generate-schemas` after editing a contract model. The test fails if any file under `schemas/` drifts.
- Schema changes must stay additive and nullable. The test compares against `schemas/released/`. Breaking changes require a new table version and a replay plan.

### 4. Integration tests (required for pipeline, indexer, lake, or API changes)

```bash
make test-integration
```

Runs against the local stack (`make up`): Postgres + `pgvector`, `moto` server for S3 and SQS (with S3 event notifications), and a local Iceberg SQL catalog. It verifies end-to-end behavior on fixtures:

- Feed → Phase 1 → staging → index, then Phase 2 enrichment of the **same** `article_id`, returning the RSS summary in search.
- A Phase 2 `rel=canonical` collision merges two IDs and leaves no orphan row in Postgres or Iceberg.
- Live and backfill overlap on the same article converges on one row merged field by field.
- **Idempotency**: processing the same message twice yields one version. If a worker crashes after the staging `PUT` and before Tx2 confirms `written`, the sweeper checks S3, marks the intent `written`, and applies the snapshot once. If a crash happens before the `PUT`, the sweeper marks the intent `abandoned` so redelivery allocates a new version without holding a DB transaction across S3 I/O.
- **Lake crash replay**: crashing between `url_aliases`, `article_bodies`, and `articles` commits leaves no duplicate and no gap on restart via per-table watermarks. Uncommitted hours older than staging retention raise `lake_gap` instead of skipping.
- **Phase 2 outbox**: crashing between Phase 1 staging and the `article-fetch` enqueue recovers via the outbox sweeper.
- **Reconciliation**: dropping one snapshot in the indexer causes tie-out T2 divergence, and automatic replay closes the gap.
- **Politeness**: two fetches for the same host space starts by at least the host delay, and deferrals never reach the DLQ.
- **Routing**: invalid input lands in quarantine, and an injected exception lands in the DLQ.
- **Retention**: dropping expired partitions in Postgres and Iceberg.
- **Takedown**: deleting by host removes data across Postgres, Iceberg, bronze, staging, and quarantine, and a bronze replay filters the item as `blocked`.

### 5. Ranking regression (required for retrieval, ranking, grouping, or embedding changes)

```bash
make test-ranking
```

Runs the golden queries in `tests/ranking/golden.yaml` (`en`, `fr`, `de`, including cross-language queries) against a fixture corpus. It reports recall@10 and nDCG@10 and fails if a required result drops out of the top 10 or if two articles sharing a `content_hash` both appear in the top 10.

### 6. Infrastructure changes (required for `infra/`)

```bash
make tf-plan
```

- Attach the plan summary to the PR.
- Call out any **replace or destroy** action on stateful resources (S3 buckets, Glue tables, EC2 instance, or EBS volume) explicitly in the PR description.
- Check the cost impact of any new always-on resource against the $20/week budget ([cost model](docs/architecture.md#8-cost-model)).

### 7. Post-deploy smoke test (required after every deploy)

```bash
make smoke
```

Checks `/healthz`, authenticated `/v1/search`, the Basic-auth UI, `/v1/stats` freshness below the SLO, Compose service health, live queue ages under 15 minutes, empty DLQs, public CloudFront HTTPS endpoints, and direct EC2 origin blocking.

## Infrastructure Setup

Terraform lives in `infra/` under a single region (`eu-west-1`). Provider `default_tags` tag every resource with `project = news-search-engine`. The runtime runs Docker Compose (`deploy/compose.yaml`) on one EC2 node alongside managed S3, SQS, Glue, SSM, CloudWatch, and CloudFront.

Deployments run manually from an operator workstation with the MFA profile. CI holds no AWS credentials.

Put local uncommitted configuration in `infra/envs/dev/terraform.tfvars` (copied from `infra/envs/dev/terraform.tfvars.example`), including `alert_email` for CloudWatch alarms and AWS Budget alerts. Confirm the SNS subscription email after the first deploy.

First-time setup (once per AWS account):

```bash
make tf-bootstrap   # creates the Terraform state bucket (versioned, encrypted, S3 native locking)
make tf-plan        # review
make deploy         # build/push image to ECR, terraform apply, restart Compose via SSM, migrate, smoke test
make ui-credentials # print UI Basic auth credentials stored in SSM
make admin ARGS="apikey create --owner agent-demo"  # issue API key (printed once)
```

Day-to-day commands:

| Command | Action |
|---|---|
| `make deploy` | Builds `linux/arm64` image tagged with git SHA, pushes to ECR, applies Terraform, restarts Compose on EC2, runs migrations, and runs `make smoke` |
| `make public-url` | Prints the live CloudFront HTTPS URL (`https://*.cloudfront.net`) |
| `make tunnel` | Opens an SSM port forward from EC2 `127.0.0.1:8000` to `localhost:8000` (pass `X-Origin-Verify` from SSM when calling directly) |
| `make backfill DAYS=2` | Runs `backfill prepare` and `backfill run` in a one-off container (1 vCPU cap). Tier 1 runs 1–2 days, 7 days is a [next step](docs/architecture-next-steps.md#d3-backfill) |
| `make cost` | Reports week-to-date AWS spend by service (`project = news-search-engine`) and 7-day pace against the $20/week ceiling |
| `make logs SERVICE=<name>` | Tails CloudWatch logs for a Compose service |
| `make rotate-ui-credentials` | Rotates the UI Basic auth password in SSM and restarts `api` without redeploying Terraform |
| `make destroy` | Tears down dev resources while preserving the Terraform state bucket |

Admin operations (API key create/revoke, DLQ redrive, quarantine replay, lake replay, takedown, `serve` rebuild, and `ctl` restore) run via `nse-admin` over SSM Session Manager (`make admin`). SSH is disabled. See [`docs/runbooks/`](docs/runbooks/).

## Versioning and Releases

The project uses milestone-driven **[Semantic Versioning](https://semver.org/)** (`MAJOR.MINOR.PATCH`):

- `MAJOR` (`X.0.0`) — reaching a roadmap milestone (`m-0` → `v0.0.0`, `m-1` → `v1.0.0`, `m-2` → `v2.0.0`, …), or a breaking change to `/v1` or a data contract.
- `MINOR` (`X.Y.0`) — features delivered between milestones.
- `PATCH` (`X.Y.Z`) — backwards-compatible bug fixes and polish.

`pyproject.toml` holds the package version, and `/healthz` reports it. Container images carry both the git SHA tag and the version tag.

### Release Checklist

1. Bump `version` in `pyproject.toml` and update `CHANGELOG.md` in a release PR (`chore/release-vX.Y.Z`).
2. Run the verification suite:
   ```bash
   make check              # lint + test + test-contracts
   make test-integration
   make test-ranking
   make tf-plan            # verify no unexpected changes
   ```
3. Merge the release PR into `main`.
4. Tag the merge commit on `main` and push the tag:
   ```bash
   git tag -a vX.Y.Z -m "news-search-engine vX.Y.Z"
   git push origin vX.Y.Z
   ```
5. Deploy and test the tag with `make deploy VERSION=vX.Y.Z` (runs `make smoke`).
6. Publish a GitHub Release for `vX.Y.Z` using the format below.

**Rollback**: Run `make deploy VERSION=<previous tag>`. Data migrations are forward-only and additive (see Contract tests), so older versions read the current schema safely.

## Release Notes Format

Keep release notes short and scannable. Group entries under **Added**, **Changed**, and **Fixed** (omit empty sections), and link each bullet to its PR:

```markdown
# What's Changed

## Added
- Collapse wire copies of the same story in search results (#12)
- Backfill 2 days of CC-NEWS for seed publishers (#15)

## Fixed
- Keep the RSS summary when an article page is fetched (#18)

**Full Changelog**: https://github.com/loic-brissot/news-search-engine/compare/v0.1.0...v0.2.0
```
