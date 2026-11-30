# Runbook — Deploy, Tunnel, Smoke, Operations & Rollback

Operational procedures for the Tier 1 EC2 + Docker Compose runtime in `eu-west-1` ([`docs/architecture.md`](../architecture.md) D6, D16, D17, §7, §8).

## Prerequisites

- AWS CLI v2 configured with profile `news-search-engine-mfa` and an active MFA session (`AWS_PROFILE=news-search-engine-mfa aws sts get-caller-identity`).
- `session-manager-plugin` installed locally (`brew install --cask session-manager-plugin`).
- Docker Buildx enabled (Docker Desktop ≥ 24) with `linux/arm64` build support.
- `infra/envs/dev/terraform.tfvars` created from `infra/envs/dev/terraform.tfvars.example` (`alert_email` set).
- State bucket bootstrapped once per AWS account (`make tf-bootstrap`).

Every AWS `make` target sets `AWS_PROFILE=news-search-engine-mfa` and fails fast via `scripts/check_aws_auth.sh` if the MFA session is missing or expired.

---

## 1. Deploy (`make deploy`)

Deploy the current checkout to the EC2 node:

```bash
make deploy
```

What `scripts/deploy.py` does in order:

1. Runs `terraform init`, tag-checked `terraform plan`, and `terraform apply` in `infra/envs/dev`, then reads Terraform outputs.
2. Resolves target tags: `sha-<short-sha>` (from `git rev-parse --short HEAD`) and `v<version>` (from `pyproject.toml`). Because the ECR repository uses `IMMUTABLE` tags, it checks ECR first and skips building/pushing any tag that already exists. Otherwise it builds `linux/arm64` from `deploy/Dockerfile` and pushes the new tag(s).
3. Waits for the EC2 node to be SSM-online and for `user_data` bootstrap (`/opt/nse`, `docker compose`) to finish.
4. Over SSM Run Command (`AWS-RunShellScript`):
   - Writes `deploy/compose.yaml` to `/opt/nse/compose.yaml`.
   - Reads `/nse/postgres_password`, `/nse/ui_basic_auth_username`, and `/nse/ui_basic_auth_password` on the node from SSM Parameter Store and writes `/opt/nse/.env` (`chmod 600`, never echoing secret values).
   - Authenticates Docker to ECR on the node and runs `docker compose pull`.
   - Starts `postgres` and waits until healthy, runs `docker compose run --rm migrate`, then runs `docker compose up -d --remove-orphans`.
5. Runs `make smoke` and fails the deploy if any smoke check fails.

To deploy or release a specific tag (for example `v1.0.0`):

```bash
make deploy VERSION=v1.0.0
```

---

## 2. Rollback (`make deploy VERSION=<prev>`)

Data migrations are forward-only and additive ([`CONTRIBUTING.md`](../../CONTRIBUTING.md#release-checklist)), so previous application versions remain compatible with the current schema.

To roll back to a previously pushed ECR tag (e.g. `v0.0.0` or `sha-1234abcd`):

```bash
make deploy VERSION=<previous-tag>
```

Because `<previous-tag>` already exists in ECR, `scripts/deploy.py` skips the Docker build, updates `/opt/nse/.env` to point `NSE_IMAGE` at that exact ECR tag, pulls and restarts Compose via SSM, runs `migrate` (no-op), and verifies health with `make smoke`.

---

## 3. Tunnel & Public URL (`make tunnel`, `make public-url`)

There is no SSH and no `0.0.0.0/0` ingress ([`docs/architecture.md`](../architecture.md#7-security-baseline)): inbound port 8000 on the EC2 security group is restricted to the AWS CloudFront origin-facing managed prefix list.

Print the live CloudFront HTTPS endpoint (`https://*.cloudfront.net`):

```bash
make public-url
```

For direct operator/local-agent access without going through CloudFront, forward the node's API/UI (`127.0.0.1:8000`) to `localhost:8000` over SSM Session Manager:

```bash
make tunnel
```

While the tunnel is open in one terminal, verify locally (passing `X-Origin-Verify` from SSM `/nse/origin_verify_secret` when `NSE_ORIGIN_VERIFY_SECRET` is configured on the node):

```bash
curl -s -H "X-Origin-Verify: $(aws ssm get-parameter --region eu-west-1 --name /nse/origin_verify_secret --with-decryption --query 'Parameter.Value' --output text)" http://localhost:8000/healthz
```

---

## 4. Smoke Test (`make smoke`)

```bash
make smoke
```

Checks:

1. All expected Compose services (`postgres`, `feed-poller`, `article-fetcher`, `processor`, `indexer`, `lake-committer`, `api`) are `running` (and `healthy` for `postgres` and `api`).
2. `GET http://127.0.0.1:8000/healthz` on the node returns HTTP 200 with `status == "ok"`.
3. Authenticated `GET http://127.0.0.1:8000/v1/search?q=news` returns HTTP 200 valid JSON (using `/opt/nse/.smoke_api_key` mode `600`, creating a `nse-smoke` key via `nse-admin` if needed). Pass `--require-results` to `scripts/smoke.py` to enforce at least 1 search hit.
4. All 4 SQS DLQs (`nse-process-dlq`, `nse-article-fetch-dlq`, `nse-index-live-dlq`, `nse-index-backfill-dlq`) have `0` visible and `0` in-flight messages, and live queue ages are within the 15-minute SLO.
5. When CloudFront `public_base_url` is resolved, verifies the public HTTPS endpoint (`/healthz` 200, `/v1/search` 401 without Bearer and 200 with Bearer, UI `/` 401 without Basic auth and 200 with Basic auth) and confirms direct EC2 origin requests without `X-Origin-Verify` fail.

Exits non-zero on any failure.

---

## 5. Logs (`make logs SERVICE=<name>`)

Tail CloudWatch Logs (`/nse/<service>`, 14-day retention) for any Compose service:

```bash
make logs SERVICE=api
make logs SERVICE=processor
make logs SERVICE=feed-poller
make logs SERVICE=indexer
make logs SERVICE=lake-committer
make logs SERVICE=postgres
make logs SERVICE=migrate
```

---

## 6. Cost (`make cost`)

Report week-to-date AWS spend by service against the `$20/week` ceiling:

```bash
make cost
```

Queries AWS Cost Explorer filtered by tag `project=news-search-engine` and prints WTD spend, projected 7-day pace, and budget comparison. If the `project` cost allocation tag is not yet activated in AWS Billing, `scripts/cost.py` falls back to account-level WTD spend with a clear notice.

---

## 7. UI Credentials, Rotation & Remote Admin (`make ui-credentials`, `make rotate-ui-credentials`, `make admin`)

Print the HTTP Basic auth credentials stored in SSM Parameter Store:

```bash
make ui-credentials
```

Rotate the UI Basic auth password in SSM, update `/opt/nse/.env` on the node, and restart `api` without redeploying Terraform:

```bash
make rotate-ui-credentials
```

Run `nse-admin` inside the `api` container on the EC2 node via SSM Run Command:

```bash
make admin ARGS="apikey create --owner agent-demo"
make admin ARGS="apikey list --active-only"
make admin ARGS="apikey revoke --owner agent-demo"
```

For the full external evaluator onboarding, credential sharing, and rotation procedure, see [`public-sharing.md`](public-sharing.md).

---

## 8. Teardown (`make destroy`)

Destroy all Terraform-managed dev resources at the end of the assessment while **preserving** the `nse-tfstate-*` Terraform state bucket:

```bash
make destroy
```

`scripts/tf_destroy.py` explicitly refuses to touch `nse-tfstate-*`, empties the 4 data buckets (`nse-bronze-*`, `nse-staging-*`, `nse-quarantine-*`, `nse-lake-*`) if non-empty, and runs `terraform destroy -var="bucket_force_destroy=true"`.
