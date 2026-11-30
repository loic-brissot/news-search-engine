# Runbook — Public Sharing, Evaluator Onboarding & Credential Rotation

Operational procedure for onboarding and offboarding external evaluators on the public CloudFront HTTPS endpoint (`TASK-51`, [`docs/architecture.md`](../architecture.md) §7).

## Security Model

- **Public HTTPS only**: External users access the search API and web UI exclusively through CloudFront (`make public-url`). Direct access to the EC2 origin on port 8000 is blocked by the CloudFront-only security group and by `X-Origin-Verify` validation in the API.
- **No public credential management**: There are no HTTP endpoints for creating, listing, rotating, or revoking credentials (`/v1/apikeys`, `/credentials`, etc. return `404`).
- **AWS MFA + SSM required**: Every credential operation (`make admin`, `make ui-credentials`, `make rotate-ui-credentials`, `make public-url`, `make smoke`) enforces `AWS_PROFILE=news-search-engine-mfa` and fails fast via `scripts/check_aws_auth.sh` if the MFA session is missing or expired.

---

## 1. Issue, List & Revoke Per-User API Keys (`make admin`)

API keys are stored as SHA-256 hashes in `ctl.api_keys` and managed strictly via `nse-admin` over SSM Run Command.

### Issue a key for an external evaluator

```bash
make admin ARGS="apikey create --owner evaluator-alice"
```

The plaintext token (`nse_...`) is printed **once** at creation time. Deliver it to the evaluator over an encrypted/ephemeral channel (never commit it to git or paste it into public chat logs).

### List active keys

```bash
make admin ARGS="apikey list --active-only"
```

To include revoked keys:

```bash
make admin ARGS="apikey list"
```

### Revoke a key (immediate offboarding)

Revoke all active keys for an owner:

```bash
make admin ARGS="apikey revoke --owner evaluator-alice"
```

Or revoke a specific key by UUID:

```bash
make admin ARGS="apikey revoke --key-id <uuid>"
```

### Evaluator API usage

```bash
PUBLIC_URL="$(make public-url)"
curl -s -H "Authorization: Bearer <token>" "${PUBLIC_URL}/v1/search?q=climate+policy"
```

Requests without a valid `Authorization: Bearer` header return `HTTP 401`. Per-key rate limits are enforced in-process (`429 Too Many Requests` with `Retry-After`).

---

## 2. Share Web UI Basic-Auth Credentials Safely

1. Print the live CloudFront HTTPS URL:
   ```bash
   make public-url
   ```
2. Read the current UI Basic-auth credentials from SSM Parameter Store:
   ```bash
   make ui-credentials
   ```
3. Share the URL, username, and password with the evaluator via an encrypted secret-sharing channel (e.g., 1Password or an ephemeral secret link). Do not store the password in repo files, shell scripts, or CI logs.

---

## 3. Rotate UI Credentials After Sharing (`make rotate-ui-credentials`)

Once an evaluation window ends, rotate the UI Basic-auth password without redeploying Terraform or exposing any public endpoint:

```bash
make rotate-ui-credentials
```

What `scripts/rotate_ui_credentials.py` does:

1. Verifies the active `news-search-engine-mfa` session (`scripts/check_aws_auth.sh`).
2. Generates a 32-character cryptographically random alphanumeric password (`secrets.choice`).
3. Overwrites `/nse/ui_basic_auth_password` (`SecureString`) in SSM Parameter Store without echoing the secret.
4. Executes an SSM Run Command on the EC2 node (with `set +x`) to fetch the new password from SSM, atomically update `NSE_UI_BASIC_AUTH_PASSWORD` in `/opt/nse/.env` (`chmod 600`), restart `api` (`docker compose up -d api`), and wait until `api` reports `healthy`.

Because `infra/envs/dev/secrets.tf` sets `lifecycle { ignore_changes = [value] }` on `aws_ssm_parameter.ui_basic_auth_password`, subsequent `make deploy` or `make tf-plan` runs will not revert the rotated password.

After rotation, run `make smoke` to verify the public UI accepts the new password and rejects unauthenticated requests.

---

## 4. Verify MFA + SSM Enforcement & Public Surface

1. **Verify MFA gate fails fast without a session**:
   ```bash
   AWS_PROFILE=default make ui-credentials   # fails immediately: AWS_PROFILE must be news-search-engine-mfa
   ```
2. **Verify public CloudFront HTTPS endpoints and direct-origin blocking**:
   ```bash
   make smoke
   ```
   `scripts/smoke.py` verifies:
   - `GET <cloudfront>/healthz` returns `HTTP 200`
   - `GET <cloudfront>/v1/search?q=news` returns `HTTP 401` without Bearer and `HTTP 200` with Bearer
   - `GET <cloudfront>/` returns `HTTP 401` without Basic auth and `HTTP 200` with Basic auth
   - Direct `http://<ec2-public-ip>:8000/healthz` without `X-Origin-Verify` is blocked/rejected
