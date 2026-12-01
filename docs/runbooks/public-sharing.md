# Runbook — Public Sharing, User Onboarding & Credential Rotation

Operational procedure for onboarding and offboarding external users on the public CloudFront HTTPS endpoint ([`docs/architecture.md`](../architecture.md) §7).

## Security Model

- **Public HTTPS only**: External users reach the search API and web UI only through CloudFront (`make public-url`). Both the CloudFront-only security group and `X-Origin-Verify` validation in FastAPI block direct HTTP access to EC2 port `8000`. The CloudFront-to-EC2 hop is plain HTTP, so treat shared credentials as exposed on that hop and rotate them after each sharing period.
- **No public credential endpoints**: No HTTP route creates, lists, rotates, or revokes credentials (`/v1/apikeys`, `/credentials`, etc. return `404`).
- **AWS MFA and SSM required**: Every credential command (`make admin`, `make ui-credentials`, `make rotate-ui-credentials`, `make public-url`, `make smoke`) enforces `AWS_PROFILE=news-search-engine-mfa` and fails fast via `scripts/check_aws_auth.sh` if the MFA session is missing or expired.

---

## 1. Issue, List, and Revoke Per-User API Keys (`make admin`)

`ctl.api_keys` stores API keys as SHA-256 hashes. Operators manage keys only through `nse-admin` over SSM Run Command.

### Issue a key for an external user

```bash
make admin ARGS="apikey create --owner user-alice"
```

The CLI prints the plaintext token (`nse_...`) **once** at creation time. Share it with the user over an encrypted or ephemeral channel, and never commit it to git or paste it into public logs.

### List active keys

```bash
make admin ARGS="apikey list --active-only"
```

Include revoked keys:

```bash
make admin ARGS="apikey list"
```

### Revoke a key (immediate offboarding)

Revoke all active keys for an owner:

```bash
make admin ARGS="apikey revoke --owner user-alice"
```

Or revoke a specific key by UUID:

```bash
make admin ARGS="apikey revoke --key-id <uuid>"
```

### API usage

```bash
PUBLIC_URL="$(make public-url)"
curl -fsS -H "Authorization: Bearer <token>" "${PUBLIC_URL}/v1/search?q=climate+policy"
```

Requests without a valid `Authorization: Bearer` header return `HTTP 401`. In-process token-bucket limiters enforce per-key limits (`HTTP 429` with `Retry-After`).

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
3. Share the URL, username, and password with the user via an encrypted secret-sharing channel (for example 1Password or an ephemeral secret link). Never store the password in repo files, shell scripts, or CI logs.

---

## 3. Rotate UI Credentials After Sharing (`make rotate-ui-credentials`)

After a sharing period ends, rotate the UI Basic-auth password without redeploying Terraform or exposing any HTTP endpoint:

```bash
make rotate-ui-credentials
```

`scripts/rotate_ui_credentials.py` performs four steps:

1. Checks the active `news-search-engine-mfa` session (`scripts/check_aws_auth.sh`).
2. Generates a 32-character cryptographically random alphanumeric password (`secrets.choice`).
3. Overwrites `/nse/ui_basic_auth_password` (`SecureString`) in SSM Parameter Store without echoing the secret.
4. Runs an SSM command on the EC2 node (`set +x`) to read the new password from SSM, update `NSE_UI_BASIC_AUTH_PASSWORD` atomically in `/opt/nse/.env` (`chmod 600`), restart `api` (`docker compose up -d api`), and wait until `api` reports `healthy`.

Because `infra/envs/dev/secrets.tf` sets `lifecycle { ignore_changes = [value] }` on `aws_ssm_parameter.ui_basic_auth_password`, later `make deploy` or `make tf-plan` runs keep the rotated password.

Run `make smoke` after rotation to verify the public UI accepts the new password and rejects unauthenticated requests.

---

## 4. Check MFA Enforcement and Public Surface

1. **Check that the MFA gate fails without the expected profile**:
   ```bash
   AWS_PROFILE=default make ui-credentials   # fails immediately: AWS_PROFILE must be news-search-engine-mfa
   ```
2. **Check public CloudFront HTTPS endpoints and direct-origin blocking**:
   ```bash
   make smoke
   ```
   `scripts/smoke.py` checks:
   - `GET <cloudfront>/healthz` returns `HTTP 200`
   - `GET <cloudfront>/v1/search?q=news` returns `HTTP 401` without Bearer and `HTTP 200` with Bearer
   - `GET <cloudfront>/` returns `HTTP 401` without Basic auth and `HTTP 200` with Basic auth
   - Direct `http://<ec2-public-ip>:8000/healthz` without `X-Origin-Verify` fails or times out
