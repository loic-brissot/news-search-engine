# Runbook — Restoring the `ctl` Schema from S3 (`nse-admin restore ctl`)

Operational procedure for restoring the Postgres `ctl` control-plane schema (`ctl.api_keys`, `ctl.blocklist`, `ctl.article_registry`, `ctl.url_aliases`, `ctl.feed_poll_state`, `ctl.host_state`, `ctl.backfill_ledger`) from the daily `pg_dump -n ctl` backup in S3 ([`docs/architecture.md`](../architecture.md) D11, §4.4, §6).

## When to Use

- Single-node Postgres failure or EBS volume replacement where `ctl` state must be recovered.
- Accidental deletion or corruption of `ctl.api_keys`, `ctl.article_registry`, `ctl.url_aliases`, or `ctl.blocklist`.

## Prerequisites

- Daily lake maintenance uploads `pg_dump --schema=ctl --clean --if-exists` gzipped dumps to:
  `s3://<lake_bucket>/ctl-dumps/dt=YYYY-MM-DD/ctl-YYYYMMDDTHHMMSSZ.sql.gz` (retained 7 days).
- `postgresql-client` (`psql`) is built into the container image (`deploy/Dockerfile`).

---

## 1. List Available `ctl` Dumps in S3

```bash
AWS_PROFILE=news-search-engine-mfa aws s3 ls \
  "s3://<lake-bucket>/ctl-dumps/" --recursive
```

---

## 2. Dry Run (Validate Latest or Specific Dump)

Validate the latest dump without modifying Postgres:

```bash
make admin ARGS="restore ctl --dry-run --json"
```

Or validate a specific S3 key:

```bash
make admin ARGS="restore ctl --key ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz --dry-run --json"
```

---

## 3. Stop Writers During Restore

Before applying `--clean --if-exists` DDL/data statements to `ctl`, stop all services that read or write `ctl`:

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env stop \
  feed-poller article-fetcher processor indexer lake-committer api
```

---

## 4. Restore `ctl` from S3

Restore the **latest** dump:

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
  api admin restore ctl --json
```

Or restore an **explicit** dump key:

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
  api admin restore ctl --key ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz --json
```

---

## 5. Check Restored State and Restart Services

1. **Check `ctl.api_keys`, `ctl.article_registry`, and `ctl.blocklist` in Postgres**:
   ```sql
   SELECT COUNT(*) FROM ctl.api_keys WHERE revoked_at IS NULL;
   SELECT COUNT(*) FROM ctl.article_registry;
   SELECT COUNT(*) FROM ctl.blocklist;
   ```
2. **If `serve.articles` also needs recovery**, run [`nse-admin rebuild serve`](rebuild-serve.md) before starting `api` and `indexer`.
3. **Restart all Compose services**:
   ```bash
   docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env up -d
   ```
4. **Run post-recovery smoke check**:
   ```bash
   make smoke
   ```
