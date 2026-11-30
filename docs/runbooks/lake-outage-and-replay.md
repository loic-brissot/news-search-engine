# Runbook — Lake Outage, `lake_gap`, and Manual Hour Replay

Operational procedure for diagnosing and recovering from `lake-committer` outages, `lake_watermark_lag_hours` alerts, `lake_gap` errors, and T3 reconciliation divergence ([`docs/architecture.md`](../architecture.md) D10, §5.1, §6).

## When to Use

- The CloudWatch alarm **`Lake behind`** fires (`lake_watermark_lag_hours > 6` or `lake_gap = 1`).
- `/v1/stats` reports `lake_watermark_lag_hours > 2` (warning threshold) or `recon_divergence: true` on **T3 (Lake)**.
- `make logs SERVICE=lake-committer` shows `LakeGapError` or repeated commit failures.

---

## 1. Diagnosing Watermark Lag

The `lake-committer` commits closed staging hours sequentially in D10 order (`url_aliases` → `article_bodies` → `articles` → `rejections`), storing `nse.staging_watermark` in each Iceberg table's current snapshot summary. Reported lake progress is the `silver.articles` watermark.

1. **Check service health and logs**:
   ```bash
   make logs SERVICE=lake-committer
   ```
2. **Check `/v1/stats` via SSM tunnel**:
   ```bash
   make tunnel
   # In another terminal:
   curl -s -H "Authorization: Bearer <api-key>" http://localhost:8000/v1/stats | jq '.lake, .reconciliation'
   ```
3. **Inspect per-table Iceberg snapshot watermarks** (run inside the `lake-committer` container or over SSM):
   ```bash
   uv run python -c "
   from nse.config import get_settings
   from nse.lake import LakeCommitter, load_iceberg_catalog
   cfg = get_settings()
   committer = LakeCommitter(catalog=load_iceberg_catalog(cfg), staging_bucket=cfg.staging_bucket, namespace=cfg.iceberg_namespace, staging_retention_days=cfg.staging_retention_days)
   for name, wm in committer.get_all_watermarks().items():
       print(name, wm.isoformat() if wm else None)
   "
   ```
4. **Inspect `ops.staged_log` for unresolved `intended` rows or `ops.tieout_results` for T3**:
   Connect to Postgres (`docker compose exec postgres psql -U nse -d nse` on the node over SSM):
   ```sql
   -- Unresolved 'intended' rows block the committer from advancing past that hour (D10)
   SELECT hour, state, COUNT(*)
   FROM ops.staged_log
   WHERE hour >= now() - interval '24 hours'
   GROUP BY hour, state
   ORDER BY hour DESC, state;

   -- Recent T3 (Lake) tie-out evaluations
   SELECT hour, total_keys, terminal_count, in_flight_count, divergent_count, recon_divergence, details
   FROM ops.tieout_results
   WHERE tieout = 'T3'
     AND hour >= now() - interval '24 hours'
   ORDER BY hour DESC;
   ```
   - If `intended` rows are stuck for > 5 minutes, check S3 connectivity and `lake-committer` sweeper logs (`Swept staging intents`).
   - If earlier tables (`url_aliases`, `article_bodies`) are 1 hour ahead of `articles` after a crash, simply restart `lake-committer` — per-table watermarks resume cleanly without duplicates or skipped hours.

---

## 2. Raising `staging_retention_days` Before Objects Expire (Approaching 72h)

S3 staging (`staging/v1/...`) defaults to **7 days** (`staging_retention_days = 7`) against a **72h** tolerated outage window (`docs/architecture.md` §6). If a lake outage approaches 72 hours and cannot be resolved immediately, raise `staging_retention_days` in Terraform so S3 lifecycle expiration does not delete uncommitted staging objects before catch-up:

1. Edit `infra/envs/dev/terraform.tfvars` (uncommitted local config; must be an integer `> 3`):
   ```hcl
   staging_retention_days = 14
   ```
2. Preview the Terraform plan (verify only the S3 staging lifecycle rule and task/service configuration change):
   ```bash
   make tf-plan
   ```
3. Apply the change and restart Compose services on the node:
   ```bash
   make deploy
   ```
   > **Note**: Update `NSE_STAGING_RETENTION_DAYS` in the runtime environment to match `staging_retention_days` so `LakeCommitter`'s retention cutoff check matches S3 lifecycle expiration.

---

## 3. Handling `lake_gap` (`LakeGapError`)

If an uncommitted hour `H` is older than `current_hour - staging_retention_days`, `LakeCommitter` raises `LakeGapError` (`code = "lake_gap"`, `lake_gap = 1` metric) and **refuses to advance**.

**Why the committer never skips an hour**: an hour whose staging objects may have been expired by S3 lifecycle rules cannot be distinguished from a legitimately empty hour. Advancing the watermark past `H` would silently lose data in silver Iceberg tables (D10, §6).

To recover from `lake_gap`:
1. Confirm the missing hour range between `articles` watermark + `1h` and `current_hour - staging_retention_days`.
2. Regenerate the expired staging objects from **bronze** (Section 4 below).
3. Once the missing hour(s) are staged in `ops.staged_log` (`state = 'written'`) and S3, replay or restart `lake-committer` to catch up.

---

## 4. Regenerating Staging from Bronze (> 7 Days) and Running `nse-admin lake replay --hour H`

Bronze snapshots (`bronze/v1/kind=feed/...` and `bronze/v1/kind=article/...`) are retained for **30 days** (`docs/architecture.md` §6). Beyond 7 days (or whenever staging objects for an hour are missing), regenerate staging from bronze and replay the hour:

1. **Regenerate staging from bronze**:
   - Inspect available bronze snapshots for the affected date(s):
     ```bash
     AWS_PROFILE=news-search-engine-mfa aws s3 ls \
       "s3://<bronze-bucket>/bronze/v1/kind=feed/" --recursive | grep "dt=<YYYY-MM-DD>"
     ```
   - Re-enqueue the feed/article `ProcessMessage` payloads to `nse-process` (or run `make backfill DAYS=<N>` for backfill-eligible windows). Both `Processor` and `ArticleIndexer` are idempotent.
   - Wait until `ops.staged_log` shows `state = 'written'` for the affected hour(s) (and zero `intended` rows).

2. **Dry-run inspect the target hour** with `nse-admin lake replay`:
   ```bash
   make admin ARGS="lake replay --hour 2026-11-30T10:00:00Z --dry-run --json"
   ```
   Verify `staged_written_count`, `staged_intended_count` (should be `0`), `outcome_count`, and `watermarks_before`.

3. **Replay the hour idempotently**:
   ```bash
   make admin ARGS="lake replay --hour 2026-11-30T10:00:00Z --json"
   ```
   - `url_aliases` anti-joins on `alias_hash`.
   - `article_bodies` anti-joins on `(article_id, content_hash)`.
   - `articles` performs partition-scoped `overwrite(published_day = d AND article_id IN (...))` + tombstones.
   - `rejections` anti-joins on `rejection_id`.
   - Table watermarks are preserved at `max(current_watermark, H)` — replaying an older hour never regresses watermarks.
   - `ops.lake_applied_log` is updated idempotently (`ON CONFLICT DO NOTHING`).

4. **Verify T3 tie-out divergence closes**:
   ```bash
   uv run nse lake-committer --reconcile
   ```
   Confirm `ops.tieout_results` for `tieout = 'T3'` on hour `H` now reports `divergent_count = 0` and `recon_divergence = false`, and check `/v1/stats` (`make tunnel`) to confirm the **`Lake behind`** / **`Reconciliation divergence`** alarms clear back to `OK`.
