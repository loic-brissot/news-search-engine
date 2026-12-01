# Runbook — Lake Outage, `lake_gap`, and Manual Hour Replay

Operational procedure for diagnosing and recovering from `lake-committer` outages, `lake_watermark_lag_hours` alerts, `lake_gap` errors, and T3 reconciliation divergence ([`docs/architecture.md`](../architecture.md) D10, §5.1, §6).

## When to Use

- The CloudWatch alarm **`nse-lake-behind`** fires (`lake_watermark_lag_hours > 6` or `lake_gap >= 1`).
- `/v1/stats` reports `lake_watermark_lag_hours > 2` (warning threshold) or `recon_divergence: true` on **T3 (Lake)**.
- `make logs SERVICE=lake-committer` shows `LakeGapError` or repeated commit failures.

---

## 1. Diagnosing Watermark Lag

The `lake-committer` commits closed staging hours sequentially (`url_aliases` → `article_bodies` → `articles`, plus `rejections`), storing `nse.staging_watermark` in each Iceberg table's current snapshot summary. Reported lake progress is the `silver.articles` watermark.

1. **Check service health and logs**:
   ```bash
   make logs SERVICE=lake-committer
   ```
2. **Check `/v1/stats` via CloudFront**:
   ```bash
   PUBLIC_URL="$(make public-url)"
   curl -fsS -H "Authorization: Bearer <api-key>" "${PUBLIC_URL}/v1/stats" | jq '.lake, .reconciliation'
   ```
3. **Inspect per-table Iceberg snapshot watermarks** (run inside the `lake-committer` container on the node):
   ```bash
   docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env exec -T lake-committer python -c "
   from nse.config import get_settings
   from nse.lake import LakeCommitter, load_iceberg_catalog
   cfg = get_settings()
   committer = LakeCommitter(catalog=load_iceberg_catalog(cfg), staging_bucket=cfg.staging_bucket, namespace=cfg.iceberg_namespace, staging_retention_days=cfg.staging_retention_days)
   for name, wm in committer.get_all_watermarks().items():
       print(name, wm.isoformat() if wm else None)
   "
   ```
4. **Inspect `ops.staged_log` for unresolved `intended` rows or `ops.tieout_results` for T3**:
   Connect to Postgres (`docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env exec postgres psql -U nse -d nse` on the node over SSM):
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
   - If `intended` rows remain stuck for > 5 minutes, check S3 connectivity and `lake-committer` sweeper logs (`Swept staging intents`).
   - If earlier tables (`url_aliases`, `article_bodies`) are 1 hour ahead of `articles` after a crash, restart `lake-committer`. Per-table watermarks resume cleanly without duplicates or skipped hours.

---

## 2. Raising `staging_retention_days` Before Objects Expire (Approaching 72h)

S3 staging (`staging/v1/...`) defaults to **7 days** (`staging_retention_days = 7`) against a **72h** tolerated outage window (`docs/architecture.md` §6). If a lake outage approaches 72 hours, raise `staging_retention_days` in Terraform so S3 lifecycle expiration does not delete uncommitted objects:

1. Edit `infra/envs/dev/terraform.tfvars` (uncommitted local config. Must be an integer `> 3`):
   ```hcl
   staging_retention_days = 14
   ```
2. Check the Terraform plan (only the S3 staging lifecycle rule should change):
   ```bash
   make tf-plan
   ```
3. Apply the change and restart Compose services on the node:
   ```bash
   make deploy
   ```
   > **Note**: Set `NSE_STAGING_RETENTION_DAYS` in the runtime environment to match `staging_retention_days` so `LakeCommitter`'s cutoff check matches S3 lifecycle expiration.

---

## 3. Handling `lake_gap` (`LakeGapError`)

If an uncommitted hour `H` is older than `current_hour - staging_retention_days`, `LakeCommitter` raises `LakeGapError` (`code = "lake_gap"`, `lake_gap = 1` metric) and **refuses to advance**.

**Why the committer never skips an hour**: once S3 lifecycle deletes expired objects, an expired hour cannot be distinguished from an empty hour. Advancing past `H` would silently lose data in silver Iceberg tables (D10, §6).

To recover from `lake_gap`:
1. Check the missing hour range between `articles` watermark + `1h` and `current_hour - staging_retention_days`.
2. Regenerate the expired staging objects from **bronze** (Section 4 below).
3. Once the missing hour(s) show `state = 'written'` in `ops.staged_log` and exist in S3, replay the hour or restart `lake-committer` to catch up.

---

## 4. Regenerating Staging from Bronze (> 7 Days) and Running `nse-admin lake replay --hour H`

Bronze snapshots (`bronze/v1/kind=feed/...` and `bronze/v1/kind=article/...`) stay in S3 for **30 days** (`docs/architecture.md` §6). Beyond 7 days (or whenever staging objects for an hour are missing), regenerate staging from bronze and replay the hour:

1. **Regenerate staging from bronze**:
   - Inspect available bronze snapshots for the affected date(s):
     ```bash
     AWS_PROFILE=news-search-engine-mfa aws s3 ls \
       "s3://<bronze-bucket>/bronze/v1/kind=feed/" --recursive | grep "dt=<YYYY-MM-DD>"
     ```
   - Re-enqueue the feed/article `ProcessMessage` payloads to `nse-process` (or run `make backfill DAYS=<N>` for backfill windows). Both `Processor` and `ArticleIndexer` are idempotent.
   - Wait until `ops.staged_log` shows `state = 'written'` for the affected hour(s) with zero `intended` rows.

2. **Dry-run inspect the target hour** with `nse-admin lake replay`:
   ```bash
   make admin ARGS="lake replay --hour 2026-11-30T10:00:00Z --dry-run --json"
   ```
   Check `staged_written_count`, `staged_intended_count` (must be `0`), `outcome_count`, and `watermarks_before`.

3. **Replay the hour idempotently**:
   ```bash
   make admin ARGS="lake replay --hour 2026-11-30T10:00:00Z --json"
   ```
   - `url_aliases` anti-joins on `alias_hash`.
   - `article_bodies` anti-joins on `(article_id, content_hash)`.
   - `articles` runs partition-scoped `overwrite(published_day = d AND article_id IN (...))` plus tombstones.
   - `rejections` anti-joins on `rejection_id`.
   - Table watermarks stay at `max(current_watermark, H)` so replaying an older hour never moves a watermark backward.
   - `ops.lake_applied_log` updates idempotently (`ON CONFLICT DO NOTHING`).

4. **Check that T3 divergence closes**:
   ```bash
   docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
     lake-committer lake-committer --reconcile
   ```
   Check `ops.tieout_results` for `tieout = 'T3'` on hour `H` (`divergent_count = 0`, `recon_divergence = false`) and inspect `/v1/stats` to confirm **`nse-lake-behind`** and **`nse-recon-divergence`** clear back to `OK`.
