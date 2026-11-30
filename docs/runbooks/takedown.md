# Runbook — Takedown by URL or Host (`nse-admin takedown`)

Operational procedure for executing a GDPR or publisher takedown across every storage layer ([`docs/architecture.md`](../architecture.md) D4, D9, §4.4).

## Overview of the 4 Takedown Layers (§4.4)

1. **`ctl.blocklist` (Postgres)**: The normalized URL or host is added to `ctl.blocklist`. Every writer (`feed-poller`, `article-fetcher`, `processor`, `backfill`, `indexer`, `quarantine replay`, `rebuild serve`) checks `ctl.blocklist`, including replays from bronze, staging, quarantine, or silver, and filters matching items as `blocked`.
2. **Tombstones → Postgres `serve.articles` & Iceberg `silver.*`**: Content-free `StagedArticleDelete` tombstones (`op="delete"`, `reason="takedown"`) are staged for every matching `article_id` (both live and `superseded_by` IDs). S3→SQS triggers `ArticleIndexer` to delete rows from `serve.articles`, and `LakeCommitter` deletes matching rows from every silver table (`silver.articles`, `silver.article_bodies`, `silver.url_aliases`, `silver.rejections`, `silver.fetch_log`) on the next hourly commit.
3. **S3 Bronze, Quarantine, and Staging Deletes**:
   - **Bronze**: For `--host H`, deletes all objects under `bronze/v1/kind=feed/host={H}/` and `bronze/v1/kind=article/host={H}/`. For `--url U`, deletes `kind=article` bronze objects associated with the URL/article (without deleting shared multi-article `kind=feed` objects).
   - **Quarantine**: For `--host H`, deletes all objects under `quarantine/v1/host={H}/`. For `--url U`, deletes quarantine envelopes under `quarantine/v1/host={host}/` matching the URL or `article_id`.
   - **Staging**: Deletes prior `StagedArticleUpsert` objects (`{article_id}-{version}.json.gz`) across the `staging_retention_days` window (default 7 days), while **keeping** content-free tombstones (`op="delete"`).
4. **Physical Iceberg Removal (`VACUUM`)**: The daily Iceberg maintenance job expires snapshots older than 24h (keeping 3) and runs `VACUUM` / orphan cleanup, making the Iceberg deletion physical within ~48h (time travel is disabled).

---

## 1. Dry-Run First

Always run `--dry-run` first to verify matched `article_id`s and S3 keys before mutating Postgres or S3:

```bash
# Host takedown dry-run (remote on EC2 via SSM)
make admin ARGS="takedown --host example.com --dry-run --json"

# URL takedown dry-run (remote on EC2 via SSM)
make admin ARGS="takedown --url https://example.com/news/story-1 --dry-run --json"

# Local stack dry-run
uv run nse-admin takedown --host example.com --dry-run --json
```

Inspect the JSON output:
- `normalized_value` and `target_host`: canonical blocklist entry
- `matched_article_ids`: all live and superseded `article_id`s that will receive tombstones
- `bronze_keys_deleted`, `quarantine_keys_deleted`, `staging_keys_deleted`: S3 keys that will be removed

---

## 2. Execute Takedown

Run without `--dry-run` (optionally pass `--reason` for auditability):

```bash
# Takedown an entire host
make admin ARGS="takedown --host example.com --reason 'gdpr-request-123' --json"

# Takedown a single URL
make admin ARGS="takedown --url https://example.com/news/story-1 --reason 'publisher-request-456' --json"
```

Confirm in the JSON output:
- `blocklist_added: true`
- `tombstones_staged`: matches `matched_article_ids`
- `tombstone_staging_keys`: subset of `staging_tombstones_kept` (tombstones are preserved)

---

## 3. Verify Zero Remaining Data

1. **Postgres `ctl.blocklist` and `serve.articles`**:
   - Confirm the entry is present in `ctl.blocklist`.
   - Once `indexer` processes the tombstone SQS event (usually within seconds), confirm `SELECT COUNT(*) FROM serve.articles WHERE article_id = ...` (or `url_host = '<host>'`) returns `0`.
   - Confirm `/v1/search` no longer returns the taken-down article(s).
2. **S3 prefixes**:
   ```bash
   AWS_PROFILE=news-search-engine-mfa aws s3 ls "s3://<bronze-bucket>/bronze/v1/kind=article/host=<host>/"
   AWS_PROFILE=news-search-engine-mfa aws s3 ls "s3://<bronze-bucket>/bronze/v1/kind=feed/host=<host>/"
   AWS_PROFILE=news-search-engine-mfa aws s3 ls "s3://<quarantine-bucket>/quarantine/v1/host=<host>/"
   ```
   For a host takedown, all three listings must be empty. In staging, only the content-free tombstone `.json.gz` object(s) remain for the matched `article_id`(s).
3. **Iceberg `silver.*`**:
   - On the next hourly `lake-committer` run (or manual `nse-admin lake replay --hour <closed-hour>`), verify `silver.articles`, `silver.article_bodies`, `silver.url_aliases`, `silver.rejections`, and `silver.fetch_log` contain `0` rows for the taken-down `article_id`(s).
   - Within ~48h after daily `VACUUM`, confirm physical Parquet data files for deleted rows are expired and removed.
