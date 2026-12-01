# Runbook — T1 Intake Reconciliation Remediation

Operational procedure for diagnosing and remediating **T1 (Intake)** reconciliation divergence when emitted items in `ops.emitted_log` do not reach `ops.staged_log` (`state = 'written'`) or `ops.outcome_log` within 6 hours ([`docs/architecture.md`](../architecture.md) §5.1, §6).

## When to Use

- The CloudWatch alarm **`nse-recon-divergence`** (`recon_divergence = 1`) fires, or `/v1/stats` reports `recon_divergence: true` on `T1` for an hour `H` (`H + 6h < now`).
- `lake-committer` remediates T2 (Serving) automatically via index queue replay, and `nse-admin lake replay --hour H` remediates T3 (Lake). **T1 requires operator inspection** before replaying.

---

## 1. Inspect `ops.tieout_results` and `ops.emitted_log`

Connect to Postgres (via SSM Session Manager and `docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env exec postgres psql -U nse -d nse`) and inspect the divergent hour(s):

```sql
-- Recent T1 tie-out evaluations with divergence or in-flight backlog
SELECT
    hour,
    evaluated_at,
    total_keys,
    terminal_count,
    in_flight_count,
    divergent_count,
    divergence_threshold,
    recon_divergence,
    details
FROM ops.tieout_results
WHERE tieout = 'T1'
  AND hour >= now() - interval '24 hours'
ORDER BY hour DESC;
```

Find the exact unexplained `emitted_key` rows and their `bronze_pointer`s for the affected hour `H`:

```sql
SELECT
    e.emitted_key,
    e.hour,
    e.emitted_at,
    e.sent_at,
    e.state,
    e.emitter,
    e.ingest_path,
    e.source_id,
    e.article_id,
    e.raw_url,
    e.bronze_pointer,
    e.sqs_message_id
FROM ops.emitted_log AS e
WHERE e.hour = '2026-11-30T10:00:00Z'
  AND e.state = 'sent'
  AND NOT EXISTS (
      SELECT 1
      FROM ops.staged_log AS s
      WHERE s.state IN ('intended', 'written')
        AND (
            s.emitted_key = e.emitted_key
            OR (
                e.emitter = 'article_fetcher'
                AND e.article_id IS NOT NULL
                AND s.article_id = e.article_id
                AND COALESCE(s.written_at, s.created_at) >= e.emitted_at
            )
        )
  )
  AND NOT EXISTS (
      SELECT 1
      FROM ops.outcome_log AS o
      WHERE o.emitted_key = e.emitted_key
  )
ORDER BY e.emitted_at ASC;
```

---

## 2. Check DLQs First (`nse-admin dlq redrive`)

If a transient failure or unhandled exception pushed messages to a dead-letter queue, fix the root cause and redrive them (see [`dlq-redrive.md`](dlq-redrive.md)):

```bash
# Dry-run inspection on process and article-fetch DLQs
make admin ARGS="dlq redrive --queue process --dry-run --json"
make admin ARGS="dlq redrive --queue article-fetch --dry-run --json"

# Check worker logs if DLQ depth > 0
make logs SERVICE=processor
make logs SERVICE=article-fetcher

# After deploying any required fix, redrive
make admin ARGS="dlq redrive --queue process --json"
make admin ARGS="dlq redrive --queue article-fetch --json"
```

---

## 3. Check S3 Quarantine (`nse-admin quarantine replay`)

If items failed validation or extraction and landed in S3 quarantine without an `ops.outcome_log` row (or after a parser/extractor fix), inspect and replay quarantine envelopes (see [`quarantine-replay.md`](quarantine-replay.md)):

```bash
# Dry-run quarantine replay for the affected host and UTC date
make admin ARGS="quarantine replay --host <host> --dt <YYYY-MM-DD> --dry-run --json"

# Replay eligible items
make admin ARGS="quarantine replay --host <host> --dt <YYYY-MM-DD> --json"
```

---

## 4. Replay from the S3 Bronze Feed Snapshot (`bronze/v1/kind=feed/...`)

If DLQs and quarantine are empty and `ops.emitted_log` shows `state = 'sent'` with a `bronze_pointer` under `bronze/v1/kind=feed/...` (retention: 30 days), replay from the immutable bronze snapshot:

1. Check that the bronze snapshot exists in S3:
   ```bash
   AWS_PROFILE=news-search-engine-mfa aws s3 ls \
     "s3://<bronze-bucket>/<bronze_pointer>"
   ```
2. Download and inspect the raw feed XML/Atom snapshot (replace `<host>` with the feed URL's normalized hostname):
   ```bash
   AWS_PROFILE=news-search-engine-mfa aws s3 cp \
     "s3://<bronze-bucket>/bronze/v1/kind=feed/host=<host>/dt=<YYYY-MM-DD>/<sha256>.gz" - \
     | gunzip | head -n 40
   ```
3. Re-enqueue `ProcessMessage` payloads to `nse-process` for the missing `emitted_key`s (preserving `source_id`, `raw_url`, `bronze_pointer`, and `emitted_key`).
   - Both `Processor` (`ctl.article_registry`, `ops.staged_log`, and `ops.outcome_log`) and `ArticleIndexer` (`version` check) are **idempotent**, so replaying a feed snapshot never creates duplicates for items that already succeeded.
   - For `emitter = 'article_fetcher'`, verify `bronze/v1/kind=article/host=<host>/dt=<YYYY-MM-DD>/<sha256>.gz` exists and re-enqueue the `kind='article_page'` `ProcessMessage` (or re-enqueue `ArticleFetchMessage` to `nse-article-fetch`).

---

## 5. Re-evaluate and Check Recovery

1. Trigger an immediate tie-out evaluation on the node:
   ```bash
   docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
     lake-committer lake-committer --reconcile
   ```
2. Check that `ops.tieout_results` now reports `divergent_count = 0` and `recon_divergence = false` for hour `H`.
3. Check `/v1/stats` over CloudFront (`"$(make public-url)/v1/stats"`) and confirm the **`nse-recon-divergence`** CloudWatch alarm clears back to `OK`.
