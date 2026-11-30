# Runbook — T1 Intake Reconciliation Remediation

Operational procedure for diagnosing and remediating **T1 (Intake)** reconciliation divergence when emitted items in `ops.emitted_log` fail to reach either `ops.staged_log` (`state = 'written'`) or `ops.outcome_log` within 6 hours ([`docs/architecture.md`](../architecture.md) §5.1, §6).

## When to Use

- The CloudWatch alarm **`Reconciliation divergence`** (`recon_divergence = 1`) fires, or `/v1/stats` reports `recon_divergence: true` on `T1` for an hour `H` (`H + 6h < now`).
- Note that T2 (Serving) is remediated automatically by `lake-committer` via index queue replay, and T3 (Lake) is remediated via `nse-admin lake replay --hour H`. **T1 requires operator inspection** before replaying.

---

## 1. Inspect `ops.tieout_results` and `ops.emitted_log`

Connect to Postgres (via SSM port-forward or `docker compose exec postgres psql -U nse -d nse`) and inspect the divergent hour(s):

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

If a transient failure or unhandled exception pushed messages to a dead-letter queue, redrive them after fixing the root cause (see [`dlq-redrive.md`](dlq-redrive.md)):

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

If items failed validation or extraction and were quarantined without an `ops.outcome_log` row (or after a parser/extractor fix), inspect and replay quarantine envelopes (see [`quarantine-replay.md`](quarantine-replay.md)):

```bash
# Dry-run quarantine replay for the affected host and UTC date
make admin ARGS="quarantine replay --host <host> --dt <YYYY-MM-DD> --dry-run --json"

# Replay eligible items
make admin ARGS="quarantine replay --host <host> --dt <YYYY-MM-DD> --json"
```

---

## 4. Replay from the S3 Bronze Feed Snapshot (`bronze/v1/kind=feed/...`)

If the DLQs and quarantine are empty and `ops.emitted_log` shows `state = 'sent'` with a `bronze_pointer` under `bronze/v1/kind=feed/...` (retention: 30 days), replay directly from the immutable bronze feed snapshot:

1. Verify the bronze snapshot exists in S3:
   ```bash
   AWS_PROFILE=news-search-engine-mfa aws s3 ls \
     "s3://<bronze-bucket>/<bronze_pointer>"
   ```
2. Download and inspect the raw feed XML/Atom snapshot:
   ```bash
   AWS_PROFILE=news-search-engine-mfa aws s3 cp \
     "s3://<bronze-bucket>/bronze/v1/kind=feed/source=<source_id>/dt=<YYYY-MM-DD>/<sha256>.xml.gz" - \
     | gunzip | head -n 40
   ```
3. Re-enqueue `ProcessMessage` payloads to `nse-process` for the missing `emitted_key`s (preserving `source_id`, `raw_url`, `bronze_pointer`, and `emitted_key`).
   - Both `Processor` (`ctl.article_registry` + `ops.staged_log` + `ops.outcome_log`) and `ArticleIndexer` (`version` check) are **idempotent**, so replaying an entire feed snapshot or a subset of `emitted_key`s will not create duplicates for items that already succeeded.
   - For `emitter = 'article_fetcher'`, verify `bronze/v1/kind=article/...` exists and re-enqueue the `kind='article_page'` `ProcessMessage` (or re-enqueue `ArticleFetchMessage` to `nse-article-fetch`).

---

## 5. Re-evaluate and Verify Recovery

1. Trigger an immediate tie-out evaluation on the `lake-committer` service:
   ```bash
   uv run nse lake-committer --reconcile
   ```
2. Confirm `ops.tieout_results` now shows `divergent_count = 0` and `recon_divergence = false` for hour `H`.
3. Check `/v1/stats` (via `make tunnel`) and confirm the **`Reconciliation divergence`** CloudWatch alarm clears back to `OK`.
