# Runbook — Quarantine Replay (`nse-admin quarantine replay`)

Operational procedure for inspecting invalid inputs in S3 quarantine and replaying them after a parser, extractor, or validation fix ([`docs/architecture.md`](../architecture.md) D8, §4.4, §5.1).

## When to Use

- An input failed Phase 1/2 validation or HTML extraction (`unparsable_xml`, `missing_title`, `invalid_url`, `absurd_date`, `encoding_error`, `empty_extraction`, `schema_validation_failed`) and was routed to `s3://<quarantine-bucket>/quarantine/v1/host={host}/dt={yyyy-mm-dd}/{sha256}.json`.
- A parser, extractor, or seed fix has been deployed (see [`deploy-and-rollback.md`](deploy-and-rollback.md)) and you want to re-enqueue the affected `ProcessMessage` payloads.

> Quarantine objects have a 30-day S3 lifecycle (§4.4). Entries without a `replay_message` (for example raw feed XML envelopes) are skipped as `skipped_unreplayable` and should be re-polled or replayed from bronze.

---

## 1. Inspect Quarantine Envelopes First

Check counts and sample objects before replaying:

```bash
# List recent quarantine objects for a host or date
AWS_PROFILE=news-search-engine-mfa aws s3 ls \
  "s3://<quarantine-bucket>/quarantine/v1/host=<host>/dt=<YYYY-MM-DD>/"

# Inspect one quarantine envelope
AWS_PROFILE=news-search-engine-mfa aws s3 cp \
  "s3://<quarantine-bucket>/quarantine/v1/host=<host>/dt=<YYYY-MM-DD>/<sha256>.json" - | jq .
```

Every processor quarantine envelope contains:
- `reason_code`, `stage`, `ingest_path`, `source_id`, `host`, `raw_url`, `article_id`
- `bronze_pointer`, `quarantine_pointer`, `error`, `quarantined_at`
- `replay_message` (the original serialized `ProcessMessage`) and `replay_queue`

---

## 2. Dry-Run Replay

Always run `--dry-run` first to verify matched object count, `ctl.blocklist` filtering (§4.4), and replayability without modifying SQS:

```bash
# Remote on the EC2 node via SSM (recommended)
make admin ARGS="quarantine replay --host <host> --dt <YYYY-MM-DD> --dry-run --json"

# Or locally against the local stack
uv run nse-admin quarantine replay --host <host> --dt <YYYY-MM-DD> --dry-run --json
```

Verify in the JSON output:
- `inspected`: total matching objects read
- `would_replay`: eligible replayable items not in `ctl.blocklist`
- `skipped_blocked`: items suppressed because their host or URL is in `ctl.blocklist` (§4.4 takedown safety)
- `skipped_unreplayable`: envelopes missing a valid `replay_message`

---

## 3. Execute Replay

Run without `--dry-run` using `--host`, `--dt`, `--prefix`, `--key`, and/or `--limit`:

```bash
# Replay all items for a host on a specific UTC date
make admin ARGS="quarantine replay --host www.bbc.co.uk --dt 2026-11-30 --json"

# Replay a single quarantine key
make admin ARGS="quarantine replay --key quarantine/v1/host=www.bbc.co.uk/dt=2026-11-30/<sha256>.json --json"

# Replay with a custom prefix and batch cap
make admin ARGS="quarantine replay --prefix quarantine/v1/host=www.lemonde.fr/ --limit 100 --json"
```

Common flags:
- `--prefix <prefix>`: explicit S3 key prefix under `quarantine/v1/`
- `--key <key>`: single S3 key (or `s3://` URI)
- `--host <host>`: filter by normalized hostname
- `--dt <YYYY-MM-DD>`: filter by UTC quarantine date
- `--queue <name>`: target SQS queue (`process`, `article-fetch`, `index-live`, `index-backfill`, or full queue name; defaults to `nse-process`)
- `--limit <N>`: cap the number of S3 objects inspected
- `--dry-run`: evaluate without sending SQS messages
- `--json`: emit machine-readable JSON

---

## 4. Verify After Replay

1. Tail processor logs to confirm replayed items stage cleanly:
   ```bash
   make logs SERVICE=processor
   ```
2. Check `/v1/stats` (via `make tunnel`) and verify `silver.rejections` / `ops.reason_counts` do not spike again for the fixed reason code.
3. Run `make smoke` if you deployed a fix immediately beforehand.
