# Runbook — DLQ Redrive (`nse-admin dlq redrive`)

Operational procedure for inspecting and redriving poison messages from an SQS dead-letter queue back to its source queue after fixing the underlying failure ([`docs/architecture.md`](../architecture.md) D8, §6).

## When to Use

- The CloudWatch alarm **`DLQ not empty`** (`ApproximateNumberOfMessagesVisible > 0` on any DLQ for 5 min) fires, or `make smoke` reports non-zero DLQ depth.
- Only transient failures or unhandled exceptions (`failed` outcome) reach a DLQ after `maxReceiveCount = 5` receives (retention: 14 days). Expected drops (`filtered`) and malformed inputs (`invalid`) never reach the DLQ.

Supported queue pairs:
- `process` (`nse-process-dlq` → `nse-process`)
- `article-fetch` (`nse-article-fetch-dlq` → `nse-article-fetch`)
- `index-live` (`nse-index-live-dlq` → `nse-index-live`)
- `index-backfill` (`nse-index-backfill-dlq` → `nse-index-backfill`)

---

## 1. Diagnose Root Cause Before Redriving

**Never redrive blindly** — if the bug is still live, messages will fail 5 more times and return to the DLQ.

1. Check service logs for the failing worker (`processor`, `article-fetcher`, or `indexer`):
   ```bash
   make logs SERVICE=processor
   make logs SERVICE=article-fetcher
   make logs SERVICE=indexer
   ```
2. Inspect DLQ depth and sample messages with `--dry-run` (messages stay in the DLQ):
   ```bash
   make admin ARGS="dlq redrive --queue process --dry-run --json"
   ```
3. Fix and deploy the root cause (see [`deploy-and-rollback.md`](deploy-and-rollback.md)).

---

## 2. Redrive Messages to the Source Queue

Test with a small batch first (`--max-messages`), then drain the rest:

```bash
# Canary redrive of 5 messages
make admin ARGS="dlq redrive --queue process --max-messages 5 --json"

# Watch logs to confirm the canary batch succeeds
make logs SERVICE=processor

# Redrive all remaining messages from the DLQ
make admin ARGS="dlq redrive --queue process --json"
```

Other supported queues:

```bash
make admin ARGS="dlq redrive --queue article-fetch --json"
make admin ARGS="dlq redrive --queue index-live --json"
make admin ARGS="dlq redrive --queue index-backfill --json"
```

JSON output fields:
- `source_queue`: target source queue name (e.g. `nse-process`)
- `dlq_queue`: source DLQ name (e.g. `nse-process-dlq`)
- `dry_run`: `true` if no messages were moved
- `inspected`: number of messages read from the DLQ
- `redriven`: number of messages sent to `source_queue` and deleted from `dlq_queue`
- `would_redrive`: count of messages eligible for redrive
- `remaining_approximate`: approximate visible messages left in the DLQ after the run

---

## 3. Verify Recovery

1. Run `make smoke` and confirm all 4 DLQs report `0` visible and `0` in-flight messages.
2. Confirm the **`DLQ not empty`** CloudWatch alarm clears back to `OK`.
3. Check `/v1/stats` (via `make tunnel`) for any residual reconciliation divergence (T1 / T2).
