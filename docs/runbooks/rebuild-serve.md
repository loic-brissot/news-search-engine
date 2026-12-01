# Runbook — Rebuilding `serve.articles` from Silver (`nse-admin rebuild serve`)

Operational procedure for rebuilding the disposable `serve.articles` serving projection from the silver Iceberg lake ([`docs/architecture.md`](../architecture.md) Invariant 5, D11, §4.4).

## When to Use

- `serve.articles` is corrupted, accidentally truncated, or needs a full index/FTS rebuild.
- Recovering the serving projection on a fresh or replaced EC2 node after restoring `ctl`.

## Guarantees and Fidelity

- **API keys and control plane stay intact**: `nse-admin rebuild serve` never modifies `ctl.api_keys`, `ctl.blocklist`, `ctl.article_registry`, `ctl.url_aliases`, `ctl.feed_poll_state`, or `ctl.host_state`.
- **Full fidelity inside the 30-day body retention window**: `silver.article_bodies` keeps bodies for `NSE_LAKE_BODIES_RETENTION_DAYS` (30 days), matching `NSE_SERVE_RETENTION_DAYS` (30 days). Within 30 days, `search_tsv` rebuilds with full `title` (A), `summary` (B), and `body_text` (C) weights plus stored `halfvec(384)` embeddings.
- **Late rebuilds (> 30 days)**: When `--days` exceeds `NSE_LAKE_BODIES_RETENTION_DAYS`, rows older than 30 days recover from `title`, `summary`, and the stored embedding without body FTS.
- **Takedown enforcement**: Rebuild skips any URL or host present in `ctl.blocklist`.

---

## 1. Dry Run (Inspect Counts Before Modifying Postgres)

Run via SSM on the node (`make admin` or inside the `api` container):

```bash
make admin ARGS="rebuild serve --dry-run --json"
```

Or run directly on the node:

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
  api admin rebuild serve --dry-run --json
```

Check that `silver_articles_scanned`, `deduplicated_articles`, `skipped_blocked`, and `rows_with_body_fts` match expectations.

---

## 2. Pause Writers (Recommended for Clean Cutover)

Stop `indexer` so concurrent writes do not race with `TRUNCATE TABLE serve.articles`:

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env stop indexer
```

---

## 3. Execute Rebuild

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
  api admin rebuild serve --json
```

Optional flags:
- `--days N` — override the serving retention window (defaults to `NSE_SERVE_RETENTION_DAYS`, `30`).
- `--database-url ...` — override `NSE_DATABASE_URL`.

---

## 4. Restart `indexer` and Check Results

1. **Restart `indexer`**:
   ```bash
   docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env start indexer
   ```
2. **Check that API keys authenticate and `/v1/search` returns results** (via CloudFront):
   ```bash
   PUBLIC_URL="$(make public-url)"
   curl -fsS -H "Authorization: Bearer <api-key>" \
     "${PUBLIC_URL}/v1/search?q=economy&limit=5" | jq '.total_candidates, (.results | length)'
   ```
3. **Check row count and partitions in Postgres**:
   ```sql
   SELECT COUNT(*) AS total_rows, MIN(published_day), MAX(published_day)
   FROM serve.articles;
   ```
