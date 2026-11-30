# Runbook — Rebuilding `serve.articles` from Silver (`nse-admin rebuild serve`)

Operational procedure for rebuilding the disposable `serve.articles` serving projection from the silver Iceberg lake ([`docs/architecture.md`](../architecture.md) Invariant 5, D11, §4.4).

## When to Use

- Postgres `serve.articles` is corrupted, accidentally truncated, or needs a full index/FTS rebuild.
- Recovering the serving projection on a fresh or replaced EC2 node after `ctl` is restored.

## Guarantees & Fidelity

- **API keys & control plane are untouched**: `ctl.api_keys`, `ctl.blocklist`, `ctl.article_registry`, `ctl.url_aliases`, `ctl.feed_poll_state`, and `ctl.host_state` are never modified by `nse-admin rebuild serve`.
- **Full-fidelity within the body retention window (30 days)**: `silver.article_bodies` is retained for `NSE_LAKE_BODIES_RETENTION_DAYS` (30 days), matching `NSE_SERVE_RETENTION_DAYS` (30 days). Within this window, `search_tsv` is rebuilt with full `title` (A) + `summary` (B) + `body_text` (C) FTS weights and stored `halfvec(384)` embeddings.
- **Late rebuilds (> 30 days)**: If `--days` exceeds `NSE_LAKE_BODIES_RETENTION_DAYS`, rows older than the body retention window are still recovered from `title`, `summary`, and the stored embedding, without body FTS.
- **Takedown enforcement**: Any URL or host present in `ctl.blocklist` is skipped during rebuild.

---

## 1. Dry Run (Inspect Counts Before Modifying Postgres)

Run via SSM on the node (`make admin` or inside the `api`/`indexer` container):

```bash
make admin ARGS="rebuild serve --dry-run --json"
```

Or directly inside the container:

```bash
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm --no-deps \
  api admin rebuild serve --dry-run --json
```

Verify `silver_articles_scanned`, `deduplicated_articles`, `skipped_blocked`, and `rows_with_body_fts` look reasonable.

---

## 2. Pause Writers (Recommended for Clean Cutover)

Stop `indexer` so no concurrent writes race with `TRUNCATE TABLE serve.articles`:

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

## 4. Restart `indexer` and Verify

1. **Restart `indexer`**:
   ```bash
   docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env start indexer
   ```
2. **Verify API keys still authenticate and `/v1/search` returns results** (via `make tunnel`):
   ```bash
   make tunnel
   # In another terminal:
   curl -s -H "Authorization: Bearer <api-key>" \
     "http://localhost:8000/v1/search?q=economy&limit=5" | jq '.total, (.results | length)'
   ```
3. **Verify row count and partitions in Postgres**:
   ```sql
   SELECT COUNT(*) AS total_rows, MIN(published_day), MAX(published_day)
   FROM serve.articles;
   ```
