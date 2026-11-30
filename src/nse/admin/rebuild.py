"""Admin rebuild/restore operations for `serve.articles` and `ctl` schema (Invariant 5, §4.4)."""

from __future__ import annotations

import gzip
import shutil
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Protocol

import psycopg
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import BooleanExpression, GreaterThanOrEqual

from nse.config import get_settings
from nse.db.blocklist import is_blocked
from nse.db.partitions import ensure_week_partition
from nse.lake.catalog import load_iceberg_catalog
from nse.lake.tables import ensure_silver_tables
from nse.local_stack import create_s3_client
from nse.seeds import SeedConfig, load_seed_config
from nse.staging.commit import assert_no_open_transaction
from nse.staging.keys import coerce_utc_datetime
from nse.workers.indexer import format_halfvec_literal, upsert_serve_article

CTL_DUMPS_PREFIX: Final[str] = "ctl-dumps/"


class S3CtlRestoreClient(Protocol):
    """Minimal S3 client interface for listing and downloading `ctl` dumps."""

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str = ...,
        ContinuationToken: str = ...,
    ) -> Any: ...

    def get_object(self, *, Bucket: str, Key: str) -> Any: ...


@dataclass(frozen=True, slots=True)
class ServeRebuildResult:
    """Outcome of rebuilding `serve.articles` from `silver.articles` and `silver.article_bodies`."""

    cutoff_day: date
    silver_articles_scanned: int
    deduplicated_articles: int
    skipped_blocked: int
    partitions_ensured: tuple[str, ...]
    rows_rebuilt: int
    rows_with_body_fts: int
    dry_run: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "cutoff_day": self.cutoff_day.isoformat(),
            "silver_articles_scanned": self.silver_articles_scanned,
            "deduplicated_articles": self.deduplicated_articles,
            "skipped_blocked": self.skipped_blocked,
            "partitions_ensured": list(self.partitions_ensured),
            "rows_rebuilt": self.rows_rebuilt,
            "rows_with_body_fts": self.rows_with_body_fts,
            "dry_run": self.dry_run,
        }


@dataclass(frozen=True, slots=True)
class CtlRestoreResult:
    """Outcome of restoring the `ctl` Postgres schema from an S3 `.sql.gz` dump."""

    bucket: str
    key: str
    compressed_bytes: int
    uncompressed_bytes: int
    restored: bool
    dry_run: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket": self.bucket,
            "key": self.key,
            "compressed_bytes": self.compressed_bytes,
            "uncompressed_bytes": self.uncompressed_bytes,
            "restored": self.restored,
            "dry_run": self.dry_run,
        }


def _gte_expr(column: str, value: Any) -> BooleanExpression:
    expr: BooleanExpression = GreaterThanOrEqual(column, value)  # type: ignore[call-arg, arg-type]
    return expr


def _coerce_date(value: Any) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _coerce_datetime(value: Any) -> datetime:
    if isinstance(value, datetime):
        return coerce_utc_datetime(value, field_name="timestamp")
    return coerce_utc_datetime(datetime.fromisoformat(str(value)), field_name="timestamp")


def _coerce_optional_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    return _coerce_datetime(value)


def _is_article_blocked(conn: psycopg.Connection[Any], row: dict[str, Any]) -> bool:
    raw_url = str(row["raw_url"])
    url_host = row.get("url_host")
    hosts = [str(url_host)] if url_host else None
    if is_blocked(conn, raw_url, publisher_hosts=hosts):
        return True
    canonical_url = row.get("canonical_url")
    if canonical_url and str(canonical_url) != raw_url:
        return is_blocked(conn, str(canonical_url), publisher_hosts=hosts)
    return False


def rebuild_serve_from_silver(
    conn: psycopg.Connection[Any],
    catalog: Catalog,
    *,
    seed_config: SeedConfig,
    namespace: str = "silver",
    serve_retention_days: int = 30,
    now: datetime | None = None,
    dry_run: bool = False,
) -> ServeRebuildResult:
    """Rebuild `serve.articles` from `silver.articles` + `silver.article_bodies` (Invariant 5).

    Never modifies any table in `ctl.*`, so `ctl.api_keys`, `ctl.blocklist`,
    `ctl.article_registry`, and `ctl.url_aliases` survive untouched.
    """
    if isinstance(serve_retention_days, bool) or serve_retention_days < 1:
        raise ValueError(f"serve_retention_days must be >= 1, got {serve_retention_days!r}")
    assert_no_open_transaction(conn)

    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    cutoff_day = now_utc.date() - timedelta(days=serve_retention_days)

    tables = ensure_silver_tables(catalog, namespace)
    articles_table = tables["articles"]
    bodies_table = tables["article_bodies"]
    articles_table.refresh()
    bodies_table.refresh()

    articles_rows: list[dict[str, Any]] = []
    if articles_table.current_snapshot() is not None:
        articles_rows = (
            articles_table.scan(row_filter=_gte_expr("published_day", cutoff_day))
            .to_arrow()
            .to_pylist()
        )

    bodies_lookup: dict[tuple[str, str], str] = {}
    if bodies_table.current_snapshot() is not None:
        body_rows = (
            bodies_table.scan(row_filter=_gte_expr("published_day", cutoff_day))
            .to_arrow()
            .to_pylist()
        )
        for brow in body_rows:
            art_id = brow.get("article_id")
            c_hash = brow.get("content_hash")
            b_text = brow.get("body_text")
            if art_id and c_hash and b_text:
                bodies_lookup[(str(art_id), str(c_hash))] = str(b_text)

    # Deduplicate by article_id, keeping highest version.
    latest_by_id: dict[str, dict[str, Any]] = {}
    for row in articles_rows:
        art_id = str(row["article_id"])
        version = int(row["version"])
        existing = latest_by_id.get(art_id)
        if existing is None or version > int(existing["version"]):
            latest_by_id[art_id] = row

    surviving_rows: list[dict[str, Any]] = []
    skipped_blocked = 0
    for row in latest_by_id.values():
        if _is_article_blocked(conn, row):
            skipped_blocked += 1
            continue
        surviving_rows.append(row)

    rows_with_body_fts = sum(
        1
        for row in surviving_rows
        if row.get("content_hash")
        and (str(row["article_id"]), str(row["content_hash"])) in bodies_lookup
    )

    if dry_run:
        return ServeRebuildResult(
            cutoff_day=cutoff_day,
            silver_articles_scanned=len(articles_rows),
            deduplicated_articles=len(latest_by_id),
            skipped_blocked=skipped_blocked,
            partitions_ensured=(),
            rows_rebuilt=0,
            rows_with_body_fts=rows_with_body_fts,
            dry_run=True,
        )

    # Ensure weekly partitions exist for every published_day being restored.
    distinct_days = sorted({_coerce_date(row["published_day"]) for row in surviving_rows})
    ensured_partitions: list[str] = []
    seen_partitions: set[str] = set()
    for day in distinct_days:
        part_name = ensure_week_partition(conn, day)
        if part_name not in seen_partitions:
            seen_partitions.add(part_name)
            ensured_partitions.append(part_name)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE serve.articles;")
        for row in surviving_rows:
            art_id = str(row["article_id"])
            content_hash = str(row["content_hash"]) if row.get("content_hash") else None
            body_text = (
                bodies_lookup.get((art_id, content_hash)) if content_hash is not None else None
            )
            lang = str(row["lang"])
            ts_config = seed_config.get_language_config(lang).ts_config
            embedding_literal = format_halfvec_literal(row["embedding"])
            categories = [str(c) for c in (row.get("categories") or [])]

            upsert_serve_article(
                cur,
                article_id=art_id,
                published_day=_coerce_date(row["published_day"]),
                version=int(row["version"]),
                schema_version=int(row["schema_version"]),
                raw_url=str(row["raw_url"]),
                canonical_url=str(row["canonical_url"]) if row.get("canonical_url") else None,
                url_host=str(row["url_host"]) if row.get("url_host") else None,
                source_id=str(row["source_id"]),
                feed_guid=str(row["feed_guid"]) if row.get("feed_guid") else None,
                categories=categories,
                lang=lang,
                lang_confidence=float(row["lang_confidence"]),
                lang_source=str(row["lang_source"]),
                title=str(row["title"]),
                summary=str(row["summary"]) if row.get("summary") is not None else None,
                summary_source=str(row["summary_source"]),
                published_at=_coerce_datetime(row["published_at"]),
                published_at_source=str(row["published_at_source"]),
                updated_at=_coerce_optional_datetime(row.get("updated_at")),
                first_seen_at=_coerce_datetime(row["first_seen_at"]),
                fetched_at=_coerce_optional_datetime(row.get("fetched_at")),
                staged_at=_coerce_datetime(row["staged_at"]),
                content_hash=content_hash,
                content_quality=int(row["content_quality"]),
                tdm_reserved=bool(row.get("tdm_reserved", False)),
                ingest_path=str(row["ingest_path"]),
                bronze_pointer=str(row["bronze_pointer"]),
                feed_bronze_pointer=(
                    str(row["feed_bronze_pointer"]) if row.get("feed_bronze_pointer") else None
                ),
                embedding_literal=embedding_literal,
                embedding_model=str(row["embedding_model"]),
                embedding_input=str(row["embedding_input"]),
                ts_config=ts_config,
                body_text=body_text,
                pipeline_version=str(row["pipeline_version"]),
            )

    return ServeRebuildResult(
        cutoff_day=cutoff_day,
        silver_articles_scanned=len(articles_rows),
        deduplicated_articles=len(latest_by_id),
        skipped_blocked=skipped_blocked,
        partitions_ensured=tuple(ensured_partitions),
        rows_rebuilt=len(surviving_rows),
        rows_with_body_fts=rows_with_body_fts,
        dry_run=False,
    )


def run_rebuild_serve(
    *,
    days: int | None = None,
    dry_run: bool = False,
    database_url: str | None = None,
) -> ServeRebuildResult:
    """Load settings/catalog/seeds and execute `rebuild_serve_from_silver`."""
    cfg = get_settings()
    resolved_db_url = database_url.strip() if database_url else cfg.database_url
    if not resolved_db_url:
        raise ValueError("database_url must be non-empty")
    retention_days = days if days is not None else cfg.serve_retention_days
    seed_config = load_seed_config(cfg.seeds_dir)
    catalog = load_iceberg_catalog(cfg)
    with psycopg.connect(resolved_db_url) as conn:
        return rebuild_serve_from_silver(
            conn,
            catalog,
            seed_config=seed_config,
            namespace=cfg.iceberg_namespace,
            serve_retention_days=retention_days,
            dry_run=dry_run,
        )


def select_latest_ctl_dump_key(
    s3_client: S3CtlRestoreClient,
    *,
    lake_bucket: str,
    prefix: str = CTL_DUMPS_PREFIX,
) -> str:
    """List `ctl-dumps/` in S3 and return the latest `.sql.gz` dump key."""
    if not lake_bucket or not lake_bucket.strip():
        raise ValueError("lake_bucket must be non-empty")

    bucket = lake_bucket.strip()
    candidates: list[tuple[datetime, str]] = []
    continuation_token: str | None = None

    while True:
        resp = (
            s3_client.list_objects_v2(
                Bucket=bucket,
                Prefix=prefix,
                ContinuationToken=continuation_token,
            )
            if continuation_token is not None
            else s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
        )
        for obj in resp.get("Contents", []):
            obj_key = str(obj.get("Key", ""))
            if not obj_key.endswith(".sql.gz"):
                continue
            raw_lm = obj.get("LastModified")
            last_modified = (
                coerce_utc_datetime(raw_lm, field_name="LastModified")
                if isinstance(raw_lm, datetime)
                else datetime.min.replace(tzinfo=UTC)
            )
            candidates.append((last_modified, obj_key))
        if not resp.get("IsTruncated"):
            break
        continuation_token = resp.get("NextContinuationToken")

    if not candidates:
        raise ValueError(f"No ctl dump objects (*.sql.gz) found under s3://{bucket}/{prefix}")

    candidates.sort(key=lambda item: (item[0], item[1]))
    return candidates[-1][1]


def _normalize_dump_key(key: str, lake_bucket: str) -> str:
    cleaned = key.strip()
    if not cleaned:
        raise ValueError("--key must be a non-empty string")
    s3_prefix = f"s3://{lake_bucket}/"
    if cleaned.startswith(s3_prefix):
        cleaned = cleaned[len(s3_prefix) :]
    elif cleaned.startswith("s3://"):
        without_scheme = cleaned.removeprefix("s3://")
        _, _, remainder = without_scheme.partition("/")
        cleaned = remainder
    if not cleaned:
        raise ValueError(f"Invalid S3 dump key: {key!r}")
    return cleaned


def _strip_psql_restrict_lines(raw_sql: str) -> str:
    """Strip PG17-only pg_dump directives (`\\restrict`, `transaction_timeout`) for PG16."""
    filtered: list[str] = []
    for line in raw_sql.splitlines(keepends=True):
        stripped = line.lstrip()
        if stripped.startswith(("\\restrict ", "\\unrestrict ")):
            continue
        if stripped.upper().startswith("SET TRANSACTION_TIMEOUT ="):
            continue
        filtered.append(line)
    return "".join(filtered)


def _fetch_and_drop_cross_schema_ctl_fks(database_url: str) -> list[tuple[str, str, str, str]]:
    """Temporarily drop FKs from non-ctl schemas (e.g. ops.staged_log) referencing ctl.*."""
    dropped: list[tuple[str, str, str, str]] = []
    with psycopg.connect(database_url, autocommit=True) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                rn.nspname,
                rc.relname,
                con.conname,
                pg_get_constraintdef(con.oid)
            FROM pg_constraint AS con
            JOIN pg_class AS rc ON rc.oid = con.conrelid
            JOIN pg_namespace AS rn ON rn.oid = rc.relnamespace
            JOIN pg_class AS fc ON fc.oid = con.confrelid
            JOIN pg_namespace AS fn ON fn.oid = fc.relnamespace
            WHERE con.contype = 'f'
              AND fn.nspname = 'ctl'
              AND rn.nspname <> 'ctl'
            ORDER BY rn.nspname, rc.relname, con.conname;
            """
        )
        rows = cur.fetchall()
        for schema_name, table_name, con_name, con_def in rows:
            s_name = str(schema_name)
            t_name = str(table_name)
            c_name = str(con_name)
            c_def = str(con_def)
            cur.execute(f'ALTER TABLE "{s_name}"."{t_name}" DROP CONSTRAINT IF EXISTS "{c_name}";')
            dropped.append((s_name, t_name, c_name, c_def))
    return dropped


def _readd_cross_schema_ctl_fks(
    database_url: str,
    fks: list[tuple[str, str, str, str]],
) -> None:
    """Re-attach cross-schema FKs referencing ctl.* after restore."""
    if not fks:
        return
    with psycopg.connect(database_url, autocommit=True) as conn, conn.cursor() as cur:
        for schema_name, table_name, con_name, con_def in fks:
            cur.execute(
                f'ALTER TABLE "{schema_name}"."{table_name}" '
                f'ADD CONSTRAINT "{con_name}" {con_def} NOT VALID;'
            )


def _default_psql_runner(database_url: str, raw_sql: str) -> None:
    dropped_fks = _fetch_and_drop_cross_schema_ctl_fks(database_url)
    try:
        if shutil.which("psql") is not None:
            proc = subprocess.run(
                ["psql", "--single-transaction", "--set=ON_ERROR_STOP=1", database_url],
                input=_strip_psql_restrict_lines(raw_sql),
                text=True,
                capture_output=True,
            )
            if proc.returncode != 0:
                raise RuntimeError(
                    f"psql restore failed (exit_code={proc.returncode}): {proc.stderr.strip()}"
                )
            return

        # Pure-psycopg fallback when psql binary is unavailable (e.g. minimal test hosts).
        _execute_sql_script_with_psycopg(database_url, _strip_psql_restrict_lines(raw_sql))
    finally:
        _readd_cross_schema_ctl_fks(database_url, dropped_fks)


def _execute_sql_script_with_psycopg(database_url: str, raw_sql: str) -> None:
    """Execute a pg_dump SQL script via psycopg when `psql` is not installed."""
    lines = raw_sql.splitlines(keepends=True)
    with psycopg.connect(database_url, autocommit=True) as conn, conn.cursor() as cur:
        idx = 0
        stmt_buf: list[str] = []
        while idx < len(lines):
            line = lines[idx]
            stripped = line.strip()
            if stripped.startswith("\\") and stripped != "\\.":
                idx += 1
                continue
            stmt_buf.append(line)
            if stripped.endswith(";"):
                stmt = "".join(stmt_buf).strip()
                stmt_buf.clear()
                if stmt:
                    if stmt.upper().startswith("COPY ") and stmt.upper().endswith("FROM STDIN;"):
                        idx += 1
                        copy_lines: list[str] = []
                        while idx < len(lines) and lines[idx].strip() != "\\.":
                            copy_lines.append(lines[idx])
                            idx += 1
                        with cur.copy(stmt.rstrip(";")) as copy:
                            if copy_lines:
                                copy.write("".join(copy_lines))
                    else:
                        cur.execute(stmt)
            idx += 1
        leftover = "".join(stmt_buf).strip()
        if leftover:
            cur.execute(leftover)


def restore_ctl_from_s3(
    database_url: str,
    s3_client: S3CtlRestoreClient,
    *,
    lake_bucket: str,
    key: str | None = None,
    dry_run: bool = False,
    psql_runner: Callable[[str, str], None] | None = None,
) -> CtlRestoreResult:
    """Restore the `ctl` Postgres schema from an S3 `.sql.gz` dump (§4.4, §6)."""
    if not database_url or not database_url.strip():
        raise ValueError("database_url must be non-empty")
    if not lake_bucket or not lake_bucket.strip():
        raise ValueError("lake_bucket must be non-empty")

    bucket = lake_bucket.strip()
    resolved_key = (
        _normalize_dump_key(key, bucket)
        if key is not None
        else select_latest_ctl_dump_key(s3_client, lake_bucket=bucket)
    )

    resp = s3_client.get_object(Bucket=bucket, Key=resolved_key)
    compressed = bytes(resp["Body"].read())
    raw_bytes = gzip.decompress(compressed)
    raw_sql = raw_bytes.decode("utf-8")
    if not raw_sql.strip():
        raise ValueError(f"Downloaded ctl dump s3://{bucket}/{resolved_key} is empty")

    if dry_run:
        return CtlRestoreResult(
            bucket=bucket,
            key=resolved_key,
            compressed_bytes=len(compressed),
            uncompressed_bytes=len(raw_bytes),
            restored=False,
            dry_run=True,
        )

    runner = psql_runner if psql_runner is not None else _default_psql_runner
    runner(database_url.strip(), raw_sql)

    return CtlRestoreResult(
        bucket=bucket,
        key=resolved_key,
        compressed_bytes=len(compressed),
        uncompressed_bytes=len(raw_bytes),
        restored=True,
        dry_run=False,
    )


def run_restore_ctl(
    *,
    key: str | None = None,
    dry_run: bool = False,
    database_url: str | None = None,
) -> CtlRestoreResult:
    """Load settings/S3 client and execute `restore_ctl_from_s3`."""
    cfg = get_settings()
    resolved_db_url = database_url.strip() if database_url else cfg.database_url
    if not resolved_db_url:
        raise ValueError("database_url must be non-empty")
    s3_client = create_s3_client(cfg)
    return restore_ctl_from_s3(
        resolved_db_url,
        s3_client,
        lake_bucket=cfg.lake_bucket,
        key=key,
        dry_run=dry_run,
    )


__all__ = [
    "CTL_DUMPS_PREFIX",
    "CtlRestoreResult",
    "S3CtlRestoreClient",
    "ServeRebuildResult",
    "rebuild_serve_from_silver",
    "restore_ctl_from_s3",
    "run_rebuild_serve",
    "run_restore_ctl",
    "select_latest_ctl_dump_key",
]
