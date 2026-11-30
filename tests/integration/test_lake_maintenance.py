"""Integration tests for daily lake maintenance (TASK-34 ACs #1-#5)."""

from __future__ import annotations

import gzip
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.io.pyarrow import schema_to_pyarrow

from nse.config import Settings
from nse.lake.maintenance import (
    compact_table_partition,
    dump_ctl_schema_to_s3,
    enforce_table_retention,
    expire_local_table_snapshots,
    run_daily_maintenance,
)
from nse.lake.tables import (
    SILVER_TABLE_NAMES,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


def _unit_embedding() -> list[float]:
    vec = [0.0] * 384
    vec[0] = 1.0
    return vec


def _make_article_row(
    article_id: str,
    day: date,
    *,
    version: int = 1,
) -> dict[str, Any]:
    ts = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
    return {
        "article_id": article_id,
        "published_day": day,
        "version": version,
        "schema_version": 1,
        "raw_url": f"https://example.com/{article_id}",
        "canonical_url": f"https://example.com/{article_id}",
        "url_host": "example.com",
        "source_id": "bbc-news",
        "feed_guid": article_id,
        "categories": ["news"],
        "lang": "en",
        "lang_confidence": 0.99,
        "lang_source": "detected",
        "title": f"Article {article_id}",
        "summary": "Summary text",
        "summary_source": "rss",
        "published_at": ts,
        "published_at_source": "rss",
        "updated_at": None,
        "first_seen_at": ts,
        "fetched_at": ts,
        "staged_at": ts,
        "content_hash": f"hash-{article_id}",
        "content_quality": 3,
        "tdm_reserved": False,
        "ingest_path": "live",
        "bronze_pointer": f"s3://nse-bronze/bronze/v1/{article_id}.gz",
        "feed_bronze_pointer": None,
        "embedding": _unit_embedding(),
        "embedding_model": "intfloat/multilingual-e5-small",
        "embedding_input": "title_body",
        "pipeline_version": "0.1.0",
    }


def _make_body_row(article_id: str, day: date) -> dict[str, Any]:
    ts = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
    return {
        "article_id": article_id,
        "published_day": day,
        "content_hash": f"hash-{article_id}",
        "body_text": f"Body text for {article_id} " * 20,
        "staged_at": ts,
        "schema_version": 1,
    }


def _make_alias_row(alias_hash: str, article_id: str, day: date) -> dict[str, Any]:
    ts = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
    return {
        "alias_hash": alias_hash,
        "url": f"https://example.com/{alias_hash}",
        "kind": "raw",
        "article_id": article_id,
        "created_at": ts,
        "schema_version": 1,
    }


def _make_fetch_log_row(fetch_id: str, day: date) -> dict[str, Any]:
    ts = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
    return {
        "fetch_id": fetch_id,
        "fetch_day": day,
        "fetched_at": ts,
        "kind": "article",
        "source_id": "bbc-news",
        "host": "example.com",
        "url": f"https://example.com/{fetch_id}",
        "article_id": fetch_id,
        "final_url": f"https://example.com/{fetch_id}",
        "http_status": 200,
        "content_type": "text/html",
        "bytes_received": 1024,
        "duration_ms": 50,
        "outcome": "ok",
        "error_message": None,
        "bronze_pointer": f"s3://nse-bronze/{fetch_id}.gz",
        "schema_version": 1,
    }


def _make_rejection_row(rejection_id: str, day: date) -> dict[str, Any]:
    ts = datetime(day.year, day.month, day.day, 12, 0, tzinfo=UTC)
    return {
        "rejection_id": rejection_id,
        "rejected_day": day,
        "rejected_at": ts,
        "outcome": "filtered",
        "reason": "unsupported_lang",
        "stage": "langid",
        "ingest_path": "live",
        "source_id": "bbc-news",
        "host": "example.com",
        "raw_url": f"https://example.com/{rejection_id}",
        "article_id": None,
        "emitted_key": None,
        "bronze_pointer": None,
        "quarantine_pointer": None,
        "detail": "lang=es",
        "pipeline_version": "0.1.0",
        "schema_version": 1,
    }


def _append_rows(table: Any, rows: list[dict[str, Any]], *, watermark: datetime) -> None:
    arrow_schema = schema_to_pyarrow(table.schema())
    df = pa.Table.from_pylist(rows, schema=arrow_schema)
    table.append(df, snapshot_properties={"nse.staging_watermark": format_watermark(watermark)})


def test_compaction_merges_yesterday_partition_to_one_file_and_preserves_watermark(
    iceberg_catalog: Catalog,
) -> None:
    tables = ensure_silver_tables(iceberg_catalog, "silver")
    yesterday = date(2026, 11, 29)
    wm = datetime(2026, 11, 30, 2, 0, tzinfo=UTC)

    # Write 3 separate commits into yesterday's partition across silver tables.
    for idx in range(3):
        art_id = f"art-{idx}"
        _append_rows(tables["articles"], [_make_article_row(art_id, yesterday)], watermark=wm)
        _append_rows(tables["article_bodies"], [_make_body_row(art_id, yesterday)], watermark=wm)
        _append_rows(
            tables["url_aliases"],
            [_make_alias_row(f"alias-{idx}", art_id, yesterday)],
            watermark=wm,
        )
        _append_rows(
            tables["fetch_log"],
            [_make_fetch_log_row(f"fetch-{idx}", yesterday)],
            watermark=wm,
        )
        _append_rows(
            tables["rejections"],
            [_make_rejection_row(f"rej-{idx}", yesterday)],
            watermark=wm,
        )

    for table_name in SILVER_TABLE_NAMES:
        result = compact_table_partition(
            tables[table_name],
            yesterday,
            table_name=table_name,
        )
        assert result.compacted is True
        assert result.files_before == 3
        assert result.files_after == 1
        assert result.rows_rewritten == 3
        assert get_table_watermark(tables[table_name], refresh=True) == wm
        assert len(tables[table_name].scan().to_arrow()) == 3


def test_retention_deletes_expired_partitions_and_keeps_fresh_rows(
    iceberg_catalog: Catalog,
) -> None:
    tables = ensure_silver_tables(iceberg_catalog, "silver")
    today = date(2026, 11, 30)
    wm = datetime(2026, 11, 30, 2, 0, tzinfo=UTC)

    old_95d = today - timedelta(days=95)
    old_35d = today - timedelta(days=35)
    fresh = today - timedelta(days=2)

    _append_rows(
        tables["articles"],
        [_make_article_row("old-art", old_95d), _make_article_row("fresh-art", fresh)],
        watermark=wm,
    )
    _append_rows(
        tables["url_aliases"],
        [
            _make_alias_row("old-alias", "old-art", old_95d),
            _make_alias_row("fresh-alias", "fresh-art", fresh),
        ],
        watermark=wm,
    )
    _append_rows(
        tables["article_bodies"],
        [_make_body_row("old-body", old_35d), _make_body_row("fresh-body", fresh)],
        watermark=wm,
    )
    _append_rows(
        tables["fetch_log"],
        [_make_fetch_log_row("old-fetch", old_35d), _make_fetch_log_row("fresh-fetch", fresh)],
        watermark=wm,
    )
    _append_rows(
        tables["rejections"],
        [_make_rejection_row("old-rej", old_35d), _make_rejection_row("fresh-rej", fresh)],
        watermark=wm,
    )

    retention_map = {
        "articles": 90,
        "url_aliases": 90,
        "article_bodies": 30,
        "fetch_log": 30,
        "rejections": 30,
    }

    for table_name, days in retention_map.items():
        res = enforce_table_retention(
            tables[table_name],
            table_name=table_name,
            retention_days=days,
            today_utc=today,
        )
        assert res.deleted is True
        assert get_table_watermark(tables[table_name], refresh=True) == wm
        remaining = tables[table_name].scan().to_arrow().to_pylist()
        assert len(remaining) == 1

    fresh_scan = tables["articles"].scan(
        row_filter=EqualTo("article_id", "fresh-art")  # type: ignore[call-arg, arg-type]
    )
    assert fresh_scan.to_arrow().num_rows == 1


def test_local_snapshot_expiration_keeps_at_most_3_plus_younger_than_24h(
    iceberg_catalog: Catalog,
) -> None:
    tables = ensure_silver_tables(iceberg_catalog, "silver")
    table = tables["fetch_log"]
    day = date(2026, 11, 29)
    wm = datetime(2026, 11, 30, 2, 0, tzinfo=UTC)

    for idx in range(7):
        _append_rows(table, [_make_fetch_log_row(f"snap-{idx}", day)], watermark=wm)

    table.refresh()
    assert len(list(table.snapshots())) == 7

    # Advance `now` by 48 hours so all 7 snapshots are > 24h old -> keeps exactly 3.
    future_now = datetime.now(UTC) + timedelta(hours=48)
    vac_res = expire_local_table_snapshots(
        table,
        table_name="fetch_log",
        now=future_now,
        min_snapshots_to_keep=3,
        max_snapshot_age_seconds=86400,
    )
    assert vac_res.snapshots_before == 7
    assert vac_res.snapshots_after == 3
    assert len(vac_res.expired_snapshot_ids) == 4
    assert len(list(table.snapshots())) == 3


def test_run_daily_maintenance_records_lake_health_and_uploads_ctl_dump(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    tables = ensure_silver_tables(iceberg_catalog, "silver")
    now = datetime(2026, 11, 30, 3, 5, tzinfo=UTC)
    yesterday = date(2026, 11, 29)
    wm = datetime(2026, 11, 30, 2, 0, tzinfo=UTC)

    # Seed 2 files in yesterday's articles partition + an API key in ctl schema.
    _append_rows(tables["articles"], [_make_article_row("a1", yesterday)], watermark=wm)
    _append_rows(tables["articles"], [_make_article_row("a2", yesterday)], watermark=wm)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.api_keys (key_id, owner, key_prefix, key_hash)
            VALUES ('k-maint-1', 'maint-test', 'nse_maint1', %s);
            """,
            ("a" * 64,),
        )

    # Note: local macOS pg_dump may differ in major version from container Postgres 16;
    # run real pg_dump when compatible, otherwise inject sample SQL dump runner.
    import shutil
    import subprocess

    use_real_pg_dump = False
    if shutil.which("pg_dump") is not None:
        probe = subprocess.run(
            ["pg_dump", "--schema=ctl", "--schema-only", local_settings.database_url],
            capture_output=True,
        )
        use_real_pg_dump = probe.returncode == 0

    sample_dump = b"CREATE SCHEMA ctl;\nINSERT INTO ctl.api_keys VALUES ('k-maint-1');\n"
    report = run_daily_maintenance(
        pg_conn,
        catalog=iceberg_catalog,
        s3_client=s3_client,
        settings=local_settings,
        now=now,
        dump_runner=None if use_real_pg_dump else (lambda _url: sample_dump),
    )

    assert report.compacted_day == yesterday
    articles_compaction = next(c for c in report.compactions if c.table_name == "articles")
    assert articles_compaction.files_before == 2
    assert articles_compaction.files_after == 1

    # Verify ctl dump landed in moto S3 under ctl-dumps/dt=YYYY-MM-DD/ctl-...sql.gz
    obj = s3_client.get_object(Bucket=local_settings.lake_bucket, Key=report.ctl_dump.key)
    sql_bytes = gzip.decompress(obj["Body"].read())
    assert b"ctl" in sql_bytes
    assert report.ctl_dump.key.startswith("ctl-dumps/dt=2026-11-30/ctl-")
    assert report.ctl_dump.key.endswith(".sql.gz")

    # Verify ops.lake_health has all 5 silver tables with lag, closed partition counts, snapshots
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, watermark, watermark_lag_hours, snapshot_count,
                   closed_partition_max_files, closed_partition_file_counts,
                   last_compacted_day, last_vacuumed_at, last_ctl_dump_key
            FROM ops.lake_health
            ORDER BY table_name;
            """
        )
        rows = cur.fetchall()

    assert len(rows) == 5
    by_name = {str(r[0]): r for r in rows}
    art_row = by_name["articles"]
    assert art_row[1] == wm
    assert abs(float(art_row[2]) - 1.083333) < 0.01
    assert int(art_row[3]) >= 1
    assert int(art_row[4]) == 1
    assert art_row[5] == {"2026-11-29": 1}
    assert art_row[6] == yesterday
    assert art_row[7] is not None
    assert art_row[8] == report.ctl_dump.key


def test_dump_ctl_schema_to_s3_helper(
    s3_client: S3Client,
    local_settings: Settings,
) -> None:
    now = datetime(2026, 11, 30, 3, 5, tzinfo=UTC)
    result = dump_ctl_schema_to_s3(
        local_settings.database_url,
        s3_client,
        lake_bucket=local_settings.lake_bucket,
        now=now,
        dump_runner=lambda _url: b"CREATE SCHEMA ctl;\n",
    )
    assert result.key == "ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz"
    body = s3_client.get_object(Bucket=local_settings.lake_bucket, Key=result.key)["Body"].read()
    assert gzip.decompress(body) == b"CREATE SCHEMA ctl;\n"
