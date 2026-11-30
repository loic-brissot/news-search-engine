"""Daily Iceberg lake maintenance: compaction, retention, VACUUM, health, ctl dump (D10, §4.4)."""

from __future__ import annotations

import gzip
import json
import logging
import subprocess
import time
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Protocol

import psycopg
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, BooleanExpression, EqualTo, GreaterThanOrEqual, LessThan
from pyiceberg.table import Table

from nse.config import Settings, get_settings
from nse.db.retention import PostgresRetentionReport, run_postgres_retention
from nse.lake.tables import (
    SILVER_TABLE_NAMES,
    WATERMARK_PROPERTY,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
)
from nse.staging.commit import assert_no_open_transaction
from nse.staging.keys import coerce_utc_datetime

logger = logging.getLogger(__name__)

MAINTENANCE_UTC_HOUR: Final[int] = 3
MAINTENANCE_UTC_MINUTE: Final[int] = 5
DEFAULT_MIN_SNAPSHOTS_TO_KEEP: Final[int] = 3
DEFAULT_MAX_SNAPSHOT_AGE_SECONDS: Final[int] = 86400

_PARTITION_COLUMN_BY_TABLE: Final[dict[str, str | None]] = {
    "articles": "published_day",
    "article_bodies": "published_day",
    "url_aliases": None,
    "fetch_log": "fetch_day",
    "rejections": "rejected_day",
}

DEFAULT_RETENTION_DAYS: Final[dict[str, int]] = {
    "articles": 90,
    "url_aliases": 90,
    "article_bodies": 30,
    "fetch_log": 30,
    "rejections": 30,
}


class S3PutObjectClient(Protocol):
    """Minimal S3 client interface for uploading `ctl` schema dumps."""

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str = ...,
        ContentEncoding: str = ...,
    ) -> Any: ...


class AthenaClient(Protocol):
    """Minimal boto3 Athena client interface for running `VACUUM` queries."""

    def start_query_execution(
        self,
        *,
        QueryString: str,
        QueryExecutionContext: dict[str, str],
        WorkGroup: str,
    ) -> dict[str, Any]: ...

    def get_query_execution(self, *, QueryExecutionId: str) -> dict[str, Any]: ...


@dataclass(frozen=True, slots=True)
class CompactionResult:
    """Outcome of compacting a single silver table partition for a target day."""

    table_name: str
    target_day: date
    files_before: int
    files_after: int
    rows_rewritten: int
    compacted: bool


@dataclass(frozen=True, slots=True)
class RetentionDeleteResult:
    """Outcome of partition-aligned retention deletion on a single silver table."""

    table_name: str
    cutoff_day: date
    retention_days: int
    deleted: bool


@dataclass(frozen=True, slots=True)
class VacuumResult:
    """Outcome of `VACUUM` / snapshot expiration on a single silver table."""

    table_name: str
    mode: str
    snapshots_before: int
    snapshots_after: int
    expired_snapshot_ids: tuple[int, ...] = ()
    athena_query_execution_id: str | None = None


@dataclass(frozen=True, slots=True)
class LakeHealthRecord:
    """Per-table lake health metrics persisted to `ops.lake_health`."""

    table_name: str
    measured_at: datetime
    watermark: datetime | None
    watermark_lag_hours: float | None
    snapshot_count: int
    closed_partition_max_files: int
    closed_partition_file_counts: dict[str, int]
    last_compacted_day: date | None = None
    last_vacuumed_at: datetime | None = None
    last_ctl_dump_key: str | None = None
    last_ctl_dump_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class CtlDumpResult:
    """Outcome of dumping the `ctl` Postgres schema to S3."""

    bucket: str
    key: str
    dumped_at: datetime
    uncompressed_bytes: int
    compressed_bytes: int


@dataclass(frozen=True, slots=True)
class DailyMaintenanceReport:
    """Summary of one full daily lake maintenance run."""

    ran_at: datetime
    compacted_day: date
    compactions: tuple[CompactionResult, ...]
    retentions: tuple[RetentionDeleteResult, ...]
    vacuums: tuple[VacuumResult, ...]
    health_records: tuple[LakeHealthRecord, ...]
    ctl_dump: CtlDumpResult
    postgres_retention: PostgresRetentionReport | None = None


def _eq_expr(column: str, value: Any) -> BooleanExpression:
    expr: BooleanExpression = EqualTo(column, value)  # type: ignore[call-arg, arg-type]
    return expr


def _lt_expr(column: str, value: Any) -> BooleanExpression:
    expr: BooleanExpression = LessThan(column, value)  # type: ignore[call-arg, arg-type]
    return expr


def _gte_expr(column: str, value: Any) -> BooleanExpression:
    expr: BooleanExpression = GreaterThanOrEqual(column, value)  # type: ignore[call-arg, arg-type]
    return expr


def _day_filter_for_table(table_name: str, target_day: date) -> BooleanExpression:
    """Build an Iceberg row filter matching `target_day` for a silver table."""
    if table_name not in _PARTITION_COLUMN_BY_TABLE:
        raise KeyError(f"Unknown silver table {table_name!r}")

    partition_col = _PARTITION_COLUMN_BY_TABLE[table_name]
    if partition_col is not None:
        return _eq_expr(partition_col, target_day)

    day_start = datetime(target_day.year, target_day.month, target_day.day, tzinfo=UTC)
    day_end = day_start + timedelta(days=1)
    return And(_gte_expr("created_at", day_start), _lt_expr("created_at", day_end))


def _retention_filter_for_table(table_name: str, cutoff_day: date) -> BooleanExpression:
    """Build an Iceberg filter matching rows/partitions strictly older than `cutoff_day`."""
    if table_name not in _PARTITION_COLUMN_BY_TABLE:
        raise KeyError(f"Unknown silver table {table_name!r}")

    partition_col = _PARTITION_COLUMN_BY_TABLE[table_name]
    if partition_col is not None:
        return _lt_expr(partition_col, cutoff_day)

    cutoff_dt = datetime(cutoff_day.year, cutoff_day.month, cutoff_day.day, tzinfo=UTC)
    return _lt_expr("created_at", cutoff_dt)


def _preserved_watermark_props(
    table: Table,
    *,
    preserve_watermark: bool,
) -> dict[str, str]:
    if not preserve_watermark:
        return {}
    watermark = get_table_watermark(table)
    if watermark is None:
        return {}
    return {WATERMARK_PROPERTY: format_watermark(watermark)}


def retention_days_map(settings: Settings | None = None) -> dict[str, int]:
    """Return configured per-table retention windows in days (§4.4)."""
    if settings is None:
        return dict(DEFAULT_RETENTION_DAYS)
    return {
        "articles": settings.lake_articles_retention_days,
        "url_aliases": settings.lake_aliases_retention_days,
        "article_bodies": settings.lake_bodies_retention_days,
        "fetch_log": settings.lake_fetch_log_retention_days,
        "rejections": settings.lake_rejections_retention_days,
    }


def is_daily_maintenance_due(
    now_utc: datetime,
    last_run_day: date | None,
    *,
    schedule_hour: int = MAINTENANCE_UTC_HOUR,
    schedule_minute: int = MAINTENANCE_UTC_MINUTE,
) -> bool:
    """Return True if daily maintenance is due for `now_utc`'s UTC date (D10: 03:05 UTC)."""
    now = coerce_utc_datetime(now_utc, field_name="now_utc")
    if last_run_day is not None and last_run_day >= now.date():
        return False
    return (now.hour, now.minute) >= (schedule_hour, schedule_minute)


def compact_table_partition(
    table: Table,
    target_day: date,
    *,
    table_name: str | None = None,
    preserve_watermark: bool = True,
) -> CompactionResult:
    """Compact `target_day`'s partition of a silver table into at most one Parquet file."""
    resolved_name = table_name or table.name()[-1]
    table.refresh()
    if table.current_snapshot() is None:
        return CompactionResult(
            table_name=resolved_name,
            target_day=target_day,
            files_before=0,
            files_after=0,
            rows_rewritten=0,
            compacted=False,
        )

    day_filter = _day_filter_for_table(resolved_name, target_day)
    files_before = len(list(table.scan(row_filter=day_filter).plan_files()))
    if files_before <= 1:
        return CompactionResult(
            table_name=resolved_name,
            target_day=target_day,
            files_before=files_before,
            files_after=files_before,
            rows_rewritten=0,
            compacted=False,
        )

    arrow_table = table.scan(row_filter=day_filter).to_arrow()
    row_count = len(arrow_table)
    snap_props = _preserved_watermark_props(table, preserve_watermark=preserve_watermark)

    if row_count == 0:
        table.delete(delete_filter=day_filter, snapshot_properties=snap_props)
    else:
        table.overwrite(
            arrow_table,
            overwrite_filter=day_filter,
            snapshot_properties=snap_props,
        )

    pa.default_memory_pool().release_unused()
    table.refresh()
    files_after = len(list(table.scan(row_filter=day_filter).plan_files()))
    return CompactionResult(
        table_name=resolved_name,
        target_day=target_day,
        files_before=files_before,
        files_after=files_after,
        rows_rewritten=row_count,
        compacted=True,
    )


def enforce_table_retention(
    table: Table,
    *,
    table_name: str,
    retention_days: int,
    today_utc: date,
    preserve_watermark: bool = True,
) -> RetentionDeleteResult:
    """Delete partitions/rows strictly older than `today_utc - timedelta(days=retention_days)`."""
    if isinstance(retention_days, bool) or retention_days < 1:
        raise ValueError(f"retention_days must be >= 1, got {retention_days!r}")

    cutoff_day = today_utc - timedelta(days=retention_days)
    table.refresh()
    if table.current_snapshot() is None:
        return RetentionDeleteResult(
            table_name=table_name,
            cutoff_day=cutoff_day,
            retention_days=retention_days,
            deleted=False,
        )

    delete_filter = _retention_filter_for_table(table_name, cutoff_day)
    matching_files = list(table.scan(row_filter=delete_filter).plan_files())
    if not matching_files:
        return RetentionDeleteResult(
            table_name=table_name,
            cutoff_day=cutoff_day,
            retention_days=retention_days,
            deleted=False,
        )

    snap_props = _preserved_watermark_props(table, preserve_watermark=preserve_watermark)
    table.delete(delete_filter=delete_filter, snapshot_properties=snap_props)
    table.refresh()
    return RetentionDeleteResult(
        table_name=table_name,
        cutoff_day=cutoff_day,
        retention_days=retention_days,
        deleted=True,
    )


def expire_local_table_snapshots(
    table: Table,
    *,
    table_name: str | None = None,
    now: datetime | None = None,
    min_snapshots_to_keep: int = DEFAULT_MIN_SNAPSHOTS_TO_KEEP,
    max_snapshot_age_seconds: int = DEFAULT_MAX_SNAPSHOT_AGE_SECONDS,
) -> VacuumResult:
    """Expire local SQL-catalog snapshots keeping at most `min_snapshots_to_keep` + < 24h."""
    if min_snapshots_to_keep < 1:
        raise ValueError(f"min_snapshots_to_keep must be >= 1, got {min_snapshots_to_keep!r}")
    if max_snapshot_age_seconds < 0:
        raise ValueError(f"max_snapshot_age_seconds must be >= 0, got {max_snapshot_age_seconds!r}")

    resolved_name = table_name or table.name()[-1]
    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    table.refresh()
    snapshots = list(table.snapshots())
    snapshots_before = len(snapshots)

    if snapshots_before <= min_snapshots_to_keep:
        return VacuumResult(
            table_name=resolved_name,
            mode="local",
            snapshots_before=snapshots_before,
            snapshots_after=snapshots_before,
        )

    cutoff_ms = int((now_utc.timestamp() - max_snapshot_age_seconds) * 1000)
    sorted_desc = sorted(
        snapshots,
        key=lambda snap: (snap.timestamp_ms, snap.snapshot_id),
        reverse=True,
    )

    keep_ids: set[int] = {snap.snapshot_id for snap in sorted_desc[:min_snapshots_to_keep]}
    for snap in snapshots:
        if snap.timestamp_ms >= cutoff_ms:
            keep_ids.add(snap.snapshot_id)

    current = table.current_snapshot()
    if current is not None:
        keep_ids.add(current.snapshot_id)
    for ref in table.metadata.refs.values():
        keep_ids.add(ref.snapshot_id)

    expired_ids = [snap.snapshot_id for snap in snapshots if snap.snapshot_id not in keep_ids]
    if not expired_ids:
        return VacuumResult(
            table_name=resolved_name,
            mode="local",
            snapshots_before=snapshots_before,
            snapshots_after=snapshots_before,
        )

    table.maintenance.expire_snapshots().by_ids(expired_ids).commit()
    table.refresh()
    snapshots_after = len(list(table.snapshots()))
    return VacuumResult(
        table_name=resolved_name,
        mode="local",
        snapshots_before=snapshots_before,
        snapshots_after=snapshots_after,
        expired_snapshot_ids=tuple(expired_ids),
    )


def build_athena_vacuum_query(namespace: str, table_name: str) -> str:
    """Build the Athena `VACUUM` statement for an Iceberg table."""
    return f"VACUUM {namespace}.{table_name}"


def run_athena_vacuum(
    athena_client: AthenaClient,
    *,
    namespace: str,
    table_name: str,
    workgroup: str,
    snapshots_before: int = 0,
    poll_interval_seconds: float = 2.0,
    timeout_seconds: float = 300.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> VacuumResult:
    """Execute `VACUUM <namespace>.<table>` in Athena and wait for completion."""
    query = build_athena_vacuum_query(namespace, table_name)
    resp = athena_client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": namespace},
        WorkGroup=workgroup,
    )
    execution_id = str(resp["QueryExecutionId"])
    deadline = monotonic_fn() + timeout_seconds

    while True:
        status_resp = athena_client.get_query_execution(QueryExecutionId=execution_id)
        status = status_resp["QueryExecution"]["Status"]
        state = str(status["State"])
        if state == "SUCCEEDED":
            return VacuumResult(
                table_name=table_name,
                mode="athena",
                snapshots_before=snapshots_before,
                snapshots_after=snapshots_before,
                athena_query_execution_id=execution_id,
            )
        if state in {"FAILED", "CANCELLED"}:
            reason = str(status.get("StateChangeReason") or "unknown reason")
            raise RuntimeError(
                f"Athena VACUUM failed for {namespace}.{table_name} "
                f"(execution_id={execution_id}, state={state}): {reason}"
            )
        if monotonic_fn() >= deadline:
            raise TimeoutError(
                f"Timed out waiting for Athena VACUUM {namespace}.{table_name} "
                f"(execution_id={execution_id}, last_state={state})"
            )
        sleep_fn(poll_interval_seconds)


def _count_closed_partition_files(
    table: Table,
    *,
    table_name: str,
    today_utc: date,
) -> dict[str, int]:
    """Count data files per closed partition day from Iceberg manifest metadata."""
    partition_col = _PARTITION_COLUMN_BY_TABLE.get(table_name)
    if partition_col is None or table.current_snapshot() is None:
        return {}

    files_table = table.inspect.files()
    counts: Counter[str] = Counter()
    for row in files_table.select(["content", "partition"]).to_pylist():
        if int(row.get("content", 0)) != 0:
            continue
        partition_dict = row.get("partition") or {}
        part_val = partition_dict.get(partition_col)
        if isinstance(part_val, date) and part_val < today_utc:
            counts[part_val.isoformat()] += 1
    return dict(sorted(counts.items()))


def collect_and_record_lake_health(
    conn: psycopg.Connection[Any],
    catalog: Catalog,
    *,
    namespace: str = "silver",
    now: datetime | None = None,
    compacted_day: date | None = None,
    vacuumed_at: datetime | None = None,
    ctl_dump_key: str | None = None,
    ctl_dump_at: datetime | None = None,
) -> list[LakeHealthRecord]:
    """Inspect all 5 silver tables and upsert per-table health metrics into `ops.lake_health`."""
    assert_no_open_transaction(conn)
    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    today_utc = now_utc.date()
    tables = ensure_silver_tables(catalog, namespace)

    records: list[LakeHealthRecord] = []
    for table_name in SILVER_TABLE_NAMES:
        table = tables[table_name]
        table.refresh()
        watermark = get_table_watermark(table)
        lag_hours = (
            max(0.0, (now_utc - watermark).total_seconds() / 3600.0)
            if watermark is not None
            else None
        )
        snapshot_count = len(list(table.snapshots()))
        closed_counts = _count_closed_partition_files(
            table,
            table_name=table_name,
            today_utc=today_utc,
        )
        max_files = max(closed_counts.values(), default=0)
        records.append(
            LakeHealthRecord(
                table_name=table_name,
                measured_at=now_utc,
                watermark=watermark,
                watermark_lag_hours=lag_hours,
                snapshot_count=snapshot_count,
                closed_partition_max_files=max_files,
                closed_partition_file_counts=closed_counts,
                last_compacted_day=compacted_day,
                last_vacuumed_at=vacuumed_at,
                last_ctl_dump_key=ctl_dump_key,
                last_ctl_dump_at=ctl_dump_at,
            )
        )

    with conn.transaction(), conn.cursor() as cur:
        for rec in records:
            cur.execute(
                """
                INSERT INTO ops.lake_health (
                    table_name,
                    measured_at,
                    watermark,
                    watermark_lag_hours,
                    snapshot_count,
                    closed_partition_max_files,
                    closed_partition_file_counts,
                    last_compacted_day,
                    last_vacuumed_at,
                    last_ctl_dump_key,
                    last_ctl_dump_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s, %s, %s)
                ON CONFLICT (table_name) DO UPDATE SET
                    measured_at = EXCLUDED.measured_at,
                    watermark = EXCLUDED.watermark,
                    watermark_lag_hours = EXCLUDED.watermark_lag_hours,
                    snapshot_count = EXCLUDED.snapshot_count,
                    closed_partition_max_files = EXCLUDED.closed_partition_max_files,
                    closed_partition_file_counts = EXCLUDED.closed_partition_file_counts,
                    last_compacted_day = COALESCE(
                        EXCLUDED.last_compacted_day,
                        ops.lake_health.last_compacted_day
                    ),
                    last_vacuumed_at = COALESCE(
                        EXCLUDED.last_vacuumed_at,
                        ops.lake_health.last_vacuumed_at
                    ),
                    last_ctl_dump_key = COALESCE(
                        EXCLUDED.last_ctl_dump_key,
                        ops.lake_health.last_ctl_dump_key
                    ),
                    last_ctl_dump_at = COALESCE(
                        EXCLUDED.last_ctl_dump_at,
                        ops.lake_health.last_ctl_dump_at
                    );
                """,
                (
                    rec.table_name,
                    rec.measured_at,
                    rec.watermark,
                    rec.watermark_lag_hours,
                    rec.snapshot_count,
                    rec.closed_partition_max_files,
                    json.dumps(rec.closed_partition_file_counts),
                    rec.last_compacted_day,
                    rec.last_vacuumed_at,
                    rec.last_ctl_dump_key,
                    rec.last_ctl_dump_at,
                ),
            )

    return records


def build_ctl_dump_key(now: datetime) -> str:
    """Build the S3 key `ctl-dumps/dt=YYYY-MM-DD/ctl-YYYYMMDDTHHMMSSZ.sql.gz`."""
    now_utc = coerce_utc_datetime(now, field_name="now")
    day_str = now_utc.date().isoformat()
    ts_str = now_utc.strftime("%Y%m%dT%H%M%SZ")
    return f"ctl-dumps/dt={day_str}/ctl-{ts_str}.sql.gz"


def _default_pg_dump_ctl(database_url: str) -> bytes:
    proc = subprocess.run(
        [
            "pg_dump",
            "--schema=ctl",
            "--no-owner",
            "--no-privileges",
            "--clean",
            "--if-exists",
            database_url,
        ],
        check=True,
        capture_output=True,
    )
    return proc.stdout


def dump_ctl_schema_to_s3(
    database_url: str,
    s3_client: S3PutObjectClient,
    *,
    lake_bucket: str,
    now: datetime | None = None,
    dump_runner: Callable[[str], bytes] | None = None,
) -> CtlDumpResult:
    """Run `pg_dump -n ctl`, gzip the SQL, and upload to `s3://{lake_bucket}/ctl-dumps/...`."""
    if not database_url or not database_url.strip():
        raise ValueError("database_url must be non-empty")
    if not lake_bucket or not lake_bucket.strip():
        raise ValueError("lake_bucket must be non-empty")

    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    runner = dump_runner if dump_runner is not None else _default_pg_dump_ctl
    raw_sql = runner(database_url)
    compressed = gzip.compress(raw_sql)
    key = build_ctl_dump_key(now_utc)

    s3_client.put_object(
        Bucket=lake_bucket.strip(),
        Key=key,
        Body=compressed,
        ContentType="application/gzip",
        ContentEncoding="gzip",
    )

    return CtlDumpResult(
        bucket=lake_bucket.strip(),
        key=key,
        dumped_at=now_utc,
        uncompressed_bytes=len(raw_sql),
        compressed_bytes=len(compressed),
    )


def _create_athena_client(settings: Settings) -> Any:
    import boto3

    kwargs: dict[str, Any] = {"region_name": settings.aws_region}
    if settings.aws_endpoint_url:
        kwargs["endpoint_url"] = settings.aws_endpoint_url
        kwargs["aws_access_key_id"] = settings.aws_access_key_id
        kwargs["aws_secret_access_key"] = settings.aws_secret_access_key
    return boto3.client("athena", **kwargs)


def run_daily_maintenance(
    conn: psycopg.Connection[Any],
    *,
    catalog: Catalog,
    s3_client: S3PutObjectClient,
    settings: Settings | None = None,
    now: datetime | None = None,
    athena_client: AthenaClient | None = None,
    dump_runner: Callable[[str], bytes] | None = None,
    retention_overrides: Mapping[str, int] | None = None,
    min_snapshots_to_keep: int = DEFAULT_MIN_SNAPSHOTS_TO_KEEP,
    max_snapshot_age_seconds: int = DEFAULT_MAX_SNAPSHOT_AGE_SECONDS,
) -> DailyMaintenanceReport:
    """Coordinate daily lake maintenance: compact yesterday, retention, VACUUM, ctl dump, health."""
    assert_no_open_transaction(conn)
    cfg = settings or get_settings()
    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    today_utc = now_utc.date()
    yesterday_utc = today_utc - timedelta(days=1)
    namespace = cfg.iceberg_namespace

    tables = ensure_silver_tables(catalog, namespace)
    retentions_cfg = retention_days_map(cfg)
    if retention_overrides:
        retentions_cfg.update(retention_overrides)

    # 1. Compact yesterday's partition for each silver table.
    compactions: list[CompactionResult] = []
    for table_name in SILVER_TABLE_NAMES:
        compactions.append(
            compact_table_partition(
                tables[table_name],
                yesterday_utc,
                table_name=table_name,
            )
        )

    # 2. Partition-aligned retention deletes.
    retentions: list[RetentionDeleteResult] = []
    for table_name in SILVER_TABLE_NAMES:
        retentions.append(
            enforce_table_retention(
                tables[table_name],
                table_name=table_name,
                retention_days=retentions_cfg[table_name],
                today_utc=today_utc,
            )
        )

    # 3. VACUUM (Athena on AWS Glue; local snapshot expiration on SQL catalog).
    vacuums: list[VacuumResult] = []
    resolved_athena: AthenaClient | None = athena_client
    if cfg.iceberg_catalog_type == "glue" and resolved_athena is None:
        resolved_athena = _create_athena_client(cfg)

    for table_name in SILVER_TABLE_NAMES:
        table = tables[table_name]
        table.refresh()
        if cfg.iceberg_catalog_type == "glue":
            assert resolved_athena is not None
            vacuums.append(
                run_athena_vacuum(
                    resolved_athena,
                    namespace=namespace,
                    table_name=table_name,
                    workgroup=cfg.athena_workgroup,
                    snapshots_before=len(list(table.snapshots())),
                )
            )
        else:
            vacuums.append(
                expire_local_table_snapshots(
                    table,
                    table_name=table_name,
                    now=now_utc,
                    min_snapshots_to_keep=min_snapshots_to_keep,
                    max_snapshot_age_seconds=max_snapshot_age_seconds,
                )
            )

    # 4. Postgres retention across serve (30d), ctl (90d), and ops (7d) (§4.4).
    postgres_retention = run_postgres_retention(
        conn,
        now=now_utc,
        serve_retention_days=cfg.serve_retention_days,
        ctl_retention_days=cfg.ctl_retention_days,
        ops_retention_days=cfg.ops_retention_days,
    )

    # 5. Daily pg_dump -n ctl to S3.
    ctl_dump = dump_ctl_schema_to_s3(
        cfg.database_url,
        s3_client,
        lake_bucket=cfg.lake_bucket,
        now=now_utc,
        dump_runner=dump_runner,
    )

    # 6. Record lake health metrics in ops.lake_health (after compaction, retention, VACUUM, dump).
    health_records = collect_and_record_lake_health(
        conn,
        catalog,
        namespace=namespace,
        now=now_utc,
        compacted_day=yesterday_utc,
        vacuumed_at=now_utc,
        ctl_dump_key=ctl_dump.key,
        ctl_dump_at=ctl_dump.dumped_at,
    )

    logger.info(
        "Daily lake maintenance completed: compacted_day=%s ctl_dump=%s "
        "dropped_serve_partitions=%d",
        yesterday_utc.isoformat(),
        ctl_dump.key,
        len(postgres_retention.dropped_serve_partitions),
    )
    return DailyMaintenanceReport(
        ran_at=now_utc,
        compacted_day=yesterday_utc,
        compactions=tuple(compactions),
        retentions=tuple(retentions),
        vacuums=tuple(vacuums),
        health_records=tuple(health_records),
        ctl_dump=ctl_dump,
        postgres_retention=postgres_retention,
    )


__all__ = [
    "DEFAULT_MAX_SNAPSHOT_AGE_SECONDS",
    "DEFAULT_MIN_SNAPSHOTS_TO_KEEP",
    "DEFAULT_RETENTION_DAYS",
    "MAINTENANCE_UTC_HOUR",
    "MAINTENANCE_UTC_MINUTE",
    "AthenaClient",
    "CompactionResult",
    "CtlDumpResult",
    "DailyMaintenanceReport",
    "LakeHealthRecord",
    "RetentionDeleteResult",
    "S3PutObjectClient",
    "VacuumResult",
    "build_athena_vacuum_query",
    "build_ctl_dump_key",
    "collect_and_record_lake_health",
    "compact_table_partition",
    "dump_ctl_schema_to_s3",
    "enforce_table_retention",
    "expire_local_table_snapshots",
    "is_daily_maintenance_due",
    "retention_days_map",
    "run_athena_vacuum",
    "run_daily_maintenance",
]
