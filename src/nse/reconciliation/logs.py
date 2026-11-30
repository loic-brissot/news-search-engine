"""Idempotent reconciliation log helpers across all pipeline stages (§5.1, TASK-31)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal

import psycopg
from pyiceberg.catalog import Catalog

from nse.contracts.snapshots import IngestPath
from nse.lake.tables import get_table_watermark
from nse.politeness.state import ensure_connection_idle
from nse.staging.keys import coerce_utc_datetime, utc_hour_floor

type EmitterKind = Literal["feed_poller", "article_fetcher", "backfill"]
type LakeTableName = Literal["url_aliases", "article_bodies", "articles", "rejections"]

VALID_EMITTERS: Final[frozenset[str]] = frozenset({"feed_poller", "article_fetcher", "backfill"})
VALID_INGEST_PATHS: Final[frozenset[str]] = frozenset({"live", "backfill"})
LAKE_APPLIED_TABLES: Final[tuple[LakeTableName, ...]] = (
    "url_aliases",
    "article_bodies",
    "articles",
    "rejections",
)
DEFAULT_RECONCILIATION_RETENTION_DAYS: Final[int] = 7


def _require_non_empty(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty string")
    return cleaned


@dataclass(frozen=True, slots=True)
class LakeAppliedRow:
    """Single key-level entry recorded in `ops.lake_applied_log` after an Iceberg commit."""

    staging_key: str
    article_id: str | None = None
    version: int | None = None


@dataclass(frozen=True, slots=True)
class ReconciliationPurgeReport:
    """Counts of expired rows deleted across all `ops` reconciliation logs."""

    cutoff: datetime
    emitted_deleted: int = 0
    outcome_deleted: int = 0
    staged_deleted: int = 0
    indexed_deleted: int = 0
    lake_applied_deleted: int = 0
    tieout_results_deleted: int = 0

    @property
    def total_deleted(self) -> int:
        return (
            self.emitted_deleted
            + self.outcome_deleted
            + self.staged_deleted
            + self.indexed_deleted
            + self.lake_applied_deleted
            + self.tieout_results_deleted
        )


def record_emitted_in_tx(
    cur: psycopg.Cursor[Any],
    *,
    emitted_key: str,
    emitter: EmitterKind,
    ingest_path: IngestPath,
    source_id: str,
    emitted_at: datetime | None = None,
    article_id: str | None = None,
    raw_url: str | None = None,
    bronze_pointer: str | None = None,
) -> None:
    """Insert an `ops.emitted_log` row in state `'emitted'` inside an existing transaction.

    Called atomically with the writer's `ctl` checkpoint BEFORE any SQS send (§5.1).
    Idempotent on `emitted_key` (`ON CONFLICT DO NOTHING`) so replays never duplicate rows
    or revert a `'sent'` row back to `'emitted'`.
    """
    clean_key = _require_non_empty(emitted_key, "emitted_key")
    clean_source = _require_non_empty(source_id, "source_id")
    if emitter not in VALID_EMITTERS:
        raise ValueError(f"Invalid emitter {emitter!r}; expected one of {sorted(VALID_EMITTERS)}")
    if ingest_path not in VALID_INGEST_PATHS:
        raise ValueError(
            f"Invalid ingest_path {ingest_path!r}; expected one of {sorted(VALID_INGEST_PATHS)}"
        )

    emitted_utc = (
        coerce_utc_datetime(emitted_at, field_name="emitted_at")
        if emitted_at is not None
        else datetime.now(UTC)
    )
    hour_utc = utc_hour_floor(emitted_utc)

    cur.execute(
        """
        INSERT INTO ops.emitted_log (
            emitted_key,
            hour,
            emitted_at,
            state,
            emitter,
            ingest_path,
            source_id,
            article_id,
            raw_url,
            bronze_pointer
        )
        VALUES (%s, %s, %s, 'emitted', %s, %s, %s, %s, %s, %s)
        ON CONFLICT (emitted_key) DO NOTHING;
        """,
        (
            clean_key,
            hour_utc,
            emitted_utc,
            emitter,
            ingest_path,
            clean_source,
            article_id,
            raw_url,
            bronze_pointer,
        ),
    )


def mark_emitted_sent(
    conn: psycopg.Connection[Any],
    emitted_key: str,
    *,
    sqs_message_id: str | None = None,
    sent_at: datetime | None = None,
) -> bool:
    """Transition an `ops.emitted_log` row to `'sent'` after the SQS broker ack (§5.1).

    Idempotent: preserves the original `sent_at` and `sqs_message_id` on replay.
    Returns `True` if the row was updated from `'emitted'` to `'sent'` (or had its
    `sqs_message_id` populated), `False` if already `'sent'` or missing.
    """
    clean_key = _require_non_empty(emitted_key, "emitted_key")
    sent_utc = coerce_utc_datetime(sent_at, field_name="sent_at") if sent_at is not None else None
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ops.emitted_log
            SET state = 'sent',
                sent_at = COALESCE(sent_at, %s, now()),
                sqs_message_id = COALESCE(sqs_message_id, %s)
            WHERE emitted_key = %s
              AND (state = 'emitted' OR (sqs_message_id IS NULL AND %s::text IS NOT NULL))
            RETURNING emitted_key;
            """,
            (sent_utc, sqs_message_id, clean_key, sqs_message_id),
        )
        return cur.fetchone() is not None


def record_lake_applied_batch(
    conn: psycopg.Connection[Any],
    *,
    table_name: LakeTableName,
    hour: datetime,
    rows: Sequence[LakeAppliedRow],
    snapshot_id: int | None = None,
    backfilled: bool = False,
    applied_at: datetime | None = None,
) -> int:
    """Idempotently record applied keys for one silver Iceberg table in `ops.lake_applied_log`.

    Returns the number of newly inserted rows (`ON CONFLICT (table_name, staging_key) DO NOTHING`).
    """
    if table_name not in LAKE_APPLIED_TABLES:
        raise ValueError(
            f"Invalid lake table_name {table_name!r}; expected one of {LAKE_APPLIED_TABLES}"
        )
    if not rows:
        return 0

    hour_utc = utc_hour_floor(hour)
    applied_utc = (
        coerce_utc_datetime(applied_at, field_name="applied_at")
        if applied_at is not None
        else datetime.now(UTC)
    )

    table_names: list[str] = []
    staging_keys: list[str] = []
    article_ids: list[str | None] = []
    versions: list[int | None] = []
    hours: list[datetime] = []
    snapshot_ids: list[int | None] = []
    applied_ats: list[datetime] = []
    backfilled_flags: list[bool] = []

    for row in rows:
        clean_staging_key = _require_non_empty(row.staging_key, "staging_key")
        if row.version is not None and (isinstance(row.version, bool) or row.version <= 0):
            raise ValueError(f"version must be positive or None, got {row.version!r}")
        table_names.append(table_name)
        staging_keys.append(clean_staging_key)
        article_ids.append(row.article_id)
        versions.append(row.version)
        hours.append(hour_utc)
        snapshot_ids.append(snapshot_id)
        applied_ats.append(applied_utc)
        backfilled_flags.append(backfilled)

    ensure_connection_idle(conn)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.lake_applied_log (
                table_name,
                staging_key,
                article_id,
                version,
                hour,
                snapshot_id,
                applied_at,
                backfilled
            )
            SELECT * FROM UNNEST(
                %s::text[],
                %s::text[],
                %s::text[],
                %s::bigint[],
                %s::timestamptz[],
                %s::bigint[],
                %s::timestamptz[],
                %s::boolean[]
            )
            ON CONFLICT (table_name, staging_key) DO NOTHING
            RETURNING 1;
            """,
            (
                table_names,
                staging_keys,
                article_ids,
                versions,
                hours,
                snapshot_ids,
                applied_ats,
                backfilled_flags,
            ),
        )
        return len(cur.fetchall())


def backfill_lake_applied_from_watermarks(
    conn: psycopg.Connection[Any],
    catalog: Catalog,
    *,
    namespace: str = "silver",
    retention_days: int = DEFAULT_RECONCILIATION_RETENTION_DAYS,
    now: datetime | None = None,
) -> dict[LakeTableName, int]:
    """Backfill missing `ops.lake_applied_log` rows from each table's Iceberg snapshot watermark.

    Per §5.1, if the lake-committer crashed after committing an Iceberg table (advancing its
    `nse.staging_watermark`) but before writing `ops.lake_applied_log`, startup/restart inspects
    each silver table's watermark and snapshot ID and backfills any missing keys within the
    retention window with `backfilled = TRUE`.
    """
    if isinstance(retention_days, bool) or retention_days < 1:
        raise ValueError(f"retention_days must be >= 1, got {retention_days!r}")
    cleaned_namespace = _require_non_empty(namespace, "namespace")
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    window_start = utc_hour_floor(ref_now) - timedelta(days=retention_days)

    ensure_connection_idle(conn)
    backfilled_counts: dict[LakeTableName, int] = {t: 0 for t in LAKE_APPLIED_TABLES}

    for table_name in LAKE_APPLIED_TABLES:
        identifier = (cleaned_namespace, table_name)
        if not catalog.table_exists(identifier):
            continue
        table = catalog.load_table(identifier)
        table.refresh()
        current_snapshot = table.current_snapshot()
        watermark = get_table_watermark(table)
        if current_snapshot is None or watermark is None:
            continue

        snapshot_id = int(current_snapshot.snapshot_id)

        with conn.transaction(), conn.cursor() as cur:
            if table_name == "rejections":
                cur.execute(
                    """
                    INSERT INTO ops.lake_applied_log (
                        table_name,
                        staging_key,
                        article_id,
                        version,
                        hour,
                        snapshot_id,
                        applied_at,
                        backfilled
                    )
                    SELECT
                        'rejections',
                        o.outcome_key,
                        o.article_id,
                        NULL::bigint,
                        o.hour,
                        %s,
                        %s,
                        TRUE
                    FROM ops.outcome_log AS o
                    WHERE o.hour <= %s
                      AND o.hour >= %s
                      AND NOT EXISTS (
                          SELECT 1
                          FROM ops.lake_applied_log AS l
                          WHERE l.table_name = 'rejections'
                            AND l.staging_key = o.outcome_key
                      )
                    ON CONFLICT (table_name, staging_key) DO NOTHING
                    RETURNING 1;
                    """,
                    (snapshot_id, ref_now, watermark, window_start),
                )
            else:
                cur.execute(
                    """
                    WITH winning AS (
                        SELECT DISTINCT ON (s.hour, s.article_id)
                            s.staging_key,
                            s.article_id,
                            s.version,
                            s.hour
                        FROM ops.staged_log AS s
                        WHERE s.state = 'written'
                          AND s.hour <= %s
                          AND s.hour >= %s
                        ORDER BY s.hour ASC, s.article_id ASC, s.version DESC
                    )
                    INSERT INTO ops.lake_applied_log (
                        table_name,
                        staging_key,
                        article_id,
                        version,
                        hour,
                        snapshot_id,
                        applied_at,
                        backfilled
                    )
                    SELECT
                        %s,
                        w.staging_key,
                        w.article_id,
                        w.version,
                        w.hour,
                        %s,
                        %s,
                        TRUE
                    FROM winning AS w
                    WHERE NOT EXISTS (
                        SELECT 1
                        FROM ops.lake_applied_log AS l
                        WHERE l.table_name = %s
                          AND l.staging_key = w.staging_key
                    )
                    ON CONFLICT (table_name, staging_key) DO NOTHING
                    RETURNING 1;
                    """,
                    (watermark, window_start, table_name, snapshot_id, ref_now, table_name),
                )
            backfilled_counts[table_name] = len(cur.fetchall())

    return backfilled_counts


def compute_retention_cutoff(
    *,
    now: datetime | None = None,
    retention_days: int = DEFAULT_RECONCILIATION_RETENTION_DAYS,
) -> datetime:
    """Compute the UTC retention cutoff timestamp (`now - retention_days`)."""
    if isinstance(retention_days, bool) or retention_days < 1:
        raise ValueError(f"retention_days must be >= 1, got {retention_days!r}")
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    return ref_now - timedelta(days=retention_days)


def purge_expired_reconciliation_logs(
    conn: psycopg.Connection[Any],
    *,
    now: datetime | None = None,
    retention_days: int = DEFAULT_RECONCILIATION_RETENTION_DAYS,
) -> ReconciliationPurgeReport:
    """Delete rows older than `retention_days` (default 7d) from all 5 `ops` reconciliation logs.

    Active unresolved `'intended'` rows in `ops.staged_log` are preserved so the sweeper can
    still resolve them safely.
    """
    cutoff = compute_retention_cutoff(now=now, retention_days=retention_days)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM ops.emitted_log WHERE emitted_at < %s;", (cutoff,))
        emitted_deleted = cur.rowcount

        cur.execute("DELETE FROM ops.outcome_log WHERE occurred_at < %s;", (cutoff,))
        outcome_deleted = cur.rowcount

        cur.execute(
            """
            DELETE FROM ops.staged_log
            WHERE COALESCE(written_at, created_at) < %s
              AND state IN ('written', 'abandoned');
            """,
            (cutoff,),
        )
        staged_deleted = cur.rowcount

        cur.execute("DELETE FROM ops.indexed_log WHERE indexed_at < %s;", (cutoff,))
        indexed_deleted = cur.rowcount

        cur.execute("DELETE FROM ops.lake_applied_log WHERE applied_at < %s;", (cutoff,))
        lake_applied_deleted = cur.rowcount

        cur.execute("DELETE FROM ops.tieout_results WHERE hour < %s;", (cutoff,))
        tieout_results_deleted = cur.rowcount

    return ReconciliationPurgeReport(
        cutoff=cutoff,
        emitted_deleted=emitted_deleted,
        outcome_deleted=outcome_deleted,
        staged_deleted=staged_deleted,
        indexed_deleted=indexed_deleted,
        lake_applied_deleted=lake_applied_deleted,
        tieout_results_deleted=tieout_results_deleted,
    )
