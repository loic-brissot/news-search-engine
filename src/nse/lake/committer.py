"""Hourly Iceberg lake committer with per-table watermarks and sweeper (Invariant 4, D10)."""

from __future__ import annotations

import argparse
import logging
import re
import signal
import sys
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import FrameType
from typing import Any, Final, Protocol

import psycopg
import pyarrow as pa
from botocore.exceptions import ClientError
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, BooleanExpression, EqualTo, In
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.table import Table

from nse.config import Settings, get_settings
from nse.contracts.reasons import FilteredReason, InvalidReason, OutcomeKind, RejectionReason
from nse.contracts.snapshots import (
    SCHEMA_VERSION,
    IngestPath,
    StagedArticleDelete,
    StagedArticleUpsert,
    StagedSnapshot,
)
from nse.contracts.tables import RejectionOutcome, SilverRejection
from nse.db.blocklist import is_blocked
from nse.lake.catalog import load_iceberg_catalog
from nse.lake.maintenance import is_daily_maintenance_due, run_daily_maintenance
from nse.lake.tables import (
    WATERMARK_PROPERTY,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
    record_watermark_snapshot,
)
from nse.metrics import CloudWatchMetricsPublisher
from nse.reconciliation.logs import (
    LakeAppliedRow,
    LakeTableName,
    backfill_lake_applied_from_watermarks,
    record_lake_applied_batch,
)
from nse.reconciliation.tieouts import (
    REPORTING_LAG,
    HourlyReconciliationReport,
    TieOutResult,
    evaluate_hourly_tieouts,
    get_sqs_queue_depth,
    replay_missing_t2_keys,
    save_tieout_result,
)
from nse.staging.commit import assert_no_open_transaction
from nse.staging.keys import (
    S3GetObjectClient,
    coerce_utc_datetime,
    read_staged_snapshot,
    utc_hour_floor,
)
from nse.staging.sweeper import (
    DEFAULT_INTENT_STALE_AFTER,
    S3HeadObjectClient,
    sweep_stale_intents,
)
from nse.urls.normalize import InvalidUrlError, normalize_url, url_sha256

logger = logging.getLogger(__name__)

COMMIT_TABLE_ORDER: Final[tuple[str, str, str]] = (
    "url_aliases",
    "article_bodies",
    "articles",
)

_SCAN_IN_CHUNK_SIZE: Final[int] = 500
DEFAULT_RECONCILE_INTERVAL_SECONDS: Final[int] = 3600
_COMPACT_UTC_HOUR_RE: Final[re.Pattern[str]] = re.compile(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2})$")
_DATE_ONLY_RE: Final[re.Pattern[str]] = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def parse_utc_hour(raw: str | datetime) -> datetime:
    """Parse a flexible ISO-8601 UTC hour string or datetime and floor to the UTC hour.

    Accepted string formats include ``2026-11-30T10:00:00Z``, ``2026-11-30T10:00Z``,
    ``2026-11-30T10``, ``2026-11-30 10:00:00+00:00``, and non-UTC offsets such as
    ``2026-11-30T12:30:00+02:00``. Date-only or timezone-naive timestamps are rejected.
    """
    if isinstance(raw, datetime):
        return utc_hour_floor(raw)
    if not isinstance(raw, str):
        raise ValueError(f"Hour must be a datetime or ISO-8601 string, got {type(raw).__name__}")

    cleaned = raw.strip()
    if not cleaned:
        raise ValueError(
            "Hour must be a non-empty ISO-8601 UTC hour string (e.g. '2026-11-30T10:00:00Z')"
        )

    if _DATE_ONLY_RE.match(cleaned):
        raise ValueError(
            f"Ambiguous hour {raw!r}: missing hour and timezone "
            "(expected e.g. '2026-11-30T10:00:00Z' or '2026-11-30T10')"
        )

    compact_match = _COMPACT_UTC_HOUR_RE.match(cleaned)
    if compact_match is not None:
        normalized = f"{compact_match.group(1)}T{compact_match.group(2)}"
        try:
            parsed = datetime.strptime(normalized, "%Y-%m-%dT%H").replace(tzinfo=UTC)
        except ValueError as exc:
            raise ValueError(f"Invalid UTC hour {raw!r}: {exc}") from exc
        return utc_hour_floor(parsed)

    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid ISO-8601 UTC hour {raw!r}: {exc}") from exc

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(
            f"Ambiguous hour {raw!r}: timezone offset or 'Z' is required (or use 'YYYY-MM-DDTHH')"
        )

    return utc_hour_floor(parsed)


class S3StagingClient(S3GetObjectClient, S3HeadObjectClient, Protocol):
    """Minimal S3 client interface required by the lake committer and intent sweeper."""


class LakeGapError(RuntimeError):
    """Raised when a pending staging hour is older than the staging retention cutoff (§6, D10)."""

    code: str = "lake_gap"

    def __init__(self, hour: datetime, retention_cutoff: datetime) -> None:
        self.code = "lake_gap"
        self.hour = utc_hour_floor(hour)
        self.retention_cutoff = utc_hour_floor(retention_cutoff)
        super().__init__(
            f"lake_gap: staging hour {self.hour.isoformat()} is older than "
            f"retention cutoff {self.retention_cutoff.isoformat()}; refusing to skip"
        )


@dataclass(frozen=True, slots=True)
class HourCommitResult:
    """Summary of committing a single closed staging hour across silver Iceberg tables."""

    hour: datetime
    articles_upserted: int = 0
    articles_deleted: int = 0
    bodies_appended: int = 0
    aliases_appended: int = 0
    rejections_appended: int = 0
    rejections_committed: bool = False
    skipped_unfinished_intents: bool = False
    tables_committed: tuple[str, ...] = ()


def _chunked[T](items: Sequence[T], size: int = _SCAN_IN_CHUNK_SIZE) -> Iterator[Sequence[T]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _in_expr(column: str, values: Sequence[Any]) -> BooleanExpression:
    # PyIceberg 0.12's Pydantic-backed expressions expose a custom __init__ whose
    # static signature differs from the runtime `(term, literals)` constructor.
    expr: BooleanExpression = In(column, list(values))  # type: ignore[call-arg, arg-type]
    return expr


def _eq_expr(column: str, value: Any) -> BooleanExpression:
    expr: BooleanExpression = EqualTo(column, value)  # type: ignore[call-arg, arg-type]
    return expr


def _arrow_table_from_rows(table: Table, rows: list[dict[str, Any]]) -> pa.Table:
    """Convert Python row dicts into a PyArrow table matching the Iceberg table's schema."""
    arrow_schema = schema_to_pyarrow(table.schema())
    return pa.Table.from_pylist(rows, schema=arrow_schema)


def _has_matching_article_ids(table: Table, article_ids: Sequence[str]) -> bool:
    """Return True if `table` currently holds any row whose `article_id` is in `article_ids`."""
    if not article_ids or table.current_snapshot() is None:
        return False
    for chunk in _chunked(article_ids):
        matched = table.scan(
            row_filter=_in_expr("article_id", chunk),
            selected_fields=("article_id",),
        ).to_arrow()
        if len(matched) > 0:
            return True
    return False


def _collect_alias_candidates(
    upserts: Sequence[StagedArticleUpsert],
) -> dict[str, dict[str, Any]]:
    """Build deduplicated candidate `silver.url_aliases` rows keyed by `alias_hash`."""
    candidates: dict[str, dict[str, Any]] = {}
    for snap in upserts:
        created_at = snap.first_seen_at.astimezone(UTC)
        if snap.aliases:
            for alias in snap.aliases:
                candidates[alias.alias_hash] = {
                    "alias_hash": alias.alias_hash,
                    "url": alias.url,
                    "kind": alias.kind,
                    "article_id": snap.article_id,
                    "created_at": created_at,
                    "schema_version": snap.schema_version,
                }
        else:
            try:
                normalized_raw = normalize_url(snap.raw_url)
            except InvalidUrlError:
                normalized_raw = snap.raw_url
            alias_hash = url_sha256(normalized_raw)
            candidates[alias_hash] = {
                "alias_hash": alias_hash,
                "url": normalized_raw,
                "kind": "raw",
                "article_id": snap.article_id,
                "created_at": created_at,
                "schema_version": snap.schema_version,
            }
    return candidates


def _collect_body_candidates(
    upserts: Sequence[StagedArticleUpsert],
) -> dict[tuple[str, str], dict[str, Any]]:
    """Build deduplicated candidate `silver.article_bodies` rows by `(article_id, content_hash)`."""
    candidates: dict[tuple[str, str], dict[str, Any]] = {}
    for snap in upserts:
        if not snap.body_text or not snap.content_hash:
            continue
        key = (snap.article_id, snap.content_hash)
        candidates[key] = {
            "article_id": snap.article_id,
            "published_day": snap.published_day,
            "content_hash": snap.content_hash,
            "body_text": snap.body_text,
            "staged_at": snap.staged_at.astimezone(UTC),
            "schema_version": snap.schema_version,
        }
    return candidates


def _upsert_to_silver_article_row(snap: StagedArticleUpsert) -> dict[str, Any]:
    """Map a validated `StagedArticleUpsert` snapshot to a `silver.articles` row dict."""
    return {
        "article_id": snap.article_id,
        "published_day": snap.published_day,
        "version": snap.version,
        "schema_version": snap.schema_version,
        "raw_url": snap.raw_url,
        "canonical_url": snap.canonical_url,
        "url_host": snap.url_host,
        "source_id": snap.source_id,
        "feed_guid": snap.feed_guid,
        "categories": list(snap.categories),
        "lang": snap.lang,
        "lang_confidence": snap.lang_confidence,
        "lang_source": snap.lang_source,
        "title": snap.title,
        "summary": snap.summary,
        "summary_source": snap.summary_source,
        "published_at": snap.published_at.astimezone(UTC),
        "published_at_source": snap.published_at_source,
        "updated_at": snap.updated_at.astimezone(UTC) if snap.updated_at is not None else None,
        "first_seen_at": snap.first_seen_at.astimezone(UTC),
        "fetched_at": snap.fetched_at.astimezone(UTC) if snap.fetched_at is not None else None,
        "staged_at": snap.staged_at.astimezone(UTC),
        "content_hash": snap.content_hash,
        "content_quality": snap.content_quality,
        "tdm_reserved": snap.tdm_reserved,
        "ingest_path": snap.ingest_path,
        "bronze_pointer": snap.bronze_pointer,
        "feed_bronze_pointer": snap.feed_bronze_pointer,
        "embedding": list(snap.embedding),
        "embedding_model": snap.embedding_model,
        "embedding_input": snap.embedding_input,
        "pipeline_version": snap.pipeline_version,
    }


def _existing_alias_hashes(
    table: Table,
    candidate_hashes: Sequence[str],
    *,
    excluded_article_ids: frozenset[str],
) -> set[str]:
    """Return existing `alias_hash` values in `silver.url_aliases` not slated for deletion."""
    if not candidate_hashes or table.current_snapshot() is None:
        return set()

    existing: set[str] = set()
    for chunk in _chunked(candidate_hashes):
        arrow = table.scan(
            row_filter=_in_expr("alias_hash", chunk),
            selected_fields=("alias_hash", "article_id"),
        ).to_arrow()
        for row in arrow.to_pylist():
            if row["article_id"] not in excluded_article_ids:
                existing.add(str(row["alias_hash"]))
    return existing


def _existing_body_keys(
    table: Table,
    candidate_article_ids: Sequence[str],
    *,
    excluded_article_ids: frozenset[str],
) -> set[tuple[str, str]]:
    """Return existing `(article_id, content_hash)` keys in `silver.article_bodies`."""
    if not candidate_article_ids or table.current_snapshot() is None:
        return set()

    existing: set[tuple[str, str]] = set()
    for chunk in _chunked(candidate_article_ids):
        arrow = table.scan(
            row_filter=_in_expr("article_id", chunk),
            selected_fields=("article_id", "content_hash"),
        ).to_arrow()
        for row in arrow.to_pylist():
            art_id = str(row["article_id"])
            if art_id not in excluded_article_ids:
                existing.add((art_id, str(row["content_hash"])))
    return existing


def _existing_rejection_ids(
    table: Table,
    candidate_ids: Sequence[str],
) -> set[str]:
    """Return existing `rejection_id` values in `silver.rejections`."""
    if not candidate_ids or table.current_snapshot() is None:
        return set()

    existing: set[str] = set()
    for chunk in _chunked(candidate_ids):
        arrow = table.scan(
            row_filter=_in_expr("rejection_id", chunk),
            selected_fields=("rejection_id",),
        ).to_arrow()
        for row in arrow.to_pylist():
            existing.add(str(row["rejection_id"]))
    return existing


def _parse_rejection_reason(outcome_kind: OutcomeKind, reason_code: str) -> RejectionReason:
    if outcome_kind == OutcomeKind.FILTERED:
        return FilteredReason(reason_code)
    return InvalidReason(reason_code)


def _outcome_row_to_silver_rejection_dict(row: tuple[Any, ...]) -> dict[str, Any]:
    """Map an `ops.outcome_log` row into a validated `SilverRejection` dict for Iceberg."""
    outcome_key = str(row[0])
    occurred_at = coerce_utc_datetime(row[1], field_name="occurred_at")
    ingest_path: IngestPath = "backfill" if str(row[2]) == "backfill" else "live"
    outcome_kind_raw = str(row[3])
    outcome_kind: RejectionOutcome = (
        OutcomeKind.FILTERED
        if outcome_kind_raw == OutcomeKind.FILTERED.value
        else OutcomeKind.INVALID
    )
    reason_code = str(row[4])
    reason = _parse_rejection_reason(outcome_kind, reason_code)
    stage = str(row[5])
    source_id = str(row[6]) if row[6] is not None else None
    host = str(row[7]) if row[7] is not None else None
    raw_url = str(row[8]) if row[8] is not None else None
    article_id = str(row[9]) if row[9] is not None else None
    emitted_key = str(row[10]) if row[10] is not None else None
    bronze_pointer = str(row[11]) if row[11] is not None else None
    quarantine_pointer = str(row[12]) if row[12] is not None else None
    detail = str(row[13]) if row[13] is not None else None
    pipeline_version = str(row[14])

    model = SilverRejection(
        rejection_id=outcome_key,
        rejected_day=occurred_at.date(),
        rejected_at=occurred_at,
        outcome=outcome_kind,
        reason=reason,
        stage=stage,
        ingest_path=ingest_path,
        source_id=source_id,
        host=host,
        raw_url=raw_url,
        article_id=article_id,
        emitted_key=emitted_key,
        bronze_pointer=bronze_pointer,
        quarantine_pointer=quarantine_pointer,
        detail=detail,
        pipeline_version=pipeline_version,
        schema_version=SCHEMA_VERSION,
    )
    return {
        "rejection_id": model.rejection_id,
        "rejected_day": model.rejected_day,
        "rejected_at": model.rejected_at.astimezone(UTC),
        "outcome": model.outcome.value,
        "reason": model.reason.value,
        "stage": model.stage,
        "ingest_path": model.ingest_path,
        "source_id": model.source_id,
        "host": model.host,
        "raw_url": model.raw_url,
        "article_id": model.article_id,
        "emitted_key": model.emitted_key,
        "bronze_pointer": model.bronze_pointer,
        "quarantine_pointer": model.quarantine_pointer,
        "detail": model.detail,
        "pipeline_version": model.pipeline_version,
        "schema_version": model.schema_version,
    }


class LakeCommitter:
    """Single-writer hourly Iceberg committer with per-table snapshot watermarks (D10)."""

    def __init__(
        self,
        *,
        catalog: Catalog,
        staging_bucket: str,
        namespace: str = "silver",
        staging_retention_days: int = 7,
        intent_stale_after: timedelta = DEFAULT_INTENT_STALE_AFTER,
    ) -> None:
        if not staging_bucket or not staging_bucket.strip():
            raise ValueError("staging_bucket must be a non-empty string")
        if not namespace or not namespace.strip():
            raise ValueError("namespace must be a non-empty string")
        if isinstance(staging_retention_days, bool) or staging_retention_days < 1:
            raise ValueError(
                f"staging_retention_days must be a positive integer, got {staging_retention_days!r}"
            )
        if intent_stale_after < timedelta(0):
            raise ValueError("intent_stale_after must be non-negative")

        self.catalog = catalog
        self.staging_bucket = staging_bucket.strip()
        self.namespace = namespace.strip()
        self.staging_retention_days = staging_retention_days
        self.intent_stale_after = intent_stale_after

    def ensure_tables(self) -> dict[str, Table]:
        """Ensure all silver Iceberg tables exist and return fresh table handles."""
        return ensure_silver_tables(self.catalog, self.namespace)

    def get_watermarks(
        self,
        tables: dict[str, Table] | None = None,
    ) -> dict[str, datetime | None]:
        """Return the current `nse.staging_watermark` for each committed silver article table."""
        resolved = tables if tables is not None else self.ensure_tables()
        return {name: get_table_watermark(resolved[name]) for name in COMMIT_TABLE_ORDER}

    def get_all_watermarks(
        self,
        tables: dict[str, Table] | None = None,
    ) -> dict[str, datetime | None]:
        """Return the current `nse.staging_watermark` across article tables and `rejections`."""
        resolved = tables if tables is not None else self.ensure_tables()
        return {
            name: get_table_watermark(resolved[name])
            for name in (*COMMIT_TABLE_ORDER, "rejections")
        }

    def backfill_lake_applied_log(
        self,
        conn: psycopg.Connection[Any],
        *,
        now: datetime | None = None,
    ) -> dict[LakeTableName, int]:
        """Backfill missing `ops.lake_applied_log` rows from Iceberg snapshot watermarks."""
        return backfill_lake_applied_from_watermarks(
            conn,
            self.catalog,
            namespace=self.namespace,
            retention_days=self.staging_retention_days,
            now=now,
        )

    def _effective_watermark(
        self,
        current_watermark: datetime | None,
        target_hour: datetime,
    ) -> datetime:
        if current_watermark is None:
            return target_hour
        return max(current_watermark, target_hour)

    def _is_article_taken_down(
        self,
        conn: psycopg.Connection[Any],
        article_id: str,
    ) -> bool:
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                "SELECT raw_url FROM ctl.article_registry WHERE article_id = %s;",
                (article_id,),
            )
            row = cur.fetchone()
            raw_url = str(row[0]) if row is not None and row[0] is not None else None
        if raw_url is None:
            return False
        try:
            return is_blocked(conn, raw_url)
        except InvalidUrlError:
            return False

    def _commit_url_aliases(
        self,
        table: Table,
        *,
        upserts: Sequence[StagedArticleUpsert],
        deleted_article_ids: Sequence[str],
        effective_watermark: datetime,
    ) -> int:
        deleted_id_set = frozenset(deleted_article_ids)
        candidates = _collect_alias_candidates(upserts)
        existing_hashes = _existing_alias_hashes(
            table,
            list(candidates.keys()),
            excluded_article_ids=deleted_id_set,
        )
        new_rows = [
            row for alias_hash, row in candidates.items() if alias_hash not in existing_hashes
        ]
        has_deletes = _has_matching_article_ids(table, deleted_article_ids)
        snap_props = {WATERMARK_PROPERTY: format_watermark(effective_watermark)}

        with table.transaction() as tx:
            if has_deletes:
                for chunk in _chunked(deleted_article_ids):
                    tx.delete(
                        _in_expr("article_id", chunk),
                        snapshot_properties=snap_props,
                    )
            if new_rows:
                tx.append(
                    _arrow_table_from_rows(table, new_rows),
                    snapshot_properties=snap_props,
                )
            elif not has_deletes:
                tx.append(
                    _arrow_table_from_rows(table, []),
                    snapshot_properties=snap_props,
                )

        if get_table_watermark(table) != effective_watermark:
            record_watermark_snapshot(table, effective_watermark)
        return len(new_rows)

    def _commit_article_bodies(
        self,
        table: Table,
        *,
        upserts: Sequence[StagedArticleUpsert],
        deleted_article_ids: Sequence[str],
        effective_watermark: datetime,
    ) -> int:
        deleted_id_set = frozenset(deleted_article_ids)
        candidates = _collect_body_candidates(upserts)
        candidate_article_ids = sorted({article_id for article_id, _ in candidates})
        existing_keys = _existing_body_keys(
            table,
            candidate_article_ids,
            excluded_article_ids=deleted_id_set,
        )
        new_rows = [row for key, row in candidates.items() if key not in existing_keys]
        has_deletes = _has_matching_article_ids(table, deleted_article_ids)
        snap_props = {WATERMARK_PROPERTY: format_watermark(effective_watermark)}

        with table.transaction() as tx:
            if has_deletes:
                for chunk in _chunked(deleted_article_ids):
                    tx.delete(
                        _in_expr("article_id", chunk),
                        snapshot_properties=snap_props,
                    )
            if new_rows:
                tx.append(
                    _arrow_table_from_rows(table, new_rows),
                    snapshot_properties=snap_props,
                )
            elif not has_deletes:
                tx.append(
                    _arrow_table_from_rows(table, []),
                    snapshot_properties=snap_props,
                )

        if get_table_watermark(table) != effective_watermark:
            record_watermark_snapshot(table, effective_watermark)
        return len(new_rows)

    def _commit_articles(
        self,
        table: Table,
        *,
        upserts: Sequence[StagedArticleUpsert],
        deleted_article_ids: Sequence[str],
        effective_watermark: datetime,
    ) -> tuple[int, int]:
        by_day: dict[date, list[StagedArticleUpsert]] = defaultdict(list)
        for snap in upserts:
            by_day[snap.published_day].append(snap)

        has_deletes = _has_matching_article_ids(table, deleted_article_ids)
        snap_props = {WATERMARK_PROPERTY: format_watermark(effective_watermark)}

        with table.transaction() as tx:
            if has_deletes:
                for chunk in _chunked(deleted_article_ids):
                    tx.delete(
                        _in_expr("article_id", chunk),
                        snapshot_properties=snap_props,
                    )
            for published_day in sorted(by_day.keys()):
                day_upserts = by_day[published_day]
                rows = [_upsert_to_silver_article_row(snap) for snap in day_upserts]
                df_day = _arrow_table_from_rows(table, rows)
                ids_for_day = sorted({snap.article_id for snap in day_upserts})
                overwrite_filter = And(
                    _eq_expr("published_day", published_day),
                    _in_expr("article_id", ids_for_day),
                )
                tx.overwrite(
                    df_day,
                    overwrite_filter=overwrite_filter,
                    snapshot_properties=snap_props,
                )
            if not has_deletes and not by_day:
                tx.append(
                    _arrow_table_from_rows(table, []),
                    snapshot_properties=snap_props,
                )

        if get_table_watermark(table) != effective_watermark:
            record_watermark_snapshot(table, effective_watermark)
        return len(upserts), len(deleted_article_ids)

    def _commit_rejections(
        self,
        table: Table,
        *,
        rejection_rows: Sequence[dict[str, Any]],
        deleted_article_ids: Sequence[str] = (),
        effective_watermark: datetime,
    ) -> int:
        deleted_id_set = frozenset(deleted_article_ids)
        filtered_rows = [
            row
            for row in rejection_rows
            if row.get("article_id") is None or str(row["article_id"]) not in deleted_id_set
        ]
        candidate_ids = [str(row["rejection_id"]) for row in filtered_rows]
        existing_ids = _existing_rejection_ids(table, candidate_ids)
        new_rows = [row for row in filtered_rows if str(row["rejection_id"]) not in existing_ids]
        has_deletes = _has_matching_article_ids(table, deleted_article_ids)
        snap_props = {WATERMARK_PROPERTY: format_watermark(effective_watermark)}

        with table.transaction() as tx:
            if has_deletes:
                for chunk in _chunked(deleted_article_ids):
                    tx.delete(
                        _in_expr("article_id", chunk),
                        snapshot_properties=snap_props,
                    )
            if new_rows or not has_deletes:
                tx.append(
                    _arrow_table_from_rows(table, new_rows),
                    snapshot_properties=snap_props,
                )

        if get_table_watermark(table) != effective_watermark:
            record_watermark_snapshot(table, effective_watermark)
        return len(new_rows)

    def _delete_from_fetch_log(
        self,
        table: Table,
        *,
        deleted_article_ids: Sequence[str],
        effective_watermark: datetime,
    ) -> None:
        if not _has_matching_article_ids(table, deleted_article_ids):
            return
        snap_props = {WATERMARK_PROPERTY: format_watermark(effective_watermark)}
        with table.transaction() as tx:
            for chunk in _chunked(deleted_article_ids):
                tx.delete(
                    _in_expr("article_id", chunk),
                    snapshot_properties=snap_props,
                )

    def commit_hour(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3StagingClient,
        hour: datetime,
        *,
        now: datetime | None = None,
        force: bool = False,
    ) -> HourCommitResult:
        """Commit one closed staging hour across `url_aliases`, `article_bodies`, and `articles`."""
        target_hour = utc_hour_floor(hour)
        now_utc = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        current_hour = utc_hour_floor(now_utc)

        # 1. Closed-hour guard (AC #2): never commit an open or future hour.
        if target_hour >= current_hour:
            raise ValueError(
                f"Cannot commit open or future hour {target_hour.isoformat()} "
                f"(current hour is {current_hour.isoformat()})"
            )

        # 2. Retention / lake_gap guard (AC #7): fail before touching Iceberg.
        retention_cutoff = current_hour - timedelta(days=self.staging_retention_days)
        if target_hour < retention_cutoff:
            raise LakeGapError(hour=target_hour, retention_cutoff=retention_cutoff)

        assert_no_open_transaction(conn)

        # 3. Resolve stale intents for this hour, then refuse to advance if any remain `intended`.
        sweep_stale_intents(
            conn,
            s3_client,
            bucket=self.staging_bucket,
            stale_after=self.intent_stale_after,
            now=now_utc,
            hour=target_hour,
        )

        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM ops.staged_log
                WHERE hour = %s
                  AND state = 'intended';
                """,
                (target_hour,),
            )
            intended_row = cur.fetchone()
            remaining_intended = int(intended_row[0]) if intended_row is not None else 0

        if remaining_intended > 0:
            logger.info(
                "Deferring lake commit for hour=%s: %d unresolved intended row(s) remain",
                target_hour.isoformat(),
                remaining_intended,
            )
            return HourCommitResult(
                hour=target_hour,
                skipped_unfinished_intents=True,
            )

        # 4. Ensure tables exist and inspect per-table watermarks for crash resumption.
        tables = self.ensure_tables()
        watermarks = self.get_watermarks(tables)
        rejections_wm = get_table_watermark(tables["rejections"])

        tables_to_commit: list[str] = []
        for table_name in COMMIT_TABLE_ORDER:
            wm = watermarks[table_name]
            if force or wm is None or wm < target_hour:
                tables_to_commit.append(table_name)
        commit_rejections = force or rejections_wm is None or rejections_wm < target_hour
        if not tables_to_commit and not commit_rejections:
            return HourCommitResult(hour=target_hour)

        # 5. Read `written` rows (highest version per article_id) and `ops.outcome_log` rows.
        raw_rows: list[tuple[Any, ...]] = []
        raw_outcome_rows: list[tuple[Any, ...]] = []
        with conn.transaction(), conn.cursor() as cur:
            if tables_to_commit:
                cur.execute(
                    """
                    SELECT staging_key, article_id, version
                    FROM ops.staged_log
                    WHERE hour = %s
                      AND state = 'written'
                    ORDER BY article_id ASC, version DESC;
                    """,
                    (target_hour,),
                )
                raw_rows = cur.fetchall()

            if commit_rejections:
                cur.execute(
                    """
                    SELECT
                        outcome_key,
                        occurred_at,
                        ingest_path,
                        outcome_kind,
                        reason_code,
                        stage,
                        source_id,
                        host,
                        raw_url,
                        article_id,
                        emitted_key,
                        bronze_pointer,
                        quarantine_pointer,
                        detail,
                        pipeline_version
                    FROM ops.outcome_log
                    WHERE hour = %s
                    ORDER BY occurred_at ASC, outcome_key ASC;
                    """,
                    (target_hour,),
                )
                raw_outcome_rows = cur.fetchall()

        rejection_rows = [_outcome_row_to_silver_rejection_dict(row) for row in raw_outcome_rows]

        winning_rows: list[tuple[str, str, int]] = []
        seen_articles: set[str] = set()
        for row in raw_rows:
            staging_key = str(row[0])
            article_id = str(row[1])
            version = int(row[2])
            if article_id in seen_articles:
                continue
            seen_articles.add(article_id)
            winning_rows.append((staging_key, article_id, version))

        # Transaction MUST be closed before S3 / Iceberg network I/O (Invariant 1).
        assert_no_open_transaction(conn)

        upserts: list[StagedArticleUpsert] = []
        deletes: list[StagedArticleDelete] = []
        takedown_deleted_ids: set[str] = set()
        if tables_to_commit:
            for staging_key, article_id, version in winning_rows:
                try:
                    snapshot: StagedSnapshot = read_staged_snapshot(
                        s3_client,
                        self.staging_bucket,
                        staging_key,
                    )
                except (ClientError, KeyError) as exc:
                    if isinstance(exc, ClientError):
                        code = str(exc.response.get("Error", {}).get("Code", ""))
                        if code not in {"NoSuchKey", "404", "NotFound"}:
                            raise
                    if self._is_article_taken_down(conn, article_id):
                        takedown_deleted_ids.add(article_id)
                        continue
                    raise
                if snapshot.article_id != article_id or snapshot.version != version:
                    raise ValueError(
                        f"Snapshot identity mismatch for {staging_key!r}: "
                        f"staged_log=({article_id!r}, {version}), "
                        f"snapshot=({snapshot.article_id!r}, {snapshot.version})"
                    )
                if isinstance(snapshot, StagedArticleUpsert):
                    upserts.append(snapshot)
                else:
                    deletes.append(snapshot)

        deleted_article_ids = sorted({snap.article_id for snap in deletes} | takedown_deleted_ids)

        # 6. Commit tables in exact D10 order: url_aliases -> article_bodies -> articles.
        aliases_appended = 0
        bodies_appended = 0
        articles_upserted = 0
        articles_deleted = 0
        committed_names: list[str] = []
        applied_article_rows = [
            LakeAppliedRow(staging_key=sk, article_id=aid, version=ver)
            for sk, aid, ver in winning_rows
        ]

        if "url_aliases" in tables_to_commit:
            effective_wm = self._effective_watermark(watermarks["url_aliases"], target_hour)
            aliases_appended = self._commit_url_aliases(
                tables["url_aliases"],
                upserts=upserts,
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_wm,
            )
            committed_names.append("url_aliases")
            alias_snap = tables["url_aliases"].current_snapshot()
            record_lake_applied_batch(
                conn,
                table_name="url_aliases",
                hour=target_hour,
                rows=applied_article_rows,
                snapshot_id=int(alias_snap.snapshot_id) if alias_snap is not None else None,
                applied_at=now_utc,
            )
            pa.default_memory_pool().release_unused()

        if "article_bodies" in tables_to_commit:
            effective_wm = self._effective_watermark(watermarks["article_bodies"], target_hour)
            bodies_appended = self._commit_article_bodies(
                tables["article_bodies"],
                upserts=upserts,
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_wm,
            )
            committed_names.append("article_bodies")
            body_snap = tables["article_bodies"].current_snapshot()
            record_lake_applied_batch(
                conn,
                table_name="article_bodies",
                hour=target_hour,
                rows=applied_article_rows,
                snapshot_id=int(body_snap.snapshot_id) if body_snap is not None else None,
                applied_at=now_utc,
            )
            pa.default_memory_pool().release_unused()

        if "articles" in tables_to_commit:
            effective_wm = self._effective_watermark(watermarks["articles"], target_hour)
            articles_upserted, articles_deleted = self._commit_articles(
                tables["articles"],
                upserts=upserts,
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_wm,
            )
            committed_names.append("articles")
            articles_snap = tables["articles"].current_snapshot()
            record_lake_applied_batch(
                conn,
                table_name="articles",
                hour=target_hour,
                rows=applied_article_rows,
                snapshot_id=int(articles_snap.snapshot_id) if articles_snap is not None else None,
                applied_at=now_utc,
            )
            pa.default_memory_pool().release_unused()

        rejections_appended = 0
        if commit_rejections or (
            deleted_article_ids
            and _has_matching_article_ids(tables["rejections"], deleted_article_ids)
        ):
            effective_rej_wm = self._effective_watermark(rejections_wm, target_hour)
            rejections_appended = self._commit_rejections(
                tables["rejections"],
                rejection_rows=rejection_rows if commit_rejections else (),
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_rej_wm,
            )

        if deleted_article_ids and "fetch_log" in tables:
            fetch_log_wm = get_table_watermark(tables["fetch_log"])
            effective_fetch_wm = self._effective_watermark(fetch_log_wm, target_hour)
            self._delete_from_fetch_log(
                tables["fetch_log"],
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_fetch_wm,
            )

        if commit_rejections:
            rej_snap = tables["rejections"].current_snapshot()
            record_lake_applied_batch(
                conn,
                table_name="rejections",
                hour=target_hour,
                rows=[
                    LakeAppliedRow(
                        staging_key=str(row["rejection_id"]),
                        article_id=(
                            str(row["article_id"]) if row["article_id"] is not None else None
                        ),
                        version=None,
                    )
                    for row in rejection_rows
                ],
                snapshot_id=int(rej_snap.snapshot_id) if rej_snap is not None else None,
                applied_at=now_utc,
            )

        return HourCommitResult(
            hour=target_hour,
            articles_upserted=articles_upserted,
            articles_deleted=articles_deleted,
            bodies_appended=bodies_appended,
            aliases_appended=aliases_appended,
            rejections_appended=rejections_appended,
            rejections_committed=commit_rejections,
            skipped_unfinished_intents=False,
            tables_committed=tuple(committed_names),
        )

    def _earliest_closed_staged_hour(
        self,
        conn: psycopg.Connection[Any],
        *,
        current_hour: datetime,
    ) -> datetime | None:
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                SELECT MIN(hour)
                FROM (
                    SELECT hour
                    FROM ops.staged_log
                    WHERE state IN ('written', 'intended')
                      AND hour < %s
                    UNION ALL
                    SELECT hour
                    FROM ops.outcome_log
                    WHERE hour < %s
                ) AS closed_hours;
                """,
                (current_hour, current_hour),
            )
            row = cur.fetchone()
        if row is None or row[0] is None:
            return None
        return utc_hour_floor(row[0])

    def commit_pending_hours(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3StagingClient,
        *,
        now: datetime | None = None,
    ) -> list[HourCommitResult]:
        """Commit every closed staging hour from per-table watermarks up to `current_hour - 1h`."""
        now_utc = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        current_hour = utc_hour_floor(now_utc)
        last_closed_hour = current_hour - timedelta(hours=1)

        assert_no_open_transaction(conn)

        tables = self.ensure_tables()
        self.backfill_lake_applied_log(conn, now=now_utc)
        watermarks = self.get_watermarks(tables)
        rejections_wm = get_table_watermark(tables["rejections"])
        existing_watermarks = [wm for wm in watermarks.values() if wm is not None]

        if len(existing_watermarks) == len(COMMIT_TABLE_ORDER):
            # All 3 article tables have a watermark; resume from the earliest watermark + 1h
            # (or rejections watermark + 1h if rejections lagged behind, or earliest closed
            # staged/outcome hour if rejections has never committed yet).
            start_hour = min(existing_watermarks) + timedelta(hours=1)
            if rejections_wm is not None:
                start_hour = min(start_hour, rejections_wm + timedelta(hours=1))
            else:
                earliest_staged = self._earliest_closed_staged_hour(conn, current_hour=current_hour)
                if earliest_staged is not None:
                    start_hour = min(start_hour, earliest_staged)
        elif not existing_watermarks:
            # Cold start: begin from earliest closed hour in staged_log / outcome_log.
            earliest_staged = self._earliest_closed_staged_hour(conn, current_hour=current_hour)
            if earliest_staged is None:
                return []
            start_hour = earliest_staged
        else:
            # Partial crash during the very first hour(s) before every table received a snapshot:
            # resume at the earliest hour that has not yet landed across all tables.
            earliest_wm = min(existing_watermarks)
            earliest_staged = self._earliest_closed_staged_hour(conn, current_hour=current_hour)
            start_hour = (
                min(earliest_wm, earliest_staged) if earliest_staged is not None else earliest_wm
            )

        if start_hour > last_closed_hour:
            return []

        results: list[HourCommitResult] = []
        cursor_hour = start_hour
        while cursor_hour <= last_closed_hour:
            result = self.commit_hour(
                conn,
                s3_client,
                cursor_hour,
                now=now_utc,
            )
            results.append(result)
            if result.skipped_unfinished_intents:
                # Never advance past an hour that still has unresolved `intended` rows.
                break
            cursor_hour += timedelta(hours=1)

        return results

    def replay_hour(
        self,
        conn: psycopg.Connection[Any],
        hour: datetime | str,
        *,
        s3_client: S3StagingClient | None = None,
        now: datetime | None = None,
        allow_below_watermark: bool = True,
    ) -> HourCommitResult:
        """Idempotently replay a single closed staging hour across all silver tables.

        Designed for ``nse-admin lake replay --hour H`` to remediate T3 tie-out divergence.
        When ``allow_below_watermark`` is True (default) and ``hour`` is older than a table's
        current ``nse.staging_watermark``, the table watermark is preserved at
        ``max(current_watermark, hour)`` so subsequent hours are never re-processed or lost.
        """
        target_hour = parse_utc_hour(hour)
        now_utc = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        current_hour = utc_hour_floor(now_utc)

        if target_hour >= current_hour:
            raise ValueError(
                f"Cannot replay open or future hour {target_hour.isoformat()} "
                f"(current hour is {current_hour.isoformat()})"
            )

        retention_cutoff = current_hour - timedelta(days=self.staging_retention_days)
        if target_hour < retention_cutoff:
            raise LakeGapError(hour=target_hour, retention_cutoff=retention_cutoff)

        assert_no_open_transaction(conn)

        if not allow_below_watermark:
            watermarks = self.get_all_watermarks()
            for table_name, wm in watermarks.items():
                if wm is not None and target_hour < wm:
                    raise ValueError(
                        f"Cannot replay hour {target_hour.isoformat()} below {table_name} "
                        f"watermark {wm.isoformat()} when allow_below_watermark=False"
                    )

        resolved_s3 = s3_client if s3_client is not None else _create_s3_client(get_settings())
        return self.commit_hour(
            conn,
            resolved_s3,
            target_hour,
            now=now_utc,
            force=True,
        )

    def run_reconciliation_once(
        self,
        conn: psycopg.Connection[Any],
        *,
        hour: datetime | None = None,
        now: datetime | None = None,
        sqs_client: Any | None = None,
        index_live_queue_url: str | None = None,
        index_backfill_queue_url: str | None = None,
        dlq_depth_map: Mapping[str, int] | None = None,
        index_queue_depth: int = 0,
        lookback_hours: int = 24,
    ) -> list[HourlyReconciliationReport]:
        """Evaluate T1-T4 tie-outs and automatically replay missing T2 serving keys (§5.1)."""
        if isinstance(lookback_hours, bool) or lookback_hours < 1:
            raise ValueError(f"lookback_hours must be >= 1, got {lookback_hours!r}")

        now_utc = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        current_hour = utc_hour_floor(now_utc)
        assert_no_open_transaction(conn)

        tables = self.ensure_tables()
        articles_watermark = get_table_watermark(tables["articles"])

        target_hours: list[datetime] = []
        if hour is not None:
            target_hours.append(utc_hour_floor(hour))
        else:
            reportable_end = current_hour - REPORTING_LAG
            cursor_hour = current_hour - timedelta(hours=lookback_hours)
            while cursor_hour <= reportable_end:
                target_hours.append(cursor_hour)
                cursor_hour += timedelta(hours=1)

        reports: list[HourlyReconciliationReport] = []
        for target_hour in target_hours:
            results = evaluate_hourly_tieouts(
                conn,
                target_hour,
                articles_watermark=articles_watermark,
                now=now_utc,
                dlq_depth_map=dlq_depth_map,
                index_queue_depth=index_queue_depth,
                persist=True,
            )
            t2 = results["T2"]
            replayed = 0
            if (
                t2.divergent_count > 0
                and sqs_client is not None
                and index_live_queue_url is not None
            ):
                replayed = replay_missing_t2_keys(
                    conn,
                    sqs_client,
                    staging_bucket=self.staging_bucket,
                    index_live_queue_url=index_live_queue_url,
                    index_backfill_queue_url=index_backfill_queue_url,
                    hour=target_hour,
                    now=now_utc,
                )
                if replayed > 0:
                    updated_t2 = TieOutResult(
                        hour=t2.hour,
                        tieout=t2.tieout,
                        evaluated_at=t2.evaluated_at,
                        total_keys=t2.total_keys,
                        terminal_count=t2.terminal_count,
                        in_flight_count=t2.in_flight_count,
                        divergent_count=t2.divergent_count,
                        divergence_threshold=t2.divergence_threshold,
                        recon_divergence=t2.recon_divergence,
                        replayed_count=replayed,
                        details=t2.details,
                    )
                    save_tieout_result(conn, updated_t2)
                    results["T2"] = updated_t2

            reports.append(
                HourlyReconciliationReport(
                    hour=target_hour,
                    evaluated_at=now_utc,
                    results=results,
                    replayed_t2_keys=replayed,
                )
            )

        return reports


def _create_s3_client(settings: Settings) -> Any:
    """Create the configured S3 client lazily to avoid circular imports with `nse.local_stack`."""
    from nse.local_stack import create_s3_client

    return create_s3_client(settings)


def _create_sqs_client(settings: Settings) -> Any:
    """Create the configured SQS client lazily to avoid circular imports with `nse.local_stack`."""
    from nse.local_stack import create_sqs_client

    return create_sqs_client(settings)


def _resolve_reconciliation_queues(
    sqs_client: Any,
    cfg: Settings,
) -> tuple[str | None, str | None, int, dict[str, int]]:
    """Resolve index queue URLs and approximate queue/DLQ depths for reconciliation."""
    live_url: str | None = None
    backfill_url: str | None = None
    index_depth = 0
    dlq_depths: dict[str, int] = {}

    for attr_name, queue_name in (
        ("live", cfg.queue_index_live),
        ("backfill", cfg.queue_index_backfill),
    ):
        try:
            url = str(sqs_client.get_queue_url(QueueName=queue_name)["QueueUrl"])
            if attr_name == "live":
                live_url = url
            else:
                backfill_url = url
            index_depth += get_sqs_queue_depth(sqs_client, url)
        except Exception:
            logger.debug("Could not inspect queue %s during reconciliation", queue_name)

    for queue_name in cfg.all_queues:
        dlq_name = f"{queue_name}-dlq"
        try:
            dlq_url = str(sqs_client.get_queue_url(QueueName=dlq_name)["QueueUrl"])
            dlq_depths[dlq_name] = get_sqs_queue_depth(sqs_client, dlq_url)
        except Exception:
            logger.debug("Could not inspect DLQ %s during reconciliation", dlq_name)

    return live_url, backfill_url, index_depth, dlq_depths


def _last_maintenance_day(conn: psycopg.Connection[Any]) -> date | None:
    """Read the most recent UTC date on which daily maintenance completed, if recorded."""
    if not hasattr(conn, "transaction") or not hasattr(conn, "cursor"):
        return None
    try:
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                SELECT MAX((last_vacuumed_at AT TIME ZONE 'UTC')::date)
                FROM ops.lake_health;
                """
            )
            row = cur.fetchone()
    except psycopg.Error:
        return None
    if row is None or row[0] is None:
        return None
    val = row[0]
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    return None


def collect_and_record_lake_metrics(
    conn: psycopg.Connection[Any],
    committer: LakeCommitter,
    metrics: CloudWatchMetricsPublisher,
    *,
    now: datetime | None = None,
    lake_gap_detected: bool = False,
) -> None:
    """Collect lake, reconciliation, freshness, and feed-health gauges for CloudWatch (D18)."""
    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)

    try:
        articles_wm = committer.get_watermarks().get("articles")
    except Exception as exc:
        logger.warning("Failed to read articles watermark for CloudWatch metrics: %s", exc)
        articles_wm = None

    if articles_wm is not None:
        lag_hours = max(0.0, (now_utc - articles_wm).total_seconds() / 3600.0)
        metrics.set_gauge("lake_watermark_lag_hours", lag_hours)

    metrics.set_gauge("lake_gap", 1.0 if lake_gap_detected else 0.0)

    if not hasattr(conn, "transaction") or not hasattr(conn, "cursor"):
        return

    window_start_24h = now_utc - timedelta(hours=24)
    try:
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM ops.tieout_results
                    WHERE hour >= %s
                      AND recon_divergence
                );
                """,
                (window_start_24h,),
            )
            recon_row = cur.fetchone()
            has_recon_div = bool(recon_row is not None and recon_row[0])
            metrics.set_gauge("recon_divergence", 1.0 if has_recon_div else 0.0)

            cur.execute(
                """
                SELECT percentile_cont(0.95) WITHIN GROUP (
                    ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (indexed_at - first_seen_at)))
                )
                FROM serve.articles
                WHERE ingest_path = 'live'
                  AND indexed_at >= %s;
                """,
                (window_start_24h,),
            )
            lag_row = cur.fetchone()
            if lag_row is not None and lag_row[0] is not None:
                metrics.set_gauge("pipeline_lag_p95_seconds", float(lag_row[0]))

            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE NOT disabled)::bigint AS enabled,
                    COUNT(*) FILTER (WHERE NOT disabled AND is_stale)::bigint AS stale
                FROM ctl.feed_poll_state;
                """
            )
            feed_row = cur.fetchone()
            if feed_row is not None:
                enabled = int(feed_row[0])
                stale = int(feed_row[1])
                ratio = (stale / enabled) if enabled > 0 else 0.0
                metrics.set_gauge("feeds_stale_ratio", ratio)
    except psycopg.Error as exc:
        logger.warning("Failed to query Postgres metrics for CloudWatch: %s", exc)


def run_lake_committer_loop(
    settings: Settings | None = None,
    *,
    once: bool = False,
    reconcile: bool = False,
    maintenance: bool = False,
    sweep_interval_seconds: int | None = None,
    commit_interval_seconds: int | None = None,
    reconcile_interval_seconds: int = DEFAULT_RECONCILE_INTERVAL_SECONDS,
    max_iterations: int | None = None,
    stop_event: threading.Event | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    now_fn: Callable[[], datetime] | None = None,
    metrics_publisher: CloudWatchMetricsPublisher | None = None,
) -> int:
    """Run the lake-committer service (sweeper, hourly tie-outs, daily maintenance; D6, §5.1)."""
    cfg = settings or get_settings()
    sweep_interval = (
        sweep_interval_seconds
        if sweep_interval_seconds is not None
        else cfg.sweeper_interval_seconds
    )
    commit_interval = (
        commit_interval_seconds
        if commit_interval_seconds is not None
        else cfg.lake_commit_interval_seconds
    )
    if sweep_interval < 1:
        raise ValueError(f"sweep_interval_seconds must be >= 1, got {sweep_interval!r}")
    if commit_interval < 1:
        raise ValueError(f"commit_interval_seconds must be >= 1, got {commit_interval!r}")
    if reconcile_interval_seconds < 1:
        raise ValueError(
            f"reconcile_interval_seconds must be >= 1, got {reconcile_interval_seconds!r}"
        )
    if max_iterations is not None and max_iterations < 1:
        raise ValueError(f"max_iterations must be >= 1, got {max_iterations!r}")

    catalog = load_iceberg_catalog(cfg)
    s3_client = _create_s3_client(cfg)
    committer = LakeCommitter(
        catalog=catalog,
        staging_bucket=cfg.staging_bucket,
        namespace=cfg.iceberg_namespace,
        staging_retention_days=cfg.staging_retention_days,
    )
    committer.ensure_tables()
    startup_now = now_fn() if now_fn is not None else None
    with psycopg.connect(cfg.database_url) as conn:
        backfilled = committer.backfill_lake_applied_log(conn, now=startup_now)
        if any(backfilled.values()):
            logger.info("Backfilled ops.lake_applied_log on startup: %s", backfilled)
        last_maintenance_day = None if maintenance else _last_maintenance_day(conn)

    shutdown = stop_event or threading.Event()
    install_signals = stop_event is None and threading.current_thread() is threading.main_thread()
    if install_signals:

        def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
            shutdown.set()

        signal.signal(signal.SIGTERM, _handle_shutdown)
        signal.signal(signal.SIGINT, _handle_shutdown)

    next_sweep_at = monotonic()
    next_commit_at = next_sweep_at
    next_reconcile_at = next_sweep_at if reconcile else next_sweep_at + reconcile_interval_seconds
    metrics_interval = cfg.metrics_publish_interval_seconds
    next_metrics_at = next_sweep_at
    iterations = 0
    one_shot = once or reconcile or maintenance
    lake_gap_detected = False
    metrics = metrics_publisher or CloudWatchMetricsPublisher.from_settings(cfg)

    with metrics:
        while not shutdown.is_set():
            now_mono = monotonic()
            now_utc = now_fn() if now_fn is not None else datetime.now(UTC)
            due_sweep = (once and not reconcile and not maintenance) or (
                not one_shot and now_mono >= next_sweep_at
            )
            due_commit = (once and not reconcile and not maintenance) or (
                not one_shot and now_mono >= next_commit_at
            )
            due_reconcile = reconcile or (not one_shot and now_mono >= next_reconcile_at)
            due_maintenance = maintenance or (
                not one_shot and is_daily_maintenance_due(now_utc, last_maintenance_day)
            )
            due_metrics = one_shot or now_mono >= next_metrics_at

            if due_sweep or due_commit or due_reconcile or due_maintenance or due_metrics:
                current_utc = now_fn() if now_fn is not None else None
                with psycopg.connect(cfg.database_url) as conn:
                    if due_sweep:
                        sweep_result = sweep_stale_intents(
                            conn,
                            s3_client,
                            bucket=cfg.staging_bucket,
                            stale_after=committer.intent_stale_after,
                            now=current_utc,
                        )
                        if sweep_result.inspected > 0:
                            logger.info(
                                "Swept staging intents: inspected=%d confirmed=%d abandoned=%d",
                                sweep_result.inspected,
                                sweep_result.confirmed,
                                sweep_result.abandoned,
                            )
                        next_sweep_at = now_mono + sweep_interval

                    if due_commit:
                        try:
                            commit_results = committer.commit_pending_hours(
                                conn,
                                s3_client,
                                now=current_utc,
                            )
                            lake_gap_detected = False
                            for res in commit_results:
                                if res.skipped_unfinished_intents:
                                    logger.info(
                                        "Lake commit paused on unfinished intents for hour=%s",
                                        res.hour.isoformat(),
                                    )
                                else:
                                    logger.info(
                                        "Committed hour=%s tables=%s upserted=%d deleted=%d "
                                        "bodies=%d aliases=%d",
                                        res.hour.isoformat(),
                                        ",".join(res.tables_committed),
                                        res.articles_upserted,
                                        res.articles_deleted,
                                        res.bodies_appended,
                                        res.aliases_appended,
                                    )
                        except LakeGapError:
                            lake_gap_detected = True
                            logger.exception("LakeGapError during pending-hour commit")
                            if one_shot:
                                collect_and_record_lake_metrics(
                                    conn,
                                    committer,
                                    metrics,
                                    now=current_utc or now_utc,
                                    lake_gap_detected=True,
                                )
                                raise
                        next_commit_at = now_mono + commit_interval

                    if due_reconcile:
                        sqs_client = _create_sqs_client(cfg)
                        live_url, backfill_url, index_depth, dlq_depths = (
                            _resolve_reconciliation_queues(sqs_client, cfg)
                        )
                        recon_reports = committer.run_reconciliation_once(
                            conn,
                            now=current_utc,
                            sqs_client=sqs_client,
                            index_live_queue_url=live_url,
                            index_backfill_queue_url=backfill_url,
                            dlq_depth_map=dlq_depths,
                            index_queue_depth=index_depth,
                        )
                        for report in recon_reports:
                            if report.has_divergence or report.replayed_t2_keys > 0:
                                logger.info(
                                    "Reconciled hour=%s has_divergence=%s replayed_t2=%d",
                                    report.hour.isoformat(),
                                    report.has_divergence,
                                    report.replayed_t2_keys,
                                )
                        next_reconcile_at = now_mono + reconcile_interval_seconds

                    if due_maintenance:
                        run_daily_maintenance(
                            conn,
                            catalog=catalog,
                            s3_client=s3_client,
                            settings=cfg,
                            now=current_utc,
                        )
                        last_maintenance_day = (current_utc or now_utc).astimezone(UTC).date()

                    if due_metrics:
                        collect_and_record_lake_metrics(
                            conn,
                            committer,
                            metrics,
                            now=current_utc or now_utc,
                            lake_gap_detected=lake_gap_detected,
                        )
                        next_metrics_at = now_mono + metrics_interval

            iterations += 1
            if one_shot or (max_iterations is not None and iterations >= max_iterations):
                break

            sleep_for = max(
                0.0,
                min(next_sweep_at, next_commit_at, next_reconcile_at, next_metrics_at)
                - monotonic(),
            )
            if sleep_for > 0:
                shutdown.wait(timeout=sleep_for)

    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse lake-committer`."""
    parser = argparse.ArgumentParser(
        prog="nse lake-committer",
        description=(
            "Commit closed staging hours to silver Iceberg tables, run the "
            "staging-intent sweeper, and evaluate hourly tie-outs."
        ),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one staging-intent sweep and commit all pending closed hours, then exit.",
    )
    parser.add_argument(
        "--reconcile",
        action="store_true",
        help="Run one hourly tie-out evaluation (T1-T4) and T2 replay pass, then exit.",
    )
    parser.add_argument(
        "--maintenance",
        action="store_true",
        help="Run one daily lake maintenance pass (compaction, retention, VACUUM, ctl dump).",
    )
    parser.add_argument(
        "--sweep-interval",
        type=int,
        default=None,
        help=(
            "Seconds between staging-intent sweeper runs "
            "(defaults to NSE_SWEEPER_INTERVAL_SECONDS, 60)."
        ),
    )
    parser.add_argument(
        "--commit-interval",
        type=int,
        default=None,
        help=(
            "Seconds between pending-hour commit passes "
            "(defaults to NSE_LAKE_COMMIT_INTERVAL_SECONDS, 300)."
        ),
    )
    args = parser.parse_args(argv)
    return run_lake_committer_loop(
        once=args.once,
        reconcile=args.reconcile,
        maintenance=args.maintenance,
        sweep_interval_seconds=args.sweep_interval,
        commit_interval_seconds=args.commit_interval,
    )


__all__ = [
    "COMMIT_TABLE_ORDER",
    "DEFAULT_RECONCILE_INTERVAL_SECONDS",
    "HourCommitResult",
    "LakeCommitter",
    "LakeGapError",
    "S3StagingClient",
    "main",
    "parse_utc_hour",
    "run_lake_committer_loop",
]


if __name__ == "__main__":
    sys.exit(main())
