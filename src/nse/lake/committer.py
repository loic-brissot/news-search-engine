"""Hourly Iceberg lake committer with per-table watermarks and sweeper (Invariant 4, D10)."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
import time
from collections import defaultdict
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from types import FrameType
from typing import Any, Final, Protocol

import psycopg
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import And, BooleanExpression, EqualTo, In
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.table import Table

from nse.config import Settings, get_settings
from nse.contracts.snapshots import StagedArticleDelete, StagedArticleUpsert, StagedSnapshot
from nse.lake.catalog import load_iceberg_catalog
from nse.lake.tables import (
    WATERMARK_PROPERTY,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
    record_watermark_snapshot,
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
        """Return the current `nse.staging_watermark` for each committed silver table."""
        resolved = tables if tables is not None else self.ensure_tables()
        return {name: get_table_watermark(resolved[name]) for name in COMMIT_TABLE_ORDER}

    def _effective_watermark(
        self,
        current_watermark: datetime | None,
        target_hour: datetime,
    ) -> datetime:
        if current_watermark is None:
            return target_hour
        return max(current_watermark, target_hour)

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

        tables_to_commit: list[str] = []
        for table_name in COMMIT_TABLE_ORDER:
            wm = watermarks[table_name]
            if force or wm is None or wm < target_hour:
                tables_to_commit.append(table_name)
        if not tables_to_commit:
            return HourCommitResult(hour=target_hour)

        # 5. Read `written` rows only and keep strictly the highest version per article_id.
        with conn.transaction(), conn.cursor() as cur:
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
        for staging_key, article_id, version in winning_rows:
            snapshot: StagedSnapshot = read_staged_snapshot(
                s3_client,
                self.staging_bucket,
                staging_key,
            )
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

        deleted_article_ids = sorted({snap.article_id for snap in deletes})

        # 6. Commit tables in exact D10 order: url_aliases -> article_bodies -> articles.
        aliases_appended = 0
        bodies_appended = 0
        articles_upserted = 0
        articles_deleted = 0
        committed_names: list[str] = []

        if "url_aliases" in tables_to_commit:
            effective_wm = self._effective_watermark(watermarks["url_aliases"], target_hour)
            aliases_appended = self._commit_url_aliases(
                tables["url_aliases"],
                upserts=upserts,
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_wm,
            )
            committed_names.append("url_aliases")

        if "article_bodies" in tables_to_commit:
            effective_wm = self._effective_watermark(watermarks["article_bodies"], target_hour)
            bodies_appended = self._commit_article_bodies(
                tables["article_bodies"],
                upserts=upserts,
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_wm,
            )
            committed_names.append("article_bodies")

        if "articles" in tables_to_commit:
            effective_wm = self._effective_watermark(watermarks["articles"], target_hour)
            articles_upserted, articles_deleted = self._commit_articles(
                tables["articles"],
                upserts=upserts,
                deleted_article_ids=deleted_article_ids,
                effective_watermark=effective_wm,
            )
            committed_names.append("articles")

        return HourCommitResult(
            hour=target_hour,
            articles_upserted=articles_upserted,
            articles_deleted=articles_deleted,
            bodies_appended=bodies_appended,
            aliases_appended=aliases_appended,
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
                FROM ops.staged_log
                WHERE state IN ('written', 'intended')
                  AND hour < %s;
                """,
                (current_hour,),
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
        watermarks = self.get_watermarks(tables)
        existing_watermarks = [wm for wm in watermarks.values() if wm is not None]

        if len(existing_watermarks) == len(COMMIT_TABLE_ORDER):
            # All 3 tables have a watermark; resume from the earliest watermark + 1h.
            start_hour = min(existing_watermarks) + timedelta(hours=1)
        elif not existing_watermarks:
            # Cold start: begin from the earliest closed hour present in ops.staged_log.
            earliest_staged = self._earliest_closed_staged_hour(conn, current_hour=current_hour)
            if earliest_staged is None:
                return []
            start_hour = earliest_staged
        else:
            # Partial crash during the very first hour(s) before every table received a snapshot:
            # resume at the earliest hour that has not yet landed across all 3 tables.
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


def _create_s3_client(settings: Settings) -> Any:
    """Create the configured S3 client lazily to avoid circular imports with `nse.local_stack`."""
    from nse.local_stack import create_s3_client

    return create_s3_client(settings)


def run_lake_committer_loop(
    settings: Settings | None = None,
    *,
    once: bool = False,
    sweep_interval_seconds: int | None = None,
    commit_interval_seconds: int | None = None,
    max_iterations: int | None = None,
    stop_event: threading.Event | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    now_fn: Callable[[], datetime] | None = None,
) -> int:
    """Run the lake-committer service hosting the 1-minute staging-intent sweeper (AC #8)."""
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

    shutdown = stop_event or threading.Event()
    install_signals = stop_event is None and threading.current_thread() is threading.main_thread()
    if install_signals:

        def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
            shutdown.set()

        signal.signal(signal.SIGTERM, _handle_shutdown)
        signal.signal(signal.SIGINT, _handle_shutdown)

    next_sweep_at = monotonic()
    next_commit_at = next_sweep_at
    iterations = 0

    while not shutdown.is_set():
        now_mono = monotonic()
        due_sweep = once or now_mono >= next_sweep_at
        due_commit = once or now_mono >= next_commit_at

        if due_sweep or due_commit:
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
                    commit_results = committer.commit_pending_hours(
                        conn,
                        s3_client,
                        now=current_utc,
                    )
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
                    next_commit_at = now_mono + commit_interval

        iterations += 1
        if once or (max_iterations is not None and iterations >= max_iterations):
            break

        sleep_for = max(0.0, min(next_sweep_at, next_commit_at) - monotonic())
        if sleep_for > 0:
            shutdown.wait(timeout=sleep_for)

    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse lake-committer`."""
    parser = argparse.ArgumentParser(
        prog="nse lake-committer",
        description=(
            "Commit closed staging hours to silver Iceberg tables and run the "
            "staging-intent sweeper."
        ),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one staging-intent sweep and commit all pending closed hours, then exit.",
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
        sweep_interval_seconds=args.sweep_interval,
        commit_interval_seconds=args.commit_interval,
    )


__all__ = [
    "COMMIT_TABLE_ORDER",
    "HourCommitResult",
    "LakeCommitter",
    "LakeGapError",
    "S3StagingClient",
    "main",
    "run_lake_committer_loop",
]


if __name__ == "__main__":
    sys.exit(main())
