"""Hourly tie-outs T1-T4 and automatic T2 serving replay (§5.1, TASK-32)."""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Final, Literal, Protocol
from urllib.parse import quote

import psycopg

from nse.politeness.state import ensure_connection_idle
from nse.staging.commit import assert_no_open_transaction
from nse.staging.keys import coerce_utc_datetime, utc_hour_floor

logger = logging.getLogger(__name__)

type TieOutKind = Literal["T1", "T2", "T3", "T4"]
type KeyStatus = Literal["terminal", "in_flight", "divergent"]

TIEOUT_KINDS: Final[tuple[TieOutKind, ...]] = ("T1", "T2", "T3", "T4")
REPORTING_LAG: Final[timedelta] = timedelta(hours=2)
DIVERGENCE_AGE: Final[timedelta] = timedelta(hours=6)
DEFAULT_PHASE2_PENDING_DEADLINE: Final[timedelta] = timedelta(minutes=5)
DEFAULT_PHASE2_ENQUEUED_DEADLINE: Final[timedelta] = timedelta(hours=2)
MIN_DIVERGENCE_COUNT: Final[float] = 5.0
DIVERGENCE_RATIO: Final[float] = 0.005
_MAX_SAMPLE_KEYS: Final[int] = 20


class SQSSendClient(Protocol):
    """Minimal SQS client interface for sending T2 replay messages and reading queue depths."""

    def send_message(
        self,
        *,
        QueueUrl: str,
        MessageBody: str,
    ) -> Any: ...


def compute_divergence_threshold(total_keys: int) -> float:
    """Return the §5.1 divergence threshold `max(5, 0.5% * total_keys)`."""
    if isinstance(total_keys, bool) or total_keys < 0:
        raise ValueError(f"total_keys must be >= 0, got {total_keys!r}")
    return max(MIN_DIVERGENCE_COUNT, DIVERGENCE_RATIO * total_keys)


def is_recon_divergent(divergent_count: int, total_keys: int) -> bool:
    """Return True when `divergent_count` strictly exceeds `max(5, 0.5% * total_keys)` (§5.1)."""
    if isinstance(divergent_count, bool) or divergent_count < 0:
        raise ValueError(f"divergent_count must be >= 0, got {divergent_count!r}")
    return float(divergent_count) > compute_divergence_threshold(total_keys)


@dataclass(frozen=True, slots=True)
class TieOutResult:
    """Evaluated tie-out result for a single `(hour, tieout)` pair (§5.1)."""

    hour: datetime
    tieout: TieOutKind
    evaluated_at: datetime
    total_keys: int
    terminal_count: int
    in_flight_count: int
    divergent_count: int
    divergence_threshold: float
    recon_divergence: bool
    replayed_count: int = 0
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class HourlyReconciliationReport:
    """Summary of evaluating T1-T4 and automatic T2 replay for a single closed hour."""

    hour: datetime
    evaluated_at: datetime
    results: dict[TieOutKind, TieOutResult]
    replayed_t2_keys: int = 0

    @property
    def has_divergence(self) -> bool:
        return any(result.recon_divergence for result in self.results.values())


def _normalize_dlq_depths(dlq_depth_map: Mapping[str, int] | None) -> dict[str, int]:
    if not dlq_depth_map:
        return {}
    return {str(k): max(0, int(v)) for k, v in dlq_depth_map.items()}


def _has_intake_dlq_backlog(dlq_depths: Mapping[str, int], emitter: str) -> bool:
    if not dlq_depths:
        return False
    relevant_keys: tuple[str, ...]
    if emitter == "article_fetcher":
        relevant_keys = ("process", "nse-process-dlq", "article-fetch", "nse-article-fetch-dlq")
    else:
        relevant_keys = ("process", "nse-process-dlq")
    if any(dlq_depths.get(k, 0) > 0 for k in relevant_keys):
        return True
    # Fall back to any non-zero DLQ if caller passed custom queue names.
    return any(depth > 0 for depth in dlq_depths.values())


def classify_t1_key(
    *,
    emitted_at: datetime,
    now: datetime,
    state: str,
    emitter: str,
    has_written_staged: bool,
    has_outcome: bool,
    has_intended_staged: bool,
    dlq_depth_map: Mapping[str, int] | None = None,
) -> tuple[KeyStatus, str | None]:
    """Classify a single `ops.emitted_log` key for T1 (Intake) per §5.1."""
    if has_written_staged or has_outcome:
        return "terminal", None

    emitted_utc = coerce_utc_datetime(emitted_at, field_name="emitted_at")
    now_utc = coerce_utc_datetime(now, field_name="now")
    age = now_utc - emitted_utc

    if state == "emitted":
        return "in_flight", "emitted_unacked"
    if has_intended_staged:
        return "in_flight", "intended_staging"
    if _has_intake_dlq_backlog(_normalize_dlq_depths(dlq_depth_map), emitter):
        return "in_flight", "dlq_awaiting_redrive"
    if age <= DIVERGENCE_AGE:
        return "in_flight", "within_6h_window"
    return "divergent", "missing_staged_or_outcome"


def classify_t2_key(
    *,
    written_at: datetime,
    now: datetime,
    has_indexed: bool,
    index_queue_depth: int = 0,
    dlq_depth_map: Mapping[str, int] | None = None,
) -> tuple[KeyStatus, str | None]:
    """Classify a single `written` `ops.staged_log` key for T2 (Serving) per §5.1."""
    if has_indexed:
        return "terminal", None

    written_utc = coerce_utc_datetime(written_at, field_name="written_at")
    now_utc = coerce_utc_datetime(now, field_name="now")
    age = now_utc - written_utc

    dlq_depths = _normalize_dlq_depths(dlq_depth_map)
    if any(
        dlq_depths.get(k, 0) > 0
        for k in ("index-live", "index-backfill", "nse-index-live-dlq", "nse-index-backfill-dlq")
    ):
        return "in_flight", "dlq_awaiting_redrive"
    if index_queue_depth > 0:
        return "in_flight", "index_queue_backlog"
    if age <= DIVERGENCE_AGE:
        return "in_flight", "within_6h_window"
    return "divergent", "missing_indexed_log"


def classify_t3_key(
    *,
    written_at: datetime,
    now: datetime,
    hour: datetime,
    articles_watermark: datetime | None,
    has_lake_applied: bool,
) -> tuple[KeyStatus, str | None]:
    """Classify a single deduplicated `written` key for T3 (Lake) per §5.1."""
    if has_lake_applied:
        return "terminal", None

    hour_utc = utc_hour_floor(hour)
    written_utc = coerce_utc_datetime(written_at, field_name="written_at")
    now_utc = coerce_utc_datetime(now, field_name="now")
    age = now_utc - written_utc

    if articles_watermark is None or hour_utc > utc_hour_floor(articles_watermark):
        return "in_flight", "awaiting_lake_commit"
    if age <= DIVERGENCE_AGE:
        return "in_flight", "within_6h_window"
    return "divergent", "missing_lake_applied"


def classify_t4_key(
    *,
    phase2_state: str,
    state_at: datetime,
    enqueued_at: datetime | None,
    now: datetime,
    superseded_by: str | None,
    has_fetcher_emit: bool,
    has_phase2_outcome: bool,
    pending_deadline: timedelta = DEFAULT_PHASE2_PENDING_DEADLINE,
    enqueued_deadline: timedelta = DEFAULT_PHASE2_ENQUEUED_DEADLINE,
) -> tuple[KeyStatus, str | None]:
    """Classify a single `ctl.article_registry` Phase 2 row for T4 (Phase 2) per §5.1."""
    if (
        phase2_state in {"done", "frozen", "skipped"}
        or superseded_by is not None
        or has_fetcher_emit
        or has_phase2_outcome
    ):
        return "terminal", None

    state_utc = coerce_utc_datetime(state_at, field_name="state_at")
    now_utc = coerce_utc_datetime(now, field_name="now")
    age = now_utc - state_utc

    if phase2_state == "pending":
        if age <= pending_deadline:
            return "in_flight", "within_pending_deadline"
    elif phase2_state in {"enqueued", "recheck_enqueued"}:
        enqueued_ref = (
            coerce_utc_datetime(enqueued_at, field_name="enqueued_at")
            if enqueued_at is not None
            else state_utc
        )
        if now_utc - enqueued_ref <= enqueued_deadline:
            return "in_flight", "within_enqueued_deadline"

    if age <= DIVERGENCE_AGE:
        return "in_flight", "within_6h_window"
    return "divergent", f"stuck_{phase2_state}"


def _build_tieout_result(
    *,
    hour: datetime,
    tieout: TieOutKind,
    evaluated_at: datetime,
    terminal_count: int,
    in_flight_count: int,
    divergent_count: int,
    in_flight_reasons: Counter[str],
    sample_divergent_keys: Sequence[str],
    replayed_count: int = 0,
) -> TieOutResult:
    total_keys = terminal_count + in_flight_count + divergent_count
    threshold = compute_divergence_threshold(total_keys)
    divergent = is_recon_divergent(divergent_count, total_keys)
    details: dict[str, Any] = {}
    if in_flight_reasons:
        details["in_flight_reasons"] = dict(sorted(in_flight_reasons.items()))
    if sample_divergent_keys:
        details["sample_divergent_keys"] = list(sample_divergent_keys[:_MAX_SAMPLE_KEYS])
    return TieOutResult(
        hour=utc_hour_floor(hour),
        tieout=tieout,
        evaluated_at=coerce_utc_datetime(evaluated_at, field_name="evaluated_at"),
        total_keys=total_keys,
        terminal_count=terminal_count,
        in_flight_count=in_flight_count,
        divergent_count=divergent_count,
        divergence_threshold=threshold,
        recon_divergence=divergent,
        replayed_count=replayed_count,
        details=details,
    )


def evaluate_t1_intake(
    conn: psycopg.Connection[Any],
    hour: datetime,
    *,
    now: datetime | None = None,
    dlq_depth_map: Mapping[str, int] | None = None,
) -> TieOutResult:
    """Evaluate T1 (Intake): `ops.emitted_log` vs `ops.staged_log` / `ops.outcome_log`."""
    target_hour = utc_hour_floor(hour)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                e.emitted_key,
                e.emitted_at,
                e.state,
                e.emitter,
                EXISTS (
                    SELECT 1
                    FROM ops.staged_log AS s
                    WHERE s.state = 'written'
                      AND (
                          s.emitted_key = e.emitted_key
                          OR (
                              e.emitter = 'article_fetcher'
                              AND e.article_id IS NOT NULL
                              AND s.article_id = e.article_id
                              AND COALESCE(s.written_at, s.created_at) >= e.emitted_at
                          )
                      )
                ) AS has_written_staged,
                EXISTS (
                    SELECT 1
                    FROM ops.outcome_log AS o
                    WHERE o.emitted_key = e.emitted_key
                ) AS has_outcome,
                EXISTS (
                    SELECT 1
                    FROM ops.staged_log AS s
                    WHERE s.state = 'intended'
                      AND (
                          s.emitted_key = e.emitted_key
                          OR (
                              e.emitter = 'article_fetcher'
                              AND e.article_id IS NOT NULL
                              AND s.article_id = e.article_id
                              AND s.created_at >= e.emitted_at
                          )
                      )
                ) AS has_intended_staged
            FROM ops.emitted_log AS e
            WHERE e.hour = %s
            ORDER BY e.emitted_at ASC, e.emitted_key ASC;
            """,
            (target_hour,),
        )
        rows = cur.fetchall()

    terminal_count = 0
    in_flight_count = 0
    divergent_count = 0
    in_flight_reasons: Counter[str] = Counter()
    sample_divergent_keys: list[str] = []

    for row in rows:
        emitted_key = str(row[0])
        emitted_at = coerce_utc_datetime(row[1], field_name="emitted_at")
        state = str(row[2])
        emitter = str(row[3])
        has_written_staged = bool(row[4])
        has_outcome = bool(row[5])
        has_intended_staged = bool(row[6])

        status, reason = classify_t1_key(
            emitted_at=emitted_at,
            now=ref_now,
            state=state,
            emitter=emitter,
            has_written_staged=has_written_staged,
            has_outcome=has_outcome,
            has_intended_staged=has_intended_staged,
            dlq_depth_map=dlq_depth_map,
        )
        if status == "terminal":
            terminal_count += 1
        elif status == "in_flight":
            in_flight_count += 1
            if reason is not None:
                in_flight_reasons[reason] += 1
        else:
            divergent_count += 1
            if len(sample_divergent_keys) < _MAX_SAMPLE_KEYS:
                sample_divergent_keys.append(emitted_key)

    return _build_tieout_result(
        hour=target_hour,
        tieout="T1",
        evaluated_at=ref_now,
        terminal_count=terminal_count,
        in_flight_count=in_flight_count,
        divergent_count=divergent_count,
        in_flight_reasons=in_flight_reasons,
        sample_divergent_keys=sample_divergent_keys,
    )


def evaluate_t2_serving(
    conn: psycopg.Connection[Any],
    hour: datetime,
    *,
    now: datetime | None = None,
    index_queue_depth: int = 0,
    dlq_depth_map: Mapping[str, int] | None = None,
    replayed_count: int = 0,
) -> TieOutResult:
    """Evaluate T2 (Serving): `written` `ops.staged_log` vs `ops.indexed_log`."""
    target_hour = utc_hour_floor(hour)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                s.staging_key,
                COALESCE(s.written_at, s.created_at) AS written_ts,
                EXISTS (
                    SELECT 1
                    FROM ops.indexed_log AS i
                    WHERE i.staging_key = s.staging_key
                ) AS has_indexed
            FROM ops.staged_log AS s
            WHERE s.hour = %s
              AND s.state = 'written'
            ORDER BY COALESCE(s.written_at, s.created_at) ASC, s.staging_key ASC;
            """,
            (target_hour,),
        )
        rows = cur.fetchall()

    terminal_count = 0
    in_flight_count = 0
    divergent_count = 0
    in_flight_reasons: Counter[str] = Counter()
    sample_divergent_keys: list[str] = []

    for row in rows:
        staging_key = str(row[0])
        written_ts = coerce_utc_datetime(row[1], field_name="written_at")
        has_indexed = bool(row[2])

        status, reason = classify_t2_key(
            written_at=written_ts,
            now=ref_now,
            has_indexed=has_indexed,
            index_queue_depth=index_queue_depth,
            dlq_depth_map=dlq_depth_map,
        )
        if status == "terminal":
            terminal_count += 1
        elif status == "in_flight":
            in_flight_count += 1
            if reason is not None:
                in_flight_reasons[reason] += 1
        else:
            divergent_count += 1
            if len(sample_divergent_keys) < _MAX_SAMPLE_KEYS:
                sample_divergent_keys.append(staging_key)

    return _build_tieout_result(
        hour=target_hour,
        tieout="T2",
        evaluated_at=ref_now,
        terminal_count=terminal_count,
        in_flight_count=in_flight_count,
        divergent_count=divergent_count,
        in_flight_reasons=in_flight_reasons,
        sample_divergent_keys=sample_divergent_keys,
        replayed_count=replayed_count,
    )


def evaluate_t3_lake(
    conn: psycopg.Connection[Any],
    hour: datetime,
    *,
    articles_watermark: datetime | None = None,
    now: datetime | None = None,
) -> TieOutResult:
    """Evaluate T3 (Lake): deduplicated `written` `ops.staged_log` vs `ops.lake_applied_log`."""
    target_hour = utc_hour_floor(hour)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            WITH winning AS (
                SELECT DISTINCT ON (s.article_id)
                    s.staging_key,
                    s.article_id,
                    s.version,
                    COALESCE(s.written_at, s.created_at) AS written_ts
                FROM ops.staged_log AS s
                WHERE s.hour = %s
                  AND s.state = 'written'
                ORDER BY s.article_id ASC, s.version DESC
            )
            SELECT
                w.staging_key,
                w.written_ts,
                EXISTS (
                    SELECT 1
                    FROM ops.lake_applied_log AS l
                    WHERE l.table_name = 'articles'
                      AND (
                          l.staging_key = w.staging_key
                          OR (l.article_id = w.article_id AND l.version = w.version)
                      )
                ) AS has_lake_applied
            FROM winning AS w
            ORDER BY w.written_ts ASC, w.staging_key ASC;
            """,
            (target_hour,),
        )
        rows = cur.fetchall()

    terminal_count = 0
    in_flight_count = 0
    divergent_count = 0
    in_flight_reasons: Counter[str] = Counter()
    sample_divergent_keys: list[str] = []

    for row in rows:
        staging_key = str(row[0])
        written_ts = coerce_utc_datetime(row[1], field_name="written_at")
        has_lake_applied = bool(row[2])

        status, reason = classify_t3_key(
            written_at=written_ts,
            now=ref_now,
            hour=target_hour,
            articles_watermark=articles_watermark,
            has_lake_applied=has_lake_applied,
        )
        if status == "terminal":
            terminal_count += 1
        elif status == "in_flight":
            in_flight_count += 1
            if reason is not None:
                in_flight_reasons[reason] += 1
        else:
            divergent_count += 1
            if len(sample_divergent_keys) < _MAX_SAMPLE_KEYS:
                sample_divergent_keys.append(staging_key)

    return _build_tieout_result(
        hour=target_hour,
        tieout="T3",
        evaluated_at=ref_now,
        terminal_count=terminal_count,
        in_flight_count=in_flight_count,
        divergent_count=divergent_count,
        in_flight_reasons=in_flight_reasons,
        sample_divergent_keys=sample_divergent_keys,
    )


def evaluate_t4_phase2(
    conn: psycopg.Connection[Any],
    hour: datetime,
    *,
    now: datetime | None = None,
    pending_deadline: timedelta = DEFAULT_PHASE2_PENDING_DEADLINE,
    enqueued_deadline: timedelta = DEFAULT_PHASE2_ENQUEUED_DEADLINE,
) -> TieOutResult:
    """Evaluate T4 (Phase 2): `ctl.article_registry` Phase 2 rows vs fetch/outcome completion."""
    target_hour = utc_hour_floor(hour)
    next_hour = target_hour + timedelta(hours=1)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                r.article_id,
                r.phase2_state,
                COALESCE(r.phase2_updated_at, r.updated_at, r.created_at) AS state_ts,
                r.phase2_enqueued_at,
                r.superseded_by,
                EXISTS (
                    SELECT 1
                    FROM ops.emitted_log AS e
                    WHERE e.emitter = 'article_fetcher'
                      AND e.article_id = r.article_id
                ) AS has_fetcher_emit,
                EXISTS (
                    SELECT 1
                    FROM ops.outcome_log AS o
                    WHERE o.article_id = r.article_id
                      AND o.stage IN ('fetch', 'extract', 'politeness', 'validate', 'phase2')
                ) AS has_phase2_outcome
            FROM ctl.article_registry AS r
            WHERE r.phase2_state IN (
                'pending',
                'enqueued',
                'recheck_enqueued',
                'done',
                'frozen',
                'skipped'
            )
              AND COALESCE(r.phase2_updated_at, r.updated_at, r.created_at) >= %s
              AND COALESCE(r.phase2_updated_at, r.updated_at, r.created_at) < %s
            ORDER BY COALESCE(r.phase2_updated_at, r.updated_at, r.created_at) ASC,
                     r.article_id ASC;
            """,
            (target_hour, next_hour),
        )
        rows = cur.fetchall()

    terminal_count = 0
    in_flight_count = 0
    divergent_count = 0
    in_flight_reasons: Counter[str] = Counter()
    sample_divergent_keys: list[str] = []

    for row in rows:
        article_id = str(row[0])
        phase2_state = str(row[1])
        state_ts = coerce_utc_datetime(row[2], field_name="state_at")
        enqueued_at = (
            coerce_utc_datetime(row[3], field_name="phase2_enqueued_at")
            if row[3] is not None
            else None
        )
        superseded_by = str(row[4]) if row[4] is not None else None
        has_fetcher_emit = bool(row[5])
        has_phase2_outcome = bool(row[6])

        status, reason = classify_t4_key(
            phase2_state=phase2_state,
            state_at=state_ts,
            enqueued_at=enqueued_at,
            now=ref_now,
            superseded_by=superseded_by,
            has_fetcher_emit=has_fetcher_emit,
            has_phase2_outcome=has_phase2_outcome,
            pending_deadline=pending_deadline,
            enqueued_deadline=enqueued_deadline,
        )
        if status == "terminal":
            terminal_count += 1
        elif status == "in_flight":
            in_flight_count += 1
            if reason is not None:
                in_flight_reasons[reason] += 1
        else:
            divergent_count += 1
            if len(sample_divergent_keys) < _MAX_SAMPLE_KEYS:
                sample_divergent_keys.append(article_id)

    return _build_tieout_result(
        hour=target_hour,
        tieout="T4",
        evaluated_at=ref_now,
        terminal_count=terminal_count,
        in_flight_count=in_flight_count,
        divergent_count=divergent_count,
        in_flight_reasons=in_flight_reasons,
        sample_divergent_keys=sample_divergent_keys,
    )


def save_tieout_result(
    conn: psycopg.Connection[Any],
    result: TieOutResult,
) -> None:
    """Idempotently upsert one `(hour, tieout)` evaluation into `ops.tieout_results`."""
    save_tieout_results(conn, [result])


def save_tieout_results(
    conn: psycopg.Connection[Any],
    results: Sequence[TieOutResult],
) -> None:
    """Idempotently upsert tie-out results into `ops.tieout_results`."""
    if not results:
        return
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        for res in results:
            cur.execute(
                """
                INSERT INTO ops.tieout_results (
                    hour,
                    tieout,
                    evaluated_at,
                    total_keys,
                    terminal_count,
                    in_flight_count,
                    divergent_count,
                    divergence_threshold,
                    recon_divergence,
                    replayed_count,
                    details
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (hour, tieout) DO UPDATE SET
                    evaluated_at = EXCLUDED.evaluated_at,
                    total_keys = EXCLUDED.total_keys,
                    terminal_count = EXCLUDED.terminal_count,
                    in_flight_count = EXCLUDED.in_flight_count,
                    divergent_count = EXCLUDED.divergent_count,
                    divergence_threshold = EXCLUDED.divergence_threshold,
                    recon_divergence = EXCLUDED.recon_divergence,
                    replayed_count = EXCLUDED.replayed_count,
                    details = EXCLUDED.details;
                """,
                (
                    utc_hour_floor(res.hour),
                    res.tieout,
                    coerce_utc_datetime(res.evaluated_at, field_name="evaluated_at"),
                    res.total_keys,
                    res.terminal_count,
                    res.in_flight_count,
                    res.divergent_count,
                    res.divergence_threshold,
                    res.recon_divergence,
                    res.replayed_count,
                    json.dumps(res.details),
                ),
            )


def evaluate_hourly_tieouts(
    conn: psycopg.Connection[Any],
    hour: datetime,
    *,
    articles_watermark: datetime | None = None,
    now: datetime | None = None,
    dlq_depth_map: Mapping[str, int] | None = None,
    index_queue_depth: int = 0,
    persist: bool = True,
) -> dict[TieOutKind, TieOutResult]:
    """Evaluate all four tie-outs (T1-T4) for `hour` and optionally persist them."""
    target_hour = utc_hour_floor(hour)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)

    t1 = evaluate_t1_intake(conn, target_hour, now=ref_now, dlq_depth_map=dlq_depth_map)
    t2 = evaluate_t2_serving(
        conn,
        target_hour,
        now=ref_now,
        index_queue_depth=index_queue_depth,
        dlq_depth_map=dlq_depth_map,
    )
    t3 = evaluate_t3_lake(conn, target_hour, articles_watermark=articles_watermark, now=ref_now)
    t4 = evaluate_t4_phase2(conn, target_hour, now=ref_now)

    results: dict[TieOutKind, TieOutResult] = {
        "T1": t1,
        "T2": t2,
        "T3": t3,
        "T4": t4,
    }
    if persist:
        save_tieout_results(conn, list(results.values()))
    return results


def build_s3_event_replay_body(
    *,
    staging_bucket: str,
    staging_key: str,
    event_time: datetime | None = None,
) -> str:
    """Build an S3 `ObjectCreated:Put` event JSON payload compatible with `ArticleIndexer`."""
    if not staging_bucket or not staging_bucket.strip():
        raise ValueError("staging_bucket must be a non-empty string")
    if not staging_key or not staging_key.strip():
        raise ValueError("staging_key must be a non-empty string")
    ts = (
        coerce_utc_datetime(event_time, field_name="event_time")
        if event_time is not None
        else datetime.now(UTC)
    )
    encoded_key = quote(staging_key, safe="/=")
    payload = {
        "Records": [
            {
                "eventName": "ObjectCreated:Put",
                "eventTime": ts.isoformat().replace("+00:00", "Z"),
                "s3": {
                    "bucket": {"name": staging_bucket.strip()},
                    "object": {"key": encoded_key},
                },
            }
        ]
    }
    return json.dumps(payload)


def _infer_path_from_key(staging_key: str) -> str:
    if "path=backfill/" in staging_key:
        return "backfill"
    return "live"


def replay_missing_t2_keys(
    conn: psycopg.Connection[Any],
    sqs_client: SQSSendClient,
    *,
    staging_bucket: str,
    index_live_queue_url: str,
    index_backfill_queue_url: str | None = None,
    hour: datetime,
    missing_keys: Sequence[str] | None = None,
    now: datetime | None = None,
) -> int:
    """Replay missing `written` staging keys for `hour` into `index-live` / `index-backfill`."""
    if not index_live_queue_url or not index_live_queue_url.strip():
        raise ValueError("index_live_queue_url must be a non-empty string")
    target_hour = utc_hour_floor(hour)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    assert_no_open_transaction(conn)

    to_replay: list[tuple[str, str]] = []
    if missing_keys is not None:
        clean_keys = [k.strip() for k in missing_keys if k and k.strip()]
        if clean_keys:
            with conn.transaction(), conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT staging_key, path
                    FROM ops.staged_log
                    WHERE staging_key = ANY(%s)
                      AND state = 'written';
                    """,
                    (clean_keys,),
                )
                path_by_key = {str(r[0]): str(r[1]) for r in cur.fetchall()}
            for key in clean_keys:
                to_replay.append((key, path_by_key.get(key, _infer_path_from_key(key))))
    else:
        age_cutoff = ref_now - DIVERGENCE_AGE
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                SELECT s.staging_key, s.path
                FROM ops.staged_log AS s
                WHERE s.hour = %s
                  AND s.state = 'written'
                  AND COALESCE(s.written_at, s.created_at) < %s
                  AND NOT EXISTS (
                      SELECT 1
                      FROM ops.indexed_log AS i
                      WHERE i.staging_key = s.staging_key
                  )
                ORDER BY COALESCE(s.written_at, s.created_at) ASC, s.staging_key ASC;
                """,
                (target_hour, age_cutoff),
            )
            to_replay = [(str(r[0]), str(r[1])) for r in cur.fetchall()]

    if not to_replay:
        return 0

    assert_no_open_transaction(conn)
    sent = 0
    for staging_key, ingest_path in to_replay:
        if ingest_path == "backfill":
            if not index_backfill_queue_url:
                raise ValueError(
                    f"Cannot replay backfill key {staging_key!r}: "
                    "index_backfill_queue_url is not configured"
                )
            queue_url = index_backfill_queue_url
        else:
            queue_url = index_live_queue_url

        body = build_s3_event_replay_body(
            staging_bucket=staging_bucket,
            staging_key=staging_key,
            event_time=ref_now,
        )
        sqs_client.send_message(QueueUrl=queue_url, MessageBody=body)
        sent += 1

    return sent


def load_recent_tieouts(
    conn: psycopg.Connection[Any],
    *,
    hours: int = 24,
    now: datetime | None = None,
) -> list[TieOutResult]:
    """Load the last `hours` (default 24h) of T1-T4 tie-out results for `/v1/stats`."""
    if isinstance(hours, bool) or hours < 1:
        raise ValueError(f"hours must be >= 1, got {hours!r}")
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    window_start = utc_hour_floor(ref_now) - timedelta(hours=hours)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                hour,
                tieout,
                evaluated_at,
                total_keys,
                terminal_count,
                in_flight_count,
                divergent_count,
                divergence_threshold,
                recon_divergence,
                replayed_count,
                details
            FROM ops.tieout_results
            WHERE hour >= %s
            ORDER BY hour DESC, tieout ASC;
            """,
            (window_start,),
        )
        rows = cur.fetchall()

    results: list[TieOutResult] = []
    for row in rows:
        raw_details = row[10]
        if isinstance(raw_details, str):
            parsed_details: dict[str, Any] = json.loads(raw_details)
        elif isinstance(raw_details, dict):
            parsed_details = dict(raw_details)
        else:
            parsed_details = {}
        tieout_val = str(row[1])
        if tieout_val not in TIEOUT_KINDS:
            continue
        tieout_kind: TieOutKind = tieout_val
        results.append(
            TieOutResult(
                hour=coerce_utc_datetime(row[0], field_name="hour"),
                tieout=tieout_kind,
                evaluated_at=coerce_utc_datetime(row[2], field_name="evaluated_at"),
                total_keys=int(row[3]),
                terminal_count=int(row[4]),
                in_flight_count=int(row[5]),
                divergent_count=int(row[6]),
                divergence_threshold=float(row[7]),
                recon_divergence=bool(row[8]),
                replayed_count=int(row[9]),
                details=parsed_details,
            )
        )
    return results


def has_recon_divergence(results: Sequence[TieOutResult]) -> bool:
    """Return True if any tie-out result in `results` has `recon_divergence=True`."""
    return any(r.recon_divergence for r in results)


def get_sqs_queue_depth(sqs_client: Any, queue_url: str) -> int:
    """Return approximate visible + in-flight message count for an SQS queue."""
    resp = sqs_client.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=[
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
        ],
    )
    attrs = resp.get("Attributes", {})
    visible = int(attrs.get("ApproximateNumberOfMessages", 0))
    not_visible = int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0))
    return visible + not_visible


__all__ = [
    "DEFAULT_PHASE2_ENQUEUED_DEADLINE",
    "DEFAULT_PHASE2_PENDING_DEADLINE",
    "DIVERGENCE_AGE",
    "DIVERGENCE_RATIO",
    "MIN_DIVERGENCE_COUNT",
    "REPORTING_LAG",
    "TIEOUT_KINDS",
    "HourlyReconciliationReport",
    "KeyStatus",
    "SQSSendClient",
    "TieOutKind",
    "TieOutResult",
    "build_s3_event_replay_body",
    "classify_t1_key",
    "classify_t2_key",
    "classify_t3_key",
    "classify_t4_key",
    "compute_divergence_threshold",
    "evaluate_hourly_tieouts",
    "evaluate_t1_intake",
    "evaluate_t2_serving",
    "evaluate_t3_lake",
    "evaluate_t4_phase2",
    "get_sqs_queue_depth",
    "has_recon_divergence",
    "is_recon_divergent",
    "load_recent_tieouts",
    "replay_missing_t2_keys",
    "save_tieout_result",
    "save_tieout_results",
]
