"""Helpers for `ops.quality_counts`, `ops.reason_counts`, and `ops.outcome_log` (D8, §5.1, §5.2)."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, date, datetime
from typing import Any

import psycopg

import nse
from nse.contracts.reasons import (
    FilteredReason,
    InvalidReason,
    OutcomeKind,
    RejectionReason,
    outcome_for_reason,
)
from nse.contracts.snapshots import IngestPath, PublishedAtSource, SummarySource
from nse.politeness.state import ensure_connection_idle
from nse.staging.keys import coerce_utc_datetime, utc_hour_floor


def _resolve_day(day: date | None, at: datetime | None) -> date:
    if day is not None:
        return day
    if at is not None:
        return coerce_utc_datetime(at, field_name="at").date()
    return datetime.now(UTC).date()


def _require_non_empty(value: str, field_name: str) -> str:
    cleaned = value.strip()
    if not cleaned:
        raise ValueError(f"{field_name} must be a non-empty string")
    return cleaned


def compute_outcome_key(
    *,
    outcome_kind: OutcomeKind | str,
    reason_code: RejectionReason | str,
    stage: str,
    ingest_path: IngestPath,
    source_id: str,
    hour: datetime,
    raw_url: str | None = None,
    article_id: str | None = None,
    emitted_key: str | None = None,
    bronze_pointer: str | None = None,
) -> str:
    """Compute a deterministic SHA-256 idempotency key for `ops.outcome_log`."""
    kind_val = (
        outcome_kind.value
        if isinstance(outcome_kind, OutcomeKind)
        else OutcomeKind(str(outcome_kind)).value
    )
    reason_val = (
        reason_code.value
        if isinstance(reason_code, (FilteredReason, InvalidReason))
        else str(reason_code)
    )
    hour_utc = utc_hour_floor(hour)
    payload = json.dumps(
        [
            kind_val,
            reason_val,
            stage.strip(),
            ingest_path,
            source_id.strip(),
            raw_url or "",
            article_id or "",
            emitted_key or "",
            bronze_pointer or "",
            hour_utc.isoformat(),
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _insert_reason_and_quality_counts(
    cur: psycopg.Cursor[Any],
    *,
    target_day: date,
    outcome_kind: OutcomeKind,
    reason_enum: RejectionReason,
    clean_source: str,
    clean_lang: str,
    count: int,
) -> None:
    cur.execute(
        """
        INSERT INTO ops.reason_counts (
            day,
            outcome_kind,
            reason_code,
            source_id,
            total_count,
            updated_at
        )
        VALUES (%s, %s, %s, %s, %s, now())
        ON CONFLICT (day, outcome_kind, reason_code, source_id) DO UPDATE SET
            total_count = ops.reason_counts.total_count + EXCLUDED.total_count,
            updated_at = now();
        """,
        (target_day, outcome_kind.value, reason_enum.value, clean_source, count),
    )

    if reason_enum == FilteredReason.UNSUPPORTED_LANGUAGE:
        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                unsupported_language,
                updated_at
            )
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                unsupported_language = (
                    ops.quality_counts.unsupported_language + EXCLUDED.unsupported_language
                ),
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count),
        )
    elif reason_enum == FilteredReason.BODY_TOO_SHORT:
        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                body_too_short,
                updated_at
            )
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                body_too_short = (
                    ops.quality_counts.body_too_short + EXCLUDED.body_too_short
                ),
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count),
        )
    elif reason_enum == InvalidReason.EMPTY_EXTRACTION:
        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                empty_extractions,
                updated_at
            )
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                empty_extractions = (
                    ops.quality_counts.empty_extractions + EXCLUDED.empty_extractions
                ),
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count),
        )


def record_lang_disagreement(
    conn: psycopg.Connection[Any],
    source_id: str,
    lang: str,
    *,
    day: date | None = None,
    at: datetime | None = None,
    count: int = 1,
) -> None:
    """Increment `ops.quality_counts.lang_disagreement` for `(day, source_id, lang)`."""
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count!r}")
    clean_source = _require_non_empty(source_id, "source_id")
    clean_lang = _require_non_empty(lang, "lang").lower()
    target_day = _resolve_day(day, at)
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                lang_disagreement,
                updated_at
            )
            VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                lang_disagreement = (
                    ops.quality_counts.lang_disagreement + EXCLUDED.lang_disagreement
                ),
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count),
        )


def record_filtered_reason(
    conn: psycopg.Connection[Any],
    source_id: str,
    reason: FilteredReason | str,
    *,
    lang: str | None = None,
    day: date | None = None,
    at: datetime | None = None,
    count: int = 1,
) -> None:
    """Record a filtered outcome in `ops.reason_counts` and `ops.quality_counts`."""
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count!r}")
    clean_source = _require_non_empty(source_id, "source_id")
    reason_enum = reason if isinstance(reason, FilteredReason) else FilteredReason(str(reason))
    target_day = _resolve_day(day, at)
    clean_lang = lang.strip().lower() if lang is not None and lang.strip() else "unknown"
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        _insert_reason_and_quality_counts(
            cur,
            target_day=target_day,
            outcome_kind=OutcomeKind.FILTERED,
            reason_enum=reason_enum,
            clean_source=clean_source,
            clean_lang=clean_lang,
            count=count,
        )


def record_invalid_reason(
    conn: psycopg.Connection[Any],
    source_id: str,
    reason: InvalidReason | str,
    *,
    lang: str | None = None,
    day: date | None = None,
    at: datetime | None = None,
    count: int = 1,
) -> None:
    """Record an invalid outcome in `ops.reason_counts` and `ops.quality_counts`."""
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count!r}")
    clean_source = _require_non_empty(source_id, "source_id")
    reason_enum = reason if isinstance(reason, InvalidReason) else InvalidReason(str(reason))
    target_day = _resolve_day(day, at)
    clean_lang = lang.strip().lower() if lang is not None and lang.strip() else "unknown"
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        _insert_reason_and_quality_counts(
            cur,
            target_day=target_day,
            outcome_kind=OutcomeKind.INVALID,
            reason_enum=reason_enum,
            clean_source=clean_source,
            clean_lang=clean_lang,
            count=count,
        )


def record_outcome_event(
    conn: psycopg.Connection[Any],
    *,
    source_id: str,
    reason: RejectionReason,
    stage: str,
    ingest_path: IngestPath = "live",
    occurred_at: datetime | None = None,
    lang: str | None = None,
    host: str | None = None,
    raw_url: str | None = None,
    article_id: str | None = None,
    emitted_key: str | None = None,
    bronze_pointer: str | None = None,
    quarantine_pointer: str | None = None,
    detail: str | None = None,
    pipeline_version: str = nse.__version__,
    outcome_key: str | None = None,
) -> str:
    """Atomically increment `ops.reason_counts`/`ops.quality_counts` and insert `ops.outcome_log`.

    Per §5.1, `ops.outcome_log` and the `ops` reason/quality counters commit in one Postgres
    transaction so a filtered/invalid outcome is immediately terminal in `ops` and idempotently
    flows into Iceberg `silver.rejections` on the next hourly lake commit.
    """
    clean_source = _require_non_empty(source_id, "source_id")
    clean_stage = _require_non_empty(stage, "stage")
    clean_pipeline_version = _require_non_empty(pipeline_version, "pipeline_version")
    outcome_kind = outcome_for_reason(reason)
    if outcome_kind not in (OutcomeKind.FILTERED, OutcomeKind.INVALID):
        raise ValueError(f"Unsupported outcome_kind for outcome_log: {outcome_kind!r}")

    at_utc = (
        coerce_utc_datetime(occurred_at, field_name="occurred_at")
        if occurred_at is not None
        else datetime.now(UTC)
    )
    hour_utc = utc_hour_floor(at_utc)
    target_day = at_utc.date()
    clean_lang = lang.strip().lower() if lang is not None and lang.strip() else "unknown"

    resolved_key = (
        _require_non_empty(outcome_key, "outcome_key")
        if outcome_key is not None
        else compute_outcome_key(
            outcome_kind=outcome_kind,
            reason_code=reason,
            stage=clean_stage,
            ingest_path=ingest_path,
            source_id=clean_source,
            hour=hour_utc,
            raw_url=raw_url,
            article_id=article_id,
            emitted_key=emitted_key,
            bronze_pointer=bronze_pointer,
        )
    )

    ensure_connection_idle(conn)
    with conn.transaction(), conn.cursor() as cur:
        _insert_reason_and_quality_counts(
            cur,
            target_day=target_day,
            outcome_kind=outcome_kind,
            reason_enum=reason,
            clean_source=clean_source,
            clean_lang=clean_lang,
            count=1,
        )
        cur.execute(
            """
            INSERT INTO ops.outcome_log (
                outcome_key,
                hour,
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
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (outcome_key) DO NOTHING;
            """,
            (
                resolved_key,
                hour_utc,
                at_utc,
                ingest_path,
                outcome_kind.value,
                reason.value,
                clean_stage,
                clean_source,
                host,
                raw_url,
                article_id,
                emitted_key,
                bronze_pointer,
                quarantine_pointer,
                detail,
                clean_pipeline_version,
            ),
        )

    return resolved_key


def record_page_extraction_outcome(
    conn: psycopg.Connection[Any],
    source_id: str,
    lang: str,
    *,
    body_stored: bool,
    day: date | None = None,
    at: datetime | None = None,
    count: int = 1,
) -> None:
    """Increment `pages_fetched` (and `bodies_stored` when `body_stored` is True)."""
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count!r}")
    clean_source = _require_non_empty(source_id, "source_id")
    clean_lang = _require_non_empty(lang, "lang").lower()
    target_day = _resolve_day(day, at)
    bodies_delta = count if body_stored else 0
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                pages_fetched,
                bodies_stored,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                pages_fetched = ops.quality_counts.pages_fetched + EXCLUDED.pages_fetched,
                bodies_stored = ops.quality_counts.bodies_stored + EXCLUDED.bodies_stored,
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count, bodies_delta),
        )


record_page_fetch_quality = record_page_extraction_outcome


def record_lang_check(
    conn: psycopg.Connection[Any],
    source_id: str,
    lang: str,
    *,
    disagreement: bool = False,
    day: date | None = None,
    at: datetime | None = None,
    count: int = 1,
) -> None:
    """Increment `lang_checks` (and `lang_disagreement` when `disagreement` is True)."""
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count!r}")
    clean_source = _require_non_empty(source_id, "source_id")
    clean_lang = _require_non_empty(lang, "lang").lower()
    target_day = _resolve_day(day, at)
    disagreement_delta = count if disagreement else 0
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                lang_checks,
                lang_disagreement,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                lang_checks = ops.quality_counts.lang_checks + EXCLUDED.lang_checks,
                lang_disagreement = (
                    ops.quality_counts.lang_disagreement + EXCLUDED.lang_disagreement
                ),
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count, disagreement_delta),
        )


_SUMMARY_COLUMN_BY_SOURCE: dict[SummarySource, str] = {
    "rss": "summary_rss",
    "meta_description": "summary_meta_description",
    "none": "summary_none",
}

_DATE_COLUMN_BY_SOURCE: dict[PublishedAtSource, str] = {
    "jsonld": "date_jsonld",
    "html_meta": "date_html_meta",
    "feed": "date_feed",
    "warc_date": "date_warc_date",
    "first_seen": "date_first_seen",
}


def record_staged_quality_metrics(
    conn: psycopg.Connection[Any],
    source_id: str,
    lang: str,
    *,
    summary_source: SummarySource,
    published_at_source: PublishedAtSource,
    day: date | None = None,
    at: datetime | None = None,
    count: int = 1,
) -> None:
    """Increment `articles_staged`, summary coverage, and date source mix counters."""
    if count <= 0:
        raise ValueError(f"count must be > 0, got {count!r}")
    if summary_source not in _SUMMARY_COLUMN_BY_SOURCE:
        raise ValueError(f"Unsupported summary_source: {summary_source!r}")
    if published_at_source not in _DATE_COLUMN_BY_SOURCE:
        raise ValueError(f"Unsupported published_at_source: {published_at_source!r}")

    clean_source = _require_non_empty(source_id, "source_id")
    clean_lang = _require_non_empty(lang, "lang").lower()
    target_day = _resolve_day(day, at)
    summary_col = _SUMMARY_COLUMN_BY_SOURCE[summary_source]
    date_col = _DATE_COLUMN_BY_SOURCE[published_at_source]
    ensure_connection_idle(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            f"""
            INSERT INTO ops.quality_counts (
                day,
                source_id,
                lang,
                articles_staged,
                {summary_col},
                {date_col},
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, now())
            ON CONFLICT (day, source_id, lang) DO UPDATE SET
                articles_staged = ops.quality_counts.articles_staged + EXCLUDED.articles_staged,
                {summary_col} = ops.quality_counts.{summary_col} + EXCLUDED.{summary_col},
                {date_col} = ops.quality_counts.{date_col} + EXCLUDED.{date_col},
                updated_at = now();
            """,
            (target_day, clean_source, clean_lang, count, count, count),
        )
