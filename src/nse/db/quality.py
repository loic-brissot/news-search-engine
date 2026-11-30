"""Helpers for incrementing `ops.quality_counts` and `ops.reason_counts` (D8, §5.2)."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

import psycopg

from nse.contracts.reasons import FilteredReason, InvalidReason, OutcomeKind
from nse.politeness.state import ensure_connection_idle
from nse.staging.keys import coerce_utc_datetime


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
            (target_day, OutcomeKind.FILTERED.value, reason_enum.value, clean_source, count),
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
            (target_day, OutcomeKind.INVALID.value, reason_enum.value, clean_source, count),
        )

        if reason_enum == InvalidReason.EMPTY_EXTRACTION:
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
