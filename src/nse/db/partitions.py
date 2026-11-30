"""Weekly RANGE partition management for `serve.articles` (D11)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

import psycopg
from psycopg import sql


def _coerce_date(day: date) -> date:
    """Ensure `day` is a plain `datetime.date` (not a `datetime.datetime`)."""
    if isinstance(day, datetime):
        return day.date()
    return day


def week_bounds(day: date) -> tuple[date, date]:
    """Return ISO Monday-start weekly partition bounds `[monday, next_monday)` for `day`."""
    d = _coerce_date(day)
    monday = d - timedelta(days=d.weekday())
    return monday, monday + timedelta(days=7)


def partition_name_for_day(day: date) -> str:
    """Return the canonical lowercase Postgres child partition name for `day`'s ISO week."""
    week_start, _ = week_bounds(day)
    return f"articles_w{week_start:%Y_%m_%d}"


def ensure_week_partition(
    conn: psycopg.Connection[Any],
    published_day: date,
) -> str:
    """Idempotently create the weekly child partition of `serve.articles` covering `published_day`.

    Safe under concurrent calls via `IF NOT EXISTS` and duplicate-table error handling.
    Returns the child table name (without schema prefix), e.g. `articles_w2026_11_23`.
    """
    week_start, week_end = week_bounds(published_day)
    partition_name = partition_name_for_day(week_start)

    stmt = sql.SQL(
        "CREATE TABLE IF NOT EXISTS serve.{} "
        "PARTITION OF serve.articles "
        "FOR VALUES FROM ({}) TO ({});"
    ).format(
        sql.Identifier(partition_name),
        sql.Literal(week_start.isoformat()),
        sql.Literal(week_end.isoformat()),
    )

    try:
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(stmt)
    except (psycopg.errors.DuplicateTable, psycopg.errors.UniqueViolation):
        # Concurrent creator finished creating the same partition simultaneously.
        pass

    return partition_name


def ensure_upcoming_partitions(
    conn: psycopg.Connection[Any],
    reference_day: date | None = None,
    *,
    weeks_back: int = 1,
    weeks_ahead: int = 2,
) -> list[str]:
    """Ensure weekly partitions exist around `reference_day` ahead of incoming writes."""
    if weeks_back < 0:
        raise ValueError(f"weeks_back must be >= 0, got {weeks_back!r}")
    if weeks_ahead < 0:
        raise ValueError(f"weeks_ahead must be >= 0, got {weeks_ahead!r}")

    anchor = _coerce_date(reference_day) if reference_day is not None else datetime.now(UTC).date()
    base_monday, _ = week_bounds(anchor)

    ensured: list[str] = []
    for offset in range(-weeks_back, weeks_ahead + 1):
        target_day = base_monday + timedelta(weeks=offset)
        ensured.append(ensure_week_partition(conn, target_day))
    return ensured
