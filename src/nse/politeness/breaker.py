"""Per-host circuit breaker and RFC 9110 Retry-After handling (D5)."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any

import psycopg

from nse.politeness.state import (
    BREAKER_FAILURE_THRESHOLD,
    BREAKER_OPEN_DURATION,
    HOST_STATE_SELECT_COLUMNS,
    HostState,
    ensure_connection_idle,
    ensure_host_state_row,
    resolve_host_and_path,
    resolve_utc_now,
    row_to_host_state,
)

_ASCII_DIGITS_RE = re.compile(r"^\d+$")
_RETRY_AFTER_STATUS_CODES: frozenset[int] = frozenset({429, 503})


def parse_retry_after(
    value: str | None,
    *,
    now: datetime | None = None,
) -> datetime | None:
    """Parse an HTTP `Retry-After` header (delta-seconds or HTTP-date per RFC 9110).

    Returns a timezone-aware UTC `datetime`, or `None` when the header is missing or invalid.
    """
    if value is None or not isinstance(value, str):
        return None

    cleaned = value.strip()
    if not cleaned:
        return None

    ref_now = resolve_utc_now(now)

    if _ASCII_DIGITS_RE.fullmatch(cleaned):
        seconds = int(cleaned)
        try:
            return ref_now + timedelta(seconds=seconds)
        except OverflowError:
            return None

    try:
        parsed_dt = parsedate_to_datetime(cleaned)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None

    if parsed_dt.tzinfo is None or parsed_dt.utcoffset() is None:
        return parsed_dt.replace(tzinfo=UTC)
    return parsed_dt.astimezone(UTC)


def record_success_in_tx(
    cur: psycopg.Cursor[Any],
    host_or_url: str,
    *,
    now: datetime | None = None,
) -> HostState:
    """Reset `consecutive_failures = 0` and clear any expired circuit breaker inside a tx."""
    host, _, _ = resolve_host_and_path(host_or_url)
    ref_now = resolve_utc_now(now)

    ensure_host_state_row(cur, host, now=ref_now)
    cur.execute(
        f"""
        UPDATE ctl.host_state
        SET    consecutive_failures = 0,
               breaker_open_until = CASE
                   WHEN breaker_open_until IS NOT NULL AND breaker_open_until <= %(now)s
                       THEN NULL
                   ELSE breaker_open_until
               END,
               updated_at = %(now)s
        WHERE  host = %(host)s
        RETURNING {HOST_STATE_SELECT_COLUMNS};
        """,
        {"host": host, "now": ref_now},
    )
    row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Failed to record success for host {host!r}")
    return row_to_host_state(row)


def record_success(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    now: datetime | None = None,
) -> HostState:
    """Reset `consecutive_failures = 0` and clear any expired circuit breaker for `host_or_url`."""
    ensure_connection_idle(conn)
    with conn.transaction(), conn.cursor() as cur:
        return record_success_in_tx(cur, host_or_url, now=now)


def record_failure(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    status_code: int | None = None,
    retry_after: str | None = None,
    now: datetime | None = None,
    failure_threshold: int = BREAKER_FAILURE_THRESHOLD,
    breaker_duration: timedelta = BREAKER_OPEN_DURATION,
) -> HostState:
    """Record a fetch failure, opening the breaker at 5 failures and honouring Retry-After.

    - Increments `consecutive_failures`; when it reaches `failure_threshold` (5), sets
      `breaker_open_until` to `now + breaker_duration` (1 hour).
    - On HTTP 429 or 503 with a valid `Retry-After` header, pushes
      `next_allowed_at = GREATEST(next_allowed_at, retry_after_at)`.
    """
    ensure_connection_idle(conn)
    if failure_threshold < 1:
        raise ValueError(f"failure_threshold must be >= 1, got {failure_threshold!r}")

    host, _, _ = resolve_host_and_path(host_or_url)
    ref_now = resolve_utc_now(now)
    breaker_until = ref_now + breaker_duration

    retry_after_at: datetime | None = None
    if status_code in _RETRY_AFTER_STATUS_CODES and retry_after is not None:
        retry_after_at = parse_retry_after(retry_after, now=ref_now)

    with conn.transaction(), conn.cursor() as cur:
        ensure_host_state_row(cur, host, now=ref_now)
        cur.execute(
            f"""
            UPDATE ctl.host_state
            SET    consecutive_failures = consecutive_failures + 1,
                   breaker_open_until = CASE
                       WHEN consecutive_failures + 1 >= %(threshold)s
                           THEN GREATEST(
                               COALESCE(breaker_open_until, %(breaker_until)s),
                               %(breaker_until)s
                           )
                       ELSE breaker_open_until
                   END,
                   next_allowed_at = CASE
                       WHEN %(retry_after_at)s::timestamptz IS NOT NULL
                           THEN GREATEST(next_allowed_at, %(retry_after_at)s::timestamptz)
                       ELSE next_allowed_at
                   END,
                   updated_at = %(now)s
            WHERE  host = %(host)s
            RETURNING {HOST_STATE_SELECT_COLUMNS};
            """,
            {
                "host": host,
                "threshold": failure_threshold,
                "breaker_until": breaker_until,
                "retry_after_at": retry_after_at,
                "now": ref_now,
            },
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Failed to record failure for host {host!r}")
    return row_to_host_state(row)
