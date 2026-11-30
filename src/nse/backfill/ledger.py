"""Resumable `ctl.backfill_ledger` lease, attempt, and counter management (D3, §4.1)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

import psycopg

from nse.politeness.state import ensure_connection_idle, resolve_utc_now

type BackfillLedgerStatus = Literal["pending", "running", "done", "failed"]

MAX_BACKFILL_ATTEMPTS: int = 5
DEFAULT_BACKFILL_LEASE_SECONDS: int = 900
_MAX_ERROR_LENGTH: int = 2000


@dataclass(frozen=True, slots=True)
class BackfillLedgerCounters:
    """Per-WARC processing counters stored in `ctl.backfill_ledger`."""

    records_read: int = 0
    records_matched: int = 0
    records_staged: int = 0
    records_filtered: int = 0
    records_invalid: int = 0

    def __post_init__(self) -> None:
        for field_name in (
            "records_read",
            "records_matched",
            "records_staged",
            "records_filtered",
            "records_invalid",
        ):
            val = getattr(self, field_name)
            if isinstance(val, bool) or val < 0:
                raise ValueError(f"{field_name} must be >= 0, got {val!r}")


@dataclass(frozen=True, slots=True)
class BackfillLedgerRecord:
    """Row representation for `ctl.backfill_ledger`."""

    warc_path: str
    crawl_day: date
    status: BackfillLedgerStatus
    attempts: int
    lease_until: datetime | None
    records_read: int | None
    records_matched: int | None
    records_staged: int | None
    records_filtered: int | None
    records_invalid: int | None
    last_error: str | None
    started_at: datetime | None
    finished_at: datetime | None


def _row_to_record(row: tuple[Any, ...]) -> BackfillLedgerRecord:
    return BackfillLedgerRecord(
        warc_path=str(row[0]),
        crawl_day=row[1],
        status=row[2],
        attempts=int(row[3]),
        lease_until=row[4],
        records_read=int(row[5]) if row[5] is not None else None,
        records_matched=int(row[6]) if row[6] is not None else None,
        records_staged=int(row[7]) if row[7] is not None else None,
        records_filtered=int(row[8]) if row[8] is not None else None,
        records_invalid=int(row[9]) if row[9] is not None else None,
        last_error=str(row[10]) if row[10] is not None else None,
        started_at=row[11],
        finished_at=row[12],
    )


def _truncate_error(error: str) -> str:
    cleaned = error.strip()
    if len(cleaned) <= _MAX_ERROR_LENGTH:
        return cleaned
    return cleaned[: _MAX_ERROR_LENGTH - 3] + "..."


def expire_exhausted_leases(
    conn: psycopg.Connection[Any],
    *,
    now: datetime | None = None,
    max_attempts: int = MAX_BACKFILL_ATTEMPTS,
) -> int:
    """Mark expired `running` rows that already reached `max_attempts` as `failed`."""
    ensure_connection_idle(conn)
    if max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts!r}")

    ref_now = resolve_utc_now(now).astimezone(UTC)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.backfill_ledger
            SET status = 'failed',
                lease_until = NULL,
                finished_at = %(now)s,
                last_error = COALESCE(last_error, 'Lease expired after max attempts')
            WHERE status = 'running'
              AND lease_until IS NOT NULL
              AND lease_until <= %(now)s
              AND attempts >= %(max_attempts)s
            RETURNING warc_path;
            """,
            {
                "now": ref_now,
                "max_attempts": max_attempts,
            },
        )
        rows = cur.fetchall()
    return len(rows)


def claim_next_warc(
    conn: psycopg.Connection[Any],
    *,
    now: datetime | None = None,
    lease_seconds: int = DEFAULT_BACKFILL_LEASE_SECONDS,
    max_attempts: int = MAX_BACKFILL_ATTEMPTS,
) -> BackfillLedgerRecord | None:
    """Atomically claim the next `pending` or expired-lease `running` WARC in the ledger."""
    ensure_connection_idle(conn)
    if isinstance(lease_seconds, bool) or lease_seconds < 1:
        raise ValueError(f"lease_seconds must be >= 1, got {lease_seconds!r}")
    if isinstance(max_attempts, bool) or max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts!r}")

    ref_now = resolve_utc_now(now).astimezone(UTC)
    lease_until = ref_now + timedelta(seconds=lease_seconds)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.backfill_ledger
            SET status = 'failed',
                lease_until = NULL,
                finished_at = %(now)s,
                last_error = COALESCE(last_error, 'Lease expired after max attempts')
            WHERE status = 'running'
              AND lease_until IS NOT NULL
              AND lease_until <= %(now)s
              AND attempts >= %(max_attempts)s;
            """,
            {
                "now": ref_now,
                "max_attempts": max_attempts,
            },
        )

        cur.execute(
            """
            WITH candidate AS (
                SELECT warc_path
                FROM ctl.backfill_ledger
                WHERE attempts < %(max_attempts)s
                  AND (
                      status = 'pending'
                      OR (
                          status = 'running'
                          AND lease_until IS NOT NULL
                          AND lease_until <= %(now)s
                      )
                  )
                ORDER BY crawl_day ASC, warc_path ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE ctl.backfill_ledger AS ledger
            SET status = 'running',
                attempts = ledger.attempts + 1,
                lease_until = %(lease_until)s,
                started_at = COALESCE(ledger.started_at, %(now)s),
                finished_at = NULL
            FROM candidate
            WHERE ledger.warc_path = candidate.warc_path
            RETURNING
                ledger.warc_path,
                ledger.crawl_day,
                ledger.status,
                ledger.attempts,
                ledger.lease_until,
                ledger.records_read,
                ledger.records_matched,
                ledger.records_staged,
                ledger.records_filtered,
                ledger.records_invalid,
                ledger.last_error,
                ledger.started_at,
                ledger.finished_at;
            """,
            {
                "now": ref_now,
                "lease_until": lease_until,
                "max_attempts": max_attempts,
            },
        )
        row = cur.fetchone()

    return _row_to_record(row) if row is not None else None


def renew_warc_lease(
    conn: psycopg.Connection[Any],
    warc_path: str,
    *,
    now: datetime | None = None,
    lease_seconds: int = DEFAULT_BACKFILL_LEASE_SECONDS,
) -> bool:
    """Extend `lease_until` for an active `running` WARC claim."""
    ensure_connection_idle(conn)
    if not warc_path or not warc_path.strip():
        raise ValueError("warc_path must be a non-empty string")
    if isinstance(lease_seconds, bool) or lease_seconds < 1:
        raise ValueError(f"lease_seconds must be >= 1, got {lease_seconds!r}")

    ref_now = resolve_utc_now(now).astimezone(UTC)
    lease_until = ref_now + timedelta(seconds=lease_seconds)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.backfill_ledger
            SET lease_until = %(lease_until)s
            WHERE warc_path = %(warc_path)s
              AND status = 'running'
            RETURNING warc_path;
            """,
            {
                "warc_path": warc_path,
                "lease_until": lease_until,
            },
        )
        row = cur.fetchone()
    return row is not None


def complete_warc(
    conn: psycopg.Connection[Any],
    warc_path: str,
    *,
    counters: BackfillLedgerCounters,
    now: datetime | None = None,
) -> BackfillLedgerRecord:
    """Mark a claimed WARC as `done` and persist its final per-file counters."""
    ensure_connection_idle(conn)
    if not warc_path or not warc_path.strip():
        raise ValueError("warc_path must be a non-empty string")

    ref_now = resolve_utc_now(now).astimezone(UTC)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.backfill_ledger
            SET status = 'done',
                lease_until = NULL,
                records_read = %(records_read)s,
                records_matched = %(records_matched)s,
                records_staged = %(records_staged)s,
                records_filtered = %(records_filtered)s,
                records_invalid = %(records_invalid)s,
                last_error = NULL,
                finished_at = %(now)s
            WHERE warc_path = %(warc_path)s
            RETURNING
                warc_path,
                crawl_day,
                status,
                attempts,
                lease_until,
                records_read,
                records_matched,
                records_staged,
                records_filtered,
                records_invalid,
                last_error,
                started_at,
                finished_at;
            """,
            {
                "warc_path": warc_path,
                "records_read": counters.records_read,
                "records_matched": counters.records_matched,
                "records_staged": counters.records_staged,
                "records_filtered": counters.records_filtered,
                "records_invalid": counters.records_invalid,
                "now": ref_now,
            },
        )
        row = cur.fetchone()

    if row is None:
        raise LookupError(f"Backfill ledger entry not found: {warc_path!r}")
    return _row_to_record(row)


def fail_warc(
    conn: psycopg.Connection[Any],
    warc_path: str,
    *,
    error: str,
    counters: BackfillLedgerCounters | None = None,
    now: datetime | None = None,
    max_attempts: int = MAX_BACKFILL_ATTEMPTS,
) -> BackfillLedgerRecord:
    """Record a WARC processing failure; give up (`failed`) after `max_attempts`."""
    ensure_connection_idle(conn)
    if not warc_path or not warc_path.strip():
        raise ValueError("warc_path must be a non-empty string")
    if isinstance(max_attempts, bool) or max_attempts < 1:
        raise ValueError(f"max_attempts must be >= 1, got {max_attempts!r}")

    ref_now = resolve_utc_now(now).astimezone(UTC)
    truncated_error = _truncate_error(error or "Unknown backfill error")

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.backfill_ledger
            SET status = CASE
                    WHEN attempts >= %(max_attempts)s THEN 'failed'
                    ELSE 'pending'
                END,
                lease_until = NULL,
                records_read = COALESCE(%(records_read)s, records_read),
                records_matched = COALESCE(%(records_matched)s, records_matched),
                records_staged = COALESCE(%(records_staged)s, records_staged),
                records_filtered = COALESCE(%(records_filtered)s, records_filtered),
                records_invalid = COALESCE(%(records_invalid)s, records_invalid),
                last_error = %(last_error)s,
                finished_at = CASE
                    WHEN attempts >= %(max_attempts)s THEN %(now)s
                    ELSE NULL
                END
            WHERE warc_path = %(warc_path)s
            RETURNING
                warc_path,
                crawl_day,
                status,
                attempts,
                lease_until,
                records_read,
                records_matched,
                records_staged,
                records_filtered,
                records_invalid,
                last_error,
                started_at,
                finished_at;
            """,
            {
                "warc_path": warc_path,
                "max_attempts": max_attempts,
                "records_read": counters.records_read if counters is not None else None,
                "records_matched": counters.records_matched if counters is not None else None,
                "records_staged": counters.records_staged if counters is not None else None,
                "records_filtered": counters.records_filtered if counters is not None else None,
                "records_invalid": counters.records_invalid if counters is not None else None,
                "last_error": truncated_error,
                "now": ref_now,
            },
        )
        row = cur.fetchone()

    if row is None:
        raise LookupError(f"Backfill ledger entry not found: {warc_path!r}")
    return _row_to_record(row)


__all__ = [
    "DEFAULT_BACKFILL_LEASE_SECONDS",
    "MAX_BACKFILL_ATTEMPTS",
    "BackfillLedgerCounters",
    "BackfillLedgerRecord",
    "BackfillLedgerStatus",
    "claim_next_warc",
    "complete_warc",
    "expire_exhausted_leases",
    "fail_warc",
    "renew_warc_lease",
]
