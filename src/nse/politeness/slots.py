"""Atomic per-host start-slot claiming and SQS deferral delay calculation (§4.1, D5)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any

import psycopg

from nse.politeness.state import (
    MAX_DEFERRAL_SECONDS,
    MIN_CRAWL_DELAY_SECONDS,
    ensure_connection_idle,
    ensure_host_state_row,
    resolve_host_and_path,
)
from nse.staging.keys import coerce_utc_datetime


class SlotDenialReason(StrEnum):
    """Reason why an atomic host slot claim was denied."""

    SLOT_BUSY = "slot_busy"
    BREAKER_OPEN = "breaker_open"


@dataclass(frozen=True, slots=True)
class SlotClaimResult:
    """Result of attempting to claim an atomic request-start slot for a host."""

    host: str
    claimed: bool
    reason: SlotDenialReason | None = None
    next_allowed_at: datetime | None = None
    breaker_open_until: datetime | None = None
    crawl_delay_s: float = MIN_CRAWL_DELAY_SECONDS
    wait_seconds: float = 0.0

    @property
    def delay_seconds(self) -> int:
        """Compute SQS deferral `DelaySeconds = min(ceil(wait_seconds), 900)` (D5)."""
        return compute_deferral_delay_seconds(self.wait_seconds)


def compute_deferral_delay_seconds(
    wait_seconds: float,
    *,
    max_delay_seconds: int = MAX_DEFERRAL_SECONDS,
) -> int:
    """Convert a positive wait duration into an SQS-compatible integer `DelaySeconds` (0..900)."""
    if max_delay_seconds < 0:
        raise ValueError(f"max_delay_seconds must be >= 0, got {max_delay_seconds!r}")
    if math.isnan(wait_seconds) or wait_seconds <= 0.0:
        return 0
    if math.isinf(wait_seconds):
        return max_delay_seconds
    return min(math.ceil(wait_seconds), max_delay_seconds)


def claim_host_slot(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    now: datetime | None = None,
) -> SlotClaimResult:
    """Atomically claim the next request-start slot for `host_or_url` (§4.1).

    Ensures a `ctl.host_state` row exists, then executes a single conditional `UPDATE`
    spacing `next_allowed_at` by `GREATEST(crawl_delay_s, 5.0)` seconds. If denied,
    reports whether the slot is busy or the circuit breaker is open, along with the
    positive `wait_seconds` remaining until the next eligible start.
    """
    ensure_connection_idle(conn)
    host, _, _ = resolve_host_and_path(host_or_url)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else None

    with conn.transaction(), conn.cursor() as cur:
        ensure_host_state_row(cur, host, now=ref_now)

        if ref_now is None:
            cur.execute(
                """
                UPDATE ctl.host_state
                SET    next_allowed_at = (
                           now() + make_interval(secs => GREATEST(crawl_delay_s, 5.0))
                       ),
                       last_claimed_at = now(),
                       updated_at = now()
                WHERE  host = %(host)s
                  AND  next_allowed_at <= now()
                  AND  (breaker_open_until IS NULL OR breaker_open_until <= now())
                RETURNING host, next_allowed_at, crawl_delay_s;
                """,
                {"host": host},
            )
        else:
            cur.execute(
                """
                UPDATE ctl.host_state
                SET    next_allowed_at = (
                           %(now)s + make_interval(secs => GREATEST(crawl_delay_s, 5.0))
                       ),
                       last_claimed_at = %(now)s,
                       updated_at = %(now)s
                WHERE  host = %(host)s
                  AND  next_allowed_at <= %(now)s
                  AND  (breaker_open_until IS NULL OR breaker_open_until <= %(now)s)
                RETURNING host, next_allowed_at, crawl_delay_s;
                """,
                {"host": host, "now": ref_now},
            )

        claimed_row = cur.fetchone()
        if claimed_row is not None:
            return SlotClaimResult(
                host=str(claimed_row[0]),
                claimed=True,
                reason=None,
                next_allowed_at=claimed_row[1],
                crawl_delay_s=max(float(claimed_row[2]), MIN_CRAWL_DELAY_SECONDS),
                wait_seconds=0.0,
            )

        if ref_now is None:
            cur.execute(
                """
                SELECT next_allowed_at, breaker_open_until, crawl_delay_s, now()
                FROM   ctl.host_state
                WHERE  host = %(host)s;
                """,
                {"host": host},
            )
        else:
            cur.execute(
                """
                SELECT next_allowed_at, breaker_open_until, crawl_delay_s, %(now)s::timestamptz
                FROM   ctl.host_state
                WHERE  host = %(host)s;
                """,
                {"host": host, "now": ref_now},
            )
        denied_row = cur.fetchone()

    if denied_row is None:
        raise RuntimeError(f"Missing ctl.host_state row after failed claim for {host!r}")

    next_allowed_at: datetime = denied_row[0]
    breaker_open_until: datetime | None = denied_row[1]
    crawl_delay_s = max(float(denied_row[2]), MIN_CRAWL_DELAY_SECONDS)
    db_now: datetime = denied_row[3]

    if breaker_open_until is not None and breaker_open_until > db_now:
        reason = SlotDenialReason.BREAKER_OPEN
        target = max(breaker_open_until, next_allowed_at)
    else:
        reason = SlotDenialReason.SLOT_BUSY
        target = next_allowed_at

    wait_seconds = max(0.0, (target - db_now).total_seconds())
    return SlotClaimResult(
        host=host,
        claimed=False,
        reason=reason,
        next_allowed_at=next_allowed_at,
        breaker_open_until=breaker_open_until,
        crawl_delay_s=crawl_delay_s,
        wait_seconds=wait_seconds,
    )
