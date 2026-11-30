"""Shared host-state types, constants, host normalization, and Postgres persistence helpers."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from urllib.parse import urlsplit

import psycopg

from nse.staging.keys import coerce_utc_datetime
from nse.urls.normalize import InvalidUrlError, normalize_url

type TdmSource = Literal["well_known", "header", "none"]

MIN_CRAWL_DELAY_SECONDS: float = 5.0
ROBOTS_CACHE_TTL: timedelta = timedelta(hours=24)
ROBOTS_ERROR_RETRY_TTL: timedelta = timedelta(minutes=5)
TDM_CACHE_TTL: timedelta = timedelta(hours=24)
TDM_ERROR_RETRY_TTL: timedelta = timedelta(minutes=5)
BREAKER_FAILURE_THRESHOLD: int = 5
BREAKER_OPEN_DURATION: timedelta = timedelta(hours=1)
MAX_DEFERRAL_SECONDS: int = 900

HOST_STATE_SELECT_COLUMNS = """
    host,
    robots_txt,
    robots_fetched_at,
    robots_expires_at,
    crawl_delay_s,
    tdm_reserved,
    tdm_checked_at,
    tdm_expires_at,
    tdm_source,
    tdmrep_json,
    next_allowed_at,
    last_claimed_at,
    consecutive_failures,
    breaker_open_until,
    updated_at
"""


@dataclass(frozen=True, slots=True)
class HostState:
    """Persisted per-host politeness state from `ctl.host_state`."""

    host: str
    robots_txt: str | None
    robots_fetched_at: datetime | None
    robots_expires_at: datetime | None
    crawl_delay_s: float
    tdm_reserved: bool
    tdm_checked_at: datetime | None
    tdm_expires_at: datetime | None
    tdm_source: TdmSource | None
    tdmrep_json: str | None
    next_allowed_at: datetime
    last_claimed_at: datetime | None
    consecutive_failures: int
    breaker_open_until: datetime | None
    updated_at: datetime


def normalize_host(host: str) -> str:
    """Normalize a bare hostname to lowercase without trailing dot."""
    if not isinstance(host, str):
        raise InvalidUrlError(f"Host must be a string, got {type(host).__name__}")

    cleaned = host.strip().lower().rstrip(".")
    if (
        not cleaned
        or "://" in cleaned
        or "/" in cleaned
        or any(ch.isspace() or ord(ch) < 32 for ch in cleaned)
    ):
        raise InvalidUrlError(f"Invalid host {host!r}")
    return cleaned


def host_from_url(url: str) -> str:
    """Validate an HTTP(S) URL and return its normalized lowercase host without trailing dot."""
    normalized = normalize_url(url)
    hostname = urlsplit(normalized).hostname
    if not hostname:
        raise InvalidUrlError(f"URL is missing a hostname: {url!r}")
    return normalize_host(hostname)


def resolve_host_and_path(
    host_or_url: str,
    *,
    default_scheme: str = "https",
) -> tuple[str, str, str]:
    """Resolve `(normalized_host, scheme, path)` from either a bare host or an HTTP(S) URL."""
    if not isinstance(host_or_url, str):
        raise InvalidUrlError(f"Host or URL must be a string, got {type(host_or_url).__name__}")

    stripped = host_or_url.strip()
    if "://" in stripped:
        normalized = normalize_url(stripped)
        parsed = urlsplit(normalized)
        host = normalize_host(parsed.hostname or "")
        return host, parsed.scheme, (parsed.path or "/")

    if default_scheme not in {"http", "https"}:
        raise ValueError(f"default_scheme must be 'http' or 'https', got {default_scheme!r}")
    return normalize_host(stripped), default_scheme, "/"


def ensure_connection_idle(conn: psycopg.Connection[Any]) -> None:
    """Guard against holding a Postgres transaction open across network I/O."""
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status is not None and status != psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError(
            "Politeness helpers expect an IDLE Postgres connection so no transaction is held "
            f"across HTTP calls (got {status!r})."
        )


def resolve_utc_now(now: datetime | None) -> datetime:
    """Return `now` coerced to UTC, or current UTC time if `now` is None."""
    if now is None:
        return datetime.now(UTC)
    return coerce_utc_datetime(now, field_name="now")


def row_to_host_state(row: tuple[Any, ...]) -> HostState:
    """Map a `ctl.host_state` row tuple matching `HOST_STATE_SELECT_COLUMNS` to `HostState`."""
    raw_tdm_source = row[8]
    tdm_source: TdmSource | None = (
        str(raw_tdm_source)  # type: ignore[assignment]
        if raw_tdm_source is not None
        else None
    )
    return HostState(
        host=str(row[0]),
        robots_txt=str(row[1]) if row[1] is not None else None,
        robots_fetched_at=row[2],
        robots_expires_at=row[3],
        crawl_delay_s=float(row[4]),
        tdm_reserved=bool(row[5]),
        tdm_checked_at=row[6],
        tdm_expires_at=row[7],
        tdm_source=tdm_source,
        tdmrep_json=str(row[9]) if row[9] is not None else None,
        next_allowed_at=row[10],
        last_claimed_at=row[11],
        consecutive_failures=int(row[12]),
        breaker_open_until=row[13],
        updated_at=row[14],
    )


def ensure_host_state_row(
    cur: psycopg.Cursor[Any],
    host: str,
    *,
    now: datetime | None = None,
) -> None:
    """Idempotently create a `ctl.host_state` row with `next_allowed_at <= now`."""
    if now is None:
        cur.execute(
            """
            INSERT INTO ctl.host_state (host, next_allowed_at, updated_at)
            VALUES (%(host)s, now(), now())
            ON CONFLICT (host) DO NOTHING;
            """,
            {"host": host},
        )
    else:
        ref_now = coerce_utc_datetime(now, field_name="now")
        cur.execute(
            """
            INSERT INTO ctl.host_state (host, next_allowed_at, updated_at)
            VALUES (%(host)s, %(now)s, %(now)s)
            ON CONFLICT (host) DO NOTHING;
            """,
            {"host": host, "now": ref_now},
        )


def load_host_state(
    conn: psycopg.Connection[Any],
    host_or_url: str,
) -> HostState | None:
    """Load persisted politeness state for `host_or_url`, or return None if absent."""
    host, _, _ = resolve_host_and_path(host_or_url)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT {HOST_STATE_SELECT_COLUMNS}
            FROM ctl.host_state
            WHERE host = %(host)s;
            """,
            {"host": host},
        )
        row = cur.fetchone()
    if row is None:
        return None
    return row_to_host_state(row)


def ensure_host_state(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    now: datetime | None = None,
) -> HostState:
    """Ensure a `ctl.host_state` row exists for `host_or_url` and return its state."""
    host, _, _ = resolve_host_and_path(host_or_url)
    with conn.transaction(), conn.cursor() as cur:
        ensure_host_state_row(cur, host, now=now)
        cur.execute(
            f"""
            SELECT {HOST_STATE_SELECT_COLUMNS}
            FROM ctl.host_state
            WHERE host = %(host)s;
            """,
            {"host": host},
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Failed to load ensured host_state row for {host!r}")
    return row_to_host_state(row)
