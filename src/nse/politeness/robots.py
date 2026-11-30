"""robots.txt fetching, 24h caching in ctl.host_state, and Protego evaluation (D5)."""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache
from typing import Any

import httpx
import psycopg
from protego import Protego

from nse.config import DEFAULT_USER_AGENT
from nse.politeness.state import (
    HOST_STATE_SELECT_COLUMNS,
    MIN_CRAWL_DELAY_SECONDS,
    ROBOTS_CACHE_TTL,
    ROBOTS_ERROR_RETRY_TTL,
    HostState,
    ensure_connection_idle,
    ensure_host_state_row,
    load_host_state,
    resolve_host_and_path,
    resolve_utc_now,
    row_to_host_state,
)

logger = logging.getLogger(__name__)

_DEFAULT_HTTP_TIMEOUT_S = 15.0


@dataclass(frozen=True, slots=True)
class RobotsCheckResult:
    """Result of evaluating `robots.txt` for a URL and user agent."""

    host: str
    url: str
    allowed: bool
    crawl_delay_s: float
    from_cache: bool
    http_status: int | None = None
    error: str | None = None


@lru_cache(maxsize=512)
def parse_robots_txt(robots_txt: str) -> Protego:
    """Parse a `robots.txt` string using `protego` (LRU-cached by text)."""
    return Protego.parse(robots_txt)


def extract_effective_crawl_delay(
    parser: Protego,
    *,
    user_agent: str = DEFAULT_USER_AGENT,
    min_delay_s: float = MIN_CRAWL_DELAY_SECONDS,
) -> float:
    """Return `max(Crawl-delay, min_delay_s)` for `user_agent`."""
    raw_delay = parser.crawl_delay(user_agent)
    if raw_delay is None:
        return float(min_delay_s)
    try:
        delay_val = float(raw_delay)
    except (TypeError, ValueError):
        return float(min_delay_s)
    if math.isnan(delay_val) or math.isinf(delay_val) or delay_val < 0.0:
        return float(min_delay_s)
    return max(delay_val, float(min_delay_s))


def _save_robots_state(
    conn: psycopg.Connection[Any],
    *,
    host: str,
    robots_txt: str | None,
    fetched_at: datetime,
    expires_at: datetime,
    crawl_delay_s: float,
) -> HostState:
    with conn.transaction(), conn.cursor() as cur:
        ensure_host_state_row(cur, host, now=fetched_at)
        cur.execute(
            f"""
            UPDATE ctl.host_state
            SET    robots_txt = %(robots_txt)s,
                   robots_fetched_at = %(fetched_at)s,
                   robots_expires_at = %(expires_at)s,
                   crawl_delay_s = %(crawl_delay_s)s,
                   updated_at = %(fetched_at)s
            WHERE  host = %(host)s
            RETURNING {HOST_STATE_SELECT_COLUMNS};
            """,
            {
                "host": host,
                "robots_txt": robots_txt,
                "fetched_at": fetched_at,
                "expires_at": expires_at,
                "crawl_delay_s": crawl_delay_s,
            },
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Failed to update robots state for host {host!r}")
    return row_to_host_state(row)


def _fetch_robots_http(
    host: str,
    *,
    scheme: str,
    user_agent: str,
    http_client: httpx.Client | None,
) -> tuple[int | None, str | None, str | None]:
    """Fetch `robots.txt` over HTTP(S). Returns `(status_code, body_text, error)`."""
    robots_url = f"{scheme}://{host}/robots.txt"
    headers = {"User-Agent": user_agent}
    owns_client = http_client is None
    client = (
        http_client
        if http_client is not None
        else httpx.Client(timeout=_DEFAULT_HTTP_TIMEOUT_S, follow_redirects=True)
    )
    try:
        response = client.get(robots_url, headers=headers)
        text = response.content.decode("utf-8", errors="replace")
        return response.status_code, text, None
    except httpx.HTTPError as exc:
        logger.warning("Failed to fetch %s: %s", robots_url, exc)
        return None, None, f"HTTP request failed: {exc}"
    finally:
        if owns_client:
            client.close()


def fetch_and_cache_robots(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    scheme: str = "https",
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
    cache_ttl: timedelta = ROBOTS_CACHE_TTL,
    error_retry_ttl: timedelta = ROBOTS_ERROR_RETRY_TTL,
) -> tuple[HostState, int | None, str | None]:
    """Fetch `robots.txt` for a host and persist the 24h (or short error) cache in `ctl.host_state`.

    Handles:
    - 200 OK: parses rules and `max(Crawl-delay, 5s)`, cached for `cache_ttl` (24h).
    - 4xx (except 429), notably 404/410: allows all with default 5s delay, cached for 24h.
    - 429 / 5xx / network errors: conservative short-TTL retry state without crashing.
    """
    ensure_connection_idle(conn)
    host, resolved_scheme, _ = resolve_host_and_path(host_or_url, default_scheme=scheme)
    ref_now = resolve_utc_now(now)

    status_code, body_text, fetch_error = _fetch_robots_http(
        host,
        scheme=resolved_scheme,
        user_agent=user_agent,
        http_client=http_client,
    )

    if fetch_error is None and status_code == 200 and body_text is not None:
        parser = parse_robots_txt(body_text)
        crawl_delay_s = extract_effective_crawl_delay(parser, user_agent=user_agent)
        state = _save_robots_state(
            conn,
            host=host,
            robots_txt=body_text,
            fetched_at=ref_now,
            expires_at=ref_now + cache_ttl,
            crawl_delay_s=crawl_delay_s,
        )
        return state, status_code, None

    if (
        fetch_error is None
        and status_code is not None
        and 400 <= status_code < 500
        and status_code != 429
    ):
        state = _save_robots_state(
            conn,
            host=host,
            robots_txt="",
            fetched_at=ref_now,
            expires_at=ref_now + cache_ttl,
            crawl_delay_s=MIN_CRAWL_DELAY_SECONDS,
        )
        return state, status_code, None

    err_msg = fetch_error or f"Unexpected robots.txt HTTP status {status_code}"
    state = _save_robots_state(
        conn,
        host=host,
        robots_txt=None,
        fetched_at=ref_now,
        expires_at=ref_now + error_retry_ttl,
        crawl_delay_s=MIN_CRAWL_DELAY_SECONDS,
    )
    return state, status_code, err_msg


def check_robots(
    conn: psycopg.Connection[Any],
    url: str,
    *,
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
    force_refresh: bool = False,
) -> RobotsCheckResult:
    """Check whether `user_agent` may fetch `url` according to `robots.txt`."""
    ensure_connection_idle(conn)
    host, scheme, _ = resolve_host_and_path(url)
    ref_now = resolve_utc_now(now)

    state = None if force_refresh else load_host_state(conn, host)
    if (
        state is not None
        and state.robots_expires_at is not None
        and state.robots_expires_at > ref_now
    ):
        if state.robots_txt is None:
            return RobotsCheckResult(
                host=host,
                url=url,
                allowed=False,
                crawl_delay_s=max(state.crawl_delay_s, MIN_CRAWL_DELAY_SECONDS),
                from_cache=True,
                error="robots_fetch_cooldown",
            )
        parser = parse_robots_txt(state.robots_txt)
        crawl_delay_s = extract_effective_crawl_delay(parser, user_agent=user_agent)
        return RobotsCheckResult(
            host=host,
            url=url,
            allowed=parser.can_fetch(url, user_agent),
            crawl_delay_s=crawl_delay_s,
            from_cache=True,
        )

    updated_state, status_code, err = fetch_and_cache_robots(
        conn,
        host,
        scheme=scheme,
        user_agent=user_agent,
        http_client=http_client,
        now=ref_now,
    )
    if err is not None or updated_state.robots_txt is None:
        return RobotsCheckResult(
            host=host,
            url=url,
            allowed=False,
            crawl_delay_s=max(updated_state.crawl_delay_s, MIN_CRAWL_DELAY_SECONDS),
            from_cache=False,
            http_status=status_code,
            error=err or "robots_unavailable",
        )

    parser = parse_robots_txt(updated_state.robots_txt)
    crawl_delay_s = extract_effective_crawl_delay(parser, user_agent=user_agent)
    return RobotsCheckResult(
        host=host,
        url=url,
        allowed=parser.can_fetch(url, user_agent),
        crawl_delay_s=crawl_delay_s,
        from_cache=False,
        http_status=status_code,
    )


def can_fetch(
    conn: psycopg.Connection[Any],
    url: str,
    *,
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
) -> bool:
    """Return True if `url` is allowed by `robots.txt` for `user_agent`."""
    return check_robots(
        conn,
        url,
        user_agent=user_agent,
        http_client=http_client,
        now=now,
    ).allowed
