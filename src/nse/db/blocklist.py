"""Blocklist lookup and management helpers for `ctl.blocklist` (D4, §4.4, TASK-23, TASK-36)."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, Literal

import psycopg

from nse.politeness.state import ensure_connection_idle, host_from_url, normalize_host
from nse.urls.normalize import InvalidUrlError, normalize_url

type BlocklistKind = Literal["host", "url"]

_VALID_BLOCKLIST_KINDS: frozenset[str] = frozenset({"host", "url"})


def normalize_blocklist_value(kind: BlocklistKind, value: str) -> str:
    """Normalize a blocklist value (`host` or `url`) to match `ctl.blocklist` storage."""
    if kind not in _VALID_BLOCKLIST_KINDS:
        raise ValueError(f"Invalid blocklist kind {kind!r}; expected 'host' or 'url'")
    if kind == "host":
        return normalize_host(value)
    return normalize_url(value)


def add_blocklist_entry(
    conn: psycopg.Connection[Any],
    kind: BlocklistKind,
    value: str,
    *,
    reason: str | None = None,
) -> str:
    """Idempotently add a normalized host or URL entry to `ctl.blocklist`."""
    ensure_connection_idle(conn)
    normalized_value = normalize_blocklist_value(kind, value)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.blocklist (kind, value, reason)
            VALUES (%s, %s, %s)
            ON CONFLICT (kind, value) DO UPDATE
                SET reason = COALESCE(EXCLUDED.reason, ctl.blocklist.reason);
            """,
            (kind, normalized_value, reason),
        )
    return normalized_value


def is_blocked(
    conn: psycopg.Connection[Any],
    url: str,
    *,
    publisher_hosts: Iterable[str] | None = None,
) -> bool:
    """Return True if `url`, its normalized host, or any `publisher_hosts` entry is blocked."""
    ensure_connection_idle(conn)
    if not isinstance(url, str) or not url.strip():
        raise InvalidUrlError("URL or host must be a non-empty string")

    stripped = url.strip()
    normalized_url: str | None = None
    hosts_to_check: list[str] = []
    seen_hosts: set[str] = set()

    if "://" in stripped:
        normalized_url = normalize_url(stripped)
        primary_host = host_from_url(normalized_url)
    else:
        primary_host = normalize_host(stripped)

    hosts_to_check.append(primary_host)
    seen_hosts.add(primary_host)

    if publisher_hosts is not None:
        for raw_host in publisher_hosts:
            candidate_host = (
                host_from_url(raw_host) if "://" in raw_host.strip() else normalize_host(raw_host)
            )
            if candidate_host not in seen_hosts:
                seen_hosts.add(candidate_host)
                hosts_to_check.append(candidate_host)

    with conn.transaction(), conn.cursor() as cur:
        if normalized_url is not None:
            cur.execute(
                """
                SELECT 1
                FROM ctl.blocklist
                WHERE (kind = 'host' AND value = ANY(%s))
                   OR (kind = 'url' AND value = %s)
                LIMIT 1;
                """,
                (hosts_to_check, normalized_url),
            )
        else:
            cur.execute(
                """
                SELECT 1
                FROM ctl.blocklist
                WHERE kind = 'host' AND value = ANY(%s)
                LIMIT 1;
                """,
                (hosts_to_check,),
            )
        return cur.fetchone() is not None
