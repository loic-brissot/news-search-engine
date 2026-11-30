"""Postgres retention enforcement for `serve`, `ctl`, and `ops` schemas (§4.4)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

import psycopg
from psycopg import sql

from nse.staging.commit import assert_no_open_transaction
from nse.staging.keys import coerce_utc_datetime

if TYPE_CHECKING:
    from nse.reconciliation.logs import ReconciliationPurgeReport

DEFAULT_SERVE_RETENTION_DAYS: Final[int] = 30
DEFAULT_CTL_RETENTION_DAYS: Final[int] = 90
DEFAULT_OPS_RETENTION_DAYS: Final[int] = 7
MIN_QUALITY_COUNTERS_RETENTION_DAYS: Final[int] = 14

_RANGE_BOUND_RE = re.compile(
    r"FOR\s+VALUES\s+FROM\s+\('(\d{4}-\d{2}-\d{2})'\)\s+TO\s+\('(\d{4}-\d{2}-\d{2})'\)",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class ServePartitionInfo:
    """Metadata for a weekly RANGE child partition of `serve.articles`."""

    partition_name: str
    bound_start: date
    bound_end: date


@dataclass(frozen=True, slots=True)
class PostgresRetentionReport:
    """Summary of one Postgres retention pass across `serve`, `ctl`, and `ops`."""

    ran_at: datetime
    serve_cutoff_day: date
    ctl_cutoff_at: datetime
    ops_cutoff_at: datetime
    dropped_serve_partitions: tuple[str, ...]
    ctl_aliases_deleted: int
    ctl_articles_deleted: int
    ops_purge: ReconciliationPurgeReport
    ops_quality_counts_deleted: int = 0
    ops_reason_counts_deleted: int = 0


def parse_range_partition_bounds(bound_expr: str) -> tuple[date, date] | None:
    """Parse Postgres `FOR VALUES FROM ('YYYY-MM-DD') TO ('YYYY-MM-DD')` partition bounds."""
    if not bound_expr:
        return None
    match = _RANGE_BOUND_RE.search(bound_expr)
    if match is None:
        return None
    return date.fromisoformat(match.group(1)), date.fromisoformat(match.group(2))


def is_partition_expired(bound_end: date, cutoff_day: date) -> bool:
    """Return True when every row in `[bound_start, bound_end)` is older than `cutoff_day`.

    Postgres RANGE partitions are half-open `[start, end)`, so `bound_end` is an exclusive
    upper bound. If `bound_end <= cutoff_day`, no row in the partition can have
    `published_day >= cutoff_day`.
    """
    return bound_end <= cutoff_day


def list_serve_partitions(conn: psycopg.Connection[Any]) -> list[ServePartitionInfo]:
    """Inspect all weekly child partitions currently attached to `serve.articles`."""
    assert_no_open_transaction(conn)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname, pg_get_expr(c.relpartbound, c.oid)
            FROM pg_inherits AS i
            JOIN pg_class AS p ON p.oid = i.inhparent
            JOIN pg_namespace AS pn ON pn.oid = p.relnamespace
            JOIN pg_class AS c ON c.oid = i.inhrelid
            JOIN pg_namespace AS cn ON cn.oid = c.relnamespace
            WHERE pn.nspname = 'serve'
              AND p.relname = 'articles'
              AND cn.nspname = 'serve'
              AND c.relispartition
            ORDER BY c.relname;
            """
        )
        rows = cur.fetchall()

    partitions: list[ServePartitionInfo] = []
    for relname, raw_expr in rows:
        bounds = parse_range_partition_bounds(str(raw_expr or ""))
        if bounds is None:
            continue
        partitions.append(
            ServePartitionInfo(
                partition_name=str(relname),
                bound_start=bounds[0],
                bound_end=bounds[1],
            )
        )
    return partitions


def drop_expired_serve_partitions(
    conn: psycopg.Connection[Any],
    *,
    today_utc: date,
    serve_retention_days: int = DEFAULT_SERVE_RETENTION_DAYS,
) -> tuple[str, ...]:
    """Drop `serve.articles` weekly partitions whose exclusive upper bound <= `cutoff_day`."""
    if isinstance(serve_retention_days, bool) or serve_retention_days < 1:
        raise ValueError(f"serve_retention_days must be >= 1, got {serve_retention_days!r}")

    cutoff_day = today_utc - timedelta(days=serve_retention_days)
    partitions = list_serve_partitions(conn)
    expired = [
        p.partition_name for p in partitions if is_partition_expired(p.bound_end, cutoff_day)
    ]
    if not expired:
        return ()

    with conn.transaction(), conn.cursor() as cur:
        for partition_name in expired:
            cur.execute(
                sql.SQL("DROP TABLE IF EXISTS serve.{};").format(sql.Identifier(partition_name))
            )
    return tuple(expired)


def purge_expired_ctl_rows(
    conn: psycopg.Connection[Any],
    *,
    now_utc: datetime,
    ctl_retention_days: int = DEFAULT_CTL_RETENTION_DAYS,
) -> tuple[int, int]:
    """Delete `ctl.url_aliases` and `ctl.article_registry` rows older than `ctl_retention_days`.

    Never touches `ctl.api_keys`, `ctl.blocklist`, `ctl.feed_poll_state`, or `ctl.host_state`.
    """
    if isinstance(ctl_retention_days, bool) or ctl_retention_days < 1:
        raise ValueError(f"ctl_retention_days must be >= 1, got {ctl_retention_days!r}")

    assert_no_open_transaction(conn)
    cutoff_dt = now_utc - timedelta(days=ctl_retention_days)
    cutoff_day = cutoff_dt.date()

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            WITH expired_articles AS (
                SELECT article_id
                FROM ctl.article_registry
                WHERE published_day < %s
                  AND COALESCE(superseded_at, updated_at, first_seen_at) < %s
            )
            DELETE FROM ctl.url_aliases AS ua
            USING expired_articles AS ea
            WHERE ua.article_id = ea.article_id;
            """,
            (cutoff_day, cutoff_dt),
        )
        aliases_deleted = cur.rowcount

        cur.execute(
            """
            DELETE FROM ctl.article_registry
            WHERE published_day < %s
              AND COALESCE(superseded_at, updated_at, first_seen_at) < %s;
            """,
            (cutoff_day, cutoff_dt),
        )
        articles_deleted = cur.rowcount

    return aliases_deleted, articles_deleted


def run_postgres_retention(
    conn: psycopg.Connection[Any],
    *,
    now: datetime | None = None,
    serve_retention_days: int = DEFAULT_SERVE_RETENTION_DAYS,
    ctl_retention_days: int = DEFAULT_CTL_RETENTION_DAYS,
    ops_retention_days: int = DEFAULT_OPS_RETENTION_DAYS,
) -> PostgresRetentionReport:
    """Enforce Postgres retention across `serve` (30d), `ctl` (90d), and `ops` (7d) (§4.4)."""
    assert_no_open_transaction(conn)
    if isinstance(serve_retention_days, bool) or serve_retention_days < 1:
        raise ValueError(f"serve_retention_days must be >= 1, got {serve_retention_days!r}")
    if isinstance(ctl_retention_days, bool) or ctl_retention_days < 1:
        raise ValueError(f"ctl_retention_days must be >= 1, got {ctl_retention_days!r}")
    if isinstance(ops_retention_days, bool) or ops_retention_days < 1:
        raise ValueError(f"ops_retention_days must be >= 1, got {ops_retention_days!r}")

    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    today_utc = now_utc.date()
    serve_cutoff_day = today_utc - timedelta(days=serve_retention_days)
    ctl_cutoff_at = now_utc - timedelta(days=ctl_retention_days)

    dropped_partitions = drop_expired_serve_partitions(
        conn,
        today_utc=today_utc,
        serve_retention_days=serve_retention_days,
    )

    from nse.reconciliation.logs import purge_expired_reconciliation_logs

    ops_purge = purge_expired_reconciliation_logs(
        conn,
        now=now_utc,
        retention_days=ops_retention_days,
    )

    # Keep at least 14 days of quality/reason counters so 7-day rolling medians have full history.
    counters_cutoff_day = today_utc - timedelta(
        days=max(ops_retention_days, MIN_QUALITY_COUNTERS_RETENTION_DAYS)
    )
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("DELETE FROM ops.quality_counts WHERE day < %s;", (counters_cutoff_day,))
        quality_deleted = cur.rowcount
        cur.execute("DELETE FROM ops.reason_counts WHERE day < %s;", (counters_cutoff_day,))
        reason_deleted = cur.rowcount

    aliases_deleted, articles_deleted = purge_expired_ctl_rows(
        conn,
        now_utc=now_utc,
        ctl_retention_days=ctl_retention_days,
    )

    return PostgresRetentionReport(
        ran_at=now_utc,
        serve_cutoff_day=serve_cutoff_day,
        ctl_cutoff_at=ctl_cutoff_at,
        ops_cutoff_at=ops_purge.cutoff,
        dropped_serve_partitions=dropped_partitions,
        ctl_aliases_deleted=aliases_deleted,
        ctl_articles_deleted=articles_deleted,
        ops_purge=ops_purge,
        ops_quality_counts_deleted=quality_deleted,
        ops_reason_counts_deleted=reason_deleted,
    )


__all__ = [
    "DEFAULT_CTL_RETENTION_DAYS",
    "DEFAULT_OPS_RETENTION_DAYS",
    "DEFAULT_SERVE_RETENTION_DAYS",
    "MIN_QUALITY_COUNTERS_RETENTION_DAYS",
    "PostgresRetentionReport",
    "ServePartitionInfo",
    "drop_expired_serve_partitions",
    "is_partition_expired",
    "list_serve_partitions",
    "parse_range_partition_bounds",
    "purge_expired_ctl_rows",
    "run_postgres_retention",
]
