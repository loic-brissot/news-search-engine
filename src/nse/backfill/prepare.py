"""Backfill prepare: CC-NEWS ledger population and seed host policy pre-resolution (D3, TASK-40)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import httpx
import psycopg

from nse.backfill.cc_news import (
    CcNewsWarcEntry,
    complete_day_window,
    fetch_cc_news_warc_entries,
)
from nse.config import Settings, get_settings
from nse.politeness.client import PolitenessClient
from nse.politeness.state import ensure_connection_idle, resolve_utc_now
from nse.seeds import SeedConfig, load_seed_config


@dataclass(frozen=True, slots=True)
class BackfillPrepareResult:
    """Structured summary returned by `prepare_backfill`."""

    days: int
    start_day: date
    end_day: date
    warcs_discovered: int
    warcs_inserted: int
    warcs_existing: int
    hosts_resolved: int
    hosts_tdm_reserved: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize summary to JSON-friendly dictionary."""
        return {
            "days": self.days,
            "start_day": self.start_day.isoformat(),
            "end_day": self.end_day.isoformat(),
            "warcs_discovered": self.warcs_discovered,
            "warcs_inserted": self.warcs_inserted,
            "warcs_existing": self.warcs_existing,
            "hosts_resolved": self.hosts_resolved,
            "hosts_tdm_reserved": self.hosts_tdm_reserved,
        }


def insert_backfill_ledger_entries(
    conn: psycopg.Connection[Any],
    entries: Sequence[CcNewsWarcEntry],
) -> tuple[int, int]:
    """Idempotently insert `ctl.backfill_ledger` rows as `pending`.

    Returns `(inserted_count, existing_count)`.
    """
    ensure_connection_idle(conn)
    if not entries:
        return 0, 0

    warc_paths = [entry.warc_path for entry in entries]
    crawl_days = [entry.crawl_day for entry in entries]

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.backfill_ledger (warc_path, crawl_day, status)
            SELECT path, day, 'pending'
            FROM unnest(%(warc_paths)s::text[], %(crawl_days)s::date[]) AS t(path, day)
            ON CONFLICT (warc_path) DO NOTHING
            RETURNING warc_path;
            """,
            {
                "warc_paths": warc_paths,
                "crawl_days": crawl_days,
            },
        )
        inserted_rows = cur.fetchall()

    inserted_count = len(inserted_rows)
    existing_count = len(entries) - inserted_count
    return inserted_count, existing_count


def pre_resolve_seed_hosts(
    conn: psycopg.Connection[Any],
    seed_config: SeedConfig,
    *,
    politeness: PolitenessClient,
    now: datetime | None = None,
) -> tuple[int, int]:
    """Resolve and persist `robots.txt` and TDM reservation for every seed article host.

    Returns `(hosts_resolved, hosts_tdm_reserved)`.
    """
    ensure_connection_idle(conn)
    hosts = sorted(seed_config.all_article_hosts)
    tdm_reserved_count = 0
    for host in hosts:
        state = politeness.pre_resolve_host(conn, host, scheme="https", now=now)
        if state.tdm_reserved:
            tdm_reserved_count += 1
    return len(hosts), tdm_reserved_count


def prepare_backfill(
    conn: psycopg.Connection[Any],
    *,
    days: int,
    settings: Settings | None = None,
    seed_config: SeedConfig | None = None,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
) -> BackfillPrepareResult:
    """Discover CC-NEWS WARCs for the last `days` complete days and pre-resolve seed hosts."""
    ensure_connection_idle(conn)
    cfg = settings or get_settings()
    seeds = seed_config or load_seed_config(cfg.seeds_dir)
    ref_now = resolve_utc_now(now).astimezone(UTC)
    start_day, end_day = complete_day_window(days, today=ref_now.date())

    owns_client = http_client is None
    client = (
        http_client
        if http_client is not None
        else httpx.Client(timeout=cfg.http_timeout_seconds, follow_redirects=True)
    )
    try:
        entries = fetch_cc_news_warc_entries(
            days,
            base_url=cfg.cc_news_base_url,
            user_agent=cfg.user_agent,
            http_client=client,
            timeout_seconds=cfg.http_timeout_seconds,
            today=ref_now.date(),
        )
        inserted_count, existing_count = insert_backfill_ledger_entries(conn, entries)
        politeness = PolitenessClient(cfg, http_client=client)
        hosts_resolved, hosts_tdm_reserved = pre_resolve_seed_hosts(
            conn,
            seeds,
            politeness=politeness,
            now=ref_now,
        )
    finally:
        if owns_client:
            client.close()

    return BackfillPrepareResult(
        days=days,
        start_day=start_day,
        end_day=end_day,
        warcs_discovered=len(entries),
        warcs_inserted=inserted_count,
        warcs_existing=existing_count,
        hosts_resolved=hosts_resolved,
        hosts_tdm_reserved=hosts_tdm_reserved,
    )


__all__ = [
    "BackfillPrepareResult",
    "insert_backfill_ledger_entries",
    "pre_resolve_seed_hosts",
    "prepare_backfill",
]
