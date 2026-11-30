"""Shared blocklist policy guard for CC-NEWS historical backfill writers (D4, §4.4, TASK-36)."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import psycopg

import nse
from nse.contracts.reasons import FilteredReason
from nse.db.blocklist import is_blocked
from nse.staging.keys import coerce_utc_datetime
from nse.validation.routing import route_filtered_outcome


@dataclass(frozen=True, slots=True)
class BackfillBlockCheckResult:
    """Result of checking a backfill record against `ctl.blocklist`."""

    blocked: bool
    reason: FilteredReason | None = None
    outcome_key: str | None = None


def is_backfill_record_blocked(
    conn: psycopg.Connection[Any],
    url: str,
    *,
    publisher_hosts: Iterable[str] | None = None,
) -> bool:
    """Return True if a backfill record's URL, host, or `publisher_hosts` is in `ctl.blocklist`."""
    return is_blocked(conn, url, publisher_hosts=publisher_hosts)


def filter_backfill_record_if_blocked(
    conn: psycopg.Connection[Any],
    *,
    url: str,
    source_id: str = "cc-news",
    publisher_hosts: Iterable[str] | None = None,
    lang: str | None = None,
    host: str | None = None,
    article_id: str | None = None,
    emitted_key: str | None = None,
    bronze_pointer: str | None = None,
    occurred_at: datetime | None = None,
    stage: str = "validate",
    pipeline_version: str = nse.__version__,
) -> BackfillBlockCheckResult:
    """Check `ctl.blocklist` for a backfill record and route `FilteredReason.BLOCKED` if matched."""
    if not is_backfill_record_blocked(conn, url, publisher_hosts=publisher_hosts):
        return BackfillBlockCheckResult(blocked=False)

    event_time = (
        coerce_utc_datetime(occurred_at, field_name="occurred_at")
        if occurred_at is not None
        else datetime.now(UTC)
    )
    routed = route_filtered_outcome(
        conn,
        source_id=source_id,
        reason=FilteredReason.BLOCKED,
        stage=stage,
        ingest_path="backfill",
        occurred_at=event_time,
        lang=lang,
        host=host,
        raw_url=url,
        article_id=article_id,
        emitted_key=emitted_key,
        bronze_pointer=bronze_pointer,
        detail="Blocked by ctl.blocklist",
        pipeline_version=pipeline_version,
    )
    return BackfillBlockCheckResult(
        blocked=True,
        reason=FilteredReason.BLOCKED,
        outcome_key=routed.outcome_key,
    )


__all__ = [
    "BackfillBlockCheckResult",
    "filter_backfill_record_if_blocked",
    "is_backfill_record_blocked",
]
