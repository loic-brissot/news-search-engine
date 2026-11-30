"""Iceberg silver lake manual replay helpers (`nse-admin lake replay`, §5.1, TASK-33)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
from pyiceberg.catalog import Catalog

from nse.config import Settings, get_settings
from nse.lake.catalog import load_iceberg_catalog
from nse.lake.committer import (
    LakeCommitter,
    LakeGapError,
    S3StagingClient,
    parse_utc_hour,
)
from nse.lake.tables import format_watermark
from nse.local_stack import create_s3_client
from nse.staging.keys import coerce_utc_datetime, utc_hour_floor


def _format_watermark_map(
    watermarks: dict[str, datetime | None],
) -> dict[str, str | None]:
    return {
        name: format_watermark(wm) if wm is not None else None for name, wm in watermarks.items()
    }


@dataclass(frozen=True, slots=True)
class LakeReplayResult:
    """Summary returned by `replay_lake_hour` / `run_lake_replay`."""

    hour: datetime
    dry_run: bool
    staged_written_count: int
    staged_intended_count: int
    outcome_count: int
    watermarks_before: dict[str, str | None]
    watermarks_after: dict[str, str | None]
    articles_upserted: int = 0
    articles_deleted: int = 0
    bodies_appended: int = 0
    aliases_appended: int = 0
    rejections_appended: int = 0
    rejections_committed: bool = False
    skipped_unfinished_intents: bool = False
    tables_committed: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "hour": format_watermark(self.hour),
            "dry_run": self.dry_run,
            "staged_written_count": self.staged_written_count,
            "staged_intended_count": self.staged_intended_count,
            "outcome_count": self.outcome_count,
            "watermarks_before": dict(self.watermarks_before),
            "watermarks_after": dict(self.watermarks_after),
            "articles_upserted": self.articles_upserted,
            "articles_deleted": self.articles_deleted,
            "bodies_appended": self.bodies_appended,
            "aliases_appended": self.aliases_appended,
            "rejections_appended": self.rejections_appended,
            "rejections_committed": self.rejections_committed,
            "skipped_unfinished_intents": self.skipped_unfinished_intents,
            "tables_committed": list(self.tables_committed),
        }


def replay_lake_hour(
    conn: psycopg.Connection[Any],
    *,
    hour: str | datetime,
    committer: LakeCommitter,
    s3_client: S3StagingClient | None = None,
    dry_run: bool = False,
    now: datetime | None = None,
) -> LakeReplayResult:
    """Inspect or idempotently replay a single closed staging hour across silver Iceberg tables."""
    target_hour = parse_utc_hour(hour)
    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    current_hour = utc_hour_floor(now_utc)

    if target_hour >= current_hour:
        raise ValueError(
            f"Cannot replay open or future hour {target_hour.isoformat()} "
            f"(current hour is {current_hour.isoformat()})"
        )

    retention_cutoff = current_hour - timedelta(days=committer.staging_retention_days)
    if target_hour < retention_cutoff:
        raise LakeGapError(hour=target_hour, retention_cutoff=retention_cutoff)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(DISTINCT article_id) FILTER (WHERE state = 'written'),
                COUNT(*) FILTER (WHERE state = 'intended')
            FROM ops.staged_log
            WHERE hour = %s;
            """,
            (target_hour,),
        )
        staged_row = cur.fetchone()
        staged_written_count = int(staged_row[0]) if staged_row is not None else 0
        staged_intended_count = int(staged_row[1]) if staged_row is not None else 0

        cur.execute(
            """
            SELECT COUNT(*)
            FROM ops.outcome_log
            WHERE hour = %s;
            """,
            (target_hour,),
        )
        outcome_row = cur.fetchone()
        outcome_count = int(outcome_row[0]) if outcome_row is not None else 0

    tables = committer.ensure_tables()
    watermarks_before = _format_watermark_map(committer.get_all_watermarks(tables))

    if dry_run:
        return LakeReplayResult(
            hour=target_hour,
            dry_run=True,
            staged_written_count=staged_written_count,
            staged_intended_count=staged_intended_count,
            outcome_count=outcome_count,
            watermarks_before=watermarks_before,
            watermarks_after=dict(watermarks_before),
        )

    commit_result = committer.replay_hour(
        conn,
        target_hour,
        s3_client=s3_client,
        now=now_utc,
        allow_below_watermark=True,
    )
    watermarks_after = _format_watermark_map(committer.get_all_watermarks())

    return LakeReplayResult(
        hour=commit_result.hour,
        dry_run=False,
        staged_written_count=staged_written_count,
        staged_intended_count=staged_intended_count,
        outcome_count=outcome_count,
        watermarks_before=watermarks_before,
        watermarks_after=watermarks_after,
        articles_upserted=commit_result.articles_upserted,
        articles_deleted=commit_result.articles_deleted,
        bodies_appended=commit_result.bodies_appended,
        aliases_appended=commit_result.aliases_appended,
        rejections_appended=commit_result.rejections_appended,
        rejections_committed=commit_result.rejections_committed,
        skipped_unfinished_intents=commit_result.skipped_unfinished_intents,
        tables_committed=commit_result.tables_committed,
    )


def run_lake_replay(
    *,
    hour: str | datetime,
    database_url: str | None = None,
    dry_run: bool = False,
    settings: Settings | None = None,
    catalog: Catalog | None = None,
    s3_client: S3StagingClient | None = None,
    now: datetime | None = None,
) -> LakeReplayResult:
    """Connect to Postgres/Iceberg/S3 and execute `nse-admin lake replay`."""
    # Validate hour format before opening any database or catalog connections.
    target_hour = parse_utc_hour(hour)
    cfg = settings or get_settings()
    resolved_db_url = database_url.strip() if database_url is not None else cfg.database_url
    if not resolved_db_url:
        raise ValueError("--database-url must be a non-empty string.")

    resolved_catalog = catalog if catalog is not None else load_iceberg_catalog(cfg)
    committer = LakeCommitter(
        catalog=resolved_catalog,
        staging_bucket=cfg.staging_bucket,
        namespace=cfg.iceberg_namespace,
        staging_retention_days=cfg.staging_retention_days,
    )
    resolved_s3 = (
        None if dry_run else (s3_client if s3_client is not None else create_s3_client(cfg))
    )

    with psycopg.connect(resolved_db_url) as conn:
        return replay_lake_hour(
            conn,
            hour=target_hour,
            committer=committer,
            s3_client=resolved_s3,
            dry_run=dry_run,
            now=now,
        )


__all__ = [
    "LakeReplayResult",
    "replay_lake_hour",
    "run_lake_replay",
]
