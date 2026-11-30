"""Offline unit tests for `parse_utc_hour`, `replay_hour`, and `nse-admin lake replay` (TASK-33)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog

import nse.admin.cli as admin_cli
import nse.admin.lake as admin_lake
from nse.config import Settings
from nse.lake import (
    COMMIT_TABLE_ORDER,
    HourCommitResult,
    LakeCommitter,
    LakeGapError,
    ensure_silver_tables,
    get_table_watermark,
    load_iceberg_catalog,
    parse_utc_hour,
    record_watermark_snapshot,
)


def _make_local_catalog(tmp_path: Path) -> tuple[Settings, Catalog]:
    catalog_dir = tmp_path / "iceberg"
    settings = Settings(
        iceberg_catalog_type="sql",
        iceberg_sql_uri=f"sqlite:///{catalog_dir / 'catalog.db'}",
        iceberg_warehouse=str(catalog_dir / "warehouse"),
        iceberg_namespace="silver",
    )
    catalog = load_iceberg_catalog(settings)
    return settings, catalog


class _IdleInfo:
    transaction_status = psycopg.pq.TransactionStatus.IDLE


class _UnreachableDB:
    info = _IdleInfo()

    def transaction(self) -> Any:  # pragma: no cover
        raise AssertionError("Database must not be touched")


class _UnreachableS3:
    def get_object(self, *, Bucket: str, Key: str) -> Any:  # pragma: no cover
        raise AssertionError("S3 get_object must not be called")

    def head_object(self, *, Bucket: str, Key: str) -> Any:  # pragma: no cover
        raise AssertionError("S3 head_object must not be called")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-11-30T10:00:00Z", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-30T10:00Z", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-30T10", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-30 10", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-30 10:00:00+00:00", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-30T10:45:12Z", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-30T12:30:00+02:00", datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)),
        ("2026-11-29T23:15:00-02:00", datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)),
        (
            datetime(2026, 11, 30, 12, 35, 0, tzinfo=timezone(timedelta(hours=2))),
            datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC),
        ),
    ],
)
def test_parse_utc_hour_accepts_valid_formats_and_normalizes_to_utc_floor(
    raw: str | datetime,
    expected: datetime,
) -> None:
    assert parse_utc_hour(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   ",
        "2026-11-30",
        "2026-11-30T10:00:00",
        "2026-11-30T10:00",
        "2026-11-30T25",
        "2026-13-01T10Z",
        "not-a-timestamp",
        datetime(2026, 11, 30, 10, 0, 0),
    ],
)
def test_parse_utc_hour_rejects_ambiguous_or_invalid_values(raw: str | datetime) -> None:
    with pytest.raises(ValueError):
        parse_utc_hour(raw)


def test_effective_watermark_is_monotonically_non_decreasing(tmp_path: Path) -> None:
    _, catalog = _make_local_catalog(tmp_path)
    committer = LakeCommitter(catalog=catalog, staging_bucket="nse-staging")

    h1 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)

    assert committer._effective_watermark(None, h1) == h1
    assert committer._effective_watermark(h1, h2) == h2
    assert committer._effective_watermark(h2, h1) == h2
    assert committer._effective_watermark(h2, h2) == h2


def test_replay_hour_guards_open_future_expired_and_below_watermark(tmp_path: Path) -> None:
    _, catalog = _make_local_catalog(tmp_path)
    tables = ensure_silver_tables(catalog, namespace="silver")
    h2 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    for name in (*COMMIT_TABLE_ORDER, "rejections"):
        record_watermark_snapshot(tables[name], h2)

    committer = LakeCommitter(
        catalog=catalog,
        staging_bucket="nse-staging",
        staging_retention_days=7,
    )
    now = datetime(2026, 11, 30, 14, 15, 0, tzinfo=UTC)

    # Open hour rejected.
    with pytest.raises(ValueError, match="open or future"):
        committer.replay_hour(
            _UnreachableDB(),  # type: ignore[arg-type]
            "2026-11-30T14:00:00Z",
            s3_client=_UnreachableS3(),
            now=now,
        )

    # Expired hour raises LakeGapError.
    with pytest.raises(LakeGapError) as exc_info:
        committer.replay_hour(
            _UnreachableDB(),  # type: ignore[arg-type]
            "2026-11-23T13:00:00Z",
            s3_client=_UnreachableS3(),
            now=now,
        )
    assert exc_info.value.code == "lake_gap"

    # allow_below_watermark=False rejects H1 < H2.
    with pytest.raises(ValueError, match="allow_below_watermark=False"):
        committer.replay_hour(
            _UnreachableDB(),  # type: ignore[arg-type]
            "2026-11-30T11:00:00Z",
            s3_client=_UnreachableS3(),
            now=now,
            allow_below_watermark=False,
        )

    # Watermarks untouched.
    for name in (*COMMIT_TABLE_ORDER, "rejections"):
        assert get_table_watermark(tables[name]) == h2


def test_replay_hour_delegates_to_commit_hour_with_force_and_preserves_watermark(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _, catalog = _make_local_catalog(tmp_path)
    committer = LakeCommitter(catalog=catalog, staging_bucket="nse-staging")
    h1 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 30, 14, 15, 0, tzinfo=UTC)
    recorded_calls: list[tuple[datetime, datetime, bool]] = []

    def _fake_commit_hour(
        self: LakeCommitter,
        conn: Any,
        s3_client: Any,
        hour: datetime,
        *,
        now: datetime | None = None,
        force: bool = False,
    ) -> HourCommitResult:
        assert now is not None
        recorded_calls.append((hour, now, force))
        return HourCommitResult(
            hour=hour,
            articles_upserted=2,
            bodies_appended=1,
            aliases_appended=2,
            rejections_appended=1,
            rejections_committed=True,
            tables_committed=COMMIT_TABLE_ORDER,
        )

    monkeypatch.setattr(LakeCommitter, "commit_hour", _fake_commit_hour)

    result = committer.replay_hour(
        _UnreachableDB(),  # type: ignore[arg-type]
        "2026-11-30T12:45:00+02:00",
        s3_client=_UnreachableS3(),
        now=now,
    )
    assert result.hour == h1
    assert recorded_calls == [(h1, now, True)]


def test_admin_cli_lake_replay_json_and_dry_run(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    captured_args: list[dict[str, Any]] = []

    def _fake_run_lake_replay(
        *,
        hour: str | datetime,
        database_url: str | None = None,
        dry_run: bool = False,
    ) -> admin_lake.LakeReplayResult:
        captured_args.append(
            {
                "hour": hour,
                "database_url": database_url,
                "dry_run": dry_run,
            }
        )
        parsed = parse_utc_hour(hour)
        return admin_lake.LakeReplayResult(
            hour=parsed,
            dry_run=dry_run,
            staged_written_count=4,
            staged_intended_count=0,
            outcome_count=1,
            watermarks_before={
                "url_aliases": "2026-11-30T12:00:00+00:00",
                "article_bodies": "2026-11-30T12:00:00+00:00",
                "articles": "2026-11-30T12:00:00+00:00",
                "rejections": "2026-11-30T12:00:00+00:00",
            },
            watermarks_after={
                "url_aliases": "2026-11-30T12:00:00+00:00",
                "article_bodies": "2026-11-30T12:00:00+00:00",
                "articles": "2026-11-30T12:00:00+00:00",
                "rejections": "2026-11-30T12:00:00+00:00",
            },
            articles_upserted=0 if dry_run else 4,
            bodies_appended=0 if dry_run else 2,
            aliases_appended=0 if dry_run else 1,
            rejections_appended=0 if dry_run else 1,
            rejections_committed=not dry_run,
            tables_committed=() if dry_run else COMMIT_TABLE_ORDER,
        )

    monkeypatch.setattr(admin_cli, "run_lake_replay", _fake_run_lake_replay)

    rc = admin_cli.main(
        [
            "lake",
            "replay",
            "--hour",
            "2026-11-30T10",
            "--dry-run",
            "--json",
            "--database-url",
            "postgresql://nse:nse@localhost:5432/nse",
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["hour"] == "2026-11-30T10:00:00+00:00"
    assert payload["dry_run"] is True
    assert payload["staged_written_count"] == 4
    assert payload["tables_committed"] == []
    assert captured_args == [
        {
            "hour": "2026-11-30T10",
            "database_url": "postgresql://nse:nse@localhost:5432/nse",
            "dry_run": True,
        }
    ]

    rc_exec = admin_cli.main(["lake", "replay", "--hour", "2026-11-30T10:00:00Z"])
    assert rc_exec == 0
    out_text = capsys.readouterr().out
    assert "Lake replay hour=2026-11-30T10:00:00+00:00" in out_text
    assert "upserted=4" in out_text


def test_admin_cli_lake_replay_rejects_invalid_hour_with_exit_code_2(
    capsys: pytest.CaptureFixture[str],
) -> None:
    rc = admin_cli.main(["lake", "replay", "--hour", "2026-11-30"])
    assert rc == 2
    err = capsys.readouterr().err
    assert "Error:" in err


def test_admin_cli_lake_replay_handles_lake_gap_with_exit_code_2(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def _raise_gap(**_kwargs: Any) -> Any:
        raise LakeGapError(
            hour=datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC),
            retention_cutoff=datetime(2026, 11, 23, 10, 0, 0, tzinfo=UTC),
        )

    monkeypatch.setattr(admin_cli, "run_lake_replay", _raise_gap)
    rc = admin_cli.main(["lake", "replay", "--hour", "2026-11-20T10:00:00Z"])
    assert rc == 2
    assert "lake_gap:" in capsys.readouterr().err
