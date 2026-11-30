"""Offline unit tests for silver Iceberg tables, LakeCommitter, and service loop (TASK-13)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.transforms import IdentityTransform

import nse.cli as root_cli
import nse.lake.committer as committer_mod
from nse.config import Settings
from nse.contracts.tables import ICEBERG_TABLE_SCHEMAS
from nse.lake import (
    COMMIT_TABLE_ORDER,
    SILVER_TABLE_NAMES,
    SILVER_TABLE_PROPERTIES,
    WATERMARK_PROPERTY,
    HourCommitResult,
    LakeCommitter,
    LakeGapError,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
    load_iceberg_catalog,
    parse_watermark,
    record_watermark_snapshot,
    run_lake_committer_loop,
)
from nse.staging.sweeper import SweepResult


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


class _UnreachableDB:
    """Dummy DB connection asserting guards fail before any DB call."""

    def transaction(self) -> Any:  # pragma: no cover
        raise AssertionError("Database must not be touched before closed-hour/lake_gap guards")


class _UnreachableS3:
    """Dummy S3 client asserting guards fail before any S3 call."""

    def get_object(self, *, Bucket: str, Key: str) -> Any:  # pragma: no cover
        raise AssertionError("S3 get_object must not be called")

    def head_object(self, *, Bucket: str, Key: str) -> Any:  # pragma: no cover
        raise AssertionError("S3 head_object must not be called")


def test_ensure_silver_tables_creates_all_five_from_contracts_idempotently(
    tmp_path: Path,
) -> None:
    _, catalog = _make_local_catalog(tmp_path)

    tables = ensure_silver_tables(catalog, namespace="silver")
    assert tuple(tables.keys()) == SILVER_TABLE_NAMES
    assert set(tables.keys()) == {
        "articles",
        "article_bodies",
        "url_aliases",
        "fetch_log",
        "rejections",
    }

    # Verify schemas match contracts directly (no duplicate schema definitions).
    for table_name, table in tables.items():
        contract_schema = ICEBERG_TABLE_SCHEMAS[table_name]
        assert [f.name for f in table.schema().fields] == [f.name for f in contract_schema.fields]
        for prop_key, prop_val in SILVER_TABLE_PROPERTIES.items():
            assert table.properties.get(prop_key) == prop_val
        assert get_table_watermark(table) is None

    # Partitioning: day-partitioned tables vs unpartitioned url_aliases.
    articles_spec = tables["articles"].spec()
    assert len(articles_spec.fields) == 1
    assert articles_spec.fields[0].name == "published_day"
    assert articles_spec.fields[0].transform == IdentityTransform()
    assert (
        articles_spec.fields[0].source_id
        == ICEBERG_TABLE_SCHEMAS["articles"].find_field("published_day").field_id
    )

    bodies_spec = tables["article_bodies"].spec()
    assert len(bodies_spec.fields) == 1
    assert bodies_spec.fields[0].name == "published_day"
    assert bodies_spec.fields[0].transform == IdentityTransform()

    assert len(tables["url_aliases"].spec().fields) == 0

    fetch_log_spec = tables["fetch_log"].spec()
    assert len(fetch_log_spec.fields) == 1
    assert fetch_log_spec.fields[0].name == "fetch_day"

    rejections_spec = tables["rejections"].spec()
    assert len(rejections_spec.fields) == 1
    assert rejections_spec.fields[0].name == "rejected_day"

    # Calling ensure_silver_tables a second time is idempotent.
    second_call = ensure_silver_tables(catalog, namespace="silver")
    assert set(second_call.keys()) == set(tables.keys())


def test_watermark_snapshot_round_trip_even_for_empty_hour(tmp_path: Path) -> None:
    _, catalog = _make_local_catalog(tmp_path)
    tables = ensure_silver_tables(catalog, namespace="silver")

    h1 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    assert format_watermark(h1) == "2026-11-29T14:00:00+00:00"
    assert parse_watermark("2026-11-29T14:35:00+00:00") == h1

    for name in COMMIT_TABLE_ORDER:
        table = tables[name]
        assert get_table_watermark(table) is None
        record_watermark_snapshot(table, h1)
        assert get_table_watermark(table) == h1
        snap = table.current_snapshot()
        assert snap is not None
        assert snap.summary is not None
        assert snap.summary.additional_properties[WATERMARK_PROPERTY] == "2026-11-29T14:00:00+00:00"

    # Reload from catalog to confirm persistence across restarts.
    reloaded = ensure_silver_tables(catalog, namespace="silver")
    for name in COMMIT_TABLE_ORDER:
        assert get_table_watermark(reloaded[name]) == h1


def test_commit_hour_rejects_open_or_future_hour(tmp_path: Path) -> None:
    _, catalog = _make_local_catalog(tmp_path)
    committer = LakeCommitter(
        catalog=catalog,
        staging_bucket="nse-staging",
        staging_retention_days=7,
    )
    now = datetime(2026, 11, 29, 15, 25, 0, tzinfo=UTC)

    # Open (current) hour -> rejected.
    with pytest.raises(ValueError, match="open or future"):
        committer.commit_hour(
            _UnreachableDB(),  # type: ignore[arg-type]
            _UnreachableS3(),
            datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC),
            now=now,
        )

    # Future hour -> rejected.
    with pytest.raises(ValueError, match="open or future"):
        committer.commit_hour(
            _UnreachableDB(),  # type: ignore[arg-type]
            _UnreachableS3(),
            datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC),
            now=now,
        )


def test_commit_hour_raises_lake_gap_without_advancing_watermarks(tmp_path: Path) -> None:
    _, catalog = _make_local_catalog(tmp_path)
    tables = ensure_silver_tables(catalog, namespace="silver")
    old_wm = datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC)
    for name in COMMIT_TABLE_ORDER:
        record_watermark_snapshot(tables[name], old_wm)

    committer = LakeCommitter(
        catalog=catalog,
        staging_bucket="nse-staging",
        staging_retention_days=7,
    )
    now = datetime(2026, 11, 29, 15, 30, 0, tzinfo=UTC)
    expired_hour = datetime(2026, 11, 22, 14, 0, 0, tzinfo=UTC)  # 7d + 1h before 15:00
    expected_cutoff = datetime(2026, 11, 22, 15, 0, 0, tzinfo=UTC)

    with pytest.raises(LakeGapError) as exc_info:
        committer.commit_hour(
            _UnreachableDB(),  # type: ignore[arg-type]
            _UnreachableS3(),
            expired_hour,
            now=now,
        )

    err = exc_info.value
    assert err.code == "lake_gap"
    assert err.hour == expired_hour
    assert err.retention_cutoff == expected_cutoff

    # None of the table watermarks were modified.
    assert committer.get_watermarks() == {name: old_wm for name in COMMIT_TABLE_ORDER}


def test_service_loop_runs_sweeper_every_minute_and_commits_on_schedule(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    settings, _ = _make_local_catalog(tmp_path)

    class _FakeClock:
        def __init__(self) -> None:
            self.now = 0.0

        def monotonic(self) -> float:
            return self.now

        def advance(self, seconds: float) -> None:
            self.now += seconds

    class _ClockStopEvent:
        def __init__(self, clock: _FakeClock) -> None:
            self._clock = clock
            self._stopped = False
            self.waits: list[float] = []

        def is_set(self) -> bool:
            return self._stopped

        def set(self) -> None:
            self._stopped = True

        def wait(self, timeout: float | None = None) -> bool:
            if timeout is not None:
                self.waits.append(timeout)
                self._clock.advance(timeout)
            return self._stopped

    class _DummyConn:
        def __enter__(self) -> _DummyConn:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    clock = _FakeClock()
    stop_event = _ClockStopEvent(clock)
    sweep_times: list[float] = []
    commit_times: list[float] = []

    def _fake_connect(_dsn: str) -> _DummyConn:
        return _DummyConn()

    def _fake_sweep(
        conn: Any,
        s3_client: Any,
        *,
        bucket: str,
        stale_after: timedelta,
        now: datetime | None = None,
    ) -> SweepResult:
        assert bucket == settings.staging_bucket
        sweep_times.append(clock.now)
        return SweepResult(
            inspected=0,
            confirmed=0,
            abandoned=0,
            confirmed_keys=(),
            abandoned_keys=(),
        )

    def _fake_commit_pending(
        self: LakeCommitter,
        conn: Any,
        s3_client: Any,
        *,
        now: datetime | None = None,
    ) -> list[HourCommitResult]:
        commit_times.append(clock.now)
        return []

    monkeypatch.setattr(psycopg, "connect", _fake_connect)
    monkeypatch.setattr(committer_mod, "_create_s3_client", lambda _cfg: _UnreachableS3())
    monkeypatch.setattr(committer_mod, "sweep_stale_intents", _fake_sweep)
    monkeypatch.setattr(LakeCommitter, "commit_pending_hours", _fake_commit_pending)
    monkeypatch.setattr(committer_mod, "run_daily_maintenance", lambda *args, **kwargs: None)

    # 6 iterations at 60s sweep / 300s commit -> ticks at 0, 60, 120, 180, 240, 300s.
    rc = run_lake_committer_loop(
        settings,
        sweep_interval_seconds=60,
        commit_interval_seconds=300,
        max_iterations=6,
        stop_event=stop_event,  # type: ignore[arg-type]
        monotonic=clock.monotonic,
    )
    assert rc == 0
    assert sweep_times == [0.0, 60.0, 120.0, 180.0, 240.0, 300.0]
    assert commit_times == [0.0, 300.0]
    assert stop_event.waits == [60.0, 60.0, 60.0, 60.0, 60.0]


def test_cli_dispatches_lake_committer_and_removed_from_planned_roles(
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert "lake-committer" not in root_cli.PLANNED_ROLES

    with pytest.raises(SystemExit) as exc_info:
        root_cli.main(["lake-committer", "--help"])
    assert exc_info.value.code == 0

    captured = capsys.readouterr()
    assert "nse lake-committer" in captured.out
    assert "--once" in captured.out
    assert "--sweep-interval" in captured.out
    assert "--commit-interval" in captured.out
