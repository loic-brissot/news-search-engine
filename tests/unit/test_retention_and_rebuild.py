"""Unit tests for Postgres retention, deploy guard, rebuild serve, and restore ctl (TASK-35)."""

from __future__ import annotations

import gzip
import importlib.util
import json
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from pydantic import ValidationError

from nse.admin.cli import build_parser
from nse.admin.cli import main as admin_main
from nse.admin.rebuild import (
    CtlRestoreResult,
    ServeRebuildResult,
    restore_ctl_from_s3,
    select_latest_ctl_dump_key,
)
from nse.config import Settings, validate_retention_config
from nse.db.retention import is_partition_expired, parse_range_partition_bounds

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
COMPOSE_PATH = REPO_ROOT / "deploy" / "compose.yaml"


def _load_deploy_module() -> ModuleType:
    script_path = SCRIPTS_DIR / "deploy.py"
    spec = importlib.util.spec_from_file_location("deploy", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["deploy"] = module
    spec.loader.exec_module(module)
    return module


deploy_mod = _load_deploy_module()


class _FakeS3RestoreClient:
    def __init__(
        self,
        pages: list[dict[str, Any]],
        objects: dict[str, bytes] | None = None,
    ) -> None:
        self._pages = pages
        self._objects = objects or {}
        self.list_calls: list[dict[str, Any]] = []

    def list_objects_v2(self, **kwargs: Any) -> dict[str, Any]:
        self.list_calls.append(kwargs)
        token = kwargs.get("ContinuationToken")
        idx = int(token) if token is not None else 0
        return self._pages[idx]

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        payload = self._objects[Key]

        class _Body:
            def __init__(self, data: bytes) -> None:
                self._data = data

            def read(self) -> bytes:
                return self._data

        return {"Body": _Body(payload)}


def test_validate_retention_config_enforces_body_gte_serve() -> None:
    validate_retention_config(30, 30)
    validate_retention_config(45, 30)

    with pytest.raises(ValueError, match="lake_bodies_retention_days"):
        validate_retention_config(29, 30)


def test_settings_rejects_body_retention_shorter_than_serve_window() -> None:
    cfg_equal = Settings(lake_bodies_retention_days=30, serve_retention_days=30)
    assert cfg_equal.serve_retention_days == 30
    assert cfg_equal.ctl_retention_days == 90
    assert cfg_equal.ops_retention_days == 7

    cfg_longer = Settings(lake_bodies_retention_days=45, serve_retention_days=30)
    assert cfg_longer.lake_bodies_retention_days == 45

    with pytest.raises(ValidationError, match="lake_bodies_retention_days"):
        Settings(lake_bodies_retention_days=29, serve_retention_days=30)


def test_deploy_retention_guard_fails_fast_when_body_lt_serve(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Default compose.yaml (30 >= 30) passes
    assert deploy_mod.validate_deploy_retention(COMPOSE_PATH, env={}) == (30, 30)
    assert deploy_mod.validate_deploy_retention(
        COMPOSE_PATH,
        env={"NSE_LAKE_BODIES_RETENTION_DAYS": "45", "NSE_SERVE_RETENTION_DAYS": "30"},
    ) == (45, 30)

    with pytest.raises(ValueError, match="lake_bodies_retention_days"):
        deploy_mod.validate_deploy_retention(
            COMPOSE_PATH,
            env={"NSE_LAKE_BODIES_RETENTION_DAYS": "29", "NSE_SERVE_RETENTION_DAYS": "30"},
        )

    monkeypatch.setenv("NSE_LAKE_BODIES_RETENTION_DAYS", "29")
    monkeypatch.setenv("NSE_SERVE_RETENTION_DAYS", "30")
    exit_code = deploy_mod.run_deploy(compose_path=COMPOSE_PATH, skip_smoke=True)
    assert exit_code == 1
    captured = capsys.readouterr()
    assert "lake_bodies_retention_days" in captured.err


def test_parse_range_partition_bounds_and_expiry() -> None:
    bounds = parse_range_partition_bounds("FOR VALUES FROM ('2026-10-19') TO ('2026-10-26')")
    assert bounds == (date(2026, 10, 19), date(2026, 10, 26))
    assert parse_range_partition_bounds("DEFAULT") is None

    cutoff = date(2026, 10, 31)
    # Strictly before cutoff -> expired
    assert is_partition_expired(date(2026, 10, 26), cutoff) is True
    # Exclusive upper bound equals cutoff -> no row >= cutoff -> expired
    assert is_partition_expired(date(2026, 10, 31), cutoff) is True
    # Overlaps active window -> preserved
    assert is_partition_expired(date(2026, 11, 2), cutoff) is False


def test_select_latest_ctl_dump_key_handles_pagination_and_ordering() -> None:
    s3 = _FakeS3RestoreClient(
        pages=[
            {
                "IsTruncated": True,
                "NextContinuationToken": "1",
                "Contents": [
                    {
                        "Key": "ctl-dumps/dt=2026-11-28/ctl-20261128T030500Z.sql.gz",
                        "LastModified": datetime(2026, 11, 28, 3, 5, tzinfo=UTC),
                    },
                    {
                        "Key": "ctl-dumps/dt=2026-11-28/README.txt",
                        "LastModified": datetime(2026, 11, 30, 4, 0, tzinfo=UTC),
                    },
                ],
            },
            {
                "IsTruncated": False,
                "Contents": [
                    {
                        "Key": "ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz",
                        "LastModified": datetime(2026, 11, 30, 3, 5, tzinfo=UTC),
                    },
                    {
                        "Key": "ctl-dumps/dt=2026-11-29/ctl-20261129T030500Z.sql.gz",
                        "LastModified": datetime(2026, 11, 29, 3, 5, tzinfo=UTC),
                    },
                ],
            },
        ]
    )
    latest = select_latest_ctl_dump_key(s3, lake_bucket="nse-lake")
    assert latest == "ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz"
    assert len(s3.list_calls) == 2

    empty_s3 = _FakeS3RestoreClient(pages=[{"IsTruncated": False, "Contents": []}])
    with pytest.raises(ValueError, match="No ctl dump objects"):
        select_latest_ctl_dump_key(empty_s3, lake_bucket="nse-lake")


def test_restore_ctl_from_s3_dry_run_and_runner() -> None:
    key = "ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz"
    sql_text = "SELECT 1;\n"
    gz_bytes = gzip.compress(sql_text.encode("utf-8"))
    s3 = _FakeS3RestoreClient(
        pages=[
            {
                "IsTruncated": False,
                "Contents": [
                    {"Key": key, "LastModified": datetime(2026, 11, 30, 3, 5, tzinfo=UTC)}
                ],
            }
        ],
        objects={key: gz_bytes},
    )

    executed: list[tuple[str, str]] = []
    dry = restore_ctl_from_s3(
        "postgresql://nse:nse@localhost:5432/nse",
        s3,
        lake_bucket="nse-lake",
        dry_run=True,
        psql_runner=lambda db, sql: executed.append((db, sql)),
    )
    assert dry.dry_run is True
    assert dry.restored is False
    assert dry.key == key
    assert executed == []

    applied = restore_ctl_from_s3(
        "postgresql://nse:nse@localhost:5432/nse",
        s3,
        lake_bucket="nse-lake",
        dry_run=False,
        psql_runner=lambda db, sql: executed.append((db, sql)),
    )
    assert applied.restored is True
    assert executed == [("postgresql://nse:nse@localhost:5432/nse", sql_text)]


def test_cli_parses_and_dispatches_rebuild_serve_and_restore_ctl(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parser = build_parser()
    rebuild_args = parser.parse_args(["rebuild", "serve", "--days", "15", "--dry-run", "--json"])
    assert rebuild_args.days == 15
    assert rebuild_args.dry_run is True
    assert rebuild_args.as_json is True

    restore_args = parser.parse_args(
        ["restore", "ctl", "--key", "ctl-dumps/a.sql.gz", "--dry-run", "--json"]
    )
    assert restore_args.key == "ctl-dumps/a.sql.gz"
    assert restore_args.dry_run is True
    assert restore_args.as_json is True

    monkeypatch.setattr(
        "nse.admin.cli.run_rebuild_serve",
        lambda **_kw: ServeRebuildResult(
            cutoff_day=date(2026, 10, 31),
            silver_articles_scanned=5,
            deduplicated_articles=4,
            skipped_blocked=1,
            partitions_ensured=("articles_w2026_11_23",),
            rows_rebuilt=0,
            rows_with_body_fts=3,
            dry_run=True,
        ),
    )
    assert admin_main(["rebuild", "serve", "--dry-run", "--json"]) == 0
    rebuild_json = json.loads(capsys.readouterr().out)
    assert rebuild_json["skipped_blocked"] == 1
    assert rebuild_json["dry_run"] is True

    monkeypatch.setattr(
        "nse.admin.cli.run_restore_ctl",
        lambda **_kw: CtlRestoreResult(
            bucket="nse-lake",
            key="ctl-dumps/dt=2026-11-30/ctl-20261130T030500Z.sql.gz",
            compressed_bytes=120,
            uncompressed_bytes=450,
            restored=False,
            dry_run=True,
        ),
    )
    assert admin_main(["restore", "ctl", "--dry-run", "--json"]) == 0
    restore_json = json.loads(capsys.readouterr().out)
    assert restore_json["bucket"] == "nse-lake"
    assert restore_json["dry_run"] is True
