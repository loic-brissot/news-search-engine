"""Unit tests for daily lake maintenance, Athena VACUUM, ctl dump, and Terraform (TASK-34)."""

from __future__ import annotations

import gzip
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest

from nse.config import Settings
from nse.lake.maintenance import (
    DEFAULT_RETENTION_DAYS,
    build_athena_vacuum_query,
    build_ctl_dump_key,
    dump_ctl_schema_to_s3,
    is_daily_maintenance_due,
    retention_days_map,
    run_athena_vacuum,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA_DEV_DIR = REPO_ROOT / "infra" / "envs" / "dev"


class _FakeAthenaClient:
    def __init__(self, states: list[tuple[str, str | None]]) -> None:
        self._states = list(states)
        self.started: list[dict[str, Any]] = []
        self.polled: list[str] = []
        self._idx = 0

    def start_query_execution(
        self,
        *,
        QueryString: str,
        QueryExecutionContext: dict[str, str],
        WorkGroup: str,
    ) -> dict[str, Any]:
        self.started.append(
            {
                "QueryString": QueryString,
                "QueryExecutionContext": QueryExecutionContext,
                "WorkGroup": WorkGroup,
            }
        )
        return {"QueryExecutionId": "exec-12345"}

    def get_query_execution(self, *, QueryExecutionId: str) -> dict[str, Any]:
        self.polled.append(QueryExecutionId)
        state, reason = self._states[min(self._idx, len(self._states) - 1)]
        self._idx += 1
        status: dict[str, Any] = {"State": state}
        if reason is not None:
            status["StateChangeReason"] = reason
        return {"QueryExecution": {"Status": status}}


class _FakeS3Client:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str = "",
        ContentEncoding: str = "",
    ) -> dict[str, Any]:
        self.puts.append(
            {
                "Bucket": Bucket,
                "Key": Key,
                "Body": Body,
                "ContentType": ContentType,
                "ContentEncoding": ContentEncoding,
            }
        )
        return {"ETag": '"fake-etag"'}


def test_retention_days_map_defaults_match_architecture_spec() -> None:
    defaults = retention_days_map()
    assert defaults == {
        "articles": 90,
        "url_aliases": 90,
        "article_bodies": 30,
        "fetch_log": 30,
        "rejections": 30,
    }
    assert defaults == DEFAULT_RETENTION_DAYS


def test_retention_days_map_respects_settings_overrides() -> None:
    cfg = Settings(
        lake_articles_retention_days=120,
        lake_aliases_retention_days=100,
        lake_bodies_retention_days=45,
        lake_fetch_log_retention_days=14,
        lake_rejections_retention_days=21,
    )
    assert retention_days_map(cfg) == {
        "articles": 120,
        "url_aliases": 100,
        "article_bodies": 45,
        "fetch_log": 14,
        "rejections": 21,
    }


def test_daily_maintenance_schedule_0305_utc_trigger_logic() -> None:
    today = date(2026, 11, 30)
    # Before 03:05 UTC -> not due
    assert not is_daily_maintenance_due(datetime(2026, 11, 30, 3, 4, tzinfo=UTC), None)
    assert not is_daily_maintenance_due(
        datetime(2026, 11, 30, 2, 59, tzinfo=UTC), date(2026, 11, 29)
    )
    # At or after 03:05 UTC -> due if not yet run today
    assert is_daily_maintenance_due(datetime(2026, 11, 30, 3, 5, tzinfo=UTC), None)
    assert is_daily_maintenance_due(datetime(2026, 11, 30, 3, 5, tzinfo=UTC), date(2026, 11, 29))
    assert is_daily_maintenance_due(datetime(2026, 11, 30, 14, 0, tzinfo=UTC), date(2026, 11, 29))
    # Already ran today -> not due
    assert not is_daily_maintenance_due(datetime(2026, 11, 30, 3, 6, tzinfo=UTC), today)
    assert not is_daily_maintenance_due(datetime(2026, 11, 30, 23, 59, tzinfo=UTC), today)


def test_athena_vacuum_query_builder_and_polling_success() -> None:
    assert build_athena_vacuum_query("silver", "articles") == "VACUUM silver.articles"

    client = _FakeAthenaClient([("QUEUED", None), ("RUNNING", None), ("SUCCEEDED", None)])
    result = run_athena_vacuum(
        client,
        namespace="silver",
        table_name="articles",
        workgroup="nse",
        snapshots_before=7,
        poll_interval_seconds=0.0,
        sleep_fn=lambda _s: None,
    )

    assert result.mode == "athena"
    assert result.table_name == "articles"
    assert result.athena_query_execution_id == "exec-12345"
    assert client.started == [
        {
            "QueryString": "VACUUM silver.articles",
            "QueryExecutionContext": {"Database": "silver"},
            "WorkGroup": "nse",
        }
    ]
    assert len(client.polled) == 3


def test_athena_vacuum_raises_on_failed_or_cancelled() -> None:
    client = _FakeAthenaClient([("RUNNING", None), ("FAILED", "GENERIC_INTERNAL_ERROR")])
    with pytest.raises(RuntimeError, match=r"Athena VACUUM failed.*GENERIC_INTERNAL_ERROR"):
        run_athena_vacuum(
            client,
            namespace="silver",
            table_name="article_bodies",
            workgroup="nse",
            poll_interval_seconds=0.0,
            sleep_fn=lambda _s: None,
        )


def test_ctl_dump_key_builder_and_gzip_upload() -> None:
    now = datetime(2026, 11, 30, 3, 5, 12, tzinfo=UTC)
    assert build_ctl_dump_key(now) == "ctl-dumps/dt=2026-11-30/ctl-20261130T030512Z.sql.gz"

    s3 = _FakeS3Client()
    sample_sql = b"CREATE SCHEMA ctl;\nCREATE TABLE ctl.api_keys (id text);\n"
    res = dump_ctl_schema_to_s3(
        "postgresql://nse:nse@localhost:5432/nse",
        s3,
        lake_bucket="nse-lake-test",
        now=now,
        dump_runner=lambda _url: sample_sql,
    )

    assert res.bucket == "nse-lake-test"
    assert res.key == "ctl-dumps/dt=2026-11-30/ctl-20261130T030512Z.sql.gz"
    assert res.uncompressed_bytes == len(sample_sql)
    assert len(s3.puts) == 1
    put = s3.puts[0]
    assert put["ContentType"] == "application/gzip"
    assert put["ContentEncoding"] == "gzip"
    assert gzip.decompress(put["Body"]) == sample_sql


def test_terraform_athena_workgroup_lifecycle_and_iam_wiring() -> None:
    glue_tf = (INFRA_DEV_DIR / "glue.tf").read_text(encoding="utf-8")
    storage_tf = (INFRA_DEV_DIR / "storage.tf").read_text(encoding="utf-8")
    iam_tf = (INFRA_DEV_DIR / "iam.tf").read_text(encoding="utf-8")
    outputs_tf = (INFRA_DEV_DIR / "outputs.tf").read_text(encoding="utf-8")

    assert 'resource "aws_athena_workgroup" "nse"' in glue_tf
    assert 'encryption_option = "SSE_S3"' in glue_tf
    assert "enforce_workgroup_configuration    = true" in glue_tf
    assert "publish_cloudwatch_metrics_enabled = false" in glue_tf
    expected_loc = 'output_location = "s3://${aws_s3_bucket.this["lake"].bucket}/athena-results/"'
    assert expected_loc in glue_tf

    assert 'id     = "expire-ctl-dumps"' in storage_tf
    assert 'prefix = "ctl-dumps/"' in storage_tf
    assert 'id     = "expire-athena-results"' in storage_tf
    assert 'prefix = "athena-results/"' in storage_tf

    assert "aws_athena_workgroup.nse.arn" in iam_tf
    assert 'output "athena_workgroup_name"' in outputs_tf
