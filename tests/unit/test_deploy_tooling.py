"""Offline unit tests for deploy, tunnel, smoke, cost, admin, destroy, and Glue catalog."""

from __future__ import annotations

import importlib.util
import json
import re
import subprocess
import sys
from datetime import date
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import pytest
import yaml
from botocore.exceptions import ClientError
from pyiceberg.catalog.glue import GlueCatalog
from pyiceberg.exceptions import NoSuchNamespaceError

from nse.config import Settings
from nse.lake.catalog import build_catalog_properties, ensure_namespace, load_iceberg_catalog

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
COMPOSE_PATH = REPO_ROOT / "deploy" / "compose.yaml"


def _load_script(name: str) -> ModuleType:
    script_path = SCRIPTS_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


deploy_mod = _load_script("deploy")
smoke_mod = _load_script("smoke")
cost_mod = _load_script("cost")
tf_destroy_mod = _load_script("tf_destroy")
tunnel_mod = _load_script("tunnel")
ui_creds_mod = _load_script("ui_credentials")
rotate_ui_creds_mod = _load_script("rotate_ui_credentials")
admin_remote_mod = _load_script("admin_remote")
backfill_remote_mod = _load_script("backfill_remote")


def _parse_mem_mib(raw: str) -> int:
    match = re.fullmatch(r"(\d+)\s*([mMgG])", raw.strip())
    assert match is not None, f"Unexpected memory limit format: {raw!r}"
    val = int(match.group(1))
    return val * 1024 if match.group(2).lower() == "g" else val


def _client_error(code: str, operation: str = "TestOp") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


# ---------------------------------------------------------------------------
# deploy/compose.yaml validation
# ---------------------------------------------------------------------------


def test_compose_yaml_structure_limits_logging_and_aws_env() -> None:
    raw = COMPOSE_PATH.read_text(encoding="utf-8")
    data = yaml.safe_load(raw)
    services = data["services"]

    expected = {
        "postgres",
        "migrate",
        "feed-poller",
        "article-fetcher",
        "processor",
        "indexer",
        "lake-committer",
        "api",
        "backfill",
    }
    assert set(services.keys()) == expected

    daemon_mem_mib = 0
    for svc_name, svc in services.items():
        # Restart policy
        if svc_name in ("migrate", "backfill"):
            assert svc["restart"] == "no"
        else:
            assert svc["restart"] == "unless-stopped"

        # CPU and memory limits
        limits = svc["deploy"]["resources"]["limits"]
        assert float(limits["cpus"]) > 0
        mem_mib = _parse_mem_mib(str(limits["memory"]))
        assert mem_mib > 0
        if svc_name not in ("migrate", "backfill"):
            daemon_mem_mib += mem_mib

        # CloudWatch awslogs driver
        logging_cfg = svc["logging"]
        assert logging_cfg["driver"] == "awslogs"
        assert logging_cfg["options"] == {
            "awslogs-region": "eu-west-1",
            "awslogs-group": f"/nse/{svc_name}",
            "awslogs-stream": svc_name,
        }

        env = svc.get("environment", {})
        assert "NSE_AWS_ENDPOINT_URL" not in env

        if svc_name != "postgres":
            assert svc["image"] == "${NSE_IMAGE:?NSE_IMAGE is required}"
            assert env["NSE_ICEBERG_CATALOG_TYPE"] == "glue"
            assert env["NSE_ICEBERG_WAREHOUSE"] == "s3://${NSE_LAKE_BUCKET}/"
            assert env["NSE_ICEBERG_NAMESPACE"] == "${NSE_GLUE_DATABASE:-silver}"
            assert env["NSE_AWS_REGION"] == "${NSE_AWS_REGION:-eu-west-1}"
            for required_key in (
                "NSE_DATABASE_URL",
                "NSE_BRONZE_BUCKET",
                "NSE_STAGING_BUCKET",
                "NSE_QUARANTINE_BUCKET",
                "NSE_LAKE_BUCKET",
                "NSE_QUEUE_PROCESS",
                "NSE_QUEUE_ARTICLE_FETCH",
                "NSE_QUEUE_INDEX_LIVE",
                "NSE_QUEUE_INDEX_BACKFILL",
                "NSE_METRICS_ENABLED",
            ):
                assert required_key in env
            assert env["NSE_METRICS_ENABLED"] == "${NSE_METRICS_ENABLED:-true}"

    # Total continuously running memory fits cleanly on a 4 GB t4g.medium
    assert daemon_mem_mib <= 4096
    # Regression guard: lake-committer needs >= 512 MiB for PyIceberg + PyArrow CoW commits
    lake_mem = str(services["lake-committer"]["deploy"]["resources"]["limits"]["memory"])
    assert _parse_mem_mib(lake_mem) >= 512

    # Postgres specifics
    pg = services["postgres"]
    assert "/opt/nse/data/postgres:/var/lib/postgresql/data" in pg["volumes"]
    assert "shared_buffers=512MB" in pg["command"]
    assert "healthcheck" in pg

    # API specifics: port 8000 exposed for CloudFront (SG-restricted) + healthcheck on /healthz
    api = services["api"]
    assert api["ports"] == ["8000:8000"]
    assert "/healthz" in " ".join(api["healthcheck"]["test"])
    assert "X-Origin-Verify" in " ".join(api["healthcheck"]["test"])


# ---------------------------------------------------------------------------
# Glue catalog & Settings fixes
# ---------------------------------------------------------------------------


def test_settings_glue_mode_defaults_endpoint_url_to_none(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NSE_AWS_ENDPOINT_URL", raising=False)
    monkeypatch.setenv("NSE_ICEBERG_CATALOG_TYPE", "glue")
    monkeypatch.setenv("NSE_ICEBERG_WAREHOUSE", "s3://nse-lake-123/silver")
    monkeypatch.setenv("NSE_AWS_REGION", "eu-west-1")

    cfg = Settings()
    assert cfg.aws_endpoint_url is None

    props = build_catalog_properties(cfg)
    assert props == {
        "type": "glue",
        "glue.region": "eu-west-1",
        "client.region": "eu-west-1",
        "warehouse": "s3://nse-lake-123/silver",
        "s3.region": "eu-west-1",
    }

    # Verify PyIceberg GlueCatalog honors eu-west-1 even if AWS_DEFAULT_REGION differs.
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    catalog = load_iceberg_catalog(cfg)
    assert isinstance(catalog, GlueCatalog)
    assert catalog.glue.meta.region_name == "eu-west-1"


def test_ensure_namespace_checks_existing_before_creating() -> None:
    catalog_existing = MagicMock()
    catalog_existing.load_namespace_properties.return_value = {"location": "s3://lake/silver/"}
    ensure_namespace(catalog_existing, "silver")
    catalog_existing.load_namespace_properties.assert_called_once_with("silver")
    catalog_existing.create_namespace_if_not_exists.assert_not_called()

    catalog_missing = MagicMock()
    catalog_missing.load_namespace_properties.side_effect = NoSuchNamespaceError("missing")
    ensure_namespace(catalog_missing, "silver")
    catalog_missing.create_namespace_if_not_exists.assert_called_once_with("silver")


# ---------------------------------------------------------------------------
# scripts/deploy.py
# ---------------------------------------------------------------------------


def test_deploy_image_plan_default_and_immutable_tag_skip() -> None:
    ecr = MagicMock()
    repo_url = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/news-search-engine"

    # Case 1: Fresh commit and fresh version -> push both sha- and v- tags
    ecr.describe_images.side_effect = _client_error("ImageNotFoundException", "DescribeImages")
    plan1 = deploy_mod.resolve_deploy_image_plan(
        ecr,
        repository_name="news-search-engine",
        repository_url=repo_url,
        requested_version=None,
        git_sha="abc1234",
        app_version="0.0.0",
    )
    assert plan1.should_build is True
    assert plan1.tags_to_push == ("sha-abc1234", "v0.0.0")
    assert plan1.image_uri == f"{repo_url}:sha-abc1234"
    assert plan1.expected_healthz_version == "0.0.0"

    # Case 2: New commit, but v0.0.0 already exists in immutable ECR -> push only sha-abc9999
    def describe_v0_exists(**kwargs: Any) -> dict[str, Any]:
        tag = kwargs["imageIds"][0]["imageTag"]
        if tag == "v0.0.0":
            return {"imageDetails": [{"imageTags": ["v0.0.0"]}]}
        raise _client_error("ImageNotFoundException", "DescribeImages")

    ecr.describe_images.side_effect = describe_v0_exists
    plan2 = deploy_mod.resolve_deploy_image_plan(
        ecr,
        repository_name="news-search-engine",
        repository_url=repo_url,
        requested_version=None,
        git_sha="abc9999",
        app_version="0.0.0",
    )
    assert plan2.should_build is True
    assert plan2.tags_to_push == ("sha-abc9999",)
    assert plan2.image_uri == f"{repo_url}:sha-abc9999"

    # Case 3: Re-deploy of existing sha-abc1234 -> skip Docker build completely
    ecr.describe_images.side_effect = None
    ecr.describe_images.return_value = {"imageDetails": [{"imageTags": ["sha-abc1234"]}]}
    plan3 = deploy_mod.resolve_deploy_image_plan(
        ecr,
        repository_name="news-search-engine",
        repository_url=repo_url,
        requested_version=None,
        git_sha="abc1234",
        app_version="0.0.0",
    )
    assert plan3.should_build is False
    assert plan3.tags_to_push == ()
    assert plan3.image_uri == f"{repo_url}:sha-abc1234"


def test_deploy_image_plan_rollback_and_explicit_version() -> None:
    ecr = MagicMock()
    repo_url = "123456789012.dkr.ecr.eu-west-1.amazonaws.com/news-search-engine"

    # Rollback to existing tag v0.0.0 -> instant reuse, no rebuild
    ecr.describe_images.return_value = {"imageDetails": [{"imageTags": ["v0.0.0"]}]}
    rollback_plan = deploy_mod.resolve_deploy_image_plan(
        ecr,
        repository_name="news-search-engine",
        repository_url=repo_url,
        requested_version="v0.0.0",
        git_sha="deadbeef",
        app_version="1.0.0",
    )
    assert rollback_plan.should_build is False
    assert rollback_plan.tags_to_push == ()
    assert rollback_plan.image_uri == f"{repo_url}:v0.0.0"
    assert rollback_plan.expected_healthz_version == "0.0.0"

    # New release tag v1.0.0 not in ECR yet -> build and push sha- + v1.0.0
    ecr.describe_images.side_effect = _client_error("ImageNotFoundException", "DescribeImages")
    release_plan = deploy_mod.resolve_deploy_image_plan(
        ecr,
        repository_name="news-search-engine",
        repository_url=repo_url,
        requested_version="v1.0.0",
        git_sha="feedface",
        app_version="1.0.0",
    )
    assert release_plan.should_build is True
    assert release_plan.tags_to_push == ("sha-feedface", "v1.0.0")
    assert release_plan.image_uri == f"{repo_url}:v1.0.0"
    assert release_plan.expected_healthz_version == "1.0.0"


def test_build_remote_deploy_commands_sequence_and_secret_hygiene() -> None:
    cmds = deploy_mod.build_remote_deploy_commands(
        compose_b64="ZmFrZS1jb21wb3Nl",
        image_uri="123456789012.dkr.ecr.eu-west-1.amazonaws.com/news-search-engine:v0.0.0",
        tf_outputs={
            "ssm_postgres_password_parameter": "/nse/postgres_password",
            "ssm_ui_username_parameter": "/nse/ui_basic_auth_username",
            "ssm_ui_password_parameter": "/nse/ui_basic_auth_password",
            "ssm_origin_verify_secret_parameter": "/nse/origin_verify_secret",
            "bronze_bucket_name": "nse-bronze-123-eu-west-1",
            "staging_bucket_name": "nse-staging-123-eu-west-1",
            "quarantine_bucket_name": "nse-quarantine-123-eu-west-1",
            "lake_bucket_name": "nse-lake-123-eu-west-1",
            "glue_database_name": "silver",
        },
    )
    script = "\n".join(cmds)
    assert "set +x" in script
    assert "chmod 600 /opt/nse/.env.tmp" in script
    assert "/nse/origin_verify_secret" in script
    assert "NSE_ORIGIN_VERIFY_SECRET=${ORIGIN_VERIFY_SECRET}" in script
    assert "unset PG_PASS UI_USER UI_PASS ORIGIN_VERIFY_SECRET" in script
    assert "docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env pull" in script
    assert "up -d postgres" in script
    assert "run --rm migrate" in script
    assert "up -d --remove-orphans" in script
    assert script.index("up -d postgres") < script.index("run --rm migrate")
    assert script.index("run --rm migrate") < script.index("up -d --remove-orphans")


def test_run_deploy_fails_if_smoke_fails(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    compose_file = tmp_path / "compose.yaml"
    compose_file.write_text("services: {}\n", encoding="utf-8")

    monkeypatch.setattr(deploy_mod, "ensure_aws_profile", lambda: "news-search-engine-mfa")
    monkeypatch.setattr(deploy_mod, "get_caller_account_id", lambda _s: "123456789012")
    monkeypatch.setattr(
        deploy_mod,
        "run_terraform_apply",
        lambda *_a, **_kw: {
            "ecr_repository_name": "news-search-engine",
            "ecr_repository_url": "123456789012.dkr.ecr.eu-west-1.amazonaws.com/news-search-engine",
            "node_instance_id": "i-0abc123",
            "ssm_postgres_password_parameter": "/nse/postgres_password",
            "ssm_ui_username_parameter": "/nse/ui_basic_auth_username",
            "ssm_ui_password_parameter": "/nse/ui_basic_auth_password",
            "bronze_bucket_name": "nse-bronze-123-eu-west-1",
            "staging_bucket_name": "nse-staging-123-eu-west-1",
            "quarantine_bucket_name": "nse-quarantine-123-eu-west-1",
            "lake_bucket_name": "nse-lake-123-eu-west-1",
            "glue_database_name": "silver",
        },
    )
    monkeypatch.setattr(deploy_mod, "get_git_short_sha", lambda: "abc1234")
    monkeypatch.setattr(deploy_mod, "read_project_version", lambda: "0.0.0")
    monkeypatch.setattr(
        deploy_mod,
        "resolve_deploy_image_plan",
        lambda *_a, **_kw: deploy_mod.ImageBuildPlan(
            image_uri="123.dkr.ecr.eu-west-1.amazonaws.com/news-search-engine:v0.0.0",
            target_tag="v0.0.0",
            tags_to_push=(),
            should_build=False,
            expected_healthz_version="0.0.0",
        ),
    )
    monkeypatch.setattr(deploy_mod, "wait_for_ssm_online", lambda *_a, **_kw: None)
    monkeypatch.setattr(deploy_mod, "wait_for_node_bootstrap", lambda *_a, **_kw: None)
    monkeypatch.setattr(deploy_mod, "run_ssm_shell_command", lambda *_a, **_kw: ("ok", ""))
    monkeypatch.setattr(deploy_mod.boto3, "Session", lambda **_kw: MagicMock())

    def fake_subprocess_run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        if "smoke.py" in " ".join(cmd):
            return subprocess.CompletedProcess(args=cmd, returncode=1)
        return subprocess.CompletedProcess(args=cmd, returncode=0)

    monkeypatch.setattr(deploy_mod.subprocess, "run", fake_subprocess_run)

    rc = deploy_mod.run_deploy(
        requested_version="v0.0.0",
        env_dir=tmp_path,
        compose_path=compose_file,
    )
    assert rc == 1


# ---------------------------------------------------------------------------
# scripts/smoke.py
# ---------------------------------------------------------------------------


def _healthy_probe() -> dict[str, Any]:
    ps_rows = [
        {"Service": "postgres", "State": "running", "Health": "healthy"},
        {"Service": "feed-poller", "State": "running", "Health": ""},
        {"Service": "article-fetcher", "State": "running", "Health": ""},
        {"Service": "processor", "State": "running", "Health": ""},
        {"Service": "indexer", "State": "running", "Health": ""},
        {"Service": "lake-committer", "State": "running", "Health": ""},
        {"Service": "api", "State": "running", "Health": "healthy"},
    ]
    return {
        "compose_ps_returncode": 0,
        "compose_ps_stderr": "",
        "compose_ps_raw": "\n".join(json.dumps(r) for r in ps_rows),
        "healthz_status": 200,
        "healthz_payload": {"status": "ok", "version": "0.0.0"},
        "healthz_error": None,
        "search_status": 200,
        "search_payload": {"results": [{"id": "a1"}]},
        "search_error": None,
        "stats_status": 200,
        "stats_payload": {
            "freshness": {
                "sample_size": 12,
                "discovery_lag_p95_seconds": 420.0,
                "pipeline_lag_p95_seconds": 85.0,
            }
        },
        "stats_error": None,
        "ui_unauth_status": 401,
        "ui_status": 200,
        "ui_has_form": True,
        "ui_error": None,
    }


def _mock_sqs_client(dlq_counts: dict[str, tuple[int, int]] | None = None) -> MagicMock:
    counts = dlq_counts or {}
    sqs = MagicMock()
    sqs.get_queue_url.side_effect = lambda QueueName: {
        "QueueUrl": f"https://sqs.eu-west-1.amazonaws.com/123/{QueueName}"
    }

    def get_attrs(QueueUrl: str, **_kw: Any) -> dict[str, Any]:
        qname = QueueUrl.rsplit("/", 1)[-1]
        vis, invis = counts.get(qname, (0, 0))
        return {
            "Attributes": {
                "ApproximateNumberOfMessages": str(vis),
                "ApproximateNumberOfMessagesNotVisible": str(invis),
            }
        }

    sqs.get_queue_attributes.side_effect = get_attrs
    return sqs


def _mock_cloudwatch_client(queue_ages: dict[str, list[float]] | None = None) -> MagicMock:
    ages = queue_ages or {}
    cw = MagicMock()

    def get_stats(**kwargs: Any) -> dict[str, Any]:
        dims = kwargs.get("Dimensions", [])
        qname = next((d["Value"] for d in dims if d["Name"] == "QueueName"), "")
        vals = ages.get(qname, [])
        return {"Datapoints": [{"Maximum": v} for v in vals]}

    cw.get_metric_statistics.side_effect = get_stats
    return cw


def test_smoke_passes_when_all_healthy_and_dlqs_empty() -> None:
    passed, info, errors = smoke_mod.evaluate_probe_and_dlqs(
        _healthy_probe(),
        _mock_sqs_client(),
        cloudwatch_client=_mock_cloudwatch_client({"nse-process": [12.0]}),
        expected_version="0.0.0",
        require_results=True,
    )
    assert passed is True
    assert errors == []
    assert len(info) == 7
    assert any("pipeline_lag_p95_seconds=85.0s" in line for line in info)
    assert any("UI / behind Basic auth" in line for line in info)
    assert any("nse-process=12s" in line and "nse-index-live=0s" in line for line in info)


def test_smoke_fails_on_stale_stats_or_old_live_queue_message() -> None:
    # Freshness SLO breach: pipeline_lag_p95_seconds > 900s when sample_size > 0
    stale_stats_probe = _healthy_probe()
    stale_stats_probe["stats_payload"] = {
        "freshness": {
            "sample_size": 5,
            "discovery_lag_p95_seconds": 1200.0,
            "pipeline_lag_p95_seconds": 950.5,
        }
    }
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(
        stale_stats_probe,
        _mock_sqs_client(),
        cloudwatch_client=_mock_cloudwatch_client(),
    )
    assert passed is False
    assert any("freshness SLO breached" in e and "950.5s" in e for e in errors)

    # /v1/stats non-200
    bad_stats_probe = _healthy_probe()
    bad_stats_probe["stats_status"] = 500
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(
        bad_stats_probe,
        _mock_sqs_client(),
        cloudwatch_client=_mock_cloudwatch_client(),
    )
    assert passed is False
    assert any("/v1/stats" in e and "500" in e for e in errors)

    # Oldest live queue message > 900s
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(
        _healthy_probe(),
        _mock_sqs_client(),
        cloudwatch_client=_mock_cloudwatch_client({"nse-article-fetch": [120.0, 901.0]}),
    )
    assert passed is False
    assert any("nse-article-fetch" in e and "901.0s" in e for e in errors)


def test_smoke_fails_on_unhealthy_container_dlq_healthz_or_search_auth() -> None:
    # Unhealthy container
    bad_container_probe = _healthy_probe()
    bad_container_probe["compose_ps_raw"] = json.dumps(
        [
            {"Service": "postgres", "State": "running", "Health": "unhealthy"},
            {"Service": "feed-poller", "State": "running", "Health": ""},
            {"Service": "article-fetcher", "State": "running", "Health": ""},
            {"Service": "processor", "State": "exited", "Health": ""},
            {"Service": "indexer", "State": "running", "Health": ""},
            {"Service": "lake-committer", "State": "running", "Health": ""},
            {"Service": "api", "State": "running", "Health": "healthy"},
        ]
    )
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(
        bad_container_probe,
        _mock_sqs_client(),
    )
    assert passed is False
    assert any("postgres" in e and "unhealthy" in e for e in errors)
    assert any("processor" in e and "exited" in e for e in errors)

    # Non-zero DLQ messages
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(
        _healthy_probe(),
        _mock_sqs_client({"nse-process-dlq": (2, 0), "nse-index-live-dlq": (0, 1)}),
    )
    assert passed is False
    assert any("nse-process-dlq" in e for e in errors)
    assert any("nse-index-live-dlq" in e for e in errors)

    # /healthz failure
    bad_healthz = _healthy_probe()
    bad_healthz["healthz_status"] = 503
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(bad_healthz, _mock_sqs_client())
    assert passed is False
    assert any("/healthz" in e for e in errors)

    # /v1/search auth failure
    bad_search = _healthy_probe()
    bad_search["search_status"] = 401
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(bad_search, _mock_sqs_client())
    assert passed is False
    assert any("/v1/search" in e and "401" in e for e in errors)

    # UI Basic auth missing (unauthenticated 200) or failing (authenticated 401)
    open_ui = _healthy_probe()
    open_ui["ui_unauth_status"] = 200
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(open_ui, _mock_sqs_client())
    assert passed is False
    assert any("UI / unauthenticated request returned HTTP 200" in e for e in errors)

    bad_ui_auth = _healthy_probe()
    bad_ui_auth["ui_status"] = 401
    passed, _info, errors = smoke_mod.evaluate_probe_and_dlqs(bad_ui_auth, _mock_sqs_client())
    assert passed is False
    assert any("Authenticated UI / returned HTTP 401" in e for e in errors)


# ---------------------------------------------------------------------------
# scripts/cost.py
# ---------------------------------------------------------------------------


def test_cost_aggregation_and_weekly_ceiling_formatting() -> None:
    ce = MagicMock()
    ce.get_cost_and_usage.return_value = {
        "ResultsByTime": [
            {
                "Groups": [
                    {
                        "Keys": ["Amazon Elastic Compute Cloud - Compute"],
                        "Metrics": {"UnblendedCost": {"Amount": "2.10"}},
                    },
                    {
                        "Keys": ["Amazon Simple Storage Service"],
                        "Metrics": {"UnblendedCost": {"Amount": "0.40"}},
                    },
                ]
            },
            {
                "Groups": [
                    {
                        "Keys": ["Amazon Elastic Compute Cloud - Compute"],
                        "Metrics": {"UnblendedCost": {"Amount": "2.00"}},
                    },
                    {
                        "Keys": ["AmazonCloudWatch"],
                        "Metrics": {"UnblendedCost": {"Amount": "0.50"}},
                    },
                ]
            },
        ]
    }
    # Wednesday (day 3/7): total $5.00 -> projected $11.67 <= $20.00
    summary = cost_mod.query_week_to_date_cost(ce, today=date(2026, 12, 2))
    assert summary.used_tag_filter is True
    assert summary.elapsed_days == 3
    assert summary.total_wtd_usd == pytest.approx(5.00)
    assert summary.projected_7d_usd == pytest.approx((5.0 / 3.0) * 7.0)
    report = cost_mod.format_cost_report(summary)
    assert "$20.00/week ceiling" in report
    assert "WITHIN BUDGET" in report


def test_cost_falls_back_gracefully_when_tag_not_activated() -> None:
    ce = MagicMock()
    ce.get_cost_and_usage.side_effect = [
        {"ResultsByTime": [{"Groups": []}]},  # tagged query returns $0
        {
            "ResultsByTime": [
                {
                    "Groups": [
                        {
                            "Keys": ["Amazon Elastic Compute Cloud - Compute"],
                            "Metrics": {"UnblendedCost": {"Amount": "9.00"}},
                        }
                    ]
                }
            ]
        },
    ]
    # Monday (day 1/7): $9.00/day -> projected $63.00 -> OVER BUDGET
    summary = cost_mod.query_week_to_date_cost(ce, today=date(2026, 11, 30))
    assert summary.used_tag_filter is False
    assert summary.fallback_notice is not None
    assert "not be activated" in summary.fallback_notice
    report = cost_mod.format_cost_report(summary)
    assert "OVER BUDGET" in report


# ---------------------------------------------------------------------------
# scripts/tf_destroy.py
# ---------------------------------------------------------------------------


def test_tf_destroy_never_touches_state_bucket(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    assert tf_destroy_mod.is_protected_state_bucket("nse-tfstate-123456789012-eu-west-1") is True
    assert tf_destroy_mod.is_protected_state_bucket("nse-bronze-123456789012-eu-west-1") is False

    s3_client = MagicMock()
    with pytest.raises(ValueError, match="Refusing to empty"):
        tf_destroy_mod.empty_project_bucket(s3_client, "nse-tfstate-123456789012-eu-west-1")
    s3_client.get_paginator.assert_not_called()

    # Full run_tf_destroy preserves state bucket and only empties project data buckets
    env_dir = tmp_path / "env"
    env_dir.mkdir()
    (env_dir / "terraform.tfvars").write_text('alert_email = "a@b.com"\n', encoding="utf-8")

    paginator = MagicMock()
    paginator.paginate.return_value = [
        {"Versions": [{"Key": "k1", "VersionId": "v1"}], "DeleteMarkers": []}
    ]
    s3_client.get_paginator.return_value = paginator

    mock_session = MagicMock()
    mock_sts = MagicMock()
    mock_sts.get_caller_identity.return_value = {"Account": "123456789012"}
    mock_session.client.side_effect = lambda svc, **_kw: mock_sts if svc == "sts" else s3_client

    monkeypatch.setattr(tf_destroy_mod, "ensure_aws_profile", lambda: "news-search-engine-mfa")
    monkeypatch.setattr(
        tf_destroy_mod.subprocess,
        "run",
        lambda cmd, **_kw: subprocess.CompletedProcess(args=cmd, returncode=0),
    )
    recorded_cmds: list[list[str]] = []

    def fake_run_cmd(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        recorded_cmds.append(cmd)
        return subprocess.CompletedProcess(args=cmd, returncode=0)

    monkeypatch.setattr(tf_destroy_mod, "_run_cmd", fake_run_cmd)

    rc = tf_destroy_mod.run_tf_destroy(env_dir, session=mock_session)
    assert rc == 0

    emptied_buckets = [c.kwargs["Bucket"] for c in s3_client.delete_objects.call_args_list]
    assert all(not b.startswith("nse-tfstate-") for b in emptied_buckets)
    assert set(emptied_buckets) == {
        "nse-bronze-123456789012-eu-west-1",
        "nse-staging-123456789012-eu-west-1",
        "nse-quarantine-123456789012-eu-west-1",
        "nse-lake-123456789012-eu-west-1",
    }
    assert any(
        "destroy" in cmd and "-var=bucket_force_destroy=true" in cmd for cmd in recorded_cmds
    )


# ---------------------------------------------------------------------------
# scripts/tunnel.py, scripts/ui_credentials.py, scripts/admin_remote.py
# ---------------------------------------------------------------------------


def test_tunnel_checks_plugin_and_builds_port_forward_cmd(monkeypatch: pytest.MonkeyPatch) -> None:
    cmd = tunnel_mod.build_port_forward_command("i-0abc123")
    assert "AWS-StartPortForwardingSession" in cmd
    assert "i-0abc123" in cmd
    assert '"portNumber":["8000"]' in " ".join(cmd)

    monkeypatch.setattr(
        tunnel_mod.subprocess,
        "run",
        lambda args, **_kw: subprocess.CompletedProcess(args=args, returncode=0),
    )
    monkeypatch.setattr(tunnel_mod.shutil, "which", lambda _name: None)
    assert tunnel_mod.run_tunnel(instance_id="i-0abc123") == 1


def test_ui_credentials_and_admin_remote_helpers(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ssm = MagicMock()
    ssm.get_parameter.side_effect = [
        {"Parameter": {"Value": "nse"}},
        {"Parameter": {"Value": "secret-pass"}},
    ]
    user, pw = ui_creds_mod.fetch_ui_credentials(ssm)
    assert (user, pw) == ("nse", "secret-pass")

    # Full run_ui_credentials prints credentials from SSM
    monkeypatch.setattr(
        ui_creds_mod.subprocess,
        "run",
        lambda *_args, **_kw: subprocess.CompletedProcess(args=[], returncode=0),
    )
    monkeypatch.setattr(ui_creds_mod, "ensure_aws_profile", lambda: "news-search-engine-mfa")
    mock_session = MagicMock()
    mock_ssm = MagicMock()
    mock_ssm.get_parameter.side_effect = [
        {"Parameter": {"Value": "nse"}},
        {"Parameter": {"Value": "ssm-pass-123"}},
    ]
    mock_session.client.return_value = mock_ssm
    monkeypatch.setattr(ui_creds_mod.boto3, "Session", lambda **_kw: mock_session)
    assert ui_creds_mod.run_ui_credentials() == 0
    out = capsys.readouterr().out
    assert "UI Basic Auth Username: nse" in out
    assert "UI Basic Auth Password: ssm-pass-123" in out

    # Compose api service wires Basic auth and origin-verify env vars
    compose_data = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    api_env = compose_data["services"]["api"]["environment"]
    assert "NSE_ORIGIN_VERIFY_SECRET" in api_env
    assert "NSE_UI_BASIC_AUTH_USERNAME" in api_env
    assert "NSE_UI_BASIC_AUTH_PASSWORD" in api_env

    assert (
        admin_remote_mod.build_admin_command(["apikey", "create", "--owner", "agent demo"])
        == "docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env "
        "exec -T api nse-admin apikey create --owner 'agent demo'"
    )
    assert admin_remote_mod.run_admin_remote([]) == 2

    # Backfill remote command runs prepare then run in one-off 1-vCPU container
    backfill_cmd = backfill_remote_mod.build_backfill_command(2)
    assert "run --rm backfill backfill prepare --days 2" in backfill_cmd
    assert "run --rm backfill backfill run" in backfill_cmd
    assert backfill_cmd.index("backfill prepare --days 2") < backfill_cmd.index("backfill run")
    assert backfill_remote_mod.run_backfill_remote(0) == 2

    # Verify deploy/compose.yaml backfill service is capped at 1.0 vCPU with backfill profile
    compose_data = yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))
    backfill_svc = compose_data["services"]["backfill"]
    assert backfill_svc["profiles"] == ["backfill"]
    assert float(backfill_svc["deploy"]["resources"]["limits"]["cpus"]) == 1.0


def test_smoke_probe_waits_for_compose_health_after_healthz() -> None:
    probe_src = smoke_mod._build_remote_probe_python()
    assert probe_src.index("http://127.0.0.1:8000/healthz") < probe_src.index('"ps", "--format"')
    assert 'get("api", {}).get("Health", "").lower() == "healthy"' in probe_src


def test_smoke_probe_compacts_large_stats_and_search_payloads() -> None:
    probe_src = smoke_mod._build_remote_probe_python()
    assert "_compact_stats_payload" in probe_src
    assert "_compact_search_payload" in probe_src
    assert "_compact_compose_raw" in probe_src

    # Execute the compaction helpers from the generated probe script against oversized payloads
    namespace: dict[str, object] = {"json": json}
    helper_block = probe_src[
        probe_src.index("def _parse_ps(raw):") : probe_src.index("ps_proc = run_cmd")
    ]
    compact_block = probe_src[
        probe_src.index("def _compact_compose_raw(raw):") : probe_src.index("print(json.dumps({")
    ]
    exec(helper_block + "\n" + compact_block, namespace)

    large_stats = {
        "freshness": {
            "sample_size": 100,
            "discovery_lag_p95_seconds": 420.0,
            "pipeline_lag_p95_seconds": 12.5,
        },
        "publishers": [{"id": f"pub-{i}", "name": "x" * 200} for i in range(100)],
        "feeds": [{"url": f"https://example.com/{i}", "status": "ok"} for i in range(200)],
    }
    assert len(json.dumps(large_stats)) > 24000
    compacted_stats = namespace["_compact_stats_payload"](large_stats)  # type: ignore[operator]
    assert compacted_stats == {"freshness": large_stats["freshness"]}
    assert len(json.dumps(compacted_stats)) < 500

    large_search = {"results": [{"title": "x" * 5000} for _ in range(10)]}
    compacted_search = namespace["_compact_search_payload"](large_search)  # type: ignore[operator]
    assert compacted_search == {"results": [{} for _ in range(10)]}


def test_cli_configures_logging_when_unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    import logging

    import nse.cli as root_cli

    root_logger = logging.getLogger()
    original_handlers = list(root_logger.handlers)
    original_level = root_logger.level
    try:
        for h in list(root_logger.handlers):
            root_logger.removeHandler(h)
        monkeypatch.setattr(root_cli, "migrate_main", lambda _args: 0)
        assert root_cli.main(["migrate"]) == 0
        assert len(root_logger.handlers) >= 1
        assert root_logger.level <= logging.INFO
    finally:
        for h in list(root_logger.handlers):
            root_logger.removeHandler(h)
        for h in original_handlers:
            root_logger.addHandler(h)
        root_logger.setLevel(original_level)


# ---------------------------------------------------------------------------
# scripts/rotate_ui_credentials.py & public CloudFront smoke checks (TASK-51)
# ---------------------------------------------------------------------------


def test_rotate_ui_credentials_updates_ssm_and_restarts_api_without_echoing(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    pw = rotate_ui_creds_mod.generate_ui_password(32)
    assert len(pw) == 32
    assert all(ch.isalnum() for ch in pw)

    with pytest.raises(ValueError, match="at least 16"):
        rotate_ui_creds_mod.generate_ui_password(8)

    cmds = rotate_ui_creds_mod.build_remote_rotate_commands()
    script = "\n".join(cmds)
    assert "set +x" in script
    assert "/nse/ui_basic_auth_password" in script
    assert "NSE_UI_BASIC_AUTH_PASSWORD=" in script
    assert "os.chmod(tmp_path, 0o600)" in script
    assert "unset NEW_UI_PASS" in script
    assert "docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env up -d api" in script

    monkeypatch.setattr(
        rotate_ui_creds_mod.subprocess,
        "run",
        lambda *_args, **_kw: subprocess.CompletedProcess(args=[], returncode=0),
    )
    monkeypatch.setattr(rotate_ui_creds_mod, "ensure_aws_profile", lambda: "news-search-engine-mfa")
    monkeypatch.setattr(
        rotate_ui_creds_mod,
        "generate_ui_password",
        lambda length=32: "RotatedSecretPass1234567890ABCDEF",
    )
    monkeypatch.setattr(
        rotate_ui_creds_mod,
        "resolve_node_instance_id",
        lambda *_args, **_kw: "i-0rotated123",
    )

    mock_ssm = MagicMock()
    mock_ssm.send_command.return_value = {"Command": {"CommandId": "cmd-rot-1"}}
    mock_ssm.get_command_invocation.return_value = {
        "Status": "Success",
        "StandardOutputContent": "",
        "StandardErrorContent": "",
        "ResponseCode": 0,
    }
    mock_session = MagicMock()
    mock_session.client.return_value = mock_ssm

    rc = rotate_ui_creds_mod.run_rotate_ui_credentials(session=mock_session)
    assert rc == 0

    mock_ssm.put_parameter.assert_called_once_with(
        Name="/nse/ui_basic_auth_password",
        Value="RotatedSecretPass1234567890ABCDEF",
        Type="SecureString",
        Overwrite=True,
    )
    mock_ssm.send_command.assert_called_once()
    captured = capsys.readouterr()
    assert "RotatedSecretPass1234567890ABCDEF" not in captured.out
    assert "RotatedSecretPass1234567890ABCDEF" not in captured.err
    assert "Rotated /nse/ui_basic_auth_password in SSM" in captured.out


def test_smoke_public_endpoint_probe_and_evaluation() -> None:
    import urllib.error
    import urllib.request
    from email.message import Message

    class _FakeResp:
        def __init__(self, status: int, body: str) -> None:
            self.status = status
            self._body = body.encode("utf-8")

        def read(self) -> bytes:
            return self._body

        def __enter__(self) -> _FakeResp:
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    def _http_err(url: str, code: int) -> urllib.error.HTTPError:
        return urllib.error.HTTPError(url, code, f"HTTP {code}", Message(), None)

    def fake_opener(req: urllib.request.Request, timeout: float = 10.0) -> _FakeResp:
        url = req.full_url
        auth = req.headers.get("Authorization", "")
        if url == "https://d123.cloudfront.net/healthz":
            return _FakeResp(200, json.dumps({"status": "ok", "version": "1.0.0"}))
        if url == "https://d123.cloudfront.net/v1/search?q=news":
            if auth == "Bearer nse_smoke_token":
                return _FakeResp(200, json.dumps({"results": [{"id": "a1"}]}))
            raise _http_err(url, 401)
        if url == "https://d123.cloudfront.net/":
            if auth.startswith("Basic "):
                return _FakeResp(
                    200,
                    '<html><title>News Search Engine</title><input name="q"></html>',
                )
            raise _http_err(url, 401)
        if url == "http://198.51.100.10:8000/healthz":
            raise TimeoutError("timed out")
        raise AssertionError(f"Unexpected URL: {url}")

    probe = smoke_mod.probe_public_endpoint(
        "https://d123.cloudfront.net",
        api_key="nse_smoke_token",
        ui_username="nse",
        ui_password="ui-password",
        direct_origin_host="198.51.100.10",
        http_opener=fake_opener,
    )
    info, errors = smoke_mod.evaluate_public_probe(
        probe,
        expected_version="1.0.0",
        require_results=True,
    )
    assert errors == []
    assert len(info) == 5
    assert any("CloudFront https://d123.cloudfront.net/healthz HTTP 200" in line for line in info)
    assert any("without Bearer HTTP 401" in line for line in info)
    assert any("(Bearer) HTTP 200 hits=1" in line for line in info)
    assert any("UI behind Basic auth HTTP 401 (unauth) -> HTTP 200 (auth)" in line for line in info)
    assert any("Direct origin http://198.51.100.10:8000/healthz" in line for line in info)

    # Direct origin returning 403 is also considered blocked/rejected
    def fake_opener_403(req: urllib.request.Request, timeout: float = 10.0) -> _FakeResp:
        if req.full_url == "http://198.51.100.10:8000/healthz":
            raise _http_err(req.full_url, 403)
        return fake_opener(req, timeout=timeout)

    probe_403 = smoke_mod.probe_public_endpoint(
        "https://d123.cloudfront.net",
        api_key="nse_smoke_token",
        ui_username="nse",
        ui_password="ui-password",
        direct_origin_host="198.51.100.10",
        http_opener=fake_opener_403,
    )
    _info_403, errors_403 = smoke_mod.evaluate_public_probe(probe_403)
    assert errors_403 == []

    # Direct origin returning 200 or /v1/search unauth returning 200 must fail
    def fake_opener_insecure(req: urllib.request.Request, timeout: float = 10.0) -> _FakeResp:
        if req.full_url == "http://198.51.100.10:8000/healthz":
            return _FakeResp(200, '{"status":"ok"}')
        if req.full_url == "https://d123.cloudfront.net/v1/search?q=news":
            return _FakeResp(200, '{"results":[]}')
        return fake_opener(req, timeout=timeout)

    probe_bad = smoke_mod.probe_public_endpoint(
        "https://d123.cloudfront.net",
        api_key="nse_smoke_token",
        ui_username="nse",
        ui_password="ui-password",
        direct_origin_host="198.51.100.10",
        http_opener=fake_opener_insecure,
    )
    _info_bad, errors_bad = smoke_mod.evaluate_public_probe(probe_bad)
    assert any("without Bearer returned HTTP 200" in e for e in errors_bad)
    assert any("unexpectedly returned HTTP 200" in e for e in errors_bad)
