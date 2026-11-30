"""Unit tests for AWS MFA fail-fast checks, state bucket bootstrap, and tf_plan."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

SCRIPTS_DIR = Path(__file__).resolve().parents[2] / "scripts"


def _load_script(name: str) -> ModuleType:
    script_path = SCRIPTS_DIR / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


tf_bootstrap = _load_script("tf_bootstrap")
tf_plan = _load_script("tf_plan")


def _write_fake_aws(bin_dir: Path, script_body: str) -> None:
    aws_bin = bin_dir / "aws"
    aws_bin.write_text(f"#!/usr/bin/env bash\n{script_body}\n", encoding="utf-8")
    aws_bin.chmod(0o755)


def test_check_aws_auth_fails_fast_when_mfa_expired(tmp_path: Path) -> None:
    _write_fake_aws(
        tmp_path,
        'echo "An error occurred (ExpiredToken) when calling GetCallerIdentity" >&2; exit 254',
    )
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}"}
    proc = subprocess.run(
        ["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 1
    assert "news-search-engine-mfa" in proc.stderr
    assert "expired" in proc.stderr.lower()


def test_check_aws_auth_rejects_wrong_profile(tmp_path: Path) -> None:
    _write_fake_aws(tmp_path, "exit 0")
    env = {
        "PATH": f"{tmp_path}:{os.environ['PATH']}",
        "AWS_PROFILE": "some-other-profile",
    }
    proc = subprocess.run(
        ["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 1
    assert "news-search-engine-mfa" in proc.stderr


def test_check_aws_auth_defaults_profile_and_succeeds(tmp_path: Path) -> None:
    _write_fake_aws(
        tmp_path,
        'if [[ "${AWS_PROFILE:-}" != "news-search-engine-mfa" ]]; then exit 2; fi; echo "{}"',
    )
    env = {"PATH": f"{tmp_path}:{os.environ['PATH']}"}
    proc = subprocess.run(
        ["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")],
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0


def test_tf_bootstrap_enforces_profile_and_mfa_failure() -> None:
    with pytest.raises(RuntimeError, match="news-search-engine-mfa"):
        tf_bootstrap.ensure_aws_profile({"AWS_PROFILE": "wrong"})

    env: dict[str, str] = {}
    assert tf_bootstrap.ensure_aws_profile(env) == "news-search-engine-mfa"
    assert env["AWS_PROFILE"] == "news-search-engine-mfa"

    mock_session = MagicMock()
    mock_sts = MagicMock()
    mock_sts.get_caller_identity.side_effect = ClientError(
        {"Error": {"Code": "ExpiredToken", "Message": "Token expired"}},
        "GetCallerIdentity",
    )
    mock_session.client.return_value = mock_sts

    with pytest.raises(RuntimeError, match="MFA session may be expired"):
        tf_bootstrap.get_caller_account_id(mock_session)


def test_tf_bootstrap_creates_and_hardens_bucket_idempotently() -> None:
    mock_session = MagicMock()
    mock_sts = MagicMock()
    mock_sts.get_caller_identity.return_value = {"Account": "123456789012"}

    mock_s3 = MagicMock()
    mock_s3.head_bucket.side_effect = ClientError(
        {"Error": {"Code": "404", "Message": "Not Found"}},
        "HeadBucket",
    )

    def client_factory(service_name: str, **_kwargs: Any) -> MagicMock:
        return mock_sts if service_name == "sts" else mock_s3

    mock_session.client.side_effect = client_factory

    bucket = tf_bootstrap.bootstrap_state_bucket(mock_session, region="eu-west-1")
    assert bucket == "nse-tfstate-123456789012-eu-west-1"

    mock_s3.create_bucket.assert_called_once_with(
        Bucket="nse-tfstate-123456789012-eu-west-1",
        CreateBucketConfiguration={"LocationConstraint": "eu-west-1"},
    )
    mock_s3.put_bucket_versioning.assert_called_once_with(
        Bucket=bucket,
        VersioningConfiguration={"Status": "Enabled"},
    )
    mock_s3.put_public_access_block.assert_called_once_with(
        Bucket=bucket,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True,
        },
    )
    mock_s3.put_bucket_encryption.assert_called_once()
    policy_arg = json.loads(mock_s3.put_bucket_policy.call_args.kwargs["Policy"])
    assert policy_arg["Statement"][0]["Condition"] == {"Bool": {"aws:SecureTransport": "false"}}
    mock_s3.put_bucket_tagging.assert_called_once_with(
        Bucket=bucket,
        Tagging={"TagSet": [{"Key": "project", "Value": "news-search-engine"}]},
    )

    # Re-run when bucket already exists -> no second create_bucket call
    mock_s3.reset_mock()
    mock_s3.head_bucket.side_effect = None
    mock_s3.get_bucket_location.return_value = {"LocationConstraint": "eu-west-1"}
    bucket2 = tf_bootstrap.bootstrap_state_bucket(mock_session, region="eu-west-1")
    assert bucket2 == bucket
    mock_s3.create_bucket.assert_not_called()
    mock_s3.put_bucket_versioning.assert_called_once()


def test_summarize_plan_actions() -> None:
    plan = {
        "resource_changes": [
            {"mode": "data", "change": {"actions": ["read"]}},
            {"mode": "managed", "change": {"actions": ["no-op"]}},
            {"mode": "managed", "change": {"actions": ["create"]}},
            {"mode": "managed", "change": {"actions": ["update"]}},
            {"mode": "managed", "change": {"actions": ["delete"]}},
            {"mode": "managed", "change": {"actions": ["delete", "create"]}},
        ]
    }
    assert tf_plan.summarize_plan_actions(plan) == (2, 1, 2)


def test_tf_plan_fails_if_tfvars_missing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake_proc: subprocess.CompletedProcess[str] = subprocess.CompletedProcess(
        args=["bash"], returncode=0
    )
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: fake_proc)

    env_dir = tmp_path / "env"
    env_dir.mkdir()
    rc = tf_plan.run_tf_plan(env_dir)
    assert rc == 1
    captured = capsys.readouterr()
    assert "terraform.tfvars" in captured.err
