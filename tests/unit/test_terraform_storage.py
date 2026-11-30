"""Unit tests for Terraform storage, queues, S3 notifications, and Glue catalog."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA_DEV_DIR = REPO_ROOT / "infra" / "envs" / "dev"


def test_staging_retention_days_variable_has_gt_3_validation() -> None:
    variables_tf = (INFRA_DEV_DIR / "variables.tf").read_text(encoding="utf-8")
    match = re.search(
        r'variable\s+"staging_retention_days"\s*\{(?P<body>[\s\S]*?)^\}',
        variables_tf,
        re.MULTILINE,
    )
    assert match is not None, "staging_retention_days variable missing from variables.tf"
    body = match.group("body")
    assert "default     = 7" in body
    assert "var.staging_retention_days > 3" in body
    assert "floor(var.staging_retention_days) == var.staging_retention_days" in body


def test_storage_tf_defines_all_buckets_security_and_notifications() -> None:
    storage_tf = (INFRA_DEV_DIR / "storage.tf").read_text(encoding="utf-8")
    for role in ("bronze", "staging", "quarantine", "lake"):
        assert f"nse-{role}-" in storage_tf

    assert "aws_s3_bucket_public_access_block" in storage_tf
    for flag in (
        "block_public_acls       = true",
        "block_public_policy     = true",
        "ignore_public_acls      = true",
        "restrict_public_buckets = true",
    ):
        assert flag in storage_tf

    assert 'sse_algorithm = "AES256"' in storage_tf
    assert "bucket_key_enabled = true" in storage_tf
    assert "aws:SecureTransport" in storage_tf
    assert "retention_days = 30" in storage_tf
    assert "retention_days = var.staging_retention_days" in storage_tf
    assert 'filter_prefix = "staging/v1/path%3Dlive/"' in storage_tf
    assert 'filter_prefix = "staging/v1/path%3Dbackfill/"' in storage_tf
    assert 'events        = ["s3:ObjectCreated:*"]' in storage_tf


def test_queues_tf_defines_four_queues_and_dlqs_with_policies() -> None:
    queues_tf = (INFRA_DEV_DIR / "queues.tf").read_text(encoding="utf-8")
    for queue_name in ("nse-process", "nse-article-fetch", "nse-index-live", "nse-index-backfill"):
        assert f'"{queue_name}"' in queues_tf

    assert "message_retention_seconds = 1209600" in queues_tf
    assert "maxReceiveCount     = 5" in queues_tf
    assert "sqs_managed_sse_enabled" in queues_tf
    assert "aws_sqs_queue_redrive_policy" in queues_tf
    assert "aws_sqs_queue_redrive_allow_policy" in queues_tf
    assert "aws_sqs_queue_policy" in queues_tf


def test_glue_tf_defines_silver_database() -> None:
    glue_tf = (INFRA_DEV_DIR / "glue.tf").read_text(encoding="utf-8")
    assert 'resource "aws_glue_catalog_database" "silver"' in glue_tf
    assert "var.glue_database_name" in glue_tf


def test_terraform_test_suite_passes_offline_when_providers_cached() -> None:
    terraform_bin = shutil.which("terraform")
    if terraform_bin is None:
        pytest.skip("terraform binary not installed in this environment")

    cached_data_dir = REPO_ROOT / ".cache" / "terraform-lint"
    if (
        not (cached_data_dir / "providers").is_dir()
        and not (INFRA_DEV_DIR / ".terraform" / "providers").is_dir()
    ):
        pytest.skip("Terraform providers not cached locally for offline terraform test")

    env = os.environ.copy()
    if (cached_data_dir / "providers").is_dir():
        env["TF_DATA_DIR"] = str(cached_data_dir)

    proc = subprocess.run(
        [terraform_bin, f"-chdir={INFRA_DEV_DIR}", "test"],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, f"terraform test failed:\n{proc.stdout}\n{proc.stderr}"
