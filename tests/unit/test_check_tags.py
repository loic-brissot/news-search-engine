"""Unit tests for scripts/check_tags.py in both HCL and plan-JSON modes."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _load_check_tags() -> ModuleType:
    script_path = Path(__file__).resolve().parents[2] / "scripts" / "check_tags.py"
    spec = importlib.util.spec_from_file_location("check_tags", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["check_tags"] = module
    spec.loader.exec_module(module)
    return module


check_tags = _load_check_tags()


def test_hcl_repo_infra_dir_passes() -> None:
    repo_infra = Path(__file__).resolve().parents[2] / "infra"
    assert check_tags.check_infra_dir(repo_infra) == []
    assert check_tags.main(["--infra-dir", str(repo_infra)]) == 0


def test_hcl_provider_default_tags_passes_for_taggable_resource(tmp_path: Path) -> None:
    (tmp_path / "providers.tf").write_text(
        """
provider "aws" {
  region = "eu-west-1"
  default_tags {
    tags = {
      project = "news-search-engine"
    }
  }
}
""",
        encoding="utf-8",
    )
    (tmp_path / "main.tf").write_text(
        """
resource "aws_s3_bucket" "bronze" {
  bucket = "nse-bronze-test"
  tags = {
    Name = "bronze"
  }
}
""",
        encoding="utf-8",
    )
    assert check_tags.check_infra_dir(tmp_path) == []


def test_hcl_provider_missing_default_tags_fails(tmp_path: Path) -> None:
    (tmp_path / "providers.tf").write_text(
        """
provider "aws" {
  region = "eu-west-1"
}
""",
        encoding="utf-8",
    )
    errors = check_tags.check_infra_dir(tmp_path)
    assert len(errors) == 1
    assert "default_tags" in errors[0]


def test_hcl_resource_override_wrong_project_tag_fails(tmp_path: Path) -> None:
    (tmp_path / "providers.tf").write_text(
        """
provider "aws" {
  region = "eu-west-1"
  default_tags {
    tags = {
      project = "news-search-engine"
    }
  }
}
""",
        encoding="utf-8",
    )
    (tmp_path / "main.tf").write_text(
        """
resource "aws_sqs_queue" "bad" {
  name = "bad-queue"
  tags = {
    project = "some-other-project"
  }
}
""",
        encoding="utf-8",
    )
    errors = check_tags.check_infra_dir(tmp_path)
    assert len(errors) == 1
    assert "some-other-project" in errors[0]


def test_hcl_standalone_untagged_taggable_resource_fails(tmp_path: Path) -> None:
    (tmp_path / "main.tf").write_text(
        """
resource "aws_s3_bucket" "untagged" {
  bucket = "untagged-bucket"
}
""",
        encoding="utf-8",
    )
    assert check_tags.main(["--infra-dir", str(tmp_path)]) == 1
    errors = check_tags.check_infra_dir(tmp_path)
    assert len(errors) == 1
    assert "aws_s3_bucket" in errors[0]
    assert "untagged" in errors[0]


def test_hcl_standalone_explicitly_tagged_resource_passes(tmp_path: Path) -> None:
    (tmp_path / "main.tf").write_text(
        """
# provider "aws" { default_tags { tags = { project = "wrong" } } }
resource "aws_s3_bucket" "tagged" {
  bucket = "tagged-bucket"
  tags = {
    project = "news-search-engine"
  }
}
""",
        encoding="utf-8",
    )
    assert check_tags.check_infra_dir(tmp_path) == []


def test_hcl_standalone_non_taggable_resources_pass(tmp_path: Path) -> None:
    (tmp_path / "main.tf").write_text(
        """
resource "aws_s3_bucket_versioning" "v" {
  bucket = "some-bucket"
}

resource "aws_iam_role_policy_attachment" "a" {
  role       = "some-role"
  policy_arn = "arn:aws:iam::aws:policy/ReadOnlyAccess"
}
""",
        encoding="utf-8",
    )
    assert check_tags.check_infra_dir(tmp_path) == []


def test_plan_json_passes_on_tagged_and_nontaggable_resources(tmp_path: Path) -> None:
    plan_file = tmp_path / "plan.json"
    plan_file.write_text(
        json.dumps(
            {
                "resource_changes": [
                    {
                        "address": "data.aws_caller_identity.current",
                        "mode": "data",
                        "type": "aws_caller_identity",
                        "name": "current",
                        "change": {"actions": ["read"], "after": {}},
                    },
                    {
                        "address": "aws_s3_bucket.bronze",
                        "mode": "managed",
                        "type": "aws_s3_bucket",
                        "name": "bronze",
                        "change": {
                            "actions": ["create"],
                            "after": {
                                "bucket": "nse-bronze",
                                "tags": None,
                                "tags_all": {"project": "news-search-engine"},
                            },
                        },
                    },
                    {
                        "address": "aws_s3_bucket_versioning.bronze",
                        "mode": "managed",
                        "type": "aws_s3_bucket_versioning",
                        "name": "bronze",
                        "change": {
                            "actions": ["create"],
                            "after": {"bucket": "nse-bronze"},
                        },
                    },
                    {
                        "address": "aws_iam_role_policy_attachment.node",
                        "mode": "managed",
                        "type": "aws_iam_role_policy_attachment",
                        "name": "node",
                        "change": {
                            "actions": ["create"],
                            "after": {"role": "nse-node"},
                        },
                    },
                    {
                        "address": "aws_sqs_queue.deleted_old",
                        "mode": "managed",
                        "type": "aws_sqs_queue",
                        "name": "deleted_old",
                        "change": {
                            "actions": ["delete"],
                            "after": None,
                        },
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    assert check_tags.check_plan_json(plan_file) == []
    assert check_tags.main(["--plan-json", str(plan_file)]) == 0


@pytest.mark.parametrize(
    "after_payload",
    [
        {"bucket": "missing-tags"},
        {"bucket": "empty-tags", "tags": {}, "tags_all": {}},
        {"bucket": "wrong-tag", "tags": {"project": "other"}, "tags_all": {"project": "other"}},
        {
            "bucket": "override-wrong",
            "tags": {"project": "other"},
            "tags_all": {"project": "news-search-engine"},
        },
    ],
)
def test_plan_json_fails_on_untagged_or_wrongly_tagged_resource(
    tmp_path: Path,
    after_payload: dict[str, object],
) -> None:
    plan_file = tmp_path / "bad_plan.json"
    plan_file.write_text(
        json.dumps(
            {
                "resource_changes": [
                    {
                        "address": "aws_s3_bucket.bad",
                        "mode": "managed",
                        "type": "aws_s3_bucket",
                        "name": "bad",
                        "change": {
                            "actions": ["create"],
                            "after": after_payload,
                        },
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    errors = check_tags.check_plan_json(plan_file)
    assert len(errors) == 1
    assert "aws_s3_bucket.bad" in errors[0]
    assert check_tags.main(["--plan-json", str(plan_file)]) == 1
