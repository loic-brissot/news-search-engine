"""Run Terraform plan against the bootstrapped state bucket and verify tags."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"


def _ensure_aws_profile() -> str:
    profile = os.environ.get("AWS_PROFILE", "")
    if not profile:
        os.environ["AWS_PROFILE"] = REQUIRED_PROFILE
        return REQUIRED_PROFILE
    if profile != REQUIRED_PROFILE:
        raise RuntimeError(f"AWS_PROFILE must be '{REQUIRED_PROFILE}' (got '{profile}').")
    return profile


def _get_caller_account_id(session: boto3.Session) -> str:
    sts = session.client("sts", region_name=AWS_REGION)
    try:
        identity = sts.get_caller_identity()
    except (ClientError, BotoCoreError) as exc:
        raise RuntimeError(
            f"AWS authentication failed for profile '{REQUIRED_PROFILE}'. "
            f"Refresh your MFA session and retry. ({exc})"
        ) from exc
    return str(identity["Account"])


def summarize_plan_actions(plan: dict[str, Any]) -> tuple[int, int, int]:
    """Return (added, changed, destroyed) resource counts from a Terraform plan JSON."""
    added = 0
    changed = 0
    destroyed = 0

    for entry in plan.get("resource_changes", []):
        if entry.get("mode") != "managed":
            continue
        actions = (entry.get("change") or {}).get("actions") or []
        if actions == ["create"]:
            added += 1
        elif actions == ["update"]:
            changed += 1
        elif actions == ["delete"]:
            destroyed += 1
        elif set(actions) == {"create", "delete"}:
            added += 1
            destroyed += 1

    return added, changed, destroyed


def _run_cmd(cmd: list[str], *, capture_output: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        check=True,
        text=True,
        capture_output=capture_output,
    )


def run_tf_plan(env_dir: Path) -> int:
    """Authenticate, init backend, run terraform plan, check tags, and summarize."""
    auth_script = SCRIPTS_DIR / "check_aws_auth.sh"
    auth_proc = subprocess.run(["bash", str(auth_script)], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    tfvars_path = env_dir / "terraform.tfvars"
    example_path = env_dir / "terraform.tfvars.example"
    if not tfvars_path.is_file():
        print(
            f"ERROR: Missing {tfvars_path}.\n"
            f"Copy {example_path} to {tfvars_path} and set alert_email "
            "before running make tf-plan.",
            file=sys.stderr,
        )
        return 1

    try:
        profile = _ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        account_id = _get_caller_account_id(session)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    bucket_name = f"nse-tfstate-{account_id}-{AWS_REGION}"
    s3 = session.client("s3", region_name=AWS_REGION)
    try:
        s3.head_bucket(Bucket=bucket_name)
    except (ClientError, BotoCoreError) as exc:
        print(
            f"ERROR: Terraform state bucket 's3://{bucket_name}' is not accessible ({exc}).\n"
            "Run `make tf-bootstrap` first.",
            file=sys.stderr,
        )
        return 1

    tf_env_dir = str(env_dir)
    os.environ["AWS_PROFILE"] = profile

    try:
        _run_cmd(
            [
                "terraform",
                f"-chdir={tf_env_dir}",
                "init",
                "-input=false",
                "-reconfigure",
                f"-backend-config=bucket={bucket_name}",
            ]
        )

        with tempfile.TemporaryDirectory(prefix="nse-tfplan-") as tmp_dir:
            tmp_path = Path(tmp_dir)
            plan_bin = tmp_path / "tfplan"
            plan_json_path = tmp_path / "tfplan.json"

            _run_cmd(
                [
                    "terraform",
                    f"-chdir={tf_env_dir}",
                    "plan",
                    "-input=false",
                    f"-out={plan_bin}",
                ]
            )

            show_proc = _run_cmd(
                ["terraform", f"-chdir={tf_env_dir}", "show", "-json", str(plan_bin)],
                capture_output=True,
            )
            plan_json_path.write_text(show_proc.stdout, encoding="utf-8")

            _run_cmd(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "check_tags.py"),
                    "--plan-json",
                    str(plan_json_path),
                ]
            )

            plan_data: dict[str, Any] = json.loads(show_proc.stdout)
            added, changed, destroyed = summarize_plan_actions(plan_data)
            print(f"Plan summary: {added} added, {changed} changed, {destroyed} destroyed.")
    except subprocess.CalledProcessError as exc:
        cmd_str = " ".join(exc.cmd)
        print(
            f"ERROR: Command failed with exit code {exc.returncode}: {cmd_str}",
            file=sys.stderr,
        )
        return exc.returncode

    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Terraform plan with MFA and tag checks.")
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=REPO_ROOT / "infra" / "envs" / "dev",
        help="Path to the Terraform environment directory.",
    )
    args = parser.parse_args(argv)
    return run_tf_plan(args.env_dir)


if __name__ == "__main__":
    raise SystemExit(main())
