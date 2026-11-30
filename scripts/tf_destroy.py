"""Destroy all Terraform-managed dev resources while preserving the S3 state bucket."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
DEFAULT_ENV_DIR = REPO_ROOT / "infra" / "envs" / "dev"
REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"
STATE_BUCKET_PREFIX = "nse-tfstate-"
PROJECT_DATA_BUCKET_PREFIXES = (
    "nse-bronze-",
    "nse-staging-",
    "nse-quarantine-",
    "nse-lake-",
)


def ensure_aws_profile(env: dict[str, str] | None = None) -> str:
    """Enforce `AWS_PROFILE=news-search-engine-mfa` and return it."""
    target_env = os.environ if env is None else env
    profile = target_env.get("AWS_PROFILE", "")
    if not profile:
        target_env["AWS_PROFILE"] = REQUIRED_PROFILE
        return REQUIRED_PROFILE
    if profile != REQUIRED_PROFILE:
        raise RuntimeError(f"AWS_PROFILE must be '{REQUIRED_PROFILE}' (got '{profile}').")
    return profile


def get_caller_account_id(session: boto3.Session) -> str:
    """Verify MFA session via STS GetCallerIdentity and return the AWS account ID."""
    sts = session.client("sts", region_name=AWS_REGION)
    try:
        identity = sts.get_caller_identity()
    except (ClientError, BotoCoreError) as exc:
        raise RuntimeError(
            f"AWS authentication failed for profile '{REQUIRED_PROFILE}'. "
            f"Refresh your MFA session and retry. ({exc})"
        ) from exc
    return str(identity["Account"])


def is_protected_state_bucket(bucket_name: str) -> bool:
    """Return True if `bucket_name` is a protected Terraform state bucket (`nse-tfstate-*`)."""
    return bucket_name.strip().startswith(STATE_BUCKET_PREFIX)


def empty_project_bucket(s3_client: Any, bucket_name: str) -> int:
    """Delete all object versions and delete markers from a project data bucket.

    Refuses to touch any Terraform state bucket (`nse-tfstate-*`).
    """
    if is_protected_state_bucket(bucket_name):
        raise ValueError(
            f"Refusing to empty or delete protected Terraform state bucket: {bucket_name!r}"
        )
    if not bucket_name.startswith(PROJECT_DATA_BUCKET_PREFIXES):
        raise ValueError(
            f"Refusing to empty unrecognized bucket {bucket_name!r}; "
            f"expected one of {PROJECT_DATA_BUCKET_PREFIXES}"
        )

    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchBucket"}:
            return 0
        raise

    deleted_count = 0
    paginator = s3_client.get_paginator("list_object_versions")
    for page in paginator.paginate(Bucket=bucket_name):
        objects: list[dict[str, str]] = []
        for obj in page.get("Versions", []):
            objects.append({"Key": str(obj["Key"]), "VersionId": str(obj["VersionId"])})
        for marker in page.get("DeleteMarkers", []):
            objects.append({"Key": str(marker["Key"]), "VersionId": str(marker["VersionId"])})

        for i in range(0, len(objects), 1000):
            batch = objects[i : i + 1000]
            s3_client.delete_objects(
                Bucket=bucket_name,
                Delete={"Objects": batch, "Quiet": True},
            )
            deleted_count += len(batch)

    return deleted_count


def project_data_bucket_names(account_id: str, region: str = AWS_REGION) -> tuple[str, ...]:
    """Return the 4 Terraform-managed project data bucket names for `account_id`."""
    return tuple(f"{prefix}{account_id}-{region}" for prefix in PROJECT_DATA_BUCKET_PREFIXES)


def _run_cmd(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, cwd=REPO_ROOT, check=True, text=True)


def run_tf_destroy(
    env_dir: Path = DEFAULT_ENV_DIR,
    *,
    session: boto3.Session | None = None,
) -> int:
    """Empty project data buckets if present and run `terraform destroy`, keeping state bucket."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    tfvars_path = env_dir / "terraform.tfvars"
    example_path = env_dir / "terraform.tfvars.example"
    if not tfvars_path.is_file():
        print(
            f"ERROR: Missing {tfvars_path}.\n"
            f"Copy {example_path} to {tfvars_path} before running make destroy.",
            file=sys.stderr,
        )
        return 1

    try:
        profile = ensure_aws_profile()
        active_session = session or boto3.Session(profile_name=profile, region_name=AWS_REGION)
        account_id = get_caller_account_id(active_session)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    state_bucket = f"{STATE_BUCKET_PREFIX}{account_id}-{AWS_REGION}"
    s3_client = active_session.client("s3", region_name=AWS_REGION)

    try:
        s3_client.head_bucket(Bucket=state_bucket)
    except (ClientError, BotoCoreError) as exc:
        print(
            f"ERROR: Terraform state bucket 's3://{state_bucket}' is not accessible ({exc}).",
            file=sys.stderr,
        )
        return 1

    print(f"Preserving Terraform state bucket: s3://{state_bucket}")
    tf_env_dir = str(env_dir)

    try:
        _run_cmd(
            [
                "terraform",
                f"-chdir={tf_env_dir}",
                "init",
                "-input=false",
                "-reconfigure",
                f"-backend-config=bucket={state_bucket}",
            ]
        )

        # Empty non-state project buckets ahead of destroy so Terraform never stalls on
        # `BucketNotEmpty` when `bucket_force_destroy` was previously false in state.
        for bucket_name in project_data_bucket_names(account_id, AWS_REGION):
            if is_protected_state_bucket(bucket_name):
                continue
            deleted = empty_project_bucket(s3_client, bucket_name)
            if deleted > 0:
                print(f"Emptied {deleted} object(s)/version(s) from s3://{bucket_name}")

        _run_cmd(
            [
                "terraform",
                f"-chdir={tf_env_dir}",
                "destroy",
                "-input=false",
                "-auto-approve",
                "-var=bucket_force_destroy=true",
            ]
        )
    except (subprocess.CalledProcessError, ClientError, BotoCoreError, ValueError) as exc:
        print(f"ERROR: Destroy failed: {exc}", file=sys.stderr)
        return 1

    print(f"Destroy complete. State bucket preserved: s3://{state_bucket}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Destroy Terraform-managed resources while keeping the nse-tfstate-* bucket."
    )
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=DEFAULT_ENV_DIR,
        help="Path to the Terraform environment directory.",
    )
    args = parser.parse_args(argv)
    return run_tf_destroy(args.env_dir)


if __name__ == "__main__":
    raise SystemExit(main())
