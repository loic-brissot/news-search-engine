"""Print the live CloudFront public HTTPS base URL for News Search Engine."""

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
CLOUDFRONT_COMMENT = "news-search-engine public HTTPS entrypoint"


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


def resolve_public_base_url(
    session: boto3.Session,
    *,
    env_dir: Path = DEFAULT_ENV_DIR,
) -> str:
    """Resolve `public_base_url` from Terraform outputs, falling back to CloudFront API."""
    proc = subprocess.run(
        ["terraform", f"-chdir={env_dir}", "output", "-raw", "public_base_url"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    candidate = proc.stdout.strip()
    if proc.returncode == 0 and candidate.startswith("https://") and ".cloudfront.net" in candidate:
        return candidate

    cloudfront = session.client("cloudfront", region_name=AWS_REGION)
    paginator = cloudfront.get_paginator("list_distributions")
    for page in paginator.paginate():
        dist_list: dict[str, Any] = page.get("DistributionList") or {}
        for item in dist_list.get("Items") or []:
            if item.get("Comment") == CLOUDFRONT_COMMENT and item.get("Enabled"):
                domain = str(item.get("DomainName") or "").strip()
                if domain:
                    return f"https://{domain}"

    raise RuntimeError(
        "Unable to resolve public_base_url from Terraform outputs or CloudFront distributions. "
        "Run `make deploy` first."
    )


def run_public_url(*, env_dir: Path = DEFAULT_ENV_DIR) -> int:
    """Verify MFA session and print the live CloudFront HTTPS base URL."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        url = resolve_public_base_url(session, env_dir=env_dir)
    except (RuntimeError, ClientError, BotoCoreError) as exc:
        print(f"ERROR: Failed to resolve public URL: {exc}", file=sys.stderr)
        return 1

    print(url)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Print the live CloudFront HTTPS base URL for News Search Engine."
    )
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=DEFAULT_ENV_DIR,
        help="Path to the Terraform environment directory.",
    )
    args = parser.parse_args(argv)
    return run_public_url(env_dir=args.env_dir)


if __name__ == "__main__":
    raise SystemExit(main())
