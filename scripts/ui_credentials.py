"""Read and print the UI HTTP Basic auth credentials stored in SSM Parameter Store."""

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
REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"
UI_USERNAME_PARAM = "/nse/ui_basic_auth_username"
UI_PASSWORD_PARAM = "/nse/ui_basic_auth_password"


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


def fetch_ui_credentials(ssm_client: Any) -> tuple[str, str]:
    """Fetch decrypted UI Basic auth username and password from SSM Parameter Store."""
    username_resp = ssm_client.get_parameter(Name=UI_USERNAME_PARAM, WithDecryption=True)
    password_resp = ssm_client.get_parameter(Name=UI_PASSWORD_PARAM, WithDecryption=True)
    username = str(username_resp["Parameter"]["Value"])
    password = str(password_resp["Parameter"]["Value"])
    return username, password


def run_ui_credentials() -> int:
    """Verify MFA session and print UI HTTP Basic auth credentials."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        ssm_client = session.client("ssm", region_name=AWS_REGION)
        username, password = fetch_ui_credentials(ssm_client)
    except (RuntimeError, ClientError, BotoCoreError, KeyError) as exc:
        print(f"ERROR: Failed to read UI credentials from SSM: {exc}", file=sys.stderr)
        return 1

    print(f"UI Basic Auth Username: {username}")
    print(f"UI Basic Auth Password: {password}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Print HTTP Basic auth credentials for the News Search Engine web UI."
    )
    parser.parse_args(argv)
    return run_ui_credentials()


if __name__ == "__main__":
    raise SystemExit(main())
