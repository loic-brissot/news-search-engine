"""Open an SSM port-forwarding tunnel to the EC2 node's API on localhost:8000 (D17)."""

from __future__ import annotations

import argparse
import json
import os
import shutil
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


def resolve_node_instance_id(
    session: boto3.Session,
    *,
    env_dir: Path = DEFAULT_ENV_DIR,
) -> str:
    """Resolve `node_instance_id` from Terraform outputs, falling back to EC2 tag lookup."""
    proc = subprocess.run(
        ["terraform", f"-chdir={env_dir}", "output", "-raw", "node_instance_id"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    candidate = proc.stdout.strip()
    if proc.returncode == 0 and candidate.startswith("i-"):
        return candidate

    ec2 = session.client("ec2", region_name=AWS_REGION)
    resp: dict[str, Any] = ec2.describe_instances(
        Filters=[
            {"Name": "tag:project", "Values": ["news-search-engine"]},
            {"Name": "tag:Name", "Values": ["news-search-engine-dev-node"]},
            {"Name": "instance-state-name", "Values": ["running"]},
        ]
    )
    instances = [
        inst
        for reservation in resp.get("Reservations", [])
        for inst in reservation.get("Instances", [])
    ]
    if not instances:
        raise RuntimeError(
            "Unable to resolve running EC2 node instance ID from Terraform outputs or EC2 tags."
        )
    return str(instances[0]["InstanceId"])


def build_port_forward_command(
    instance_id: str,
    *,
    remote_port: int = 8000,
    local_port: int = 8000,
    region: str = AWS_REGION,
) -> list[str]:
    """Build the `aws ssm start-session` port forwarding command."""
    params = json.dumps(
        {"portNumber": [str(remote_port)], "localPortNumber": [str(local_port)]},
        separators=(",", ":"),
    )
    return [
        "aws",
        "ssm",
        "start-session",
        "--region",
        region,
        "--target",
        instance_id,
        "--document-name",
        "AWS-StartPortForwardingSession",
        "--parameters",
        params,
    ]


def run_tunnel(
    *,
    instance_id: str | None = None,
    remote_port: int = 8000,
    local_port: int = 8000,
    env_dir: Path = DEFAULT_ENV_DIR,
) -> int:
    """Verify prerequisites and start an interactive SSM port-forwarding session."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    if shutil.which("session-manager-plugin") is None:
        print(
            "ERROR: `session-manager-plugin` is not installed or not on PATH.\n"
            "Install it on macOS with:\n"
            "  brew install --cask session-manager-plugin",
            file=sys.stderr,
        )
        return 1

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        target_id = instance_id or resolve_node_instance_id(session, env_dir=env_dir)
    except (RuntimeError, ClientError, BotoCoreError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    cmd = build_port_forward_command(
        target_id,
        remote_port=remote_port,
        local_port=local_port,
    )
    print(
        f"Opening SSM tunnel to {target_id} (http://localhost:{local_port} -> "
        f"127.0.0.1:{remote_port}). Press Ctrl+C to close."
    )
    proc = subprocess.run(cmd, cwd=REPO_ROOT)
    return proc.returncode


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Forward the EC2 node's API/UI port to localhost via SSM Session Manager."
    )
    parser.add_argument(
        "--instance-id",
        default=None,
        help="Optional EC2 instance ID override.",
    )
    parser.add_argument(
        "--local-port",
        type=int,
        default=8000,
        help="Local TCP port to bind (default: 8000).",
    )
    parser.add_argument(
        "--remote-port",
        type=int,
        default=8000,
        help="Remote TCP port on the EC2 node (default: 8000).",
    )
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=DEFAULT_ENV_DIR,
        help="Path to the Terraform environment directory.",
    )
    args = parser.parse_args(argv)
    return run_tunnel(
        instance_id=args.instance_id,
        remote_port=args.remote_port,
        local_port=args.local_port,
        env_dir=args.env_dir,
    )


if __name__ == "__main__":
    raise SystemExit(main())
