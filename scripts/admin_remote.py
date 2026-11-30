"""Execute `nse-admin` inside the running Compose API container via SSM Run Command."""

from __future__ import annotations

import argparse
import os
import shlex
import subprocess
import sys
import time
from collections.abc import Sequence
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


def build_admin_command(admin_args: Sequence[str]) -> str:
    """Build the remote `docker compose exec -T api nse-admin ...` shell command."""
    if not admin_args:
        raise ValueError("admin_args must be non-empty.")
    quoted_args = " ".join(shlex.quote(arg) for arg in admin_args)
    return (
        "docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env "
        f"exec -T api nse-admin {quoted_args}"
    )


def run_ssm_command(
    ssm_client: Any,
    instance_id: str,
    command: str,
    *,
    timeout_seconds: int = 120,
    poll_interval: float = 2.0,
) -> tuple[int, str, str]:
    """Execute a shell command over SSM Run Command and return `(exit_code, stdout, stderr)`."""
    send_resp = ssm_client.send_command(
        InstanceIds=[instance_id],
        DocumentName="AWS-RunShellScript",
        Comment="nse-admin",
        Parameters={"commands": ["set -euo pipefail", command]},
        TimeoutSeconds=timeout_seconds,
    )
    command_id = str(send_resp["Command"]["CommandId"])
    deadline = time.monotonic() + timeout_seconds + 15

    while True:
        try:
            inv = ssm_client.get_command_invocation(
                CommandId=command_id,
                InstanceId=instance_id,
            )
        except ClientError as exc:
            code = str(exc.response.get("Error", {}).get("Code", ""))
            if code == "InvocationDoesNotExist" and time.monotonic() < deadline:
                time.sleep(poll_interval)
                continue
            raise

        status = str(inv.get("Status", ""))
        stdout = str(inv.get("StandardOutputContent", ""))
        stderr = str(inv.get("StandardErrorContent", ""))
        response_code = int(inv.get("ResponseCode", 1))
        if status == "Success":
            return 0, stdout, stderr
        if status in {"Failed", "Cancelled", "TimedOut", "Cancelling"}:
            return (response_code if response_code != 0 else 1), stdout, stderr
        if time.monotonic() >= deadline:
            return 1, stdout, f"Timed out waiting for SSM command {command_id} (status={status})."
        time.sleep(poll_interval)


def run_admin_remote(
    admin_args: Sequence[str],
    *,
    instance_id: str | None = None,
    env_dir: Path = DEFAULT_ENV_DIR,
) -> int:
    """Validate arguments, authenticate, and run `nse-admin` on the EC2 node via SSM."""
    if not admin_args:
        print(
            'Usage: make admin ARGS="apikey create --owner agent-demo"',
            file=sys.stderr,
        )
        return 2

    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        target_id = instance_id or resolve_node_instance_id(session, env_dir=env_dir)
        ssm_client = session.client("ssm", region_name=AWS_REGION)
        cmd = build_admin_command(admin_args)
        exit_code, stdout, stderr = run_ssm_command(ssm_client, target_id, cmd)
    except (RuntimeError, ValueError, ClientError, BotoCoreError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if stdout:
        print(stdout, end="" if stdout.endswith("\n") else "\n")
    if stderr:
        print(stderr, end="" if stderr.endswith("\n") else "\n", file=sys.stderr)
    return exit_code


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run `nse-admin` on the remote EC2 node via SSM Run Command."
    )
    parser.add_argument(
        "--instance-id",
        default=None,
        help="Optional EC2 instance ID override.",
    )
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=DEFAULT_ENV_DIR,
        help="Path to the Terraform environment directory.",
    )
    parser.add_argument(
        "admin_args",
        nargs=argparse.REMAINDER,
        help="Arguments forwarded to `nse-admin` (prefix with `--`).",
    )
    args = parser.parse_args(argv)
    raw_args = list(args.admin_args)
    if raw_args and raw_args[0] == "--":
        raw_args = raw_args[1:]
    if len(raw_args) == 1 and " " in raw_args[0]:
        raw_args = shlex.split(raw_args[0])
    return run_admin_remote(
        raw_args,
        instance_id=args.instance_id,
        env_dir=args.env_dir,
    )


if __name__ == "__main__":
    raise SystemExit(main())
