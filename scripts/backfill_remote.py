"""Execute `nse backfill prepare` then `nse backfill run` as a 1-vCPU one-off container via SSM."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from admin_remote import (  # type: ignore[import-not-found]  # noqa: E402
    AWS_REGION,
    DEFAULT_ENV_DIR,
    REPO_ROOT,
    ensure_aws_profile,
    resolve_node_instance_id,
    run_ssm_command,
)


def build_backfill_command(days: int) -> str:
    """Build the remote `docker compose run --rm backfill` command sequence (1 vCPU cap)."""
    if isinstance(days, bool) or days < 1:
        raise ValueError(f"days must be >= 1, got {days!r}")
    compose_base = "docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env"
    return (
        f"{compose_base} run --rm backfill backfill prepare --days {days} && "
        f"{compose_base} run --rm backfill backfill run"
    )


def run_backfill_remote(
    days: int,
    *,
    instance_id: str | None = None,
    env_dir: Path = DEFAULT_ENV_DIR,
    timeout_seconds: int = 3600,
) -> int:
    """Validate arguments, authenticate, and run backfill on the EC2 node via SSM."""
    if isinstance(days, bool) or days < 1:
        print(f"ERROR: --days must be >= 1 (got {days!r}).", file=sys.stderr)
        return 2

    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        target_id = instance_id or resolve_node_instance_id(session, env_dir=env_dir)
        ssm_client = session.client("ssm", region_name=AWS_REGION)
        cmd = build_backfill_command(days)
        exit_code, stdout, stderr = run_ssm_command(
            ssm_client,
            target_id,
            cmd,
            timeout_seconds=timeout_seconds,
        )
    except (RuntimeError, ValueError, ClientError, BotoCoreError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if stdout:
        print(stdout, end="" if stdout.endswith("\n") else "\n")
    if stderr:
        print(stderr, end="" if stderr.endswith("\n") else "\n", file=sys.stderr)
    return int(exit_code)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run `nse backfill prepare` then `nse backfill run` on the EC2 node."
    )
    parser.add_argument(
        "--days",
        type=int,
        default=2,
        help="Number of complete UTC days of CC-NEWS to backfill (default: 2).",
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
    args = parser.parse_args(argv)
    return run_backfill_remote(
        args.days,
        instance_id=args.instance_id,
        env_dir=args.env_dir,
    )


if __name__ == "__main__":
    raise SystemExit(main())
