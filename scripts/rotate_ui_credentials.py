"""Rotate the UI HTTP Basic-auth password in SSM and restart the Compose `api` service."""

from __future__ import annotations

import argparse
import os
import secrets
import shlex
import string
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
UI_PASSWORD_PARAM = "/nse/ui_basic_auth_password"
DEFAULT_PASSWORD_LENGTH = 32
PASSWORD_ALPHABET = string.ascii_letters + string.digits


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


def generate_ui_password(length: int = DEFAULT_PASSWORD_LENGTH) -> str:
    """Generate a cryptographically random alphanumeric password for UI Basic auth."""
    if length < 16:
        raise ValueError(f"Password length must be at least 16 characters (got {length}).")
    return "".join(secrets.choice(PASSWORD_ALPHABET) for _ in range(length))


def update_ssm_ui_password(
    ssm_client: Any,
    new_password: str,
    *,
    param_name: str = UI_PASSWORD_PARAM,
) -> None:
    """Overwrite the UI Basic-auth password SecureString parameter in SSM Parameter Store."""
    if not new_password:
        raise ValueError("new_password must be non-empty.")
    ssm_client.put_parameter(
        Name=param_name,
        Value=new_password,
        Type="SecureString",
        Overwrite=True,
    )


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


def build_remote_rotate_commands(
    *,
    ui_pass_param: str = UI_PASSWORD_PARAM,
    region: str = AWS_REGION,
) -> list[str]:
    """Build SSM shell commands to sync `/opt/nse/.env` from SSM and restart `api`."""
    q_region = shlex.quote(region)
    q_param = shlex.quote(ui_pass_param)
    script = f"""set -euo pipefail
set +x
NEW_UI_PASS="$(aws ssm get-parameter --region {q_region} --name {q_param} \\
  --with-decryption --query 'Parameter.Value' --output text)"
export NEW_UI_PASS
python3 - <<'PY_EOF'
import os

env_path = "/opt/nse/.env"
tmp_path = "/opt/nse/.env.tmp"
new_pass = os.environ["NEW_UI_PASS"]

lines = []
if os.path.exists(env_path):
    with open(env_path, "r", encoding="utf-8") as fh:
        lines = fh.read().splitlines()

updated = False
out_lines = []
for line in lines:
    if line.startswith("NSE_UI_BASIC_AUTH_PASSWORD="):
        out_lines.append(f"NSE_UI_BASIC_AUTH_PASSWORD={{new_pass}}")
        updated = True
    else:
        out_lines.append(line)

if not updated:
    out_lines.append(f"NSE_UI_BASIC_AUTH_PASSWORD={{new_pass}}")

fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w", encoding="utf-8") as fh:
    fh.write("\\n".join(out_lines) + "\\n")
os.chmod(tmp_path, 0o600)
os.replace(tmp_path, env_path)
PY_EOF
unset NEW_UI_PASS

docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env up -d api

API_CID="$(docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env ps -q api)"
for i in $(seq 1 30); do
  API_HEALTH="$(
    docker inspect --format '{{{{.State.Health.Status}}}}' "$API_CID" 2>/dev/null || echo starting
  )"
  if [ "$API_HEALTH" = "healthy" ]; then
    break
  fi
  if [ "$i" = "30" ]; then
    echo "API did not become healthy in time (status=$API_HEALTH)" >&2
    exit 1
  fi
  sleep 2
done
"""
    return [script]


def run_ssm_shell_command(
    ssm_client: Any,
    instance_id: str,
    commands: Sequence[str],
    *,
    comment: str = "nse-rotate-ui-credentials",
    timeout_seconds: int = 180,
    poll_interval: float = 2.0,
) -> tuple[str, str]:
    """Execute shell commands on `instance_id` via SSM Run Command and wait for completion."""
    send_resp = ssm_client.send_command(
        InstanceIds=[instance_id],
        DocumentName="AWS-RunShellScript",
        Comment=comment,
        Parameters={"commands": list(commands)},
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
        if status == "Success":
            return stdout, stderr
        if status in {"Failed", "Cancelled", "TimedOut", "Cancelling"}:
            raise RuntimeError(
                f"SSM command {command_id} failed on {instance_id} "
                f"(status={status}, exit_code={inv.get('ResponseCode')}):\n"
                f"--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
            )
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Timed out waiting for SSM command {command_id} on {instance_id} "
                f"(last status={status})."
            )
        time.sleep(poll_interval)


def run_rotate_ui_credentials(
    *,
    instance_id: str | None = None,
    env_dir: Path = DEFAULT_ENV_DIR,
    length: int = DEFAULT_PASSWORD_LENGTH,
    session: boto3.Session | None = None,
) -> int:
    """Rotate UI Basic-auth password in SSM, update `/opt/nse/.env`, and restart `api`."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        active_session = session or boto3.Session(profile_name=profile, region_name=AWS_REGION)
        ssm_client = active_session.client("ssm", region_name=AWS_REGION)
        new_password = generate_ui_password(length=length)
        update_ssm_ui_password(ssm_client, new_password)
        target_id = instance_id or resolve_node_instance_id(active_session, env_dir=env_dir)
        commands = build_remote_rotate_commands()
        run_ssm_shell_command(ssm_client, target_id, commands)
    except (RuntimeError, ValueError, ClientError, BotoCoreError) as exc:
        print(f"ERROR: Failed to rotate UI credentials: {exc}", file=sys.stderr)
        return 1

    print(
        f"Rotated {UI_PASSWORD_PARAM} in SSM, updated /opt/nse/.env on {target_id}, "
        "and restarted the api service."
    )
    print("Run `make ui-credentials` to read the updated credentials.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Rotate the UI Basic-auth password in SSM and restart the remote api container."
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
        "--length",
        type=int,
        default=DEFAULT_PASSWORD_LENGTH,
        help="Generated password length (default: 32).",
    )
    args = parser.parse_args(argv)
    return run_rotate_ui_credentials(
        instance_id=args.instance_id,
        env_dir=args.env_dir,
        length=args.length,
    )


if __name__ == "__main__":
    raise SystemExit(main())
