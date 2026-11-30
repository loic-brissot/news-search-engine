"""Post-deploy smoke checks: Compose health, /healthz, /v1/search, and empty DLQs."""

from __future__ import annotations

import argparse
import base64
import json
import os
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
DEFAULT_ENV_DIR = REPO_ROOT / "infra" / "envs" / "dev"
REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"

EXPECTED_COMPOSE_SERVICES: tuple[str, ...] = (
    "postgres",
    "feed-poller",
    "article-fetcher",
    "processor",
    "indexer",
    "lake-committer",
    "api",
)
HEALTHCHECK_REQUIRED_SERVICES: frozenset[str] = frozenset({"postgres", "api"})
DLQ_NAMES: tuple[str, ...] = (
    "nse-process-dlq",
    "nse-article-fetch-dlq",
    "nse-index-live-dlq",
    "nse-index-backfill-dlq",
)


@dataclass(frozen=True, slots=True)
class DlqStatus:
    """SQS DLQ depth snapshot."""

    queue_name: str
    visible: int
    not_visible: int

    @property
    def total(self) -> int:
        return self.visible + self.not_visible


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


def parse_compose_ps_json(raw_output: str) -> list[dict[str, Any]]:
    """Parse `docker compose ps --format json` output (supports NDJSON and JSON arrays)."""
    stripped = raw_output.strip()
    if not stripped:
        return []
    if stripped.startswith("["):
        loaded = json.loads(stripped)
        return [dict(item) for item in loaded]
    rows: list[dict[str, Any]] = []
    for line in stripped.splitlines():
        line_stripped = line.strip()
        if line_stripped:
            rows.append(dict(json.loads(line_stripped)))
    return rows


def evaluate_compose_services(
    containers: list[dict[str, Any]],
    *,
    expected_services: tuple[str, ...] = EXPECTED_COMPOSE_SERVICES,
    healthcheck_services: frozenset[str] = HEALTHCHECK_REQUIRED_SERVICES,
) -> list[str]:
    """Return diagnostic error strings for missing, stopped, or unhealthy Compose services."""
    by_service: dict[str, dict[str, Any]] = {}
    for entry in containers:
        service_name = str(entry.get("Service") or "").strip()
        if service_name:
            by_service[service_name] = entry

    errors: list[str] = []
    for service in expected_services:
        matched = by_service.get(service)
        if matched is None:
            errors.append(f"Compose service '{service}' is missing (not running).")
            continue
        state = str(matched.get("State") or "").strip().lower()
        health = str(matched.get("Health") or "").strip().lower()
        if state != "running":
            errors.append(f"Compose service '{service}' state is '{state}', expected 'running'.")
        if service in healthcheck_services and health != "healthy":
            errors.append(
                f"Compose service '{service}' health is '{health or 'none'}', expected 'healthy'."
            )
    return errors


def evaluate_healthz_response(
    status_code: int,
    payload: dict[str, Any] | None,
    *,
    expected_version: str | None = None,
) -> list[str]:
    """Validate `/healthz` HTTP status, status field, and optional version."""
    errors: list[str] = []
    if status_code != 200:
        errors.append(f"/healthz returned HTTP {status_code}, expected 200.")
        return errors
    if not isinstance(payload, dict):
        errors.append("/healthz did not return a JSON object.")
        return errors
    if payload.get("status") != "ok":
        errors.append(f"/healthz status is {payload.get('status')!r}, expected 'ok'.")
    if expected_version is not None and payload.get("version") != expected_version:
        errors.append(
            f"/healthz version is {payload.get('version')!r}, expected {expected_version!r}."
        )
    return errors


def evaluate_search_response(
    status_code: int,
    payload: dict[str, Any] | None,
    *,
    require_results: bool = False,
) -> tuple[int, list[str]]:
    """Validate authenticated `/v1/search` response; return `(hit_count, errors)`."""
    if status_code != 200:
        return 0, [f"/v1/search returned HTTP {status_code}, expected 200."]
    if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
        return 0, ["/v1/search response JSON missing 'results' list."]
    hits = len(payload["results"])
    if require_results and hits < 1:
        return hits, ["/v1/search returned 0 results (--require-results is enabled)."]
    return hits, []


def check_dlqs(
    sqs_client: Any,
    *,
    dlq_names: tuple[str, ...] = DLQ_NAMES,
) -> tuple[list[DlqStatus], list[str]]:
    """Query SQS DLQ depth attributes and return `(statuses, errors)`."""
    statuses: list[DlqStatus] = []
    errors: list[str] = []
    for queue_name in dlq_names:
        try:
            url = str(sqs_client.get_queue_url(QueueName=queue_name)["QueueUrl"])
            attrs = sqs_client.get_queue_attributes(
                QueueUrl=url,
                AttributeNames=[
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesNotVisible",
                ],
            )["Attributes"]
            visible = int(attrs.get("ApproximateNumberOfMessages", "0"))
            not_visible = int(attrs.get("ApproximateNumberOfMessagesNotVisible", "0"))
        except (ClientError, BotoCoreError, KeyError, ValueError) as exc:
            errors.append(f"Failed to inspect DLQ '{queue_name}': {exc}")
            continue

        status = DlqStatus(queue_name=queue_name, visible=visible, not_visible=not_visible)
        statuses.append(status)
        if status.total > 0:
            errors.append(
                f"DLQ '{queue_name}' is not empty (visible={visible}, not_visible={not_visible})."
            )
    return statuses, errors


def _build_remote_probe_python() -> str:
    """Return an inline Python script executed on the EC2 node to probe Compose & HTTP API."""
    return r"""
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

def run_cmd(args):
    return subprocess.run(args, capture_output=True, text=True, check=False)

compose_base = ["docker", "compose", "-f", "/opt/nse/compose.yaml", "--env-file", "/opt/nse/.env"]

healthz_status = 0
healthz_payload = None
healthz_error = None
for attempt in range(10):
    try:
        with urllib.request.urlopen("http://127.0.0.1:8000/healthz", timeout=5) as resp:
            healthz_status = resp.status
            healthz_payload = json.loads(resp.read().decode("utf-8"))
            healthz_error = None
            break
    except urllib.error.HTTPError as exc:
        healthz_status = exc.code
        healthz_error = str(exc)
    except Exception as exc:
        healthz_status = 0
        healthz_error = str(exc)
    if attempt < 9:
        time.sleep(3)

def _parse_ps(raw):
    text = raw.strip()
    if not text:
        return []
    if text.startswith("["):
        return json.loads(text)
    return [json.loads(line) for line in text.splitlines() if line.strip()]

ps_proc = run_cmd([*compose_base, "ps", "--format", "json"])
compose_raw = ps_proc.stdout if ps_proc.returncode == 0 else ""
for attempt in range(18):
    rows = _parse_ps(compose_raw)
    by_svc = {str(r.get("Service") or "").strip(): r for r in rows}
    if (
        by_svc.get("postgres", {}).get("Health", "").lower() == "healthy"
        and by_svc.get("api", {}).get("Health", "").lower() == "healthy"
    ):
        break
    if attempt < 17:
        time.sleep(2)
        ps_proc = run_cmd([*compose_base, "ps", "--format", "json"])
        compose_raw = ps_proc.stdout if ps_proc.returncode == 0 else ""

key_path = "/opt/nse/.smoke_api_key"
api_key = ""
try:
    with open(key_path, "r", encoding="utf-8") as fh:
        api_key = fh.read().strip()
except FileNotFoundError:
    api_key = ""

def call_search(token):
    req = urllib.request.Request(
        "http://127.0.0.1:8000/v1/search?q=news",
        headers={"Authorization": f"Bearer {token}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8")), None
    except urllib.error.HTTPError as exc:
        return exc.code, None, str(exc)
    except Exception as exc:
        return 0, None, str(exc)

search_status = 0
search_payload = None
search_error = None
if api_key:
    search_status, search_payload, search_error = call_search(api_key)

if not api_key or search_status == 401:
    create_proc = run_cmd(
        [
            *compose_base,
            "exec",
            "-T",
            "api",
            "nse-admin",
            "apikey",
            "create",
            "--owner",
            "nse-smoke",
            "--json",
        ]
    )
    if create_proc.returncode == 0:
        created = json.loads(create_proc.stdout)
        api_key = str(created.get("api_key", "")).strip()
        if api_key:
            import os
            fd = os.open(key_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(api_key + "\n")
            search_status, search_payload, search_error = call_search(api_key)
    else:
        search_error = f"Failed to create smoke API key: {create_proc.stderr.strip()}"

print(json.dumps({
    "compose_ps_returncode": ps_proc.returncode,
    "compose_ps_stderr": ps_proc.stderr.strip(),
    "compose_ps_raw": compose_raw,
    "healthz_status": healthz_status,
    "healthz_payload": healthz_payload,
    "healthz_error": healthz_error,
    "search_status": search_status,
    "search_payload": search_payload,
    "search_error": search_error,
}))
""".strip()


def run_ssm_probe(
    ssm_client: Any,
    instance_id: str,
    *,
    timeout_seconds: int = 120,
    poll_interval: float = 2.0,
) -> dict[str, Any]:
    """Run the remote smoke probe via SSM Run Command and return parsed JSON output."""
    probe_b64 = base64.b64encode(_build_remote_probe_python().encode("utf-8")).decode("ascii")
    shell_cmd = f"set -euo pipefail; echo {shlex.quote(probe_b64)} | base64 -d | python3 -"
    send_resp = ssm_client.send_command(
        InstanceIds=[instance_id],
        DocumentName="AWS-RunShellScript",
        Comment="nse-smoke",
        Parameters={"commands": [shell_cmd]},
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
            result: dict[str, Any] = json.loads(stdout.strip())
            return result
        if status in {"Failed", "Cancelled", "TimedOut", "Cancelling"}:
            raise RuntimeError(
                f"Smoke SSM probe failed on {instance_id} "
                f"(status={status}, exit_code={inv.get('ResponseCode')}):\n"
                f"--- stdout ---\n{stdout}\n--- stderr ---\n{stderr}"
            )
        if time.monotonic() >= deadline:
            raise RuntimeError(
                f"Timed out waiting for smoke SSM probe {command_id} (last status={status})."
            )
        time.sleep(poll_interval)


def evaluate_probe_and_dlqs(
    probe: dict[str, Any],
    sqs_client: Any,
    *,
    expected_version: str | None = None,
    require_results: bool = False,
) -> tuple[bool, list[str], list[str]]:
    """Evaluate remote probe payload and SQS DLQs; return `(passed, info_lines, errors)`."""
    errors: list[str] = []
    info: list[str] = []

    if probe.get("compose_ps_returncode", 1) != 0:
        errors.append(
            f"`docker compose ps` failed: {probe.get('compose_ps_stderr') or 'unknown error'}"
        )
    else:
        containers = parse_compose_ps_json(str(probe.get("compose_ps_raw") or ""))
        compose_errors = evaluate_compose_services(containers)
        errors.extend(compose_errors)
        if not compose_errors:
            info.append(
                f"[OK] Compose services running & healthy: {', '.join(EXPECTED_COMPOSE_SERVICES)}"
            )

    healthz_status = int(probe.get("healthz_status") or 0)
    healthz_payload = probe.get("healthz_payload")
    healthz_errors = evaluate_healthz_response(
        healthz_status,
        healthz_payload,
        expected_version=expected_version,
    )
    if probe.get("healthz_error") and healthz_errors:
        healthz_errors.append(f"/healthz detail: {probe['healthz_error']}")
    errors.extend(healthz_errors)
    if not healthz_errors and isinstance(healthz_payload, dict):
        info.append(
            f"[OK] /healthz HTTP 200 status={healthz_payload.get('status')} "
            f"version={healthz_payload.get('version')}"
        )

    search_status = int(probe.get("search_status") or 0)
    search_payload = probe.get("search_payload")
    hits, search_errors = evaluate_search_response(
        search_status,
        search_payload,
        require_results=require_results,
    )
    if probe.get("search_error") and search_errors:
        search_errors.append(f"/v1/search detail: {probe['search_error']}")
    errors.extend(search_errors)
    if not search_errors:
        info.append(f"[OK] Authenticated /v1/search?q=news HTTP 200 hits={hits}")

    dlq_statuses, dlq_errors = check_dlqs(sqs_client)
    errors.extend(dlq_errors)
    if not dlq_errors:
        summary = ", ".join(f"{d.queue_name}=0" for d in dlq_statuses)
        info.append(f"[OK] All 4 DLQs empty ({summary})")

    return (len(errors) == 0), info, errors


def run_smoke(
    *,
    instance_id: str | None = None,
    expected_version: str | None = None,
    require_results: bool = False,
    env_dir: Path = DEFAULT_ENV_DIR,
    session: boto3.Session | None = None,
) -> int:
    """Authenticate and run post-deploy smoke checks against EC2 node and SQS DLQs."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        active_session = session or boto3.Session(profile_name=profile, region_name=AWS_REGION)
        target_id = instance_id or resolve_node_instance_id(active_session, env_dir=env_dir)
        ssm_client = active_session.client("ssm", region_name=AWS_REGION)
        sqs_client = active_session.client("sqs", region_name=AWS_REGION)
        probe = run_ssm_probe(ssm_client, target_id)
    except (RuntimeError, ClientError, BotoCoreError, json.JSONDecodeError) as exc:
        print(f"ERROR: Smoke check execution failed: {exc}", file=sys.stderr)
        return 1

    passed, info_lines, errors = evaluate_probe_and_dlqs(
        probe,
        sqs_client,
        expected_version=expected_version,
        require_results=require_results,
    )
    for line in info_lines:
        print(line)
    for err in errors:
        print(f"[FAIL] {err}", file=sys.stderr)

    return 0 if passed else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run post-deploy smoke tests against EC2 Compose services, API, and DLQs."
    )
    parser.add_argument(
        "--instance-id",
        default=None,
        help="Optional EC2 instance ID override.",
    )
    parser.add_argument(
        "--expected-version",
        default=None,
        help="Optional expected version string returned by /healthz.",
    )
    parser.add_argument(
        "--require-results",
        action="store_true",
        help="Fail if /v1/search?q=news returns fewer than 1 result.",
    )
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=DEFAULT_ENV_DIR,
        help="Path to the Terraform environment directory.",
    )
    args = parser.parse_args(argv)
    return run_smoke(
        instance_id=args.instance_id,
        expected_version=args.expected_version,
        require_results=args.require_results,
        env_dir=args.env_dir,
    )


if __name__ == "__main__":
    raise SystemExit(main())
