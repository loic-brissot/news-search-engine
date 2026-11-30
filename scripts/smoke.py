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
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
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
LIVE_QUEUE_NAMES: tuple[str, ...] = (
    "nse-process",
    "nse-article-fetch",
    "nse-index-live",
    "nse-index-backfill",
)
DLQ_NAMES: tuple[str, ...] = (
    "nse-process-dlq",
    "nse-article-fetch-dlq",
    "nse-index-live-dlq",
    "nse-index-backfill-dlq",
)
FRESHNESS_SLO_SECONDS: float = 900.0
QUEUE_AGE_SLO_SECONDS: float = 900.0
CLOUDFRONT_COMMENT = "news-search-engine public HTTPS entrypoint"
UI_USERNAME_PARAM = "/nse/ui_basic_auth_username"
UI_PASSWORD_PARAM = "/nse/ui_basic_auth_password"


@dataclass(frozen=True, slots=True)
class DlqStatus:
    """SQS DLQ depth snapshot."""

    queue_name: str
    visible: int
    not_visible: int

    @property
    def total(self) -> int:
        return self.visible + self.not_visible


@dataclass(frozen=True, slots=True)
class LiveQueueAge:
    """Oldest message age snapshot for a live SQS queue."""

    queue_name: str
    oldest_age_seconds: float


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


def evaluate_stats_response(
    status_code: int,
    payload: dict[str, Any] | None,
    *,
    max_pipeline_lag_seconds: float = FRESHNESS_SLO_SECONDS,
) -> tuple[float | None, float | None, int, list[str]]:
    """Validate authenticated `/v1/stats` freshness against the 15-minute SLO."""
    if status_code != 200:
        return None, None, 0, [f"/v1/stats returned HTTP {status_code}, expected 200."]
    if not isinstance(payload, dict) or not isinstance(payload.get("freshness"), dict):
        return None, None, 0, ["/v1/stats response JSON missing 'freshness' object."]

    freshness = payload["freshness"]
    sample_size = int(freshness.get("sample_size") or 0)
    raw_discovery = freshness.get("discovery_lag_p95_seconds")
    raw_pipeline = freshness.get("pipeline_lag_p95_seconds")
    discovery_p95 = float(raw_discovery) if raw_discovery is not None else None
    pipeline_p95 = float(raw_pipeline) if raw_pipeline is not None else None

    errors: list[str] = []
    if sample_size > 0 and pipeline_p95 is not None and pipeline_p95 > max_pipeline_lag_seconds:
        errors.append(
            f"/v1/stats freshness SLO breached: pipeline_lag_p95_seconds={pipeline_p95:.1f}s "
            f"(exceeds {max_pipeline_lag_seconds:.0f}s)."
        )
    return discovery_p95, pipeline_p95, sample_size, errors


def evaluate_ui_response(
    unauth_status_code: int,
    auth_status_code: int,
    has_form: bool,
) -> list[str]:
    """Validate that the search UI requires Basic auth (401) and renders behind it (200)."""
    errors: list[str] = []
    if unauth_status_code != 401:
        errors.append(
            f"UI / unauthenticated request returned HTTP {unauth_status_code}, expected 401."
        )
    if auth_status_code != 200:
        errors.append(f"Authenticated UI / returned HTTP {auth_status_code}, expected 200.")
    elif not has_form:
        errors.append("Authenticated UI / response did not contain the expected search form HTML.")
    return errors


def check_live_queue_ages(
    cloudwatch_client: Any,
    *,
    queue_names: tuple[str, ...] = LIVE_QUEUE_NAMES,
    max_age_seconds: float = QUEUE_AGE_SLO_SECONDS,
    now: datetime | None = None,
) -> tuple[list[LiveQueueAge], list[str]]:
    """Check `ApproximateAgeOfOldestMessage` <= 15 minutes across all 4 live SQS queues."""
    end_time = now.astimezone(UTC) if now is not None else datetime.now(UTC)
    start_time = end_time - timedelta(minutes=5)
    ages: list[LiveQueueAge] = []
    errors: list[str] = []

    for queue_name in queue_names:
        try:
            resp = cloudwatch_client.get_metric_statistics(
                Namespace="AWS/SQS",
                MetricName="ApproximateAgeOfOldestMessage",
                Dimensions=[{"Name": "QueueName", "Value": queue_name}],
                StartTime=start_time,
                EndTime=end_time,
                Period=60,
                Statistics=["Maximum"],
            )
            datapoints = resp.get("Datapoints", [])
            oldest_age = max(float(dp["Maximum"]) for dp in datapoints) if datapoints else 0.0
        except (ClientError, BotoCoreError, KeyError, ValueError) as exc:
            errors.append(f"Failed to inspect CloudWatch age for queue '{queue_name}': {exc}")
            continue

        ages.append(LiveQueueAge(queue_name=queue_name, oldest_age_seconds=oldest_age))
        if oldest_age > max_age_seconds:
            errors.append(
                f"Live queue '{queue_name}' oldest message age is {oldest_age:.1f}s "
                f"(exceeds {max_age_seconds:.0f}s SLO)."
            )

    return ages, errors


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

def _read_env_file(path):
    values = {}
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                values[k.strip()] = v.strip()
    except FileNotFoundError:
        pass
    return values

env_values = _read_env_file("/opt/nse/.env")
origin_verify_secret = env_values.get("NSE_ORIGIN_VERIFY_SECRET", "")
origin_headers = {"X-Origin-Verify": origin_verify_secret} if origin_verify_secret else {}

healthz_status = 0
healthz_payload = None
healthz_error = None
for attempt in range(10):
    try:
        healthz_req = urllib.request.Request(
            "http://127.0.0.1:8000/healthz",
            headers=dict(origin_headers),
        )
        with urllib.request.urlopen(healthz_req, timeout=5) as resp:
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

def call_api(path, token):
    headers = {"Authorization": f"Bearer {token}", **origin_headers}
    req = urllib.request.Request(
        f"http://127.0.0.1:8000{path}",
        headers=headers,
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
    search_status, search_payload, search_error = call_api("/v1/search?q=news", api_key)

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
            search_status, search_payload, search_error = call_api("/v1/search?q=news", api_key)
    else:
        search_error = f"Failed to create smoke API key: {create_proc.stderr.strip()}"

stats_status = 0
stats_payload = None
stats_error = None
if api_key:
    stats_status, stats_payload, stats_error = call_api(
        "/v1/stats?freshness_window_hours=1", api_key
    )
else:
    stats_error = "No smoke API key available for /v1/stats."

ui_user = env_values.get("NSE_UI_BASIC_AUTH_USERNAME", "")
ui_pass = env_values.get("NSE_UI_BASIC_AUTH_PASSWORD", "")

ui_unauth_status = 0
ui_status = 0
ui_has_form = False
ui_error = None

try:
    ui_unauth_req = urllib.request.Request(
        "http://127.0.0.1:8000/",
        headers=dict(origin_headers),
    )
    with urllib.request.urlopen(ui_unauth_req, timeout=10) as resp:
        ui_unauth_status = resp.status
except urllib.error.HTTPError as exc:
    ui_unauth_status = exc.code
except Exception as exc:
    ui_unauth_status = 0
    ui_error = str(exc)

if ui_user and ui_pass:
    import base64
    token = base64.b64encode(f"{ui_user}:{ui_pass}".encode("utf-8")).decode("ascii")
    ui_req = urllib.request.Request(
        "http://127.0.0.1:8000/",
        headers={"Authorization": f"Basic {token}", **origin_headers},
    )
    try:
        with urllib.request.urlopen(ui_req, timeout=10) as resp:
            ui_status = resp.status
            ui_body = resp.read().decode("utf-8", errors="replace")
            ui_has_form = ('name="q"' in ui_body) and ("News Search Engine" in ui_body)
    except urllib.error.HTTPError as exc:
        ui_status = exc.code
        ui_error = str(exc)
    except Exception as exc:
        ui_status = 0
        ui_error = str(exc)
else:
    ui_error = "Missing NSE_UI_BASIC_AUTH_USERNAME or NSE_UI_BASIC_AUTH_PASSWORD in /opt/nse/.env."

def _compact_compose_raw(raw):
    rows = _parse_ps(raw)
    return json.dumps([
        {
            "Service": r.get("Service"),
            "State": r.get("State"),
            "Health": r.get("Health"),
        }
        for r in rows
    ])


def _compact_search_payload(payload):
    if isinstance(payload, dict) and isinstance(payload.get("results"), list):
        return {"results": [{} for _ in payload["results"]]}
    return payload


def _compact_stats_payload(payload):
    if isinstance(payload, dict) and isinstance(payload.get("freshness"), dict):
        return {"freshness": payload["freshness"]}
    return payload


print(json.dumps({
    "compose_ps_returncode": ps_proc.returncode,
    "compose_ps_stderr": ps_proc.stderr.strip(),
    "compose_ps_raw": _compact_compose_raw(compose_raw),
    "healthz_status": healthz_status,
    "healthz_payload": healthz_payload,
    "healthz_error": healthz_error,
    "search_status": search_status,
    "search_payload": _compact_search_payload(search_payload),
    "search_error": search_error,
    "stats_status": stats_status,
    "stats_payload": _compact_stats_payload(stats_payload),
    "stats_error": stats_error,
    "ui_unauth_status": ui_unauth_status,
    "ui_status": ui_status,
    "ui_has_form": ui_has_form,
    "ui_error": ui_error,
    "smoke_api_key": api_key,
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
    cloudwatch_client: Any | None = None,
    expected_version: str | None = None,
    require_results: bool = False,
) -> tuple[bool, list[str], list[str]]:
    """Evaluate remote probe payload, SQS DLQs, and live queue ages."""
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

    stats_status = int(probe.get("stats_status") or 0)
    stats_payload = probe.get("stats_payload")
    discovery_p95, pipeline_p95, sample_size, stats_errors = evaluate_stats_response(
        stats_status,
        stats_payload,
    )
    if probe.get("stats_error") and stats_errors:
        stats_errors.append(f"/v1/stats detail: {probe['stats_error']}")
    errors.extend(stats_errors)
    if not stats_errors:
        disc_str = f"{discovery_p95:.1f}s" if discovery_p95 is not None else "n/a"
        pipe_str = f"{pipeline_p95:.1f}s" if pipeline_p95 is not None else "n/a"
        info.append(
            f"[OK] Authenticated /v1/stats HTTP 200 sample_size={sample_size} "
            f"discovery_lag_p95_seconds={disc_str} pipeline_lag_p95_seconds={pipe_str}"
        )

    ui_unauth_status = int(probe.get("ui_unauth_status") or 0)
    ui_status = int(probe.get("ui_status") or 0)
    ui_has_form = bool(probe.get("ui_has_form"))
    ui_errors = evaluate_ui_response(ui_unauth_status, ui_status, ui_has_form)
    if probe.get("ui_error") and ui_errors:
        ui_errors.append(f"UI / detail: {probe['ui_error']}")
    errors.extend(ui_errors)
    if not ui_errors:
        info.append("[OK] UI / behind Basic auth HTTP 401 (unauth) -> HTTP 200 (auth)")

    dlq_statuses, dlq_errors = check_dlqs(sqs_client)
    errors.extend(dlq_errors)
    if not dlq_errors:
        summary = ", ".join(f"{d.queue_name}=0" for d in dlq_statuses)
        info.append(f"[OK] All 4 DLQs empty ({summary})")

    if cloudwatch_client is not None:
        queue_ages, age_errors = check_live_queue_ages(cloudwatch_client)
        errors.extend(age_errors)
        if not age_errors:
            age_summary = ", ".join(
                f"{q.queue_name}={q.oldest_age_seconds:.0f}s" for q in queue_ages
            )
            info.append(f"[OK] All 4 live queues oldest message <= 900s ({age_summary})")

    return (len(errors) == 0), info, errors


def resolve_public_base_url(
    session: boto3.Session,
    *,
    env_dir: Path = DEFAULT_ENV_DIR,
) -> str | None:
    """Resolve CloudFront `public_base_url` from Terraform outputs or CloudFront API."""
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
    return None


def resolve_node_public_host(
    session: boto3.Session,
    *,
    instance_id: str,
    env_dir: Path = DEFAULT_ENV_DIR,
) -> str | None:
    """Resolve the EC2 node's public IP/DNS from Terraform outputs or EC2 API."""
    proc = subprocess.run(
        ["terraform", f"-chdir={env_dir}", "output", "-raw", "node_public_ip"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    candidate = proc.stdout.strip()
    if proc.returncode == 0 and candidate and not candidate.startswith(("╷", "No outputs")):
        return candidate

    ec2 = session.client("ec2", region_name=AWS_REGION)
    resp: dict[str, Any] = ec2.describe_instances(InstanceIds=[instance_id])
    for reservation in resp.get("Reservations", []):
        for inst in reservation.get("Instances", []):
            dns = str(inst.get("PublicDnsName") or "").strip()
            ip = str(inst.get("PublicIpAddress") or "").strip()
            if dns or ip:
                return dns or ip
    return None


def fetch_ui_credentials(ssm_client: Any) -> tuple[str, str]:
    """Fetch decrypted UI Basic-auth username and password from SSM Parameter Store."""
    username_resp = ssm_client.get_parameter(Name=UI_USERNAME_PARAM, WithDecryption=True)
    password_resp = ssm_client.get_parameter(Name=UI_PASSWORD_PARAM, WithDecryption=True)
    return str(username_resp["Parameter"]["Value"]), str(password_resp["Parameter"]["Value"])


def probe_public_endpoint(
    public_base_url: str,
    *,
    api_key: str,
    ui_username: str,
    ui_password: str,
    direct_origin_host: str | None = None,
    http_opener: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """Probe the public CloudFront HTTPS endpoint and verify direct origin is blocked."""
    opener = http_opener or urllib.request.urlopen
    base = public_base_url.rstrip("/")

    def _request(
        url: str,
        *,
        headers: dict[str, str] | None = None,
        timeout: float = 10.0,
    ) -> tuple[int, str, str | None]:
        req = urllib.request.Request(url, headers=headers or {})
        try:
            with opener(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                return int(resp.status), body, None
        except urllib.error.HTTPError as exc:
            return int(exc.code), "", str(exc)
        except Exception as exc:
            return 0, "", str(exc)

    hz_status, hz_body, hz_err = _request(f"{base}/healthz")
    hz_payload: dict[str, Any] | None = None
    if hz_body:
        try:
            loaded_hz = json.loads(hz_body)
            if isinstance(loaded_hz, dict):
                hz_payload = loaded_hz
        except json.JSONDecodeError as exc:
            hz_err = f"Invalid JSON from /healthz: {exc}"

    search_unauth_status, _su_body, search_unauth_err = _request(f"{base}/v1/search?q=news")

    search_status = 0
    search_payload: dict[str, Any] | None = None
    search_err: str | None = None
    if api_key:
        search_status, search_body, search_err = _request(
            f"{base}/v1/search?q=news",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        if search_body:
            try:
                loaded_search = json.loads(search_body)
                if isinstance(loaded_search, dict):
                    search_payload = loaded_search
            except json.JSONDecodeError as exc:
                search_err = f"Invalid JSON from /v1/search: {exc}"
    else:
        search_err = "Missing smoke API key for public /v1/search check."

    ui_unauth_status, _uu_body, ui_unauth_err = _request(f"{base}/")

    ui_status = 0
    ui_has_form = False
    ui_err: str | None = None
    if ui_username and ui_password:
        token = base64.b64encode(f"{ui_username}:{ui_password}".encode()).decode("ascii")
        ui_status, ui_body, ui_err = _request(
            f"{base}/",
            headers={"Authorization": f"Basic {token}"},
        )
        if ui_status == 200:
            ui_has_form = ('name="q"' in ui_body) and ("News Search Engine" in ui_body)
    else:
        ui_err = "Missing UI Basic-auth credentials in SSM."

    direct_checked = False
    direct_blocked = False
    direct_status: int | None = None
    direct_detail: str | None = None
    if direct_origin_host:
        direct_checked = True
        origin_req = urllib.request.Request(f"http://{direct_origin_host}:8000/healthz")
        try:
            with opener(origin_req, timeout=3.0) as resp:
                direct_status = int(resp.status)
                direct_blocked = False
        except urllib.error.HTTPError as exc:
            direct_status = int(exc.code)
            direct_blocked = direct_status == 403
            direct_detail = f"HTTP {direct_status}"
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            direct_blocked = True
            direct_detail = str(exc)

    return {
        "public_base_url": base,
        "healthz_status": hz_status,
        "healthz_payload": hz_payload,
        "healthz_error": hz_err,
        "search_unauth_status": search_unauth_status,
        "search_unauth_error": search_unauth_err,
        "search_status": search_status,
        "search_payload": search_payload,
        "search_error": search_err,
        "ui_unauth_status": ui_unauth_status,
        "ui_unauth_error": ui_unauth_err,
        "ui_status": ui_status,
        "ui_has_form": ui_has_form,
        "ui_error": ui_err,
        "direct_origin_host": direct_origin_host,
        "direct_origin_checked": direct_checked,
        "direct_origin_blocked": direct_blocked,
        "direct_origin_status": direct_status,
        "direct_origin_detail": direct_detail,
    }


def evaluate_public_probe(
    public_probe: dict[str, Any],
    *,
    expected_version: str | None = None,
    require_results: bool = False,
) -> tuple[list[str], list[str]]:
    """Evaluate public CloudFront HTTPS and direct-origin blocking probe results."""
    info: list[str] = []
    errors: list[str] = []
    base = str(public_probe.get("public_base_url") or "")

    hz_status = int(public_probe.get("healthz_status") or 0)
    hz_payload = public_probe.get("healthz_payload")
    hz_errors = evaluate_healthz_response(hz_status, hz_payload, expected_version=expected_version)
    if public_probe.get("healthz_error") and hz_errors:
        hz_errors.append(f"CloudFront /healthz detail: {public_probe['healthz_error']}")
    errors.extend(f"CloudFront {e}" for e in hz_errors)
    if not hz_errors and isinstance(hz_payload, dict):
        info.append(
            f"[OK] CloudFront {base}/healthz HTTP 200 status={hz_payload.get('status')} "
            f"version={hz_payload.get('version')}"
        )

    search_unauth_status = int(public_probe.get("search_unauth_status") or 0)
    if search_unauth_status != 401:
        detail = public_probe.get("search_unauth_error")
        msg = (
            f"CloudFront /v1/search without Bearer returned HTTP {search_unauth_status}, "
            "expected 401."
        )
        if detail:
            msg = f"{msg} ({detail})"
        errors.append(msg)
    else:
        info.append(f"[OK] CloudFront {base}/v1/search without Bearer HTTP 401")

    search_status = int(public_probe.get("search_status") or 0)
    search_payload = public_probe.get("search_payload")
    hits, search_errors = evaluate_search_response(
        search_status,
        search_payload,
        require_results=require_results,
    )
    if public_probe.get("search_error") and search_errors:
        search_errors.append(f"CloudFront /v1/search detail: {public_probe['search_error']}")
    errors.extend(f"CloudFront {e}" for e in search_errors)
    if not search_errors:
        info.append(f"[OK] CloudFront {base}/v1/search?q=news (Bearer) HTTP 200 hits={hits}")

    ui_unauth_status = int(public_probe.get("ui_unauth_status") or 0)
    ui_status = int(public_probe.get("ui_status") or 0)
    ui_has_form = bool(public_probe.get("ui_has_form"))
    ui_errors = evaluate_ui_response(ui_unauth_status, ui_status, ui_has_form)
    if public_probe.get("ui_error") and ui_errors:
        ui_errors.append(f"CloudFront UI / detail: {public_probe['ui_error']}")
    errors.extend(f"CloudFront {e}" for e in ui_errors)
    if not ui_errors:
        info.append(
            f"[OK] CloudFront {base}/ UI behind Basic auth HTTP 401 (unauth) -> HTTP 200 (auth)"
        )

    if public_probe.get("direct_origin_checked"):
        host = str(public_probe.get("direct_origin_host") or "")
        if public_probe.get("direct_origin_blocked"):
            detail = public_probe.get("direct_origin_detail") or "blocked"
            info.append(
                f"[OK] Direct origin http://{host}:8000/healthz without X-Origin-Verify "
                f"rejected ({detail})"
            )
        else:
            status = public_probe.get("direct_origin_status")
            errors.append(
                f"Direct origin http://{host}:8000/healthz without X-Origin-Verify "
                f"unexpectedly returned HTTP {status}."
            )

    return info, errors


def run_smoke(
    *,
    instance_id: str | None = None,
    expected_version: str | None = None,
    require_results: bool = False,
    public_url: str | None = None,
    env_dir: Path = DEFAULT_ENV_DIR,
    session: boto3.Session | None = None,
) -> int:
    """Authenticate and run post-deploy smoke checks against EC2 node, CloudFront, and SQS DLQs."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        active_session = session or boto3.Session(profile_name=profile, region_name=AWS_REGION)
        target_id = instance_id or resolve_node_instance_id(active_session, env_dir=env_dir)
        ssm_client = active_session.client("ssm", region_name=AWS_REGION)
        sqs_client = active_session.client("sqs", region_name=AWS_REGION)
        cloudwatch_client = active_session.client("cloudwatch", region_name=AWS_REGION)
        probe = run_ssm_probe(ssm_client, target_id)
    except (RuntimeError, ClientError, BotoCoreError, json.JSONDecodeError) as exc:
        print(f"ERROR: Smoke check execution failed: {exc}", file=sys.stderr)
        return 1

    passed, info_lines, errors = evaluate_probe_and_dlqs(
        probe,
        sqs_client,
        cloudwatch_client=cloudwatch_client,
        expected_version=expected_version,
        require_results=require_results,
    )

    try:
        resolved_public_url = public_url or resolve_public_base_url(active_session, env_dir=env_dir)
        if resolved_public_url:
            ui_user, ui_pass = fetch_ui_credentials(ssm_client)
            direct_host = resolve_node_public_host(
                active_session,
                instance_id=target_id,
                env_dir=env_dir,
            )
            pub_probe = probe_public_endpoint(
                resolved_public_url,
                api_key=str(probe.get("smoke_api_key") or ""),
                ui_username=ui_user,
                ui_password=ui_pass,
                direct_origin_host=direct_host,
            )
            pub_info, pub_errors = evaluate_public_probe(
                pub_probe,
                expected_version=expected_version,
                require_results=require_results,
            )
            info_lines.extend(pub_info)
            errors.extend(pub_errors)
            passed = passed and (len(pub_errors) == 0)
        else:
            info_lines.append(
                "[SKIP] CloudFront public_base_url not resolved; skipping public HTTPS checks."
            )
    except (RuntimeError, ClientError, BotoCoreError, KeyError) as exc:
        passed = False
        errors.append(f"Public CloudFront smoke check failed: {exc}")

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
        "--public-url",
        default=None,
        help="Optional CloudFront public HTTPS base URL override.",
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
        public_url=args.public_url,
        env_dir=args.env_dir,
    )


if __name__ == "__main__":
    raise SystemExit(main())
