"""Deploy or roll back News Search Engine on the EC2 node via ECR, Terraform, and SSM."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
import tomllib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
import yaml
from botocore.exceptions import BotoCoreError, ClientError

from nse.config import validate_retention_config

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
DEFAULT_ENV_DIR = REPO_ROOT / "infra" / "envs" / "dev"
DEFAULT_COMPOSE_PATH = REPO_ROOT / "deploy" / "compose.yaml"
REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"
_SEMVER_TAG_RE = re.compile(r"^v(\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?)$")
_COMPOSE_DEFAULT_RE = re.compile(r"^\$\{[A-Za-z0-9_]+:-([^}]+)\}$")


def _parse_compose_int_setting(
    compose_env: Mapping[str, Any],
    var_name: str,
    *,
    default: int,
    env: Mapping[str, str],
) -> int:
    raw_env = env.get(var_name)
    if raw_env is not None and raw_env.strip():
        try:
            return int(raw_env.strip())
        except ValueError as exc:
            raise ValueError(f"{var_name} must be an integer, got {raw_env!r}") from exc

    raw_compose = compose_env.get(var_name)
    if raw_compose is None:
        return default
    if isinstance(raw_compose, int) and not isinstance(raw_compose, bool):
        return raw_compose

    text = str(raw_compose).strip()
    match = _COMPOSE_DEFAULT_RE.match(text)
    if match:
        text = match.group(1).strip()
    try:
        return int(text)
    except ValueError as exc:
        raise ValueError(
            f"Compose {var_name} must resolve to an integer, got {raw_compose!r}"
        ) from exc


def validate_deploy_retention(
    compose_path: Path = DEFAULT_COMPOSE_PATH,
    *,
    env: Mapping[str, str] | None = None,
) -> tuple[int, int]:
    """Validate that body retention >= serving window before deploying (§4.4, §6)."""
    target_env = os.environ if env is None else env
    compose_data = yaml.safe_load(compose_path.read_text(encoding="utf-8")) or {}
    compose_env = compose_data.get("x-nse-env") or {}
    body_days = _parse_compose_int_setting(
        compose_env,
        "NSE_LAKE_BODIES_RETENTION_DAYS",
        default=30,
        env=target_env,
    )
    serve_days = _parse_compose_int_setting(
        compose_env,
        "NSE_SERVE_RETENTION_DAYS",
        default=30,
        env=target_env,
    )
    validate_retention_config(body_days, serve_days)
    return body_days, serve_days


@dataclass(frozen=True, slots=True)
class ImageBuildPlan:
    """Resolved ECR image tag and build instructions for a deploy or rollback."""

    image_uri: str
    target_tag: str
    tags_to_push: tuple[str, ...]
    should_build: bool
    expected_healthz_version: str | None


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


def read_project_version(pyproject_path: Path | None = None) -> str:
    """Read `[project].version` from `pyproject.toml`."""
    path = pyproject_path or (REPO_ROOT / "pyproject.toml")
    data = tomllib.loads(path.read_text(encoding="utf-8"))
    version = str(data["project"]["version"]).strip()
    if not version:
        raise RuntimeError(f"Empty project version in {path}")
    return version


def get_git_short_sha(repo_root: Path | None = None) -> str:
    """Return the abbreviated git commit SHA of HEAD."""
    proc = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"],
        cwd=repo_root or REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    sha = proc.stdout.strip()
    if not sha:
        raise RuntimeError("Unable to determine git short SHA for HEAD.")
    return sha


def ecr_tag_exists(ecr_client: Any, repository_name: str, image_tag: str) -> bool:
    """Return True if `image_tag` already exists in ECR repository `repository_name`."""
    try:
        resp = ecr_client.describe_images(
            repositoryName=repository_name,
            imageIds=[{"imageTag": image_tag}],
        )
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"ImageNotFoundException", "RepositoryNotFoundException"}:
            return False
        raise
    return bool(resp.get("imageDetails"))


def resolve_deploy_image_plan(
    ecr_client: Any,
    *,
    repository_name: str,
    repository_url: str,
    requested_version: str | None,
    git_sha: str,
    app_version: str,
) -> ImageBuildPlan:
    """Compute image tag(s) to build/push or reuse for deploy and rollback.

    Respects `IMMUTABLE` ECR repository tags by checking ECR before pushing any tag.
    When `requested_version` already exists in ECR, skips building for instant rollback.
    """
    sha_tag = f"sha-{git_sha.strip()}"
    clean_app_version = app_version.strip().removeprefix("v")
    version_tag = f"v{clean_app_version}"

    cleaned_request = requested_version.strip() if requested_version else ""
    if cleaned_request:
        target_tag = cleaned_request
        match = _SEMVER_TAG_RE.match(target_tag)
        expected_version = match.group(1) if match else None

        if ecr_tag_exists(ecr_client, repository_name, target_tag):
            return ImageBuildPlan(
                image_uri=f"{repository_url}:{target_tag}",
                target_tag=target_tag,
                tags_to_push=(),
                should_build=False,
                expected_healthz_version=expected_version,
            )

        tags: list[str] = []
        if not ecr_tag_exists(ecr_client, repository_name, sha_tag):
            tags.append(sha_tag)
        if target_tag not in tags:
            tags.append(target_tag)
        return ImageBuildPlan(
            image_uri=f"{repository_url}:{target_tag}",
            target_tag=target_tag,
            tags_to_push=tuple(tags),
            should_build=True,
            expected_healthz_version=expected_version,
        )

    # Default deploy: sha-<short-sha> primary tag + v<version> if not already claimed in ECR.
    if ecr_tag_exists(ecr_client, repository_name, sha_tag):
        return ImageBuildPlan(
            image_uri=f"{repository_url}:{sha_tag}",
            target_tag=sha_tag,
            tags_to_push=(),
            should_build=False,
            expected_healthz_version=clean_app_version,
        )

    tags = [sha_tag]
    if version_tag not in tags and not ecr_tag_exists(ecr_client, repository_name, version_tag):
        tags.append(version_tag)

    return ImageBuildPlan(
        image_uri=f"{repository_url}:{sha_tag}",
        target_tag=sha_tag,
        tags_to_push=tuple(tags),
        should_build=True,
        expected_healthz_version=clean_app_version,
    )


def _run_cmd(
    cmd: list[str],
    *,
    capture_output: bool = False,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        check=True,
        text=True,
        input=input_text,
        capture_output=capture_output,
    )


def build_and_push_image(
    ecr_client: Any,
    *,
    repository_url: str,
    tags_to_push: Sequence[str],
    dockerfile_path: Path | None = None,
) -> None:
    """Authenticate Docker to ECR, build linux/arm64 image, and push non-existing tags."""
    if not tags_to_push:
        return

    auth_resp = ecr_client.get_authorization_token()
    auth_data = auth_resp["authorizationData"][0]
    decoded = base64.b64decode(auth_data["authorizationToken"]).decode("utf-8")
    username, _, password = decoded.partition(":")
    registry = repository_url.split("/", 1)[0]

    _run_cmd(
        ["docker", "login", "--username", username, "--password-stdin", registry],
        input_text=password,
    )

    df_path = dockerfile_path or (REPO_ROOT / "deploy" / "Dockerfile")
    build_cmd: list[str] = [
        "docker",
        "buildx",
        "build",
        "--platform",
        "linux/arm64",
        "-f",
        str(df_path),
    ]
    for tag in tags_to_push:
        build_cmd.extend(["-t", f"{repository_url}:{tag}"])
    build_cmd.extend(["--push", str(REPO_ROOT)])
    _run_cmd(build_cmd)


def run_terraform_apply(env_dir: Path, *, account_id: str) -> dict[str, Any]:
    """Init, tag-check plan, apply Terraform, and return flat output values."""
    tfvars_path = env_dir / "terraform.tfvars"
    example_path = env_dir / "terraform.tfvars.example"
    if not tfvars_path.is_file():
        raise RuntimeError(
            f"Missing {tfvars_path}. Copy {example_path} to {tfvars_path} and set alert_email."
        )

    bucket_name = f"nse-tfstate-{account_id}-{AWS_REGION}"
    tf_env_dir = str(env_dir)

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

    with tempfile.TemporaryDirectory(prefix="nse-tfapply-") as tmp_dir:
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

        _run_cmd(
            [
                "terraform",
                f"-chdir={tf_env_dir}",
                "apply",
                "-input=false",
                str(plan_bin),
            ]
        )

    out_proc = _run_cmd(
        ["terraform", f"-chdir={tf_env_dir}", "output", "-json"],
        capture_output=True,
    )
    raw_outputs: dict[str, dict[str, Any]] = json.loads(out_proc.stdout)
    return {key: entry["value"] for key, entry in raw_outputs.items()}


def wait_for_ssm_online(
    ssm_client: Any,
    instance_id: str,
    *,
    timeout_seconds: int = 300,
    poll_interval: float = 5.0,
) -> None:
    """Block until the target EC2 instance reports PingStatus=Online in SSM."""
    deadline = time.monotonic() + timeout_seconds
    while True:
        resp = ssm_client.describe_instance_information(
            Filters=[{"Key": "InstanceIds", "Values": [instance_id]}]
        )
        info_list = resp.get("InstanceInformationList", [])
        if info_list and info_list[0].get("PingStatus") == "Online":
            return
        if time.monotonic() >= deadline:
            status = info_list[0].get("PingStatus") if info_list else "NotRegistered"
            raise RuntimeError(
                f"Timed out waiting for instance {instance_id} to come online in SSM "
                f"(last status: {status})."
            )
        time.sleep(poll_interval)


def run_ssm_shell_command(
    ssm_client: Any,
    instance_id: str,
    commands: Sequence[str],
    *,
    comment: str,
    timeout_seconds: int = 600,
    poll_interval: float = 3.0,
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
    deadline = time.monotonic() + timeout_seconds + 30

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


def wait_for_node_bootstrap(
    ssm_client: Any,
    instance_id: str,
    *,
    timeout_seconds: int = 600,
    poll_interval: float = 10.0,
) -> None:
    """Wait until EC2 user_data has created `/opt/nse` and installed `docker compose` + `aws`."""
    deadline = time.monotonic() + timeout_seconds
    check_cmd = [
        "test -d /opt/nse && test -d /opt/nse/data "
        "&& command -v aws >/dev/null 2>&1 "
        "&& docker compose version >/dev/null 2>&1"
    ]
    while True:
        try:
            run_ssm_shell_command(
                ssm_client,
                instance_id,
                check_cmd,
                comment="nse-check-bootstrap",
                timeout_seconds=60,
                poll_interval=2.0,
            )
            return
        except RuntimeError as exc:
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"Timed out waiting for node bootstrap (/opt/nse + docker compose) "
                    f"on {instance_id}: {exc}"
                ) from exc
            time.sleep(poll_interval)


def build_remote_deploy_commands(
    *,
    compose_b64: str,
    image_uri: str,
    tf_outputs: dict[str, Any],
    region: str = AWS_REGION,
) -> list[str]:
    """Build shell commands executed on the EC2 node via SSM to deploy the Compose stack."""
    ecr_registry = image_uri.split("/", 1)[0]
    pg_param = str(tf_outputs["ssm_postgres_password_parameter"])
    ui_user_param = str(tf_outputs["ssm_ui_username_parameter"])
    ui_pass_param = str(tf_outputs["ssm_ui_password_parameter"])
    origin_verify_param = str(
        tf_outputs.get("ssm_origin_verify_secret_parameter") or "/nse/origin_verify_secret"
    )
    bronze_bucket = str(tf_outputs["bronze_bucket_name"])
    staging_bucket = str(tf_outputs["staging_bucket_name"])
    quarantine_bucket = str(tf_outputs["quarantine_bucket_name"])
    lake_bucket = str(tf_outputs["lake_bucket_name"])
    glue_db = str(tf_outputs["glue_database_name"])
    athena_workgroup = str(tf_outputs.get("athena_workgroup_name") or "nse")

    q_region = shlex.quote(region)
    q_pg = shlex.quote(pg_param)
    q_ui_user = shlex.quote(ui_user_param)
    q_ui_pass = shlex.quote(ui_pass_param)
    q_origin_verify = shlex.quote(origin_verify_param)
    q_registry = shlex.quote(ecr_registry)

    script = f"""set -euo pipefail
mkdir -p /opt/nse /opt/nse/data/postgres
echo {shlex.quote(compose_b64)} | base64 -d > /opt/nse/compose.yaml.tmp
mv /opt/nse/compose.yaml.tmp /opt/nse/compose.yaml
chmod 644 /opt/nse/compose.yaml

set +x
PG_PASS="$(aws ssm get-parameter --region {q_region} --name {q_pg} \\
  --with-decryption --query 'Parameter.Value' --output text)"
UI_USER="$(aws ssm get-parameter --region {q_region} --name {q_ui_user} \\
  --with-decryption --query 'Parameter.Value' --output text)"
UI_PASS="$(aws ssm get-parameter --region {q_region} --name {q_ui_pass} \\
  --with-decryption --query 'Parameter.Value' --output text)"
ORIGIN_VERIFY_SECRET="$(aws ssm get-parameter --region {q_region} --name {q_origin_verify} \\
  --with-decryption --query 'Parameter.Value' --output text)"
umask 077
cat >/opt/nse/.env.tmp <<ENV_EOF
NSE_IMAGE={image_uri}
NSE_POSTGRES_USER=nse
NSE_POSTGRES_PASSWORD=${{PG_PASS}}
NSE_POSTGRES_DB=nse
NSE_ORIGIN_VERIFY_SECRET=${{ORIGIN_VERIFY_SECRET}}
NSE_UI_BASIC_AUTH_USERNAME=${{UI_USER}}
NSE_UI_BASIC_AUTH_PASSWORD=${{UI_PASS}}
NSE_AWS_REGION={region}
NSE_BRONZE_BUCKET={bronze_bucket}
NSE_STAGING_BUCKET={staging_bucket}
NSE_QUARANTINE_BUCKET={quarantine_bucket}
NSE_LAKE_BUCKET={lake_bucket}
NSE_GLUE_DATABASE={glue_db}
NSE_ATHENA_WORKGROUP={athena_workgroup}
NSE_QUEUE_PROCESS=nse-process
NSE_QUEUE_ARTICLE_FETCH=nse-article-fetch
NSE_QUEUE_INDEX_LIVE=nse-index-live
NSE_QUEUE_INDEX_BACKFILL=nse-index-backfill
ENV_EOF
chmod 600 /opt/nse/.env.tmp
mv /opt/nse/.env.tmp /opt/nse/.env
unset PG_PASS UI_USER UI_PASS ORIGIN_VERIFY_SECRET

aws ecr get-login-password --region {q_region} \\
  | docker login --username AWS --password-stdin {q_registry}
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env pull
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env up -d postgres

PG_CID="$(docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env ps -q postgres)"
for i in $(seq 1 30); do
  PG_HEALTH="$(
    docker inspect --format '{{{{.State.Health.Status}}}}' "$PG_CID" 2>/dev/null || echo starting
  )"
  if [ "$PG_HEALTH" = "healthy" ]; then
    break
  fi
  if [ "$i" = "30" ]; then
    echo "Postgres did not become healthy in time (status=$PG_HEALTH)" >&2
    exit 1
  fi
  sleep 2
done

docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env run --rm migrate
docker compose -f /opt/nse/compose.yaml --env-file /opt/nse/.env up -d --remove-orphans
"""
    return [script]


def run_deploy(
    *,
    requested_version: str | None = None,
    env_dir: Path = DEFAULT_ENV_DIR,
    compose_path: Path = DEFAULT_COMPOSE_PATH,
    skip_smoke: bool = False,
) -> int:
    """Execute the full deploy / rollback workflow."""
    if not compose_path.is_file():
        print(f"ERROR: Missing compose file {compose_path}", file=sys.stderr)
        return 1

    try:
        validate_deploy_retention(compose_path)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=AWS_REGION)
        account_id = get_caller_account_id(session)
        tf_outputs = run_terraform_apply(env_dir, account_id=account_id)
    except (RuntimeError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    ecr_client = session.client("ecr", region_name=AWS_REGION)
    ssm_client = session.client("ssm", region_name=AWS_REGION)

    repo_name = str(tf_outputs["ecr_repository_name"])
    repo_url = str(tf_outputs["ecr_repository_url"])
    instance_id = str(tf_outputs["node_instance_id"])

    try:
        git_sha = get_git_short_sha()
        app_version = read_project_version()
        plan = resolve_deploy_image_plan(
            ecr_client,
            repository_name=repo_name,
            repository_url=repo_url,
            requested_version=requested_version,
            git_sha=git_sha,
            app_version=app_version,
        )
        if plan.should_build:
            print(f"Building linux/arm64 image and pushing tags {list(plan.tags_to_push)}...")
            build_and_push_image(
                ecr_client,
                repository_url=repo_url,
                tags_to_push=plan.tags_to_push,
            )
        else:
            print(f"Reusing existing ECR image {plan.image_uri} (skipping Docker build).")

        print(f"Waiting for EC2 instance {instance_id} to be SSM-online...")
        wait_for_ssm_online(ssm_client, instance_id)
        print(f"Waiting for node bootstrap on {instance_id}...")
        wait_for_node_bootstrap(ssm_client, instance_id)

        compose_b64 = base64.b64encode(compose_path.read_bytes()).decode("ascii")
        commands = build_remote_deploy_commands(
            compose_b64=compose_b64,
            image_uri=plan.image_uri,
            tf_outputs=tf_outputs,
        )
        print(f"Deploying {plan.image_uri} to {instance_id} via SSM...")
        stdout, stderr = run_ssm_shell_command(
            ssm_client,
            instance_id,
            commands,
            comment=f"nse-deploy-{plan.target_tag}",
        )
        if stdout.strip():
            print(stdout.strip())
        if stderr.strip():
            print(stderr.strip(), file=sys.stderr)
    except (RuntimeError, ClientError, BotoCoreError, subprocess.CalledProcessError) as exc:
        print(f"ERROR: Deploy failed: {exc}", file=sys.stderr)
        return 1

    if skip_smoke:
        print(f"Deploy succeeded ({plan.image_uri}); smoke check skipped.")
        return 0

    print("Running post-deploy smoke test...")
    smoke_cmd = [sys.executable, str(SCRIPTS_DIR / "smoke.py"), "--instance-id", instance_id]
    if plan.expected_healthz_version:
        smoke_cmd.extend(["--expected-version", plan.expected_healthz_version])
    smoke_proc = subprocess.run(smoke_cmd, cwd=REPO_ROOT)
    if smoke_proc.returncode != 0:
        print(
            f"ERROR: Post-deploy smoke test failed (exit code {smoke_proc.returncode}).",
            file=sys.stderr,
        )
        return smoke_proc.returncode

    print(f"Deploy complete and verified: {plan.image_uri}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Deploy or roll back News Search Engine on EC2 via ECR, Terraform, and SSM."
    )
    parser.add_argument(
        "--version",
        default=os.environ.get("VERSION", ""),
        help="Optional ECR image tag to deploy or roll back to (e.g. v0.0.0 or sha-abc1234).",
    )
    parser.add_argument(
        "--env-dir",
        type=Path,
        default=DEFAULT_ENV_DIR,
        help="Path to the Terraform environment directory.",
    )
    parser.add_argument(
        "--compose-file",
        type=Path,
        default=DEFAULT_COMPOSE_PATH,
        help="Path to the production Compose file.",
    )
    parser.add_argument(
        "--skip-smoke",
        action="store_true",
        help="Skip running scripts/smoke.py after deploy.",
    )
    args = parser.parse_args(argv)
    return run_deploy(
        requested_version=args.version or None,
        env_dir=args.env_dir,
        compose_path=args.compose_file,
        skip_smoke=args.skip_smoke,
    )


if __name__ == "__main__":
    raise SystemExit(main())
