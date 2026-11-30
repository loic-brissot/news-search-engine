"""S3 quarantine inspection and blocklist-safe SQS replay (`nse-admin quarantine replay`)."""

from __future__ import annotations

import contextlib
import json
import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Protocol

import psycopg
from pydantic import ValidationError

from nse.config import Settings, get_settings
from nse.contracts.messages import ProcessMessage
from nse.db.blocklist import is_blocked
from nse.local_stack import create_s3_client, create_sqs_client
from nse.politeness.state import normalize_host
from nse.urls.normalize import InvalidUrlError, normalize_url
from nse.validation.routing import QUARANTINE_KEY_PREFIX

_SAFE_HOST_RE = re.compile(r"^[a-z0-9._-]+$")


class S3QuarantineReadClient(Protocol):
    """Minimal S3 client interface for listing and reading quarantine envelopes."""

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str,
        ContinuationToken: str = ...,
    ) -> Any: ...

    def get_object(self, *, Bucket: str, Key: str) -> Any: ...


class SQSReplayClient(Protocol):
    """Minimal SQS client interface for resolving queue URLs and sending replayed messages."""

    def get_queue_url(self, *, QueueName: str) -> Any: ...

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> Any: ...


@dataclass(frozen=True, slots=True)
class QuarantineReplayResult:
    """Summary returned by `replay_quarantine`."""

    bucket: str
    prefix: str | None
    key: str | None
    target_queue: str
    dry_run: bool
    inspected: int
    replayed: int
    would_replay: int
    skipped_blocked: int
    skipped_unreplayable: int
    replayed_keys: tuple[str, ...] = ()
    blocked_keys: tuple[str, ...] = ()
    unreplayable_keys: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket": self.bucket,
            "prefix": self.prefix,
            "key": self.key,
            "target_queue": self.target_queue,
            "dry_run": self.dry_run,
            "inspected": self.inspected,
            "replayed": self.replayed,
            "would_replay": self.would_replay,
            "skipped_blocked": self.skipped_blocked,
            "skipped_unreplayable": self.skipped_unreplayable,
            "replayed_keys": list(self.replayed_keys),
            "blocked_keys": list(self.blocked_keys),
            "unreplayable_keys": list(self.unreplayable_keys),
        }


def resolve_quarantine_prefix(
    *,
    prefix: str | None = None,
    key: str | None = None,
    host: str | None = None,
    dt: str | None = None,
) -> tuple[str | None, str | None, str | None]:
    """Resolve `(single_key, s3_prefix, dt_substring_filter)` from CLI selectors."""
    if key is not None:
        if prefix is not None or host is not None or dt is not None:
            raise ValueError("--key cannot be combined with --prefix, --host, or --dt.")
        cleaned_key = key.strip()
        if cleaned_key.startswith("s3://"):
            without_scheme = cleaned_key.removeprefix("s3://")
            _, _, remainder = without_scheme.partition("/")
            cleaned_key = remainder
        cleaned_key = cleaned_key.lstrip("/")
        if not cleaned_key:
            raise ValueError("--key must be a non-empty S3 key.")
        return cleaned_key, None, None

    if prefix is not None:
        if host is not None or dt is not None:
            raise ValueError("--prefix cannot be combined with --host or --dt.")
        cleaned_prefix = prefix.strip().lstrip("/")
        if not cleaned_prefix:
            raise ValueError("--prefix must be non-empty when provided.")
        return None, cleaned_prefix, None

    norm_dt: str | None = None
    if dt is not None:
        cleaned_dt = dt.strip()
        try:
            date.fromisoformat(cleaned_dt)
        except ValueError as exc:
            raise ValueError(f"--dt must be YYYY-MM-DD, got {dt!r}") from exc
        norm_dt = cleaned_dt

    base_prefix = f"{QUARANTINE_KEY_PREFIX}/"
    if host is not None:
        norm_host = normalize_host(host)
        if norm_dt is not None:
            return None, f"{base_prefix}host={norm_host}/dt={norm_dt}/", None
        return None, f"{base_prefix}host={norm_host}/", None

    if norm_dt is not None:
        return None, base_prefix, f"/dt={norm_dt}/"

    return None, base_prefix, None


def resolve_target_queue_url(
    sqs_client: SQSReplayClient,
    settings: Settings,
    queue: str | None = None,
) -> tuple[str, str]:
    """Resolve `(queue_name, queue_url)` from a queue alias, full name, or URL."""
    alias_map = {
        "process": settings.queue_process,
        "article-fetch": settings.queue_article_fetch,
        "index-live": settings.queue_index_live,
        "index-backfill": settings.queue_index_backfill,
    }
    raw = (queue or settings.queue_process).strip()
    if not raw:
        raise ValueError("--queue must be a non-empty queue name or URL.")

    if raw.startswith(("http://", "https://")):
        queue_name = raw.rstrip("/").rsplit("/", maxsplit=1)[-1]
        return queue_name, raw

    resolved_name = alias_map.get(raw, raw)
    queue_url = str(sqs_client.get_queue_url(QueueName=resolved_name)["QueueUrl"])
    return resolved_name, queue_url


def _list_matching_keys(
    s3_client: S3QuarantineReadClient,
    *,
    bucket: str,
    prefix: str,
    dt_filter: str | None,
    limit: int | None,
) -> list[str]:
    keys: list[str] = []
    continuation_token: str | None = None
    while True:
        if continuation_token is not None:
            response = s3_client.list_objects_v2(
                Bucket=bucket,
                Prefix=prefix,
                ContinuationToken=continuation_token,
            )
        else:
            response = s3_client.list_objects_v2(
                Bucket=bucket,
                Prefix=prefix,
            )
        for obj in response.get("Contents", []):
            obj_key = obj.get("Key")
            if not isinstance(obj_key, str) or not obj_key:
                continue
            if dt_filter is not None and dt_filter not in obj_key:
                continue
            keys.append(obj_key)
            if limit is not None and len(keys) >= limit:
                return keys
        if not response.get("IsTruncated"):
            break
        next_token = response.get("NextContinuationToken")
        if not next_token:
            break
        continuation_token = str(next_token)
    return keys


def _is_quarantine_payload_blocked(
    conn: psycopg.Connection[Any],
    payload: dict[str, Any],
    replay_msg: ProcessMessage | None,
) -> bool:
    """Check `ctl.blocklist` for URL/host fields in the envelope or replay_message (§4.4)."""
    host_candidates: list[str] = []
    raw_host = payload.get("host")
    if isinstance(raw_host, str):
        cleaned_host = raw_host.strip().lower().rstrip(".")
        if cleaned_host and cleaned_host != "unknown" and _SAFE_HOST_RE.fullmatch(cleaned_host):
            with contextlib.suppress(InvalidUrlError):
                host_candidates.append(normalize_host(cleaned_host))

    url_candidates: list[str] = []
    for candidate in (
        payload.get("raw_url"),
        replay_msg.raw_url if replay_msg is not None else None,
        replay_msg.final_url if replay_msg is not None else None,
    ):
        if isinstance(candidate, str) and candidate.strip():
            try:
                url_candidates.append(normalize_url(candidate))
            except InvalidUrlError:
                continue

    for url_val in url_candidates:
        if is_blocked(conn, url_val, publisher_hosts=host_candidates or None):
            return True

    return any(is_blocked(conn, host_val) for host_val in host_candidates)


def replay_quarantine(
    conn: psycopg.Connection[Any],
    s3_client: S3QuarantineReadClient,
    sqs_client: SQSReplayClient,
    *,
    settings: Settings | None = None,
    quarantine_bucket: str | None = None,
    prefix: str | None = None,
    key: str | None = None,
    host: str | None = None,
    dt: str | None = None,
    queue: str | None = None,
    limit: int | None = None,
    dry_run: bool = False,
) -> QuarantineReplayResult:
    """Replay eligible objects from S3 quarantine to SQS while respecting `ctl.blocklist`."""
    if limit is not None and limit < 1:
        raise ValueError(f"--limit must be >= 1, got {limit!r}")

    cfg = settings or get_settings()
    bucket = (quarantine_bucket or cfg.quarantine_bucket).strip()
    if not bucket:
        raise ValueError("quarantine_bucket must be non-empty")

    single_key, resolved_prefix, dt_filter = resolve_quarantine_prefix(
        prefix=prefix,
        key=key,
        host=host,
        dt=dt,
    )
    target_queue_name, target_queue_url = resolve_target_queue_url(sqs_client, cfg, queue)

    if single_key is not None:
        candidate_keys = [single_key]
    else:
        assert resolved_prefix is not None
        candidate_keys = _list_matching_keys(
            s3_client,
            bucket=bucket,
            prefix=resolved_prefix,
            dt_filter=dt_filter,
            limit=limit,
        )

    inspected = 0
    replayed = 0
    would_replay = 0
    skipped_blocked = 0
    skipped_unreplayable = 0
    replayed_keys: list[str] = []
    blocked_keys: list[str] = []
    unreplayable_keys: list[str] = []

    for obj_key in candidate_keys:
        inspected += 1
        response = s3_client.get_object(Bucket=bucket, Key=obj_key)
        raw_bytes = bytes(response["Body"].read())
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            skipped_unreplayable += 1
            unreplayable_keys.append(obj_key)
            continue

        if not isinstance(payload, dict):
            skipped_unreplayable += 1
            unreplayable_keys.append(obj_key)
            continue

        raw_replay = payload.get("replay_message")
        parsed_replay: ProcessMessage | None = None
        if isinstance(raw_replay, dict):
            try:
                parsed_replay = ProcessMessage.model_validate(raw_replay)
            except ValidationError:
                parsed_replay = None

        if _is_quarantine_payload_blocked(conn, payload, parsed_replay):
            skipped_blocked += 1
            blocked_keys.append(obj_key)
            continue

        if parsed_replay is None:
            skipped_unreplayable += 1
            unreplayable_keys.append(obj_key)
            continue

        would_replay += 1
        replayed_keys.append(obj_key)
        if not dry_run:
            sqs_client.send_message(
                QueueUrl=target_queue_url,
                MessageBody=parsed_replay.model_dump_json(),
            )
            replayed += 1

    return QuarantineReplayResult(
        bucket=bucket,
        prefix=resolved_prefix,
        key=single_key,
        target_queue=target_queue_name,
        dry_run=dry_run,
        inspected=inspected,
        replayed=replayed,
        would_replay=would_replay,
        skipped_blocked=skipped_blocked,
        skipped_unreplayable=skipped_unreplayable,
        replayed_keys=tuple(replayed_keys),
        blocked_keys=tuple(blocked_keys),
        unreplayable_keys=tuple(unreplayable_keys),
    )


def run_quarantine_replay(
    *,
    database_url: str | None = None,
    prefix: str | None = None,
    key: str | None = None,
    host: str | None = None,
    dt: str | None = None,
    queue: str | None = None,
    limit: int | None = None,
    dry_run: bool = False,
) -> QuarantineReplayResult:
    """Connect to Postgres/S3/SQS using runtime settings and run quarantine replay."""
    cfg = get_settings()
    dsn = (
        database_url.strip()
        if database_url is not None and database_url.strip()
        else cfg.database_url
    )
    s3_client = create_s3_client(cfg)
    sqs_client = create_sqs_client(cfg)
    with psycopg.connect(dsn) as conn:
        return replay_quarantine(
            conn,
            s3_client,
            sqs_client,
            settings=cfg,
            prefix=prefix,
            key=key,
            host=host,
            dt=dt,
            queue=queue,
            limit=limit,
            dry_run=dry_run,
        )


__all__ = [
    "QuarantineReplayResult",
    "S3QuarantineReadClient",
    "SQSReplayClient",
    "replay_quarantine",
    "resolve_quarantine_prefix",
    "resolve_target_queue_url",
    "run_quarantine_replay",
]
