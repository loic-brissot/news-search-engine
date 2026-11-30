"""Centralized three-way outcome routing (filtered / invalid / failed) per Invariant 3 & D8."""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit

import psycopg
from pydantic import AwareDatetime, BaseModel

import nse
from nse.contracts.messages import ProcessMessage
from nse.contracts.reasons import FilteredReason, InvalidReason, OutcomeKind
from nse.contracts.snapshots import IngestPath
from nse.db.quality import record_outcome_event
from nse.staging.keys import coerce_utc_datetime

QUARANTINE_KEY_PREFIX = "quarantine/v1"
_SAFE_HOST_RE = re.compile(r"^[a-z0-9._-]+$")


def _normalize_quarantine_host(host: str) -> str:
    normalized_host = host.strip().lower().rstrip(".")
    if (
        not normalized_host
        or "://" in normalized_host
        or "/" in normalized_host
        or any(ch.isspace() for ch in normalized_host)
    ):
        raise ValueError(f"Invalid quarantine host {host!r}")
    return normalized_host


def _normalize_quarantine_sha256(body_sha256: str) -> str:
    normalized_sha = body_sha256.strip().lower()
    if not normalized_sha or "/" in normalized_sha or any(ch.isspace() for ch in normalized_sha):
        raise ValueError(f"Invalid body_sha256 {body_sha256!r}")
    return normalized_sha


def build_quarantine_key(
    host: str,
    quarantined_at: datetime,
    body_sha256: str,
) -> str:
    """Build the quarantine S3 key (`quarantine/v1/host={host}/dt={YYYY-MM-DD}/{sha256}.json`)."""
    normalized_host = _normalize_quarantine_host(host)
    normalized_sha = _normalize_quarantine_sha256(body_sha256)
    quarantined_utc = coerce_utc_datetime(quarantined_at, field_name="quarantined_at")
    dt_str = quarantined_utc.strftime("%Y-%m-%d")
    return f"{QUARANTINE_KEY_PREFIX}/host={normalized_host}/dt={dt_str}/{normalized_sha}.json"


def build_quarantine_pointer(bucket: str, quarantine_key: str) -> str:
    """Build the canonical `s3://{bucket}/{key}` quarantine pointer URI."""
    cleaned_bucket = bucket.strip()
    cleaned_key = quarantine_key.strip().lstrip("/")
    if not cleaned_bucket:
        raise ValueError("bucket must be a non-empty string")
    if not cleaned_key:
        raise ValueError("quarantine_key must be a non-empty string")
    return f"s3://{cleaned_bucket}/{cleaned_key}"


class S3QuarantinePutClient(Protocol):
    """Minimal S3 client interface required for writing quarantine JSON envelopes."""

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
    ) -> Any: ...


class QuarantineEnvelope(BaseModel):
    """Structured JSON envelope written to S3 quarantine for invalid inputs (D8, §4.4)."""

    schema_version: int = 1
    outcome_kind: Literal["invalid"] = "invalid"
    reason_code: str
    reason: str
    stage: str
    ingest_path: IngestPath
    source_id: str
    host: str
    raw_url: str | None = None
    article_id: str | None = None
    emitted_key: str | None = None
    bronze_pointer: str | None = None
    quarantine_pointer: str
    error: str
    quarantined_at: AwareDatetime
    pipeline_version: str
    replay_message: dict[str, Any] | None = None
    replay_queue: str | None = None


@dataclass(frozen=True, slots=True)
class RoutedOutcome:
    """Outcome produced by centralized filtered/invalid routing."""

    outcome_kind: OutcomeKind
    reason: FilteredReason | InvalidReason
    outcome_key: str
    quarantine_key: str | None = None
    quarantine_pointer: str | None = None


def resolve_quarantine_host(
    *,
    host: str | None = None,
    raw_url: str | None = None,
    bronze_pointer: str | None = None,
    source_id: str | None = None,
) -> str:
    """Resolve a safe lowercase hostname for `quarantine/v1/host={host}/...`."""
    candidates: list[str] = []
    if host:
        candidates.append(host)

    for url_candidate in (raw_url, bronze_pointer):
        if not url_candidate:
            continue
        try:
            parsed = urlsplit(url_candidate.strip())
        except ValueError:
            continue
        for segment in parsed.path.split("/"):
            if segment.startswith("host="):
                candidates.append(segment.removeprefix("host="))
        if parsed.scheme.lower() in {"http", "https"} and parsed.hostname:
            candidates.append(parsed.hostname)

    if source_id:
        candidates.append(source_id)

    for candidate in candidates:
        cleaned = candidate.strip().lower().rstrip(".")
        if cleaned and _SAFE_HOST_RE.fullmatch(cleaned):
            return cleaned

    return "unknown"


def compute_quarantine_sha256(
    *,
    reason: InvalidReason,
    stage: str,
    ingest_path: IngestPath,
    source_id: str,
    host: str,
    raw_url: str | None,
    article_id: str | None,
    bronze_pointer: str | None,
    error: str,
) -> str:
    """Compute a deterministic SHA-256 hex digest for a quarantine object key."""
    payload = json.dumps(
        [
            reason.value,
            stage,
            ingest_path,
            source_id,
            host,
            raw_url or "",
            article_id or "",
            bronze_pointer or "",
            error,
        ],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def build_quarantine_envelope(
    *,
    reason: InvalidReason,
    stage: str,
    ingest_path: IngestPath,
    source_id: str,
    host: str,
    raw_url: str | None,
    article_id: str | None,
    emitted_key: str | None,
    bronze_pointer: str | None,
    quarantine_pointer: str,
    error: str,
    quarantined_at: datetime,
    pipeline_version: str = nse.__version__,
    replay_message: ProcessMessage | dict[str, Any] | None = None,
    replay_queue: str | None = None,
) -> QuarantineEnvelope:
    """Construct a structured `QuarantineEnvelope` ready for S3 JSON persistence."""
    quarantined_utc = coerce_utc_datetime(quarantined_at, field_name="quarantined_at")
    resolved_queue: str | None
    if isinstance(replay_message, ProcessMessage):
        serialized_replay: dict[str, Any] | None = replay_message.model_dump(mode="json")
        resolved_queue = replay_queue or "process"
    elif isinstance(replay_message, dict):
        serialized_replay = dict(replay_message)
        resolved_queue = replay_queue
    else:
        serialized_replay = None
        resolved_queue = replay_queue

    return QuarantineEnvelope(
        reason_code=reason.value,
        reason=reason.value,
        stage=stage,
        ingest_path=ingest_path,
        source_id=source_id,
        host=host,
        raw_url=raw_url,
        article_id=article_id,
        emitted_key=emitted_key,
        bronze_pointer=bronze_pointer,
        quarantine_pointer=quarantine_pointer,
        error=error,
        quarantined_at=quarantined_utc,
        pipeline_version=pipeline_version,
        replay_message=serialized_replay,
        replay_queue=resolved_queue,
    )


def route_filtered_outcome(
    conn: psycopg.Connection[Any],
    *,
    source_id: str,
    reason: FilteredReason,
    stage: str = "validate",
    ingest_path: IngestPath = "live",
    occurred_at: datetime | None = None,
    lang: str | None = None,
    host: str | None = None,
    raw_url: str | None = None,
    article_id: str | None = None,
    emitted_key: str | None = None,
    bronze_pointer: str | None = None,
    detail: str | None = None,
    pipeline_version: str = nse.__version__,
) -> RoutedOutcome:
    """Route a filtered outcome: atomically record counters + `ops.outcome_log`, no quarantine."""
    at_utc = (
        coerce_utc_datetime(occurred_at, field_name="occurred_at")
        if occurred_at is not None
        else datetime.now(UTC)
    )
    resolved_host = host or (
        resolve_quarantine_host(raw_url=raw_url, bronze_pointer=bronze_pointer, source_id=source_id)
        if (raw_url or bronze_pointer)
        else None
    )
    outcome_key = record_outcome_event(
        conn,
        source_id=source_id,
        reason=reason,
        stage=stage,
        ingest_path=ingest_path,
        occurred_at=at_utc,
        lang=lang,
        host=resolved_host,
        raw_url=raw_url,
        article_id=article_id,
        emitted_key=emitted_key,
        bronze_pointer=bronze_pointer,
        quarantine_pointer=None,
        detail=detail,
        pipeline_version=pipeline_version,
    )
    return RoutedOutcome(
        outcome_kind=OutcomeKind.FILTERED,
        reason=reason,
        outcome_key=outcome_key,
    )


def route_invalid_outcome(
    conn: psycopg.Connection[Any],
    s3_client: S3QuarantinePutClient,
    *,
    quarantine_bucket: str,
    source_id: str,
    reason: InvalidReason,
    error: str,
    stage: str = "validate",
    ingest_path: IngestPath = "live",
    occurred_at: datetime | None = None,
    lang: str | None = None,
    host: str | None = None,
    raw_url: str | None = None,
    article_id: str | None = None,
    emitted_key: str | None = None,
    bronze_pointer: str | None = None,
    detail: str | None = None,
    pipeline_version: str = nse.__version__,
    replay_message: ProcessMessage | dict[str, Any] | None = None,
    replay_queue: str | None = None,
    payload_sha256: str | None = None,
) -> RoutedOutcome:
    """Route an invalid outcome: write S3 quarantine JSON envelope, then record outcome_log."""
    at_utc = (
        coerce_utc_datetime(occurred_at, field_name="occurred_at")
        if occurred_at is not None
        else datetime.now(UTC)
    )
    resolved_host = resolve_quarantine_host(
        host=host,
        raw_url=raw_url,
        bronze_pointer=bronze_pointer,
        source_id=source_id,
    )
    digest = payload_sha256 or compute_quarantine_sha256(
        reason=reason,
        stage=stage,
        ingest_path=ingest_path,
        source_id=source_id,
        host=resolved_host,
        raw_url=raw_url,
        article_id=article_id,
        bronze_pointer=bronze_pointer,
        error=error,
    )
    quarantine_key = build_quarantine_key(resolved_host, at_utc, digest)
    quarantine_pointer = build_quarantine_pointer(quarantine_bucket, quarantine_key)

    envelope = build_quarantine_envelope(
        reason=reason,
        stage=stage,
        ingest_path=ingest_path,
        source_id=source_id,
        host=resolved_host,
        raw_url=raw_url,
        article_id=article_id,
        emitted_key=emitted_key,
        bronze_pointer=bronze_pointer,
        quarantine_pointer=quarantine_pointer,
        error=error,
        quarantined_at=at_utc,
        pipeline_version=pipeline_version,
        replay_message=replay_message,
        replay_queue=replay_queue,
    )
    s3_client.put_object(
        Bucket=quarantine_bucket.strip(),
        Key=quarantine_key,
        Body=envelope.model_dump_json().encode("utf-8"),
        ContentType="application/json",
    )

    outcome_key = record_outcome_event(
        conn,
        source_id=source_id,
        reason=reason,
        stage=stage,
        ingest_path=ingest_path,
        occurred_at=at_utc,
        lang=lang,
        host=resolved_host,
        raw_url=raw_url,
        article_id=article_id,
        emitted_key=emitted_key,
        bronze_pointer=bronze_pointer,
        quarantine_pointer=quarantine_pointer,
        detail=detail or error,
        pipeline_version=pipeline_version,
    )
    return RoutedOutcome(
        outcome_kind=OutcomeKind.INVALID,
        reason=reason,
        outcome_key=outcome_key,
        quarantine_key=quarantine_key,
        quarantine_pointer=quarantine_pointer,
    )


__all__ = [
    "QUARANTINE_KEY_PREFIX",
    "QuarantineEnvelope",
    "RoutedOutcome",
    "S3QuarantinePutClient",
    "build_quarantine_envelope",
    "build_quarantine_key",
    "build_quarantine_pointer",
    "compute_quarantine_sha256",
    "resolve_quarantine_host",
    "route_filtered_outcome",
    "route_invalid_outcome",
]
