"""Staging key construction and gzipped snapshot serialization helpers (§4.1)."""

from __future__ import annotations

import gzip
from datetime import UTC, datetime
from typing import Any, Protocol

from nse.contracts.snapshots import STAGED_SNAPSHOT_ADAPTER, IngestPath, StagedSnapshot

STAGING_KEY_PREFIX = "staging/v1"
_VALID_INGEST_PATHS: frozenset[str] = frozenset({"live", "backfill"})


class S3GetObjectClient(Protocol):
    """Minimal S3 client interface required to read staged snapshots."""

    def get_object(self, *, Bucket: str, Key: str) -> Any: ...


def coerce_utc_datetime(value: datetime, *, field_name: str = "datetime") -> datetime:
    """Validate that a datetime is timezone-aware and convert it to UTC."""
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(UTC)


def utc_hour_floor(dt: datetime) -> datetime:
    """Return a timezone-aware UTC datetime truncated to the start of its hour."""
    dt_utc = coerce_utc_datetime(dt, field_name="dt")
    return dt_utc.replace(minute=0, second=0, microsecond=0)


def build_staging_key(
    path: IngestPath,
    staged_at: datetime,
    article_id: str,
    version: int,
) -> str:
    """Build the canonical S3 staging key for a versioned article snapshot.

    Format: `staging/v1/path={path}/dt={YYYY-MM-DD}/hour={HH}/{article_id}-{version}.json.gz`
    where `dt` and `hour` use the UTC date and zero-padded 2-digit UTC hour of `staged_at`.
    """
    if path not in _VALID_INGEST_PATHS:
        raise ValueError(f"Invalid ingest path {path!r}; expected 'live' or 'backfill'")
    if not article_id or not article_id.strip() or "/" in article_id:
        raise ValueError("article_id must be a non-empty string without '/'")
    if isinstance(version, bool) or version <= 0:
        raise ValueError(f"version must be a positive integer, got {version!r}")

    staged_utc = coerce_utc_datetime(staged_at, field_name="staged_at")
    dt_str = staged_utc.strftime("%Y-%m-%d")
    hour_str = f"{staged_utc.hour:02d}"
    return (
        f"{STAGING_KEY_PREFIX}/path={path}/dt={dt_str}/hour={hour_str}/"
        f"{article_id}-{version}.json.gz"
    )


def serialize_snapshot(snapshot: StagedSnapshot) -> bytes:
    """Serialize a validated staged snapshot contract to gzip-compressed UTF-8 JSON."""
    validated = STAGED_SNAPSHOT_ADAPTER.validate_python(snapshot)
    raw_json = STAGED_SNAPSHOT_ADAPTER.dump_json(validated)
    return gzip.compress(raw_json, mtime=0)


def deserialize_snapshot(payload: bytes) -> StagedSnapshot:
    """Decompress gzipped UTF-8 JSON bytes and validate through STAGED_SNAPSHOT_ADAPTER."""
    raw_json = gzip.decompress(payload)
    return STAGED_SNAPSHOT_ADAPTER.validate_json(raw_json)


def read_staged_snapshot(
    s3_client: S3GetObjectClient,
    bucket: str,
    staging_key: str,
) -> StagedSnapshot:
    """Fetch and deserialize a staged snapshot object from S3."""
    if not bucket or not bucket.strip():
        raise ValueError("bucket must be a non-empty string")
    if not staging_key or not staging_key.strip():
        raise ValueError("staging_key must be a non-empty string")

    response = s3_client.get_object(Bucket=bucket, Key=staging_key)
    payload: bytes = response["Body"].read()
    return deserialize_snapshot(payload)
