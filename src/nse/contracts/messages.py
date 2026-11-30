"""SQS queue message contracts and S3 event notification parser."""

from __future__ import annotations

import json
from typing import Any, Literal
from urllib.parse import unquote_plus

from pydantic import AwareDatetime, BaseModel, Field

from nse.contracts.snapshots import SCHEMA_VERSION, IngestPath

type ProcessMessageKind = Literal["feed_item", "article_page"]

_LIVE_PATH_MARKER = "path=live/"
_BACKFILL_PATH_MARKER = "path=backfill/"


class ProcessMessage(BaseModel):
    """Message sent on the SQS `process` queue for a feed item or fetched article page."""

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    kind: ProcessMessageKind
    source_id: str = Field(..., min_length=1)
    raw_url: str = Field(..., min_length=1)
    bronze_pointer: str = Field(..., min_length=1)

    # Phase 1 feed item fields
    feed_url: str | None = None
    feed_guid: str | None = None
    title: str | None = None
    summary: str | None = None
    published_at: AwareDatetime | None = None
    updated_at: AwareDatetime | None = None
    categories: list[str] = Field(default_factory=list)
    feed_lang: str | None = None
    discovered_at: AwareDatetime | None = None

    # Phase 2 article page fields
    article_id: str | None = None
    final_url: str | None = None
    fetched_at: AwareDatetime | None = None
    http_status: int | None = Field(default=None, ge=100, le=599)
    content_type: str | None = None
    http_charset: str | None = None
    recheck: bool = False
    emitted_key: str | None = None


class ArticleFetchMessage(BaseModel):
    """Message sent on the SQS `article-fetch` queue via the Phase 2 outbox (D5)."""

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    article_id: str = Field(..., min_length=1)
    raw_url: str = Field(..., min_length=1)
    source_id: str = Field(..., min_length=1)
    host: str = Field(..., min_length=1)
    deferral_count: int = Field(default=0, ge=0)
    recheck: bool = False
    enqueued_at: AwareDatetime
    emitted_key: str | None = None


class IndexMessage(BaseModel):
    """Normalized indexing trigger from an S3 staging event notification or manual replay."""

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    bucket: str = Field(..., min_length=1)
    staging_key: str = Field(..., min_length=1)
    ingest_path: IngestPath
    event_time: AwareDatetime | None = None
    replay: bool = False


class QueueMessageContracts(BaseModel):
    """Envelope combining all SQS queue message contracts for schema generation."""

    process: ProcessMessage
    article_fetch: ArticleFetchMessage
    index: IndexMessage


def _infer_ingest_path(staging_key: str) -> IngestPath:
    if _LIVE_PATH_MARKER in staging_key:
        return "live"
    if _BACKFILL_PATH_MARKER in staging_key:
        return "backfill"
    raise ValueError(f"Cannot infer ingest_path from staging key: {staging_key!r}")


def parse_s3_event_records(body: str) -> list[IndexMessage]:
    """Parse an S3-to-SQS event notification JSON body into normalized IndexMessage records."""
    try:
        payload: Any = json.loads(body)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid S3 event JSON: {exc}") from exc

    if not isinstance(payload, dict):
        raise ValueError("S3 event payload must be a JSON object")

    if payload.get("Event") == "s3:TestEvent":
        return []

    records = payload.get("Records")
    if not isinstance(records, list):
        raise ValueError("S3 event payload missing 'Records' list")

    messages: list[IndexMessage] = []
    for record in records:
        if not isinstance(record, dict):
            raise ValueError("Each S3 event record must be a JSON object")

        event_name = record.get("eventName")
        if not isinstance(event_name, str) or not event_name.startswith("ObjectCreated:"):
            continue

        s3_info = record.get("s3")
        if not isinstance(s3_info, dict):
            raise ValueError("S3 event record missing 's3' object")

        bucket_info = s3_info.get("bucket")
        object_info = s3_info.get("object")
        if not isinstance(bucket_info, dict) or not isinstance(object_info, dict):
            raise ValueError("S3 event record missing 's3.bucket' or 's3.object'")

        bucket_name = bucket_info.get("name")
        raw_key = object_info.get("key")
        if not isinstance(bucket_name, str) or not isinstance(raw_key, str):
            raise ValueError("S3 event record missing string bucket name or object key")

        staging_key = unquote_plus(raw_key)
        ingest_path = _infer_ingest_path(staging_key)
        event_time = record.get("eventTime")

        messages.append(
            IndexMessage(
                bucket=bucket_name,
                staging_key=staging_key,
                ingest_path=ingest_path,
                event_time=event_time,
                replay=False,
            )
        )

    return messages
