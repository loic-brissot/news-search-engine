"""Unit tests for contract model edge cases, S3 event parsing, and CLI behavior."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated

import pytest
from pydantic import BaseModel, ValidationError
from pyiceberg.types import StringType

from nse.contracts import (
    EMBEDDING_DIM,
    FilteredReason,
    IcebergFieldSpec,
    InvalidReason,
    OutcomeKind,
    SilverArticle,
    SilverArticleBody,
    SilverFetchLog,
    SilverRejection,
    SilverUrlAlias,
    build_iceberg_schema,
    parse_s3_event_records,
)
from nse.contracts.generate import main as generate_main


def test_silver_table_models_validate_records() -> None:
    now = datetime(2026, 11, 29, 19, 0, tzinfo=UTC)

    article = SilverArticle(
        article_id="art-1",
        published_day=date(2026, 11, 29),
        version=1,
        raw_url="https://example.com/news/1",
        source_id="example",
        lang="en",
        lang_confidence=0.95,
        lang_source="detected",
        title="Breaking News",
        summary_source="none",
        published_at=now,
        published_at_source="feed",
        first_seen_at=now,
        staged_at=now,
        content_quality=1,
        ingest_path="live",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=example.com/dt=2026-11-29/a.gz",
        embedding=[0.0] * EMBEDDING_DIM,
        embedding_model="multilingual-e5-small@rev1",
        embedding_input="title",
        pipeline_version="0.1.0",
    )
    assert article.schema_version == 2

    body = SilverArticleBody(
        article_id="art-1",
        published_day=date(2026, 11, 29),
        content_hash="hash-1",
        body_text="A" * 300,
        staged_at=now,
    )
    assert body.article_id == "art-1"

    alias = SilverUrlAlias(
        alias_hash="alias-1",
        url="https://example.com/news/1",
        kind="raw",
        article_id="art-1",
        created_at=now,
    )
    assert alias.kind == "raw"

    fetch = SilverFetchLog(
        fetch_id="fetch-1",
        fetch_day=date(2026, 11, 29),
        fetched_at=now,
        kind="article",
        source_id="example",
        host="example.com",
        url="https://example.com/news/1",
        http_status=200,
        bytes_received=4096,
        duration_ms=120,
        outcome="ok",
    )
    assert fetch.http_status == 200

    rejection_filtered = SilverRejection(
        rejection_id="rej-1",
        rejected_day=date(2026, 11, 29),
        rejected_at=now,
        outcome=OutcomeKind.FILTERED,
        reason=FilteredReason.BODY_TOO_SHORT,
        stage="validate",
        ingest_path="live",
        pipeline_version="0.1.0",
    )
    assert rejection_filtered.reason == FilteredReason.BODY_TOO_SHORT

    rejection_invalid = SilverRejection(
        rejection_id="rej-2",
        rejected_day=date(2026, 11, 29),
        rejected_at=now,
        outcome=OutcomeKind.INVALID,
        reason=InvalidReason.EMPTY_EXTRACTION,
        stage="extract",
        ingest_path="backfill",
        quarantine_pointer="s3://nse-quarantine/quarantine/v1/host=example.com/dt=2026-11-29/x.json",
        pipeline_version="0.1.0",
    )
    assert rejection_invalid.outcome == OutcomeKind.INVALID


def test_build_iceberg_schema_rejects_duplicate_and_missing_field_specs() -> None:
    class MissingSpec(BaseModel):
        foo: str

    with pytest.raises(ValueError, match="missing IcebergFieldSpec"):
        build_iceberg_schema(MissingSpec)

    class DuplicateId(BaseModel):
        a: Annotated[str, IcebergFieldSpec(1, StringType())]
        b: Annotated[str, IcebergFieldSpec(1, StringType())]

    with pytest.raises(ValueError, match="duplicate Iceberg field_id"):
        build_iceberg_schema(DuplicateId)


@pytest.mark.parametrize(
    "bad_body",
    [
        "not json",
        "[]",
        json.dumps({"not_records": []}),
        json.dumps(
            {
                "Records": [
                    {
                        "eventName": "ObjectCreated:Put",
                        "s3": {
                            "bucket": {"name": "nse-staging"},
                            "object": {"key": "staging/v1/unknown-prefix/a-1.json.gz"},
                        },
                    }
                ]
            }
        ),
    ],
)
def test_parse_s3_event_records_rejects_malformed_payloads(bad_body: str) -> None:
    with pytest.raises(ValueError):
        parse_s3_event_records(bad_body)


def test_parse_s3_event_ignores_non_object_created_events() -> None:
    body = json.dumps(
        {
            "Records": [
                {
                    "eventName": "ObjectRemoved:Delete",
                    "s3": {
                        "bucket": {"name": "nse-staging"},
                        "object": {"key": "staging/v1/path=live/dt=2026-11-29/hour=18/a-1.json.gz"},
                    },
                }
            ]
        }
    )
    assert parse_s3_event_records(body) == []


def test_generate_cli_write_and_check(tmp_path: Path) -> None:
    assert generate_main(["--output-dir", str(tmp_path), "--update-released"]) == 0
    assert generate_main(["--output-dir", str(tmp_path), "--check"]) == 0

    (tmp_path / "staged_snapshot.schema.json").write_text("{}\n", encoding="utf-8")
    assert generate_main(["--output-dir", str(tmp_path), "--check"]) == 1


def test_silver_article_rejects_out_of_range_confidence() -> None:
    now = datetime(2026, 11, 29, 19, 0, tzinfo=UTC)
    with pytest.raises(ValidationError):
        SilverArticle(
            article_id="art-1",
            published_day=date(2026, 11, 29),
            version=1,
            raw_url="https://example.com/news/1",
            source_id="example",
            lang="en",
            lang_confidence=1.5,
            lang_source="detected",
            title="Breaking News",
            summary_source="none",
            published_at=now,
            published_at_source="feed",
            first_seen_at=now,
            staged_at=now,
            content_quality=1,
            ingest_path="live",
            bronze_pointer="s3://nse-bronze/a.gz",
            embedding=[0.0] * EMBEDDING_DIM,
            embedding_model="multilingual-e5-small@rev1",
            embedding_input="title",
            pipeline_version="0.1.0",
        )
