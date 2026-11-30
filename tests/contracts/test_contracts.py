"""Contract tests: snapshot/message/reason validation, schema drift, and additive compatibility."""

from __future__ import annotations

import copy
import json
import math
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError
from pyiceberg.schema import Schema

from nse.contracts import (
    ALL_FILTERED_REASONS,
    ALL_INVALID_REASONS,
    DEFAULT_SCHEMAS_DIR,
    EMBEDDING_DIM,
    ICEBERG_TABLE_SCHEMAS,
    SILVER_TABLE_MODELS,
    STAGED_SNAPSHOT_ADAPTER,
    ArticleFetchMessage,
    FilteredReason,
    IndexMessage,
    InvalidReason,
    OutcomeKind,
    ProcessMessage,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
    build_all_schemas,
    build_iceberg_schema,
    build_postgres_serve_articles_spec,
    check_directory_compatibility,
    check_iceberg_schema_compatibility,
    check_json_schema_compatibility,
    check_postgres_spec_compatibility,
    check_schemas_compatibility,
    find_schema_drift,
    outcome_for_reason,
    parse_s3_event_records,
    render_all_schemas,
    write_schemas,
)


def _section_4_1_snapshot_payload(*, embedding: list[float] | None = None) -> dict[str, Any]:
    """Return the exact §4.1 example staged snapshot with a 384-d embedding."""
    vector = (
        [0.0123, -0.0456, 0.0789] + [0.001 * ((i % 10) - 5) for i in range(EMBEDDING_DIM - 3)]
        if embedding is None
        else embedding
    )
    return {
        "schema_version": 2,
        "op": "upsert",
        "article_id": "9f2c41a0b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7e41a",
        "version": 3,
        "published_day": "2026-11-29",
        "ingest_path": "live",
        "source_id": "bbc-news",
        "raw_url": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        "canonical_url": "https://www.bbc.com/news/articles/c4g7xk2v9q1o",
        "lang": "en",
        "lang_confidence": 0.97,
        "lang_source": "detected",
        "title": "Example headline",
        "summary": "Publisher-authored summary.",
        "summary_source": "rss",
        "published_at": "2026-11-29T18:42:00Z",
        "published_at_source": "jsonld",
        "first_seen_at": "2026-11-29T18:47:12Z",
        "staged_at": "2026-11-29T18:58:03Z",
        "content_quality": 3,
        "content_hash": "b71e9c2a4d5e6f7a8b9c0d1e2f3a4b5c",
        "body_text": "Article body text (internal, 30 days)",
        "bronze_pointer": (
            "s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/5d1a0000.gz"
        ),
        "embedding_model": "multilingual-e5-small@rev1",
        "embedding_input": "title_body",
        "embedding": vector,
        "pipeline_version": "0.3.0",
    }


# ---------------------------------------------------------------------------
# Staged snapshots (§4.1, D7)
# ---------------------------------------------------------------------------


def test_section_4_1_example_snapshot_validates() -> None:
    payload = _section_4_1_snapshot_payload()
    snapshot = STAGED_SNAPSHOT_ADAPTER.validate_python(payload)

    assert isinstance(snapshot, StagedArticleUpsert)
    assert snapshot.op == "upsert"
    assert snapshot.schema_version == 2
    assert snapshot.version == 3
    assert snapshot.published_day == date(2026, 11, 29)
    assert snapshot.ingest_path == "live"
    assert snapshot.content_quality == 3
    assert len(snapshot.embedding) == EMBEDDING_DIM
    assert snapshot.categories == []
    assert snapshot.aliases == []
    assert snapshot.tdm_reserved is False

    # Round-trip via JSON matches the discriminated union contract.
    reparsed = STAGED_SNAPSHOT_ADAPTER.validate_json(snapshot.model_dump_json())
    assert reparsed == snapshot


def test_staged_snapshot_with_aliases_validates() -> None:
    payload = _section_4_1_snapshot_payload()
    payload["url_host"] = "www.bbc.co.uk"
    payload["feed_guid"] = "bbc-guid-123"
    payload["categories"] = ["world", "europe"]
    payload["aliases"] = [
        {
            "url": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
            "alias_hash": "hash-raw",
            "kind": "raw",
        },
        {
            "url": "https://www.bbc.com/news/articles/c4g7xk2v9q1o",
            "alias_hash": "hash-canonical",
            "kind": "canonical",
        },
    ]

    snapshot = STAGED_SNAPSHOT_ADAPTER.validate_python(payload)
    assert isinstance(snapshot, StagedArticleUpsert)
    assert len(snapshot.aliases) == 2
    assert snapshot.aliases[0] == UrlAliasInput(
        url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        alias_hash="hash-raw",
        kind="raw",
    )


def test_staged_tombstone_delete_with_superseded_by_validates() -> None:
    payload = {
        "schema_version": 2,
        "op": "delete",
        "article_id": "loser-article-id",
        "version": 4,
        "published_day": "2026-11-29",
        "staged_at": "2026-11-29T19:05:00Z",
        "superseded_by": "survivor-article-id",
        "reason": "identity_collision",
        "pipeline_version": "0.3.0",
    }

    snapshot = STAGED_SNAPSHOT_ADAPTER.validate_python(payload)
    assert isinstance(snapshot, StagedArticleDelete)
    assert snapshot.op == "delete"
    assert snapshot.superseded_by == "survivor-article-id"
    assert snapshot.reason == "identity_collision"


@pytest.mark.parametrize(
    "bad_embedding",
    [
        [],
        [0.0123, -0.0456, 0.0789],
        [0.0] * (EMBEDDING_DIM - 1),
        [0.0] * (EMBEDDING_DIM + 1),
        [math.nan] + [0.0] * (EMBEDDING_DIM - 1),
        [math.inf] + [0.0] * (EMBEDDING_DIM - 1),
        [-math.inf] + [0.0] * (EMBEDDING_DIM - 1),
    ],
    ids=["empty", "len-3", "len-383", "len-385", "nan", "pos-inf", "neg-inf"],
)
def test_snapshot_rejects_invalid_embedding(bad_embedding: list[float]) -> None:
    payload = _section_4_1_snapshot_payload(embedding=bad_embedding)
    with pytest.raises(ValidationError):
        STAGED_SNAPSHOT_ADAPTER.validate_python(payload)


def test_snapshot_rejects_naive_datetime() -> None:
    payload = _section_4_1_snapshot_payload()
    payload["published_at"] = "2026-11-29T18:42:00"
    with pytest.raises(ValidationError):
        STAGED_SNAPSHOT_ADAPTER.validate_python(payload)


# ---------------------------------------------------------------------------
# Queue messages & D8 rejection reason codes
# ---------------------------------------------------------------------------


def test_queue_messages_validate() -> None:
    process_feed = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/a.gz",
        feed_url="https://feeds.bbci.co.uk/news/rss.xml",
        feed_guid="urn:bbc:123",
        title="Headline",
        summary="Summary",
        published_at=datetime(2026, 11, 29, 18, 0, tzinfo=UTC),
        categories=["world"],
        feed_lang="en",
        discovered_at=datetime(2026, 11, 29, 18, 5, tzinfo=UTC),
        emitted_key="feed:bbc-news:item1",
    )
    assert process_feed.kind == "feed_item"

    process_page = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/b.gz",
        article_id="9f2c41a0",
        final_url="https://www.bbc.com/news/articles/c4g7xk2v9q1o",
        fetched_at=datetime(2026, 11, 29, 18, 6, tzinfo=UTC),
        http_status=200,
        content_type="text/html; charset=utf-8",
        emitted_key="page:9f2c41a0:1",
    )
    assert process_page.http_status == 200

    fetch_msg = ArticleFetchMessage(
        article_id="9f2c41a0",
        raw_url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        source_id="bbc-news",
        host="www.bbc.co.uk",
        deferral_count=2,
        recheck=False,
        enqueued_at=datetime(2026, 11, 29, 18, 5, tzinfo=UTC),
        emitted_key="fetch:9f2c41a0:0",
    )
    assert fetch_msg.deferral_count == 2

    index_msg = IndexMessage(
        bucket="nse-staging",
        staging_key="staging/v1/path=live/dt=2026-11-29/hour=18/9f2c41a0-1.json.gz",
        ingest_path="live",
        event_time=datetime(2026, 11, 29, 18, 6, tzinfo=UTC),
        replay=True,
    )
    assert index_msg.replay is True


def test_parse_s3_event_notification_json() -> None:
    s3_event_body = json.dumps(
        {
            "Records": [
                {
                    "eventVersion": "2.1",
                    "eventSource": "aws:s3",
                    "awsRegion": "eu-west-1",
                    "eventTime": "2026-11-29T18:58:04.123Z",
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": "nse-staging"},
                        "object": {
                            "key": (
                                "staging/v1/path%3Dlive/dt%3D2026-11-29/hour%3D18/"
                                "9f2c41a0-3.json.gz"
                            ),
                            "size": 2048,
                        },
                    },
                },
                {
                    "eventVersion": "2.1",
                    "eventSource": "aws:s3",
                    "awsRegion": "eu-west-1",
                    "eventTime": "2026-11-29T19:01:00.000Z",
                    "eventName": "ObjectCreated:CompleteMultipartUpload",
                    "s3": {
                        "bucket": {"name": "nse-staging"},
                        "object": {
                            "key": (
                                "staging/v1/path=backfill/dt=2026-11-29/hour=19/abc123-1.json.gz"
                            ),
                        },
                    },
                },
            ]
        }
    )

    messages = parse_s3_event_records(s3_event_body)
    assert len(messages) == 2
    assert messages[0].bucket == "nse-staging"
    assert (
        messages[0].staging_key == "staging/v1/path=live/dt=2026-11-29/hour=18/9f2c41a0-3.json.gz"
    )
    assert messages[0].ingest_path == "live"
    assert messages[0].replay is False
    assert messages[0].event_time == datetime(2026, 11, 29, 18, 58, 4, 123000, tzinfo=UTC)

    assert messages[1].ingest_path == "backfill"
    assert messages[1].staging_key == (
        "staging/v1/path=backfill/dt=2026-11-29/hour=19/abc123-1.json.gz"
    )


def test_parse_s3_test_event_returns_empty_list() -> None:
    test_event = json.dumps(
        {
            "Service": "Amazon S3",
            "Event": "s3:TestEvent",
            "Time": "2026-11-29T18:00:00.000Z",
            "Bucket": "nse-staging",
        }
    )
    assert parse_s3_event_records(test_event) == []


def test_all_d8_reason_codes_present_and_mapped() -> None:
    expected_filtered = {
        "unsupported_language",
        "robots_disallowed",
        "tdm_opt_out",
        "body_too_short",
        "stale_in_crawl",
        "host_budget_exceeded",
        "blocked",
    }
    expected_invalid = {
        "unparsable_xml",
        "missing_title",
        "invalid_url",
        "absurd_date",
        "encoding_error",
        "empty_extraction",
        "schema_validation_failed",
    }

    assert {r.value for r in FilteredReason} == expected_filtered
    assert {r.value for r in InvalidReason} == expected_invalid
    assert {o.value for o in OutcomeKind} == {"filtered", "invalid", "failed"}

    for filtered_reason in ALL_FILTERED_REASONS:
        assert outcome_for_reason(filtered_reason) == OutcomeKind.FILTERED
    for invalid_reason in ALL_INVALID_REASONS:
        assert outcome_for_reason(invalid_reason) == OutcomeKind.INVALID


# ---------------------------------------------------------------------------
# Iceberg and Postgres contract builders
# ---------------------------------------------------------------------------


def test_iceberg_schemas_build_valid_pyiceberg_schemas_for_all_five_tables() -> None:
    expected_tables = {"articles", "article_bodies", "url_aliases", "fetch_log", "rejections"}
    assert set(SILVER_TABLE_MODELS.keys()) == expected_tables
    assert set(ICEBERG_TABLE_SCHEMAS.keys()) == expected_tables

    for table_name, model in SILVER_TABLE_MODELS.items():
        schema = build_iceberg_schema(model)
        assert isinstance(schema, Schema)
        assert schema == ICEBERG_TABLE_SCHEMAS[table_name]
        # Round-trip through official Iceberg JSON spec representation.
        reparsed = Schema.model_validate(schema.model_dump(mode="json"))
        assert reparsed == schema
        # Every field ID (including nested list element IDs) must be unique.
        assert len(schema.field_ids) == len(set(schema.field_ids))

    articles_schema = ICEBERG_TABLE_SCHEMAS["articles"]
    field_names = {f.name for f in articles_schema.fields}
    assert "indexed_at" not in field_names
    assert "duplicate_group_id" not in field_names
    assert {"article_id", "published_day", "version", "embedding", "bronze_pointer"} <= field_names


def test_postgres_serve_articles_spec() -> None:
    spec = build_postgres_serve_articles_spec()
    assert spec["schema"] == "serve"
    assert spec["table"] == "articles"
    assert spec["primary_key"] == ["article_id", "published_day"]
    assert spec["partition_by"] == {
        "strategy": "range",
        "column": "published_day",
        "interval": "weekly",
    }

    by_name = {col["name"]: col for col in spec["columns"]}
    assert by_name["embedding"] == {
        "name": "embedding",
        "pg_type": f"halfvec({EMBEDDING_DIM})",
        "nullable": False,
    }
    assert by_name["search_tsv"] == {
        "name": "search_tsv",
        "pg_type": "tsvector",
        "nullable": False,
    }
    assert by_name["indexed_at"]["nullable"] is False
    assert by_name["canonical_url"]["nullable"] is True


def test_silver_holds_no_grouping_field_while_serve_holds_duplicate_group_id() -> None:
    """D13 / TASK-42 AC #3: grouping lives in serve.articles, never written to silver."""
    forbidden_grouping_fields = {
        "duplicate_group_id",
        "duplicates",
        "duplicate_group",
        "group_id",
    }

    for table_name, model in SILVER_TABLE_MODELS.items():
        model_fields = set(model.model_fields.keys())
        assert not (model_fields & forbidden_grouping_fields), (
            f"Silver model {table_name} must not contain grouping fields: "
            f"{sorted(model_fields & forbidden_grouping_fields)}"
        )

        iceberg_fields = {f.name for f in ICEBERG_TABLE_SCHEMAS[table_name].fields}
        assert not (iceberg_fields & forbidden_grouping_fields), (
            f"Iceberg schema {table_name} must not contain grouping fields: "
            f"{sorted(iceberg_fields & forbidden_grouping_fields)}"
        )

        committed_iceberg = json.loads(
            (DEFAULT_SCHEMAS_DIR / "iceberg" / f"{table_name}.json").read_text(encoding="utf-8")
        )
        committed_names = {f["name"] for f in committed_iceberg["fields"]}
        assert not (committed_names & forbidden_grouping_fields), (
            f"Committed schemas/iceberg/{table_name}.json must not contain grouping fields"
        )

    serve_spec = json.loads(
        (DEFAULT_SCHEMAS_DIR / "postgres" / "serve_articles.json").read_text(encoding="utf-8")
    )
    serve_cols = {c["name"]: c for c in serve_spec["columns"]}
    assert serve_cols["duplicate_group_id"] == {
        "name": "duplicate_group_id",
        "pg_type": "text",
        "nullable": True,
    }


# ---------------------------------------------------------------------------
# Schema drift checks (AC #3, #4)
# ---------------------------------------------------------------------------


def test_committed_schemas_have_no_drift() -> None:
    drift = find_schema_drift(DEFAULT_SCHEMAS_DIR)
    assert drift == [], "\n".join(drift)


def test_drift_check_fails_when_model_changes_without_regeneration(tmp_path: Path) -> None:
    write_schemas(tmp_path, update_released=False)
    assert find_schema_drift(tmp_path) == []

    # Simulate a model change without regenerating committed artefacts.
    mutated = render_all_schemas()
    articles_data = json.loads(mutated["iceberg/articles.json"])
    articles_data["fields"].append(
        {"id": 999, "name": "unregenerated_col", "required": False, "type": "string"}
    )
    mutated["iceberg/articles.json"] = json.dumps(articles_data, indent=2, sort_keys=True) + "\n"

    drift = find_schema_drift(tmp_path, expected=mutated)
    assert len(drift) == 1
    assert "iceberg/articles.json" in drift[0]


def test_drift_check_fails_when_artefact_is_missing_or_stale(tmp_path: Path) -> None:
    write_schemas(tmp_path, update_released=False)
    (tmp_path / "postgres" / "serve_articles.json").unlink()
    (tmp_path / "orphan.json").write_text("{}\n", encoding="utf-8")

    drift = find_schema_drift(tmp_path)
    assert any("postgres/serve_articles.json" in msg for msg in drift)
    assert any("orphan.json" in msg for msg in drift)


# ---------------------------------------------------------------------------
# Additive-only backward compatibility checks (AC #5, §4.5)
# ---------------------------------------------------------------------------


def test_current_schemas_are_backward_compatible_with_released() -> None:
    errors = check_directory_compatibility(DEFAULT_SCHEMAS_DIR)
    assert errors == [], "\n".join(e.format() for e in errors)


def test_compat_allows_adding_nullable_optional_field_across_all_schema_types() -> None:
    released = build_all_schemas()
    current = copy.deepcopy(released)

    # 1. JSON Schema: add optional nullable field to StagedArticleUpsert
    upsert_def = current["staged_snapshot.schema.json"]["$defs"]["StagedArticleUpsert"]
    upsert_def["properties"]["author_name"] = {
        "anyOf": [{"type": "string"}, {"type": "null"}],
        "default": None,
        "title": "Author Name",
    }

    # 2. Iceberg schema: add nullable field with fresh field ID
    current["iceberg/articles.json"]["fields"].append(
        {"id": 200, "name": "author_name", "required": False, "type": "string"}
    )

    # 3. Postgres spec: add nullable column
    current["postgres/serve_articles.json"]["columns"].append(
        {"name": "author_name", "pg_type": "text", "nullable": True}
    )

    errors = check_schemas_compatibility(released, current)
    assert errors == []


def test_compat_fails_on_removed_field() -> None:
    released = build_all_schemas()

    # JSON Schema removal
    cur_json = copy.deepcopy(released["staged_snapshot.schema.json"])
    del cur_json["$defs"]["StagedArticleUpsert"]["properties"]["summary"]
    json_errors = check_json_schema_compatibility(
        "staged_snapshot.schema.json", released["staged_snapshot.schema.json"], cur_json
    )
    assert any("summary" in e.location and "removed" in e.message for e in json_errors)

    # Iceberg removal
    cur_iceberg = copy.deepcopy(released["iceberg/articles.json"])
    cur_iceberg["fields"] = [f for f in cur_iceberg["fields"] if f["name"] != "summary"]
    ice_errors = check_iceberg_schema_compatibility(
        "iceberg/articles.json", released["iceberg/articles.json"], cur_iceberg
    )
    assert any(e.location == "summary" and "removed" in e.message for e in ice_errors)

    # Postgres removal
    cur_pg = copy.deepcopy(released["postgres/serve_articles.json"])
    cur_pg["columns"] = [c for c in cur_pg["columns"] if c["name"] != "summary"]
    pg_errors = check_postgres_spec_compatibility(
        "postgres/serve_articles.json", released["postgres/serve_articles.json"], cur_pg
    )
    assert any(e.location == "summary" and "removed" in e.message for e in pg_errors)


def test_compat_fails_on_renamed_field() -> None:
    released = build_all_schemas()

    # JSON Schema rename (title -> headline)
    cur_json = copy.deepcopy(released["staged_snapshot.schema.json"])
    upsert_def = cur_json["$defs"]["StagedArticleUpsert"]
    upsert_def["properties"]["headline"] = upsert_def["properties"].pop("title")
    upsert_def["required"] = ["headline" if r == "title" else r for r in upsert_def["required"]]
    json_errors = check_json_schema_compatibility(
        "staged_snapshot.schema.json", released["staged_snapshot.schema.json"], cur_json
    )
    assert any("title" in e.location and "renamed" in e.message for e in json_errors)

    # Iceberg rename (same field ID reused with a new name)
    cur_iceberg = copy.deepcopy(released["iceberg/articles.json"])
    for f in cur_iceberg["fields"]:
        if f["name"] == "title":
            f["name"] = "headline"
    ice_errors = check_iceberg_schema_compatibility(
        "iceberg/articles.json", released["iceberg/articles.json"], cur_iceberg
    )
    assert any(e.location == "title" and "renamed" in e.message for e in ice_errors)

    # Postgres rename (title -> headline)
    cur_pg = copy.deepcopy(released["postgres/serve_articles.json"])
    for c in cur_pg["columns"]:
        if c["name"] == "title":
            c["name"] = "headline"
    pg_errors = check_postgres_spec_compatibility(
        "postgres/serve_articles.json", released["postgres/serve_articles.json"], cur_pg
    )
    assert any(e.location == "title" and "renamed" in e.message for e in pg_errors)


def test_compat_fails_on_nullable_field_made_required() -> None:
    released = build_all_schemas()

    # JSON Schema: canonical_url made required and non-nullable
    cur_json = copy.deepcopy(released["staged_snapshot.schema.json"])
    upsert_def = cur_json["$defs"]["StagedArticleUpsert"]
    upsert_def["properties"]["canonical_url"] = {"title": "Canonical Url", "type": "string"}
    upsert_def["required"].append("canonical_url")
    json_errors = check_json_schema_compatibility(
        "staged_snapshot.schema.json", released["staged_snapshot.schema.json"], cur_json
    )
    assert any("canonical_url" in e.location and "required" in e.message for e in json_errors)
    assert any("canonical_url" in e.location and "non-nullable" in e.message for e in json_errors)

    # Iceberg: canonical_url flipped required=True
    cur_iceberg = copy.deepcopy(released["iceberg/articles.json"])
    for f in cur_iceberg["fields"]:
        if f["name"] == "canonical_url":
            f["required"] = True
    ice_errors = check_iceberg_schema_compatibility(
        "iceberg/articles.json", released["iceberg/articles.json"], cur_iceberg
    )
    assert any(e.location == "canonical_url" and "required" in e.message for e in ice_errors)

    # Postgres: canonical_url flipped nullable=False
    cur_pg = copy.deepcopy(released["postgres/serve_articles.json"])
    for c in cur_pg["columns"]:
        if c["name"] == "canonical_url":
            c["nullable"] = False
    pg_errors = check_postgres_spec_compatibility(
        "postgres/serve_articles.json", released["postgres/serve_articles.json"], cur_pg
    )
    assert any(e.location == "canonical_url" and "NOT NULL" in e.message for e in pg_errors)


def test_compat_fails_on_field_type_change() -> None:
    released = build_all_schemas()

    # JSON Schema: lang_confidence changed from number to string
    cur_json = copy.deepcopy(released["staged_snapshot.schema.json"])
    cur_json["$defs"]["StagedArticleUpsert"]["properties"]["lang_confidence"] = {
        "title": "Lang Confidence",
        "type": "string",
    }
    json_errors = check_json_schema_compatibility(
        "staged_snapshot.schema.json", released["staged_snapshot.schema.json"], cur_json
    )
    assert any("lang_confidence" in e.location and "changed" in e.message for e in json_errors)

    # Iceberg: version changed from long to int
    cur_iceberg = copy.deepcopy(released["iceberg/articles.json"])
    for f in cur_iceberg["fields"]:
        if f["name"] == "version":
            f["type"] = "int"
    ice_errors = check_iceberg_schema_compatibility(
        "iceberg/articles.json", released["iceberg/articles.json"], cur_iceberg
    )
    assert any(e.location == "version" and "type changed" in e.message for e in ice_errors)

    # Postgres: version changed from bigint to integer
    cur_pg = copy.deepcopy(released["postgres/serve_articles.json"])
    for c in cur_pg["columns"]:
        if c["name"] == "version":
            c["pg_type"] = "integer"
    pg_errors = check_postgres_spec_compatibility(
        "postgres/serve_articles.json", released["postgres/serve_articles.json"], cur_pg
    )
    assert any(e.location == "version" and "type changed" in e.message for e in pg_errors)


def test_compat_fails_on_adding_new_required_field() -> None:
    released = build_all_schemas()
    current = copy.deepcopy(released)

    upsert_def = current["staged_snapshot.schema.json"]["$defs"]["StagedArticleUpsert"]
    upsert_def["properties"]["mandatory_new"] = {"type": "string"}
    upsert_def["required"].append("mandatory_new")

    current["iceberg/articles.json"]["fields"].append(
        {"id": 201, "name": "mandatory_new", "required": True, "type": "string"}
    )
    current["postgres/serve_articles.json"]["columns"].append(
        {"name": "mandatory_new", "pg_type": "text", "nullable": False}
    )

    errors = check_schemas_compatibility(released, current)
    assert len(errors) == 3
    assert all("mandatory_new" in e.location for e in errors)
