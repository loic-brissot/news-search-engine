"""Offline unit tests for indexer partitions, halfvec formatting, and SQS handling (TASK-10)."""

from __future__ import annotations

import json
import math
import re
from datetime import UTC, date, datetime
from typing import Any, cast

import pytest

from nse.contracts import EMBEDDING_DIM, IndexMessage
from nse.db.partitions import partition_name_for_day, week_bounds
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.workers.indexer import (
    ArticleIndexer,
    IndexResult,
    StagingNotReadyError,
    compute_duplicate_group_id,
    format_halfvec_literal,
    index_sqs_once,
)

_PG_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
            "de": LanguageAnalyzerConfig(base="german"),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/world/rss.xml"],
                article_hosts=["www.bbc.co.uk"],
            )
        ],
    )


def _s3_event_body(bucket: str, *keys: str) -> str:
    return json.dumps(
        {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "eventTime": "2026-11-30T00:10:00Z",
                    "s3": {
                        "bucket": {"name": bucket},
                        "object": {"key": key},
                    },
                }
                for key in keys
            ]
        }
    )


@pytest.mark.parametrize(
    ("day", "expected_start", "expected_end", "expected_name"),
    [
        # Monday start of week
        (date(2026, 11, 23), date(2026, 11, 23), date(2026, 11, 30), "articles_w2026_11_23"),
        # Mid-week Wednesday
        (date(2026, 11, 25), date(2026, 11, 23), date(2026, 11, 30), "articles_w2026_11_23"),
        # Sunday end of week
        (date(2026, 11, 29), date(2026, 11, 23), date(2026, 11, 30), "articles_w2026_11_23"),
        # Next Monday
        (date(2026, 11, 30), date(2026, 11, 30), date(2026, 12, 7), "articles_w2026_11_30"),
        # Year boundary: Thursday 2026-01-01 belongs to week starting Monday 2025-12-29
        (date(2026, 1, 1), date(2025, 12, 29), date(2026, 1, 5), "articles_w2025_12_29"),
        # Year boundary: Sunday 2026-01-04 still in 2025-12-29 week
        (date(2026, 1, 4), date(2025, 12, 29), date(2026, 1, 5), "articles_w2025_12_29"),
        # Year boundary: Monday 2026-01-05 starts new week
        (date(2026, 1, 5), date(2026, 1, 5), date(2026, 1, 12), "articles_w2026_01_05"),
        # Year end: Thursday 2026-12-31 -> Monday 2026-12-28 to Monday 2027-01-04
        (date(2026, 12, 31), date(2026, 12, 28), date(2027, 1, 4), "articles_w2026_12_28"),
        # Leap day: Thursday 2024-02-29
        (date(2024, 2, 29), date(2024, 2, 26), date(2024, 3, 4), "articles_w2024_02_26"),
    ],
)
def test_week_bounds_and_partition_name_for_day(
    day: date,
    expected_start: date,
    expected_end: date,
    expected_name: str,
) -> None:
    start, end = week_bounds(day)
    assert start == expected_start
    assert end == expected_end
    assert start.weekday() == 0
    assert (end - start).days == 7
    assert start <= day < end

    part_name = partition_name_for_day(day)
    assert part_name == expected_name
    assert _PG_IDENT_RE.fullmatch(part_name)


def test_week_bounds_coerces_datetime_to_plain_date() -> None:
    dt = datetime(2026, 11, 29, 23, 59, 59, tzinfo=UTC)
    start, end = week_bounds(dt)
    assert type(start) is date
    assert type(end) is date
    assert (start, end) == (date(2026, 11, 23), date(2026, 11, 30))
    assert partition_name_for_day(dt) == "articles_w2026_11_23"


def test_format_halfvec_literal_valid_and_invalid() -> None:
    vec = [0.0] * EMBEDDING_DIM
    vec[0] = 0.12345678
    vec[1] = -0.5
    vec[2] = -0.0
    vec[-1] = 1.0

    literal = format_halfvec_literal(vec)
    assert literal.startswith("[0.12345678,-0.5,0,")
    assert literal.endswith(",1]")
    parts = literal[1:-1].split(",")
    assert len(parts) == EMBEDDING_DIM

    with pytest.raises(ValueError, match="exactly 384"):
        format_halfvec_literal([0.1] * 10)

    bad_nan = [0.0] * EMBEDDING_DIM
    bad_nan[5] = math.nan
    with pytest.raises(ValueError, match="finite float"):
        format_halfvec_literal(bad_nan)

    bad_inf = [0.0] * EMBEDDING_DIM
    bad_inf[7] = math.inf
    with pytest.raises(ValueError, match="finite float"):
        format_halfvec_literal(bad_inf)

    bad_bool: list[Any] = [0.0] * EMBEDDING_DIM
    bad_bool[3] = True
    with pytest.raises(ValueError, match="finite float"):
        format_halfvec_literal(bad_bool)


def test_staging_not_ready_error_metadata() -> None:
    err = StagingNotReadyError("staging/v1/path=live/dt=2026-11-30/hour=00/a-1.json.gz", "intended")
    assert err.code == "staging_not_ready"
    assert err.staging_key.endswith("a-1.json.gz")
    assert err.state == "intended"
    assert "staging_not_ready" in str(err)


def test_index_sqs_once_deletion_and_error_rules() -> None:
    live_url = "http://localhost:5055/000000000000/nse-index-live"

    key_applied = "staging/v1/path=live/dt=2026-11-30/hour=00/art1-1.json.gz"
    key_deleted = "staging/v1/path=live/dt=2026-11-30/hour=00/art2-2.json.gz"
    key_stale = "staging/v1/path=live/dt=2026-11-30/hour=00/art3-1.json.gz"
    key_abandoned = "staging/v1/path=live/dt=2026-11-30/hour=00/art4-1.json.gz"
    key_not_ready = "staging/v1/path=live/dt=2026-11-30/hour=00/art5-1.json.gz"
    key_boom = "staging/v1/path=live/dt=2026-11-30/hour=00/art6-1.json.gz"
    key_replay = "staging/v1/path=live/dt=2026-11-30/hour=00/art7-1.json.gz"

    outcomes: dict[str, IndexResult | Exception] = {
        key_applied: IndexResult("applied", key_applied, "art1", 1),
        key_deleted: IndexResult("deleted", key_deleted, "art2", 2),
        key_stale: IndexResult("skipped_stale", key_stale, "art3", 1),
        key_abandoned: IndexResult("abandoned", key_abandoned, "art4", 1),
        key_not_ready: IndexResult("staging_not_ready", key_not_ready, "art5", 1),
        key_boom: RuntimeError("transient S3 error"),
        key_replay: IndexResult("applied", key_replay, "art7", 1),
    }

    class StubIndexer(ArticleIndexer):
        def index_staging_key(
            self,
            conn: Any,
            s3_client: Any,
            staging_key: str,
            *,
            bucket: str | None = None,
        ) -> IndexResult:
            outcome = outcomes[staging_key]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

    replay_msg = IndexMessage(
        bucket="nse-staging",
        staging_key=key_replay,
        ingest_path="live",
        replay=True,
    )

    raw_batch = [
        {
            "MessageId": "m-applied",
            "ReceiptHandle": "rh-applied",
            "Body": _s3_event_body("nse-staging", key_applied),
        },
        {
            "MessageId": "m-deleted",
            "ReceiptHandle": "rh-deleted",
            "Body": _s3_event_body("nse-staging", key_deleted),
        },
        {
            "MessageId": "m-stale",
            "ReceiptHandle": "rh-stale",
            "Body": _s3_event_body("nse-staging", key_stale),
        },
        {
            "MessageId": "m-abandoned",
            "ReceiptHandle": "rh-abandoned",
            "Body": _s3_event_body("nse-staging", key_abandoned),
        },
        {
            "MessageId": "m-not-ready",
            "ReceiptHandle": "rh-not-ready",
            "Body": _s3_event_body("nse-staging", key_not_ready),
        },
        # Multi-record message: one applied, one not ready -> must NOT delete SQS message
        {
            "MessageId": "m-mixed",
            "ReceiptHandle": "rh-mixed",
            "Body": _s3_event_body("nse-staging", key_applied, key_not_ready),
        },
        {
            "MessageId": "m-boom",
            "ReceiptHandle": "rh-boom",
            "Body": _s3_event_body("nse-staging", key_boom),
        },
        {
            "MessageId": "m-test-event",
            "ReceiptHandle": "rh-test-event",
            "Body": json.dumps({"Event": "s3:TestEvent"}),
        },
        {
            "MessageId": "m-replay",
            "ReceiptHandle": "rh-replay",
            "Body": replay_msg.model_dump_json(),
        },
        {"MessageId": "m-corrupt", "ReceiptHandle": "rh-corrupt", "Body": "{not valid json"},
    ]

    class FakeSQS:
        def __init__(self) -> None:
            self.deleted: list[tuple[str, str]] = []

        def receive_message(
            self,
            *,
            QueueUrl: str,
            MaxNumberOfMessages: int,
            WaitTimeSeconds: int,
        ) -> dict[str, Any]:
            assert QueueUrl == live_url
            return {"Messages": raw_batch}

        def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> dict[str, Any]:
            self.deleted.append((QueueUrl, ReceiptHandle))
            return {}

    sqs = FakeSQS()
    indexer = StubIndexer(seed_config=_seed_config(), staging_bucket="nse-staging")

    batch = index_sqs_once(
        cast(Any, object()),
        cast(Any, object()),
        sqs,
        indexer=indexer,
        live_queue_url=live_url,
    )

    assert batch.queue_name == "live"
    assert batch.received == 10
    assert batch.applied == 3  # m-applied + m-mixed[0] + m-replay
    assert batch.deleted == 1
    assert batch.skipped_stale == 1
    assert batch.abandoned == 1
    assert batch.staging_not_ready == 2  # m-not-ready + m-mixed[1]
    assert batch.failed == 2  # m-boom + m-corrupt

    deleted_handles = [rh for _q, rh in sqs.deleted]
    assert deleted_handles == [
        "rh-applied",
        "rh-deleted",
        "rh-stale",
        "rh-abandoned",
        "rh-test-event",
        "rh-replay",
    ]
    assert "rh-not-ready" not in deleted_handles
    assert "rh-mixed" not in deleted_handles
    assert "rh-boom" not in deleted_handles
    assert "rh-corrupt" not in deleted_handles


def test_index_sqs_once_prioritizes_live_before_backfill() -> None:
    live_url = "http://localhost:5055/000000000000/nse-index-live"
    backfill_url = "http://localhost:5055/000000000000/nse-index-backfill"

    live_key = "staging/v1/path=live/dt=2026-11-30/hour=00/live1-1.json.gz"
    backfill_key = "staging/v1/path=backfill/dt=2026-11-30/hour=00/bf1-1.json.gz"

    class StubIndexer(ArticleIndexer):
        def __init__(self) -> None:
            super().__init__(seed_config=_seed_config(), staging_bucket="nse-staging")
            self.seen_keys: list[str] = []

        def index_staging_key(
            self,
            conn: Any,
            s3_client: Any,
            staging_key: str,
            *,
            bucket: str | None = None,
        ) -> IndexResult:
            self.seen_keys.append(staging_key)
            return IndexResult("applied", staging_key, "id", 1)

    class TwoQueueSQS:
        def __init__(self) -> None:
            self.queues: dict[str, list[dict[str, Any]]] = {
                live_url: [
                    {
                        "MessageId": "m-live",
                        "ReceiptHandle": "rh-live",
                        "Body": _s3_event_body("nse-staging", live_key),
                    }
                ],
                backfill_url: [
                    {
                        "MessageId": "m-bf",
                        "ReceiptHandle": "rh-bf",
                        "Body": _s3_event_body("nse-staging", backfill_key),
                    }
                ],
            }
            self.receive_calls: list[tuple[str, int]] = []
            self.deleted: list[tuple[str, str]] = []

        def receive_message(
            self,
            *,
            QueueUrl: str,
            MaxNumberOfMessages: int,
            WaitTimeSeconds: int,
        ) -> dict[str, Any]:
            self.receive_calls.append((QueueUrl, WaitTimeSeconds))
            msgs = self.queues[QueueUrl]
            self.queues[QueueUrl] = []
            return {"Messages": msgs}

        def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> dict[str, Any]:
            self.deleted.append((QueueUrl, ReceiptHandle))
            return {}

    sqs = TwoQueueSQS()
    indexer = StubIndexer()

    # Pass 1: live has messages -> must drain live WITHOUT even polling backfill!
    b1 = index_sqs_once(
        cast(Any, object()),
        cast(Any, object()),
        sqs,
        indexer=indexer,
        live_queue_url=live_url,
        backfill_queue_url=backfill_url,
        wait_time_seconds=20,
    )
    assert b1.queue_name == "live"
    assert b1.applied == 1
    assert indexer.seen_keys == [live_key]
    assert sqs.receive_calls == [(live_url, 0)]
    assert sqs.deleted == [(live_url, "rh-live")]

    # Pass 2: live is now empty -> falls through to backfill immediately (WaitTimeSeconds=0).
    b2 = index_sqs_once(
        cast(Any, object()),
        cast(Any, object()),
        sqs,
        indexer=indexer,
        live_queue_url=live_url,
        backfill_queue_url=backfill_url,
        wait_time_seconds=20,
    )
    assert b2.queue_name == "backfill"
    assert b2.applied == 1
    assert indexer.seen_keys == [live_key, backfill_key]
    assert sqs.receive_calls == [(live_url, 0), (live_url, 0), (backfill_url, 0)]
    assert sqs.deleted == [(live_url, "rh-live"), (backfill_url, "rh-bf")]

    # Pass 3: both empty -> long-polls live queue with WaitTimeSeconds=20.
    b3 = index_sqs_once(
        cast(Any, object()),
        cast(Any, object()),
        sqs,
        indexer=indexer,
        live_queue_url=live_url,
        backfill_queue_url=backfill_url,
        wait_time_seconds=20,
    )
    assert b3.queue_name is None
    assert b3.received == 0
    assert sqs.receive_calls[-3:] == [(live_url, 0), (backfill_url, 0), (live_url, 20)]


def test_cli_dispatches_indexer_role(monkeypatch: pytest.MonkeyPatch) -> None:
    import nse.cli as cli_module

    captured: dict[str, Any] = {}

    def fake_run(
        *,
        once: bool = False,
        max_messages: int = 10,
        wait_time_seconds: int | None = None,
        **kwargs: Any,
    ) -> int:
        captured["once"] = once
        captured["max_messages"] = max_messages
        captured["wait_time_seconds"] = wait_time_seconds
        return 0

    monkeypatch.setattr("nse.workers.indexer.run_indexer_loop", fake_run)
    rc = cli_module.main(["indexer", "--once", "--max-messages", "5", "--wait-time", "0"])
    assert rc == 0
    assert captured == {"once": True, "max_messages": 5, "wait_time_seconds": 0}


def test_upsert_article_preserves_initial_indexed_at() -> None:
    """Phase 2 / re-check updates must not overwrite the first-indexed timestamp."""
    from datetime import UTC, datetime

    from nse.workers.indexer import upsert_serve_article

    executed_sql: list[str] = []

    class _FakeCur:
        rowcount = 1

        def execute(self, sql: str, params: object = None) -> None:
            executed_sql.append(sql)

    upsert_serve_article(
        _FakeCur(),  # type: ignore[arg-type]
        article_id="a" * 64,
        published_day=datetime(2026, 11, 30, tzinfo=UTC).date(),
        version=2,
        schema_version=1,
        raw_url="https://example.com/news/1",
        canonical_url=None,
        url_host="example.com",
        source_id="bbc-news",
        feed_guid=None,
        categories=[],
        lang="en",
        lang_confidence=0.99,
        lang_source="detected",
        title="Example",
        summary=None,
        summary_source="none",
        published_at=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
        published_at_source="rss",
        updated_at=None,
        first_seen_at=datetime(2026, 11, 30, 12, 1, tzinfo=UTC),
        fetched_at=datetime(2026, 11, 30, 13, 0, tzinfo=UTC),
        staged_at=datetime(2026, 11, 30, 13, 0, tzinfo=UTC),
        content_hash="b" * 64,
        content_quality=3,
        tdm_reserved=False,
        ingest_path="live",
        bronze_pointer="s3://bronze/obj.gz",
        feed_bronze_pointer=None,
        embedding_literal="[0.0]",
        embedding_model="intfloat/multilingual-e5-small",
        embedding_input="Example",
        ts_config="english",
        body_text="Example body",
        pipeline_version="3.0.0",
    )
    upsert_sql = next(sql for sql in executed_sql if "ON CONFLICT" in sql)
    assert "indexed_at = serve.articles.indexed_at" in upsert_sql
    assert "indexed_at = now()" not in upsert_sql


@pytest.mark.parametrize(
    ("content_hash", "expected"),
    [
        (None, None),
        ("", None),
        ("   ", None),
        ("sha256-abc123", "sha256-abc123"),
        ("  sha256-abc123  ", "sha256-abc123"),
    ],
)
def test_compute_duplicate_group_id(content_hash: str | None, expected: str | None) -> None:
    assert compute_duplicate_group_id(content_hash) == expected
