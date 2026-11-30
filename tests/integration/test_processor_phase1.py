"""Integration tests for Phase 1 processor with Postgres, moto S3/SQS, and E5Embedder (TASK-9)."""

from __future__ import annotations

import math
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest

from nse.config import Settings
from nse.contracts import (
    EMBEDDING_DIM,
    IndexMessage,
    InvalidReason,
    ProcessMessage,
    StagedArticleUpsert,
    parse_s3_event_records,
)
from nse.embeddings import E5Embedder, get_embedder
from nse.seeds import SeedConfig, load_seed_config
from nse.staging import (
    allocate_staging_intent,
    get_staged_intent,
    read_staged_snapshot,
    sweep_stale_intents,
)
from nse.urls import resolve_or_create_article_identity
from nse.workers.feed_poller import FeedPoller
from nse.workers.processor import Phase1Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "feeds"
BBC_RSS_PATH = FIXTURES_DIR / "bbc_rss.xml"
BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _list_bucket_keys(s3: S3Client, bucket: str) -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            if "Key" in obj:
                keys.append(obj["Key"])
    return sorted(keys)


def _receive_index_messages(
    sqs: SQSClient,
    queue_url: str,
    *,
    expected_count: int = 1,
    timeout_s: float = 3.0,
) -> list[IndexMessage]:
    deadline = time.monotonic() + timeout_s
    parsed: list[IndexMessage] = []
    while time.monotonic() < deadline and len(parsed) < expected_count:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        messages = resp.get("Messages", [])
        for msg in messages:
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
            parsed.extend(parse_s3_event_records(msg["Body"]))
        if len(parsed) < expected_count:
            time.sleep(0.1)
    return parsed


def _make_feed_message(**overrides: Any) -> ProcessMessage:
    base: dict[str, Any] = {
        "kind": "feed_item",
        "source_id": "bbc-news",
        "raw_url": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?utm_source=rss",
        "bronze_pointer": (
            "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/deadbeef.gz"
        ),
        "feed_url": BBC_FEED_URL,
        "feed_guid": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o#0",
        "title": "Global markets rally on energy news",
        "summary": "Stocks rise across Europe after fresh energy grid investments.",
        "published_at": datetime(2026, 11, 29, 14, 15, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 11, 29, 14, 20, 0, tzinfo=UTC),
        "categories": ["Business", "Energy"],
        "feed_lang": "en",
        "discovered_at": datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return ProcessMessage(**base)


def test_phase1_new_feed_item_with_summary_stages_and_notifies_index_live(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    now = datetime(2026, 11, 29, 14, 35, 0, tzinfo=UTC)
    msg = _make_feed_message()

    result = processor.process_feed_item(pg_conn, s3_client, msg, now=now)

    assert result.status == "staged"
    assert result.version == 1
    assert result.article_id is not None
    assert result.staging_key is not None
    assert result.reason is None
    assert result.snapshot is not None

    # Verify snapshot persisted in moto S3 matches contract and real 384-d E5 embedding.
    loaded = read_staged_snapshot(s3_client, local_settings.staging_bucket, result.staging_key)
    assert isinstance(loaded, StagedArticleUpsert)
    assert loaded == result.snapshot
    assert loaded.content_quality == 2
    assert loaded.summary == "Stocks rise across Europe after fresh energy grid investments."
    assert loaded.summary_source == "rss"
    assert loaded.published_at == datetime(2026, 11, 29, 14, 15, 0, tzinfo=UTC)
    assert loaded.published_at_source == "feed"
    assert loaded.published_day == date(2026, 11, 29)
    assert loaded.first_seen_at == datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC)
    assert loaded.staged_at == now
    assert loaded.lang == "en"
    assert loaded.lang_source == "detected"
    assert 0.80 <= loaded.lang_confidence <= 1.0
    assert loaded.url_host == "www.bbc.co.uk"
    assert loaded.raw_url == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    assert loaded.bronze_pointer == msg.bronze_pointer
    assert loaded.feed_bronze_pointer == msg.bronze_pointer
    assert loaded.body_text is None
    assert loaded.embedding_model == e5_embedder.embedding_model
    assert loaded.embedding_input == "title_summary"
    assert len(loaded.embedding) == EMBEDDING_DIM
    norm = math.sqrt(sum(v * v for v in loaded.embedding))
    assert norm == pytest.approx(1.0, abs=1e-3)

    # Verify ops.staged_log row is written and ctl.article_registry updated.
    intent_rec = get_staged_intent(pg_conn, result.staging_key)
    assert intent_rec is not None
    assert intent_rec.state == "written"
    assert intent_rec.version == 1
    assert intent_rec.written_at is not None

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, last_staged_key, inflight_staging_key, phase2_state, feed_fingerprint
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (result.article_id,),
        )
        row = cur.fetchone()
    assert row is not None
    assert row[0] == 1
    assert row[1] == result.staging_key
    assert row[2] is None
    assert row[3] == "pending"
    assert row[4] is not None

    # Verify S3 -> SQS notification delivered to nse-index-live.
    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    events = _receive_index_messages(sqs_client, live_url, expected_count=1)
    assert len(events) == 1
    assert events[0].bucket == local_settings.staging_bucket
    assert events[0].staging_key == result.staging_key
    assert events[0].ingest_path == "live"


def test_phase1_item_without_summary_stages_quality_1_title_only_embedding(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    now = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    msg = _make_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/no-summary-story",
        summary=None,
        published_at=now + timedelta(hours=3),  # Future date -> falls back to first_seen_at
    )

    result = processor.process_feed_item(pg_conn, s3_client, msg, now=now)

    assert result.status == "staged"
    assert result.version == 1
    assert result.snapshot is not None
    assert result.snapshot.content_quality == 1
    assert result.snapshot.summary is None
    assert result.snapshot.summary_source == "none"
    assert result.snapshot.embedding_input == "title"
    assert len(result.snapshot.embedding) == EMBEDDING_DIM
    assert result.snapshot.published_at == datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC)
    assert result.snapshot.published_at_source == "first_seen"
    assert result.snapshot.published_day == date(2026, 11, 29)


def test_processing_same_message_twice_yields_single_version(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    t1 = datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=2)
    msg = _make_feed_message(raw_url="https://www.bbc.co.uk/news/articles/idempotent-story")

    r1 = processor.process_feed_item(pg_conn, s3_client, msg, now=t1)
    r2 = processor.process_feed_item(pg_conn, s3_client, msg, now=t2)

    assert r1.status == "staged"
    assert r1.version == 1
    assert r2.status == "unchanged"
    assert r2.article_id == r1.article_id
    assert r2.version is None
    assert r2.staging_key == r1.staging_key

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ops.staged_log;")
        assert cur.fetchone() == (1,)
        cur.execute(
            "SELECT version FROM ctl.article_registry WHERE article_id = %s;",
            (r1.article_id,),
        )
        assert cur.fetchone() == (1,)

    assert _list_bucket_keys(s3_client, local_settings.staging_bucket) == [r1.staging_key]


def test_known_url_tracking_params_and_fingerprint_change_behavior(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    t1 = datetime(2026, 11, 29, 23, 50, 0, tzinfo=UTC)
    t2 = datetime(2026, 11, 30, 0, 10, 0, tzinfo=UTC)  # Next UTC day!
    t3 = datetime(2026, 11, 30, 0, 20, 0, tzinfo=UTC)

    msg_v1 = _make_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/tracked-story?utm_source=rss",
        discovered_at=t1,
    )
    r1 = processor.process_feed_item(pg_conn, s3_client, msg_v1, now=t1)
    assert r1.status == "staged"
    assert r1.version == 1
    assert r1.snapshot is not None
    assert r1.snapshot.published_day == date(2026, 11, 29)

    # Same URL with different tracking params and identical fingerprint -> NO new version.
    msg_same_fp = _make_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/tracked-story?utm_source=twitter&fbclid=xyz",
        discovered_at=t2,
    )
    r2 = processor.process_feed_item(pg_conn, s3_client, msg_same_fp, now=t2)
    assert r2.status == "unchanged"
    assert r2.article_id == r1.article_id
    assert len(_list_bucket_keys(s3_client, local_settings.staging_bucket)) == 1

    # Changed summary on the next UTC day -> creates version 2 with SAME article_id and
    # unchanged frozen published_day!
    msg_edited = _make_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/tracked-story?utm_campaign=update",
        summary="Updated summary: grid investments expand to offshore wind.",
        discovered_at=t3,
    )
    r3 = processor.process_feed_item(pg_conn, s3_client, msg_edited, now=t3)
    assert r3.status == "staged"
    assert r3.version == 2
    assert r3.article_id == r1.article_id
    assert r3.snapshot is not None
    assert r3.snapshot.published_day == date(2026, 11, 29)
    assert r3.snapshot.first_seen_at == t1
    assert r3.snapshot.summary == "Updated summary: grid investments expand to offshore wind."

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT version, state FROM ops.staged_log WHERE article_id = %s ORDER BY version;",
            (r1.article_id,),
        )
        assert cur.fetchall() == [(1, "written"), (2, "written")]

    assert len(_list_bucket_keys(s3_client, local_settings.staging_bucket)) == 2


def test_invalid_phase1_items_are_not_staged(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    now = datetime(2026, 11, 29, 17, 0, 0, tzinfo=UTC)

    res_no_title = processor.process_feed_item(
        pg_conn,
        s3_client,
        _make_feed_message(title="   "),
        now=now,
    )
    res_bad_url = processor.process_feed_item(
        pg_conn,
        s3_client,
        _make_feed_message(raw_url="ftp://www.bbc.co.uk/news/articles/bad-scheme"),
        now=now,
    )

    assert res_no_title.status == "invalid"
    assert res_no_title.reason == InvalidReason.MISSING_TITLE
    assert res_bad_url.status == "invalid"
    assert res_bad_url.reason == InvalidReason.INVALID_URL

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ctl.article_registry;")
        assert cur.fetchone() == (0,)
        cur.execute("SELECT count(*) FROM ops.staged_log;")
        assert cur.fetchone() == (0,)

    assert _list_bucket_keys(s3_client, local_settings.staging_bucket) == []


def test_abandoned_tx1_does_not_suppress_phase1_redelivery(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    t1 = datetime(2026, 11, 29, 18, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=6)
    msg = _make_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/crash-before-put-phase1",
        discovered_at=t1,
    )

    # Simulate Tx1 crash before S3 PUT, followed by sweeper marking v1 abandoned.
    identity = resolve_or_create_article_identity(
        pg_conn,
        msg.raw_url,
        source_id=msg.source_id,
        first_seen_at=t1,
    )
    intent_v1 = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
        set_phase2_pending=True,
    )
    assert intent_v1.version == 1

    sweep = sweep_stale_intents(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(0),
    )
    assert sweep.abandoned == 1

    # Redelivered message MUST stage cleanly at version 2 (not skipped as unchanged).
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    res = processor.process_feed_item(pg_conn, s3_client, msg, now=t2)
    assert res.status == "staged"
    assert res.version == 2
    assert res.article_id == identity.article_id


def test_process_sqs_once_defers_inflight_article_without_deleting_message(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    now = datetime(2026, 11, 29, 18, 30, 0, tzinfo=UTC)
    process_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    msg = _make_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/inflight-sqs-defer",
        discovered_at=now,
    )
    identity = resolve_or_create_article_identity(
        pg_conn,
        msg.raw_url,
        source_id=msg.source_id,
        first_seen_at=now,
    )
    intent = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=now,
        set_phase2_pending=True,
    )

    sqs_client.send_message(QueueUrl=process_queue_url, MessageBody=msg.model_dump_json())

    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    batch = process_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        processor=processor,
        queue_url=process_queue_url,
        max_messages=10,
        wait_time_seconds=0,
        now=now,
    )
    assert batch.received == 1
    assert batch.deferred == 1
    assert batch.staged == 0
    assert batch.results[0].status == "deferred"
    assert batch.results[0].article_id == identity.article_id
    assert batch.results[0].staging_key == intent.staging_key

    # Message was NOT deleted (still in flight on SQS queue).
    attrs = sqs_client.get_queue_attributes(
        QueueUrl=process_queue_url,
        AttributeNames=["ApproximateNumberOfMessagesNotVisible"],
    )["Attributes"]
    assert int(attrs["ApproximateNumberOfMessagesNotVisible"]) == 1


def test_end_to_end_feed_poller_to_processor_sqs_to_index_live(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    raw_rss = BBC_RSS_PATH.read_bytes()
    process_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    index_live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    bbc_publisher = seed_config.get_publisher("bbc-news")

    t_poll = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)
    t_proc = datetime(2026, 11, 29, 14, 41, 0, tzinfo=UTC)

    transport = httpx.MockTransport(
        lambda _req: httpx.Response(
            200,
            content=raw_rss,
            headers={"Content-Type": "application/rss+xml; charset=utf-8"},
        )
    )
    with (
        httpx.Client(transport=transport) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
    ):
        poll_result = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc_publisher,
            feed_url=BBC_FEED_URL,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t_poll,
        )
    assert poll_result.ok
    assert poll_result.emitted == 3

    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    batch = process_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        processor=processor,
        queue_url=process_queue_url,
        max_messages=10,
        wait_time_seconds=0,
        now=t_proc,
    )
    assert batch.received == 3
    assert batch.staged == 3
    assert batch.unchanged == 0
    assert batch.invalid == 0
    assert batch.deferred == 0
    assert batch.failed == 0

    # Verify nse-process queue is now empty (all messages deleted).
    leftover = sqs_client.receive_message(
        QueueUrl=process_queue_url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=0,
    )
    assert leftover.get("Messages", []) == []

    # Verify 3 snapshots staged in nse-staging and 3 written rows in ops.staged_log.
    staged_keys = _list_bucket_keys(s3_client, local_settings.staging_bucket)
    assert len(staged_keys) == 3

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ops.staged_log WHERE state = 'written';")
        assert cur.fetchone() == (3,)

    # Verify S3 -> SQS notifications arrived on nse-index-live for all 3 snapshots.
    index_events = _receive_index_messages(sqs_client, index_live_url, expected_count=3)
    assert len(index_events) == 3
    assert {ev.staging_key for ev in index_events} == set(staged_keys)
    assert all(ev.ingest_path == "live" for ev in index_events)
