"""Integration tests for D8 validation routing, quarantine, DLQ redrive, and silver.rejections."""

from __future__ import annotations

import gzip
import json
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog

from nse.admin.dlq import redrive_dlq
from nse.admin.quarantine import replay_quarantine
from nse.config import Settings
from nse.contracts import FilteredReason, InvalidReason, ProcessMessage
from nse.db.blocklist import add_blocklist_entry
from nse.db.quality import record_outcome_event
from nse.embeddings import E5Embedder, get_embedder
from nse.lake import LakeCommitter
from nse.seeds import SeedConfig, load_seed_config
from nse.staging.keys import utc_hour_floor
from nse.validation import QuarantineEnvelope
from nse.workers.processor import Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _list_bucket_keys(s3: S3Client, bucket: str, prefix: str = "") -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if "Key" in obj:
                keys.append(obj["Key"])
    return sorted(keys)


def test_ac3_invalid_input_quarantined_with_pointer_and_dlq_stays_empty(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #3: Invalid Phase 1 & Phase 2 inputs land in S3 quarantine; queue drained; DLQ empty."""
    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    dlq_url = sqs_client.get_queue_url(QueueName=f"{local_settings.queue_process}-dlq")["QueueUrl"]
    t0 = datetime(2026, 11, 29, 14, 20, 0, tzinfo=UTC)

    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )

    # 1. Phase 1 missing title
    p1_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/ac3-missing-title",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/p1.gz",
        title="   ",
        discovered_at=t0,
        emitted_key="feed:ac3:1",
    )
    sqs_client.send_message(QueueUrl=process_url, MessageBody=p1_msg.model_dump_json())

    # 2. Seed valid Phase 1 item, then send invalid Phase 2 empty HTML extraction
    seed_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/ac3-empty-page",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/p1b.gz",
        title="Valid Phase 1 Headline",
        summary="Valid Phase 1 summary.",
        discovered_at=t0,
    )
    p1_ok = processor.process_feed_item(pg_conn, s3_client, seed_msg, now=t0)
    assert p1_ok.status == "staged"
    assert p1_ok.article_id is not None

    empty_bronze_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/ac3-empty.gz"
    empty_bronze_ptr = f"s3://{local_settings.bronze_bucket}/{empty_bronze_key}"
    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key=empty_bronze_key,
        Body=gzip.compress(b"<html><body></body></html>"),
        ContentType="text/html",
        ContentEncoding="gzip",
    )
    p2_bad = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url=seed_msg.raw_url,
        bronze_pointer=empty_bronze_ptr,
        article_id=p1_ok.article_id,
        emitted_key="page:ac3:2",
    )
    sqs_client.send_message(QueueUrl=process_url, MessageBody=p2_bad.model_dump_json())

    batch = process_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        processor=processor,
        queue_url=process_url,
        max_messages=10,
        wait_time_seconds=0,
        now=t0 + timedelta(minutes=1),
    )
    assert batch.received == 2
    assert batch.invalid == 2
    assert batch.failed == 0

    # Queue and DLQ are empty
    assert (
        sqs_client.receive_message(QueueUrl=process_url, MaxNumberOfMessages=10).get("Messages", [])
        == []
    )
    assert (
        sqs_client.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=10).get("Messages", [])
        == []
    )

    q_keys = _list_bucket_keys(
        s3_client,
        local_settings.quarantine_bucket,
        prefix="quarantine/v1/host=www.bbc.co.uk/dt=2026-11-29/",
    )
    assert len(q_keys) == 2

    envelopes = [
        QuarantineEnvelope.model_validate_json(
            s3_client.get_object(Bucket=local_settings.quarantine_bucket, Key=k)["Body"]
            .read()
            .decode("utf-8")
        )
        for k in q_keys
    ]
    by_reason = {env.reason_code: env for env in envelopes}
    assert set(by_reason.keys()) == {
        InvalidReason.MISSING_TITLE.value,
        InvalidReason.EMPTY_EXTRACTION.value,
    }
    assert by_reason[InvalidReason.MISSING_TITLE.value].bronze_pointer == p1_msg.bronze_pointer
    assert by_reason[InvalidReason.EMPTY_EXTRACTION.value].bronze_pointer == empty_bronze_ptr

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT reason_code, quarantine_pointer FROM ops.outcome_log ORDER BY reason_code;"
        )
        rows = cur.fetchall()
    assert len(rows) == 2
    assert all(
        r[1] is not None and r[1].startswith("s3://nse-quarantine/quarantine/v1/") for r in rows
    )


def test_ac4_and_ac6_injected_exception_lands_in_dlq_after_5_receives_and_redrives(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """AC #4 + AC #6: 5 failures move message to DLQ; redrive restores and processes it."""
    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    dlq_url = sqs_client.get_queue_url(QueueName=f"{local_settings.queue_process}-dlq")["QueueUrl"]
    t0 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)

    # Set short VisibilityTimeout=1 on nse-process for fast 5-receive DLQ test; restore later.
    orig_attrs = sqs_client.get_queue_attributes(
        QueueUrl=process_url,
        AttributeNames=["VisibilityTimeout"],
    )["Attributes"]
    orig_vis = orig_attrs.get("VisibilityTimeout", "30")
    sqs_client.set_queue_attributes(QueueUrl=process_url, Attributes={"VisibilityTimeout": "1"})

    try:
        msg = ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url="https://www.bbc.co.uk/news/articles/ac4-dlq-poison",
            bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/dlq.gz",
            title="Transient failure article headline",
            summary="Summary that will succeed once redriven after bug fix.",
            feed_lang="en",
            discovered_at=t0,
        )
        sqs_client.send_message(QueueUrl=process_url, MessageBody=msg.model_dump_json())

        processor = Processor(
            seed_config=seed_config,
            embedder=e5_embedder,
            staging_bucket=local_settings.staging_bucket,
            quarantine_bucket=local_settings.quarantine_bucket,
        )

        # Inject transient exception for 5 receives
        def _boom(*args: Any, **kwargs: Any) -> Any:
            raise RuntimeError("injected transient failure")

        monkeypatch.setattr(processor, "process_message", _boom)

        for _ in range(5):
            batch = process_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                processor=processor,
                queue_url=process_url,
                max_messages=10,
                wait_time_seconds=0,
                now=t0,
            )
            assert batch.received == 1
            assert batch.failed == 1
            time.sleep(1.15)

        # After 5 failed receives, 6th receive on nse-process is empty and message is in DLQ!
        empty_proc = sqs_client.receive_message(QueueUrl=process_url, MaxNumberOfMessages=10)
        assert empty_proc.get("Messages", []) == []

        dlq_attrs = sqs_client.get_queue_attributes(
            QueueUrl=dlq_url,
            AttributeNames=["ApproximateNumberOfMessages"],
        )["Attributes"]
        assert int(dlq_attrs["ApproximateNumberOfMessages"]) == 1

        # Fix the bug (restore Processor.process_message) and run nse-admin dlq redrive (AC #6)
        monkeypatch.undo()
        redrive_res = redrive_dlq(
            sqs_client,
            queue="process",
            settings=local_settings,
            dry_run=False,
        )
        assert redrive_res.inspected == 1
        assert redrive_res.redriven == 1
        assert redrive_res.remaining_approximate == 0

        # DLQ is now empty, and nse-process processes & stages the redriven message cleanly!
        assert (
            sqs_client.receive_message(QueueUrl=dlq_url, MaxNumberOfMessages=10).get("Messages", [])
            == []
        )

        recovered = process_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_url,
            max_messages=10,
            wait_time_seconds=0,
            now=t0 + timedelta(minutes=2),
        )
        assert recovered.received == 1
        assert recovered.staged == 1
        assert recovered.failed == 0
    finally:
        sqs_client.set_queue_attributes(
            QueueUrl=process_url,
            Attributes={"VisibilityTimeout": str(orig_vis)},
        )


def test_ac5_filtered_and_invalid_outcomes_land_in_silver_rejections_idempotently(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #5: Filtered and invalid outcomes in ops.outcome_log land in silver.rejections."""
    hour = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 10, 0, tzinfo=UTC)

    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )

    # 1. Filtered outcome (unsupported_language)
    es_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/ac5-spanish",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/es.gz",
        title="El gobierno anuncia nuevas medidas económicas en Madrid",
        summary="El ministerio presenta su plan anual de inversiones públicas.",
        feed_lang="es",
        discovered_at=hour + timedelta(minutes=5),
        emitted_key="feed:ac5:es",
    )
    res_es = processor.process_feed_item(
        pg_conn, s3_client, es_msg, now=hour + timedelta(minutes=6)
    )
    assert res_es.status == "filtered"
    assert res_es.reason == FilteredReason.UNSUPPORTED_LANGUAGE

    # 2. Invalid outcome (missing_title -> quarantined)
    bad_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/ac5-no-title",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/bad.gz",
        title=" ",
        discovered_at=hour + timedelta(minutes=10),
        emitted_key="feed:ac5:bad",
    )
    res_bad = processor.process_feed_item(
        pg_conn, s3_client, bad_msg, now=hour + timedelta(minutes=11)
    )
    assert res_bad.status == "invalid"
    assert res_bad.reason == InvalidReason.MISSING_TITLE
    assert res_bad.quarantine_pointer is not None

    # 3. Also record a filtered body_too_short outcome directly
    record_outcome_event(
        pg_conn,
        source_id="bbc-news",
        reason=FilteredReason.BODY_TOO_SHORT,
        stage="extract",
        ingest_path="live",
        occurred_at=hour + timedelta(minutes=20),
        lang="en",
        host="www.bbc.co.uk",
        raw_url="https://www.bbc.co.uk/news/articles/ac5-short",
        article_id="art-ac5-short",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/short.gz",
        detail="Body length 42 < 200",
    )

    # Note: ZERO rows were staged in ops.staged_log for this hour!
    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    results = committer.commit_pending_hours(pg_conn, s3_client, now=now)
    assert len(results) == 1
    assert results[0].hour == utc_hour_floor(hour)
    assert results[0].rejections_committed is True
    assert results[0].rejections_appended == 3

    rej_table = iceberg_catalog.load_table(("silver", "rejections"))
    rows = list(rej_table.scan().to_arrow().to_pylist())
    assert len(rows) == 3

    by_reason = {r["reason"]: r for r in rows}
    assert set(by_reason.keys()) == {
        "unsupported_language",
        "missing_title",
        "body_too_short",
    }
    assert by_reason["unsupported_language"]["outcome"] == "filtered"
    assert by_reason["unsupported_language"]["quarantine_pointer"] is None
    assert by_reason["body_too_short"]["outcome"] == "filtered"
    assert by_reason["missing_title"]["outcome"] == "invalid"
    assert by_reason["missing_title"]["quarantine_pointer"] == res_bad.quarantine_pointer

    # Watermark on silver.rejections matches hour
    all_wms = committer.get_all_watermarks()
    assert all_wms["rejections"] == hour

    # Replaying the exact same hour creates ZERO duplicate rejection rows!
    replay_res = committer.commit_hour(pg_conn, s3_client, hour, now=now, force=True)
    assert replay_res.rejections_committed is True
    assert replay_res.rejections_appended == 0
    assert len(list(rej_table.scan().to_arrow().to_pylist())) == 3


def test_ac6_quarantine_replay_re_enqueues_and_respects_blocklist(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #6: nse-admin quarantine replay re-enqueues quarantined items and skips blocked ones."""
    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    t0 = datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC)

    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )

    # Seed an article, then fail Phase 2 with empty extraction -> quarantined
    good_url = "https://www.bbc.co.uk/news/articles/ac6-replay-target"
    blocked_url = "https://www.bbc.co.uk/news/articles/ac6-blocked-target"

    p1_good = processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=good_url,
            bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/g1.gz",
            title="Replayable Phase 1 Headline",
            summary="Original summary.",
            discovered_at=t0,
        ),
        now=t0,
    )
    assert p1_good.article_id is not None

    empty_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/ac6-empty.gz"
    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key=empty_key,
        Body=gzip.compress(b"<html><body></body></html>"),
        ContentType="text/html",
        ContentEncoding="gzip",
    )

    # Quarantine both good_url (missing title in P1) and blocked_url (empty extraction in P2)
    q1 = processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=good_url,
            bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/g2.gz",
            title="  ",
            discovered_at=t0,
        ),
        now=t0,
    )
    assert q1.status == "invalid"

    q2 = processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=blocked_url,
            bronze_pointer=f"s3://{local_settings.bronze_bucket}/{empty_key}",
            title="  ",
            discovered_at=t0,
        ),
        now=t0,
    )
    assert q2.status == "invalid"

    # Add blocked_url to ctl.blocklist before running replay (§4.4)
    add_blocklist_entry(pg_conn, "url", blocked_url, reason="takedown")

    # Dry-run first
    dry = replay_quarantine(
        pg_conn,
        s3_client,
        sqs_client,
        settings=local_settings,
        host="www.bbc.co.uk",
        dt="2026-11-29",
        dry_run=True,
    )
    assert dry.inspected == 2
    assert dry.replayed == 0
    assert dry.would_replay == 1
    assert dry.skipped_blocked == 1
    assert (
        sqs_client.receive_message(QueueUrl=process_url, MaxNumberOfMessages=10).get("Messages", [])
        == []
    )

    # Actual replay
    replayed = replay_quarantine(
        pg_conn,
        s3_client,
        sqs_client,
        settings=local_settings,
        host="www.bbc.co.uk",
        dt="2026-11-29",
        dry_run=False,
    )
    assert replayed.inspected == 2
    assert replayed.replayed == 1
    assert replayed.skipped_blocked == 1

    # Exactly 1 message (for good_url) is back on nse-process
    recv = sqs_client.receive_message(QueueUrl=process_url, MaxNumberOfMessages=10).get(
        "Messages", []
    )
    assert len(recv) == 1
    re_enqueued = ProcessMessage.model_validate_json(recv[0]["Body"])
    assert re_enqueued.raw_url == good_url

    # JSON output format check
    summary = replayed.to_dict()
    assert json.loads(json.dumps(summary))["replayed"] == 1
