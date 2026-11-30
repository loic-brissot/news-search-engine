"""Integration tests for feed-poller with Postgres, moto S3 bronze, and moto SQS (TASK-8)."""

from __future__ import annotations

import gzip
import hashlib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import psycopg

from nse.config import Settings
from nse.contracts.messages import ProcessMessage
from nse.db.migrate import apply_migrations
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.workers.feed_poller import (
    FeedPoller,
    build_bronze_key,
    load_feed_poll_state,
    load_feed_seen_items,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "feeds"
BBC_RSS_PATH = FIXTURES_DIR / "bbc_rss.xml"
SAMPLE_ATOM_PATH = FIXTURES_DIR / "sample_atom.xml"

BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"
ATOM_FEED_URL = "https://feeds.example-presse.fr/actualites/atom.xml"


def _bbc_publisher() -> PublisherConfig:
    return PublisherConfig(
        id="bbc-news",
        name="BBC News",
        lang="en",
        tier=1,
        feeds=[BBC_FEED_URL],
        article_hosts=["www.bbc.co.uk", "www.bbc.com"],
        article_path_allow=["^/news/"],
    )


def _fr_publisher() -> PublisherConfig:
    return PublisherConfig(
        id="exemple-presse",
        name="Exemple Presse",
        lang="fr",
        tier=2,
        feeds=[ATOM_FEED_URL],
        article_hosts=["www.example-presse.fr"],
    )


def _drain_process_messages(sqs: SQSClient, queue_url: str) -> list[ProcessMessage]:
    received: list[ProcessMessage] = []
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        batch = resp.get("Messages", [])
        if not batch:
            break
        for raw_msg in batch:
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=raw_msg["ReceiptHandle"])
            received.append(ProcessMessage.model_validate_json(raw_msg["Body"]))
    return received


def _list_bucket_keys(s3: S3Client, bucket: str) -> list[str]:
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            if "Key" in obj:
                keys.append(obj["Key"])
    return sorted(keys)


def test_migration_0004_tables_and_idempotency(pg_conn: psycopg.Connection[Any]) -> None:
    assert apply_migrations(pg_conn) == []

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, name
            FROM ctl.schema_migrations
            WHERE version = '0004';
            """
        )
        assert cur.fetchone() == ("0004", "feed_poll_state")

        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'ctl'
              AND table_name IN ('feed_poll_state', 'feed_seen_items')
            ORDER BY table_name;
            """
        )
        assert [row[0] for row in cur.fetchall()] == ["feed_poll_state", "feed_seen_items"]


def test_feed_poller_end_to_end_rss_conditional_get_and_incremental_diff(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    raw_v1 = BBC_RSS_PATH.read_bytes()
    sha_v1 = hashlib.sha256(raw_v1).hexdigest()
    queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    publisher = _bbc_publisher()

    # Build a modified RSS feed (v2):
    # - Item 1: UNCHANGED
    # - Item 2: EDITED summary
    # - Item 3: UNCHANGED
    # - Item 4: BRAND NEW item
    old_summary = (
        "Policymakers point to resilient services inflation and tighter labour markets "
        "across major economies."
    )
    new_summary = (
        "Updated: policymakers now expect inflation to ease faster in the first half of 2027."
    )
    new_item_xml = (
        "        <item>\n"
        "            <title><![CDATA[High-speed ferry corridor opens across North Sea]]></title>\n"
        "            <description><![CDATA[New electric vessels link northern ports "
        "with daily sailings.]]></description>\n"
        "            <link>https://www.bbc.co.uk/news/articles/c7x1ab9d2k5q"
        "?utm_campaign=breaking</link>\n"
        '            <guid isPermaLink="false">'
        "https://www.bbc.co.uk/news/articles/c7x1ab9d2k5q#0</guid>\n"
        "            <pubDate>Sun, 29 Nov 2026 15:10:00 GMT</pubDate>\n"
        "            <category>UK</category>\n"
        "        </item>\n"
        "    </channel>"
    )
    raw_v2 = (
        raw_v1.decode("utf-8")
        .replace(old_summary, new_summary)
        .replace("</channel>", new_item_xml)
        .encode("utf-8")
    )
    sha_v2 = hashlib.sha256(raw_v2).hexdigest()
    assert sha_v2 != sha_v1

    recorded_requests: list[httpx.Request] = []
    step = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal step
        step += 1
        recorded_requests.append(request)
        if step == 1:
            return httpx.Response(
                200,
                content=raw_v1,
                headers={
                    "Content-Type": "application/rss+xml; charset=utf-8",
                    "ETag": '"etag-v1"',
                    "Last-Modified": "Sun, 29 Nov 2026 14:35:00 GMT",
                },
            )
        if step == 2:
            return httpx.Response(304)
        if step == 3:
            return httpx.Response(
                200,
                content=raw_v1,
                headers={
                    "Content-Type": "application/rss+xml",
                    "ETag": '"etag-v1"',
                    "Last-Modified": "Sun, 29 Nov 2026 14:35:00 GMT",
                },
            )
        if step == 4:
            return httpx.Response(
                200,
                content=raw_v2,
                headers={
                    "Content-Type": "application/rss+xml",
                    "ETag": '"etag-v2"',
                    "Last-Modified": "Sun, 29 Nov 2026 15:15:00 GMT",
                },
            )
        raise AssertionError(f"Unexpected HTTP call #{step}")

    transport = httpx.MockTransport(handler)
    t1 = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=5)
    t3 = t2 + timedelta(minutes=5)
    t4 = t3 + timedelta(minutes=30)

    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(local_settings, http_client=client) as poller,
    ):
        # 1. First poll: writes gzipped bronze, persists ctl state & seen items, emits 3 messages.
        r1 = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url=queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t1,
        )
        expected_key_v1 = build_bronze_key("feed", "feeds.bbci.co.uk", t1, sha_v1)
        assert r1.ok
        assert r1.http_status == 200
        assert r1.bronze_key == expected_key_v1
        assert r1.bronze_pointer == f"s3://{local_settings.bronze_bucket}/{expected_key_v1}"
        assert r1.items_parsed == 3
        assert r1.emitted == 3
        assert r1.skipped_unchanged == 0

        # Verify gzipped raw feed bytes in moto S3 match exact fixture bytes.
        assert _list_bucket_keys(s3_client, local_settings.bronze_bucket) == [expected_key_v1]
        obj_v1 = s3_client.get_object(Bucket=local_settings.bronze_bucket, Key=expected_key_v1)
        assert obj_v1["ContentEncoding"] == "gzip"
        assert gzip.decompress(obj_v1["Body"].read()) == raw_v1

        # Verify ctl.feed_poll_state and ctl.feed_seen_items in Postgres.
        state_1 = load_feed_poll_state(pg_conn, BBC_FEED_URL)
        assert state_1 is not None
        assert state_1.source_id == "bbc-news"
        assert state_1.etag == '"etag-v1"'
        assert state_1.last_modified == "Sun, 29 Nov 2026 14:35:00 GMT"
        assert state_1.last_body_sha256 == sha_v1
        assert state_1.last_polled_at == t1
        assert state_1.last_http_status == 200
        assert state_1.consecutive_failures == 0

        seen_1 = load_feed_seen_items(pg_conn, BBC_FEED_URL)
        assert len(seen_1) == 3

        # Verify 3 valid ProcessMessages delivered to nse-process SQS queue.
        msgs_1 = _drain_process_messages(sqs_client, queue_url)
        assert len(msgs_1) == 3
        for msg in msgs_1:
            assert msg.kind == "feed_item"
            assert msg.source_id == "bbc-news"
            assert msg.bronze_pointer == r1.bronze_pointer
            assert msg.feed_url == BBC_FEED_URL
            assert msg.feed_lang == "en"
            assert msg.discovered_at == t1
            assert msg.emitted_key is not None

        # 2. Second poll returning 304 sends conditional GET headers, emits 0 messages, no S3 write.
        r2 = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url=queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t2,
        )
        assert r2.ok
        assert r2.http_status == 304
        assert r2.not_modified is True
        assert r2.emitted == 0
        assert recorded_requests[1].headers["user-agent"] == local_settings.user_agent
        assert recorded_requests[1].headers["if-none-match"] == '"etag-v1"'
        assert recorded_requests[1].headers["if-modified-since"] == "Sun, 29 Nov 2026 14:35:00 GMT"
        assert _drain_process_messages(sqs_client, queue_url) == []
        assert _list_bucket_keys(s3_client, local_settings.bronze_bucket) == [expected_key_v1]

        state_2 = load_feed_poll_state(pg_conn, BBC_FEED_URL)
        assert state_2 is not None
        assert state_2.last_http_status == 304
        assert state_2.last_polled_at == t2
        assert state_2.etag == '"etag-v1"'
        assert state_2.last_body_sha256 == sha_v1

        # 3. Third poll returning 200 with unchanged body emits 0 messages and writes 0 bronze.
        r3 = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url=queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t3,
        )
        assert r3.ok
        assert r3.http_status == 200
        assert r3.unchanged_body is True
        assert r3.emitted == 0
        assert _drain_process_messages(sqs_client, queue_url) == []
        assert _list_bucket_keys(s3_client, local_settings.bronze_bucket) == [expected_key_v1]

        # 4. Fourth poll with modified feed (1 unchanged, 1 edited, 1 brand-new) -> emits ONLY 2!
        r4 = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url=queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t4,
        )
        expected_key_v2 = build_bronze_key("feed", "feeds.bbci.co.uk", t4, sha_v2)
        assert r4.ok
        assert r4.http_status == 200
        assert r4.bronze_key == expected_key_v2
        assert r4.items_parsed == 4
        assert r4.emitted == 2
        assert r4.skipped_unchanged == 2

        # Both bronze objects exist and decompress to exact raw bytes.
        assert _list_bucket_keys(s3_client, local_settings.bronze_bucket) == sorted(
            [expected_key_v1, expected_key_v2]
        )
        obj_v2 = s3_client.get_object(Bucket=local_settings.bronze_bucket, Key=expected_key_v2)
        assert gzip.decompress(obj_v2["Body"].read()) == raw_v2

        # Exactly 2 messages emitted: edited item + brand-new item.
        msgs_4 = _drain_process_messages(sqs_client, queue_url)
        assert len(msgs_4) == 2
        emitted_urls = {msg.raw_url for msg in msgs_4}
        assert emitted_urls == {
            "https://www.bbc.co.uk/news/articles/c9m2pq8n1r4t",
            "https://www.bbc.co.uk/news/articles/c7x1ab9d2k5q?utm_campaign=breaking",
        }
        for msg in msgs_4:
            assert msg.bronze_pointer == f"s3://{local_settings.bronze_bucket}/{expected_key_v2}"

        # Verify ctl.feed_seen_items preserved first_seen_at for existing items and added new item.
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT item_key, first_seen_at, last_seen_at
                FROM ctl.feed_seen_items
                WHERE feed_url = %s
                ORDER BY item_key;
                """,
                (BBC_FEED_URL,),
            )
            rows = cur.fetchall()
        assert len(rows) == 4
        by_key = {str(r[0]): (r[1], r[2]) for r in rows}
        # Existing item preserves t1 as first_seen_at and updates last_seen_at to t4.
        assert by_key["https://www.bbc.co.uk/news/articles/c9m2pq8n1r4t"] == (t1, t4)
        # Brand new item has first_seen_at == last_seen_at == t4.
        assert by_key["https://www.bbc.co.uk/news/articles/c7x1ab9d2k5q"] == (t4, t4)


def test_feed_poller_atom_fixture_poll_all_feeds_and_failure_recovery(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    raw_atom = SAMPLE_ATOM_PATH.read_bytes()
    raw_rss = BBC_RSS_PATH.read_bytes()
    queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]

    seed_config = SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
        },
        publishers=[_bbc_publisher(), _fr_publisher()],
    )

    fail_rss = True

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == BBC_FEED_URL:
            if fail_rss:
                return httpx.Response(503, content=b"Service Unavailable")
            return httpx.Response(200, content=raw_rss, headers={"ETag": '"rss-1"'})
        if url == ATOM_FEED_URL:
            return httpx.Response(
                200,
                content=raw_atom,
                headers={
                    "Content-Type": "application/atom+xml; charset=utf-8",
                    "ETag": '"atom-1"',
                },
            )
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    t1 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=5)

    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(local_settings, http_client=client) as poller,
    ):
        # Pass 1: BBC returns 503 (recorded as failure), Atom succeeds and emits 2 French entries.
        results_1 = poller.poll_all_feeds(
            pg_conn,
            s3_client,
            sqs_client,
            seed_config=seed_config,
            queue_url=queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t1,
        )
        assert len(results_1) == 2
        rss_r1, atom_r1 = results_1
        assert not rss_r1.ok
        assert rss_r1.http_status == 503
        assert rss_r1.emitted == 0

        assert atom_r1.ok
        assert atom_r1.http_status == 200
        assert atom_r1.emitted == 2

        rss_state_1 = load_feed_poll_state(pg_conn, BBC_FEED_URL)
        assert rss_state_1 is not None
        assert rss_state_1.consecutive_failures == 1
        assert rss_state_1.last_http_status == 503

        msgs_1 = _drain_process_messages(sqs_client, queue_url)
        assert len(msgs_1) == 2
        assert all(m.source_id == "exemple-presse" and m.feed_lang == "fr" for m in msgs_1)
        assert msgs_1[0].updated_at == datetime(2026, 11, 29, 13, 45, 0, tzinfo=UTC)

        # Pass 2: BBC recovers (200), consecutive_failures resets to 0; Atom body unchanged -> 0.
        fail_rss = False
        results_2 = poller.poll_all_feeds(
            pg_conn,
            s3_client,
            sqs_client,
            seed_config=seed_config,
            queue_url=queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t2,
        )
        rss_r2, atom_r2 = results_2
        assert rss_r2.ok and rss_r2.emitted == 3
        assert atom_r2.ok and atom_r2.unchanged_body is True and atom_r2.emitted == 0

        rss_state_2 = load_feed_poll_state(pg_conn, BBC_FEED_URL)
        assert rss_state_2 is not None
        assert rss_state_2.consecutive_failures == 0
        assert rss_state_2.last_http_status == 200

        msgs_2 = _drain_process_messages(sqs_client, queue_url)
        assert len(msgs_2) == 3
        assert all(m.source_id == "bbc-news" for m in msgs_2)
