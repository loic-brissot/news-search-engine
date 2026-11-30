"""Integration tests for article-fetcher against Postgres and moto (S3 + SQS)."""

from __future__ import annotations

import contextlib
import gzip
import hashlib
import json
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import httpx
import psycopg
from botocore.exceptions import ClientError
from mypy_boto3_s3 import S3Client
from mypy_boto3_sqs import SQSClient

from nse.config import Settings
from nse.contracts.messages import ArticleFetchMessage, ProcessMessage
from nse.contracts.reasons import FilteredReason
from nse.db.blocklist import add_blocklist_entry
from nse.db.migrate import apply_migrations
from nse.local_stack import DLQ_MAX_RECEIVE_COUNT
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.workers.article_fetcher import MAX_DEFERRALS, ArticleFetcher, fetch_sqs_once


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english", unaccent=True)},
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["www.bbc.co.uk", "www.bbc.com"],
                article_path_allow=["^/news/"],
            )
        ],
    )


@contextmanager
def _isolated_queues(sqs: SQSClient) -> Iterator[tuple[str, str, str]]:
    """Create isolated `(fetch_url, dlq_url, process_url)` SQS queues with maxReceiveCount=5."""
    suffix = uuid4().hex[:10]
    dlq_url = str(sqs.create_queue(QueueName=f"test-article-fetch-{suffix}-dlq")["QueueUrl"])
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"][
        "QueueArn"
    ]
    redrive = json.dumps(
        {
            "deadLetterTargetArn": dlq_arn,
            "maxReceiveCount": str(DLQ_MAX_RECEIVE_COUNT),
        }
    )
    fetch_url = str(
        sqs.create_queue(
            QueueName=f"test-article-fetch-{suffix}",
            Attributes={"RedrivePolicy": redrive},
        )["QueueUrl"]
    )
    process_url = str(sqs.create_queue(QueueName=f"test-process-{suffix}")["QueueUrl"])
    try:
        yield fetch_url, dlq_url, process_url
    finally:
        for url in (fetch_url, dlq_url, process_url):
            with contextlib.suppress(ClientError):
                sqs.delete_queue(QueueUrl=url)


def _queue_depth(sqs: SQSClient, queue_url: str) -> tuple[int, int, int]:
    attrs = sqs.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=[
            "ApproximateNumberOfMessages",
            "ApproximateNumberOfMessagesNotVisible",
            "ApproximateNumberOfMessagesDelayed",
        ],
    )["Attributes"]
    return (
        int(attrs.get("ApproximateNumberOfMessages", "0")),
        int(attrs.get("ApproximateNumberOfMessagesNotVisible", "0")),
        int(attrs.get("ApproximateNumberOfMessagesDelayed", "0")),
    )


def _seed_cached_open_host(
    conn: psycopg.Connection[Any],
    host: str,
    *,
    crawl_delay_s: float = 5.0,
    next_allowed_offset: timedelta = timedelta(seconds=-5),
) -> None:
    now = datetime.now(UTC)
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.host_state (
                host,
                robots_txt,
                robots_fetched_at,
                robots_expires_at,
                crawl_delay_s,
                tdm_reserved,
                tdm_checked_at,
                tdm_expires_at,
                tdm_source,
                tdmrep_json,
                next_allowed_at,
                updated_at
            )
            VALUES (
                %s,
                'User-agent: *\nAllow: /\n',
                %s,
                %s,
                %s,
                FALSE,
                %s,
                %s,
                'none',
                '',
                %s,
                %s
            )
            ON CONFLICT (host) DO UPDATE SET
                robots_txt = EXCLUDED.robots_txt,
                robots_fetched_at = EXCLUDED.robots_fetched_at,
                robots_expires_at = EXCLUDED.robots_expires_at,
                crawl_delay_s = EXCLUDED.crawl_delay_s,
                tdm_reserved = FALSE,
                tdm_expires_at = EXCLUDED.tdm_expires_at,
                next_allowed_at = EXCLUDED.next_allowed_at,
                consecutive_failures = 0,
                breaker_open_until = NULL,
                updated_at = EXCLUDED.updated_at;
            """,
            (
                host,
                now,
                now + timedelta(hours=24),
                crawl_delay_s,
                now,
                now + timedelta(hours=24),
                now + next_allowed_offset,
                now,
            ),
        )


def test_migration_0009_blocklist_table_and_indexes(pg_conn: psycopg.Connection[Any]) -> None:
    assert apply_migrations(pg_conn) == []
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, name
            FROM ctl.schema_migrations
            WHERE version = '0009';
            """
        )
        assert cur.fetchone() == ("0009", "blocklist")

        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'ctl' AND table_name = 'blocklist';
            """
        )
        assert cur.fetchone() == ("blocklist",)


def test_concurrent_workers_space_same_host_fetches_by_host_delay(
    db_url: str,
    local_settings: Settings,
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #1: Two concurrent workers fetching the same host space starts >= host delay (5s)."""
    del s3_client
    with _isolated_queues(sqs_client) as (fetch_url, dlq_url, process_url):
        host = "www.bbc.co.uk"
        with psycopg.connect(db_url) as seed_conn:
            _seed_cached_open_host(seed_conn, host, crawl_delay_s=5.0)

        now = datetime.now(UTC)
        for idx in (1, 2):
            msg = ArticleFetchMessage(
                article_id=f"art-concurrent-{idx}",
                raw_url=f"https://{host}/news/story-{idx}",
                source_id="bbc-news",
                host=host,
                deferral_count=0,
                enqueued_at=now,
            )
            sqs_client.send_message(QueueUrl=fetch_url, MessageBody=msg.model_dump_json())

        request_starts: list[float] = []
        starts_lock = threading.Lock()
        barrier = threading.Barrier(2)

        def _transport_handler(request: httpx.Request) -> httpx.Response:
            with starts_lock:
                request_starts.append(time.monotonic())
            return httpx.Response(
                200,
                text=f"<html><body><h1>Story</h1><p>{request.url}</p></body></html>",
                headers={"Content-Type": "text/html; charset=utf-8"},
                request=request,
            )

        def _worker_thread() -> list[str]:
            worker_statuses: list[str] = []
            worker_s3 = s3_client_for_thread(local_settings)
            worker_sqs = sqs_client_for_thread(local_settings)
            http = httpx.Client(
                transport=httpx.MockTransport(_transport_handler),
                follow_redirects=True,
            )
            with (
                psycopg.connect(db_url) as conn,
                ArticleFetcher(
                    local_settings,
                    seed_config=_seed_config(),
                    http_client=http,
                ) as fetcher,
            ):
                resp = worker_sqs.receive_message(
                    QueueUrl=fetch_url,
                    MaxNumberOfMessages=1,
                    WaitTimeSeconds=5,
                )
                raw_msgs = resp.get("Messages", [])
                barrier.wait(timeout=10.0)
                for raw_msg in raw_msgs:
                    parsed = ArticleFetchMessage.model_validate_json(raw_msg["Body"])
                    res = fetcher.process_message(
                        conn,
                        worker_s3,
                        worker_sqs,
                        parsed,
                        receipt_handle=str(raw_msg["ReceiptHandle"]),
                        fetch_queue_url=fetch_url,
                        process_queue_url=process_url,
                        bronze_bucket=local_settings.bronze_bucket,
                    )
                    worker_statuses.append(res.status)

                deadline = time.monotonic() + 12.0
                while time.monotonic() < deadline:
                    with starts_lock:
                        if len(request_starts) >= 2:
                            break
                    batch = fetch_sqs_once(
                        conn,
                        worker_s3,
                        worker_sqs,
                        fetcher=fetcher,
                        fetch_queue_url=fetch_url,
                        process_queue_url=process_url,
                        bronze_bucket=local_settings.bronze_bucket,
                        max_messages=1,
                        wait_time_seconds=1,
                    )
                    for r in batch.results:
                        worker_statuses.append(r.status)
            return worker_statuses

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker_thread)
            f2 = pool.submit(_worker_thread)
            statuses = f1.result(timeout=20.0) + f2.result(timeout=20.0)

        assert statuses.count("fetched") == 2
        assert statuses.count("deferred") >= 1
        assert len(request_starts) == 2

        ordered_starts = sorted(request_starts)
        elapsed = ordered_starts[1] - ordered_starts[0]
        assert elapsed >= 5.0, (
            f"Expected >= 5.0s spacing between request starts, got {elapsed:.3f}s"
        )

        proc_msgs = sqs_client.receive_message(
            QueueUrl=process_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        ).get("Messages", [])
        assert len(proc_msgs) == 2
        assert _queue_depth(sqs_client, dlq_url) == (0, 0, 0)


def s3_client_for_thread(settings: Settings) -> S3Client:
    from nse.local_stack import create_s3_client

    return create_s3_client(settings)


def sqs_client_for_thread(settings: Settings) -> SQSClient:
    from nse.local_stack import create_sqs_client

    return create_sqs_client(settings)


def test_deferrals_use_capped_delay_and_never_move_to_dlq(
    pg_conn: psycopg.Connection[Any],
    local_settings: Settings,
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #2: Deferred messages re-send with DelaySeconds=min(wait,900) and never reach DLQ."""
    host = "www.bbc.co.uk"
    http = httpx.Client(
        transport=httpx.MockTransport(
            lambda req: httpx.Response(
                200,
                text="<html><body><p>Eventually fetched.</p></body></html>",
                headers={"Content-Type": "text/html; charset=utf-8"},
                request=req,
            )
        )
    )

    # 1. Verify large wait clamps DelaySeconds to 900 in real moto SQS (message becomes Delayed)
    with _isolated_queues(sqs_client) as (long_fetch_url, long_dlq_url, long_process_url):
        _seed_cached_open_host(pg_conn, host, next_allowed_offset=timedelta(seconds=2500))
        msg = ArticleFetchMessage(
            article_id="art-long-wait",
            raw_url=f"https://{host}/news/long-wait",
            source_id="bbc-news",
            host=host,
            deferral_count=0,
            enqueued_at=datetime.now(UTC),
        )
        sqs_client.send_message(QueueUrl=long_fetch_url, MessageBody=msg.model_dump_json())

        with ArticleFetcher(
            local_settings, seed_config=_seed_config(), http_client=http
        ) as fetcher:
            batch = fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=long_fetch_url,
                process_queue_url=long_process_url,
                bronze_bucket=local_settings.bronze_bucket,
            )
        assert batch.deferred == 1
        assert batch.results[0].delay_seconds == 900
        assert _queue_depth(sqs_client, long_fetch_url) == (0, 0, 1)
        assert _queue_depth(sqs_client, long_dlq_url) == (0, 0, 0)

    # 2. Run 7 consecutive deferral cycles with 1s busy slots (exceeds maxReceiveCount = 5)
    with _isolated_queues(sqs_client) as (fetch_url, dlq_url, process_url):
        msg_chain = ArticleFetchMessage(
            article_id="art-defer-chain",
            raw_url=f"https://{host}/news/defer-chain",
            source_id="bbc-news",
            host=host,
            deferral_count=0,
            enqueued_at=datetime.now(UTC),
        )
        sqs_client.send_message(QueueUrl=fetch_url, MessageBody=msg_chain.model_dump_json())

        with ArticleFetcher(
            local_settings, seed_config=_seed_config(), http_client=http
        ) as fetcher:
            for expected_cycle in range(1, 8):
                # Poll until the 1s delayed message becomes visible, inspect ApproximateReceiveCount
                raw_msgs: list[Any] = []
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline and not raw_msgs:
                    resp = sqs_client.receive_message(
                        QueueUrl=fetch_url,
                        MaxNumberOfMessages=1,
                        WaitTimeSeconds=1,
                        AttributeNames=["ApproximateReceiveCount"],
                    )
                    raw_msgs = list(resp.get("Messages", []))
                assert len(raw_msgs) == 1
                assert raw_msgs[0]["Attributes"]["ApproximateReceiveCount"] == "1"

                # Keep the host slot busy right before processing so this cycle defers by 1s
                _seed_cached_open_host(pg_conn, host, next_allowed_offset=timedelta(seconds=1))
                parsed = ArticleFetchMessage.model_validate_json(raw_msgs[0]["Body"])
                assert parsed.deferral_count == expected_cycle - 1
                res = fetcher.process_message(
                    pg_conn,
                    s3_client,
                    sqs_client,
                    parsed,
                    receipt_handle=str(raw_msgs[0]["ReceiptHandle"]),
                    fetch_queue_url=fetch_url,
                    process_queue_url=process_url,
                    bronze_bucket=local_settings.bronze_bucket,
                )
                assert res.status == "deferred"
                assert res.deferral_count == expected_cycle
                assert res.delay_seconds == 1
                assert _queue_depth(sqs_client, dlq_url) == (0, 0, 0)

            # Now release the host slot and verify the 8th attempt succeeds cleanly
            _seed_cached_open_host(pg_conn, host, next_allowed_offset=timedelta(seconds=-5))
            fetched_batch = fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_url,
                process_queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
                wait_time_seconds=2,
            )

        assert fetched_batch.fetched == 1
        assert fetched_batch.results[0].deferral_count == 7
        assert _queue_depth(sqs_client, dlq_url) == (0, 0, 0)
        proc_msgs = sqs_client.receive_message(
            QueueUrl=process_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        ).get("Messages", [])
        assert len(proc_msgs) == 1
        assert ProcessMessage.model_validate_json(proc_msgs[0]["Body"]).article_id == (
            "art-defer-chain"
        )


def test_13th_deferral_drops_with_host_budget_exceeded(
    pg_conn: psycopg.Connection[Any],
    local_settings: Settings,
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #3: At deferral_count=12, a busy slot drops the fetch as host_budget_exceeded."""
    with _isolated_queues(sqs_client) as (fetch_url, dlq_url, process_url):
        host = "www.bbc.co.uk"
        _seed_cached_open_host(pg_conn, host, next_allowed_offset=timedelta(seconds=60))

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ctl.article_registry (
                    article_id, published_day, first_seen_at, source_id, raw_url, phase2_state
                )
                VALUES (%s, %s, %s, %s, %s, 'enqueued');
                """,
                (
                    "art-budget",
                    datetime.now(UTC).date(),
                    datetime.now(UTC),
                    "bbc-news",
                    f"https://{host}/news/budget",
                ),
            )

        http_calls: list[str] = []

        def _budget_handler(request: httpx.Request) -> httpx.Response:
            http_calls.append(str(request.url))
            return httpx.Response(200, text="<html></html>", request=request)

        http = httpx.Client(transport=httpx.MockTransport(_budget_handler))
        msg = ArticleFetchMessage(
            article_id="art-budget",
            raw_url=f"https://{host}/news/budget",
            source_id="bbc-news",
            host=host,
            deferral_count=MAX_DEFERRALS,
            enqueued_at=datetime.now(UTC),
        )
        sqs_client.send_message(QueueUrl=fetch_url, MessageBody=msg.model_dump_json())

        with ArticleFetcher(
            local_settings, seed_config=_seed_config(), http_client=http
        ) as fetcher:
            batch = fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_url,
                process_queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
            )

        assert batch.filtered == 1
        assert batch.results[0].reason == FilteredReason.HOST_BUDGET_EXCEEDED
        assert http_calls == []
        assert _queue_depth(sqs_client, fetch_url) == (0, 0, 0)
        assert _queue_depth(sqs_client, process_url) == (0, 0, 0)
        assert _queue_depth(sqs_client, dlq_url) == (0, 0, 0)

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                "SELECT phase2_state FROM ctl.article_registry WHERE article_id = %s;",
                ("art-budget",),
            )
            assert cur.fetchone() == ("skipped",)


def test_policy_gates_never_fetch_disallowed_tdm_blocked_or_breaker_open(
    pg_conn: psycopg.Connection[Any],
    local_settings: Settings,
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #4: Robots-disallowed, TDM-reserved, blocked, and breaker-open hosts are not fetched."""
    with _isolated_queues(sqs_client) as (fetch_url, dlq_url, process_url):
        article_requests: list[str] = []
        all_requests: list[str] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            all_requests.append(url)
            if url.endswith("/robots.txt"):
                if "robots-no.example.com" in url:
                    return httpx.Response(
                        200,
                        text="User-agent: *\nDisallow: /news/\n",
                        request=request,
                    )
                return httpx.Response(200, text="User-agent: *\nAllow: /\n", request=request)
            if url.endswith("/.well-known/tdmrep.json"):
                if "tdm-no.example.com" in url:
                    return httpx.Response(
                        200,
                        text=json.dumps([{"location": "/", "tdm-reservation": 1}]),
                        request=request,
                    )
                return httpx.Response(404, text="", request=request)
            article_requests.append(url)
            return httpx.Response(
                200,
                text="<html><body>Should not happen</body></html>",
                request=request,
            )

        http = httpx.Client(transport=httpx.MockTransport(_handler))

        # Blocklisted host
        add_blocklist_entry(pg_conn, "host", "blocked.example.com", reason="takedown")

        # Breaker-open host
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ctl.host_state (
                    host, consecutive_failures, breaker_open_until, next_allowed_at
                )
                VALUES ('breaker.example.com', 5, now() + interval '1 hour', now());
                """
            )

        now = datetime.now(UTC)
        cases = [
            ("art-blocked", "https://blocked.example.com/news/1", "blocked.example.com"),
            ("art-tdm", "https://tdm-no.example.com/news/1", "tdm-no.example.com"),
            ("art-robots", "https://robots-no.example.com/news/1", "robots-no.example.com"),
            ("art-breaker", "https://breaker.example.com/news/1", "breaker.example.com"),
        ]
        for art_id, url, host in cases:
            sqs_client.send_message(
                QueueUrl=fetch_url,
                MessageBody=ArticleFetchMessage(
                    article_id=art_id,
                    raw_url=url,
                    source_id="other-source",
                    host=host,
                    deferral_count=0,
                    enqueued_at=now,
                ).model_dump_json(),
            )

        with ArticleFetcher(
            local_settings, seed_config=_seed_config(), http_client=http
        ) as fetcher:
            batch = fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_url,
                process_queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
                max_messages=10,
            )

        assert batch.received == 4
        assert batch.fetched == 0
        assert batch.filtered == 3
        assert batch.deferred == 1
        assert article_requests == []
        assert not any("breaker.example.com" in u for u in all_requests)
        assert not any("blocked.example.com" in u for u in all_requests)
        assert _queue_depth(sqs_client, process_url) == (0, 0, 0)
        assert _queue_depth(sqs_client, dlq_url) == (0, 0, 0)


def test_end_to_end_bronze_archive_and_process_message(
    pg_conn: psycopg.Connection[Any],
    local_settings: Settings,
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #5: Store gzipped bronze page and emit ProcessMessage to nse-process."""
    with _isolated_queues(sqs_client) as (fetch_url, dlq_url, process_url):
        raw_host = "www.bbc.co.uk"
        final_host = "www.bbc.com"
        _seed_cached_open_host(pg_conn, raw_host)
        _seed_cached_open_host(pg_conn, final_host)

        html_bytes = (
            "<!doctype html><html><head><title>Test Story</title></head>"
            "<body><article><p>Résumé de l'article.</p></article></body></html>"
        ).encode()
        raw_url = f"https://{raw_host}/news/uk-123"
        final_url = f"https://{final_host}/news/articles/uk-123"

        def _handler(request: httpx.Request) -> httpx.Response:
            if str(request.url) == raw_url:
                return httpx.Response(301, headers={"Location": final_url}, request=request)
            if str(request.url) == final_url:
                return httpx.Response(
                    200,
                    content=html_bytes,
                    headers={"Content-Type": "text/html; charset=utf-8"},
                    request=request,
                )
            return httpx.Response(404, text="", request=request)

        http = httpx.Client(transport=httpx.MockTransport(_handler), follow_redirects=True)
        sqs_client.send_message(
            QueueUrl=fetch_url,
            MessageBody=ArticleFetchMessage(
                article_id="art-e2e-1",
                raw_url=raw_url,
                source_id="bbc-news",
                host=raw_host,
                deferral_count=0,
                enqueued_at=datetime.now(UTC),
            ).model_dump_json(),
        )

        with ArticleFetcher(
            local_settings, seed_config=_seed_config(), http_client=http
        ) as fetcher:
            batch = fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_url,
                process_queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
            )

        assert batch.fetched == 1
        res = batch.results[0]
        assert res.bronze_key is not None
        assert res.bronze_pointer is not None

        expected_sha = hashlib.sha256(html_bytes).hexdigest()
        today_str = datetime.now(UTC).strftime("%Y-%m-%d")
        expected_key = f"bronze/v1/kind=article/host={raw_host}/dt={today_str}/{expected_sha}.gz"
        assert res.bronze_key == expected_key
        assert res.bronze_pointer == f"s3://{local_settings.bronze_bucket}/{expected_key}"

        obj = s3_client.get_object(Bucket=local_settings.bronze_bucket, Key=expected_key)
        assert gzip.decompress(obj["Body"].read()) == html_bytes

        proc_msgs = sqs_client.receive_message(
            QueueUrl=process_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        ).get("Messages", [])
        assert len(proc_msgs) == 1
        pm = ProcessMessage.model_validate_json(proc_msgs[0]["Body"])
        assert pm.kind == "article_page"
        assert pm.article_id == "art-e2e-1"
        assert pm.raw_url == raw_url
        assert pm.final_url == final_url
        assert pm.bronze_pointer == res.bronze_pointer
        assert pm.http_status == 200
        assert pm.content_type == "text/html; charset=utf-8"
        assert pm.http_charset == "utf-8"
        assert pm.fetched_at is not None

        assert _queue_depth(sqs_client, fetch_url) == (0, 0, 0)
        assert _queue_depth(sqs_client, dlq_url) == (0, 0, 0)
