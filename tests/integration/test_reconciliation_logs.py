"""Integration tests for reconciliation logs at every pipeline stage (TASK-31, §5.1).

Verifies AC #1-#5 against real Postgres + pgvector, moto S3 + SQS, and local PyIceberg SqlCatalog:
- AC #1: Feed-poller and article-fetcher write `ops.emitted_log` (`emitted`) atomically with
  their `ctl` checkpoints before SQS send, and mark `sent` (with `sqs_message_id`) on broker ack.
- AC #2: Processor writes `ops.outcome_log` atomically with `ops.reason_counts` and
  `ops.quality_counts`, and persists `emitted_key` in `ops.staged_log`.
- AC #3: Indexer writes `ops.indexed_log` atomically with `serve.articles` upsert/skip.
- AC #4: LakeCommitter writes `ops.lake_applied_log` after each table commit, and backfills
  missing rows from each table's Iceberg snapshot watermark on restart (`backfilled = TRUE`).
- AC #5: Replaying every stage creates zero duplicate log rows, and
  `purge_expired_reconciliation_logs` deletes rows older than 7 days across all 5 logs while
  keeping newer rows and active `intended` intents.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest
from pyiceberg.catalog import Catalog

from nse.config import Settings
from nse.contracts import (
    ArticleFetchMessage,
    FilteredReason,
    InvalidReason,
    ProcessMessage,
)
from nse.db.quality import record_outcome_event
from nse.embeddings import E5Embedder, get_embedder
from nse.lake import LakeCommitter
from nse.reconciliation import purge_expired_reconciliation_logs
from nse.seeds import SeedConfig, load_seed_config
from nse.workers.article_fetcher import ArticleFetcher, fetch_sqs_once
from nse.workers.feed_poller import FeedPoller
from nse.workers.indexer import ArticleIndexer
from nse.workers.processor import Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

_SAMPLE_RSS = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>BBC News - World</title>
    <link>https://www.bbc.co.uk/news/world</link>
    <description>World news</description>
    <language>en-gb</language>
    <item>
      <title>European grid expansion accelerates</title>
      <link>https://www.bbc.co.uk/news/articles/recon-test-1</link>
      <guid isPermaLink="false">recon-guid-1</guid>
      <description>Grid operators announced new cross-border capacity.</description>
      <pubDate>Sun, 29 Nov 2026 10:15:00 GMT</pubDate>
    </item>
  </channel>
</rss>
"""

_SAMPLE_HTML = b"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>European grid expansion accelerates</title>
  <link rel="canonical" href="https://www.bbc.co.uk/news/articles/recon-test-1" />
</head>
<body>
  <article>
    <h1>European grid expansion accelerates</h1>
    <p>Transmission operators across Europe confirmed major new interconnector investments
    aimed at balancing renewable generation across borders and lowering peak wholesale
    electricity prices for households and industry over the next decade.</p>
    <p>Construction on the first subsea link will begin early next year following final
    regulatory approvals in Brussels and London.</p>
  </article>
</body>
</html>
"""


def _load_seed_and_embedder() -> tuple[SeedConfig, E5Embedder]:
    return load_seed_config(), get_embedder()


def _queue_urls(sqs_client: SQSClient, settings: Settings) -> tuple[str, str]:
    process_url = sqs_client.get_queue_url(QueueName=settings.queue_process)["QueueUrl"]
    fetch_url = sqs_client.get_queue_url(QueueName=settings.queue_article_fetch)["QueueUrl"]
    return process_url, fetch_url


class _FailingSQSClient:
    """SQS wrapper that raises on `send_message` to simulate broker failure after DB commit."""

    def __init__(self, inner: SQSClient) -> None:
        self._inner = inner

    def receive_message(self, **kwargs: Any) -> Any:
        return self._inner.receive_message(**kwargs)

    def delete_message(self, **kwargs: Any) -> Any:
        return self._inner.delete_message(**kwargs)

    def send_message(self, **kwargs: Any) -> Any:
        raise RuntimeError("Simulated SQS broker failure")


def test_ac1_feed_poller_and_fetcher_emitted_log_atomicity_and_sent_transition(
    local_settings: Settings,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #1: `emitted_log` written atomically with `ctl` checkpoint before SQS send."""
    seed_config = load_seed_config()
    bbc = seed_config.get_publisher("bbc-news")
    feed_url = str(bbc.feeds[0])
    process_queue_url, fetch_queue_url = _queue_urls(sqs_client, local_settings)
    t_poll = datetime(2026, 11, 29, 10, 20, tzinfo=UTC)

    # 1. Simulate SQS failure during feed poll: ctl.feed_poll_state + ops.emitted_log ('emitted')
    # MUST still commit atomically, while row stays 'emitted'.
    def _feed_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, content=_SAMPLE_RSS, headers={"content-type": "application/rss+xml"}
        )

    with (
        httpx.Client(transport=httpx.MockTransport(_feed_handler)) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
        pytest.raises(RuntimeError, match="Simulated SQS broker failure"),
    ):
        poller.poll_feed(
            pg_conn,
            s3_client,
            _FailingSQSClient(sqs_client),
            publisher=bbc,
            feed_url=feed_url,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t_poll,
        )

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT last_http_status FROM ctl.feed_poll_state WHERE feed_url = %s;", (feed_url,)
        )
        fps_row = cur.fetchone()
        assert fps_row is not None and fps_row[0] == 200

        cur.execute("SELECT emitted_key, state, emitter, sqs_message_id FROM ops.emitted_log;")
        emitted_rows = cur.fetchall()
        assert len(emitted_rows) == 1
        assert emitted_rows[0][1] == "emitted"
        assert emitted_rows[0][2] == "feed_poller"
        assert emitted_rows[0][3] is None

    # 2. Normal poll on a fresh feed item -> transitions to 'sent' with sqs_message_id.
    rss_v2 = _SAMPLE_RSS.replace(b"recon-guid-1", b"recon-guid-2").replace(
        b"recon-test-1", b"recon-test-2"
    )

    def _feed_handler_2(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=rss_v2, headers={"content-type": "application/rss+xml"})

    with (
        httpx.Client(transport=httpx.MockTransport(_feed_handler_2)) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
    ):
        res = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc,
            feed_url=feed_url,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t_poll + timedelta(minutes=5),
        )
    assert res.emitted == 1

    msgs = sqs_client.receive_message(
        QueueUrl=process_queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=0
    ).get("Messages", [])
    assert len(msgs) == 1
    parsed_msg = ProcessMessage.model_validate_json(msgs[0]["Body"])
    assert parsed_msg.emitted_key is not None

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT state, sent_at, sqs_message_id FROM ops.emitted_log WHERE emitted_key = %s;",
            (parsed_msg.emitted_key,),
        )
        row = cur.fetchone()
        assert row is not None
        assert row[0] == "sent"
        assert row[1] is not None
        assert row[2] == msgs[0]["MessageId"]

    # 3. ArticleFetcher: simulate SQS failure -> ctl.host_state + ops.emitted_log ('emitted')
    # commit atomically; normal fetch -> transitions to 'sent' with sqs_message_id.
    sqs_client.delete_message(QueueUrl=process_queue_url, ReceiptHandle=msgs[0]["ReceiptHandle"])
    t_fetch = t_poll + timedelta(minutes=10)
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.host_state (host, consecutive_failures, next_allowed_at)
            VALUES ('www.bbc.co.uk', 3, %s)
            ON CONFLICT (host) DO UPDATE SET consecutive_failures = 3;
            """,
            (t_fetch - timedelta(minutes=1),),
        )

    fetch_msg = ArticleFetchMessage(
        article_id="art-recon-fetch-1",
        raw_url="https://www.bbc.co.uk/news/articles/recon-test-2",
        host="www.bbc.co.uk",
        source_id="bbc-news",
        enqueued_at=t_fetch,
    )
    sqs_client.send_message(
        QueueUrl=fetch_queue_url,
        MessageBody=fetch_msg.model_dump_json(),
    )

    def _article_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nAllow: /\n")
        return httpx.Response(200, content=_SAMPLE_HTML, headers={"content-type": "text/html"})

    with (
        httpx.Client(transport=httpx.MockTransport(_article_handler)) as http_client,
        ArticleFetcher(local_settings, seed_config=seed_config, http_client=http_client) as fetcher,
    ):
        # First pass with failing SQS
        batch_fail = fetch_sqs_once(
            pg_conn,
            s3_client,
            _FailingSQSClient(sqs_client),
            fetcher=fetcher,
            fetch_queue_url=fetch_queue_url,
            process_queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            wait_time_seconds=0,
            now=t_fetch,
        )
        assert batch_fail.failed == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT consecutive_failures FROM ctl.host_state WHERE host = 'www.bbc.co.uk';")
        assert cur.fetchone() == (0,)
        cur.execute(
            "SELECT state, sqs_message_id FROM ops.emitted_log "
            "WHERE emitter = 'article_fetcher' AND article_id = 'art-recon-fetch-1';"
        )
        row = cur.fetchone()
        assert row is not None
        assert row[0] == "emitted"
        assert row[1] is None

    # Second pass with working SQS (re-enqueue message) -> transitions to 'sent'
    sqs_client.send_message(
        QueueUrl=fetch_queue_url,
        MessageBody=fetch_msg.model_dump_json(),
    )
    with (
        httpx.Client(transport=httpx.MockTransport(_article_handler)) as http_client,
        ArticleFetcher(local_settings, seed_config=seed_config, http_client=http_client) as fetcher,
    ):
        batch_ok = fetch_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            fetcher=fetcher,
            fetch_queue_url=fetch_queue_url,
            process_queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            wait_time_seconds=0,
            now=t_fetch + timedelta(seconds=10),
        )
        assert batch_ok.fetched == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT state, sqs_message_id FROM ops.emitted_log "
            "WHERE emitter = 'article_fetcher' AND article_id = 'art-recon-fetch-1';"
        )
        row = cur.fetchone()
        assert row is not None
        assert row[0] == "sent"
        assert row[1] is not None


def test_ac2_ac3_processor_outcome_staged_emitted_key_and_indexer_atomicity(
    local_settings: Settings,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
) -> None:
    """AC #2 & AC #3: `outcome_log` atomic with reason/quality counts; `staged_log.emitted_key`;
    `indexed_log` atomic with `serve.articles` (failure rolls back both).
    """
    seed_config, embedder = _load_seed_and_embedder()
    now = datetime(2026, 11, 29, 11, 15, tzinfo=UTC)

    # AC #2a: outcome_log atomic with ops.reason_counts and ops.quality_counts
    record_outcome_event(
        pg_conn,
        source_id="bbc-news",
        reason=InvalidReason.EMPTY_EXTRACTION,
        stage="extract",
        ingest_path="live",
        occurred_at=now,
        lang="en",
        raw_url="https://www.bbc.co.uk/news/empty-1",
        article_id="art-empty-1",
        emitted_key="page:art-empty-1:abc",
    )
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM ops.outcome_log WHERE emitted_key = 'page:art-empty-1:abc';"
        )
        assert cur.fetchone() == (1,)
        cur.execute(
            "SELECT total_count FROM ops.reason_counts "
            "WHERE day = %s AND reason_code = 'empty_extraction' AND source_id = 'bbc-news';",
            (now.date(),),
        )
        assert cur.fetchone() == (1,)
        cur.execute(
            "SELECT empty_extractions FROM ops.quality_counts "
            "WHERE day = %s AND source_id = 'bbc-news' AND lang = 'en';",
            (now.date(),),
        )
        assert cur.fetchone() == (1,)

    # AC #2b: Processor stores emitted_key on ops.staged_log
    bbc = seed_config.get_publisher("bbc-news")
    feed_url = str(bbc.feeds[0])
    process_queue_url, fetch_queue_url = _queue_urls(sqs_client, local_settings)
    with (
        httpx.Client(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(
                    200, content=_SAMPLE_RSS, headers={"content-type": "application/rss+xml"}
                )
            )
        ) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
    ):
        poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc,
            feed_url=feed_url,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=now,
        )

    processor = Processor(
        seed_config=seed_config,
        embedder=embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
        sqs_client=sqs_client,
        article_fetch_queue_url=fetch_queue_url,
    )
    proc_batch = process_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        processor=processor,
        queue_url=process_queue_url,
        wait_time_seconds=0,
        now=now + timedelta(seconds=5),
    )
    assert proc_batch.staged == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT s.staging_key, s.emitted_key, e.state
            FROM ops.staged_log AS s
            JOIN ops.emitted_log AS e ON e.emitted_key = s.emitted_key
            WHERE s.state = 'written';
            """
        )
        joined = cur.fetchone()
        assert joined is not None
        staging_key = str(joined[0])
        assert joined[2] == "sent"

    # AC #3: Indexer atomicity — trigger failure on serve.articles rolls back ops.indexed_log too
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            CREATE OR REPLACE FUNCTION serve.fail_serve_articles_insert()
            RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                RAISE EXCEPTION 'injected serve.articles failure';
            END;
            $$;
            CREATE TRIGGER trg_fail_serve_articles
            BEFORE INSERT ON serve.articles
            FOR EACH ROW EXECUTE FUNCTION serve.fail_serve_articles_insert();
            """
        )

    with pytest.raises(psycopg.errors.RaiseException, match=r"injected serve\.articles failure"):
        indexer.index_staging_key(pg_conn, s3_client, staging_key)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM ops.indexed_log WHERE staging_key = %s;", (staging_key,))
        assert cur.fetchone() == (0,)
        cur.execute("SELECT COUNT(*) FROM serve.articles;")
        assert cur.fetchone() == (0,)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("DROP TRIGGER trg_fail_serve_articles ON serve.articles;")
        cur.execute("DROP FUNCTION serve.fail_serve_articles_insert();")

    idx_res = indexer.index_staging_key(pg_conn, s3_client, staging_key)
    assert idx_res.status == "applied"
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT decision FROM ops.indexed_log WHERE staging_key = %s;",
            (staging_key,),
        )
        assert cur.fetchone() == ("applied",)


def test_ac4_lake_applied_log_and_crash_backfill_from_watermark(
    local_settings: Settings,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
) -> None:
    """AC #4: `lake_applied_log` written after each table commit, and backfilled on restart."""
    seed_config, embedder = _load_seed_and_embedder()
    hour = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    staged_at = hour + timedelta(minutes=20)
    now_after = hour + timedelta(hours=1, minutes=15)

    bbc = seed_config.get_publisher("bbc-news")
    feed_url = str(bbc.feeds[0])
    process_queue_url, fetch_queue_url = _queue_urls(sqs_client, local_settings)
    with (
        httpx.Client(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(
                    200, content=_SAMPLE_RSS, headers={"content-type": "application/rss+xml"}
                )
            )
        ) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
    ):
        poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc,
            feed_url=feed_url,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=staged_at,
        )

    processor = Processor(
        seed_config=seed_config,
        embedder=embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
        sqs_client=sqs_client,
        article_fetch_queue_url=fetch_queue_url,
    )
    process_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        processor=processor,
        queue_url=process_queue_url,
        wait_time_seconds=0,
        now=staged_at + timedelta(seconds=5),
    )
    record_outcome_event(
        pg_conn,
        source_id="bbc-news",
        reason=FilteredReason.BLOCKED,
        stage="fetch",
        ingest_path="live",
        occurred_at=staged_at + timedelta(seconds=10),
        raw_url="https://www.bbc.co.uk/news/blocked-1",
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    results = committer.commit_pending_hours(pg_conn, s3_client, now=now_after)
    assert len(results) == 1
    assert set(results[0].tables_committed) == {"url_aliases", "article_bodies", "articles"}
    assert results[0].rejections_committed is True

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT table_name, backfilled FROM ops.lake_applied_log ORDER BY table_name;")
        rows = cur.fetchall()
        assert [(r[0], r[1]) for r in rows] == [
            ("article_bodies", False),
            ("articles", False),
            ("rejections", False),
            ("url_aliases", False),
        ]

    # Simulate a crash RIGHT AFTER Iceberg committed `articles` (watermark already advanced)
    # BEFORE writing `ops.lake_applied_log` for `articles`: delete the `articles` log row.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("DELETE FROM ops.lake_applied_log WHERE table_name = 'articles';")

    # Restart LakeCommitter -> commit_pending_hours runs backfill_lake_applied_from_watermarks
    restarted_committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    restarted_committer.commit_pending_hours(pg_conn, s3_client, now=now_after)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT table_name, backfilled, snapshot_id FROM ops.lake_applied_log "
            "WHERE table_name = 'articles';"
        )
        backfilled_row = cur.fetchone()
        assert backfilled_row is not None
        assert backfilled_row[0] == "articles"
        assert backfilled_row[1] is True
        assert backfilled_row[2] is not None


def test_ac5_replay_no_duplicates_and_7day_purge(
    local_settings: Settings,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
) -> None:
    """AC #5: Replaying every stage writes 0 duplicate log rows, and >7d rows are purged."""
    seed_config, embedder = _load_seed_and_embedder()
    hour = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    t_poll = hour + timedelta(minutes=10)
    bbc = seed_config.get_publisher("bbc-news")
    feed_url = str(bbc.feeds[0])
    process_queue_url, _ = _queue_urls(sqs_client, local_settings)

    # 1. FeedPoller + replay
    with (
        httpx.Client(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(
                    200, content=_SAMPLE_RSS, headers={"content-type": "application/rss+xml"}
                )
            )
        ) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
    ):
        poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc,
            feed_url=feed_url,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t_poll,
        )
        poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc,
            feed_url=feed_url,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t_poll + timedelta(minutes=5),
        )

    # 2. Processor + replay of the exact same message
    msgs = sqs_client.receive_message(
        QueueUrl=process_queue_url, MaxNumberOfMessages=10, WaitTimeSeconds=0
    ).get("Messages", [])
    assert len(msgs) == 1
    proc_msg = ProcessMessage.model_validate_json(msgs[0]["Body"])

    processor = Processor(
        seed_config=seed_config,
        embedder=embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )
    res1 = processor.process_message(
        pg_conn, s3_client, proc_msg, now=t_poll + timedelta(minutes=6)
    )
    res2 = processor.process_message(
        pg_conn, s3_client, proc_msg, now=t_poll + timedelta(minutes=7)
    )
    assert res1.status == "staged"
    assert res2.status == "unchanged"

    # Outcome log replay
    record_outcome_event(
        pg_conn,
        source_id="bbc-news",
        reason=FilteredReason.BLOCKED,
        stage="fetch",
        ingest_path="live",
        occurred_at=t_poll + timedelta(minutes=8),
        raw_url="https://www.bbc.co.uk/news/blocked-replay",
    )
    record_outcome_event(
        pg_conn,
        source_id="bbc-news",
        reason=FilteredReason.BLOCKED,
        stage="fetch",
        ingest_path="live",
        occurred_at=t_poll + timedelta(minutes=8),
        raw_url="https://www.bbc.co.uk/news/blocked-replay",
    )

    # 3. Indexer + replay of the exact same staging_key
    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)
    assert res1.staging_key is not None
    idx1 = indexer.index_staging_key(pg_conn, s3_client, res1.staging_key)
    idx2 = indexer.index_staging_key(pg_conn, s3_client, res1.staging_key)
    assert idx1.status == "applied"
    assert idx2.status == "skipped_stale"

    # 4. LakeCommitter + replay (force=True)
    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(pg_conn, s3_client, hour, now=hour + timedelta(hours=2))
    committer.commit_hour(pg_conn, s3_client, hour, now=hour + timedelta(hours=2), force=True)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM ops.emitted_log;")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT COUNT(*) FROM ops.outcome_log;")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT COUNT(*) FROM ops.staged_log;")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT COUNT(*) FROM ops.indexed_log;")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT COUNT(*) FROM ops.lake_applied_log;")
        assert cur.fetchone() == (4,)

    # 5. 7-day retention purge across all 5 logs
    now_purge = hour + timedelta(days=7, hours=2)
    # Insert a recent (6d23h) row in each log to verify it is NOT deleted
    recent_ts = now_purge - timedelta(days=6, hours=23)
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.emitted_log (
                emitted_key, hour, emitted_at, state, emitter, ingest_path, source_id
            )
            VALUES ('keep-emit', %s, %s, 'sent', 'feed_poller', 'live', 'bbc-news');
            """,
            (recent_ts, recent_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.outcome_log (
                outcome_key, hour, occurred_at, ingest_path, outcome_kind,
                reason_code, stage, source_id, pipeline_version
            )
            VALUES (
                'keep-outcome', %s, %s, 'live', 'filtered', 'blocked',
                'fetch', 'bbc-news', '0.1.0'
            );
            """,
            (recent_ts, recent_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.indexed_log (staging_key, article_id, version, decision, indexed_at)
            VALUES ('keep-idx', 'art-keep', 1, 'applied', %s);
            """,
            (recent_ts,),
        )
        cur.execute(
            """
            INSERT INTO ops.lake_applied_log (
                table_name, staging_key, article_id, version, hour, applied_at
            )
            VALUES ('articles', 'keep-lake', 'art-keep', 1, %s, %s);
            """,
            (recent_ts, recent_ts),
        )

    # Also update existing rows' timestamps to > 7 days ago so they get purged
    expired_ts = now_purge - timedelta(days=7, minutes=1)
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "UPDATE ops.emitted_log SET emitted_at = %s WHERE emitted_key <> 'keep-emit';",
            (expired_ts,),
        )
        cur.execute(
            "UPDATE ops.outcome_log SET occurred_at = %s WHERE outcome_key <> 'keep-outcome';",
            (expired_ts,),
        )
        cur.execute(
            "UPDATE ops.staged_log SET written_at = %s, created_at = %s;", (expired_ts, expired_ts)
        )
        cur.execute(
            "UPDATE ops.indexed_log SET indexed_at = %s WHERE staging_key <> 'keep-idx';",
            (expired_ts,),
        )
        cur.execute(
            "UPDATE ops.lake_applied_log SET applied_at = %s WHERE staging_key <> 'keep-lake';",
            (expired_ts,),
        )

    report = purge_expired_reconciliation_logs(pg_conn, now=now_purge)
    assert report.emitted_deleted == 1
    assert report.outcome_deleted == 1
    assert report.staged_deleted == 1
    assert report.indexed_deleted == 1
    assert report.lake_applied_deleted == 4

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT emitted_key FROM ops.emitted_log;")
        assert cur.fetchall() == [("keep-emit",)]
        cur.execute("SELECT outcome_key FROM ops.outcome_log;")
        assert cur.fetchall() == [("keep-outcome",)]
        cur.execute("SELECT COUNT(*) FROM ops.staged_log;")
        assert cur.fetchone() == (0,)
        cur.execute("SELECT staging_key FROM ops.indexed_log;")
        assert cur.fetchall() == [("keep-idx",)]
        cur.execute("SELECT staging_key FROM ops.lake_applied_log;")
        assert cur.fetchall() == [("keep-lake",)]
