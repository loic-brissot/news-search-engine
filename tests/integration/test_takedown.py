"""End-to-end integration tests for takedown by URL or host across every layer (TASK-36).

Covers:
- AC #1: `nse-admin takedown --url` and `--host` add to `ctl.blocklist` and stage tombstones.
- AC #2: Full host takedown removes all traces from Postgres `serve.articles`, Iceberg
  (`silver.articles`, `silver.article_bodies`, `silver.url_aliases`), S3 bronze, S3 quarantine,
  and S3 staging upserts (while keeping content-free tombstones), leaving control articles intact.
  Also verifies single-URL takedown preserves sibling articles on the same host.
- AC #3: Replaying a bronze `ProcessMessage` of a taken-down article is filtered as
  `FilteredReason.BLOCKED` (`ops.reason_counts` & `ops.outcome_log`) and never re-indexed.
- AC #4: Every writer (`FeedPoller`, `ArticleFetcher`, `Processor`, `ArticleIndexer`, backfill)
  enforces `ctl.blocklist`.
"""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import EqualTo

from nse.admin.cli import main as admin_main
from nse.admin.takedown import execute_takedown
from nse.backfill import filter_backfill_record_if_blocked
from nse.config import Settings
from nse.contracts import (
    ArticleFetchMessage,
    FilteredReason,
    ProcessMessage,
    StagedArticleDelete,
)
from nse.db.blocklist import add_blocklist_entry
from nse.embeddings import E5Embedder, get_embedder
from nse.lake import LakeCommitter
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.staging import read_staged_snapshot
from nse.urls import compute_article_id
from nse.workers.article_fetcher import ArticleFetcher, fetch_sqs_once
from nse.workers.feed_poller import FeedPoller, build_bronze_key, build_bronze_pointer
from nse.workers.indexer import ArticleIndexer, index_sqs_once
from nse.workers.processor import Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

TAKEDOWN_HOST = "takedown-target.example"
KEEP_HOST = "keep.example"
TAKEDOWN_FEED_URL = f"https://{TAKEDOWN_HOST}/rss.xml"
KEEP_FEED_URL = f"https://{KEEP_HOST}/rss.xml"
TAKEDOWN_ARTICLE_URL = f"https://{TAKEDOWN_HOST}/news/target-story"
KEEP_ARTICLE_URL = f"https://{KEEP_HOST}/news/control-story"


def _build_seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
            "de": LanguageAnalyzerConfig(base="german"),
        },
        publishers=[
            PublisherConfig(
                id="takedown-pub",
                name="Takedown Target",
                lang="en",
                tier=1,
                feeds=[TAKEDOWN_FEED_URL],
                article_hosts=[TAKEDOWN_HOST],
            ),
            PublisherConfig(
                id="keep-pub",
                name="Keep Control",
                lang="en",
                tier=1,
                feeds=[KEEP_FEED_URL],
                article_hosts=[KEEP_HOST],
            ),
        ],
    )


def _rss_bytes(title: str, link: str, summary: str, guid: str) -> bytes:
    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Test Feed</title>
    <language>en</language>
    <item>
      <title>{title}</title>
      <link>{link}</link>
      <guid>{guid}</guid>
      <description>{summary}</description>
      <pubDate>Mon, 30 Nov 2026 09:00:00 GMT</pubDate>
    </item>
  </channel>
</rss>"""
    return xml.encode("utf-8")


def _article_html(title: str, body_token: str) -> str:
    body = (
        f"{body_token} Detailed news report with sufficient length to pass the 200-character "
        "minimum threshold for Phase 2 body extraction. Reporters confirmed that all systems "
        "operated normally during the regional energy grid transition."
    )
    return f"""<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>{title}</title></head>
<body><article><h1>{title}</h1><p>{body}</p></article></body>
</html>"""


def _list_s3_keys(s3_client: S3Client, bucket: str, prefix: str = "") -> list[str]:
    keys: list[str] = []
    token: str | None = None
    while True:
        resp = (
            s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix, ContinuationToken=token)
            if token
            else s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
        )
        keys.extend(obj["Key"] for obj in resp.get("Contents", []) if "Key" in obj)
        if not resp.get("IsTruncated"):
            break
        token = str(resp["NextContinuationToken"])
    return sorted(keys)


def _iceberg_count_for_article_id(
    catalog: Catalog,
    namespace: str,
    table_name: str,
    article_id: str,
) -> int:
    table = catalog.load_table(f"{namespace}.{table_name}")
    table.refresh()
    if table.current_snapshot() is None:
        return 0
    rows = table.scan(
        row_filter=EqualTo("article_id", article_id),  # type: ignore[call-arg, arg-type]
        selected_fields=("article_id",),
    ).to_arrow()
    return len(rows)


def _ingest_two_articles_end_to_end(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    iceberg_catalog: Catalog,
    embedder: E5Embedder,
    *,
    ingest_time: datetime,
) -> tuple[str, str]:
    seed_config = _build_seed_config()
    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    fetch_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)["QueueUrl"]
    index_live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]

    def _http_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/robots.txt"):
            return httpx.Response(404, text="Not found")
        if url.endswith("/.well-known/tdmrep.json"):
            return httpx.Response(404, text="Not found")
        if url == TAKEDOWN_FEED_URL:
            return httpx.Response(
                200,
                content=_rss_bytes(
                    "Target Headline",
                    TAKEDOWN_ARTICLE_URL,
                    "Target summary for takedown test.",
                    "target-guid-1",
                ),
                headers={"content-type": "application/rss+xml"},
            )
        if url == KEEP_FEED_URL:
            return httpx.Response(
                200,
                content=_rss_bytes(
                    "Control Headline",
                    KEEP_ARTICLE_URL,
                    "Control summary that must survive takedown.",
                    "keep-guid-1",
                ),
                headers={"content-type": "application/rss+xml"},
            )
        if url == TAKEDOWN_ARTICLE_URL:
            return httpx.Response(
                200,
                text=_article_html("Target Headline", "takedown_unique_token"),
                headers={"content-type": "text/html; charset=utf-8"},
            )
        if url == KEEP_ARTICLE_URL:
            return httpx.Response(
                200,
                text=_article_html("Control Headline", "keep_unique_token"),
                headers={"content-type": "text/html; charset=utf-8"},
            )
        return httpx.Response(404, text="Not found")

    with httpx.Client(transport=httpx.MockTransport(_http_handler), follow_redirects=True) as http:
        with FeedPoller(local_settings, http_client=http) as poller:
            poller.poll_all_feeds(
                pg_conn,
                s3_client,
                sqs_client,
                seed_config=seed_config,
                queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
                quarantine_bucket=local_settings.quarantine_bucket,
                now=ingest_time,
                force=True,
            )

        processor = Processor(
            seed_config=seed_config,
            embedder=embedder,
            staging_bucket=local_settings.staging_bucket,
            quarantine_bucket=local_settings.quarantine_bucket,
            sqs_client=sqs_client,
            article_fetch_queue_url=fetch_url,
        )
        indexer = ArticleIndexer(
            seed_config=seed_config,
            staging_bucket=local_settings.staging_bucket,
        )

        # Phase 1 -> Index v1
        process_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_url,
            max_messages=10,
            now=ingest_time,
        )
        index_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=index_live_url,
            max_messages=10,
        )

        # Phase 2 fetch -> Phase 2 process -> Index v2
        with ArticleFetcher(local_settings, seed_config=seed_config, http_client=http) as fetcher:
            fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_url,
                process_queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
                max_messages=10,
                now=ingest_time,
            )

        process_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_url,
            max_messages=10,
            now=ingest_time,
        )
        index_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=index_live_url,
            max_messages=10,
        )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(pg_conn, s3_client, ingest_time, now=ingest_time + timedelta(hours=1))

    target_id = compute_article_id(TAKEDOWN_ARTICLE_URL)
    keep_id = compute_article_id(KEEP_ARTICLE_URL)
    return target_id, keep_id


def test_host_takedown_removes_every_layer_and_blocks_replays(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    iceberg_catalog: Catalog,
    capsys: pytest.CaptureFixture[str],
) -> None:
    ingest_time = datetime(2026, 11, 29, 10, 15, tzinfo=UTC)
    takedown_time = datetime(2026, 11, 29, 12, 15, tzinfo=UTC)
    embedder = get_embedder(local_settings.embedding_model_dir)
    seed_config = _build_seed_config()

    target_id, keep_id = _ingest_two_articles_end_to_end(
        pg_conn,
        s3_client,
        sqs_client,
        local_settings,
        iceberg_catalog,
        embedder,
        ingest_time=ingest_time,
    )

    # Also place a quarantine object for takedown-target.example
    q_key = f"quarantine/v1/host={TAKEDOWN_HOST}/dt=2026-11-29/deadbeef.json"
    s3_client.put_object(
        Bucket=local_settings.quarantine_bucket,
        Key=q_key,
        Body=json.dumps({"raw_url": TAKEDOWN_ARTICLE_URL, "article_id": target_id}).encode("utf-8"),
        ContentType="application/json",
    )

    # Capture a bronze pointer before takedown for AC #3 replay verification.
    target_article_bronze_keys = _list_s3_keys(
        s3_client,
        local_settings.bronze_bucket,
        f"bronze/v1/kind=article/host={TAKEDOWN_HOST}/",
    )
    assert len(target_article_bronze_keys) == 1
    replayed_bronze_pointer = build_bronze_pointer(
        local_settings.bronze_bucket, target_article_bronze_keys[0]
    )

    # AC #1 & #2: Run `nse-admin takedown --host takedown-target.example --json`
    # Execute via CLI entrypoint with explicit --database-url
    pg_conn.commit()
    exit_code = admin_main(
        [
            "takedown",
            "--host",
            TAKEDOWN_HOST,
            "--reason",
            "gdpr-test",
            "--json",
            "--database-url",
            local_settings.database_url,
        ]
    )
    assert exit_code == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert cli_payload["kind"] == "host"
    assert cli_payload["normalized_value"] == TAKEDOWN_HOST
    assert cli_payload["blocklist_added"] is True
    assert target_id in cli_payload["matched_article_ids"]
    assert target_id in cli_payload["tombstones_staged"]

    # Index the tombstone from SQS into Postgres serve.articles
    index_live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    index_batch = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=index_live_url,
        max_messages=10,
    )
    assert index_batch.deleted >= 1

    # Commit the takedown hour to Iceberg
    # Note: CLI stamped staged_at with real UTC now, so commit that closed hour via LakeCommitter.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT hour FROM ops.staged_log WHERE article_id = %s ORDER BY version DESC LIMIT 1;",
            (target_id,),
        )
        tombstone_hour = cur.fetchone()[0]  # type: ignore[index]

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(
        pg_conn,
        s3_client,
        tombstone_hour,
        now=tombstone_hour + timedelta(hours=1),
    )

    # Verify ctl.blocklist
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT reason FROM ctl.blocklist WHERE kind = 'host' AND value = %s;",
            (TAKEDOWN_HOST,),
        )
        assert cur.fetchone() == ("gdpr-test",)

        # Completely gone from serve.articles
        cur.execute("SELECT COUNT(*) FROM serve.articles WHERE article_id = %s;", (target_id,))
        assert cur.fetchone() == (0,)
        # Control article untouched
        cur.execute("SELECT COUNT(*) FROM serve.articles WHERE article_id = %s;", (keep_id,))
        assert cur.fetchone() == (1,)

    # Completely gone from Iceberg silver tables
    ns = local_settings.iceberg_namespace
    for tbl in ("articles", "article_bodies", "url_aliases"):
        assert _iceberg_count_for_article_id(iceberg_catalog, ns, tbl, target_id) == 0
        assert _iceberg_count_for_article_id(iceberg_catalog, ns, tbl, keep_id) >= 1

    # Completely gone from S3 bronze & quarantine
    assert (
        _list_s3_keys(
            s3_client,
            local_settings.bronze_bucket,
            f"bronze/v1/kind=feed/host={TAKEDOWN_HOST}/",
        )
        == []
    )
    assert (
        _list_s3_keys(
            s3_client,
            local_settings.bronze_bucket,
            f"bronze/v1/kind=article/host={TAKEDOWN_HOST}/",
        )
        == []
    )
    assert (
        _list_s3_keys(
            s3_client,
            local_settings.quarantine_bucket,
            f"quarantine/v1/host={TAKEDOWN_HOST}/",
        )
        == []
    )

    # Staging: prior upserts deleted, content-free tombstone kept!
    all_staging_keys = _list_s3_keys(s3_client, local_settings.staging_bucket)
    target_staging_keys = [k for k in all_staging_keys if f"/{target_id}-" in k]
    assert len(target_staging_keys) == 1
    tomb_snap = read_staged_snapshot(
        s3_client, local_settings.staging_bucket, target_staging_keys[0]
    )
    assert isinstance(tomb_snap, StagedArticleDelete)
    assert tomb_snap.reason == "gdpr-test"

    # Control article S3 objects untouched
    assert (
        len(
            _list_s3_keys(
                s3_client,
                local_settings.bronze_bucket,
                f"bronze/v1/kind=article/host={KEEP_HOST}/",
            )
        )
        == 1
    )
    assert any(f"/{keep_id}-" in k for k in all_staging_keys)

    # AC #3: Replay a ProcessMessage pointing to the taken-down article's bronze object
    processor = Processor(
        seed_config=seed_config,
        embedder=embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )
    replay_phase1 = ProcessMessage(
        kind="feed_item",
        source_id="takedown-pub",
        raw_url=TAKEDOWN_ARTICLE_URL,
        bronze_pointer=replayed_bronze_pointer,
        title="Target Headline",
        summary="Target summary",
        discovered_at=takedown_time,
    )
    replay_res = processor.process_message(pg_conn, s3_client, replay_phase1, now=takedown_time)
    assert replay_res.status == "filtered"
    assert replay_res.reason == FilteredReason.BLOCKED
    assert replay_res.staging_key is None

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT reason_code
            FROM ops.outcome_log
            WHERE raw_url = %s AND outcome_kind = 'filtered'
            ORDER BY occurred_at DESC
            LIMIT 1;
            """,
            (TAKEDOWN_ARTICLE_URL,),
        )
        assert cur.fetchone() == (FilteredReason.BLOCKED.value,)
        cur.execute(
            "SELECT SUM(total_count) FROM ops.reason_counts WHERE reason_code = %s;",
            (FilteredReason.BLOCKED.value,),
        )
        assert int(cur.fetchone()[0]) >= 1  # type: ignore[index]
        cur.execute("SELECT COUNT(*) FROM serve.articles WHERE article_id = %s;", (target_id,))
        assert cur.fetchone() == (0,)


def test_url_takedown_preserves_sibling_article_on_same_host(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    iceberg_catalog: Catalog,
) -> None:
    now = datetime(2026, 11, 29, 14, 0, tzinfo=UTC)
    host = "same-host.example"
    feed_url = f"https://{host}/rss.xml"
    url_delete = f"https://{host}/news/delete-me"
    url_keep = f"https://{host}/news/keep-me"
    seed_config = SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
            "de": LanguageAnalyzerConfig(base="german"),
        },
        publishers=[
            PublisherConfig(
                id="same-host-pub",
                name="Same Host",
                lang="en",
                tier=1,
                feeds=[feed_url],
                article_hosts=[host],
            )
        ],
    )
    embedder = get_embedder(local_settings.embedding_model_dir)

    rss_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>Same Host</title><language>en</language>
<item><title>Delete Me</title><link>{url_delete}</link><description>First story</description></item>
<item><title>Keep Me</title><link>{url_keep}</link><description>Second story</description></item>
</channel></rss>""".encode()

    def _handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if u.endswith("/robots.txt") or u.endswith("/.well-known/tdmrep.json"):
            return httpx.Response(404, text="not found")
        if u == feed_url:
            return httpx.Response(200, content=rss_xml, headers={"content-type": "application/xml"})
        if u == url_delete:
            return httpx.Response(
                200,
                text=_article_html("Delete Me", "delete_token"),
                headers={"content-type": "text/html"},
            )
        if u == url_keep:
            return httpx.Response(
                200,
                text=_article_html("Keep Me", "keep_token"),
                headers={"content-type": "text/html"},
            )
        return httpx.Response(404)

    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    fetch_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)["QueueUrl"]
    index_live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]

    with httpx.Client(transport=httpx.MockTransport(_handler), follow_redirects=True) as http:
        with FeedPoller(local_settings, http_client=http) as poller:
            poller.poll_all_feeds(
                pg_conn,
                s3_client,
                sqs_client,
                seed_config=seed_config,
                queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
                quarantine_bucket=local_settings.quarantine_bucket,
                now=now,
                force=True,
            )
        processor = Processor(
            seed_config=seed_config,
            embedder=embedder,
            staging_bucket=local_settings.staging_bucket,
            quarantine_bucket=local_settings.quarantine_bucket,
            sqs_client=sqs_client,
            article_fetch_queue_url=fetch_url,
        )
        indexer = ArticleIndexer(
            seed_config=seed_config,
            staging_bucket=local_settings.staging_bucket,
        )
        process_sqs_once(
            pg_conn, s3_client, sqs_client, processor=processor, queue_url=process_url, now=now
        )
        index_sqs_once(
            pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=index_live_url
        )
        with ArticleFetcher(local_settings, seed_config=seed_config, http_client=http) as fetcher:
            fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_url,
                process_queue_url=process_url,
                bronze_bucket=local_settings.bronze_bucket,
                now=now,
            )
        process_sqs_once(
            pg_conn, s3_client, sqs_client, processor=processor, queue_url=process_url, now=now
        )
        index_sqs_once(
            pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=index_live_url
        )

    del_id = compute_article_id(url_delete)
    keep_id = compute_article_id(url_keep)

    takedown_time = now + timedelta(hours=1)
    res = execute_takedown(
        pg_conn,
        s3_client,
        kind="url",
        target=url_delete,
        bronze_bucket=local_settings.bronze_bucket,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
        now=takedown_time,
    )
    assert res.matched_article_ids == (del_id,)
    assert res.tombstones_staged == (del_id,)

    index_sqs_once(pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=index_live_url)

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(pg_conn, s3_client, now, now=now + timedelta(hours=2))
    committer.commit_hour(pg_conn, s3_client, takedown_time, now=takedown_time + timedelta(hours=1))

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM serve.articles WHERE article_id = %s;", (del_id,))
        assert cur.fetchone() == (0,)
        cur.execute("SELECT COUNT(*) FROM serve.articles WHERE article_id = %s;", (keep_id,))
        assert cur.fetchone() == (1,)

    # Shared kind=feed bronze object is preserved while url_delete's kind=article bronze is deleted
    assert (
        len(
            _list_s3_keys(
                s3_client, local_settings.bronze_bucket, f"bronze/v1/kind=feed/host={host}/"
            )
        )
        == 1
    )
    assert (
        _list_s3_keys(
            s3_client, local_settings.bronze_bucket, f"bronze/v1/kind=article/host={host}/"
        )
        == []
    )
    assert (
        _iceberg_count_for_article_id(
            iceberg_catalog, local_settings.iceberg_namespace, "articles", del_id
        )
        == 0
    )
    assert (
        _iceberg_count_for_article_id(
            iceberg_catalog, local_settings.iceberg_namespace, "articles", keep_id
        )
        == 1
    )


def test_every_writer_checks_blocklist(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    now = datetime(2026, 11, 29, 16, 0, tzinfo=UTC)
    seed_config = _build_seed_config()
    embedder = get_embedder(local_settings.embedding_model_dir)
    add_blocklist_entry(pg_conn, "host", TAKEDOWN_HOST, reason="ac4-test")

    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    fetch_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)["QueueUrl"]

    # 1. FeedPoller skips blocked feed
    http_client = httpx.Client(
        transport=httpx.MockTransport(lambda _r: httpx.Response(500, text="should not be called"))
    )
    with http_client, FeedPoller(local_settings, http_client=http_client) as poller:
        poll_res = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=seed_config.get_publisher("takedown-pub"),
            feed_url=TAKEDOWN_FEED_URL,
            queue_url=process_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=now,
        )
    assert poll_res.skipped_blocked is True
    assert poll_res.emitted == 0

    # 2. ArticleFetcher skips blocked URL
    with (
        httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(500))) as fetch_http,
        ArticleFetcher(local_settings, seed_config=seed_config, http_client=fetch_http) as fetcher,
    ):
        fetch_msg = ArticleFetchMessage(
            article_id="art-blk-1",
            source_id="takedown-pub",
            raw_url=TAKEDOWN_ARTICLE_URL,
            host=TAKEDOWN_HOST,
            enqueued_at=now,
        )
        sqs_client.send_message(QueueUrl=fetch_url, MessageBody=fetch_msg.model_dump_json())
        fetch_batch = fetch_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            fetcher=fetcher,
            fetch_queue_url=fetch_url,
            process_queue_url=process_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=now,
        )
    assert fetch_batch.filtered == 1
    assert fetch_batch.results[0].reason == FilteredReason.BLOCKED

    # 3. Processor skips blocked URL (Phase 2 bronze replay)
    bronze_key = build_bronze_key("article", TAKEDOWN_HOST, now, "a" * 64)
    bronze_ptr = build_bronze_pointer(local_settings.bronze_bucket, bronze_key)
    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key=bronze_key,
        Body=gzip.compress(b"<html><body>blocked</body></html>", mtime=0),
        ContentType="text/html",
        ContentEncoding="gzip",
    )
    processor = Processor(
        seed_config=seed_config,
        embedder=embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )
    proc_res = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="takedown-pub",
            raw_url=TAKEDOWN_ARTICLE_URL,
            bronze_pointer=bronze_ptr,
            fetched_at=now,
        ),
        now=now,
    )
    assert proc_res.status == "filtered"
    assert proc_res.reason == FilteredReason.BLOCKED

    # 4. Backfill guard routes FilteredReason.BLOCKED
    backfill_res = filter_backfill_record_if_blocked(
        pg_conn,
        url=TAKEDOWN_ARTICLE_URL,
        source_id="takedown-pub",
        lang="en",
        host=TAKEDOWN_HOST,
        occurred_at=now,
    )
    assert backfill_res.blocked is True
    assert backfill_res.reason == FilteredReason.BLOCKED
