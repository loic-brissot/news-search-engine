"""M0 vertical-slice end-to-end integration test (TASK-14).

Proves M0 exit criteria and Invariants 1, 2, and 4 end to end against real Postgres 16 + pgvector,
real moto S3 + SQS (with S3 -> SQS staging event notifications), real local PyIceberg SqlCatalog,
real multilingual-e5-small ONNX int8 embedder, real workers, and the real FastAPI app:

1. Poll recorded BBC RSS fixture feed -> gzipped bronze object in S3 + ProcessMessages in SQS.
2. Phase 1 processor -> single-commit-point S3 staging (Tx1 -> PUT -> Tx2) + S3 -> SQS event.
3. Indexer -> weekly-partitioned `serve.articles` (FTS + halfvec(384)) + `ops.indexed_log`.
4. API key auth + `/healthz` + `/v1/search` returns the fixture article with legal metadata only.
5. Hourly Iceberg lake commit -> exactly one `silver.articles` row + `silver.url_aliases` row +
   `nse.staging_watermark` on `url_aliases`, `article_bodies`, and `articles`.
6. Re-poll the identical feed (both 304 Not Modified and 200 OK unchanged body, plus defensive
   SQS redelivery and a subsequent closed-hour lake commit) -> zero new versions in
   `ops.staged_log`, `serve.articles`, or `silver.articles`.
"""

from __future__ import annotations

import gzip
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from pyiceberg.catalog import Catalog

import nse
from nse.admin.apikeys import create_api_key
from nse.api import create_app
from nse.config import Settings
from nse.contracts import EMBEDDING_DIM, ProcessMessage
from nse.embeddings import E5Embedder, get_embedder
from nse.lake import (
    COMMIT_TABLE_ORDER,
    WATERMARK_PROPERTY,
    LakeCommitter,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
)
from nse.seeds import SeedConfig, load_seed_config
from nse.staging.keys import utc_hour_floor
from nse.urls import compute_article_id, normalize_url
from nse.workers.feed_poller import FeedPoller, compute_emitted_key, compute_item_fingerprint
from nse.workers.indexer import ArticleIndexer, index_sqs_once
from nse.workers.processor import Phase1Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

BBC_RSS_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "feeds" / "bbc_rss.xml"
BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"

TARGET_RAW_URL = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?at_medium=RSS&utm_source=feed"
TARGET_NORMALIZED_URL = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
TARGET_TITLE = "European leaders agree grid investment pact in Brussels"
TARGET_SUMMARY = (
    "Energy ministers pledge £40bn to connect offshore wind farms & cross-border power grids "
    "by 2032."
)
TARGET_PUBLISHED_AT = datetime(2026, 11, 29, 14, 12, 0, tzinfo=UTC)


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _scan_silver_rows(
    catalog: Catalog,
    table_name: str,
    namespace: str = "silver",
) -> list[dict[str, Any]]:
    table = catalog.load_table((namespace, table_name))
    return list(table.scan().to_arrow().to_pylist())


def _drain_processor(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    *,
    processor: Phase1Processor,
    queue_url: str,
    now: datetime,
) -> tuple[int, int, int]:
    """Drain `nse-process` until empty and return `(staged, unchanged, received)` counts."""
    staged = 0
    unchanged = 0
    received = 0
    while True:
        batch = process_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=queue_url,
            max_messages=10,
            wait_time_seconds=0,
            now=now,
        )
        assert batch.invalid == 0
        assert batch.deferred == 0
        assert batch.failed == 0
        received += batch.received
        staged += batch.staged
        unchanged += batch.unchanged
        if batch.received == 0:
            break
    return staged, unchanged, received


def _drain_indexer(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    *,
    indexer: ArticleIndexer,
    live_queue_url: str,
) -> tuple[int, int]:
    """Drain `nse-index-live` until empty and return `(applied, received)` counts."""
    applied = 0
    received = 0
    while True:
        batch = index_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=live_queue_url,
            max_messages=10,
            wait_time_seconds=0,
        )
        assert batch.deleted == 0
        assert batch.skipped_stale == 0
        assert batch.staging_not_ready == 0
        assert batch.abandoned == 0
        assert batch.failed == 0
        received += batch.received
        applied += batch.applied
        if batch.received == 0:
            break
    return applied, received


def test_m0_vertical_slice_end_to_end(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    raw_feed = BBC_RSS_FIXTURE.read_bytes()
    bbc_publisher = seed_config.get_publisher("bbc-news")
    assert BBC_FEED_URL in bbc_publisher.feeds

    process_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    index_live_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)[
        "QueueUrl"
    ]

    expected_norm_url = normalize_url(TARGET_RAW_URL)
    assert expected_norm_url == TARGET_NORMALIZED_URL
    target_article_id = compute_article_id(expected_norm_url)

    # Closed UTC hour T (2026-11-29 14:00Z), committed at T + 2h (16:00Z).
    poll_time = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)
    hour_t = utc_hour_floor(poll_time)
    stage_time = poll_time + timedelta(minutes=1)
    first_commit_now = hour_t + timedelta(hours=2)

    recorded_requests: list[httpx.Request] = []
    call_count = 0
    feed_etag = '"bbc-world-e2e-v1"'
    feed_last_modified = "Sun, 29 Nov 2026 14:35:00 GMT"

    def _feed_handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        call_count += 1
        recorded_requests.append(request)
        if call_count == 1:
            return httpx.Response(
                200,
                content=raw_feed,
                headers={
                    "Content-Type": "application/rss+xml; charset=utf-8",
                    "ETag": feed_etag,
                    "Last-Modified": feed_last_modified,
                },
            )
        if call_count == 2:
            return httpx.Response(304)
        if call_count == 3:
            return httpx.Response(
                200,
                content=raw_feed,
                headers={
                    "Content-Type": "application/rss+xml; charset=utf-8",
                    "ETag": feed_etag,
                    "Last-Modified": feed_last_modified,
                },
            )
        raise AssertionError(f"Unexpected HTTP call #{call_count}")

    transport = httpx.MockTransport(_feed_handler)

    with (
        httpx.Client(transport=transport) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
    ):
        # ------------------------------------------------------------------
        # Step 1: Poll BBC RSS fixture feed -> S3 bronze + SQS `nse-process`
        # ------------------------------------------------------------------
        poll_res = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc_publisher,
            feed_url=BBC_FEED_URL,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=poll_time,
        )
        assert poll_res.ok
        assert poll_res.http_status == 200
        assert poll_res.items_parsed == 3
        assert poll_res.emitted == 3
        assert poll_res.skipped_unchanged == 0
        assert poll_res.bronze_key is not None
        assert poll_res.bronze_pointer is not None

        bronze_obj = s3_client.get_object(
            Bucket=local_settings.bronze_bucket,
            Key=poll_res.bronze_key,
        )
        assert bronze_obj["ContentEncoding"] == "gzip"
        assert gzip.decompress(bronze_obj["Body"].read()) == raw_feed

        # ------------------------------------------------------------------
        # Step 2: Phase 1 processor -> S3 staging (Invariant 1) + S3->SQS event
        # ------------------------------------------------------------------
        processor = Phase1Processor(
            seed_config=seed_config,
            embedder=e5_embedder,
            staging_bucket=local_settings.staging_bucket,
        )
        staged_count, unchanged_count, received_count = _drain_processor(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_queue_url,
            now=stage_time,
        )
        assert received_count == 3
        assert staged_count == 3
        assert unchanged_count == 0

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT article_id, version, state, hour
                FROM ops.staged_log
                ORDER BY article_id;
                """
            )
            staged_rows = cur.fetchall()
        assert len(staged_rows) == 3
        assert all(row[1] == 1 and row[2] == "written" and row[3] == hour_t for row in staged_rows)
        assert target_article_id in {str(row[0]) for row in staged_rows}

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT article_id, published_day, version, inflight_staging_key
                FROM ctl.article_registry
                WHERE article_id = %s;
                """,
                (target_article_id,),
            )
            reg_row = cur.fetchone()
        assert reg_row == (target_article_id, date(2026, 11, 29), 1, None)

        # ------------------------------------------------------------------
        # Step 3: Indexer consumes real moto S3->SQS live events -> serve.articles
        # ------------------------------------------------------------------
        indexer = ArticleIndexer(
            seed_config=seed_config,
            staging_bucket=local_settings.staging_bucket,
        )
        applied_count, idx_received = _drain_indexer(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=index_live_queue_url,
        )
        assert idx_received == 3
        assert applied_count == 3

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*), COUNT(*) FILTER (WHERE version = 1),
                       COUNT(*) FILTER (WHERE search_tsv IS NOT NULL AND embedding IS NOT NULL)
                FROM serve.articles;
                """
            )
            serve_counts = cur.fetchone()
            cur.execute(
                """
                SELECT COUNT(*)
                FROM ops.indexed_log
                WHERE decision = 'applied' AND version = 1;
                """
            )
            indexed_log_count = cur.fetchone()
        assert serve_counts == (3, 3, 3)
        assert indexed_log_count == (3,)

        # ------------------------------------------------------------------
        # Step 4: Bearer API key + /healthz + /v1/search returns fixture article (AC #2)
        # ------------------------------------------------------------------
        api_key = create_api_key(pg_conn, owner="m0-e2e-agent")
        app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)
        client = TestClient(app)

        health_resp = client.get("/healthz")
        assert health_resp.status_code == 200
        assert nse.__version__
        assert health_resp.json() == {"status": "ok", "version": nse.__version__}

        unauth_resp = client.get("/v1/search", params={"q": "offshore wind grid"})
        assert unauth_resp.status_code == 401

        search_resp = client.get(
            "/v1/search",
            params={
                "q": "European leaders grid investment offshore wind",
                "lang": "en",
                "limit": 10,
            },
            headers={"Authorization": f"Bearer {api_key.raw_key}"},
        )
        assert search_resp.status_code == 200
        payload = search_resp.json()
        assert payload["limit"] == 10
        assert payload["total_candidates"] >= 1
        assert len(payload["results"]) >= 1

        top = payload["results"][0]
        assert set(top.keys()) == {
            "id",
            "url",
            "title",
            "summary",
            "summary_source",
            "source",
            "lang",
            "published_at",
            "duplicates",
            "score",
        }
        assert "body" not in top
        assert "body_text" not in top
        assert top["id"] == target_article_id
        assert top["url"] == TARGET_NORMALIZED_URL
        assert top["title"] == TARGET_TITLE
        assert top["summary"] == TARGET_SUMMARY
        assert len(top["summary"]) <= 200
        assert top["summary_source"] == "rss"
        assert top["source"] == "bbc-news"
        assert top["lang"] == "en"
        assert datetime.fromisoformat(top["published_at"]) == TARGET_PUBLISHED_AT
        assert top["score"] > 0.0

        # ------------------------------------------------------------------
        # Step 5: Hourly Iceberg commit -> 1 silver row + watermarks (AC #3, Invariant 4)
        # ------------------------------------------------------------------
        committer = LakeCommitter(
            catalog=iceberg_catalog,
            staging_bucket=local_settings.staging_bucket,
            namespace=local_settings.iceberg_namespace,
        )
        commit_results = committer.commit_pending_hours(
            pg_conn,
            s3_client,
            now=first_commit_now,
        )
        assert [r.hour for r in commit_results] == [hour_t, hour_t + timedelta(hours=1)]
        assert commit_results[0].tables_committed == COMMIT_TABLE_ORDER
        assert commit_results[0].articles_upserted == 3
        assert commit_results[0].aliases_appended == 3
        assert commit_results[0].skipped_unfinished_intents is False

        silver_articles = _scan_silver_rows(iceberg_catalog, "articles")
        assert len(silver_articles) == 3
        matching_articles = [r for r in silver_articles if r["article_id"] == target_article_id]
        assert len(matching_articles) == 1
        silver_target = matching_articles[0]
        assert silver_target["article_id"] == target_article_id
        assert silver_target["version"] == 1
        assert silver_target["published_day"] == date(2026, 11, 29)
        assert silver_target["source_id"] == "bbc-news"
        assert silver_target["lang"] == "en"
        assert silver_target["title"] == TARGET_TITLE
        assert silver_target["summary"] == TARGET_SUMMARY
        assert silver_target["summary_source"] == "rss"
        assert len(silver_target["embedding"]) == EMBEDDING_DIM

        silver_aliases = _scan_silver_rows(iceberg_catalog, "url_aliases")
        assert len(silver_aliases) == 3
        matching_aliases = [r for r in silver_aliases if r["article_id"] == target_article_id]
        assert len(matching_aliases) == 1
        assert matching_aliases[0]["url"] == TARGET_NORMALIZED_URL
        assert matching_aliases[0]["kind"] == "raw"

        expected_first_wm = hour_t + timedelta(hours=1)
        silver_tables = ensure_silver_tables(iceberg_catalog, local_settings.iceberg_namespace)
        for table_name in COMMIT_TABLE_ORDER:
            table = silver_tables[table_name]
            assert get_table_watermark(table) == expected_first_wm
            snap = table.current_snapshot()
            assert snap is not None and snap.summary is not None
            assert snap.summary.additional_properties[WATERMARK_PROPERTY] == format_watermark(
                expected_first_wm
            )

        # ------------------------------------------------------------------
        # Step 6: Re-poll twice (304 + 200 unchanged) + redelivery -> zero new versions (AC #4)
        # ------------------------------------------------------------------
        repoll_304_time = first_commit_now + timedelta(minutes=5)
        repoll_200_time = first_commit_now + timedelta(minutes=10)

        r_304 = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc_publisher,
            feed_url=BBC_FEED_URL,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=repoll_304_time,
        )
        assert r_304.ok
        assert r_304.http_status == 304
        assert r_304.not_modified is True
        assert r_304.emitted == 0
        assert recorded_requests[1].headers["if-none-match"] == feed_etag
        assert recorded_requests[1].headers["if-modified-since"] == feed_last_modified

        r_200_same = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc_publisher,
            feed_url=BBC_FEED_URL,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=repoll_200_time,
        )
        assert r_200_same.ok
        assert r_200_same.http_status == 200
        assert r_200_same.unchanged_body is True
        assert r_200_same.emitted == 0

        # Neither re-poll enqueued anything; also inject an exact duplicate ProcessMessage to
        # prove Phase 1 processor fingerprint dedup creates zero new versions on redelivery.
        duplicate_msg = ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=TARGET_RAW_URL,
            bronze_pointer=poll_res.bronze_pointer,
            feed_url=BBC_FEED_URL,
            feed_guid="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o#0",
            title=TARGET_TITLE,
            summary=TARGET_SUMMARY,
            published_at=TARGET_PUBLISHED_AT,
            updated_at=None,
            categories=["World", "Europe"],
            feed_lang="en",
            discovered_at=repoll_200_time,
            emitted_key=compute_emitted_key(
                BBC_FEED_URL,
                TARGET_NORMALIZED_URL,
                compute_item_fingerprint(TARGET_TITLE, TARGET_SUMMARY, None),
            ),
        )
        sqs_client.send_message(
            QueueUrl=process_queue_url,
            MessageBody=duplicate_msg.model_dump_json(),
        )

        repoll_staged, repoll_unchanged, repoll_received = _drain_processor(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_queue_url,
            now=repoll_200_time + timedelta(minutes=1),
        )
        assert repoll_received == 1
        assert repoll_staged == 0
        assert repoll_unchanged == 1

        repoll_applied, repoll_idx_received = _drain_indexer(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=index_live_queue_url,
        )
        assert repoll_idx_received == 0
        assert repoll_applied == 0

        second_commit_now = hour_t + timedelta(hours=3, minutes=15)
        second_commits = committer.commit_pending_hours(
            pg_conn,
            s3_client,
            now=second_commit_now,
        )
        assert [r.hour for r in second_commits] == [hour_t + timedelta(hours=2)]
        assert second_commits[0].articles_upserted == 0
        assert second_commits[0].aliases_appended == 0

        # Verify zero new versions in ops.staged_log, serve.articles, ops.indexed_log, and silver.
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute("SELECT COUNT(*), MAX(version) FROM ops.staged_log;")
            assert cur.fetchone() == (3, 1)

            cur.execute("SELECT COUNT(*), MAX(version) FROM serve.articles;")
            assert cur.fetchone() == (3, 1)

            cur.execute("SELECT COUNT(*), MAX(version) FROM ops.indexed_log;")
            assert cur.fetchone() == (3, 1)

            cur.execute(
                "SELECT version FROM ctl.article_registry WHERE article_id = %s;",
                (target_article_id,),
            )
            assert cur.fetchone() == (1,)

        silver_articles_after = _scan_silver_rows(iceberg_catalog, "articles")
        assert len(silver_articles_after) == 3
        assert all(row["version"] == 1 for row in silver_articles_after)
        assert len([r for r in silver_articles_after if r["article_id"] == target_article_id]) == 1
        assert len(_scan_silver_rows(iceberg_catalog, "url_aliases")) == 3

        expected_second_wm = hour_t + timedelta(hours=2)
        assert committer.get_watermarks() == {
            name: expected_second_wm for name in COMMIT_TABLE_ORDER
        }
