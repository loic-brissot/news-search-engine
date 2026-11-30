"""End-to-end integration tests for Phase 2 enrichment of the same article_id (TASK-27).

Exercises the full live pipeline against real Postgres 16 + pgvector, moto S3 + SQS
(including S3->SQS event notifications), local PyIceberg SqlCatalog, and real E5Embedder:
1. FeedPoller polls BBC RSS fixture -> S3 bronze + SQS `nse-process`
2. Processor (Phase 1) -> stages v1 (`content_quality = 2`, `summary_source = "rss"`),
   enqueues `nse-article-fetch`
3. ArticleIndexer -> indexes v1 into `serve.articles`
4. ArticleFetcher fetches article page (with HTTP redirect to `final_url`, `<link rel="canonical">`,
   JSON-LD `datePublished` on a different day, `<meta name="description">`, and >200-char body)
   -> S3 bronze + SQS `nse-process` (`kind="article_page"`)
5. Processor (Phase 2) -> enriches the SAME `article_id` as v2 (`content_quality = 3`,
   `published_at_source = "jsonld"`, `published_day` frozen, RSS `summary` preserved,
   `embedding_input = "title_body"`, `final_url` + `rel=canonical` in `ctl.url_aliases`)
6. ArticleIndexer -> updates `serve.articles` in-place (still 1 row for `article_id`, v2)
7. `/v1/search` (both body-only query and general query) -> returns same `article_id` with its
   original RSS summary (`summary_source = "rss"`)
8. LakeCommitter commits closed hour -> `silver.articles` v2, `silver.article_bodies`, and
   `silver.url_aliases` (raw, redirect, canonical)
9. +24h re-check with unchanged body `content_hash` -> NO v3 in `ops.staged_log` or
   `serve.articles`, and `phase2_state` becomes `'frozen'`!
"""

from __future__ import annotations

import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from pyiceberg.catalog import Catalog

from nse.admin.apikeys import create_api_key
from nse.api import create_app
from nse.config import Settings
from nse.contracts import FilteredReason, InvalidReason, ProcessMessage, StagedArticleUpsert
from nse.embeddings import E5Embedder, get_embedder
from nse.lake import LakeCommitter
from nse.politeness.tdm import mark_tdm_reserved
from nse.seeds import SeedConfig, load_seed_config
from nse.staging import compute_body_content_hash, read_staged_snapshot, sweep_phase2_outbox
from nse.staging.keys import utc_hour_floor
from nse.urls import compute_article_id, normalize_url, url_sha256
from nse.workers.article_fetcher import ArticleFetcher, fetch_sqs_once
from nse.workers.feed_poller import FeedPoller
from nse.workers.indexer import ArticleIndexer, index_sqs_once
from nse.workers.processor import Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

BBC_RSS_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "feeds" / "bbc_rss.xml"
BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"

TARGET_RAW_URL = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?at_medium=RSS&utm_source=feed"
TARGET_NORMALIZED_RAW_URL = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
TARGET_FINAL_URL = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o-redirected?utm_source=web"
TARGET_NORMALIZED_FINAL_URL = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o-redirected"
TARGET_CANONICAL_URL = "https://www.bbc.com/news/articles/c4g7xk2v9q1o-canonical"
TARGET_RSS_SUMMARY = (
    "Energy ministers pledge £40bn to connect offshore wind farms & cross-border power grids "
    "by 2032."
)
TARGET_JSONLD_PUBLISHED_AT = datetime(2026, 11, 28, 9, 15, 0, tzinfo=UTC)  # Different UTC day!

BODY_ONLY_UNIQUE_TERM = "magnetohydrodynamic"
TARGET_HTML = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>HTML Headline That Must Not Replace RSS Title</title>
  <meta name="description" content="HTML meta description that must NEVER replace the RSS summary.">
  <meta property="article:section" content="Climate">
  <link rel="canonical" href="{TARGET_CANONICAL_URL}">
  <script type="application/ld+json">
  {{
    "@context": "https://schema.org",
    "@type": "NewsArticle",
    "headline": "JSON-LD Headline Ignored",
    "datePublished": "{TARGET_JSONLD_PUBLISHED_AT.isoformat()}",
    "dateModified": "2026-11-29T14:50:00Z"
  }}
  </script>
</head>
<body>
  <article>
    <p>European energy ministers gathered in Brussels today to finalize a binding
    {BODY_ONLY_UNIQUE_TERM} turbine and subsea interconnector treaty linking offshore wind arrays
    across twelve coastal nations.</p>
    <p>Grid operators confirmed that high-voltage direct-current converter stations will enter
    commissioning before winter 2029, cutting curtailment losses and stabilizing wholesale prices
    throughout Western Europe.</p>
  </article>
</body>
</html>
"""

OTHER_ARTICLE_HTML = """<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><title>Generic BBC Page</title></head>
<body><article>
  <p>Global financial regulators and meteorological institutes published updated quarterly
  projections covering bond yields, maritime temperature sensors, and polar monitoring stations
  across the northern hemisphere through 2027.</p>
</article></body>
</html>
"""


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _drain_processor(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    *,
    processor: Processor,
    queue_url: str,
    now: datetime,
) -> tuple[int, int, int]:
    staged = 0
    skipped_unchanged = 0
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
        skipped_unchanged += batch.skipped_unchanged
        if batch.received == 0:
            break
    return staged, skipped_unchanged, received


def _drain_indexer(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    *,
    indexer: ArticleIndexer,
    live_queue_url: str,
) -> tuple[int, int]:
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


def test_ac6_phase2_enriches_same_article_id_aliases_search_and_recheck_freeze(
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

    process_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    fetch_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)[
        "QueueUrl"
    ]
    index_live_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)[
        "QueueUrl"
    ]

    target_article_id = compute_article_id(normalize_url(TARGET_RAW_URL))
    t_poll = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)
    t_p1_stage = t_poll + timedelta(minutes=1)
    t_p2_fetch = t_poll + timedelta(minutes=2)
    t_p2_stage = t_poll + timedelta(minutes=3)
    hour_t = utc_hour_floor(t_poll)

    def _http_handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        if request.url.path == "/.well-known/tdmrep.json":
            return httpx.Response(404)
        if url_str == BBC_FEED_URL:
            return httpx.Response(
                200,
                content=raw_feed,
                headers={"Content-Type": "application/rss+xml; charset=utf-8"},
            )
        if url_str == TARGET_NORMALIZED_RAW_URL:
            # Simulate HTTP 301 redirect to final_url before serving target HTML.
            return httpx.Response(
                301,
                headers={"Location": TARGET_FINAL_URL},
            )
        if url_str == TARGET_FINAL_URL:
            return httpx.Response(
                200,
                text=TARGET_HTML,
                headers={"Content-Type": "text/html; charset=utf-8"},
            )
        return httpx.Response(
            200,
            text=OTHER_ARTICLE_HTML,
            headers={"Content-Type": "text/html; charset=utf-8"},
        )

    transport = httpx.MockTransport(_http_handler)
    with (
        httpx.Client(transport=transport, follow_redirects=True) as http_client,
        FeedPoller(local_settings, http_client=http_client) as poller,
        ArticleFetcher(local_settings, seed_config=seed_config, http_client=http_client) as fetcher,
    ):
        # 1. Poll RSS fixture feed -> nse-process
        poll_res = poller.poll_feed(
            pg_conn,
            s3_client,
            sqs_client,
            publisher=bbc_publisher,
            feed_url=BBC_FEED_URL,
            queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            now=t_poll,
        )
        assert poll_res.ok
        assert poll_res.emitted == 3

        # 2. Processor Phase 1 -> v1 (`content_quality = 2`, `summary_source = "rss"`) + fetch
        processor = Processor(
            seed_config=seed_config,
            embedder=e5_embedder,
            staging_bucket=local_settings.staging_bucket,
            sqs_client=sqs_client,
            article_fetch_queue_url=fetch_queue_url,
        )
        p1_staged, p1_skipped, p1_recv = _drain_processor(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_queue_url,
            now=t_p1_stage,
        )
        assert (p1_staged, p1_skipped, p1_recv) == (3, 0, 3)

        # 3. Index v1 -> serve.articles
        indexer = ArticleIndexer(
            seed_config=seed_config,
            staging_bucket=local_settings.staging_bucket,
        )
        v1_applied, v1_idx_recv = _drain_indexer(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=index_live_queue_url,
        )
        assert (v1_applied, v1_idx_recv) == (3, 3)

        # 4. ArticleFetcher fetches article pages politely (space host slots by 5s)
        f_batch = fetch_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            fetcher=fetcher,
            fetch_queue_url=fetch_queue_url,
            process_queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            max_messages=10,
            wait_time_seconds=0,
            now=t_p2_fetch,
        )
        assert f_batch.fetched >= 1

        # Drain the deferred www.bbc.co.uk item after the 5s slot delay so nse-article-fetch
        # is empty before the +24h re-check step.
        if f_batch.deferred > 0:
            time.sleep(5.2)
            f_batch_2 = fetch_sqs_once(
                pg_conn,
                s3_client,
                sqs_client,
                fetcher=fetcher,
                fetch_queue_url=fetch_queue_url,
                process_queue_url=process_queue_url,
                bronze_bucket=local_settings.bronze_bucket,
                max_messages=10,
                wait_time_seconds=0,
                now=t_p2_fetch + timedelta(seconds=6),
            )
            assert f_batch_2.fetched >= 1

        # 5. Process emitted article_page messages in nse-process
        p2_staged, p2_skipped, p2_recv = _drain_processor(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_queue_url,
            now=t_p2_stage,
        )
        assert p2_recv == 3
        assert p2_staged == 3
        assert p2_skipped == 0

        # 5. Verify v2 staged snapshot for the SAME article_id
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT version, published_day, last_staged_key, phase2_state,
                       phase2_due_at, last_body_content_hash
                FROM ctl.article_registry
                WHERE article_id = %s;
                """,
                (target_article_id,),
            )
            target_reg = cur.fetchone()
        assert target_reg is not None
        assert target_reg[0] == 2
        assert target_reg[1] == date(2026, 11, 29)  # Frozen published_day despite Nov 28 JSON-LD!
        v2_key = str(target_reg[2])
        assert target_reg[3] == "done"
        assert target_reg[4] == t_p2_stage + timedelta(hours=24)
        assert target_reg[5] is not None

        v2_snap = read_staged_snapshot(s3_client, local_settings.staging_bucket, v2_key)
        assert isinstance(v2_snap, StagedArticleUpsert)
        assert v2_snap.article_id == target_article_id
        assert v2_snap.version == 2
        assert v2_snap.content_quality == 3
        assert v2_snap.body_text is not None and BODY_ONLY_UNIQUE_TERM in v2_snap.body_text
        assert v2_snap.content_hash == compute_body_content_hash(v2_snap.body_text)
        assert v2_snap.summary == TARGET_RSS_SUMMARY
        assert v2_snap.summary_source == "rss"
        assert v2_snap.published_at == TARGET_JSONLD_PUBLISHED_AT
        assert v2_snap.published_at_source == "jsonld"
        assert v2_snap.published_day == date(2026, 11, 29)
        assert v2_snap.canonical_url == TARGET_CANONICAL_URL
        assert v2_snap.embedding_input == "title_body"

        # Verify raw, redirect, and canonical aliases in ctl.url_aliases match target_article_id.
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT alias_hash, url, kind, article_id
                FROM ctl.url_aliases
                WHERE article_id = %s
                ORDER BY kind ASC;
                """,
                (target_article_id,),
            )
            alias_rows = cur.fetchall()
        assert {(r[1], r[2], r[3]) for r in alias_rows} == {
            (TARGET_NORMALIZED_RAW_URL, "raw", target_article_id),
            (TARGET_NORMALIZED_FINAL_URL, "redirect", target_article_id),
            (TARGET_CANONICAL_URL, "canonical", target_article_id),
        }

        # 6. Index v2 -> serve.articles updated in-place (still 1 row for target_article_id)
        v2_applied, _ = _drain_indexer(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=index_live_queue_url,
        )
        assert v2_applied >= 1

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT article_id, version, content_quality, summary, summary_source,
                       published_day, published_at, published_at_source, canonical_url,
                       embedding_input
                FROM serve.articles
                WHERE article_id = %s;
                """,
                (target_article_id,),
            )
            serve_rows = cur.fetchall()
        assert len(serve_rows) == 1
        assert serve_rows[0] == (
            target_article_id,
            2,
            3,
            TARGET_RSS_SUMMARY,
            "rss",
            date(2026, 11, 29),
            TARGET_JSONLD_PUBLISHED_AT,
            "jsonld",
            TARGET_CANONICAL_URL,
            "title_body",
        )

        # 7. Query /v1/search using both a body-only term and general query -> RSS summary.
        api_key = create_api_key(pg_conn, owner="task27-e2e")
        app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)
        client = TestClient(app)

        for query_text in (BODY_ONLY_UNIQUE_TERM, "European leaders offshore wind grid"):
            resp = client.get(
                "/v1/search",
                params={"q": query_text, "lang": "en", "limit": 10},
                headers={"Authorization": f"Bearer {api_key.raw_key}"},
            )
            assert resp.status_code == 200
            results = resp.json()["results"]
            assert len(results) >= 1
            matching = [r for r in results if r["id"] == target_article_id]
            assert len(matching) == 1
            hit = matching[0]
            assert hit["id"] == target_article_id
            assert hit["url"] == TARGET_CANONICAL_URL
            assert hit["summary"] == TARGET_RSS_SUMMARY
            assert hit["summary_source"] == "rss"
            assert "body" not in hit
            assert "body_text" not in hit

        # 8. Commit closed hour to Iceberg -> silver.articles, article_bodies, url_aliases
        committer = LakeCommitter(
            catalog=iceberg_catalog,
            staging_bucket=local_settings.staging_bucket,
            namespace=local_settings.iceberg_namespace,
        )
        committer.commit_pending_hours(pg_conn, s3_client, now=hour_t + timedelta(hours=2))

        silver_articles = [
            r
            for r in iceberg_catalog.load_table(("silver", "articles"))
            .scan()
            .to_arrow()
            .to_pylist()
            if r["article_id"] == target_article_id
        ]
        assert len(silver_articles) == 1
        assert silver_articles[0]["version"] == 2
        assert silver_articles[0]["content_quality"] == 3
        assert silver_articles[0]["summary_source"] == "rss"
        assert silver_articles[0]["published_day"] == date(2026, 11, 29)

        silver_bodies = [
            r
            for r in iceberg_catalog.load_table(("silver", "article_bodies"))
            .scan()
            .to_arrow()
            .to_pylist()
            if r["article_id"] == target_article_id
        ]
        assert len(silver_bodies) == 1
        assert silver_bodies[0]["content_hash"] == v2_snap.content_hash

        silver_aliases = [
            r
            for r in iceberg_catalog.load_table(("silver", "url_aliases"))
            .scan()
            .to_arrow()
            .to_pylist()
            if r["article_id"] == target_article_id
        ]
        assert {(r["url"], r["kind"]) for r in silver_aliases} == {
            (TARGET_NORMALIZED_RAW_URL, "raw"),
            (TARGET_NORMALIZED_FINAL_URL, "redirect"),
            (TARGET_CANONICAL_URL, "canonical"),
        }

        # 9. +24h re-check with unchanged body -> NO v3 in ops.staged_log or serve.articles, frozen!
        # Reset other articles' due_at far ahead so sweep triggers strictly target_article_id.
        t_recheck = t_p2_stage + timedelta(hours=24)
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                "UPDATE ctl.article_registry SET phase2_due_at = %s WHERE article_id != %s;",
                (t_recheck + timedelta(days=2), target_article_id),
            )
            # Clear host slot cooldown from earlier fetches.
            cur.execute(
                "UPDATE ctl.host_state SET next_allowed_at = %s;",
                (t_recheck - timedelta(minutes=1),),
            )

        sweep_report = sweep_phase2_outbox(pg_conn, sqs_client, fetch_queue_url, now=t_recheck)
        assert sweep_report.enqueued_recheck == 1
        assert sweep_report.enqueued_recheck_ids == (target_article_id,)

        recheck_fetch_batch = fetch_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            fetcher=fetcher,
            fetch_queue_url=fetch_queue_url,
            process_queue_url=process_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            max_messages=10,
            wait_time_seconds=0,
            now=t_recheck + timedelta(seconds=10),
        )
        assert recheck_fetch_batch.fetched == 1

        recheck_staged, recheck_skipped, recheck_recv = _drain_processor(
            pg_conn,
            s3_client,
            sqs_client,
            processor=processor,
            queue_url=process_queue_url,
            now=t_recheck + timedelta(seconds=20),
        )
        assert recheck_recv == 1
        assert recheck_staged == 0
        assert recheck_skipped == 1

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT version, phase2_state, phase2_recheck_done, phase2_due_at
                FROM ctl.article_registry
                WHERE article_id = %s;
                """,
                (target_article_id,),
            )
            assert cur.fetchone() == (2, "frozen", True, None)

            cur.execute(
                "SELECT COUNT(*), MAX(version) FROM ops.staged_log WHERE article_id = %s;",
                (target_article_id,),
            )
            assert cur.fetchone() == (2, 2)

            cur.execute(
                "SELECT version FROM serve.articles WHERE article_id = %s;",
                (target_article_id,),
            )
            assert cur.fetchone() == (2,)


def test_phase2_short_body_invalid_and_tdm_opt_out_integration(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    t1 = datetime(2026, 11, 29, 18, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=2)

    feed_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/phase2-edge-cases",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        feed_url=BBC_FEED_URL,
        title="Energy grid update",
        summary="Original RSS summary stays intact.",
        published_at=t1 - timedelta(minutes=10),
        discovered_at=t1,
    )
    p1 = processor.process_feed_item(pg_conn, s3_client, feed_msg, now=t1)
    assert p1.status == "staged"
    assert p1.article_id is not None

    # 1. Invalid empty extraction leaves Phase 1 v1 untouched and logs reason_counts.
    import gzip

    empty_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/empty-int.gz"
    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key=empty_key,
        Body=gzip.compress(b"<html><body></body></html>"),
        ContentType="text/html",
        ContentEncoding="gzip",
    )
    res_invalid = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=feed_msg.raw_url,
            bronze_pointer=f"s3://{local_settings.bronze_bucket}/{empty_key}",
            article_id=p1.article_id,
        ),
        now=t2,
    )
    assert res_invalid.status == "invalid"
    assert res_invalid.reason == InvalidReason.EMPTY_EXTRACTION

    # 2. Short body (< 200 chars) keeps content_quality = 2, never quarantines, logs body_too_short.
    short_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/short-int.gz"
    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key=short_key,
        Body=gzip.compress(
            b"<!doctype html><html lang='en'><head><title>Short</title>"
            b"<link rel='canonical' href='https://www.bbc.com/news/articles/short-canon'></head>"
            b"<body><article><p>Too short body text.</p></article></body></html>"
        ),
        ContentType="text/html",
        ContentEncoding="gzip",
    )
    res_short = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=feed_msg.raw_url,
            bronze_pointer=f"s3://{local_settings.bronze_bucket}/{short_key}",
            article_id=p1.article_id,
            final_url=feed_msg.raw_url,
        ),
        now=t2 + timedelta(minutes=1),
    )
    assert res_short.status == "filtered"
    assert res_short.reason == FilteredReason.BODY_TOO_SHORT
    assert res_short.snapshot is not None
    assert res_short.snapshot.content_quality == 2
    assert res_short.snapshot.body_text is None
    assert res_short.snapshot.summary_source == "rss"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT body_too_short, empty_extractions
            FROM ops.quality_counts
            WHERE source_id = 'bbc-news' AND lang = 'en';
            """
        )
        assert cur.fetchone() == (1, 1)

        cur.execute(
            """
            SELECT article_id
            FROM ctl.url_aliases
            WHERE alias_hash = %s;
            """,
            (url_sha256("https://www.bbc.com/news/articles/short-canon"),),
        )
        assert cur.fetchone() == (p1.article_id,)

    # 3. TDM opt-out in ctl.host_state blocks body storage and marks phase2_state = 'skipped'.
    mark_tdm_reserved(pg_conn, "www.bbc.co.uk", source="header", now=t2)
    res_tdm = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=feed_msg.raw_url,
            bronze_pointer=f"s3://{local_settings.bronze_bucket}/{short_key}",
            article_id=p1.article_id,
        ),
        now=t2 + timedelta(minutes=2),
    )
    assert res_tdm.status == "filtered"
    assert res_tdm.reason == FilteredReason.TDM_OPT_OUT
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT phase2_state FROM ctl.article_registry WHERE article_id = %s;",
            (p1.article_id,),
        )
        assert cur.fetchone() == ("skipped",)
