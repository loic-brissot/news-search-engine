"""Integration tests for `/v1/stats` and `ops.quality_counts` against Postgres + moto."""

from __future__ import annotations

import gzip
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from fastapi.testclient import TestClient

from nse.admin.apikeys import create_api_key
from nse.api import create_app
from nse.config import Settings
from nse.contracts import EMBEDDING_DIM, ProcessMessage
from nse.db.partitions import ensure_week_partition
from nse.embeddings import E5Embedder, get_embedder
from nse.seeds import SeedConfig, load_seed_config
from nse.workers.indexer import format_halfvec_literal
from nse.workers.processor import Processor

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _insert_serve_article(
    pg_conn: psycopg.Connection[Any],
    *,
    article_id: str,
    source_id: str,
    lang: str,
    ingest_path: str,
    published_at: datetime,
    first_seen_at: datetime,
    indexed_at: datetime,
) -> None:
    published_day = published_at.date()
    ensure_week_partition(pg_conn, published_day)
    vec_literal = format_halfvec_literal([0.05] * EMBEDDING_DIM)
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO serve.articles (
                article_id,
                published_day,
                version,
                schema_version,
                raw_url,
                source_id,
                lang,
                lang_confidence,
                lang_source,
                title,
                summary,
                summary_source,
                published_at,
                published_at_source,
                first_seen_at,
                staged_at,
                indexed_at,
                content_quality,
                ingest_path,
                bronze_pointer,
                embedding,
                embedding_model,
                embedding_input,
                search_tsv,
                pipeline_version
            )
            VALUES (
                %s, %s, 1, 1,
                %s, %s, %s, 0.99, 'detected',
                'Title', 'Summary', 'rss',
                %s, 'feed', %s, %s, %s,
                2, %s, 's3://nse-bronze/test.gz',
                %s::halfvec(384), 'e5', 'title_summary',
                to_tsvector('english_unaccent', 'Title Summary'),
                '0.1.0'
            );
            """,
            (
                article_id,
                published_day,
                f"https://example.com/{article_id}",
                source_id,
                lang,
                published_at,
                first_seen_at,
                first_seen_at,
                indexed_at,
                ingest_path,
                vec_literal,
            ),
        )


def test_v1_stats_end_to_end_against_postgres_and_moto_sqs(
    pg_conn: psycopg.Connection[Any],
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    now = datetime.now(UTC)
    today = now.date()

    # 1. Seed serve.articles: 3 live articles with known lags + 1 backfill article.
    # Discovery lags: 60s, 120s, 300s -> p50 = 120.0, p95 = 282.0
    # Pipeline lags:  10s,  20s,  40s -> p50 = 20.0,  p95 = 38.0
    live_specs = [
        ("art-live-1", "bbc-news", "en", 60, 10),
        ("art-live-2", "le-monde", "fr", 120, 20),
        ("art-live-3", "bbc-news", "en", 300, 40),
    ]
    for art_id, src, lang, disc_s, pipe_s in live_specs:
        indexed_at = now - timedelta(minutes=5)
        first_seen_at = indexed_at - timedelta(seconds=pipe_s)
        published_at = first_seen_at - timedelta(seconds=disc_s)
        _insert_serve_article(
            pg_conn,
            article_id=art_id,
            source_id=src,
            lang=lang,
            ingest_path="live",
            published_at=published_at,
            first_seen_at=first_seen_at,
            indexed_at=indexed_at,
        )

    _insert_serve_article(
        pg_conn,
        article_id="art-backfill-1",
        source_id="der-spiegel",
        lang="de",
        ingest_path="backfill",
        published_at=now - timedelta(days=1, hours=2),
        first_seen_at=now - timedelta(days=1),
        indexed_at=now - timedelta(hours=2),
    )

    # 2. Seed ops.quality_counts: today + 7 prior days for bbc-news (healthy) & le-monde (degraded).
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        for offset in range(1, 8):
            prior_day = today - timedelta(days=offset)
            cur.execute(
                """
                INSERT INTO ops.quality_counts (day, source_id, lang, pages_fetched, bodies_stored)
                VALUES
                    (%s, 'bbc-news', 'en', 100, 90),
                    (%s, 'le-monde', 'fr', 100, 85);
                """,
                (prior_day, prior_day),
            )

        cur.execute(
            """
            INSERT INTO ops.quality_counts (
                day, source_id, lang,
                pages_fetched, bodies_stored, body_too_short, empty_extractions,
                lang_disagreement, lang_checks, articles_staged,
                summary_rss, summary_meta_description, summary_none,
                date_jsonld, date_html_meta, date_feed, date_warc_date, date_first_seen
            )
            VALUES
                (
                    %s, 'bbc-news', 'en',
                    100, 88, 5, 2,
                    2, 100, 100,
                    80, 15, 5,
                    60, 10, 25, 0, 5
                ),
                (
                    %s, 'le-monde', 'fr',
                    100, 50, 35, 15,
                    10, 50, 50,
                    10, 20, 20,
                    5, 5, 30, 0, 10
                );
            """,
            (today, today),
        )

        # 3. Seed ops.reason_counts
        cur.execute(
            """
            INSERT INTO ops.reason_counts (day, outcome_kind, reason_code, source_id, total_count)
            VALUES
                (%s, 'filtered', 'body_too_short', 'le-monde', 35),
                (%s, 'invalid', 'empty_extraction', 'le-monde', 15);
            """,
            (today, today),
        )

        # 4. Seed ops.lake_health
        cur.execute(
            """
            INSERT INTO ops.lake_health (
                table_name, measured_at, watermark, watermark_lag_hours,
                snapshot_count, closed_partition_max_files, closed_partition_file_counts
            )
            VALUES (
                'articles', %s, %s, 0.75, 14, 2, '{"2026-11-29": 2}'::jsonb
            );
            """,
            (now, now - timedelta(minutes=45)),
        )

        # 5. Seed ops.tieout_results (last 24h with in-flight counts)
        tieout_hour = (now - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
        cur.execute(
            """
            INSERT INTO ops.tieout_results (
                hour, tieout, total_keys, terminal_count, in_flight_count,
                divergent_count, divergence_threshold, recon_divergence, replayed_count
            )
            VALUES (%s, 'T2', 120, 113, 7, 0, 5.0, FALSE, 0);
            """,
            (tieout_hour,),
        )

        # 6. Seed ctl.feed_poll_state (3 enabled: 1 stale, 2 fresh; 1 disabled)
        cur.execute(
            """
            INSERT INTO ctl.feed_poll_state (feed_url, source_id, is_stale, disabled)
            VALUES
                ('https://feeds.bbci.co.uk/news/rss.xml', 'bbc-news', FALSE, FALSE),
                ('https://www.lemonde.fr/rss/une.xml', 'le-monde', TRUE, FALSE),
                ('https://www.spiegel.de/schlagzeilen/index.rss', 'der-spiegel', FALSE, FALSE),
                ('https://www.dw.com/rss/dead.xml', 'dw-en', TRUE, TRUE);
            """
        )

    # 7. Send messages to moto SQS queues
    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    dlq_url = sqs_client.get_queue_url(QueueName=f"{local_settings.queue_index_live}-dlq")[
        "QueueUrl"
    ]
    sqs_client.send_message(QueueUrl=process_url, MessageBody='{"test": 1}')
    sqs_client.send_message(QueueUrl=process_url, MessageBody='{"test": 2}')
    sqs_client.send_message(QueueUrl=dlq_url, MessageBody='{"dlq": 1}')

    app = create_app(
        local_settings,
        seed_config=seed_config,
        embedder=e5_embedder,
        sqs_client=sqs_client,
    )
    client = TestClient(app)

    # Unauthenticated -> 401 (AC #4)
    assert client.get("/v1/stats").status_code == 401

    api_key = create_api_key(pg_conn, owner="stats-integration-tester")
    resp = client.get(
        "/v1/stats",
        headers={"Authorization": f"Bearer {api_key.raw_key}"},
    )
    assert resp.status_code == 200
    payload = resp.json()

    # Freshness
    assert payload["freshness"]["sample_size"] == 3
    assert payload["freshness"]["discovery_lag_p50_seconds"] == pytest.approx(120.0, abs=0.5)
    assert payload["freshness"]["discovery_lag_p95_seconds"] == pytest.approx(282.0, abs=0.5)
    assert payload["freshness"]["pipeline_lag_p50_seconds"] == pytest.approx(20.0, abs=0.5)
    assert payload["freshness"]["pipeline_lag_p95_seconds"] == pytest.approx(38.0, abs=0.5)
    assert payload["freshness"]["slo_target_seconds"] == 900
    assert payload["freshness"]["pipeline_target_seconds"] == 120

    # Volumes
    assert payload["volumes"]["total_articles"] == 4
    assert payload["volumes"]["by_path"] == {"live": 3, "backfill": 1}
    assert payload["volumes"]["by_lang"] == {"en": 2, "fr": 1, "de": 1}

    # Reasons
    reasons = {(r["outcome_kind"], r["reason_code"]): r["total_count"] for r in payload["reasons"]}
    assert reasons[("filtered", "body_too_short")] == 35
    assert reasons[("invalid", "empty_extraction")] == 15

    # Queues
    queues = {q["name"]: q for q in payload["queues"]}
    assert len(queues) == 8
    assert queues[local_settings.queue_process]["visible"] == 2
    assert queues[f"{local_settings.queue_index_live}-dlq"]["visible"] == 1
    assert queues[f"{local_settings.queue_index_live}-dlq"]["is_dlq"] is True

    # Lake
    assert payload["lake"]["articles_watermark_lag_hours"] == pytest.approx(0.75)
    assert payload["lake"]["tables"]["articles"]["closed_partition_max_files"] == 2

    # Reconciliation
    assert payload["reconciliation"]["recon_divergence"] is False
    assert len(payload["reconciliation"]["hours"]) == 1
    assert payload["reconciliation"]["hours"][0]["in_flight_count"] == 7

    # Publishers
    pubs = {p["source_id"]: p for p in payload["publishers"]}
    assert pubs["bbc-news"]["degraded"] is False
    assert pubs["bbc-news"]["extraction_success_rate"] == pytest.approx(0.88)
    assert pubs["bbc-news"]["extraction_success_7d_median"] == pytest.approx(0.90)
    assert pubs["bbc-news"]["summary_coverage"]["rss_rate"] == pytest.approx(0.80)
    assert pubs["bbc-news"]["date_source_mix"]["jsonld_rate"] == pytest.approx(0.60)

    assert pubs["le-monde"]["degraded"] is True
    assert pubs["le-monde"]["degraded_reasons"] == [
        "extraction_success_below_60pct",
        "extraction_success_drop_over_20pp",
    ]
    assert pubs["le-monde"]["body_too_short_rate"] == pytest.approx(0.35)
    assert pubs["le-monde"]["lang_disagreement_rate"] == pytest.approx(0.20)

    # Feeds
    assert payload["feeds"]["total"] == 4
    assert payload["feeds"]["enabled"] == 3
    assert payload["feeds"]["disabled"] == 1
    assert payload["feeds"]["stale"] == 1
    assert payload["feeds"]["stale_ratio"] == pytest.approx(1 / 3)


def test_processor_populates_quality_counts_for_phase1_and_phase2(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    t0 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        quarantine_bucket=local_settings.quarantine_bucket,
    )

    feed_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/stats-quality-test",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=www.bbc.co.uk/dt=2026-11-30/1.gz",
        title="European energy grid expansion accelerates",
        summary="Grid operators announced new North Sea offshore interconnectors.",
        published_at=t0 - timedelta(minutes=10),
        feed_lang="en",
        discovered_at=t0,
    )
    res1 = processor.process_message(pg_conn, s3_client, feed_msg, now=t0, enqueue_phase2=False)
    assert res1.status == "staged"
    assert res1.article_id is not None

    html_body = (
        "<!doctype html>"
        '<html lang="en"><head>'
        "<title>European energy grid expansion accelerates</title>"
        '<script type="application/ld+json">'
        '{"@context":"https://schema.org","@type":"NewsArticle",'
        '"headline":"European energy grid expansion accelerates",'
        '"datePublished":"2026-11-30T09:50:00Z"}'
        "</script>"
        "</head><body><article>"
        "<p>European electricity grid operators announced a major expansion of cross-border "
        "renewable transmission corridors linking offshore wind farms and solar arrays across "
        "northern and southern regions to stabilize wholesale power prices over the coming decade."
        "</p></article></body></html>"
    )
    bronze_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/page.html.gz"
    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key=bronze_key,
        Body=gzip.compress(html_body.encode("utf-8"), mtime=0),
        ContentType="text/html",
        ContentEncoding="gzip",
    )

    page_msg = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/stats-quality-test",
        bronze_pointer=f"s3://{local_settings.bronze_bucket}/{bronze_key}",
        article_id=res1.article_id,
        final_url="https://www.bbc.co.uk/news/articles/stats-quality-test",
        fetched_at=t0 + timedelta(seconds=30),
        http_status=200,
        content_type="text/html; charset=utf-8",
    )
    res2 = processor.process_message(
        pg_conn,
        s3_client,
        page_msg,
        now=t0 + timedelta(seconds=35),
    )
    assert res2.status == "staged"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                pages_fetched,
                bodies_stored,
                articles_staged,
                lang_checks,
                summary_rss,
                date_feed,
                date_jsonld
            FROM ops.quality_counts
            WHERE day = %s AND source_id = 'bbc-news' AND lang = 'en';
            """,
            (t0.date(),),
        )
        row = cur.fetchone()
    assert row is not None
    assert row == (1, 1, 2, 2, 2, 1, 1)
