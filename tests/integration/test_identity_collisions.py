"""Integration tests for identity collisions, tombstones, and 90d retention (TASK-28)."""

from __future__ import annotations

import gzip
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog

from nse.config import Settings
from nse.contracts import (
    FilteredReason,
    ProcessMessage,
    StagedArticleDelete,
)
from nse.db.migrate import apply_migrations
from nse.embeddings import E5Embedder, get_embedder
from nse.lake import COMMIT_TABLE_ORDER, LakeCommitter
from nse.seeds import SeedConfig, load_seed_config
from nse.staging import StagingInProgressError, allocate_staging_intent, read_staged_snapshot
from nse.urls import (
    LOSER_REGISTRY_RETENTION_DAYS,
    compute_article_id,
    merge_colliding_articles,
    purge_expired_superseded_registry_rows,
    resolve_live_article_id,
    resolve_or_create_article_identity,
    url_sha256,
)
from nse.workers.indexer import ArticleIndexer, index_sqs_once
from nse.workers.processor import Processor

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"
FEED_BRONZE = "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/feed.gz"


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _put_bronze_html(
    s3_client: S3Client,
    bucket: str,
    key: str,
    html: str,
) -> str:
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=gzip.compress(html.encode("utf-8")),
        ContentType="text/html",
        ContentEncoding="gzip",
    )
    return f"s3://{bucket}/{key}"


def _drain_live_indexer(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    *,
    indexer: ArticleIndexer,
    live_queue_url: str,
) -> tuple[int, int]:
    applied = 0
    deleted = 0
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
        assert batch.staging_not_ready == 0
        assert batch.abandoned == 0
        assert batch.failed == 0
        applied += batch.applied
        deleted += batch.deleted
        if batch.received == 0:
            break
    return applied, deleted


def _scan_pylist(catalog: Catalog, table_name: str) -> list[dict[str, Any]]:
    return list(catalog.load_table(("silver", table_name)).scan().to_arrow().to_pylist())


def _html_page(
    *,
    canonical_url: str,
    title: str,
    body_paragraphs: tuple[str, ...],
    meta_description: str = "HTML meta description",
    published_at: datetime | None = None,
) -> str:
    jsonld = ""
    if published_at is not None:
        jsonld = (
            '<script type="application/ld+json">'
            '{"@context":"https://schema.org","@type":"NewsArticle",'
            f'"datePublished":"{published_at.isoformat()}"}}'
            "</script>"
        )
    paragraphs = "".join(f"<p>{p}</p>" for p in body_paragraphs)
    return (
        "<!doctype html><html lang='en'><head>"
        "<meta charset='utf-8'>"
        f"<title>{title}</title>"
        f'<meta name="description" content="{meta_description}">'
        f'<link rel="canonical" href="{canonical_url}">'
        f"{jsonld}"
        f"</head><body><article>{paragraphs}</article></body></html>"
    )


def test_migration_0012_collision_retention_column_and_index(
    pg_conn: psycopg.Connection[Any],
) -> None:
    assert apply_migrations(pg_conn) == []
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT version, name FROM ctl.schema_migrations WHERE version = '0012';")
        assert cur.fetchone() == ("0012", "collision_retention")

        cur.execute(
            """
            SELECT column_name, data_type
            FROM information_schema.columns
            WHERE table_schema = 'ctl'
              AND table_name = 'article_registry'
              AND column_name IN ('superseded_by', 'superseded_at')
            ORDER BY column_name;
            """
        )
        assert cur.fetchall() == [
            ("superseded_at", "timestamp with time zone"),
            ("superseded_by", "text"),
        ]

        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ctl'
              AND tablename = 'article_registry'
              AND indexname = 'idx_article_registry_superseded_at';
            """
        )
        assert cur.fetchone() == ("idx_article_registry_superseded_at",)


def test_ac1_ac3_phase2_canonical_collision_merges_tombstones_and_leaves_zero_orphans(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    live_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    h1 = datetime(2026, 11, 28, 23, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 29, 0, 0, 0, tzinfo=UTC)
    t_commit = h2 + timedelta(hours=1, minutes=10)

    url_a = "https://www.bbc.co.uk/news/articles/grid-pact-original"
    url_b = "https://www.bbc.co.uk/news/articles/grid-pact-wire-alias"
    url_b_redirect = "https://www.bbc.co.uk/news/articles/grid-pact-redirect"
    id_a = compute_article_id(url_a)
    id_b = compute_article_id(url_b)

    # Hour H1: article_a seen earlier (23:05, day 2026-11-28) with RSS summary;
    # article_b seen later (23:15, day 2026-11-28) without RSS summary.
    res_a1 = processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_a,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            feed_guid="guid-a",
            title="European offshore wind pact signed",
            summary="Original RSS summary on article_a.",
            published_at=h1 + timedelta(minutes=2),
            discovered_at=h1 + timedelta(minutes=5),
            categories=["Energy", "Europe"],
        ),
        now=h1 + timedelta(minutes=5),
    )
    res_b1 = processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            feed_guid="guid-b",
            title="Duplicate feed item title",
            summary=None,
            published_at=h1 + timedelta(minutes=10),
            discovered_at=h1 + timedelta(minutes=15),
        ),
        now=h1 + timedelta(minutes=15),
    )
    assert res_a1.status == "staged" and res_a1.article_id == id_a
    assert res_b1.status == "staged" and res_b1.article_id == id_b
    assert res_b1.staging_key is not None

    # Index both into serve.articles and commit H1 to Iceberg.
    applied_h1, deleted_h1 = _drain_live_indexer(
        pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=live_queue_url
    )
    assert (applied_h1, deleted_h1) == (2, 0)
    committer.commit_hour(pg_conn, s3_client, h1, now=h2 + timedelta(minutes=5))
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 2
    assert len(_scan_pylist(iceberg_catalog, "url_aliases")) == 2

    # Hour H2: Phase 2 fetches article_b -> HTML redirects to url_b_redirect and declares
    # <link rel="canonical"> matching article_a's URL!
    body_p1 = (
        "European energy ministers gathered in Brussels today to ratify a forty-billion-euro "
        "offshore wind and subsea interconnector treaty across twelve coastal states."
    )
    body_p2 = (
        "Grid operators confirmed converter stations and high-voltage subsea links will begin "
        "commissioning before winter 2029 across the North Sea."
    )
    bronze_b2 = _put_bronze_html(
        s3_client,
        local_settings.bronze_bucket,
        "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/b2.gz",
        _html_page(
            canonical_url=url_a,
            title="HTML headline ignored",
            meta_description="HTML meta description must not replace RSS summary.",
            published_at=datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC),
            body_paragraphs=(body_p1, body_p2),
        ),
    )

    t_p2 = h2 + timedelta(minutes=20)
    res_p2 = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=url_b,
            final_url=url_b_redirect,
            bronze_pointer=bronze_b2,
            article_id=id_b,
            fetched_at=t_p2,
            http_status=200,
        ),
        now=t_p2,
    )
    assert res_p2.status == "staged"
    assert res_p2.article_id == id_a  # Earlier first_seen_at -> article_a survived!
    assert res_p2.version == 2
    assert res_p2.snapshot is not None
    assert res_p2.snapshot.published_day == date(2026, 11, 28)
    assert res_p2.snapshot.summary == "Original RSS summary on article_a."
    assert res_p2.snapshot.summary_source == "rss"
    assert res_p2.snapshot.content_quality == 3
    assert res_p2.snapshot.canonical_url == url_a
    assert res_p2.snapshot.published_at == datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    assert res_p2.snapshot.published_at_source == "jsonld"
    assert {a.alias_hash for a in res_p2.snapshot.aliases} == {
        url_sha256(url_a),
        url_sha256(url_b),
        url_sha256(url_b_redirect),
    }

    # Verify Postgres ctl.article_registry + ctl.url_aliases (AC #3).
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, last_staged_key, superseded_by, superseded_at,
                   phase2_state, phase2_due_at
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (id_b,),
        )
        loser_row = cur.fetchone()
        assert loser_row is not None
        assert loser_row[0] == 2
        loser_tombstone_key = str(loser_row[1])
        assert loser_row[2] == id_a
        assert loser_row[3] is not None
        assert loser_row[4] == "skipped"
        assert loser_row[5] is None

        cur.execute(
            """
            SELECT version, phase2_state, superseded_by
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (id_a,),
        )
        assert cur.fetchone() == (2, "done", None)

        cur.execute("SELECT url, kind, article_id FROM ctl.url_aliases;")
        alias_rows = set(cur.fetchall())
        assert alias_rows == {
            (url_b_redirect, "redirect", id_a),
            (url_b, "raw", id_a),
            (url_a, "raw", id_a),
        }

    # Verify loser tombstone snapshot in S3 staging.
    tombstone = read_staged_snapshot(s3_client, local_settings.staging_bucket, loser_tombstone_key)
    assert isinstance(tombstone, StagedArticleDelete)
    assert tombstone.op == "delete"
    assert tombstone.article_id == id_b
    assert tombstone.published_day == date(2026, 11, 28)
    assert tombstone.superseded_by == id_a
    assert tombstone.reason == "identity_collision"

    # Index H2 snapshots -> serve.articles has ONLY article_a (v2) and ZERO rows for article_b!
    applied_h2, deleted_h2 = _drain_live_indexer(
        pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=live_queue_url
    )
    assert applied_h2 == 1
    assert deleted_h2 == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT article_id, version, content_quality FROM serve.articles;")
        assert cur.fetchall() == [(id_a, 2, 3)]

    # Stale redelivery of loser v1 MUST be skipped_stale and never resurrect article_b!
    assert res_b1.staging_key is not None
    stale_res = indexer.index_staging_key(pg_conn, s3_client, res_b1.staging_key)
    assert stale_res.status == "skipped_stale"
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM serve.articles WHERE article_id = %s;", (id_b,))
        assert cur.fetchone() == (0,)

    # Commit H2 to Iceberg -> ZERO orphan rows in silver.articles, article_bodies, url_aliases!
    h2_res = committer.commit_hour(pg_conn, s3_client, h2, now=t_commit)
    assert h2_res.articles_deleted == 1
    assert h2_res.articles_upserted == 1
    assert h2_res.tables_committed == COMMIT_TABLE_ORDER

    silver_articles = _scan_pylist(iceberg_catalog, "articles")
    assert len(silver_articles) == 1
    assert silver_articles[0]["article_id"] == id_a
    assert silver_articles[0]["version"] == 2
    assert silver_articles[0]["content_quality"] == 3
    assert silver_articles[0]["summary"] == "Original RSS summary on article_a."

    silver_bodies = _scan_pylist(iceberg_catalog, "article_bodies")
    assert len(silver_bodies) == 1
    assert silver_bodies[0]["article_id"] == id_a

    silver_aliases = _scan_pylist(iceberg_catalog, "url_aliases")
    assert {(r["url"], r["kind"], r["article_id"]) for r in silver_aliases} == {
        (url_a, "raw", id_a),
        (url_b, "raw", id_a),
        (url_b_redirect, "redirect", id_a),
    }


def test_same_hour_collision_leaves_zero_loser_rows_in_iceberg(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    h1 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)
    url_a = "https://www.bbc.co.uk/news/articles/same-hour-a"
    url_b = "https://www.bbc.co.uk/news/articles/same-hour-b"
    id_a = compute_article_id(url_a)
    id_b = compute_article_id(url_b)

    # Both Phase 1s AND Phase 2 collision land in the exact same closed hour H1!
    processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_a,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            title="Same hour survivor",
            summary="Survivor RSS summary.",
            discovered_at=h1 + timedelta(minutes=2),
        ),
        now=h1 + timedelta(minutes=2),
    )
    processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            title="Same hour loser",
            summary=None,
            discovered_at=h1 + timedelta(minutes=5),
        ),
        now=h1 + timedelta(minutes=5),
    )
    bronze_b = _put_bronze_html(
        s3_client,
        local_settings.bronze_bucket,
        "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/same-hr.gz",
        _html_page(
            canonical_url=url_a,
            title="HTML title",
            body_paragraphs=(
                "Ministers signed a cross-border grid stabilization agreement in Brussels "
                "covering offshore wind arrays and subsea HVDC interconnectors through 2035.",
                "National transmission operators published technical milestones for twelve "
                "new converter stations.",
            ),
        ),
    )
    res_p2 = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=bronze_b,
            article_id=id_b,
            fetched_at=h1 + timedelta(minutes=15),
        ),
        now=h1 + timedelta(minutes=15),
    )
    assert res_p2.article_id == id_a

    # Commit H1 -> loser's Phase 1 upsert is superseded by loser's v2 tombstone within the hour!
    commit_res = committer.commit_hour(pg_conn, s3_client, h1, now=h1 + timedelta(hours=2))
    assert commit_res.articles_deleted == 1
    assert commit_res.articles_upserted == 1

    silver_articles = _scan_pylist(iceberg_catalog, "articles")
    assert [(r["article_id"], r["version"]) for r in silver_articles] == [(id_a, 2)]

    silver_bodies = _scan_pylist(iceberg_catalog, "article_bodies")
    assert [r["article_id"] for r in silver_bodies] == [id_a]

    silver_aliases = _scan_pylist(iceberg_catalog, "url_aliases")
    assert {(r["url"], r["article_id"]) for r in silver_aliases} == {
        (url_a, id_a),
        (url_b, id_a),
    }


def test_reverse_order_collision_older_phase2_article_survives_and_merges_loser_fields(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    live_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    h1 = datetime(2026, 11, 28, 23, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 29, 0, 0, 0, tzinfo=UTC)
    url_a = "https://www.bbc.co.uk/news/articles/reverse-newer-a"
    url_b = "https://www.bbc.co.uk/news/articles/reverse-older-b"
    id_a = compute_article_id(url_a)
    id_b = compute_article_id(url_b)

    # article_b was discovered EARLIER (23:05, day 2026-11-28) without RSS summary.
    # article_a was discovered LATER (23:20, day 2026-11-28) WITH an RSS summary + feed_guid.
    processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            title="Older article_b headline",
            summary=None,
            discovered_at=h1 + timedelta(minutes=5),
        ),
        now=h1 + timedelta(minutes=5),
    )
    processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_a,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            feed_guid="guid-from-newer-a",
            title="Newer article_a headline",
            summary="Important RSS summary from article_a must survive merge.",
            categories=["Economy", "Europe"],
            discovered_at=h1 + timedelta(minutes=20),
        ),
        now=h1 + timedelta(minutes=20),
    )
    _drain_live_indexer(
        pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=live_queue_url
    )
    committer.commit_hour(pg_conn, s3_client, h1, now=h2 + timedelta(minutes=5))

    # In H2, Phase 2 fetches article_b (OLDER) -> rel=canonical matches article_a's URL!
    # Therefore article_b SURVIVES and article_a is TOMBSTONED!
    bronze_b = _put_bronze_html(
        s3_client,
        local_settings.bronze_bucket,
        "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/rev-b.gz",
        _html_page(
            canonical_url=url_a,
            title="HTML title ignored",
            meta_description="Meta description must not overwrite article_a RSS summary.",
            body_paragraphs=(
                "Central bank officials announced coordinated liquidity facilities for European "
                "grid operators funding long-horizon offshore wind transmission corridors.",
                "Bond markets rallied following the joint fiscal announcement in Brussels.",
            ),
        ),
    )
    res_p2 = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=bronze_b,
            article_id=id_b,
            fetched_at=h2 + timedelta(minutes=10),
        ),
        now=h2 + timedelta(minutes=10),
    )
    assert res_p2.status == "staged"
    assert res_p2.article_id == id_b  # Older article_b wins!
    assert res_p2.snapshot is not None
    assert res_p2.snapshot.summary == "Important RSS summary from article_a must survive merge."
    assert res_p2.snapshot.summary_source == "rss"
    assert res_p2.snapshot.feed_guid == "guid-from-newer-a"
    assert res_p2.snapshot.categories == ["Economy", "Europe"]
    assert res_p2.snapshot.content_quality == 3

    _drain_live_indexer(
        pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=live_queue_url
    )
    committer.commit_hour(pg_conn, s3_client, h2, now=h2 + timedelta(hours=2))

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT article_id, summary, summary_source FROM serve.articles;")
        assert cur.fetchall() == [
            (id_b, "Important RSS summary from article_a must survive merge.", "rss")
        ]
        cur.execute(
            "SELECT superseded_by FROM ctl.article_registry WHERE article_id = %s;", (id_a,)
        )
        assert cur.fetchone() == (id_b,)
        cur.execute("SELECT DISTINCT article_id FROM ctl.url_aliases;")
        assert cur.fetchall() == [(id_b,)]

    assert [r["article_id"] for r in _scan_pylist(iceberg_catalog, "articles")] == [id_b]
    assert [r["article_id"] for r in _scan_pylist(iceberg_catalog, "article_bodies")] == [id_b]
    assert {(r["url"], r["article_id"]) for r in _scan_pylist(iceberg_catalog, "url_aliases")} == {
        (url_a, id_b),
        (url_b, id_b),
    }


def test_ac4_late_messages_targeting_loser_redirect_to_survivor(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    live_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )

    t0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    url_a = "https://www.bbc.co.uk/news/articles/late-survivor-a"
    url_b = "https://www.bbc.co.uk/news/articles/late-loser-b"
    id_a = compute_article_id(url_a)
    id_b = compute_article_id(url_b)

    # Phase 1 for A (earlier) and B (later), then collide B -> A via rel=canonical (body_too_short
    # so A is still at content_quality=2 before the late full Phase 2 message arrives!).
    processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_a,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            title="Survivor initial headline",
            summary="Survivor RSS summary.",
            discovered_at=t0,
        ),
        now=t0,
    )
    processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            title="Loser initial headline",
            summary=None,
            discovered_at=t0 + timedelta(minutes=5),
        ),
        now=t0 + timedelta(minutes=5),
    )

    short_bronze = _put_bronze_html(
        s3_client,
        local_settings.bronze_bucket,
        "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/late-short.gz",
        _html_page(
            canonical_url=url_a,
            title="Short stub",
            body_paragraphs=("Short stub.",),
        ),
    )
    short_res = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=short_bronze,
            article_id=id_b,
        ),
        now=t0 + timedelta(minutes=10),
    )
    assert short_res.status == "filtered"
    assert short_res.reason == FilteredReason.BODY_TOO_SHORT
    assert short_res.article_id == id_a

    # 1. Late Phase 2 message explicitly carrying loser article_id=id_b + full body!
    full_bronze = _put_bronze_html(
        s3_client,
        local_settings.bronze_bucket,
        "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/late-full.gz",
        _html_page(
            canonical_url=url_a,
            title="Full HTML update",
            body_paragraphs=(
                "Late Phase 2 enrichment arriving with the loser article_id must redirect cleanly "
                "to the canonical survivor and enrich it to content quality three.",
                "European grid operators confirmed the updated technical timeline in Brussels.",
            ),
        ),
    )
    late_p2 = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=full_bronze,
            article_id=id_b,
            fetched_at=t0 + timedelta(minutes=20),
        ),
        now=t0 + timedelta(minutes=20),
    )
    assert late_p2.status == "staged"
    assert late_p2.article_id == id_a
    assert late_p2.version == 3
    assert late_p2.snapshot is not None
    assert late_p2.snapshot.content_quality == 3

    # 2. Late Phase 1 message targeting loser URL with updated timestamp -> updates survivor!
    late_p1 = processor.process_feed_item(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="feed_item",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=FEED_BRONZE,
            feed_url=BBC_FEED_URL,
            title="Survivor initial headline",
            summary="Survivor RSS summary.",
            updated_at=t0 + timedelta(minutes=25),
            discovered_at=t0 + timedelta(minutes=25),
        ),
        now=t0 + timedelta(minutes=25),
    )
    assert late_p1.status == "staged"
    assert late_p1.article_id == id_a
    assert late_p1.version == 4
    assert late_p1.snapshot is not None
    assert late_p1.snapshot.content_quality == 3

    _drain_live_indexer(
        pg_conn, s3_client, sqs_client, indexer=indexer, live_queue_url=live_queue_url
    )
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT article_id, version, content_quality FROM serve.articles;")
        assert cur.fetchall() == [(id_a, 4, 3)]
        cur.execute(
            "SELECT version, superseded_by FROM ctl.article_registry WHERE article_id = %s;",
            (id_b,),
        )
        assert cur.fetchone() == (2, id_a)


def test_ac5_90_day_loser_registry_retention_and_purge(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    assert LOSER_REGISTRY_RETENTION_DAYS == 90
    processor = Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )

    t0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    url_a = "https://www.bbc.co.uk/news/articles/ret-survivor"
    url_b = "https://www.bbc.co.uk/news/articles/ret-loser"
    url_c = "https://www.bbc.co.uk/news/articles/ret-recent-loser"
    id_a = compute_article_id(url_a)
    id_b = compute_article_id(url_b)
    id_c = compute_article_id(url_c)

    resolve_or_create_article_identity(pg_conn, url_a, source_id="bbc-news", first_seen_at=t0)
    resolve_or_create_article_identity(
        pg_conn, url_b, source_id="bbc-news", first_seen_at=t0 + timedelta(minutes=5)
    )
    resolve_or_create_article_identity(
        pg_conn, url_c, source_id="bbc-news", first_seen_at=t0 + timedelta(days=5)
    )

    t_merge_b = t0 + timedelta(minutes=10)
    t_merge_c = t0 + timedelta(days=5, minutes=10)
    merge_colliding_articles(pg_conn, id_a, id_b, now=t_merge_b)
    merge_colliding_articles(pg_conn, id_a, id_c, now=t_merge_c)

    # Day 89 for id_b: MUST be kept and still redirect late messages to id_a!
    purged_89 = purge_expired_superseded_registry_rows(
        pg_conn,
        now=t_merge_b + timedelta(days=89),
    )
    assert purged_89 == 0
    assert resolve_live_article_id(pg_conn, id_b) == id_a

    # Late message at day 89 still redirects via id_b -> id_a.
    late_bronze = _put_bronze_html(
        s3_client,
        local_settings.bronze_bucket,
        "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/ret-late.gz",
        _html_page(
            canonical_url=url_a,
            title="Day 89 late enrichment",
            body_paragraphs=(
                "At day eighty-nine the superseded loser row is still retained in Postgres so "
                "late messages targeting the loser ID redirect cleanly to the live survivor.",
                "Additional context paragraph ensuring body length exceeds two hundred characters.",
            ),
        ),
    )
    late_res = processor.process_article_page(
        pg_conn,
        s3_client,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=url_b,
            bronze_pointer=late_bronze,
            article_id=id_b,
        ),
        now=t_merge_b + timedelta(days=89),
    )
    assert late_res.status == "staged"
    assert late_res.article_id == id_a

    # Day 90 for id_b (while id_c is only at day 85): ONLY id_b is purged!
    purged_90 = purge_expired_superseded_registry_rows(
        pg_conn,
        now=t_merge_b + timedelta(days=90),
    )
    assert purged_90 == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT article_id FROM ctl.article_registry ORDER BY article_id;")
        remaining = {row[0] for row in cur.fetchall()}
        assert remaining == {id_a, id_c}


def test_postgres_tie_break_transitive_chain_and_inflight_guard(
    pg_conn: psycopg.Connection[Any],
) -> None:
    same_ts = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    url_1 = "https://www.bbc.co.uk/news/articles/tie-break-1"
    url_2 = "https://www.bbc.co.uk/news/articles/tie-break-2"
    id_1 = compute_article_id(url_1)
    id_2 = compute_article_id(url_2)
    smaller_id, larger_id = sorted([id_1, id_2])

    resolve_or_create_article_identity(pg_conn, url_1, source_id="bbc-news", first_seen_at=same_ts)
    resolve_or_create_article_identity(pg_conn, url_2, source_id="bbc-news", first_seen_at=same_ts)

    # Inflight staging intent on either article raises StagingInProgressError cleanly.
    intent = allocate_staging_intent(
        pg_conn,
        article_id=larger_id,
        path="live",
        staged_at=same_ts,
    )
    with pytest.raises(StagingInProgressError) as exc_info:
        merge_colliding_articles(pg_conn, smaller_id, larger_id, now=same_ts)
    assert exc_info.value.article_id == larger_id
    assert exc_info.value.inflight_staging_key == intent.staging_key

    # Clear inflight_staging_key and merge -> smaller_id MUST win tie-break!
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "UPDATE ctl.article_registry SET inflight_staging_key = NULL WHERE article_id = %s;",
            (larger_id,),
        )

    resolution = merge_colliding_articles(pg_conn, larger_id, smaller_id, now=same_ts)
    assert resolution.survivor_id == smaller_id
    assert resolution.loser_id == larger_id
    assert resolve_live_article_id(pg_conn, larger_id) == smaller_id

    # Cycle guard on corrupted superseded_by chain raises RuntimeError.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "UPDATE ctl.article_registry SET superseded_by = %s WHERE article_id = %s;",
            (larger_id, smaller_id),
        )
    with pytest.raises(RuntimeError, match="Cycle detected"):
        resolve_live_article_id(pg_conn, larger_id)
