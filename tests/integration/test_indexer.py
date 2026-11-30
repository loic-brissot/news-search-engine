"""Integration tests for indexer projecting written snapshots into `serve.articles` (TASK-10)."""

from __future__ import annotations

import json
import math
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psycopg
import pytest

from nse.config import Settings
from nse.contracts import (
    EMBEDDING_DIM,
    IngestPath,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.db.migrate import apply_migrations
from nse.db.partitions import ensure_upcoming_partitions, partition_name_for_day
from nse.seeds import SeedConfig, load_seed_config
from nse.staging import (
    abandon_staging_intent,
    allocate_staging_intent,
    confirm_staging_intent,
    put_staged_snapshot,
    stage_snapshot,
)
from nse.urls import ArticleIdentity, resolve_or_create_article_identity
from nse.workers.indexer import (
    ArticleIndexer,
    format_halfvec_literal,
    index_sqs_once,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

REPO_ROOT = Path(__file__).resolve().parents[2]
SERVE_ARTICLES_SCHEMA_PATH = REPO_ROOT / "schemas" / "postgres" / "serve_articles.json"


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _unit_vector(hot_index: int, *, weight: float = 1.0) -> list[float]:
    vec = [0.0] * EMBEDDING_DIM
    vec[hot_index] = weight
    norm = math.sqrt(sum(v * v for v in vec))
    return [v / norm for v in vec]


def _make_upsert(
    identity: ArticleIdentity,
    *,
    version: int,
    staged_at: datetime,
    ingest_path: IngestPath = "live",
    source_id: str = "bbc-news",
    lang: str = "en",
    title: str = "Global energy summit opens",
    summary: str | None = "Ministers meet to discuss grid capacity.",
    body_text: str | None = None,
    content_hash: str | None = None,
    content_quality: int = 2,
    embedding: list[float] | None = None,
    categories: list[str] | None = None,
) -> StagedArticleUpsert:
    return StagedArticleUpsert(
        article_id=identity.article_id,
        version=version,
        published_day=identity.published_day,
        ingest_path=ingest_path,
        source_id=source_id,
        raw_url=identity.normalized_url,
        url_host="www.bbc.co.uk",
        categories=categories if categories is not None else ["World"],
        lang=lang,
        lang_confidence=0.98,
        lang_source="detected",
        title=title,
        summary=summary,
        summary_source="rss" if summary is not None else "none",
        published_at=identity.first_seen_at,
        published_at_source="feed",
        first_seen_at=identity.first_seen_at,
        staged_at=staged_at,
        content_quality=content_quality,  # type: ignore[arg-type]
        content_hash=content_hash,
        body_text=body_text,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=www.bbc.co.uk/dt=2026-11-29/1.gz",
        embedding_model="multilingual-e5-small@rev1",
        embedding_input="title_body" if body_text else "title_summary",
        embedding=embedding if embedding is not None else _unit_vector(0),
        aliases=[
            UrlAliasInput(
                url=identity.normalized_url,
                alias_hash=identity.alias_hash,
                kind="raw",
            )
        ],
        pipeline_version="0.1.0",
    )


def _normalize_pg_type(pg_type: str) -> str:
    aliases = {
        "timestamp with time zone": "timestamptz",
        "text[]": "text[]",
        "integer": "integer",
        "bigint": "bigint",
        "boolean": "boolean",
        "date": "date",
        "text": "text",
        "double precision": "double precision",
        "tsvector": "tsvector",
        "halfvec(384)": "halfvec(384)",
    }
    return aliases.get(pg_type, pg_type)


def test_serve_articles_schema_matches_contract_and_indexes(
    pg_conn: psycopg.Connection[Any],
) -> None:
    assert apply_migrations(pg_conn) == []
    contract = json.loads(SERVE_ARTICLES_SCHEMA_PATH.read_text(encoding="utf-8"))

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        # 1. Migration 0005 recorded.
        cur.execute("SELECT version, name FROM ctl.schema_migrations WHERE version = '0005';")
        assert cur.fetchone() == ("0005", "serve_articles")

        # 2. Verify every column name, nullability, and exact formatted Postgres type.
        cur.execute(
            """
            SELECT
                c.column_name,
                c.is_nullable = 'YES' AS nullable,
                format_type(a.atttypid, a.atttypmod) AS formatted_type
            FROM information_schema.columns AS c
            JOIN pg_namespace AS n ON n.nspname = c.table_schema
            JOIN pg_class AS cls ON cls.relnamespace = n.oid AND cls.relname = c.table_name
            JOIN pg_attribute AS a
              ON a.attrelid = cls.oid
             AND a.attname = c.column_name
             AND a.attnum > 0
             AND NOT a.attisdropped
            WHERE c.table_schema = %s
              AND c.table_name = %s
            ORDER BY c.ordinal_position;
            """,
            (contract["schema"], contract["table"]),
        )
        actual_columns = [
            {
                "name": str(row[0]),
                "nullable": bool(row[1]),
                "pg_type": _normalize_pg_type(str(row[2])),
            }
            for row in cur.fetchall()
        ]
        assert actual_columns == contract["columns"]

        # 3. Verify primary key matches (article_id, published_day).
        cur.execute(
            """
            SELECT a.attname
            FROM pg_index AS i
            JOIN pg_class AS cls ON cls.oid = i.indrelid
            JOIN pg_namespace AS n ON n.oid = cls.relnamespace
            JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
            JOIN pg_attribute AS a ON a.attrelid = cls.oid AND a.attnum = k.attnum
            WHERE n.nspname = 'serve'
              AND cls.relname = 'articles'
              AND i.indisprimary
            ORDER BY k.ord;
            """
        )
        assert [str(row[0]) for row in cur.fetchall()] == contract["primary_key"]

        # 4. Verify RANGE partitioning on published_day.
        cur.execute(
            """
            SELECT pt.partstrat, a.attname
            FROM pg_partitioned_table AS pt
            JOIN pg_class AS cls ON cls.oid = pt.partrelid
            JOIN pg_namespace AS n ON n.oid = cls.relnamespace
            JOIN pg_attribute AS a
              ON a.attrelid = cls.oid
             AND a.attnum = pt.partattrs[0]
            WHERE n.nspname = 'serve'
              AND cls.relname = 'articles';
            """
        )
        assert cur.fetchone() == ("r", contract["partition_by"]["column"])

        # 5. Verify GIN (search_tsv), HNSW (halfvec_cosine_ops), and supporting B-tree indexes.
        cur.execute(
            """
            SELECT indexname, indexdef
            FROM pg_indexes
            WHERE schemaname = 'serve'
              AND tablename = 'articles';
            """
        )
        indexes = {str(name): str(defn) for name, defn in cur.fetchall()}
        assert "idx_serve_articles_search_tsv" in indexes
        assert "USING gin (search_tsv)" in indexes["idx_serve_articles_search_tsv"]
        assert "idx_serve_articles_embedding_hnsw" in indexes
        assert (
            "USING hnsw (embedding halfvec_cosine_ops)"
            in indexes["idx_serve_articles_embedding_hnsw"]
        )
        assert "idx_serve_articles_lang_published_at" in indexes
        assert "idx_serve_articles_source_published_at" in indexes
        assert "idx_serve_articles_published_at" in indexes

        # 6. Verify ops.indexed_log and its index exist.
        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ops'
              AND tablename = 'indexed_log'
              AND indexname = 'idx_indexed_log_article_id_version';
            """
        )
        assert cur.fetchone() == ("idx_indexed_log_article_id_version",)

        # 7. Verify unaccented text search configurations exist for en, fr, de.
        cur.execute(
            """
            SELECT c.cfgname
            FROM pg_ts_config AS c
            JOIN pg_namespace AS n ON n.oid = c.cfgnamespace
            WHERE n.nspname = 'public'
              AND c.cfgname IN ('english_unaccent', 'french_unaccent', 'german_unaccent')
            ORDER BY c.cfgname;
            """
        )
        assert [str(row[0]) for row in cur.fetchall()] == [
            "english_unaccent",
            "french_unaccent",
            "german_unaccent",
        ]


def test_written_s3_event_upserts_serve_articles_and_logs_applied(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/indexer-happy-1",
        source_id="bbc-news",
        first_seen_at=t1,
    )
    staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            identity,
            version=v,
            staged_at=t1,
            title="Renewable power hits record high",
            summary="Wind and solar lead European generation.",
            content_hash="hash-wire-copy-1",
            categories=["Energy", "Europe"],
        ),
    )

    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )

    # Spy on S3 get_object to assert no open Postgres transaction during S3 I/O.
    tx_statuses: list[psycopg.pq.TransactionStatus] = []

    class SpyS3:
        def get_object(self, *, Bucket: str, Key: str) -> Any:
            tx_statuses.append(pg_conn.info.transaction_status)
            return s3_client.get_object(Bucket=Bucket, Key=Key)

    batch = index_sqs_once(
        pg_conn,
        SpyS3(),
        sqs_client,
        indexer=indexer,
        live_queue_url=live_url,
    )
    assert tx_statuses == [psycopg.pq.TransactionStatus.IDLE]
    assert batch.queue_name == "live"
    assert batch.received == 1
    assert batch.applied == 1
    assert batch.failed == 0
    assert batch.results[0].status == "applied"
    assert batch.results[0].staging_key == staged.staging_key
    assert batch.results[0].article_id == identity.article_id
    assert batch.results[0].version == 1

    # SQS message was deleted.
    leftover = sqs_client.receive_message(
        QueueUrl=live_url, MaxNumberOfMessages=10, WaitTimeSeconds=0
    )
    assert leftover.get("Messages", []) == []

    # Verify serve.articles row and ops.indexed_log entry.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                article_id, published_day, version, title, summary,
                lang, categories, duplicate_group_id, indexed_at IS NOT NULL
            FROM serve.articles
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        assert cur.fetchone() == (
            identity.article_id,
            date(2026, 11, 29),
            1,
            "Renewable power hits record high",
            "Wind and solar lead European generation.",
            "en",
            ["Energy", "Europe"],
            "hash-wire-copy-1",
            True,
        )

        cur.execute(
            """
            SELECT staging_key, article_id, version, decision
            FROM ops.indexed_log
            WHERE staging_key = %s;
            """,
            (staged.staging_key,),
        )
        assert cur.fetchone() == (staged.staging_key, identity.article_id, 1, "applied")


def test_intended_key_returns_staging_not_ready_and_redelivery_after_tx2_succeeds(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/intended-not-ready",
        source_id="bbc-news",
        first_seen_at=t1,
    )

    # Tx1 + S3 PUT, deliberately stopping BEFORE Tx2 (confirm_staging_intent).
    intent = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
    )
    snapshot = _make_upsert(identity, version=intent.version, staged_at=t1, title="Pending Tx2")
    put_staged_snapshot(
        s3_client,
        bucket=local_settings.staging_bucket,
        staging_key=intent.staging_key,
        snapshot=snapshot,
    )

    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )

    # Use a short 1-second visibility timeout so the exact same SQS message redelivers cleanly.
    sqs_client.set_queue_attributes(QueueUrl=live_url, Attributes={"VisibilityTimeout": "1"})
    try:
        # First delivery while still `intended`: must NOT index, log, or delete the SQS message!
        first_batch = index_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=live_url,
        )
        assert first_batch.received == 1
        assert first_batch.staging_not_ready == 1
        assert first_batch.applied == 0
        assert first_batch.results[0].status == "staging_not_ready"
        assert first_batch.results[0].article_id == identity.article_id
        assert first_batch.results[0].version == 1

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM serve.articles;")
            assert cur.fetchone() == (0,)
            cur.execute("SELECT count(*) FROM ops.indexed_log;")
            assert cur.fetchone() == (0,)

        # Message is still in flight on SQS (not deleted!).
        attrs = sqs_client.get_queue_attributes(
            QueueUrl=live_url,
            AttributeNames=["ApproximateNumberOfMessagesNotVisible"],
        )["Attributes"]
        assert int(attrs["ApproximateNumberOfMessagesNotVisible"]) == 1

        # Also verify an unknown key (not in ops.staged_log) returns staging_not_ready cleanly.
        unknown_res = indexer.index_staging_key(
            pg_conn,
            s3_client,
            "staging/v1/path=live/dt=2026-11-29/hour=15/missing-1.json.gz",
        )
        assert unknown_res.status == "staging_not_ready"
        assert unknown_res.article_id is None
        assert unknown_res.version is None

        # Now Tx2 confirms the intent as `written`.
        assert confirm_staging_intent(
            pg_conn,
            staging_key=intent.staging_key,
            article_id=identity.article_id,
        )

        # Wait for the original SQS message's visibility timeout to expire and redeliver naturally.
        time.sleep(1.1)

        second_batch = index_sqs_once(
            pg_conn,
            s3_client,
            sqs_client,
            indexer=indexer,
            live_queue_url=live_url,
        )
        assert second_batch.received == 1
        assert second_batch.applied == 1
        assert second_batch.staging_not_ready == 0

        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                "SELECT version, title FROM serve.articles WHERE article_id = %s;",
                (identity.article_id,),
            )
            assert cur.fetchone() == (1, "Pending Tx2")
            cur.execute(
                "SELECT decision FROM ops.indexed_log WHERE staging_key = %s;",
                (intent.staging_key,),
            )
            assert cur.fetchone() == ("applied",)
    finally:
        sqs_client.set_queue_attributes(QueueUrl=live_url, Attributes={"VisibilityTimeout": "30"})


def test_abandoned_intent_is_discarded_without_touching_serve_or_indexed_log(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 15, 30, 0, tzinfo=UTC)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/abandoned-intent",
        source_id="bbc-news",
        first_seen_at=t1,
    )
    intent = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
    )
    assert abandon_staging_intent(
        pg_conn,
        staging_key=intent.staging_key,
        article_id=identity.article_id,
    )

    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)
    result = indexer.index_staging_key(pg_conn, s3_client, intent.staging_key)
    assert result.status == "abandoned"
    assert result.article_id == identity.article_id
    assert result.version == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM serve.articles;")
        assert cur.fetchone() == (0,)
        cur.execute("SELECT count(*) FROM ops.indexed_log;")
        assert cur.fetchone() == (0,)


def test_stale_version_is_skipped_and_does_not_overwrite_newer_row(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=5)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/stale-version-check",
        source_id="bbc-news",
        first_seen_at=t1,
    )

    r1 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            identity,
            version=v,
            staged_at=t1,
            title="Old v1 title",
            summary="Old v1 summary",
        ),
    )
    r2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t2,
        build_snapshot=lambda v: _make_upsert(
            identity,
            version=v,
            staged_at=t2,
            title="Newer v2 title",
            summary="Newer v2 summary",
            content_quality=3,
        ),
    )

    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)

    # Apply v2 first (out-of-order delivery).
    res_v2 = indexer.index_staging_key(pg_conn, s3_client, r2.staging_key)
    assert res_v2.status == "applied"
    assert res_v2.version == 2

    # Late v1 arrives -> MUST be skipped_stale without overwriting v2.
    res_v1 = indexer.index_staging_key(pg_conn, s3_client, r1.staging_key)
    assert res_v1.status == "skipped_stale"
    assert res_v1.version == 1

    # Duplicate delivery of equal version v2 -> ALSO skipped_stale.
    res_v2_again = indexer.index_staging_key(pg_conn, s3_client, r2.staging_key)
    assert res_v2_again.status == "skipped_stale"
    assert res_v2_again.version == 2

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, title, summary, content_quality
            FROM serve.articles
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        assert cur.fetchone() == (2, "Newer v2 title", "Newer v2 summary", 3)

        cur.execute(
            """
            SELECT staging_key, version, decision
            FROM ops.indexed_log
            WHERE article_id = %s
            ORDER BY version ASC;
            """,
            (identity.article_id,),
        )
        assert cur.fetchall() == [
            (r1.staging_key, 1, "skipped_stale"),
            (r2.staging_key, 2, "applied"),
        ]


def test_tombstone_deletes_row_and_blocks_stale_resurrection(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 17, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=2)
    t3 = t1 + timedelta(minutes=4)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/tombstone-target",
        source_id="bbc-news",
        first_seen_at=t1,
    )

    r1 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(identity, version=v, staged_at=t1, title="Live v1"),
    )
    r2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t2,
        build_snapshot=lambda v: _make_upsert(
            identity, version=v, staged_at=t2, title="Late v2 before delete"
        ),
    )
    r3 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t3,
        build_snapshot=lambda v: StagedArticleDelete(
            article_id=identity.article_id,
            version=v,
            published_day=identity.published_day,
            staged_at=t3,
            reason="takedown",
            pipeline_version="0.1.0",
        ),
    )

    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)

    # Index v1 -> row is present.
    assert indexer.index_staging_key(pg_conn, s3_client, r1.staging_key).status == "applied"
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM serve.articles WHERE article_id = %s;", (identity.article_id,)
        )
        assert cur.fetchone() == (1,)

    # Index v3 tombstone -> row is removed!
    res_del = indexer.index_staging_key(pg_conn, s3_client, r3.staging_key)
    assert res_del.status == "deleted"
    assert res_del.version == 3

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM serve.articles WHERE article_id = %s;", (identity.article_id,)
        )
        assert cur.fetchone() == (0,)

    # Late v2 upsert arrives AFTER v3 tombstone -> MUST be skipped_stale and NOT resurrect!
    res_late = indexer.index_staging_key(pg_conn, s3_client, r2.staging_key)
    assert res_late.status == "skipped_stale"
    assert res_late.version == 2

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM serve.articles WHERE article_id = %s;", (identity.article_id,)
        )
        assert cur.fetchone() == (0,)
        cur.execute(
            """
            SELECT version, decision
            FROM ops.indexed_log
            WHERE article_id = %s
            ORDER BY version ASC;
            """,
            (identity.article_id,),
        )
        assert cur.fetchall() == [
            (1, "applied"),
            (2, "skipped_stale"),
            (3, "deleted"),
        ]


def test_per_language_tsvector_with_unaccent_and_body_indexing(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 18, 0, 0, tzinfo=UTC)
    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)

    # French article with accented title, summary, and body_text.
    fr_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.lemonde.fr/economie/article/2026/11/29/economie-ete",
        source_id="le-monde",
        first_seen_at=t1,
    )
    fr_staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=fr_id.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            fr_id,
            version=v,
            staged_at=t1,
            source_id="le-monde",
            lang="fr",
            title="Économie européenne à l'été",
            summary="Réformes énergétiques annoncées à Paris.",
            body_text="Développement durable dans les régions françaises cet automne.",
            content_quality=3,
        ),
    )

    # English article with accents and stemmed words.
    en_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/cafe-reforms",
        source_id="bbc-news",
        first_seen_at=t1,
    )
    en_staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=en_id.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            en_id,
            version=v,
            staged_at=t1,
            source_id="bbc-news",
            lang="en",
            title="Café résumé reforms in London",
            summary="Ministers debating employment policies.",
        ),
    )

    # German article with umlauts.
    de_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.spiegel.de/wirtschaft/boerse-muenchen",
        source_id="der-spiegel",
        first_seen_at=t1,
    )
    de_staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=de_id.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            de_id,
            version=v,
            staged_at=t1,
            source_id="der-spiegel",
            lang="de",
            title="Überraschung für Münchener Börse",
            summary="Ökonomen prüfen neue Finanzmärkte.",
        ),
    )

    assert indexer.index_staging_key(pg_conn, s3_client, fr_staged.staging_key).status == "applied"
    assert indexer.index_staging_key(pg_conn, s3_client, en_staged.staging_key).status == "applied"
    assert indexer.index_staging_key(pg_conn, s3_client, de_staged.staging_key).status == "applied"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        # Unaccented French query matches accented French title.
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE lang = 'fr'
              AND search_tsv @@ websearch_to_tsquery('french_unaccent', 'economie europeenne ete');
            """
        )
        assert cur.fetchall() == [(fr_id.article_id,)]

        # Body text was indexed into search_tsv (weight C) even though body_text is not stored.
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE lang = 'fr'
              AND search_tsv @@ websearch_to_tsquery('french_unaccent', 'developpement regions');
            """
        )
        assert cur.fetchall() == [(fr_id.article_id,)]

        # Unaccented English query matches accented + stemmed words.
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE lang = 'en'
              AND search_tsv @@ websearch_to_tsquery(
                  'english_unaccent',
                  'cafe resume reform debate'
              );
            """
        )
        assert cur.fetchall() == [(en_id.article_id,)]

        # Unaccented German query matches umlaut words.
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE lang = 'de'
              AND search_tsv @@ websearch_to_tsquery(
                  'german_unaccent',
                  'uberraschung munchener borse'
              );
            """
        )
        assert cur.fetchall() == [(de_id.article_id,)]


def test_halfvec_cosine_similarity_ranking(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 19, 0, 0, tzinfo=UTC)
    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)

    near_vec = _unit_vector(0)
    far_vec = _unit_vector(1)

    near_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/vec-near",
        source_id="bbc-news",
        first_seen_at=t1,
    )
    far_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/vec-far",
        source_id="bbc-news",
        first_seen_at=t1,
    )

    r_near = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=near_id.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            near_id, version=v, staged_at=t1, title="Near article", embedding=near_vec
        ),
    )
    r_far = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=far_id.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            far_id, version=v, staged_at=t1, title="Far article", embedding=far_vec
        ),
    )

    assert indexer.index_staging_key(pg_conn, s3_client, r_near.staging_key).status == "applied"
    assert indexer.index_staging_key(pg_conn, s3_client, r_far.staging_key).status == "applied"

    query_vec = [0.0] * EMBEDDING_DIM
    query_vec[0] = 0.95
    query_vec[1] = 0.05
    query_literal = format_halfvec_literal(query_vec)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT article_id, embedding <=> %s::halfvec(384) AS distance
            FROM serve.articles
            ORDER BY embedding <=> %s::halfvec(384) ASC;
            """,
            (query_literal, query_literal),
        )
        rows = cur.fetchall()

    assert len(rows) == 2
    assert rows[0][0] == near_id.article_id
    assert rows[1][0] == far_id.article_id
    assert float(rows[0][1]) < float(rows[1][1])


def test_weekly_partitions_created_on_demand_and_ahead_of_time(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    # Ahead-of-time partition provisioning.
    ensured = ensure_upcoming_partitions(
        pg_conn,
        reference_day=date(2026, 11, 25),
        weeks_back=1,
        weeks_ahead=2,
    )
    assert ensured == [
        "articles_w2026_11_16",
        "articles_w2026_11_23",
        "articles_w2026_11_30",
        "articles_w2026_12_07",
    ]
    # Re-running is idempotent.
    assert (
        ensure_upcoming_partitions(
            pg_conn,
            reference_day=date(2026, 11, 25),
            weeks_back=1,
            weeks_ahead=2,
        )
        == ensured
    )

    # On-demand partition creation for two articles 10 days apart outside the pre-created range.
    t_week_a = datetime(2026, 10, 14, 10, 0, 0, tzinfo=UTC)  # Monday 2026-10-12
    t_week_b = datetime(2026, 10, 24, 10, 0, 0, tzinfo=UTC)  # Monday 2026-10-19 (10 days later)

    id_a = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/week-a",
        source_id="bbc-news",
        first_seen_at=t_week_a,
    )
    id_b = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/week-b",
        source_id="bbc-news",
        first_seen_at=t_week_b,
    )

    r_a = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_a.article_id,
        path="live",
        staged_at=t_week_a,
        build_snapshot=lambda v: _make_upsert(id_a, version=v, staged_at=t_week_a, title="Week A"),
    )
    r_b = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_b.article_id,
        path="live",
        staged_at=t_week_b,
        build_snapshot=lambda v: _make_upsert(id_b, version=v, staged_at=t_week_b, title="Week B"),
    )

    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)
    assert indexer.index_staging_key(pg_conn, s3_client, r_a.staging_key).status == "applied"
    assert indexer.index_staging_key(pg_conn, s3_client, r_b.staging_key).status == "applied"

    expected_part_a = partition_name_for_day(t_week_a.date())
    expected_part_b = partition_name_for_day(t_week_b.date())
    assert expected_part_a == "articles_w2026_10_12"
    assert expected_part_b == "articles_w2026_10_19"
    assert expected_part_a != expected_part_b

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT article_id, tableoid::regclass::text
            FROM serve.articles
            WHERE article_id = ANY(%s);
            """,
            ([id_a.article_id, id_b.article_id],),
        )
        placements = dict(cur.fetchall())
        assert placements[id_a.article_id] == f"serve.{expected_part_a}"
        assert placements[id_b.article_id] == f"serve.{expected_part_b}"

        # Verify child partition inherited GIN and HNSW indexes automatically.
        cur.execute(
            """
            SELECT indexdef
            FROM pg_indexes
            WHERE schemaname = 'serve'
              AND tablename = %s;
            """,
            (expected_part_a,),
        )
        child_index_defs = [str(row[0]) for row in cur.fetchall()]
        assert any("USING gin (search_tsv)" in d for d in child_index_defs)
        assert any("USING hnsw (embedding halfvec_cosine_ops)" in d for d in child_index_defs)


def test_redelivered_sqs_messages_are_idempotent_and_live_drains_before_backfill(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    t1 = datetime(2026, 11, 29, 20, 0, 0, tzinfo=UTC)
    live_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/idempotent-live",
        source_id="bbc-news",
        first_seen_at=t1,
    )
    bf_id = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/idempotent-backfill",
        source_id="bbc-news",
        first_seen_at=t1,
    )

    live_staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=live_id.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            live_id, version=v, staged_at=t1, ingest_path="live", title="Live priority"
        ),
    )
    bf_staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=bf_id.article_id,
        path="backfill",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(
            bf_id, version=v, staged_at=t1, ingest_path="backfill", title="Backfill secondary"
        ),
    )

    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    bf_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_backfill)["QueueUrl"]
    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)

    # First pass drains live queue first.
    b1 = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=live_url,
        backfill_queue_url=bf_url,
    )
    assert b1.queue_name == "live"
    assert b1.applied == 1
    assert b1.results[0].staging_key == live_staged.staging_key

    # Second pass drains backfill queue once live is empty.
    b2 = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=live_url,
        backfill_queue_url=bf_url,
    )
    assert b2.queue_name == "backfill"
    assert b2.applied == 1
    assert b2.results[0].staging_key == bf_staged.staging_key

    # Redeliver the exact same live S3 event notification twice -> idempotent!
    duplicate_event = json.dumps(
        {
            "Records": [
                {
                    "eventName": "ObjectCreated:Put",
                    "s3": {
                        "bucket": {"name": local_settings.staging_bucket},
                        "object": {"key": live_staged.staging_key},
                    },
                }
            ]
        }
    )
    sqs_client.send_message(QueueUrl=live_url, MessageBody=duplicate_event)
    sqs_client.send_message(QueueUrl=live_url, MessageBody=duplicate_event)

    b3 = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=live_url,
        backfill_queue_url=bf_url,
    )
    assert b3.queue_name == "live"
    assert b3.received == 2
    assert b3.applied == 0
    assert b3.skipped_stale == 2
    assert b3.failed == 0

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM serve.articles;")
        assert cur.fetchone() == (2,)
        cur.execute(
            "SELECT version, title FROM serve.articles WHERE article_id = %s;",
            (live_id.article_id,),
        )
        assert cur.fetchone() == (1, "Live priority")
        cur.execute(
            "SELECT decision FROM ops.indexed_log WHERE staging_key = %s;",
            (live_staged.staging_key,),
        )
        assert cur.fetchone() == ("applied",)


def test_duplicate_grouping_upsert_version_change_and_tombstone(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
) -> None:
    """D13 / TASK-42 AC #1 & #2: duplicate_group_id stays accurate across updates."""
    settings = local_settings
    t0 = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    shared_hash = "sha256-wire-copy-001"
    updated_hash = "sha256-wire-copy-002"
    body = "Identical wire copy body text. " * 15

    id_a = resolve_or_create_article_identity(
        pg_conn, "https://www.bbc.co.uk/news/wire-a", source_id="bbc-news", first_seen_at=t0
    )
    id_b = resolve_or_create_article_identity(
        pg_conn,
        "https://www.theguardian.com/world/wire-b",
        source_id="the-guardian",
        first_seen_at=t0,
    )
    id_c = resolve_or_create_article_identity(
        pg_conn,
        "https://www.reuters.com/world/wire-c",
        source_id="reuters",
        first_seen_at=t0,
    )
    id_d = resolve_or_create_article_identity(
        pg_conn,
        "https://www.lemonde.fr/international/wire-d",
        source_id="le-monde",
        first_seen_at=t0,
    )

    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=settings.staging_bucket)

    # 1. Upsert id_a and id_b with the same content_hash; id_c and id_d without content_hash.
    def _build_copy(
        art_id: ArticleIdentity,
        src: str,
        c_hash: str | None,
        c_quality: int,
        b_text: str | None,
        version: int,
    ) -> StagedArticleUpsert:
        return _make_upsert(
            art_id,
            version=version,
            staged_at=t0,
            source_id=src,
            content_hash=c_hash,
            content_quality=c_quality,
            body_text=b_text,
        )

    for art_id, src in ((id_a, "bbc-news"), (id_b, "the-guardian")):

        def _snap_with_hash(
            v: int, _id: ArticleIdentity = art_id, _src: str = src
        ) -> StagedArticleUpsert:
            return _build_copy(_id, _src, shared_hash, 3, body, v)

        staged = stage_snapshot(
            pg_conn,
            s3_client,
            bucket=settings.staging_bucket,
            article_id=art_id.article_id,
            path="live",
            staged_at=t0,
            build_snapshot=_snap_with_hash,
        )
        assert indexer.index_staging_key(pg_conn, s3_client, staged.staging_key).status == "applied"

    for art_id, src in ((id_c, "reuters"), (id_d, "le-monde")):

        def _snap_without_hash(
            v: int, _id: ArticleIdentity = art_id, _src: str = src
        ) -> StagedArticleUpsert:
            return _build_copy(_id, _src, None, 2, None, v)

        staged = stage_snapshot(
            pg_conn,
            s3_client,
            bucket=settings.staging_bucket,
            article_id=art_id.article_id,
            path="live",
            staged_at=t0,
            build_snapshot=_snap_without_hash,
        )
        assert indexer.index_staging_key(pg_conn, s3_client, staged.staging_key).status == "applied"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT article_id, duplicate_group_id FROM serve.articles ORDER BY article_id;"
        )
        groups = dict(cur.fetchall())

    assert groups[id_a.article_id] == shared_hash
    assert groups[id_b.article_id] == shared_hash
    assert groups[id_c.article_id] is None
    assert groups[id_d.article_id] is None

    # 2. Version change: id_c joins shared_hash group; id_b moves to updated_hash.
    staged_c2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=settings.staging_bucket,
        article_id=id_c.article_id,
        path="live",
        staged_at=t0 + timedelta(minutes=5),
        build_snapshot=lambda v: _make_upsert(
            id_c,
            version=v,
            staged_at=t0 + timedelta(minutes=5),
            source_id="reuters",
            content_hash=shared_hash,
            content_quality=3,
            body_text=body,
        ),
    )
    assert indexer.index_staging_key(pg_conn, s3_client, staged_c2.staging_key).status == "applied"

    staged_b2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=settings.staging_bucket,
        article_id=id_b.article_id,
        path="live",
        staged_at=t0 + timedelta(minutes=5),
        build_snapshot=lambda v: _make_upsert(
            id_b,
            version=v,
            staged_at=t0 + timedelta(minutes=5),
            source_id="the-guardian",
            content_hash=updated_hash,
            content_quality=3,
            body_text="Updated body text. " * 15,
        ),
    )
    assert indexer.index_staging_key(pg_conn, s3_client, staged_b2.staging_key).status == "applied"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT article_id, duplicate_group_id FROM serve.articles ORDER BY article_id;"
        )
        groups_after_v2 = dict(cur.fetchall())

    assert groups_after_v2[id_a.article_id] == shared_hash
    assert groups_after_v2[id_c.article_id] == shared_hash
    assert groups_after_v2[id_b.article_id] == updated_hash
    assert groups_after_v2[id_d.article_id] is None

    # 3. Tombstone on id_c removes it from serve.articles while id_a stays in shared_hash group.
    staged_c_del = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=settings.staging_bucket,
        article_id=id_c.article_id,
        path="live",
        staged_at=t0 + timedelta(minutes=10),
        build_snapshot=lambda v: StagedArticleDelete(
            article_id=id_c.article_id,
            version=v,
            published_day=id_c.published_day,
            staged_at=t0 + timedelta(minutes=10),
            superseded_by=id_a.article_id,
            reason="identity_collision",
            pipeline_version="0.1.0",
        ),
    )
    assert (
        indexer.index_staging_key(pg_conn, s3_client, staged_c_del.staging_key).status == "deleted"
    )

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT article_id, duplicate_group_id "
            "FROM serve.articles WHERE duplicate_group_id = %s;",
            (shared_hash,),
        )
        remaining = cur.fetchall()
    assert remaining == [(id_a.article_id, shared_hash)]
