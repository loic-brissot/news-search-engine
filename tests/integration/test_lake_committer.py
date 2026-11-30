"""Integration tests for hourly Iceberg lake committer with Postgres + moto S3 (TASK-13)."""

from __future__ import annotations

import math
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog

from nse.config import Settings
from nse.contracts import (
    EMBEDDING_DIM,
    IngestPath,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.lake import (
    COMMIT_TABLE_ORDER,
    WATERMARK_PROPERTY,
    LakeCommitter,
    LakeGapError,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
    record_watermark_snapshot,
)
from nse.staging import (
    allocate_staging_intent,
    confirm_staging_intent,
    put_staged_snapshot,
    stage_snapshot,
)
from nse.urls import ArticleIdentity, resolve_or_create_article_identity, url_sha256

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


def _unit_vector(hot_index: int) -> list[float]:
    vec = [0.0] * EMBEDDING_DIM
    vec[hot_index % EMBEDDING_DIM] = 1.0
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
    title: str = "European grid investment expands",
    summary: str | None = "Utilities announce new interconnectors.",
    body_text: str | None = None,
    content_hash: str | None = None,
    content_quality: int = 2,
    canonical_url: str | None = None,
    extra_aliases: list[UrlAliasInput] | None = None,
) -> StagedArticleUpsert:
    aliases = [
        UrlAliasInput(
            url=identity.normalized_url,
            alias_hash=identity.alias_hash,
            kind="raw",
        )
    ]
    if extra_aliases:
        aliases.extend(extra_aliases)

    return StagedArticleUpsert(
        article_id=identity.article_id,
        version=version,
        published_day=identity.published_day,
        ingest_path=ingest_path,
        source_id=source_id,
        raw_url=identity.normalized_url,
        canonical_url=canonical_url,
        url_host="www.bbc.co.uk",
        categories=["Energy", "Europe"],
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
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/1.gz",
        embedding_model="multilingual-e5-small@rev1",
        embedding_input="title_body" if body_text else "title_summary",
        embedding=_unit_vector(version),
        aliases=aliases,
        pipeline_version="0.1.0",
    )


def _scan_pylist(
    catalog: Catalog,
    table_name: str,
    namespace: str = "silver",
) -> list[dict[str, Any]]:
    table = catalog.load_table((namespace, table_name))
    return list(table.scan().to_arrow().to_pylist())


def test_closed_hour_commits_tables_in_order_with_watermarks_and_no_open_tx_during_s3(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    hour = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 10, 0, tzinfo=UTC)

    id1 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/lake-commit-1",
        source_id="bbc-news",
        first_seen_at=hour + timedelta(minutes=5),
    )
    canonical_url = "https://www.bbc.com/news/articles/lake-commit-1"
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id1.article_id,
        path="live",
        staged_at=hour + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id1,
            version=v,
            staged_at=hour + timedelta(minutes=10),
            title="Closed hour article",
            body_text="Full body content stored in silver.article_bodies for 30 days.",
            content_hash="body-hash-1",
            content_quality=3,
            canonical_url=canonical_url,
            extra_aliases=[
                UrlAliasInput(
                    url=canonical_url,
                    alias_hash=url_sha256(canonical_url),
                    kind="canonical",
                )
            ],
        ),
    )

    tx_statuses_during_s3: list[psycopg.pq.TransactionStatus] = []

    class _SpyS3:
        def get_object(self, *, Bucket: str, Key: str) -> Any:
            tx_statuses_during_s3.append(pg_conn.info.transaction_status)
            return s3_client.get_object(Bucket=Bucket, Key=Key)

        def head_object(self, *, Bucket: str, Key: str) -> Any:
            tx_statuses_during_s3.append(pg_conn.info.transaction_status)
            return s3_client.head_object(Bucket=Bucket, Key=Key)

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    result = committer.commit_hour(pg_conn, _SpyS3(), hour, now=now)

    assert tx_statuses_during_s3 == [psycopg.pq.TransactionStatus.IDLE]
    assert result.hour == hour
    assert result.skipped_unfinished_intents is False
    assert result.tables_committed == COMMIT_TABLE_ORDER
    assert result.aliases_appended == 2
    assert result.bodies_appended == 1
    assert result.articles_upserted == 1
    assert result.articles_deleted == 0

    # Every table snapshot carries nse.staging_watermark == hour.isoformat().
    tables = ensure_silver_tables(iceberg_catalog, local_settings.iceberg_namespace)
    for table_name in COMMIT_TABLE_ORDER:
        table = tables[table_name]
        assert get_table_watermark(table) == hour
        snap = table.current_snapshot()
        assert snap is not None
        assert snap.summary is not None
        assert snap.summary.additional_properties[WATERMARK_PROPERTY] == format_watermark(hour)

    # Verify rows landed in all three tables.
    article_rows = _scan_pylist(iceberg_catalog, "articles")
    assert len(article_rows) == 1
    assert article_rows[0]["article_id"] == id1.article_id
    assert article_rows[0]["version"] == 1
    assert article_rows[0]["published_day"] == date(2026, 11, 29)
    assert article_rows[0]["title"] == "Closed hour article"
    assert len(article_rows[0]["embedding"]) == EMBEDDING_DIM

    body_rows = _scan_pylist(iceberg_catalog, "article_bodies")
    assert len(body_rows) == 1
    assert body_rows[0]["article_id"] == id1.article_id
    assert body_rows[0]["content_hash"] == "body-hash-1"

    alias_rows = _scan_pylist(iceberg_catalog, "url_aliases")
    assert len(alias_rows) == 2
    assert {r["kind"] for r in alias_rows} == {"raw", "canonical"}


def test_unresolved_intended_row_blocks_commit_until_confirmed_or_swept(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    hour = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now_fresh = datetime(2026, 11, 29, 15, 2, 0, tzinfo=UTC)

    # Article 1 is already `written` in hour 14.
    id1 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/written-ready",
        source_id="bbc-news",
        first_seen_at=hour + timedelta(minutes=10),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id1.article_id,
        path="live",
        staged_at=hour + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id1, version=v, staged_at=hour + timedelta(minutes=10), title="Ready article"
        ),
    )

    # Article 2 is still `intended` with a fresh created_at (within the 5-min stale window).
    id2 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/still-intended",
        source_id="bbc-news",
        first_seen_at=hour + timedelta(minutes=59),
    )
    intent2 = allocate_staging_intent(
        pg_conn,
        article_id=id2.article_id,
        path="live",
        staged_at=hour + timedelta(minutes=59),
    )
    snap2 = _make_upsert(
        id2, version=intent2.version, staged_at=hour + timedelta(minutes=59), title="Late article"
    )
    put_staged_snapshot(
        s3_client,
        bucket=local_settings.staging_bucket,
        staging_key=intent2.staging_key,
        snapshot=snap2,
    )
    # Set created_at just 2 minutes before now_fresh so sweeper does NOT resolve it yet.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "UPDATE ops.staged_log SET created_at = %s WHERE staging_key = %s;",
            (now_fresh - timedelta(minutes=2), intent2.staging_key),
        )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    # Must NOT commit or advance any watermark while fresh `intended` row remains!
    blocked = committer.commit_pending_hours(pg_conn, s3_client, now=now_fresh)
    assert len(blocked) == 1
    assert blocked[0].hour == hour
    assert blocked[0].skipped_unfinished_intents is True
    assert blocked[0].tables_committed == ()
    assert committer.get_watermarks() == {name: None for name in COMMIT_TABLE_ORDER}

    # After the 5-minute stale window elapses, sweeper confirms intent2 from S3 and hour commits!
    now_after_stale = now_fresh + timedelta(minutes=10)
    committed = committer.commit_pending_hours(pg_conn, s3_client, now=now_after_stale)
    assert len(committed) == 1
    assert committed[0].hour == hour
    assert committed[0].skipped_unfinished_intents is False
    assert committed[0].articles_upserted == 2
    assert committed[0].tables_committed == COMMIT_TABLE_ORDER

    article_ids = {r["article_id"] for r in _scan_pylist(iceberg_catalog, "articles")}
    assert article_ids == {id1.article_id, id2.article_id}
    assert committer.get_watermarks() == {name: hour for name in COMMIT_TABLE_ORDER}


def test_committing_same_hour_twice_creates_zero_duplicates(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    hour = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 10, 0, tzinfo=UTC)

    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/idempotent-replay",
        source_id="bbc-news",
        first_seen_at=hour + timedelta(minutes=15),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=hour + timedelta(minutes=15),
        build_snapshot=lambda v: _make_upsert(
            identity,
            version=v,
            staged_at=hour + timedelta(minutes=15),
            title="Idempotent headline",
            body_text="Body text that must never be duplicated on replay.",
            content_hash="body-hash-idem",
            content_quality=3,
        ),
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    first = committer.commit_hour(pg_conn, s3_client, hour, now=now)
    assert first.aliases_appended == 1
    assert first.bodies_appended == 1
    assert first.articles_upserted == 1

    # Replay the exact same hour with force=True -> ZERO duplicates in ANY silver table!
    replay = committer.commit_hour(pg_conn, s3_client, hour, now=now, force=True)
    assert replay.tables_committed == COMMIT_TABLE_ORDER
    assert replay.aliases_appended == 0
    assert replay.bodies_appended == 0
    assert replay.articles_upserted == 1

    assert len(_scan_pylist(iceberg_catalog, "url_aliases")) == 1
    assert len(_scan_pylist(iceberg_catalog, "article_bodies")) == 1
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 1
    assert committer.get_watermarks() == {name: hour for name in COMMIT_TABLE_ORDER}


def test_multiple_versions_in_same_hour_land_as_single_row_with_highest_version(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    hour = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 10, 0, tzinfo=UTC)

    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/multi-version-same-hour",
        source_id="bbc-news",
        first_seen_at=hour + timedelta(minutes=1),
    )

    for idx, (title, body, chash, quality) in enumerate(
        [
            ("Headline v1", None, None, 2),
            ("Headline v2", "Body version 2 text.", "hash-v2", 3),
            ("Headline v3 final", "Body version 3 final text.", "hash-v3", 3),
        ],
        start=1,
    ):
        ts = hour + timedelta(minutes=idx * 5)

        def _build_version(
            v: int,
            *,
            t: datetime = ts,
            ttl: str = title,
            b: str | None = body,
            ch: str | None = chash,
            q: int = quality,
        ) -> StagedArticleUpsert:
            return _make_upsert(
                identity,
                version=v,
                staged_at=t,
                title=ttl,
                body_text=b,
                content_hash=ch,
                content_quality=q,
            )

        stage_snapshot(
            pg_conn,
            s3_client,
            bucket=local_settings.staging_bucket,
            article_id=identity.article_id,
            path="live",
            staged_at=ts,
            build_snapshot=_build_version,
        )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    res = committer.commit_hour(pg_conn, s3_client, hour, now=now)
    assert res.articles_upserted == 1
    assert res.bodies_appended == 1
    assert res.aliases_appended == 1

    articles = _scan_pylist(iceberg_catalog, "articles")
    assert len(articles) == 1
    assert articles[0]["article_id"] == identity.article_id
    assert articles[0]["version"] == 3
    assert articles[0]["title"] == "Headline v3 final"
    assert articles[0]["content_hash"] == "hash-v3"

    bodies = _scan_pylist(iceberg_catalog, "article_bodies")
    assert len(bodies) == 1
    assert bodies[0]["content_hash"] == "hash-v3"


def test_tombstone_deletes_article_rows_from_every_silver_table(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    h1 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 16, 10, 0, tzinfo=UTC)

    victim = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/tombstone-victim",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=5),
    )
    survivor = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/tombstone-survivor",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=6),
    )

    # Hour 1: both victim and survivor land with bodies + aliases.
    victim_canonical = "https://www.bbc.com/news/articles/tombstone-victim"
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=victim.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=5),
        build_snapshot=lambda v: _make_upsert(
            victim,
            version=v,
            staged_at=h1 + timedelta(minutes=5),
            title="Victim article",
            body_text="Victim body text.",
            content_hash="victim-body-hash",
            content_quality=3,
            canonical_url=victim_canonical,
            extra_aliases=[
                UrlAliasInput(
                    url=victim_canonical,
                    alias_hash=url_sha256(victim_canonical),
                    kind="canonical",
                )
            ],
        ),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=survivor.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=6),
        build_snapshot=lambda v: _make_upsert(
            survivor,
            version=v,
            staged_at=h1 + timedelta(minutes=6),
            title="Survivor article",
            body_text="Survivor body text.",
            content_hash="survivor-body-hash",
            content_quality=3,
        ),
    )

    # Hour 2: tombstone deletes victim.
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=victim.article_id,
        path="live",
        staged_at=h2 + timedelta(minutes=10),
        build_snapshot=lambda v: StagedArticleDelete(
            article_id=victim.article_id,
            version=v,
            published_day=victim.published_day,
            staged_at=h2 + timedelta(minutes=10),
            superseded_by=survivor.article_id,
            reason="takedown",
            pipeline_version="0.1.0",
        ),
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    results = committer.commit_pending_hours(pg_conn, s3_client, now=now)
    assert [r.hour for r in results] == [h1, h2]
    assert results[1].articles_deleted == 1

    # Victim MUST be completely absent from articles, article_bodies, and url_aliases!
    for table_name in COMMIT_TABLE_ORDER:
        rows = _scan_pylist(iceberg_catalog, table_name)
        ids = {r["article_id"] for r in rows}
        assert victim.article_id not in ids
        assert ids == {survivor.article_id}

    assert committer.get_watermarks() == {name: h2 for name in COMMIT_TABLE_ORDER}


def test_partial_crash_resumption_recovers_from_per_table_watermarks(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    h1 = datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 15, 0, tzinfo=UTC)

    # Stage hour 1 and commit cleanly so all 3 watermarks are at h1.
    id1 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/crash-h1",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=5),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id1.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=5),
        build_snapshot=lambda v: _make_upsert(
            id1,
            version=v,
            staged_at=h1 + timedelta(minutes=5),
            title="Hour 1 article",
            body_text="Hour 1 body.",
            content_hash="h1-body",
            content_quality=3,
        ),
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(pg_conn, s3_client, h1, now=now)
    assert committer.get_watermarks() == {name: h1 for name in COMMIT_TABLE_ORDER}

    # Stage hour 2.
    id2 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/crash-h2",
        source_id="bbc-news",
        first_seen_at=h2 + timedelta(minutes=10),
    )
    staged_h2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id2.article_id,
        path="live",
        staged_at=h2 + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id2,
            version=v,
            staged_at=h2 + timedelta(minutes=10),
            title="Hour 2 article",
            body_text="Hour 2 body.",
            content_hash="h2-body",
            content_quality=3,
        ),
    )

    # Simulate a crash AFTER url_aliases and article_bodies committed h2, BEFORE articles!
    tables = ensure_silver_tables(iceberg_catalog, local_settings.iceberg_namespace)
    assert isinstance(staged_h2.snapshot, StagedArticleUpsert)
    committer._commit_url_aliases(
        tables["url_aliases"],
        upserts=[staged_h2.snapshot],
        deleted_article_ids=[],
        effective_watermark=h2,
    )
    committer._commit_article_bodies(
        tables["article_bodies"],
        upserts=[staged_h2.snapshot],
        deleted_article_ids=[],
        effective_watermark=h2,
    )

    assert committer.get_watermarks() == {
        "url_aliases": h2,
        "article_bodies": h2,
        "articles": h1,
    }
    assert len(_scan_pylist(iceberg_catalog, "url_aliases")) == 2
    assert len(_scan_pylist(iceberg_catalog, "article_bodies")) == 2
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 1

    # Restart: commit_pending_hours resumes cleanly, skipping already-committed tables.
    resumed = committer.commit_pending_hours(pg_conn, s3_client, now=now)
    assert len(resumed) == 1
    assert resumed[0].hour == h2
    assert resumed[0].tables_committed == ("articles",)
    assert resumed[0].aliases_appended == 0
    assert resumed[0].bodies_appended == 0
    assert resumed[0].articles_upserted == 1

    assert committer.get_watermarks() == {name: h2 for name in COMMIT_TABLE_ORDER}
    assert len(_scan_pylist(iceberg_catalog, "url_aliases")) == 2
    assert len(_scan_pylist(iceberg_catalog, "article_bodies")) == 2
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 2


def test_commit_pending_hours_raises_lake_gap_and_preserves_watermarks(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    stale_wm = datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 10, 0, tzinfo=UTC)

    tables = ensure_silver_tables(iceberg_catalog, local_settings.iceberg_namespace)
    for name in COMMIT_TABLE_ORDER:
        record_watermark_snapshot(tables[name], stale_wm)

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
        staging_retention_days=7,
    )

    with pytest.raises(LakeGapError) as exc_info:
        committer.commit_pending_hours(pg_conn, s3_client, now=now)

    assert exc_info.value.code == "lake_gap"
    assert exc_info.value.hour == stale_wm + timedelta(hours=1)
    assert exc_info.value.retention_cutoff == datetime(2026, 11, 22, 15, 0, 0, tzinfo=UTC)
    assert committer.get_watermarks() == {name: stale_wm for name in COMMIT_TABLE_ORDER}


def test_intended_row_confirmed_before_next_commit_allows_advancing(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    hour = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 1, 0, tzinfo=UTC)

    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/manual-confirm",
        source_id="bbc-news",
        first_seen_at=hour + timedelta(minutes=59),
    )
    intent = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=hour + timedelta(minutes=59),
    )
    snap = _make_upsert(identity, version=intent.version, staged_at=hour + timedelta(minutes=59))
    put_staged_snapshot(
        s3_client,
        bucket=local_settings.staging_bucket,
        staging_key=intent.staging_key,
        snapshot=snap,
    )
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "UPDATE ops.staged_log SET created_at = %s WHERE staging_key = %s;",
            (now - timedelta(minutes=1), intent.staging_key),
        )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    first = committer.commit_hour(pg_conn, s3_client, hour, now=now)
    assert first.skipped_unfinished_intents is True
    assert committer.get_watermarks() == {name: None for name in COMMIT_TABLE_ORDER}

    # Confirm intent normally via Tx2 -> hour commits immediately even before 5-min stale window.
    assert confirm_staging_intent(
        pg_conn,
        staging_key=intent.staging_key,
        article_id=identity.article_id,
    )
    second = committer.commit_hour(pg_conn, s3_client, hour, now=now)
    assert second.skipped_unfinished_intents is False
    assert second.articles_upserted == 1
    assert committer.get_watermarks() == {name: hour for name in COMMIT_TABLE_ORDER}


def test_empty_closed_hour_records_watermark_and_multi_day_overwrites_preserve_siblings(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    h1 = datetime(2026, 11, 28, 23, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 29, 0, 0, 0, tzinfo=UTC)  # Empty closed hour!
    h3 = datetime(2026, 11, 29, 1, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 2, 10, 0, tzinfo=UTC)

    # Two articles on day 1 (2026-11-28), one with empty `aliases` to test raw_url fallback.
    id_a = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/day1-a",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=5),
    )
    id_b = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/day1-b",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=10),
    )

    def _upsert_without_aliases(v: int) -> StagedArticleUpsert:
        snap = _make_upsert(
            id_a,
            version=v,
            staged_at=h1 + timedelta(minutes=5),
            title="Day 1 A v1",
        )
        return snap.model_copy(update={"aliases": []})

    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_a.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=5),
        build_snapshot=_upsert_without_aliases,
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_b.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id_b, version=v, staged_at=h1 + timedelta(minutes=10), title="Day 1 B untouched"
        ),
    )

    # Hour 3 updates day1-a (2026-11-28) and inserts day2-c (2026-11-29).
    id_c = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/day2-c",
        source_id="bbc-news",
        first_seen_at=h3 + timedelta(minutes=5),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_a.article_id,
        path="live",
        staged_at=h3 + timedelta(minutes=5),
        build_snapshot=lambda v: _make_upsert(
            id_a, version=v, staged_at=h3 + timedelta(minutes=5), title="Day 1 A v2"
        ),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_c.article_id,
        path="live",
        staged_at=h3 + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id_c, version=v, staged_at=h3 + timedelta(minutes=10), title="Day 2 C v1"
        ),
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    results = committer.commit_pending_hours(pg_conn, s3_client, now=now)
    assert [r.hour for r in results] == [h1, h2, h3]

    # Empty hour h2 still committed watermark snapshots across all 3 tables.
    assert results[1].tables_committed == COMMIT_TABLE_ORDER
    assert results[1].articles_upserted == 0
    assert results[1].bodies_appended == 0
    assert results[1].aliases_appended == 0

    # All 3 articles exist: day1-a updated to v2, day1-b untouched, day2-c inserted.
    articles = {r["article_id"]: r for r in _scan_pylist(iceberg_catalog, "articles")}
    assert len(articles) == 3
    assert articles[id_a.article_id]["version"] == 2
    assert articles[id_a.article_id]["title"] == "Day 1 A v2"
    assert articles[id_a.article_id]["published_day"] == date(2026, 11, 28)
    assert articles[id_b.article_id]["version"] == 1
    assert articles[id_b.article_id]["title"] == "Day 1 B untouched"
    assert articles[id_c.article_id]["published_day"] == date(2026, 11, 29)

    # Fallback raw alias was written for day1-a despite empty snapshot.aliases.
    alias_hashes = {r["alias_hash"] for r in _scan_pylist(iceberg_catalog, "url_aliases")}
    assert id_a.alias_hash in alias_hashes
    assert len(alias_hashes) == 3
    assert committer.get_watermarks() == {name: h3 for name in COMMIT_TABLE_ORDER}


def test_cold_start_partial_crash_on_first_hour_resumes_remaining_tables(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    h1 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 29, 15, 10, 0, tzinfo=UTC)

    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/cold-start-crash",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=5),
    )
    staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=5),
        build_snapshot=lambda v: _make_upsert(
            identity,
            version=v,
            staged_at=h1 + timedelta(minutes=5),
            body_text="Cold start body text.",
            content_hash="cold-start-hash",
            content_quality=3,
        ),
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    tables = committer.ensure_tables()
    assert isinstance(staged.snapshot, StagedArticleUpsert)

    # Crash after committing ONLY url_aliases on the very first hour (other two are None).
    committer._commit_url_aliases(
        tables["url_aliases"],
        upserts=[staged.snapshot],
        deleted_article_ids=[],
        effective_watermark=h1,
    )
    assert committer.get_watermarks() == {
        "url_aliases": h1,
        "article_bodies": None,
        "articles": None,
    }

    resumed = committer.commit_pending_hours(pg_conn, s3_client, now=now)
    assert len(resumed) == 1
    assert resumed[0].hour == h1
    assert resumed[0].tables_committed == ("article_bodies", "articles")
    assert len(_scan_pylist(iceberg_catalog, "url_aliases")) == 1
    assert len(_scan_pylist(iceberg_catalog, "article_bodies")) == 1
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 1
    assert committer.get_watermarks() == {name: h1 for name in COMMIT_TABLE_ORDER}
