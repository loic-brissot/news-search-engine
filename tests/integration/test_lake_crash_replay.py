"""Integration tests for lake crash-replay safety and manual hour replay (TASK-33, D10, §5.1)."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import EqualTo

import nse.admin.cli as admin_cli
import nse.lake.committer as committer_mod
from nse.admin.lake import run_lake_replay
from nse.config import Settings
from nse.contracts import EMBEDDING_DIM, StagedArticleUpsert, UrlAliasInput
from nse.lake import (
    COMMIT_TABLE_ORDER,
    LakeCommitter,
    LakeGapError,
    ensure_silver_tables,
    get_table_watermark,
    record_watermark_snapshot,
)
from nse.reconciliation.logs import LAKE_APPLIED_TABLES, record_lake_applied_batch
from nse.reconciliation.tieouts import evaluate_t3_lake
from nse.staging import stage_snapshot
from nse.urls import ArticleIdentity, resolve_or_create_article_identity, url_sha256

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


class _SimulatedCrashError(RuntimeError):
    """Injected crash between Iceberg table commit and next step."""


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
    title: str,
    body_text: str,
    content_hash: str,
    canonical_url: str | None = None,
) -> StagedArticleUpsert:
    aliases = [
        UrlAliasInput(
            url=identity.normalized_url,
            alias_hash=identity.alias_hash,
            kind="raw",
        )
    ]
    if canonical_url is not None:
        aliases.append(
            UrlAliasInput(
                url=canonical_url,
                alias_hash=url_sha256(canonical_url),
                kind="canonical",
            )
        )

    return StagedArticleUpsert(
        article_id=identity.article_id,
        version=version,
        published_day=identity.published_day,
        ingest_path="live",
        source_id="bbc-news",
        raw_url=identity.normalized_url,
        canonical_url=canonical_url,
        url_host="www.bbc.co.uk",
        categories=["Europe"],
        lang="en",
        lang_confidence=0.99,
        lang_source="detected",
        title=title,
        summary="Summary text.",
        summary_source="rss",
        published_at=identity.first_seen_at,
        published_at_source="feed",
        first_seen_at=identity.first_seen_at,
        staged_at=staged_at,
        content_quality=3,
        content_hash=content_hash,
        body_text=body_text,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/1.gz",
        embedding_model="multilingual-e5-small@rev1",
        embedding_input="title_body",
        embedding=_unit_vector(version),
        aliases=aliases,
        pipeline_version="0.1.0",
    )


def _insert_outcome(
    conn: psycopg.Connection[Any],
    *,
    outcome_key: str,
    hour: datetime,
    occurred_at: datetime,
    article_id: str | None = None,
) -> None:
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.outcome_log (
                outcome_key, hour, occurred_at, ingest_path, outcome_kind,
                reason_code, stage, source_id, article_id, pipeline_version
            )
            VALUES (
                %s, %s, %s, 'live', 'filtered', 'blocked',
                'fetch', 'bbc-news', %s, '0.1.0'
            );
            """,
            (outcome_key, hour, occurred_at, article_id),
        )


def _scan_pylist(
    catalog: Catalog,
    table_name: str,
    namespace: str = "silver",
) -> list[dict[str, Any]]:
    table = catalog.load_table((namespace, table_name))
    table.refresh()
    return list(table.scan().to_arrow().to_pylist())


def _lake_applied_counts(conn: psycopg.Connection[Any]) -> dict[str, tuple[int, int]]:
    """Return `{table_name: (total_rows, distinct_staging_keys)}` from `ops.lake_applied_log`."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_name, COUNT(*), COUNT(DISTINCT staging_key)
            FROM ops.lake_applied_log
            GROUP BY table_name;
            """
        )
        return {str(r[0]): (int(r[1]), int(r[2])) for r in cur.fetchall()}


@pytest.mark.parametrize(
    "crash_after_table",
    ["url_aliases", "article_bodies", "articles", "rejections"],
)
def test_crash_after_each_table_commit_resumes_without_duplicates_or_skipped_hours(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    crash_after_table: str,
) -> None:
    """AC #1: Crash right after each table commit on H1 across a 2-hour window (H1, H2)."""
    h1 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 30, 11, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 30, 12, 15, 0, tzinfo=UTC)

    id1 = resolve_or_create_article_identity(
        pg_conn,
        f"https://www.bbc.co.uk/news/articles/crash-{crash_after_table}-h1",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=5),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id1.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id1,
            version=v,
            staged_at=h1 + timedelta(minutes=10),
            title="H1 article",
            body_text="H1 body text.",
            content_hash=f"hash-{crash_after_table}-h1",
            canonical_url=f"https://www.bbc.com/news/articles/crash-{crash_after_table}-h1",
        ),
    )
    _insert_outcome(
        pg_conn,
        outcome_key=f"out-{crash_after_table}-h1",
        hour=h1,
        occurred_at=h1 + timedelta(minutes=20),
    )

    id2 = resolve_or_create_article_identity(
        pg_conn,
        f"https://www.bbc.co.uk/news/articles/crash-{crash_after_table}-h2",
        source_id="bbc-news",
        first_seen_at=h2 + timedelta(minutes=5),
    )
    stage_snapshot(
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
            title="H2 article",
            body_text="H2 body text.",
            content_hash=f"hash-{crash_after_table}-h2",
            canonical_url=f"https://www.bbc.com/news/articles/crash-{crash_after_table}-h2",
        ),
    )
    _insert_outcome(
        pg_conn,
        outcome_key=f"out-{crash_after_table}-h2",
        hour=h2,
        occurred_at=h2 + timedelta(minutes=20),
    )

    # Inject crash right after the Iceberg commit of `crash_after_table` on H1
    # (before ops.lake_applied_log is written and before subsequent tables / H2 commit).
    crashed_once = False

    def _crashing_record_lake_applied_batch(
        conn: psycopg.Connection[Any],
        *,
        table_name: Any,
        hour: datetime,
        rows: Any,
        snapshot_id: int | None = None,
        backfilled: bool = False,
        applied_at: datetime | None = None,
    ) -> int:
        nonlocal crashed_once
        if not crashed_once and table_name == crash_after_table and hour == h1:
            crashed_once = True
            raise _SimulatedCrashError(f"Simulated crash after {table_name} commit on {hour}")
        return record_lake_applied_batch(
            conn,
            table_name=table_name,
            hour=hour,
            rows=rows,
            snapshot_id=snapshot_id,
            backfilled=backfilled,
            applied_at=applied_at,
        )

    monkeypatch.setattr(
        committer_mod,
        "record_lake_applied_batch",
        _crashing_record_lake_applied_batch,
    )

    first_committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    with pytest.raises(_SimulatedCrashError):
        first_committer.commit_pending_hours(pg_conn, s3_client, now=now)

    # Restore normal logging and restart with a fresh LakeCommitter instance.
    monkeypatch.setattr(committer_mod, "record_lake_applied_batch", record_lake_applied_batch)
    restarted_committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    restarted_committer.commit_pending_hours(pg_conn, s3_client, now=now)

    # Assert ZERO duplicates and ZERO skipped hours across all 4 silver tables.
    articles = _scan_pylist(iceberg_catalog, "articles")
    assert len(articles) == 2
    assert {r["article_id"] for r in articles} == {id1.article_id, id2.article_id}

    bodies = _scan_pylist(iceberg_catalog, "article_bodies")
    assert len(bodies) == 2
    assert {(r["article_id"], r["content_hash"]) for r in bodies} == {
        (id1.article_id, f"hash-{crash_after_table}-h1"),
        (id2.article_id, f"hash-{crash_after_table}-h2"),
    }

    aliases = _scan_pylist(iceberg_catalog, "url_aliases")
    assert len(aliases) == 4  # 2 per article (raw + canonical)
    assert len({r["alias_hash"] for r in aliases}) == 4

    rejections = _scan_pylist(iceberg_catalog, "rejections")
    assert len(rejections) == 2
    assert {r["rejection_id"] for r in rejections} == {
        f"out-{crash_after_table}-h1",
        f"out-{crash_after_table}-h2",
    }

    # All 4 watermarks must be at H2.
    assert restarted_committer.get_all_watermarks() == {
        name: h2 for name in (*COMMIT_TABLE_ORDER, "rejections")
    }

    # ops.lake_applied_log must have 2 rows per table with zero duplicates.
    applied_counts = _lake_applied_counts(pg_conn)
    for table_name in LAKE_APPLIED_TABLES:
        assert applied_counts[table_name] == (2, 2)


def test_uncommitted_hour_beyond_retention_raises_lake_gap_never_skips(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    expired_wm = datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 30, 12, 15, 0, tzinfo=UTC)

    tables = ensure_silver_tables(iceberg_catalog, local_settings.iceberg_namespace)
    for name in (*COMMIT_TABLE_ORDER, "rejections"):
        record_watermark_snapshot(tables[name], expired_wm)

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
        staging_retention_days=7,
    )
    with pytest.raises(LakeGapError) as exc_info:
        committer.commit_pending_hours(pg_conn, s3_client, now=now)

    assert exc_info.value.code == "lake_gap"
    assert committer.get_all_watermarks() == {
        name: expired_wm for name in (*COMMIT_TABLE_ORDER, "rejections")
    }


def test_nse_admin_lake_replay_recovers_missing_row_closes_t3_and_preserves_h2_watermark(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """AC #2: `nse-admin lake replay --hour H1` after H2 is committed."""
    h1 = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    h2 = datetime(2026, 11, 30, 11, 0, 0, tzinfo=UTC)
    commit_now = datetime(2026, 11, 30, 12, 15, 0, tzinfo=UTC)
    t3_now = h1 + timedelta(hours=7)

    id1 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/replay-h1",
        source_id="bbc-news",
        first_seen_at=h1 + timedelta(minutes=5),
    )
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id1.article_id,
        path="live",
        staged_at=h1 + timedelta(minutes=10),
        build_snapshot=lambda v: _make_upsert(
            id1,
            version=v,
            staged_at=h1 + timedelta(minutes=10),
            title="H1 replay article",
            body_text="H1 replay body.",
            content_hash="replay-h1-hash",
            canonical_url="https://www.bbc.com/news/articles/replay-h1",
        ),
    )
    _insert_outcome(
        pg_conn,
        outcome_key="out-replay-h1",
        hour=h1,
        occurred_at=h1 + timedelta(minutes=15),
    )

    id2 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/replay-h2",
        source_id="bbc-news",
        first_seen_at=h2 + timedelta(minutes=5),
    )
    stage_snapshot(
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
            title="H2 untouched article",
            body_text="H2 untouched body.",
            content_hash="replay-h2-hash",
            canonical_url="https://www.bbc.com/news/articles/replay-h2",
        ),
    )
    _insert_outcome(
        pg_conn,
        outcome_key="out-replay-h2",
        hour=h2,
        occurred_at=h2 + timedelta(minutes=15),
    )

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committed = committer.commit_pending_hours(pg_conn, s3_client, now=commit_now)
    assert [r.hour for r in committed] == [h1, h2]
    assert committer.get_all_watermarks() == {
        name: h2 for name in (*COMMIT_TABLE_ORDER, "rejections")
    }

    # Simulate T3 divergence + missing silver row for H1 while H2 watermark stays at H2.
    tables = ensure_silver_tables(iceberg_catalog, local_settings.iceberg_namespace)
    articles_table = tables["articles"]
    articles_table.delete(EqualTo("article_id", id1.article_id))  # type: ignore[call-arg, arg-type]
    record_watermark_snapshot(articles_table, h2)
    assert get_table_watermark(articles_table) == h2
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 1

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "UPDATE ops.staged_log SET written_at = %s WHERE hour = %s;",
            (h1 + timedelta(minutes=10), h1),
        )
        cur.execute(
            "DELETE FROM ops.lake_applied_log WHERE hour = %s AND table_name = 'articles';",
            (h1,),
        )

    t3_before = evaluate_t3_lake(pg_conn, h1, articles_watermark=h2, now=t3_now)
    assert t3_before.divergent_count == 1
    assert t3_before.terminal_count == 0

    # Dry-run via run_lake_replay reports counts without touching Iceberg.
    dry_res = run_lake_replay(
        hour="2026-11-30T10:00:00Z",
        database_url=local_settings.database_url,
        dry_run=True,
        settings=local_settings,
        catalog=iceberg_catalog,
        s3_client=s3_client,
        now=t3_now,
    )
    assert dry_res.dry_run is True
    assert dry_res.staged_written_count == 1
    assert dry_res.outcome_count == 1
    assert len(_scan_pylist(iceberg_catalog, "articles")) == 1

    # Invoke `nse-admin lake replay --hour H1 --json` end-to-end through CLI.
    import nse.admin.lake as admin_lake_mod

    monkeypatch.setattr(admin_lake_mod, "get_settings", lambda: local_settings)
    monkeypatch.setattr(admin_lake_mod, "load_iceberg_catalog", lambda _cfg: iceberg_catalog)
    monkeypatch.setattr(admin_lake_mod, "create_s3_client", lambda _cfg: s3_client)

    rc = admin_cli.main(
        [
            "lake",
            "replay",
            "--hour",
            "2026-11-30T10",
            "--json",
            "--database-url",
            local_settings.database_url,
        ]
    )
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["hour"] == "2026-11-30T10:00:00+00:00"
    assert payload["dry_run"] is False
    assert payload["articles_upserted"] == 1
    assert payload["bodies_appended"] == 0  # anti-join: already present
    assert payload["aliases_appended"] == 0  # anti-join: already present
    assert payload["rejections_appended"] == 0  # anti-join: already present

    # Missing H1 row recovered, ZERO duplicates in any table!
    articles_after = _scan_pylist(iceberg_catalog, "articles")
    assert len(articles_after) == 2
    assert {r["article_id"] for r in articles_after} == {id1.article_id, id2.article_id}
    assert len(_scan_pylist(iceberg_catalog, "article_bodies")) == 2
    assert len(_scan_pylist(iceberg_catalog, "url_aliases")) == 4
    assert len(_scan_pylist(iceberg_catalog, "rejections")) == 2

    # Critical watermark invariant: all watermarks remain at H2 (never regressed to H1)!
    assert committer.get_all_watermarks() == {
        name: h2 for name in (*COMMIT_TABLE_ORDER, "rejections")
    }

    # T3 tie-out divergence for H1 is now closed (0 divergent keys)!
    t3_after = evaluate_t3_lake(pg_conn, h1, articles_watermark=h2, now=t3_now)
    assert t3_after.divergent_count == 0
    assert t3_after.terminal_count == 1
