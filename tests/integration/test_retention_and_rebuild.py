"""Integration tests for Postgres retention, `rebuild serve`, and `restore ctl` (TASK-35)."""

from __future__ import annotations

import json
import math
import shutil
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psycopg
import pytest

from nse.admin.apikeys import create_api_key, verify_api_key
from nse.admin.cli import main as admin_main
from nse.admin.rebuild import rebuild_serve_from_silver
from nse.config import Settings
from nse.contracts import (
    EMBEDDING_DIM,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.db.blocklist import add_blocklist_entry
from nse.db.partitions import ensure_week_partition
from nse.db.retention import list_serve_partitions, run_postgres_retention
from nse.lake.committer import LakeCommitter
from nse.lake.maintenance import dump_ctl_schema_to_s3
from nse.seeds import load_seed_config
from nse.staging import stage_snapshot
from nse.urls import resolve_or_create_article_identity
from nse.workers.indexer import ArticleIndexer

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from pyiceberg.catalog import Catalog

REPO_ROOT = Path(__file__).resolve().parents[2]


def _unit_vector(hot_index: int) -> list[float]:
    vec = [0.0] * EMBEDDING_DIM
    vec[hot_index] = 1.0
    norm = math.sqrt(sum(v * v for v in vec))
    return [v / norm for v in vec]


def _pg16_dump_ctl(database_url: str) -> bytes:
    """Run pg_dump matching the Postgres 16 server (local pg_dump if compatible, else docker)."""
    if shutil.which("pg_dump") is not None:
        probe = subprocess.run(
            [
                "pg_dump",
                "--schema=ctl",
                "--no-owner",
                "--no-privileges",
                "--clean",
                "--if-exists",
                database_url,
            ],
            capture_output=True,
        )
        if probe.returncode == 0:
            return probe.stdout

    proc = subprocess.run(
        [
            "docker",
            "compose",
            "-f",
            str(REPO_ROOT / "deploy" / "compose.local.yaml"),
            "exec",
            "-T",
            "postgres",
            "pg_dump",
            "--schema=ctl",
            "--no-owner",
            "--no-privileges",
            "--clean",
            "--if-exists",
            "-U",
            "nse",
            "nse",
        ],
        check=True,
        capture_output=True,
    )
    return proc.stdout


def test_postgres_retention_drops_expired_serve_partitions_and_cleans_ctl_and_ops(
    pg_conn: psycopg.Connection[Any],
) -> None:
    now_utc = datetime(2026, 11, 30, 3, 5, tzinfo=UTC)
    today_utc = now_utc.date()

    expired_day = today_utc - timedelta(days=45)
    active_day = today_utc
    expired_part = ensure_week_partition(pg_conn, expired_day)
    active_part = ensure_week_partition(pg_conn, active_day)
    assert expired_part != active_part

    # API key in ctl.api_keys must NEVER be touched by retention.
    api_key = create_api_key(pg_conn, owner="retention-owner", now=now_utc - timedelta(days=120))

    old_ts = now_utc - timedelta(days=95)
    old_day = old_ts.date()
    fresh_ts = now_utc - timedelta(days=10)
    fresh_day = fresh_ts.date()

    ops_old_ts = now_utc - timedelta(days=9)
    ops_fresh_ts = now_utc - timedelta(days=2)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        # ctl.article_registry + ctl.url_aliases: one expired (>90d), one active (<90d)
        cur.execute(
            """
            INSERT INTO ctl.article_registry (
                article_id, published_day, first_seen_at, source_id, raw_url, version, updated_at
            )
            VALUES
                ('art-old-95d', %s, %s, 'src-a', 'https://example.com/old', 1, %s),
                ('art-fresh-10d', %s, %s, 'src-a', 'https://example.com/fresh', 1, %s);
            """,
            (old_day, old_ts, old_ts, fresh_day, fresh_ts, fresh_ts),
        )
        cur.execute(
            """
            INSERT INTO ctl.url_aliases (alias_hash, url, kind, article_id, created_at)
            VALUES
                ('hash-old', 'https://example.com/old', 'raw', 'art-old-95d', %s),
                ('hash-fresh', 'https://example.com/fresh', 'raw', 'art-fresh-10d', %s);
            """,
            (old_ts, fresh_ts),
        )

        # ops reconciliation logs: old (>7d) and fresh (<7d)
        cur.execute(
            """
            INSERT INTO ops.emitted_log (
                emitted_key, hour, emitted_at, state, emitter, ingest_path, source_id
            )
            VALUES
                ('emit-old', date_trunc('hour', %s), %s, 'sent', 'feed_poller', 'live', 'src-a'),
                ('emit-fresh', date_trunc('hour', %s), %s, 'sent', 'feed_poller', 'live', 'src-a');
            """,
            (ops_old_ts, ops_old_ts, ops_fresh_ts, ops_fresh_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.outcome_log (
                outcome_key, hour, occurred_at,
                ingest_path, source_id, outcome_kind, reason_code, pipeline_version
            )
            VALUES
                (
                    'out-old', date_trunc('hour', %s), %s,
                    'live', 'src-a', 'filtered', 'blocked', '0.1.0'
                ),
                (
                    'out-fresh', date_trunc('hour', %s), %s,
                    'live', 'src-a', 'filtered', 'blocked', '0.1.0'
                );
            """,
            (ops_old_ts, ops_old_ts, ops_fresh_ts, ops_fresh_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.staged_log (
                staging_key, hour, article_id, version, path, state, created_at, written_at
            )
            VALUES
                (
                    'stg-old', date_trunc('hour', %s), 'art-old-95d',
                    1, 'live', 'written', %s, %s
                ),
                (
                    'stg-fresh', date_trunc('hour', %s), 'art-fresh-10d',
                    1, 'live', 'written', %s, %s
                );
            """,
            (ops_old_ts, ops_old_ts, ops_old_ts, ops_fresh_ts, ops_fresh_ts, ops_fresh_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.indexed_log (staging_key, article_id, version, decision, indexed_at)
            VALUES
                ('stg-old', 'art-1', 1, 'applied', %s),
                ('stg-fresh', 'art-2', 1, 'applied', %s);
            """,
            (ops_old_ts, ops_fresh_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.lake_applied_log (
                table_name, staging_key, article_id, version, hour, applied_at
            )
            VALUES
                ('articles', 'stg-old', 'art-1', 1, date_trunc('hour', %s), %s),
                ('articles', 'stg-fresh', 'art-2', 1, date_trunc('hour', %s), %s);
            """,
            (ops_old_ts, ops_old_ts, ops_fresh_ts, ops_fresh_ts),
        )
        cur.execute(
            """
            INSERT INTO ops.tieout_results (
                hour, tieout, total_keys, terminal_count,
                in_flight_count, divergent_count, recon_divergence
            )
            VALUES
                (date_trunc('hour', %s), 'T1', 1, 1, 0, 0, false),
                (date_trunc('hour', %s), 'T1', 1, 1, 0, 0, false);
            """,
            (ops_old_ts, ops_fresh_ts),
        )

    report = run_postgres_retention(
        pg_conn,
        now=now_utc,
        serve_retention_days=30,
        ctl_retention_days=90,
        ops_retention_days=7,
    )

    assert expired_part in report.dropped_serve_partitions
    assert active_part not in report.dropped_serve_partitions
    remaining_parts = {p.partition_name for p in list_serve_partitions(pg_conn)}
    assert expired_part not in remaining_parts
    assert active_part in remaining_parts

    assert report.ctl_aliases_deleted == 1
    assert report.ctl_articles_deleted == 1
    assert report.ops_purge.total_deleted == 6

    with pg_conn.cursor() as cur:
        cur.execute("SELECT article_id FROM ctl.article_registry ORDER BY article_id;")
        assert cur.fetchall() == [("art-fresh-10d",)]
        cur.execute("SELECT alias_hash FROM ctl.url_aliases ORDER BY alias_hash;")
        assert cur.fetchall() == [("hash-fresh",)]
        cur.execute("SELECT emitted_key FROM ops.emitted_log;")
        assert cur.fetchall() == [("emit-fresh",)]
        cur.execute("SELECT outcome_key FROM ops.outcome_log;")
        assert cur.fetchall() == [("out-fresh",)]
        cur.execute("SELECT staging_key FROM ops.staged_log;")
        assert cur.fetchall() == [("stg-fresh",)]
        cur.execute("SELECT staging_key FROM ops.indexed_log;")
        assert cur.fetchall() == [("stg-fresh",)]
        cur.execute("SELECT staging_key FROM ops.lake_applied_log;")
        assert cur.fetchall() == [("stg-fresh",)]

    # API key survives retention completely untouched
    auth = verify_api_key(pg_conn, api_key.raw_key)
    assert auth is not None
    assert auth.key_id == api_key.record.key_id


def test_rebuild_serve_from_silver_preserves_ids_versions_fts_and_api_keys(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    seed_config = load_seed_config()
    api_key = create_api_key(pg_conn, owner="rebuild-verify")

    staged_hour = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
    now_ref = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

    id_keep = resolve_or_create_article_identity(
        pg_conn,
        raw_url="https://keep.example.com/economy-update",
        source_id="bbc-en",
        first_seen_at=staged_hour,
    )
    id_block = resolve_or_create_article_identity(
        pg_conn,
        raw_url="https://blocked.example.com/takedown-story",
        source_id="bbc-en",
        first_seen_at=staged_hour,
    )

    staged_keep = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_keep.article_id,
        path="live",
        staged_at=staged_hour,
        build_snapshot=lambda v: StagedArticleUpsert(
            article_id=id_keep.article_id,
            published_day=id_keep.published_day,
            version=v,
            raw_url="https://keep.example.com/economy-update",
            canonical_url="https://keep.example.com/economy-update",
            url_host="keep.example.com",
            source_id="bbc-en",
            categories=["business"],
            lang="en",
            lang_confidence=0.99,
            lang_source="detected",
            title="Global markets rally",
            summary="Stocks rose sharply on Monday.",
            summary_source="rss",
            published_at=staged_hour,
            published_at_source="feed",
            first_seen_at=staged_hour,
            fetched_at=staged_hour + timedelta(minutes=1),
            staged_at=staged_hour + timedelta(minutes=2),
            content_hash="sha256:keep-body-hash",
            body_text="Central bank liquidity boosted semiconductor manufacturing stocks.",
            content_quality=3,
            ingest_path="live",
            bronze_pointer="s3://nse-bronze/keep.json",
            embedding=_unit_vector(0),
            embedding_model="intfloat/multilingual-e5-small",
            embedding_input="title_body",
            aliases=[
                UrlAliasInput(
                    alias_hash="h-keep",
                    url="https://keep.example.com/economy-update",
                    kind="raw",
                )
            ],
            pipeline_version="0.1.0",
        ),
    )
    staged_block = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id_block.article_id,
        path="live",
        staged_at=staged_hour,
        build_snapshot=lambda v: StagedArticleUpsert(
            article_id=id_block.article_id,
            published_day=id_block.published_day,
            version=v,
            raw_url="https://blocked.example.com/takedown-story",
            canonical_url="https://blocked.example.com/takedown-story",
            url_host="blocked.example.com",
            source_id="bbc-en",
            categories=["world"],
            lang="en",
            lang_confidence=0.98,
            lang_source="detected",
            title="Blocked story",
            summary="Should be skipped on rebuild.",
            summary_source="rss",
            published_at=staged_hour,
            published_at_source="feed",
            first_seen_at=staged_hour,
            fetched_at=staged_hour + timedelta(minutes=1),
            staged_at=staged_hour + timedelta(minutes=2),
            content_hash="sha256:block-body-hash",
            body_text="Removed content.",
            content_quality=3,
            ingest_path="live",
            bronze_pointer="s3://nse-bronze/block.json",
            embedding=_unit_vector(1),
            embedding_model="intfloat/multilingual-e5-small",
            embedding_input="title_body",
            aliases=[
                UrlAliasInput(
                    alias_hash="h-block",
                    url="https://blocked.example.com/takedown-story",
                    kind="raw",
                )
            ],
            pipeline_version="0.1.0",
        ),
    )

    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=local_settings.staging_bucket)
    indexer.index_staging_key(pg_conn, s3_client, staged_keep.staging_key)
    indexer.index_staging_key(pg_conn, s3_client, staged_block.staging_key)

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(pg_conn, s3_client, staged_hour)

    # Record original (article_id, version) for non-blocked article, then add takedown blocklist.
    add_blocklist_entry(pg_conn, "host", "blocked.example.com", reason="gdpr")
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT article_id, version FROM serve.articles WHERE article_id = %s;",
            (id_keep.article_id,),
        )
        original_rows = cur.fetchall()
    assert original_rows == [(id_keep.article_id, 1)]

    # Wipe serve.articles completely
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE serve.articles;")
        cur.execute("SELECT COUNT(*) FROM serve.articles;")
        assert cur.fetchone() == (0,)

    result = rebuild_serve_from_silver(
        pg_conn,
        iceberg_catalog,
        seed_config=seed_config,
        namespace=local_settings.iceberg_namespace,
        serve_retention_days=30,
        now=now_ref,
    )
    assert result.rows_rebuilt == 1
    assert result.skipped_blocked == 1
    assert result.rows_with_body_fts == 1

    with pg_conn.cursor() as cur:
        cur.execute("SELECT article_id, version FROM serve.articles;")
        assert cur.fetchall() == [(id_keep.article_id, 1)]
        # Verify full-fidelity body FTS is rebuilt
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE search_tsv @@ websearch_to_tsquery('public.english_unaccent', 'semiconductor');
            """
        )
        assert cur.fetchall() == [(id_keep.article_id,)]

    # API key still authenticates cleanly after serve rebuild
    auth = verify_api_key(pg_conn, api_key.raw_key)
    assert auth is not None
    assert auth.key_id == api_key.record.key_id


def test_restore_ctl_from_latest_s3_dump_recovers_api_keys_and_registry(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    created_key = create_api_key(pg_conn, owner="restore-owner")
    identity = resolve_or_create_article_identity(
        pg_conn,
        raw_url="https://restore.example.com/news-1",
        source_id="bbc-en",
        first_seen_at=datetime(2026, 11, 30, 8, 0, tzinfo=UTC),
    )

    dump_result = dump_ctl_schema_to_s3(
        local_settings.database_url,
        s3_client,
        lake_bucket=local_settings.lake_bucket,
        now=datetime(2026, 11, 30, 3, 5, tzinfo=UTC),
        dump_runner=_pg16_dump_ctl,
    )
    assert dump_result.key.startswith("ctl-dumps/")

    # Simulate loss of ctl rows
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("DELETE FROM ctl.url_aliases;")
        cur.execute("DELETE FROM ctl.article_registry;")
        cur.execute("DELETE FROM ctl.api_keys;")

    assert verify_api_key(pg_conn, created_key.raw_key) is None

    # Restore via CLI `nse-admin restore ctl --json`
    monkeypatch.setenv("NSE_DATABASE_URL", local_settings.database_url)
    monkeypatch.setenv("NSE_LAKE_BUCKET", local_settings.lake_bucket)
    monkeypatch.setenv("NSE_AWS_ENDPOINT_URL", local_settings.aws_endpoint_url or "")
    exit_code = admin_main(["restore", "ctl", "--json"])
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["restored"] is True
    assert payload["key"] == dump_result.key

    # Verify API key and article_registry are restored
    auth = verify_api_key(pg_conn, created_key.raw_key)
    assert auth is not None
    assert auth.key_id == created_key.record.key_id

    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT article_id FROM ctl.article_registry WHERE article_id = %s;",
            (identity.article_id,),
        )
        assert cur.fetchone() == (identity.article_id,)
