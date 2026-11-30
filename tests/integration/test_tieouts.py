"""Integration tests for hourly tie-outs T1-T4 and automatic T2 serving replay (TASK-32)."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import psycopg
from pyiceberg.catalog import Catalog

from nse.config import Settings
from nse.contracts import EMBEDDING_DIM, StagedArticleUpsert
from nse.db.partitions import ensure_upcoming_partitions
from nse.lake import LakeCommitter
from nse.reconciliation import (
    has_recon_divergence,
    load_recent_tieouts,
    mark_emitted_sent,
    purge_expired_reconciliation_logs,
    record_emitted_in_tx,
    record_lake_applied_batch,
)
from nse.reconciliation.logs import LakeAppliedRow
from nse.seeds import load_seed_config
from nse.staging import stage_snapshot
from nse.urls import resolve_or_create_article_identity
from nse.workers.indexer import ArticleIndexer, index_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


def _unit_vector(hot_index: int) -> list[float]:
    vec = [0.0] * EMBEDDING_DIM
    vec[hot_index % EMBEDDING_DIM] = 1.0
    norm = math.sqrt(sum(v * v for v in vec))
    return [v / norm for v in vec]


def _drain_queue(sqs_client: SQSClient, queue_url: str) -> None:
    while True:
        resp = sqs_client.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        msgs = resp.get("Messages", [])
        if not msgs:
            break
        for msg in msgs:
            sqs_client.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=msg["ReceiptHandle"],
            )


def test_ac3_t2_divergence_and_automatic_serving_replay(
    local_settings: Settings,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
) -> None:
    """AC #3: Dropped snapshots trigger T2 divergence and automatic replay closes the gap."""
    seed_config = load_seed_config()
    ensure_upcoming_partitions(pg_conn)

    now = datetime(2026, 11, 30, 14, 0, tzinfo=UTC)
    target_hour = datetime(2026, 11, 30, 6, 0, tzinfo=UTC)  # 8h old (> 6h divergence cutoff)
    staged_at = target_hour + timedelta(minutes=15)

    live_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    backfill_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_backfill)[
        "QueueUrl"
    ]

    staged_keys: list[str] = []
    article_ids: list[str] = []
    for idx in range(7):
        url = f"https://www.bbc.co.uk/news/articles/tieout-t2-{idx}"
        identity = resolve_or_create_article_identity(
            pg_conn,
            raw_url=url,
            source_id="bbc-news",
            first_seen_at=staged_at,
        )

        def _build_snap(
            ver: int,
            *,
            _id: Any = identity,
            _idx: int = idx,
        ) -> StagedArticleUpsert:
            return StagedArticleUpsert(
                article_id=_id.article_id,
                version=ver,
                published_day=_id.published_day,
                ingest_path="live",
                source_id="bbc-news",
                raw_url=_id.normalized_url,
                url_host="www.bbc.co.uk",
                categories=["World"],
                lang="en",
                lang_confidence=0.98,
                lang_source="detected",
                title=f"Tie-out test article {_idx}",
                summary="Summary for T2 replay integration test.",
                summary_source="rss",
                published_at=staged_at,
                published_at_source="feed",
                first_seen_at=staged_at,
                staged_at=staged_at,
                content_quality=2,
                bronze_pointer=(
                    f"bronze/v1/kind=feed/source=bbc-news/dt=2026-11-30/feed-{_idx}.xml.gz"
                ),
                embedding=_unit_vector(_idx),
                embedding_model="intfloat/multilingual-e5-small",
                embedding_input="title_summary",
                pipeline_version="0.1.0",
            )

        res = stage_snapshot(
            pg_conn,
            s3_client,
            bucket=local_settings.staging_bucket,
            article_id=identity.article_id,
            path="live",
            staged_at=staged_at,
            build_snapshot=_build_snap,
        )
        staged_keys.append(res.staging_key)
        article_ids.append(identity.article_id)

    # Backdate staged_log.hour and written_at to target_hour (> 6h before `now`)
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ops.staged_log
            SET hour = %s,
                created_at = %s,
                written_at = %s
            WHERE staging_key = ANY(%s);
            """,
            (target_hour, staged_at, staged_at, staged_keys),
        )

    # Simulate the indexer dropping 6 of the 7 S3 notifications (only indexing article 0).
    _drain_queue(sqs_client, live_queue_url)
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    first_result = indexer.index_staging_key(pg_conn, s3_client, staged_keys[0])
    assert first_result.status == "applied"

    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )

    # Run reconciliation: T2 should detect 6 divergent (> 5 threshold -> recon_divergence=True)
    # and automatically replay the 6 missing staging keys to nse-index-live.
    reports = committer.run_reconciliation_once(
        pg_conn,
        hour=target_hour,
        now=now,
        sqs_client=sqs_client,
        index_live_queue_url=live_queue_url,
        index_backfill_queue_url=backfill_queue_url,
    )
    assert len(reports) == 1
    t2_before = reports[0].results["T2"]
    assert t2_before.total_keys == 7
    assert t2_before.terminal_count == 1
    assert t2_before.in_flight_count == 0
    assert t2_before.divergent_count == 6
    assert t2_before.recon_divergence is True
    assert t2_before.replayed_count == 6
    assert reports[0].replayed_t2_keys == 6

    # Drain the replayed SQS messages through ArticleIndexer
    batch = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=live_queue_url,
        backfill_queue_url=backfill_queue_url,
        max_messages=10,
        wait_time_seconds=0,
    )
    assert batch.applied == 6
    assert batch.failed == 0

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM serve.articles WHERE article_id = ANY(%s);",
            (article_ids,),
        )
        row = cur.fetchone()
        assert row is not None and int(row[0]) == 7

    # Re-evaluate T2: the gap is closed!
    reports_after = committer.run_reconciliation_once(
        pg_conn,
        hour=target_hour,
        now=now,
        sqs_client=sqs_client,
        index_live_queue_url=live_queue_url,
        index_backfill_queue_url=backfill_queue_url,
    )
    t2_after = reports_after[0].results["T2"]
    assert t2_after.total_keys == 7
    assert t2_after.terminal_count == 7
    assert t2_after.in_flight_count == 0
    assert t2_after.divergent_count == 0
    assert t2_after.recon_divergence is False
    assert reports_after[0].replayed_t2_keys == 0


def test_t1_t3_t4_end_to_end_and_24h_stats_retention(
    local_settings: Settings,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    iceberg_catalog: Catalog,
) -> None:
    """Verify T1, T3, T4 tie-outs, ops.tieout_results persistence, and 7-day purge."""
    now = datetime(2026, 11, 30, 14, 0, tzinfo=UTC)
    target_hour = datetime(2026, 11, 30, 5, 0, tzinfo=UTC)  # 9h old (> 6h)
    ts = target_hour + timedelta(minutes=10)

    # 1. Seed two articles in ctl.article_registry (one done, one stuck pending > 6h)
    id1 = resolve_or_create_article_identity(
        pg_conn,
        raw_url="https://www.bbc.co.uk/news/articles/tieout-all-1",
        source_id="bbc-news",
        first_seen_at=ts,
    )
    id2 = resolve_or_create_article_identity(
        pg_conn,
        raw_url="https://www.bbc.co.uk/news/articles/tieout-all-2",
        source_id="bbc-news",
        first_seen_at=ts,
    )
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.article_registry
            SET phase2_state = 'done',
                phase2_updated_at = %s,
                updated_at = %s,
                created_at = %s
            WHERE article_id = %s;
            """,
            (ts, ts, ts, id1.article_id),
        )
        cur.execute(
            """
            UPDATE ctl.article_registry
            SET phase2_state = 'pending',
                phase2_updated_at = %s,
                updated_at = %s,
                created_at = %s
            WHERE article_id = %s;
            """,
            (ts, ts, ts, id2.article_id),
        )

    # 2. T1 emitted_log: one terminal (written staged_log), one unacked 'emitted' (in-flight),
    # and one 'sent' with no staged/outcome (divergent).
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        record_emitted_in_tx(
            cur,
            emitted_key="emit-terminal",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
            emitted_at=ts,
            article_id=id1.article_id,
            raw_url=id1.normalized_url,
        )
        record_emitted_in_tx(
            cur,
            emitted_key="emit-inflight",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
            emitted_at=ts,
            raw_url="https://www.bbc.co.uk/news/articles/unacked",
        )
        record_emitted_in_tx(
            cur,
            emitted_key="emit-divergent",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
            emitted_at=ts,
            raw_url="https://www.bbc.co.uk/news/articles/lost",
        )
    mark_emitted_sent(pg_conn, "emit-terminal", sqs_message_id="m1", sent_at=ts)
    mark_emitted_sent(pg_conn, "emit-divergent", sqs_message_id="m2", sent_at=ts)

    # Stage id1 (written) with emitted_key='emit-terminal', plus id2 (written) missing from lake.
    res1 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id1.article_id,
        path="live",
        staged_at=ts,
        build_snapshot=lambda ver: StagedArticleUpsert(
            article_id=id1.article_id,
            version=ver,
            published_day=id1.published_day,
            ingest_path="live",
            source_id="bbc-news",
            raw_url=id1.normalized_url,
            url_host="www.bbc.co.uk",
            categories=["World"],
            lang="en",
            lang_confidence=0.98,
            lang_source="detected",
            title="Article 1",
            summary="Summary 1",
            summary_source="rss",
            published_at=ts,
            published_at_source="feed",
            first_seen_at=ts,
            staged_at=ts,
            content_quality=2,
            bronze_pointer="bronze/v1/kind=feed/source=bbc-news/dt=2026-11-30/feed-1.xml.gz",
            embedding=_unit_vector(1),
            embedding_model="intfloat/multilingual-e5-small",
            embedding_input="title_summary",
            pipeline_version="0.1.0",
        ),
        emitted_key="emit-terminal",
    )
    res2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=id2.article_id,
        path="live",
        staged_at=ts,
        build_snapshot=lambda ver: StagedArticleUpsert(
            article_id=id2.article_id,
            version=ver,
            published_day=id2.published_day,
            ingest_path="live",
            source_id="bbc-news",
            raw_url=id2.normalized_url,
            url_host="www.bbc.co.uk",
            categories=["World"],
            lang="en",
            lang_confidence=0.98,
            lang_source="detected",
            title="Article 2",
            summary="Summary 2",
            summary_source="rss",
            published_at=ts,
            published_at_source="feed",
            first_seen_at=ts,
            staged_at=ts,
            content_quality=2,
            bronze_pointer="bronze/v1/kind=feed/source=bbc-news/dt=2026-11-30/feed-2.xml.gz",
            embedding=_unit_vector(2),
            embedding_model="intfloat/multilingual-e5-small",
            embedding_input="title_summary",
            pipeline_version="0.1.0",
        ),
    )
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ops.staged_log
            SET hour = %s,
                created_at = %s,
                written_at = %s
            WHERE staging_key = ANY(%s);
            """,
            (target_hour, ts, ts, [res1.staging_key, res2.staging_key]),
        )

    # Commit hour to Iceberg so watermark advances to target_hour, then keep only id1 in
    # ops.lake_applied_log to verify id2 is flagged divergent on T3.
    committer = LakeCommitter(
        catalog=iceberg_catalog,
        staging_bucket=local_settings.staging_bucket,
        namespace=local_settings.iceberg_namespace,
    )
    committer.commit_hour(pg_conn, s3_client, target_hour, now=now)
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM ops.lake_applied_log
            WHERE table_name = 'articles' AND staging_key = %s;
            """,
            (res2.staging_key,),
        )
    # Re-verify id1 is recorded
    record_lake_applied_batch(
        pg_conn,
        table_name="articles",
        hour=target_hour,
        rows=[LakeAppliedRow(staging_key=res1.staging_key, article_id=id1.article_id, version=1)],
        applied_at=ts,
    )

    reports = committer.run_reconciliation_once(pg_conn, hour=target_hour, now=now)
    assert len(reports) == 1
    results = reports[0].results

    # T1: 3 keys -> 1 terminal (emit-terminal), 1 in_flight (emit-inflight), 1 divergent
    assert results["T1"].total_keys == 3
    assert results["T1"].terminal_count == 1
    assert results["T1"].in_flight_count == 1
    assert results["T1"].divergent_count == 1
    assert results["T1"].recon_divergence is False

    # T3: 2 keys -> 1 terminal (id1), 1 divergent (id2)
    assert results["T3"].total_keys == 2
    assert results["T3"].terminal_count == 1
    assert results["T3"].in_flight_count == 0
    assert results["T3"].divergent_count == 1

    # T4: 2 keys -> 1 terminal (id1 done), 1 divergent (id2 pending > 6h)
    assert results["T4"].total_keys == 2
    assert results["T4"].terminal_count == 1
    assert results["T4"].in_flight_count == 0
    assert results["T4"].divergent_count == 1

    # Persisted for /v1/stats last 24h
    loaded = load_recent_tieouts(pg_conn, hours=24, now=now)
    assert len(loaded) == 4
    assert has_recon_divergence(loaded) is False

    # 7-day purge cleans up ops.tieout_results
    purge_report = purge_expired_reconciliation_logs(
        pg_conn,
        now=now + timedelta(days=8),
    )
    assert purge_report.tieout_results_deleted == 4
    assert load_recent_tieouts(pg_conn, hours=24, now=now) == []
