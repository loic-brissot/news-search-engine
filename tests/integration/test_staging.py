"""Integration tests for staging commit point, intent state machine, and sweeper (TASK-7)."""

from __future__ import annotations

import time
from datetime import UTC, date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from botocore.exceptions import ClientError

from nse.config import Settings
from nse.contracts import (
    EMBEDDING_DIM,
    IndexMessage,
    IngestPath,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
    parse_s3_event_records,
)
from nse.db.migrate import apply_migrations
from nse.staging import (
    StagingInProgressError,
    allocate_staging_intent,
    build_staging_key,
    confirm_staging_intent,
    get_staged_intent,
    put_staged_snapshot,
    read_staged_snapshot,
    stage_snapshot,
    sweep_stale_intents,
    utc_hour_floor,
)
from nse.urls import ArticleIdentity, resolve_or_create_article_identity

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


def _make_upsert(
    identity: ArticleIdentity,
    *,
    version: int,
    staged_at: datetime,
    ingest_path: IngestPath = "live",
    title: str = "Headline",
    content_quality: int = 2,
    body_text: str | None = None,
) -> StagedArticleUpsert:
    return StagedArticleUpsert(
        article_id=identity.article_id,
        version=version,
        published_day=identity.published_day,
        ingest_path=ingest_path,
        source_id="bbc-news",
        raw_url=identity.normalized_url,
        url_host="www.bbc.co.uk",
        lang="en",
        lang_confidence=0.95,
        lang_source="detected",
        title=title,
        summary="Publisher RSS summary.",
        summary_source="rss",
        published_at=identity.first_seen_at,
        published_at_source="feed",
        first_seen_at=identity.first_seen_at,
        staged_at=staged_at,
        content_quality=content_quality,  # type: ignore[arg-type]
        body_text=body_text,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=www.bbc.co.uk/dt=2026-11-29/1.gz",
        embedding_model="multilingual-e5-small@rev1",
        embedding_input="title_body" if body_text else "title_summary",
        embedding=[0.05] * EMBEDDING_DIM,
        aliases=[
            UrlAliasInput(
                url=identity.normalized_url,
                alias_hash=identity.alias_hash,
                kind="raw",
            )
        ],
        pipeline_version="0.1.0",
    )


def _receive_index_messages(
    sqs: SQSClient,
    queue_url: str,
    *,
    timeout_s: float = 3.0,
) -> list[IndexMessage]:
    deadline = time.monotonic() + timeout_s
    parsed: list[IndexMessage] = []
    while time.monotonic() < deadline:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        messages = resp.get("Messages", [])
        if messages:
            for msg in messages:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
                parsed.extend(parse_s3_event_records(msg["Body"]))
            if parsed:
                return parsed
        time.sleep(0.1)
    return parsed


def test_migration_0003_table_indexes_and_idempotency(
    pg_conn: psycopg.Connection[Any],
) -> None:
    assert apply_migrations(pg_conn) == []

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, name
            FROM ctl.schema_migrations
            WHERE version = '0003';
            """
        )
        assert cur.fetchone() == ("0003", "staged_log")

        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'ops'
              AND table_name = 'staged_log';
            """
        )
        assert cur.fetchone() == ("staged_log",)

        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ops'
              AND tablename = 'staged_log'
              AND indexname IN (
                  'idx_staged_log_state_created_at',
                  'idx_staged_log_hour_state',
                  'idx_staged_log_article_id_version'
              )
            ORDER BY indexname;
            """
        )
        assert [row[0] for row in cur.fetchall()] == [
            "idx_staged_log_article_id_version",
            "idx_staged_log_hour_state",
            "idx_staged_log_state_created_at",
        ]


def test_stage_snapshot_happy_path_s3_sqs_and_write_once(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    first_seen = datetime(2026, 11, 29, 17, 0, 0, tzinfo=UTC)
    # Non-UTC staged_at: 2026-11-29T23:30:00-02:00 == 2026-11-30T01:30:00Z.
    staged_at = datetime(2026, 11, 29, 23, 30, 0, tzinfo=timezone(timedelta(hours=-2)))

    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/story-1",
        source_id="bbc-news",
        first_seen_at=first_seen,
    )

    result = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=staged_at,
        build_snapshot=lambda version: _make_upsert(
            identity,
            version=version,
            staged_at=staged_at,
        ),
        set_phase2_pending=True,
        feed_fingerprint="fp-v1",
    )

    expected_key = f"staging/v1/path=live/dt=2026-11-30/hour=01/{identity.article_id}-1.json.gz"
    assert result.version == 1
    assert result.staging_key == expected_key
    assert result.intent.staging_key == expected_key
    assert result.intent.hour == datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    assert pg_conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE

    # Verify ops.staged_log via consumer helper.
    record = get_staged_intent(pg_conn, expected_key)
    assert record is not None
    assert record.staging_key == expected_key
    assert record.article_id == identity.article_id
    assert record.version == 1
    assert record.hour == datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    assert record.path == "live"
    assert record.state == "written"
    assert record.written_at is not None

    # Verify ctl.article_registry state.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, last_staged_key, inflight_staging_key, phase2_state, feed_fingerprint
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        assert cur.fetchone() == (1, expected_key, None, "pending", "fp-v1")

    # Verify object in S3 can be read back and has gzip/json metadata.
    head = s3_client.head_object(Bucket=local_settings.staging_bucket, Key=expected_key)
    assert head["ContentType"] == "application/json"
    assert head["ContentEncoding"] == "gzip"
    loaded = read_staged_snapshot(s3_client, local_settings.staging_bucket, expected_key)
    assert loaded == result.snapshot

    # Verify real moto S3 -> SQS event landed on nse-index-live.
    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    events = _receive_index_messages(sqs_client, live_url)
    assert len(events) == 1
    assert events[0].bucket == local_settings.staging_bucket
    assert events[0].staging_key == expected_key
    assert events[0].ingest_path == "live"

    # Verify write-once enforcement: putting the exact same key again with IfNoneMatch="*" fails.
    with pytest.raises(ClientError) as exc_info:
        put_staged_snapshot(
            s3_client,
            bucket=local_settings.staging_bucket,
            staging_key=expected_key,
            snapshot=result.snapshot,
        )
    status_code = exc_info.value.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    error_code = exc_info.value.response.get("Error", {}).get("Code")
    assert status_code == 412 or error_code == "PreconditionFailed"


def test_no_transaction_open_during_s3_put_and_intent_committed_before_put(
    db_url: str,
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
) -> None:
    staged_at = datetime(2026, 11, 29, 18, 12, 0, tzinfo=UTC)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/tx-isolation-check",
        source_id="bbc-news",
        first_seen_at=staged_at,
    )

    observed: dict[str, Any] = {}

    class SpyS3:
        def put_object(self, **kwargs: Any) -> Any:
            observed["tx_status_during_put"] = pg_conn.info.transaction_status
            key = str(kwargs["Key"])

            # A completely separate Postgres connection MUST already see the committed
            # `intended` row and `inflight_staging_key` BEFORE the S3 PUT executes,
            # while `feed_fingerprint` must NOT yet be persisted before Tx2 confirms.
            with psycopg.connect(db_url) as observer_conn:
                intent_row = get_staged_intent(observer_conn, key)
                observed["intent_before_put"] = intent_row
                with observer_conn.transaction(), observer_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT version, last_staged_key, inflight_staging_key, feed_fingerprint
                        FROM ctl.article_registry
                        WHERE article_id = %s;
                        """,
                        (identity.article_id,),
                    )
                    observed["registry_before_put"] = cur.fetchone()

            return s3_client.put_object(**kwargs)

    result = stage_snapshot(
        pg_conn,
        SpyS3(),
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=staged_at,
        build_snapshot=lambda v: _make_upsert(identity, version=v, staged_at=staged_at),
        feed_fingerprint="fp-tx2-only",
    )

    assert observed["tx_status_during_put"] == psycopg.pq.TransactionStatus.IDLE
    intent_before_put = observed["intent_before_put"]
    assert intent_before_put is not None
    assert intent_before_put.state == "intended"
    assert intent_before_put.written_at is None
    assert observed["registry_before_put"] == (1, None, result.staging_key, None)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT feed_fingerprint FROM ctl.article_registry WHERE article_id = %s;",
            (identity.article_id,),
        )
        assert cur.fetchone() == ("fp-tx2-only",)

    # Also verify calling stage_snapshot inside an open Postgres transaction is rejected.
    with pg_conn.transaction(), pytest.raises(RuntimeError, match="expected IDLE"):
        stage_snapshot(
            pg_conn,
            s3_client,
            bucket=local_settings.staging_bucket,
            article_id=identity.article_id,
            path="live",
            staged_at=staged_at,
            build_snapshot=lambda v: _make_upsert(identity, version=v, staged_at=staged_at),
        )


def test_contention_staging_in_progress_does_not_burn_version(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
) -> None:
    staged_at = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    identity_a = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/contested-a",
        source_id="bbc-news",
        first_seen_at=staged_at,
    )
    identity_b = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/independent-b",
        source_id="bbc-news",
        first_seen_at=staged_at,
    )

    # Writer 1 allocates an intent (leaves it `intended`).
    intent_a1 = allocate_staging_intent(
        pg_conn,
        article_id=identity_a.article_id,
        path="live",
        staged_at=staged_at,
    )
    assert intent_a1.version == 1

    # Writer 2 for the same article must back off as staging_in_progress without burning a version.
    with pytest.raises(StagingInProgressError) as exc_info:
        stage_snapshot(
            pg_conn,
            s3_client,
            bucket=local_settings.staging_bucket,
            article_id=identity_a.article_id,
            path="live",
            staged_at=staged_at + timedelta(seconds=10),
            build_snapshot=lambda v: _make_upsert(identity_a, version=v, staged_at=staged_at),
        )
    assert exc_info.value.code == "staging_in_progress"
    assert exc_info.value.article_id == identity_a.article_id
    assert exc_info.value.inflight_staging_key == intent_a1.staging_key
    assert pg_conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE

    # Verify version was NOT incremented and no second row exists in ops.staged_log.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, inflight_staging_key, last_staged_key
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (identity_a.article_id,),
        )
        assert cur.fetchone() == (1, intent_a1.staging_key, None)

        cur.execute(
            "SELECT count(*) FROM ops.staged_log WHERE article_id = %s;",
            (identity_a.article_id,),
        )
        assert cur.fetchone() == (1,)

    # An unresolved intent on article A does NOT block staging for article B.
    res_b = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity_b.article_id,
        path="live",
        staged_at=staged_at,
        build_snapshot=lambda v: _make_upsert(identity_b, version=v, staged_at=staged_at),
    )
    assert res_b.version == 1

    # Unknown article_id raises KeyError.
    with pytest.raises(KeyError):
        allocate_staging_intent(
            pg_conn,
            article_id="does-not-exist",
            path="live",
            staged_at=staged_at,
        )


def test_crash_after_put_before_tx2_sweeper_confirms_exactly_once(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
) -> None:
    staged_at = datetime(2026, 11, 29, 15, 20, 0, tzinfo=UTC)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/crash-after-put",
        source_id="bbc-news",
        first_seen_at=staged_at,
    )

    # Step 1: Tx1 allocates intent.
    intent = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=staged_at,
    )
    # Step 2: S3 PUT succeeds, then worker crashes BEFORE Tx2!
    snapshot = _make_upsert(identity, version=intent.version, staged_at=staged_at)
    put_staged_snapshot(
        s3_client,
        bucket=local_settings.staging_bucket,
        staging_key=intent.staging_key,
        snapshot=snapshot,
    )

    before = get_staged_intent(pg_conn, intent.staging_key)
    assert before is not None
    assert before.state == "intended"
    assert before.written_at is None

    # Sweeper before stale threshold leaves the fresh intent alone.
    early_sweep = sweep_stale_intents(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(minutes=5),
        now=before.created_at + timedelta(minutes=2),
    )
    assert early_sweep.inspected == 0
    assert early_sweep.confirmed == 0
    assert early_sweep.abandoned == 0

    # Spy on head_object to ensure no Postgres transaction is open during S3 probe.
    tx_statuses_during_head: list[psycopg.pq.TransactionStatus] = []

    class SpyHeadS3:
        def head_object(self, *, Bucket: str, Key: str) -> Any:
            tx_statuses_during_head.append(pg_conn.info.transaction_status)
            return s3_client.head_object(Bucket=Bucket, Key=Key)

    sweep_time = before.created_at + timedelta(minutes=6)
    first_sweep = sweep_stale_intents(
        pg_conn,
        SpyHeadS3(),
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(minutes=5),
        now=sweep_time,
    )
    assert tx_statuses_during_head == [psycopg.pq.TransactionStatus.IDLE]
    assert first_sweep.inspected == 1
    assert first_sweep.confirmed == 1
    assert first_sweep.abandoned == 0
    assert first_sweep.confirmed_keys == (intent.staging_key,)
    assert first_sweep.abandoned_keys == ()

    after = get_staged_intent(pg_conn, intent.staging_key)
    assert after is not None
    assert after.state == "written"
    assert after.written_at == sweep_time

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, last_staged_key, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        assert cur.fetchone() == (1, intent.staging_key, None)

        cur.execute(
            "SELECT count(*) FROM ops.staged_log WHERE article_id = %s AND state = 'written';",
            (identity.article_id,),
        )
        assert cur.fetchone() == (1,)

    # Running sweeper or confirm_staging_intent again is a no-op (counts exactly once).
    second_sweep = sweep_stale_intents(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(0),
    )
    assert second_sweep.inspected == 0
    assert second_sweep.confirmed == 0
    assert second_sweep.abandoned == 0
    assert (
        confirm_staging_intent(
            pg_conn,
            staging_key=intent.staging_key,
            article_id=identity.article_id,
        )
        is False
    )


def test_crash_before_put_sweeper_abandons_and_redelivery_allocates_fresh_version(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
) -> None:
    staged_at = datetime(2026, 11, 29, 16, 5, 0, tzinfo=UTC)
    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/crash-before-put",
        source_id="bbc-news",
        first_seen_at=staged_at,
    )

    # Tx1 allocates v1, then worker crashes BEFORE calling S3 PUT.
    intent_v1 = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=staged_at,
    )
    assert intent_v1.version == 1

    # Sweeper sees no object in S3 -> marks v1 `abandoned` and clears inflight_staging_key.
    sweep = sweep_stale_intents(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(0),
    )
    assert sweep.inspected == 1
    assert sweep.confirmed == 0
    assert sweep.abandoned == 1
    assert sweep.abandoned_keys == (intent_v1.staging_key,)

    v1_record = get_staged_intent(pg_conn, intent_v1.staging_key)
    assert v1_record is not None
    assert v1_record.state == "abandoned"
    assert v1_record.written_at is None

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, last_staged_key, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        # Version is NOT decremented (1 remains consumed; gap allowed); inflight cleared.
        assert cur.fetchone() == (1, None, None)

    # Redelivered input stages cleanly at version 2 (strictly increasing).
    retry_at = staged_at + timedelta(minutes=7)
    result_v2 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=retry_at,
        build_snapshot=lambda v: _make_upsert(identity, version=v, staged_at=retry_at),
    )
    assert result_v2.version == 2
    assert result_v2.staging_key == build_staging_key("live", retry_at, identity.article_id, 2)

    v2_record = get_staged_intent(pg_conn, result_v2.staging_key)
    assert v2_record is not None
    assert v2_record.state == "written"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, last_staged_key, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        assert cur.fetchone() == (2, result_v2.staging_key, None)


def test_sweeper_hour_filter_scopes_to_single_hour(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
) -> None:
    h1_time = datetime(2026, 11, 29, 10, 15, 0, tzinfo=UTC)
    h2_time = datetime(2026, 11, 29, 11, 45, 0, tzinfo=UTC)

    art1 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/hour-1",
        source_id="bbc-news",
        first_seen_at=h1_time,
    )
    art2 = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/hour-2",
        source_id="bbc-news",
        first_seen_at=h2_time,
    )

    intent1 = allocate_staging_intent(
        pg_conn, article_id=art1.article_id, path="live", staged_at=h1_time
    )
    intent2 = allocate_staging_intent(
        pg_conn, article_id=art2.article_id, path="live", staged_at=h2_time
    )

    # Sweep only hour 10:00 UTC.
    sweep_h1 = sweep_stale_intents(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(0),
        hour=utc_hour_floor(h1_time),
    )
    assert sweep_h1.inspected == 1
    assert sweep_h1.abandoned == 1
    assert sweep_h1.abandoned_keys == (intent1.staging_key,)

    rec1 = get_staged_intent(pg_conn, intent1.staging_key)
    rec2 = get_staged_intent(pg_conn, intent2.staging_key)
    assert rec1 is not None and rec1.state == "abandoned"
    assert rec2 is not None and rec2.state == "intended"


def test_strictly_increasing_versions_with_gaps_and_tombstone_delete(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    t1 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 11, 29, 12, 5, 0, tzinfo=UTC)
    t3 = datetime(2026, 11, 29, 12, 15, 0, tzinfo=UTC)
    t4 = datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC)

    identity = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/articles/version-sequence",
        source_id="bbc-news",
        first_seen_at=t1,
    )

    # v1: live Phase 1 upsert.
    r1 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t1,
        build_snapshot=lambda v: _make_upsert(identity, version=v, staged_at=t1, title="Phase 1"),
    )
    assert r1.version == 1

    # v2: crash before PUT -> abandoned gap!
    intent_v2 = allocate_staging_intent(
        pg_conn,
        article_id=identity.article_id,
        path="live",
        staged_at=t2,
    )
    assert intent_v2.version == 2
    sweep_stale_intents(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        stale_after=timedelta(0),
    )

    # v3: backfill Phase 2 enriched upsert.
    r3 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="backfill",
        staged_at=t3,
        build_snapshot=lambda v: _make_upsert(
            identity,
            version=v,
            staged_at=t3,
            ingest_path="backfill",
            title="Phase 2 enriched",
            content_quality=3,
            body_text="A" * 250,
        ),
    )
    assert r3.version == 3

    backfill_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_backfill)[
        "QueueUrl"
    ]
    backfill_events = _receive_index_messages(sqs_client, backfill_url)
    assert any(
        ev.staging_key == r3.staging_key and ev.ingest_path == "backfill" for ev in backfill_events
    )

    # v4: tombstone delete (op = "delete").
    r4 = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=t4,
        build_snapshot=lambda v: StagedArticleDelete(
            article_id=identity.article_id,
            version=v,
            published_day=identity.published_day,
            staged_at=t4,
            superseded_by="survivor-id-123",
            reason="collision_merge",
            pipeline_version="0.1.0",
        ),
    )
    assert r4.version == 4
    loaded_tombstone = read_staged_snapshot(
        s3_client, local_settings.staging_bucket, r4.staging_key
    )
    assert isinstance(loaded_tombstone, StagedArticleDelete)
    assert loaded_tombstone.op == "delete"
    assert loaded_tombstone.version == 4
    assert loaded_tombstone.superseded_by == "survivor-id-123"
    assert loaded_tombstone.published_day == date(2026, 11, 29)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, state
            FROM ops.staged_log
            WHERE article_id = %s
            ORDER BY version ASC;
            """,
            (identity.article_id,),
        )
        assert cur.fetchall() == [
            (1, "written"),
            (2, "abandoned"),
            (3, "written"),
            (4, "written"),
        ]

        cur.execute(
            """
            SELECT version, last_staged_key, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (identity.article_id,),
        )
        assert cur.fetchone() == (4, r4.staging_key, None)
