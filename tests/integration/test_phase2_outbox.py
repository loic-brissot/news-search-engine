"""Integration tests for Phase 2 outbox, sweeper, dedup, +24h re-check, and FeedPoller (TASK-24)."""

from __future__ import annotations

import threading
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import httpx
import psycopg
import pytest

from nse.config import Settings
from nse.contracts.messages import ArticleFetchMessage, ProcessMessage
from nse.db.migrate import apply_migrations
from nse.embeddings import E5Embedder, get_embedder
from nse.seeds import SeedConfig, load_seed_config
from nse.staging import (
    allocate_staging_intent,
    complete_phase2_fetch,
    compute_body_content_hash,
    get_staged_intent,
    stage_snapshot,
    sweep_phase2_outbox,
)
from nse.urls import resolve_or_create_article_identity
from nse.workers.feed_poller import FeedPoller
from nse.workers.processor import (
    Phase1Processor,
    build_phase1_snapshot,
    handle_phase2_body_check,
    process_article_page_dedup,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _drain_fetch_messages(sqs: SQSClient, queue_url: str) -> list[ArticleFetchMessage]:
    received: list[ArticleFetchMessage] = []
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        batch = resp.get("Messages", [])
        if not batch:
            break
        for raw in batch:
            sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=raw["ReceiptHandle"])
            received.append(ArticleFetchMessage.model_validate_json(raw["Body"]))
    return received


def _make_feed_message(raw_url: str, **overrides: Any) -> ProcessMessage:
    base: dict[str, Any] = {
        "kind": "feed_item",
        "source_id": "bbc-news",
        "raw_url": raw_url,
        "bronze_pointer": (
            "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/deadbeef.gz"
        ),
        "feed_url": "https://feeds.bbci.co.uk/news/world/rss.xml",
        "feed_guid": f"{raw_url}#guid",
        "title": "European grid ministers announce cross-border energy pact",
        "summary": "Ministers commit to grid interconnectors and offshore wind hubs.",
        "published_at": datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 11, 29, 14, 10, 0, tzinfo=UTC),
        "categories": ["Energy", "Europe"],
        "feed_lang": "en",
        "discovered_at": datetime(2026, 11, 29, 14, 20, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return ProcessMessage(**base)


def test_migration_0010_phase2_outbox_columns_constraints_and_indexes(
    pg_conn: psycopg.Connection[Any],
) -> None:
    assert apply_migrations(pg_conn) == []

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, name
            FROM ctl.schema_migrations
            WHERE version = '0010';
            """
        )
        assert cur.fetchone() == ("0010", "phase2_outbox")

        cur.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'ctl'
              AND table_name = 'article_registry'
              AND column_name IN (
                  'phase2_due_at',
                  'phase2_enqueued_at',
                  'phase2_updated_at',
                  'phase2_recheck_done',
                  'last_body_content_hash',
                  'source_id',
                  'raw_url'
              )
            ORDER BY column_name;
            """
        )
        assert [row[0] for row in cur.fetchall()] == [
            "last_body_content_hash",
            "phase2_due_at",
            "phase2_enqueued_at",
            "phase2_recheck_done",
            "phase2_updated_at",
            "raw_url",
            "source_id",
        ]

        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ctl'
              AND tablename = 'article_registry'
              AND indexname IN (
                  'idx_article_registry_phase2_state_updated_at',
                  'idx_article_registry_phase2_due_at'
              )
            ORDER BY indexname;
            """
        )
        assert [row[0] for row in cur.fetchall()] == [
            "idx_article_registry_phase2_due_at",
            "idx_article_registry_phase2_state_updated_at",
        ]

        # Every lifecycle state in the expanded CHECK constraint is accepted.
        now = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
        for state in (
            None,
            "none",
            "pending",
            "enqueued",
            "done",
            "recheck_enqueued",
            "frozen",
            "skipped",
        ):
            art_id = f"art-state-{state or 'null'}"
            cur.execute(
                """
                INSERT INTO ctl.article_registry (
                    article_id, published_day, first_seen_at, source_id, raw_url, phase2_state
                )
                VALUES (%s, %s, %s, 'bbc-news', %s, %s);
                """,
                (art_id, now.date(), now, f"https://www.bbc.co.uk/news/{art_id}", state),
            )


def test_ac1_crash_between_phase1_staging_and_enqueue_is_recovered_by_sweeper(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #1: Crash after Tx2 ('written', 'pending') recovers; 'intended' rows are not sent."""
    fetch_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)[
        "QueueUrl"
    ]
    t1 = datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC)

    # 1. Simulate crash right after Tx2 confirms 'written', before SQS send succeeds.
    class CrashingSQS:
        def send_message(self, *, QueueUrl: str, MessageBody: str) -> Any:
            raise RuntimeError("simulated crash before nse-article-fetch enqueue")

    crashing_processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        sqs_client=CrashingSQS(),
        article_fetch_queue_url=fetch_queue_url,
    )
    msg_crashed = _make_feed_message("https://www.bbc.co.uk/news/articles/crash-after-tx2")
    with pytest.raises(RuntimeError, match="simulated crash"):
        crashing_processor.process_feed_item(pg_conn, s3_client, msg_crashed, now=t1)

    assert _drain_fetch_messages(sqs_client, fetch_queue_url) == []

    # 2. Also create an unresolved Tx1 ('intended' only, NOT 'written') which must NOT enqueue.
    intended_url = "https://www.bbc.co.uk/news/articles/still-intended"
    intended_identity = resolve_or_create_article_identity(
        pg_conn,
        intended_url,
        source_id="bbc-news",
        first_seen_at=t1,
    )
    intended_intent = allocate_staging_intent(
        pg_conn,
        article_id=intended_identity.article_id,
        path="live",
        staged_at=t1,
        set_phase2_pending=True,
        source_id="bbc-news",
        raw_url=intended_identity.normalized_url,
    )
    assert get_staged_intent(pg_conn, intended_intent.staging_key) is not None

    # 3. Run sweeper: recovers the 'written' crashed article, ignores the 'intended' article.
    t_sweep = t1 + timedelta(seconds=30)
    report = sweep_phase2_outbox(pg_conn, sqs_client, fetch_queue_url, now=t_sweep)

    assert report.inspected_pending == 1
    assert report.enqueued_pending == 1
    assert report.total_sent == 1

    msgs = _drain_fetch_messages(sqs_client, fetch_queue_url)
    assert len(msgs) == 1
    assert msgs[0].raw_url == "https://www.bbc.co.uk/news/articles/crash-after-tx2"
    assert msgs[0].source_id == "bbc-news"
    assert msgs[0].host == "www.bbc.co.uk"
    assert msgs[0].recheck is False

    crashed_id = msgs[0].article_id
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT phase2_state, phase2_enqueued_at, phase2_updated_at
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (crashed_id,),
        )
        assert cur.fetchone() == ("enqueued", t_sweep, t_sweep)

        cur.execute(
            """
            SELECT phase2_state, phase2_enqueued_at
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (intended_identity.article_id,),
        )
        assert cur.fetchone() == ("pending", None)


def test_ac2_stale_pending_5m_and_stale_enqueued_2h_are_resent_while_fresh_are_not(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #2: Pending > 5m (written) and enqueued > 2h re-send; fresh < 2h enqueued do not."""
    fetch_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)[
        "QueueUrl"
    ]
    t0 = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )

    # 1. Pending > 5 minutes with written intent (processor ran without enqueue)
    r_pending_stale = processor.process_feed_item(
        pg_conn,
        s3_client,
        _make_feed_message("https://www.bbc.co.uk/news/articles/pending-stale-6m"),
        now=t0,
        enqueue_phase2=False,
    )
    assert r_pending_stale.article_id is not None
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.article_registry
            SET phase2_updated_at = %s
            WHERE article_id = %s;
            """,
            (t0 - timedelta(minutes=6), r_pending_stale.article_id),
        )

    # 2. Enqueued > 2 hours ago -> stale, must re-send
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.article_registry (
                article_id, published_day, first_seen_at, source_id, raw_url,
                phase2_state, phase2_enqueued_at, phase2_updated_at
            )
            VALUES (
                'art-enqueued-2h', %s, %s, 'bbc-news',
                'https://www.bbc.co.uk/news/articles/enqueued-2h',
                'enqueued', %s, %s
            );
            """,
            (t0.date(), t0, t0 - timedelta(hours=2, minutes=5), t0 - timedelta(hours=2, minutes=5)),
        )

        # 3. Fresh enqueued < 2 hours ago -> must NOT re-send
        cur.execute(
            """
            INSERT INTO ctl.article_registry (
                article_id, published_day, first_seen_at, source_id, raw_url,
                phase2_state, phase2_enqueued_at, phase2_updated_at
            )
            VALUES (
                'art-enqueued-fresh', %s, %s, 'bbc-news',
                'https://www.bbc.co.uk/news/articles/enqueued-fresh',
                'enqueued', %s, %s
            );
            """,
            (t0.date(), t0, t0 - timedelta(minutes=45), t0 - timedelta(minutes=45)),
        )

    report = sweep_phase2_outbox(pg_conn, sqs_client, fetch_queue_url, now=t0)
    assert report.enqueued_pending == 1
    assert report.stale_pending == 1
    assert report.re_enqueued_stale == 1
    assert report.total_sent == 2

    msgs = _drain_fetch_messages(sqs_client, fetch_queue_url)
    assert {m.article_id for m in msgs} == {r_pending_stale.article_id, "art-enqueued-2h"}
    assert all(m.recheck is False for m in msgs)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT phase2_state, phase2_enqueued_at
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (r_pending_stale.article_id,),
        )
        assert cur.fetchone() == ("enqueued", t0)
        cur.execute(
            """
            SELECT phase2_enqueued_at
            FROM ctl.article_registry
            WHERE article_id = 'art-enqueued-2h';
            """
        )
        assert cur.fetchone() == (t0,)
        cur.execute(
            """
            SELECT phase2_enqueued_at
            FROM ctl.article_registry
            WHERE article_id = 'art-enqueued-fresh';
            """
        )
        assert cur.fetchone() == (t0 - timedelta(minutes=45),)


def test_ac3_duplicate_fetch_with_unchanged_content_hash_creates_no_new_version(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #3: Duplicate fetch with identical body content_hash creates no new version."""
    fetch_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)[
        "QueueUrl"
    ]
    t1 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(minutes=2)
    t3 = t1 + timedelta(minutes=5)

    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        sqs_client=sqs_client,
        article_fetch_queue_url=fetch_queue_url,
    )
    feed_msg = _make_feed_message("https://www.bbc.co.uk/news/articles/dup-body-story")
    p1 = processor.process_feed_item(pg_conn, s3_client, feed_msg, now=t1)
    assert p1.status == "staged"
    assert p1.article_id is not None
    assert p1.version == 1

    # Stage initial Phase 2 enrichment (version 2) and record completion with body content_hash.
    body_text = "European energy ministers signed an agreement to expand offshore wind grids. " * 8
    body_hash = compute_body_content_hash(body_text)
    identity = resolve_or_create_article_identity(
        pg_conn,
        feed_msg.raw_url,
        source_id="bbc-news",
        first_seen_at=t1,
    )
    publisher = seed_config.get_publisher("bbc-news")
    stage_snapshot(
        pg_conn,
        s3_client,
        bucket=local_settings.staging_bucket,
        article_id=p1.article_id,
        path="live",
        staged_at=t2,
        build_snapshot=lambda v: build_phase1_snapshot(
            version=v,
            identity=identity,
            publisher=publisher,
            title="European grid ministers announce cross-border energy pact",
            summary=feed_msg.summary,
            summary_source="rss",
            content_quality=3,
            published_at=t1,
            published_at_source="feed",
            updated_at=None,
            staged_at=t2,
            feed_guid=feed_msg.feed_guid,
            categories=list(feed_msg.categories),
            bronze_pointer=feed_msg.bronze_pointer,
            embedding_model=e5_embedder.embedding_model,
            embedding_input="title_body",
            embedding=e5_embedder.embed_passage(body_text),
            pipeline_version="1.0.0",
        ).model_copy(update={"body_text": body_text, "content_hash": body_hash}),
    )
    completion = complete_phase2_fetch(
        pg_conn,
        p1.article_id,
        body_content_hash=body_hash,
        is_recheck=False,
        now=t2,
    )
    assert completion.new_state == "done"
    expected_due_at = t2 + timedelta(hours=24)
    assert completion.phase2_due_at == expected_due_at

    # Duplicate fetch arrives with identical body_text / content_hash.
    page_msg = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url=feed_msg.raw_url,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/dup.gz",
        article_id=p1.article_id,
        final_url="https://www.bbc.co.uk/news/articles/dup-body-story",
        fetched_at=t3,
        http_status=200,
    )
    dedup_res = process_article_page_dedup(
        pg_conn,
        page_msg,
        body_text=body_text,
        is_recheck=False,
        now=t3,
    )
    assert dedup_res.status == "unchanged"
    assert dedup_res.content_hash == body_hash

    dup_complete = complete_phase2_fetch(
        pg_conn,
        p1.article_id,
        body_content_hash=body_hash,
        is_recheck=False,
        now=t3,
    )
    assert dup_complete.new_state == "done"
    assert dup_complete.phase2_due_at == expected_due_at

    # Verify NO version 3 was created in ops.staged_log or ctl.article_registry.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*), MAX(version) FROM ops.staged_log WHERE article_id = %s;",
            (p1.article_id,),
        )
        assert cur.fetchone() == (2, 2)
        cur.execute(
            """
            SELECT version, phase2_state, phase2_due_at, last_body_content_hash
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (p1.article_id,),
        )
        assert cur.fetchone() == (2, "done", expected_due_at, body_hash)

    # Different body triggers 'changed'.
    changed_res = handle_phase2_body_check(
        pg_conn,
        article_id=p1.article_id,
        body_text="Updated breaking news paragraph added to article. " * 8,
    )
    assert changed_res.status == "changed"


def test_ac4_exactly_one_24h_recheck_then_frozen(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #4: Initial Phase 2 -> +24h re-check -> frozen -> 0 messages at +48h/+72h."""
    fetch_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)[
        "QueueUrl"
    ]
    t0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        sqs_client=sqs_client,
        article_fetch_queue_url=fetch_queue_url,
    )
    p1 = processor.process_feed_item(
        pg_conn,
        s3_client,
        _make_feed_message("https://www.bbc.co.uk/news/articles/recheck-once-story"),
        now=t0,
    )
    assert p1.article_id is not None
    initial_msgs = _drain_fetch_messages(sqs_client, fetch_queue_url)
    assert len(initial_msgs) == 1
    assert initial_msgs[0].recheck is False

    # Initial Phase 2 completes at t_done.
    t_done = t0 + timedelta(minutes=2)
    initial_hash = compute_body_content_hash("Initial body text " * 20)
    done_outcome = complete_phase2_fetch(
        pg_conn,
        p1.article_id,
        body_content_hash=initial_hash,
        is_recheck=False,
        now=t_done,
    )
    assert done_outcome.new_state == "done"
    assert done_outcome.phase2_due_at == t_done + timedelta(hours=24)

    # Sweep at t_done + 23h -> nothing sent.
    r_23h = sweep_phase2_outbox(
        pg_conn, sqs_client, fetch_queue_url, now=t_done + timedelta(hours=23)
    )
    assert r_23h.total_sent == 0
    assert _drain_fetch_messages(sqs_client, fetch_queue_url) == []

    # Sweep at t_done + 24h -> sends 1 re-check message.
    t_24h = t_done + timedelta(hours=24)
    r_24h = sweep_phase2_outbox(pg_conn, sqs_client, fetch_queue_url, now=t_24h)
    assert r_24h.enqueued_recheck == 1
    assert r_24h.total_sent == 1
    recheck_msgs = _drain_fetch_messages(sqs_client, fetch_queue_url)
    assert len(recheck_msgs) == 1
    assert recheck_msgs[0].article_id == p1.article_id
    assert recheck_msgs[0].recheck is True

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT phase2_state, phase2_due_at, phase2_recheck_done
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (p1.article_id,),
        )
        assert cur.fetchone() == ("recheck_enqueued", None, False)

    # Re-check completes with unchanged body -> freezes with NO new version in ops.staged_log!
    t_recheck_done = t_24h + timedelta(minutes=1)
    dedup_recheck = handle_phase2_body_check(
        pg_conn,
        article_id=p1.article_id,
        content_hash=initial_hash,
        is_recheck=True,
        now=t_recheck_done,
    )
    assert dedup_recheck.status == "unchanged"

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT phase2_state, phase2_recheck_done, phase2_due_at
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (p1.article_id,),
        )
        assert cur.fetchone() == ("frozen", True, None)
        cur.execute(
            "SELECT COUNT(*) FROM ops.staged_log WHERE article_id = %s;",
            (p1.article_id,),
        )
        assert cur.fetchone() == (1,)

    # Sweeps at +48h and +72h send ZERO messages.
    r_48h = sweep_phase2_outbox(
        pg_conn, sqs_client, fetch_queue_url, now=t_done + timedelta(hours=48)
    )
    r_72h = sweep_phase2_outbox(
        pg_conn, sqs_client, fetch_queue_url, now=t_done + timedelta(hours=72)
    )
    assert r_48h.total_sent == 0
    assert r_72h.total_sent == 0
    assert _drain_fetch_messages(sqs_client, fetch_queue_url) == []


def test_ac5_feed_poller_runs_phase2_outbox_sweeper(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """AC #5: FeedPoller invokes the Phase 2 outbox sweeper via sweep_phase2_once & run_forever."""
    fetch_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_article_fetch)[
        "QueueUrl"
    ]
    process_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    t0 = datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC)

    # Create a crashed Phase 1 article left in pending + written.
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
    )
    p1 = processor.process_feed_item(
        pg_conn,
        s3_client,
        _make_feed_message("https://www.bbc.co.uk/news/articles/poller-sweep-story-1"),
        now=t0,
        enqueue_phase2=False,
    )
    assert p1.article_id is not None

    # 1. Direct FeedPoller.sweep_phase2_once
    http = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(304)))
    with FeedPoller(local_settings, http_client=http) as poller:
        report = poller.sweep_phase2_once(
            pg_conn,
            sqs_client,
            article_fetch_queue_url=fetch_queue_url,
            now=t0 + timedelta(seconds=10),
        )
        assert report.enqueued_pending == 1
        assert report.total_sent == 1

        msgs = _drain_fetch_messages(sqs_client, fetch_queue_url)
        assert len(msgs) == 1
        assert msgs[0].article_id == p1.article_id

        # 2. One-off run_forever(..., sweep_phase2=True)
        p2 = processor.process_feed_item(
            pg_conn,
            s3_client,
            _make_feed_message("https://www.bbc.co.uk/news/articles/poller-sweep-story-2"),
            now=t0 + timedelta(minutes=1),
            enqueue_phase2=False,
        )
        assert p2.article_id is not None
        rc_oneoff = poller.run_forever(
            article_fetch_queue_url=fetch_queue_url,
            sweep_phase2=True,
            sqs_client=sqs_client,
            now_fn=lambda: t0 + timedelta(minutes=2),
        )
        assert rc_oneoff == 0
        msgs_oneoff = _drain_fetch_messages(sqs_client, fetch_queue_url)
        assert len(msgs_oneoff) == 1
        assert msgs_oneoff[0].article_id == p2.article_id

        # 3. Single poll loop iteration (once=True) also invokes sweeper automatically
        p3 = processor.process_feed_item(
            pg_conn,
            s3_client,
            _make_feed_message("https://www.bbc.co.uk/news/articles/poller-sweep-story-3"),
            now=t0 + timedelta(minutes=3),
            enqueue_phase2=False,
        )
        assert p3.article_id is not None
        bbc_only_seeds = SeedConfig(
            languages=seed_config.languages,
            publishers=[seed_config.get_publisher("bbc-news")],
        )
        stop_event = threading.Event()
        rc_loop = poller.run_forever(
            seed_config=bbc_only_seeds,
            queue_url=process_queue_url,
            article_fetch_queue_url=fetch_queue_url,
            bronze_bucket=local_settings.bronze_bucket,
            once=True,
            stop_event=stop_event,
            s3_client=s3_client,
            sqs_client=sqs_client,
            now_fn=lambda: t0 + timedelta(minutes=4),
        )
        assert rc_loop == 0
        msgs_loop = _drain_fetch_messages(sqs_client, fetch_queue_url)
        assert len(msgs_loop) == 1
        assert msgs_loop[0].article_id == p3.article_id
