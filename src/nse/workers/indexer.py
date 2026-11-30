"""Indexer worker projecting written snapshots into `serve.articles` (D6, D11, §4.1, §5.1)."""

from __future__ import annotations

import argparse
import logging
import math
import signal
import sys
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from types import FrameType
from typing import Any, Literal, Protocol

import psycopg

from nse.config import Settings, get_settings
from nse.contracts.messages import IndexMessage, parse_s3_event_records
from nse.contracts.snapshots import (
    EMBEDDING_DIM,
    StagedArticleDelete,
    StagedArticleUpsert,
)
from nse.db.blocklist import is_blocked
from nse.db.partitions import (
    ensure_upcoming_partitions,
    ensure_week_partition,
    partition_name_for_day,
    week_bounds,
)
from nse.local_stack import create_s3_client, create_sqs_client
from nse.metrics import CloudWatchMetricsPublisher
from nse.seeds import SeedConfig, load_seed_config
from nse.staging.commit import (
    StagingState,
    assert_no_open_transaction,
    get_staged_intent,
)
from nse.staging.keys import S3GetObjectClient, read_staged_snapshot

logger = logging.getLogger(__name__)

type IndexStatus = Literal[
    "applied",
    "deleted",
    "skipped_stale",
    "skipped_blocked",
    "staging_not_ready",
    "abandoned",
]

DEFAULT_MAX_MESSAGES = 10
DEFAULT_WAIT_TIME_SECONDS = 20

_TERMINAL_STATUSES: frozenset[IndexStatus] = frozenset(
    {"applied", "deleted", "skipped_stale", "skipped_blocked", "abandoned"}
)


class SQSIndexQueueClient(Protocol):
    """Minimal SQS client interface required to consume index queues."""

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int,
        WaitTimeSeconds: int,
    ) -> Any: ...

    def delete_message(
        self,
        *,
        QueueUrl: str,
        ReceiptHandle: str,
    ) -> Any: ...


class StagingNotReadyError(RuntimeError):
    """Raised when a staging key is not yet marked `written` in `ops.staged_log`."""

    code: str = "staging_not_ready"

    def __init__(self, staging_key: str, state: StagingState | None = None) -> None:
        self.staging_key = staging_key
        self.state = state
        self.code = "staging_not_ready"
        super().__init__(
            f"staging_not_ready: staging_key={staging_key!r} has state={state!r} in ops.staged_log"
        )


@dataclass(frozen=True, slots=True)
class IndexResult:
    """Outcome of attempting to project a single staging key into `serve.articles`."""

    status: IndexStatus
    staging_key: str
    article_id: str | None = None
    version: int | None = None


@dataclass(frozen=True, slots=True)
class IndexerBatchResult:
    """Summary returned by a single `index_sqs_once` SQS receive/index pass."""

    queue_name: Literal["live", "backfill"] | None = None
    received: int = 0
    applied: int = 0
    deleted: int = 0
    skipped_stale: int = 0
    skipped_blocked: int = 0
    staging_not_ready: int = 0
    abandoned: int = 0
    failed: int = 0
    results: tuple[IndexResult, ...] = ()


def format_halfvec_literal(embedding: Sequence[float]) -> str:
    """Format a validated 384-d float sequence as a pgvector `halfvec(384)` literal."""
    if len(embedding) != EMBEDDING_DIM:
        raise ValueError(
            f"embedding must contain exactly {EMBEDDING_DIM} floats, got {len(embedding)}"
        )

    formatted_values: list[str] = []
    for idx, raw in enumerate(embedding):
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise ValueError(f"embedding[{idx}] must be a finite float, got {raw!r}")
        value = float(raw)
        if not math.isfinite(value):
            raise ValueError(f"embedding[{idx}] must be a finite float, got {raw!r}")
        if value == 0.0:
            value = 0.0  # normalize -0.0 -> 0
        formatted_values.append(f"{value:.8g}")

    return "[" + ",".join(formatted_values) + "]"


def compute_duplicate_group_id(content_hash: str | None) -> str | None:
    """Compute the serving-side exact-duplicate group ID from body `content_hash` (D13)."""
    if content_hash is None:
        return None
    normalized = content_hash.strip()
    return normalized or None


def upsert_serve_article(
    cur: psycopg.Cursor[Any],
    *,
    article_id: str,
    published_day: date,
    version: int,
    schema_version: int,
    raw_url: str,
    canonical_url: str | None,
    url_host: str | None,
    source_id: str,
    feed_guid: str | None,
    categories: Sequence[str],
    lang: str,
    lang_confidence: float,
    lang_source: str,
    title: str,
    summary: str | None,
    summary_source: str,
    published_at: datetime,
    published_at_source: str,
    updated_at: datetime | None,
    first_seen_at: datetime,
    fetched_at: datetime | None,
    staged_at: datetime,
    content_hash: str | None,
    content_quality: int,
    tdm_reserved: bool,
    ingest_path: str,
    bronze_pointer: str,
    feed_bronze_pointer: str | None,
    embedding_literal: str,
    embedding_model: str,
    embedding_input: str,
    ts_config: str,
    body_text: str | None,
    pipeline_version: str,
) -> None:
    """Insert or update a single article row in `serve.articles` with FTS and vector."""
    # Exact duplicate grouping by body content_hash (D13).
    duplicate_group_id = compute_duplicate_group_id(content_hash)

    cur.execute(
        """
        INSERT INTO serve.articles (
            article_id,
            published_day,
            version,
            schema_version,
            raw_url,
            canonical_url,
            url_host,
            source_id,
            feed_guid,
            categories,
            lang,
            lang_confidence,
            lang_source,
            title,
            summary,
            summary_source,
            published_at,
            published_at_source,
            updated_at,
            first_seen_at,
            fetched_at,
            staged_at,
            indexed_at,
            content_hash,
            content_quality,
            tdm_reserved,
            ingest_path,
            bronze_pointer,
            feed_bronze_pointer,
            embedding,
            embedding_model,
            embedding_input,
            search_tsv,
            duplicate_group_id,
            pipeline_version
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, now(), %s, %s, %s, %s, %s, %s,
            %s::halfvec(384), %s, %s,
            setweight(to_tsvector(%s::regconfig, %s), 'A')
                || setweight(to_tsvector(%s::regconfig, COALESCE(%s, '')), 'B')
                || setweight(to_tsvector(%s::regconfig, COALESCE(%s, '')), 'C'),
            %s, %s
        )
        ON CONFLICT (article_id, published_day) DO UPDATE SET
            version = EXCLUDED.version,
            schema_version = EXCLUDED.schema_version,
            raw_url = EXCLUDED.raw_url,
            canonical_url = EXCLUDED.canonical_url,
            url_host = EXCLUDED.url_host,
            source_id = EXCLUDED.source_id,
            feed_guid = EXCLUDED.feed_guid,
            categories = EXCLUDED.categories,
            lang = EXCLUDED.lang,
            lang_confidence = EXCLUDED.lang_confidence,
            lang_source = EXCLUDED.lang_source,
            title = EXCLUDED.title,
            summary = EXCLUDED.summary,
            summary_source = EXCLUDED.summary_source,
            published_at = EXCLUDED.published_at,
            published_at_source = EXCLUDED.published_at_source,
            updated_at = EXCLUDED.updated_at,
            first_seen_at = EXCLUDED.first_seen_at,
            fetched_at = EXCLUDED.fetched_at,
            staged_at = EXCLUDED.staged_at,
            indexed_at = serve.articles.indexed_at,
            content_hash = EXCLUDED.content_hash,
            content_quality = EXCLUDED.content_quality,
            tdm_reserved = EXCLUDED.tdm_reserved,
            ingest_path = EXCLUDED.ingest_path,
            bronze_pointer = EXCLUDED.bronze_pointer,
            feed_bronze_pointer = EXCLUDED.feed_bronze_pointer,
            embedding = EXCLUDED.embedding,
            embedding_model = EXCLUDED.embedding_model,
            embedding_input = EXCLUDED.embedding_input,
            search_tsv = EXCLUDED.search_tsv,
            duplicate_group_id = EXCLUDED.duplicate_group_id,
            pipeline_version = EXCLUDED.pipeline_version
        WHERE serve.articles.version < EXCLUDED.version;
        """,
        (
            article_id,
            published_day,
            version,
            schema_version,
            raw_url,
            canonical_url,
            url_host,
            source_id,
            feed_guid,
            list(categories),
            lang,
            lang_confidence,
            lang_source,
            title,
            summary,
            summary_source,
            published_at,
            published_at_source,
            updated_at,
            first_seen_at,
            fetched_at,
            staged_at,
            content_hash,
            content_quality,
            tdm_reserved,
            ingest_path,
            bronze_pointer,
            feed_bronze_pointer,
            embedding_literal,
            embedding_model,
            embedding_input,
            ts_config,
            title,
            ts_config,
            summary,
            ts_config,
            body_text,
            duplicate_group_id,
            pipeline_version,
        ),
    )


class ArticleIndexer:
    """Projects confirmed (`written`) staged snapshots into `serve.articles`."""

    def __init__(
        self,
        *,
        seed_config: SeedConfig,
        staging_bucket: str,
    ) -> None:
        if not staging_bucket or not staging_bucket.strip():
            raise ValueError("staging_bucket must be a non-empty string")
        self.seed_config = seed_config
        self.staging_bucket = staging_bucket.strip()

    def index_staging_key(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3GetObjectClient,
        staging_key: str,
        *,
        bucket: str | None = None,
    ) -> IndexResult:
        """Index a single staged snapshot key if its intent in `ops.staged_log` is `written`."""
        if not staging_key or not staging_key.strip():
            raise ValueError("staging_key must be a non-empty string")

        assert_no_open_transaction(conn)

        intent = get_staged_intent(conn, staging_key)
        if intent is None:
            return IndexResult(
                status="staging_not_ready",
                staging_key=staging_key,
                article_id=None,
                version=None,
            )
        if intent.state == "intended":
            return IndexResult(
                status="staging_not_ready",
                staging_key=staging_key,
                article_id=intent.article_id,
                version=intent.version,
            )
        if intent.state == "abandoned":
            return IndexResult(
                status="abandoned",
                staging_key=staging_key,
                article_id=intent.article_id,
                version=intent.version,
            )

        # Read and validate snapshot from S3 outside any open Postgres transaction (Invariant 1).
        assert_no_open_transaction(conn)
        target_bucket = (bucket or self.staging_bucket).strip()
        snapshot = read_staged_snapshot(s3_client, target_bucket, staging_key)

        if snapshot.article_id != intent.article_id or snapshot.version != intent.version:
            raise ValueError(
                f"Snapshot identity mismatch for {staging_key!r}: "
                f"intent=({intent.article_id!r}, {intent.version}), "
                f"snapshot=({snapshot.article_id!r}, {snapshot.version})"
            )

        # Resolve language analyzer and format vector before entering the DB transaction.
        ts_config: str | None = None
        embedding_literal: str | None = None
        if isinstance(snapshot, StagedArticleUpsert):
            hosts = [snapshot.url_host] if snapshot.url_host else None
            if is_blocked(conn, snapshot.raw_url, publisher_hosts=hosts) or (
                snapshot.canonical_url is not None
                and is_blocked(conn, snapshot.canonical_url, publisher_hosts=hosts)
            ):
                with conn.transaction(), conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO ops.indexed_log (staging_key, article_id, version, decision)
                        VALUES (%s, %s, %s, 'skipped_stale')
                        ON CONFLICT (staging_key) DO NOTHING;
                        """,
                        (staging_key, snapshot.article_id, snapshot.version),
                    )
                return IndexResult(
                    status="skipped_blocked",
                    staging_key=staging_key,
                    article_id=snapshot.article_id,
                    version=snapshot.version,
                )
            ts_config = self.seed_config.get_language_config(snapshot.lang).ts_config
            embedding_literal = format_halfvec_literal(snapshot.embedding)

        # Ensure the target weekly partition exists before writing into serve.articles.
        ensure_week_partition(conn, snapshot.published_day)

        with conn.transaction(), conn.cursor() as cur:
            # Serialize concurrent indexer updates for the same article_id.
            cur.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0));",
                (snapshot.article_id,),
            )

            cur.execute(
                """
                SELECT version
                FROM serve.articles
                WHERE article_id = %s
                  AND published_day = %s
                FOR UPDATE;
                """,
                (snapshot.article_id, snapshot.published_day),
            )
            serve_row = cur.fetchone()
            serve_version = int(serve_row[0]) if serve_row is not None else None

            cur.execute(
                """
                SELECT MAX(version)
                FROM ops.indexed_log
                WHERE article_id = %s
                  AND decision IN ('applied', 'deleted');
                """,
                (snapshot.article_id,),
            )
            log_row = cur.fetchone()
            log_max_version = (
                int(log_row[0]) if log_row is not None and log_row[0] is not None else None
            )

            seen_versions = [v for v in (serve_version, log_max_version) if v is not None]
            max_seen_version = max(seen_versions) if seen_versions else 0

            if snapshot.version <= max_seen_version:
                cur.execute(
                    """
                    INSERT INTO ops.indexed_log (staging_key, article_id, version, decision)
                    VALUES (%s, %s, %s, 'skipped_stale')
                    ON CONFLICT (staging_key) DO NOTHING;
                    """,
                    (staging_key, snapshot.article_id, snapshot.version),
                )
                return IndexResult(
                    status="skipped_stale",
                    staging_key=staging_key,
                    article_id=snapshot.article_id,
                    version=snapshot.version,
                )

            if isinstance(snapshot, StagedArticleDelete):
                cur.execute(
                    """
                    DELETE FROM serve.articles
                    WHERE article_id = %s;
                    """,
                    (snapshot.article_id,),
                )
                cur.execute(
                    """
                    INSERT INTO ops.indexed_log (staging_key, article_id, version, decision)
                    VALUES (%s, %s, %s, 'deleted')
                    ON CONFLICT (staging_key) DO NOTHING;
                    """,
                    (staging_key, snapshot.article_id, snapshot.version),
                )
                return IndexResult(
                    status="deleted",
                    staging_key=staging_key,
                    article_id=snapshot.article_id,
                    version=snapshot.version,
                )

            assert isinstance(snapshot, StagedArticleUpsert)
            assert ts_config is not None
            assert embedding_literal is not None

            upsert_serve_article(
                cur,
                article_id=snapshot.article_id,
                published_day=snapshot.published_day,
                version=snapshot.version,
                schema_version=snapshot.schema_version,
                raw_url=snapshot.raw_url,
                canonical_url=snapshot.canonical_url,
                url_host=snapshot.url_host,
                source_id=snapshot.source_id,
                feed_guid=snapshot.feed_guid,
                categories=snapshot.categories,
                lang=snapshot.lang,
                lang_confidence=snapshot.lang_confidence,
                lang_source=snapshot.lang_source,
                title=snapshot.title,
                summary=snapshot.summary,
                summary_source=snapshot.summary_source,
                published_at=snapshot.published_at,
                published_at_source=snapshot.published_at_source,
                updated_at=snapshot.updated_at,
                first_seen_at=snapshot.first_seen_at,
                fetched_at=snapshot.fetched_at,
                staged_at=snapshot.staged_at,
                content_hash=snapshot.content_hash,
                content_quality=snapshot.content_quality,
                tdm_reserved=snapshot.tdm_reserved,
                ingest_path=snapshot.ingest_path,
                bronze_pointer=snapshot.bronze_pointer,
                feed_bronze_pointer=snapshot.feed_bronze_pointer,
                embedding_literal=embedding_literal,
                embedding_model=snapshot.embedding_model,
                embedding_input=snapshot.embedding_input,
                ts_config=ts_config,
                body_text=snapshot.body_text,
                pipeline_version=snapshot.pipeline_version,
            )
            cur.execute(
                """
                INSERT INTO ops.indexed_log (staging_key, article_id, version, decision)
                VALUES (%s, %s, %s, 'applied')
                ON CONFLICT (staging_key) DO NOTHING;
                """,
                (staging_key, snapshot.article_id, snapshot.version),
            )
            return IndexResult(
                status="applied",
                staging_key=staging_key,
                article_id=snapshot.article_id,
                version=snapshot.version,
            )


def _reset_aborted_transaction(conn: psycopg.Connection[Any]) -> None:
    """Roll back an aborted Postgres connection before handling the next SQS message."""
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status == psycopg.pq.TransactionStatus.INERROR:
        conn.rollback()


def _parse_index_body(body: str) -> list[IndexMessage]:
    """Parse either an S3->SQS event notification or a direct `IndexMessage` replay payload."""
    try:
        return parse_s3_event_records(body)
    except ValueError as s3_exc:
        try:
            return [IndexMessage.model_validate_json(body)]
        except Exception:
            raise s3_exc from None


def _receive_prioritized_batch(
    sqs_client: SQSIndexQueueClient,
    *,
    live_queue_url: str,
    backfill_queue_url: str | None,
    max_messages: int,
    wait_time_seconds: int,
) -> tuple[Literal["live", "backfill"] | None, str | None, list[dict[str, Any]]]:
    """Drain `index-live` before `index-backfill` (D6)."""
    if backfill_queue_url is None:
        resp = sqs_client.receive_message(
            QueueUrl=live_queue_url,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=wait_time_seconds,
        )
        msgs: list[dict[str, Any]] = list(resp.get("Messages", []))
        return ("live", live_queue_url, msgs) if msgs else (None, None, [])

    # Check live first with an immediate poll so backfill is never starved behind an empty long-poll
    # while still strictly draining live whenever live messages exist.
    live_resp = sqs_client.receive_message(
        QueueUrl=live_queue_url,
        MaxNumberOfMessages=max_messages,
        WaitTimeSeconds=0,
    )
    live_msgs: list[dict[str, Any]] = list(live_resp.get("Messages", []))
    if live_msgs:
        return "live", live_queue_url, live_msgs

    backfill_resp = sqs_client.receive_message(
        QueueUrl=backfill_queue_url,
        MaxNumberOfMessages=max_messages,
        WaitTimeSeconds=0,
    )
    backfill_msgs: list[dict[str, Any]] = list(backfill_resp.get("Messages", []))
    if backfill_msgs:
        return "backfill", backfill_queue_url, backfill_msgs

    if wait_time_seconds > 0:
        long_resp = sqs_client.receive_message(
            QueueUrl=live_queue_url,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=wait_time_seconds,
        )
        long_msgs: list[dict[str, Any]] = list(long_resp.get("Messages", []))
        if long_msgs:
            return "live", live_queue_url, long_msgs

    return None, None, []


def index_sqs_once(
    conn: psycopg.Connection[Any],
    s3_client: S3GetObjectClient,
    sqs_client: SQSIndexQueueClient,
    *,
    indexer: ArticleIndexer,
    live_queue_url: str,
    backfill_queue_url: str | None = None,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    wait_time_seconds: int = 0,
    metrics: CloudWatchMetricsPublisher | None = None,
) -> IndexerBatchResult:
    """Receive one prioritized batch from index queues, project into Postgres, delete terminals."""
    if not 1 <= max_messages <= 10:
        raise ValueError(f"max_messages must be between 1 and 10, got {max_messages!r}")
    if not 0 <= wait_time_seconds <= 20:
        raise ValueError(f"wait_time_seconds must be between 0 and 20, got {wait_time_seconds!r}")

    queue_name, active_queue_url, raw_messages = _receive_prioritized_batch(
        sqs_client,
        live_queue_url=live_queue_url,
        backfill_queue_url=backfill_queue_url,
        max_messages=max_messages,
        wait_time_seconds=wait_time_seconds,
    )
    if not raw_messages or active_queue_url is None:
        return IndexerBatchResult(queue_name=queue_name)

    applied_count = 0
    deleted_count = 0
    skipped_stale_count = 0
    skipped_blocked_count = 0
    staging_not_ready_count = 0
    abandoned_count = 0
    failed_count = 0
    results: list[IndexResult] = []

    for raw_msg in raw_messages:
        receipt_handle = str(raw_msg["ReceiptHandle"])
        message_id = raw_msg.get("MessageId", "<unknown>")
        body = raw_msg.get("Body", "")

        try:
            records = _parse_index_body(body)
        except Exception:
            logger.exception("Failed to parse index SQS message_id=%s", message_id)
            failed_count += 1
            continue

        if not records:
            # S3 test event or non-ObjectCreated event -> discard cleanly.
            sqs_client.delete_message(QueueUrl=active_queue_url, ReceiptHandle=receipt_handle)
            continue

        should_delete = True
        for record in records:
            try:
                result = indexer.index_staging_key(
                    conn,
                    s3_client,
                    record.staging_key,
                    bucket=record.bucket,
                )
            except Exception:
                logger.exception(
                    "Unexpected error indexing SQS message_id=%s staging_key=%s",
                    message_id,
                    record.staging_key,
                )
                _reset_aborted_transaction(conn)
                failed_count += 1
                should_delete = False
                break

            results.append(result)
            if result.status == "applied":
                applied_count += 1
            elif result.status == "deleted":
                deleted_count += 1
            elif result.status == "skipped_stale":
                skipped_stale_count += 1
            elif result.status == "skipped_blocked":
                skipped_blocked_count += 1
            elif result.status == "abandoned":
                abandoned_count += 1
            elif result.status == "staging_not_ready":
                staging_not_ready_count += 1
                should_delete = False
                logger.info(
                    "Leaving SQS message_id=%s for redelivery (staging_not_ready): key=%s",
                    message_id,
                    record.staging_key,
                )

            if result.status not in _TERMINAL_STATUSES:
                should_delete = False

        if should_delete:
            sqs_client.delete_message(QueueUrl=active_queue_url, ReceiptHandle=receipt_handle)

    if metrics is not None and applied_count > 0 and queue_name in ("live", "backfill"):
        metrics.increment(
            "articles_indexed",
            applied_count,
            dimensions={"ingest_path": queue_name},
        )

    return IndexerBatchResult(
        queue_name=queue_name,
        received=len(raw_messages),
        applied=applied_count,
        deleted=deleted_count,
        skipped_stale=skipped_stale_count,
        skipped_blocked=skipped_blocked_count,
        staging_not_ready=staging_not_ready_count,
        abandoned=abandoned_count,
        failed=failed_count,
        results=tuple(results),
    )


def run_indexer_loop(
    *,
    settings: Settings | None = None,
    once: bool = False,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    wait_time_seconds: int | None = None,
    stop_event: threading.Event | None = None,
    metrics_publisher: CloudWatchMetricsPublisher | None = None,
) -> int:
    """Run the SQS indexer continuously (or once with `once=True`)."""
    cfg = settings or get_settings()
    effective_wait = (
        wait_time_seconds
        if wait_time_seconds is not None
        else (0 if once else DEFAULT_WAIT_TIME_SECONDS)
    )
    if not 1 <= max_messages <= 10:
        raise ValueError(f"max_messages must be between 1 and 10, got {max_messages!r}")
    if not 0 <= effective_wait <= 20:
        raise ValueError(f"wait_time_seconds must be between 0 and 20, got {effective_wait!r}")

    seed_config = load_seed_config(cfg.seeds_dir)
    s3_client = create_s3_client(cfg)
    sqs_client = create_sqs_client(cfg)
    live_queue_url = sqs_client.get_queue_url(QueueName=cfg.queue_index_live)["QueueUrl"]
    backfill_queue_url = sqs_client.get_queue_url(QueueName=cfg.queue_index_backfill)["QueueUrl"]

    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=cfg.staging_bucket,
    )

    shutdown = stop_event or threading.Event()
    install_signals = stop_event is None and threading.current_thread() is threading.main_thread()
    if install_signals:

        def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
            shutdown.set()

        signal.signal(signal.SIGTERM, _handle_shutdown)
        signal.signal(signal.SIGINT, _handle_shutdown)

    metrics = metrics_publisher or CloudWatchMetricsPublisher.from_settings(cfg)
    with metrics, psycopg.connect(cfg.database_url) as conn:
        ensure_upcoming_partitions(conn)
        while not shutdown.is_set():
            batch = index_sqs_once(
                conn,
                s3_client,
                sqs_client,
                indexer=indexer,
                live_queue_url=live_queue_url,
                backfill_queue_url=backfill_queue_url,
                max_messages=max_messages,
                wait_time_seconds=effective_wait,
                metrics=metrics,
            )
            if batch.received > 0:
                logger.info(
                    "Indexed SQS batch (%s): received=%d applied=%d deleted=%d "
                    "skipped_stale=%d staging_not_ready=%d abandoned=%d failed=%d",
                    batch.queue_name,
                    batch.received,
                    batch.applied,
                    batch.deleted,
                    batch.skipped_stale,
                    batch.staging_not_ready,
                    batch.abandoned,
                    batch.failed,
                )
            if once:
                break

    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse indexer`."""
    parser = argparse.ArgumentParser(
        prog="nse indexer",
        description="Project written staged snapshots into Postgres serve.articles.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Receive and index a single prioritized SQS batch and exit.",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=DEFAULT_MAX_MESSAGES,
        help="Maximum SQS messages per receive batch (1..10, default: 10).",
    )
    parser.add_argument(
        "--wait-time",
        type=int,
        default=None,
        help="SQS long-poll wait time in seconds (0..20; defaults to 0 with --once, 20 otherwise).",
    )
    args = parser.parse_args(argv)
    return run_indexer_loop(
        once=args.once,
        max_messages=args.max_messages,
        wait_time_seconds=args.wait_time,
    )


__all__ = [
    "DEFAULT_MAX_MESSAGES",
    "DEFAULT_WAIT_TIME_SECONDS",
    "ArticleIndexer",
    "IndexResult",
    "IndexStatus",
    "IndexerBatchResult",
    "SQSIndexQueueClient",
    "StagingNotReadyError",
    "compute_duplicate_group_id",
    "ensure_upcoming_partitions",
    "ensure_week_partition",
    "format_halfvec_literal",
    "index_sqs_once",
    "main",
    "partition_name_for_day",
    "run_indexer_loop",
    "upsert_serve_article",
    "week_bounds",
]


if __name__ == "__main__":
    sys.exit(main())
