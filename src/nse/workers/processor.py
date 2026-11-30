"""Phase 1 processor: stage feed items as searchable snapshots (D4, D5, D7, D8, D14, §4.1, §4.3)."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import FrameType
from typing import Any, Literal, Protocol

import psycopg

import nse
from nse.config import Settings, get_settings
from nse.contracts.messages import ProcessMessage
from nse.contracts.reasons import FilteredReason, InvalidReason, RejectionReason
from nse.contracts.snapshots import (
    ContentQuality,
    EmbeddingInput,
    LangSource,
    PublishedAtSource,
    StagedArticleUpsert,
    SummarySource,
    UrlAliasInput,
)
from nse.db.quality import record_filtered_reason, record_lang_disagreement
from nse.embeddings.e5 import Embedder, build_passage_text, get_embedder
from nse.langid import LangPredictor, get_lang_detector, identify_language
from nse.local_stack import create_s3_client, create_sqs_client
from nse.seeds import PublisherConfig, SeedConfig, load_seed_config
from nse.staging.commit import (
    S3PutObjectClient,
    StagingInProgressError,
    assert_no_open_transaction,
    stage_snapshot,
)
from nse.staging.keys import coerce_utc_datetime
from nse.staging.phase2_outbox import (
    SQSArticleFetchSendClient,
    compute_body_content_hash,
    enqueue_phase2_if_pending,
    should_skip_unchanged_body,
)
from nse.urls.identity import ArticleIdentity, resolve_or_create_article_identity
from nse.urls.normalize import InvalidUrlError, extract_url_host, normalize_url
from nse.workers.feed_poller import compute_item_fingerprint

logger = logging.getLogger(__name__)

type Phase1Status = Literal["staged", "unchanged", "filtered", "invalid", "deferred"]

FUTURE_DATE_TOLERANCE = timedelta(hours=1)
DEFAULT_MAX_MESSAGES = 10
DEFAULT_WAIT_TIME_SECONDS = 20
_DELETABLE_STATUSES: frozenset[Phase1Status] = frozenset(
    {"staged", "unchanged", "filtered", "invalid"}
)


class SQSProcessQueueClient(Protocol):
    """Minimal SQS client interface required to consume `nse-process` messages."""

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


@dataclass(frozen=True, slots=True)
class Phase1Result:
    """Outcome of processing a single Phase 1 `ProcessMessage`."""

    status: Phase1Status
    article_id: str | None = None
    version: int | None = None
    staging_key: str | None = None
    reason: RejectionReason | None = None
    snapshot: StagedArticleUpsert | None = None


@dataclass(frozen=True, slots=True)
class ProcessorBatchResult:
    """Summary returned by a single `process_sqs_once` SQS receive/process pass."""

    received: int = 0
    staged: int = 0
    unchanged: int = 0
    filtered: int = 0
    invalid: int = 0
    deferred: int = 0
    failed: int = 0
    results: tuple[Phase1Result, ...] = ()


@dataclass(frozen=True, slots=True)
class Phase2BodyCheckResult:
    """Outcome of checking whether a Phase 2 article body hash changed."""

    status: Literal["unchanged", "changed"]
    article_id: str
    content_hash: str


def _clean_optional_text(value: str | None) -> str | None:
    """Collapse internal/surrounding whitespace and return None if empty."""
    if value is None:
        return None
    cleaned = " ".join(value.split())
    return cleaned or None


def resolve_phase1_published_at(
    feed_published_at: datetime | None,
    *,
    first_seen_at: datetime,
    now: datetime,
) -> tuple[datetime, PublishedAtSource]:
    """Choose Phase 1 `published_at` and its source per §4.3 / D8.

    Uses the feed date when present and `<= now + 1 hour`; otherwise falls back
    to `first_seen_at` (`"first_seen"`). Never modifies `published_day`.
    """
    first_seen_utc = coerce_utc_datetime(first_seen_at, field_name="first_seen_at")
    now_utc = coerce_utc_datetime(now, field_name="now")
    if feed_published_at is not None:
        candidate = coerce_utc_datetime(feed_published_at, field_name="published_at")
        if candidate <= now_utc + FUTURE_DATE_TOLERANCE:
            return candidate, "feed"
    return first_seen_utc, "first_seen"


def build_phase1_snapshot(
    *,
    version: int,
    identity: ArticleIdentity,
    publisher: PublisherConfig,
    title: str,
    summary: str | None,
    summary_source: SummarySource,
    content_quality: ContentQuality,
    published_at: datetime,
    published_at_source: PublishedAtSource,
    updated_at: datetime | None,
    staged_at: datetime,
    feed_guid: str | None,
    categories: list[str],
    bronze_pointer: str,
    embedding_model: str,
    embedding_input: EmbeddingInput,
    embedding: list[float],
    pipeline_version: str,
    lang: str | None = None,
    lang_confidence: float = 1.0,
    lang_source: LangSource = "seed",
) -> StagedArticleUpsert:
    """Build a Phase 1 `StagedArticleUpsert` contract instance."""
    return StagedArticleUpsert(
        article_id=identity.article_id,
        version=version,
        published_day=identity.published_day,
        ingest_path="live",
        source_id=publisher.id,
        raw_url=identity.normalized_url,
        canonical_url=None,
        url_host=extract_url_host(identity.normalized_url),
        feed_guid=feed_guid,
        categories=categories,
        lang=lang if lang is not None else publisher.lang,
        lang_confidence=lang_confidence,
        lang_source=lang_source,
        title=title,
        summary=summary,
        summary_source=summary_source,
        published_at=published_at,
        published_at_source=published_at_source,
        updated_at=updated_at,
        first_seen_at=identity.first_seen_at,
        fetched_at=None,
        staged_at=staged_at,
        content_quality=content_quality,
        content_hash=None,
        body_text=None,
        tdm_reserved=False,
        bronze_pointer=bronze_pointer,
        feed_bronze_pointer=bronze_pointer,
        embedding_model=embedding_model,
        embedding_input=embedding_input,
        embedding=embedding,
        aliases=[
            UrlAliasInput(
                url=identity.normalized_url,
                alias_hash=identity.alias_hash,
                kind="raw",
            )
        ],
        pipeline_version=pipeline_version,
    )


def _load_registry_staging_state(
    conn: psycopg.Connection[Any],
    article_id: str,
) -> tuple[str | None, str | None, str | None]:
    """Read `(last_staged_key, feed_fingerprint, inflight_staging_key)` for `article_id`."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT last_staged_key, feed_fingerprint, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (article_id,),
        )
        row = cur.fetchone()
    if row is None:
        raise KeyError(f"Article not found in ctl.article_registry: {article_id!r}")
    last_staged_key = str(row[0]) if row[0] is not None else None
    feed_fingerprint = str(row[1]) if row[1] is not None else None
    inflight_staging_key = str(row[2]) if row[2] is not None else None
    return last_staged_key, feed_fingerprint, inflight_staging_key


class Phase1Processor:
    """Stages Phase 1 feed items into S3 staging via the Invariant 1 state machine."""

    def __init__(
        self,
        *,
        seed_config: SeedConfig,
        embedder: Embedder,
        staging_bucket: str,
        pipeline_version: str = nse.__version__,
        sqs_client: SQSArticleFetchSendClient | None = None,
        article_fetch_queue_url: str | None = None,
        lang_detector: LangPredictor | None = None,
    ) -> None:
        if not staging_bucket or not staging_bucket.strip():
            raise ValueError("staging_bucket must be a non-empty string")
        if not pipeline_version or not pipeline_version.strip():
            raise ValueError("pipeline_version must be a non-empty string")
        self.seed_config = seed_config
        self.embedder = embedder
        self.staging_bucket = staging_bucket.strip()
        self.pipeline_version = pipeline_version.strip()
        self.sqs_client = sqs_client
        self.article_fetch_queue_url = (
            article_fetch_queue_url.strip()
            if article_fetch_queue_url is not None and article_fetch_queue_url.strip()
            else None
        )
        self.lang_detector = lang_detector

    def process_feed_item(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3PutObjectClient,
        message: ProcessMessage,
        *,
        now: datetime | None = None,
        sqs_client: SQSArticleFetchSendClient | None = None,
        article_fetch_queue_url: str | None = None,
        enqueue_phase2: bool = True,
    ) -> Phase1Result:
        """Validate, identify language, resolve identity, embed, and stage a Phase 1 item."""
        if message.kind != "feed_item":
            raise ValueError(f"Phase1Processor only handles kind='feed_item', got {message.kind!r}")

        # Validate Phase 1 inputs BEFORE any identity creation, embedding, or staging.
        clean_title = _clean_optional_text(message.title)
        if clean_title is None:
            return Phase1Result(status="invalid", reason=InvalidReason.MISSING_TITLE)

        try:
            normalize_url(message.raw_url)
        except InvalidUrlError:
            return Phase1Result(status="invalid", reason=InvalidReason.INVALID_URL)

        publisher = self.seed_config.get_publisher(message.source_id)

        assert_no_open_transaction(conn)

        staged_at = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        clean_summary = _clean_optional_text(message.summary)

        # Stage 3: Language identification + fallback rules (D8, §5.2).
        active_detector: LangPredictor = (
            self.lang_detector if self.lang_detector is not None else get_lang_detector()
        )
        lang_result = identify_language(
            title=clean_title,
            summary=clean_summary,
            declared_lang=message.feed_lang,
            seed_lang=publisher.lang,
            supported_languages=self.seed_config.supported_languages,
            predictor=active_detector,
        )
        if not lang_result.accepted:
            if lang_result.lang_disagreement:
                record_lang_disagreement(
                    conn,
                    publisher.id,
                    lang_result.lang,
                    day=staged_at.date(),
                )
            filtered_reason = lang_result.filtered_reason or FilteredReason.UNSUPPORTED_LANGUAGE
            record_filtered_reason(
                conn,
                publisher.id,
                filtered_reason,
                lang=lang_result.lang,
                day=staged_at.date(),
            )
            return Phase1Result(
                status="filtered",
                reason=filtered_reason,
            )

        first_seen_at = (
            coerce_utc_datetime(message.discovered_at, field_name="discovered_at")
            if message.discovered_at is not None
            else staged_at
        )
        identity = resolve_or_create_article_identity(
            conn,
            message.raw_url,
            source_id=publisher.id,
            first_seen_at=first_seen_at,
        )

        updated_at = (
            coerce_utc_datetime(message.updated_at, field_name="updated_at")
            if message.updated_at is not None
            else None
        )
        fingerprint = compute_item_fingerprint(clean_title, clean_summary, updated_at)

        last_staged_key, stored_fingerprint, inflight_staging_key = _load_registry_staging_state(
            conn, identity.article_id
        )
        if last_staged_key is not None and stored_fingerprint == fingerprint:
            return Phase1Result(
                status="unchanged",
                article_id=identity.article_id,
                version=None,
                staging_key=last_staged_key,
            )
        if inflight_staging_key is not None:
            raise StagingInProgressError(
                article_id=identity.article_id,
                inflight_staging_key=inflight_staging_key,
            )

        if lang_result.lang_disagreement:
            record_lang_disagreement(
                conn,
                publisher.id,
                lang_result.lang,
                day=staged_at.date(),
            )

        summary_source: SummarySource = "rss" if clean_summary is not None else "none"
        content_quality: ContentQuality = 2 if clean_summary is not None else 1
        published_at, published_at_source = resolve_phase1_published_at(
            message.published_at,
            first_seen_at=identity.first_seen_at,
            now=staged_at,
        )

        passage = build_passage_text(
            title=clean_title,
            summary=clean_summary,
            summary_source=summary_source,
        )
        embedding = self.embedder.embed_passage(passage.text)

        feed_guid = _clean_optional_text(message.feed_guid)
        categories = list(message.categories)

        built_snapshot: StagedArticleUpsert | None = None

        def _build_snapshot(version: int) -> StagedArticleUpsert:
            nonlocal built_snapshot
            built_snapshot = build_phase1_snapshot(
                version=version,
                identity=identity,
                publisher=publisher,
                title=clean_title,
                summary=clean_summary,
                summary_source=summary_source,
                content_quality=content_quality,
                published_at=published_at,
                published_at_source=published_at_source,
                updated_at=updated_at,
                staged_at=staged_at,
                feed_guid=feed_guid,
                categories=categories,
                bronze_pointer=message.bronze_pointer,
                embedding_model=self.embedder.embedding_model,
                embedding_input=passage.embedding_input,
                embedding=embedding,
                pipeline_version=self.pipeline_version,
                lang=lang_result.lang,
                lang_confidence=lang_result.lang_confidence,
                lang_source=lang_result.lang_source,
            )
            return built_snapshot

        staged = stage_snapshot(
            conn,
            s3_client,
            bucket=self.staging_bucket,
            article_id=identity.article_id,
            path="live",
            staged_at=staged_at,
            build_snapshot=_build_snapshot,
            set_phase2_pending=True,
            feed_fingerprint=fingerprint,
            source_id=publisher.id,
            raw_url=identity.normalized_url,
        )

        effective_sqs = sqs_client if sqs_client is not None else self.sqs_client
        effective_fetch_url = (
            article_fetch_queue_url
            if article_fetch_queue_url is not None
            else self.article_fetch_queue_url
        )
        if enqueue_phase2 and effective_sqs is not None and effective_fetch_url is not None:
            enqueue_phase2_if_pending(
                conn,
                effective_sqs,
                effective_fetch_url,
                article_id=identity.article_id,
                raw_url=identity.normalized_url,
                source_id=publisher.id,
                now=staged_at,
            )

        return Phase1Result(
            status="staged",
            article_id=identity.article_id,
            version=staged.version,
            staging_key=staged.staging_key,
            reason=None,
            snapshot=built_snapshot,
        )


def handle_phase2_body_check(
    conn: psycopg.Connection[Any],
    *,
    article_id: str,
    body_text: str | None = None,
    content_hash: str | None = None,
    is_recheck: bool = False,
    now: datetime | None = None,
) -> Phase2BodyCheckResult:
    """Check whether an extracted Phase 2 body hash matches `last_body_content_hash`.

    When unchanged, creates NO new version in `ops.staged_log` or `ctl.article_registry`
    and completes a pending +24h re-check by freezing the article.
    """
    if content_hash is not None:
        resolved_hash = content_hash.strip()
    elif body_text is not None:
        resolved_hash = compute_body_content_hash(body_text)
    else:
        raise ValueError("Either body_text or content_hash must be provided")
    if not resolved_hash:
        raise ValueError("content_hash must be non-empty")

    if should_skip_unchanged_body(
        conn,
        article_id,
        resolved_hash,
        is_recheck=is_recheck,
        now=now,
    ):
        return Phase2BodyCheckResult(
            status="unchanged",
            article_id=article_id,
            content_hash=resolved_hash,
        )
    return Phase2BodyCheckResult(
        status="changed",
        article_id=article_id,
        content_hash=resolved_hash,
    )


def process_article_page_dedup(
    conn: psycopg.Connection[Any],
    message: ProcessMessage,
    *,
    body_text: str | None = None,
    content_hash: str | None = None,
    is_recheck: bool = False,
    now: datetime | None = None,
) -> Phase2BodyCheckResult:
    """Check an `article_page` `ProcessMessage` for unchanged body `content_hash`."""
    if message.kind != "article_page":
        raise ValueError(
            f"process_article_page_dedup only handles kind='article_page', got {message.kind!r}"
        )
    if not message.article_id:
        raise ValueError("article_page ProcessMessage must include article_id")
    return handle_phase2_body_check(
        conn,
        article_id=message.article_id,
        body_text=body_text,
        content_hash=content_hash,
        is_recheck=is_recheck,
        now=now,
    )


def process_feed_item(
    conn: psycopg.Connection[Any],
    s3_client: S3PutObjectClient,
    message: ProcessMessage,
    *,
    seed_config: SeedConfig,
    embedder: Embedder,
    staging_bucket: str,
    pipeline_version: str = nse.__version__,
    now: datetime | None = None,
    lang_detector: LangPredictor | None = None,
) -> Phase1Result:
    """Convenience function to process a single Phase 1 `ProcessMessage`."""
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=embedder,
        staging_bucket=staging_bucket,
        pipeline_version=pipeline_version,
        lang_detector=lang_detector,
    )
    return processor.process_feed_item(conn, s3_client, message, now=now)


def _reset_aborted_transaction(conn: psycopg.Connection[Any]) -> None:
    """Roll back an aborted Postgres connection before handling the next SQS message."""
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status == psycopg.pq.TransactionStatus.INERROR:
        conn.rollback()


def process_sqs_once(
    conn: psycopg.Connection[Any],
    s3_client: S3PutObjectClient,
    sqs_client: SQSProcessQueueClient,
    *,
    processor: Phase1Processor,
    queue_url: str,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    wait_time_seconds: int = 0,
    now: datetime | None = None,
) -> ProcessorBatchResult:
    """Receive one batch from `nse-process`, process each message, and delete terminal ones."""
    if not 1 <= max_messages <= 10:
        raise ValueError(f"max_messages must be between 1 and 10, got {max_messages!r}")
    if not 0 <= wait_time_seconds <= 20:
        raise ValueError(f"wait_time_seconds must be between 0 and 20, got {wait_time_seconds!r}")

    response = sqs_client.receive_message(
        QueueUrl=queue_url,
        MaxNumberOfMessages=max_messages,
        WaitTimeSeconds=wait_time_seconds,
    )
    raw_messages: list[dict[str, Any]] = list(response.get("Messages", []))

    staged_count = 0
    unchanged_count = 0
    filtered_count = 0
    invalid_count = 0
    deferred_count = 0
    failed_count = 0
    results: list[Phase1Result] = []

    for raw_msg in raw_messages:
        receipt_handle = str(raw_msg["ReceiptHandle"])
        message_id = raw_msg.get("MessageId", "<unknown>")
        body = raw_msg.get("Body", "")

        try:
            process_msg = ProcessMessage.model_validate_json(body)
        except Exception:
            logger.exception("Failed to parse ProcessMessage from SQS message_id=%s", message_id)
            failed_count += 1
            continue

        try:
            result = processor.process_feed_item(conn, s3_client, process_msg, now=now)
        except StagingInProgressError as exc:
            logger.info(
                "Deferring SQS message_id=%s because staging is in progress: "
                "article_id=%s inflight_key=%s",
                message_id,
                exc.article_id,
                exc.inflight_staging_key,
            )
            deferred_count += 1
            results.append(
                Phase1Result(
                    status="deferred",
                    article_id=exc.article_id,
                    staging_key=exc.inflight_staging_key,
                )
            )
            continue
        except Exception:
            logger.exception(
                "Unexpected error processing SQS message_id=%s source=%s url=%s",
                message_id,
                process_msg.source_id,
                process_msg.raw_url,
            )
            _reset_aborted_transaction(conn)
            failed_count += 1
            continue

        results.append(result)
        if result.status in _DELETABLE_STATUSES:
            sqs_client.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
            if result.status == "staged":
                staged_count += 1
            elif result.status == "unchanged":
                unchanged_count += 1
            elif result.status == "filtered":
                filtered_count += 1
                logger.info(
                    "Filtered Phase 1 item: message_id=%s source=%s reason=%s",
                    message_id,
                    process_msg.source_id,
                    result.reason,
                )
            elif result.status == "invalid":
                invalid_count += 1
                logger.info(
                    "Dropped invalid Phase 1 item: message_id=%s source=%s reason=%s",
                    message_id,
                    process_msg.source_id,
                    result.reason,
                )
        else:
            deferred_count += 1

    return ProcessorBatchResult(
        received=len(raw_messages),
        staged=staged_count,
        unchanged=unchanged_count,
        filtered=filtered_count,
        invalid=invalid_count,
        deferred=deferred_count,
        failed=failed_count,
        results=tuple(results),
    )


def run_processor_loop(
    *,
    settings: Settings | None = None,
    once: bool = False,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    wait_time_seconds: int | None = None,
    stop_event: threading.Event | None = None,
    embedder: Embedder | None = None,
    lang_detector: LangPredictor | None = None,
) -> int:
    """Run the Phase 1 SQS processor continuously (or once with `once=True`)."""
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
    active_embedder: Embedder = (
        embedder if embedder is not None else get_embedder(cfg.embedding_model_dir)
    )
    active_lang_detector: LangPredictor = (
        lang_detector if lang_detector is not None else get_lang_detector(cfg.lid_model_path)
    )
    s3_client = create_s3_client(cfg)
    sqs_client = create_sqs_client(cfg)
    queue_url = sqs_client.get_queue_url(QueueName=cfg.queue_process)["QueueUrl"]
    article_fetch_queue_url = sqs_client.get_queue_url(QueueName=cfg.queue_article_fetch)[
        "QueueUrl"
    ]
    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=active_embedder,
        staging_bucket=cfg.staging_bucket,
        sqs_client=sqs_client,
        article_fetch_queue_url=article_fetch_queue_url,
        lang_detector=active_lang_detector,
    )

    shutdown = stop_event or threading.Event()
    install_signals = stop_event is None and threading.current_thread() is threading.main_thread()
    if install_signals:

        def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
            shutdown.set()

        signal.signal(signal.SIGTERM, _handle_shutdown)
        signal.signal(signal.SIGINT, _handle_shutdown)

    with psycopg.connect(cfg.database_url) as conn:
        while not shutdown.is_set():
            batch = process_sqs_once(
                conn,
                s3_client,
                sqs_client,
                processor=processor,
                queue_url=queue_url,
                max_messages=max_messages,
                wait_time_seconds=effective_wait,
            )
            if batch.received > 0:
                logger.info(
                    "Processed SQS batch: received=%d staged=%d unchanged=%d "
                    "filtered=%d invalid=%d deferred=%d failed=%d",
                    batch.received,
                    batch.staged,
                    batch.unchanged,
                    batch.filtered,
                    batch.invalid,
                    batch.deferred,
                    batch.failed,
                )
            if once:
                break

    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse processor`."""
    parser = argparse.ArgumentParser(
        prog="nse processor",
        description="Process SQS feed items into write-once staged snapshots (Phase 1).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Receive and process a single SQS batch and exit.",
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
    return run_processor_loop(
        once=args.once,
        max_messages=args.max_messages,
        wait_time_seconds=args.wait_time,
    )


if __name__ == "__main__":
    sys.exit(main())
