"""Phase 1 & Phase 2 processor: stage and enrich snapshots (D4, D5, D7, D8, D14, §4.1, §4.3)."""

from __future__ import annotations

import argparse
import gzip
import logging
import signal
import sys
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from types import FrameType
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit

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
    StagedArticleDelete,
    StagedArticleUpsert,
    SummarySource,
    UrlAliasInput,
)
from nse.db.quality import (
    record_filtered_reason,
    record_invalid_reason,
    record_lang_disagreement,
    record_page_extraction_outcome,
)
from nse.embeddings.e5 import Embedder, build_passage_text, get_embedder
from nse.extraction import extract_article
from nse.langid import LangPredictor, get_lang_detector, identify_language
from nse.local_stack import create_s3_client, create_sqs_client
from nse.politeness.tdm import is_tdm_reserved
from nse.seeds import PublisherConfig, SeedConfig, load_seed_config
from nse.staging.commit import (
    S3PutObjectClient,
    StagingInProgressError,
    assert_no_open_transaction,
    stage_snapshot,
)
from nse.staging.keys import S3GetObjectClient, coerce_utc_datetime, read_staged_snapshot
from nse.staging.merge import (
    FUTURE_DATE_TOLERANCE as FUTURE_DATE_TOLERANCE,
)
from nse.staging.merge import (
    IncomingArticleFields,
    build_merged_snapshot,
    clean_optional_text,
    merge_article_fields,
    needs_new_version,
    resolve_published_at,
    truncate_summary,
)
from nse.staging.phase2_outbox import (
    SQSArticleFetchSendClient,
    complete_phase2_fetch,
    compute_body_content_hash,
    enqueue_phase2_if_pending,
    should_skip_unchanged_body,
)
from nse.urls.identity import (
    ArticleIdentity,
    register_url_alias,
    resolve_or_create_article_identity,
)
from nse.urls.normalize import InvalidUrlError, extract_url_host, normalize_url, url_sha256
from nse.workers.feed_poller import compute_item_fingerprint

logger = logging.getLogger(__name__)

type ProcessStatus = Literal[
    "staged",
    "unchanged",
    "skipped_unchanged",
    "filtered",
    "invalid",
    "deferred",
]
type Phase1Status = ProcessStatus

DEFAULT_MAX_MESSAGES = 10
DEFAULT_WAIT_TIME_SECONDS = 20
_MAX_SUPERSEDED_HOPS = 10
_DELETABLE_STATUSES: frozenset[ProcessStatus] = frozenset(
    {"staged", "unchanged", "skipped_unchanged", "filtered", "invalid"}
)


class S3ReadWriteClient(S3PutObjectClient, S3GetObjectClient, Protocol):
    """S3 client supporting both write-once PUTs and reading bronze/staging objects."""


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
class ProcessResult:
    """Outcome of processing a single Phase 1 or Phase 2 `ProcessMessage`."""

    status: ProcessStatus
    article_id: str | None = None
    version: int | None = None
    staging_key: str | None = None
    reason: RejectionReason | None = None
    snapshot: StagedArticleUpsert | None = None


Phase1Result = ProcessResult


@dataclass(frozen=True, slots=True)
class ProcessorBatchResult:
    """Summary returned by a single `process_sqs_once` SQS receive/process pass."""

    received: int = 0
    staged: int = 0
    unchanged: int = 0
    skipped_unchanged: int = 0
    filtered: int = 0
    invalid: int = 0
    deferred: int = 0
    failed: int = 0
    results: tuple[ProcessResult, ...] = ()


@dataclass(frozen=True, slots=True)
class Phase2BodyCheckResult:
    """Outcome of checking whether a Phase 2 article body hash changed."""

    status: Literal["unchanged", "changed"]
    article_id: str
    content_hash: str


@dataclass(frozen=True, slots=True)
class _Phase2RegistryTarget:
    article_id: str
    raw_url: str
    last_staged_key: str | None
    inflight_staging_key: str | None
    phase2_state: str | None
    last_body_content_hash: str | None


def parse_s3_pointer(pointer: str) -> tuple[str, str]:
    """Parse an `s3://{bucket}/{key}` URI into `(bucket, key)`."""
    if not pointer or not pointer.strip():
        raise ValueError("bronze_pointer must be a non-empty string")
    parsed = urlsplit(pointer.strip())
    if parsed.scheme.lower() != "s3" or not parsed.netloc or not parsed.path.lstrip("/"):
        raise ValueError(f"Expected s3://bucket/key URI, got {pointer!r}")
    return parsed.netloc, parsed.path.lstrip("/")


def _read_bronze_html_bytes(s3_client: S3GetObjectClient, bronze_pointer: str) -> bytes:
    """Read raw HTML bytes from S3 bronze, decompressing gzip when compressed."""
    bucket, key = parse_s3_pointer(bronze_pointer)
    response = s3_client.get_object(Bucket=bucket, Key=key)
    payload = bytes(response["Body"].read())
    encoding = str(response.get("ContentEncoding") or "").strip().lower()
    if encoding == "gzip" or key.endswith(".gz") or payload.startswith(b"\x1f\x8b"):
        return gzip.decompress(payload)
    return payload


def _clean_optional_text(value: str | None) -> str | None:
    return clean_optional_text(value)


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
    candidates: list[tuple[datetime | None, PublishedAtSource]] = []
    if feed_published_at is not None:
        candidates.append((feed_published_at, "feed"))
    candidates.append((first_seen_at, "first_seen"))
    return resolve_published_at(
        candidates,
        reference_time=now,
        first_seen_at=first_seen_at,
        future_tolerance=FUTURE_DATE_TOLERANCE,
    )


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


def _resolve_phase2_target(
    conn: psycopg.Connection[Any],
    message: ProcessMessage,
) -> _Phase2RegistryTarget:
    """Resolve `article_id` in `ctl.article_registry`, following any `superseded_by` chain."""
    candidate_id = message.article_id.strip() if message.article_id else None

    with conn.transaction(), conn.cursor() as cur:
        if not candidate_id:
            lookup_hashes: list[str] = []
            for url_val in (message.raw_url, message.final_url):
                if not url_val:
                    continue
                try:
                    lookup_hashes.append(url_sha256(normalize_url(url_val)))
                except InvalidUrlError:
                    continue
            if lookup_hashes:
                cur.execute(
                    """
                    SELECT article_id
                    FROM ctl.url_aliases
                    WHERE alias_hash = ANY(%s)
                    LIMIT 1;
                    """,
                    (lookup_hashes,),
                )
                alias_row = cur.fetchone()
                if alias_row is not None:
                    candidate_id = str(alias_row[0])

        if not candidate_id:
            raise KeyError(f"Cannot resolve article_id for article_page url={message.raw_url!r}")

        current_id = candidate_id
        for _ in range(_MAX_SUPERSEDED_HOPS):
            cur.execute(
                """
                SELECT
                    article_id,
                    raw_url,
                    last_staged_key,
                    inflight_staging_key,
                    phase2_state,
                    last_body_content_hash,
                    superseded_by
                FROM ctl.article_registry
                WHERE article_id = %s;
                """,
                (current_id,),
            )
            row = cur.fetchone()
            if row is None:
                raise KeyError(f"Article not found in ctl.article_registry: {current_id!r}")

            superseded_by = str(row[6]) if row[6] is not None else None
            if superseded_by is not None:
                current_id = superseded_by
                continue

            return _Phase2RegistryTarget(
                article_id=str(row[0]),
                raw_url=str(row[1]),
                last_staged_key=str(row[2]) if row[2] is not None else None,
                inflight_staging_key=str(row[3]) if row[3] is not None else None,
                phase2_state=str(row[4]) if row[4] is not None else None,
                last_body_content_hash=str(row[5]) if row[5] is not None else None,
            )

    raise RuntimeError(
        f"Exceeded {_MAX_SUPERSEDED_HOPS} superseded_by hops starting from {candidate_id!r}"
    )


def _mark_phase2_skipped(
    conn: psycopg.Connection[Any],
    article_id: str,
    *,
    now: datetime,
) -> None:
    """Mark pending/enqueued/recheck Phase 2 work as skipped."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.article_registry
            SET phase2_state = 'skipped',
                phase2_due_at = NULL,
                phase2_recheck_done = CASE
                    WHEN phase2_state = 'recheck_enqueued' THEN TRUE
                    ELSE phase2_recheck_done
                END,
                phase2_updated_at = %s,
                updated_at = now()
            WHERE article_id = %s
              AND phase2_state IN ('pending', 'enqueued', 'done', 'recheck_enqueued');
            """,
            (now, article_id),
        )


def _load_existing_upsert_snapshot(
    s3_client: S3GetObjectClient,
    staging_bucket: str,
    last_staged_key: str | None,
) -> tuple[StagedArticleUpsert | None, bool]:
    """Load `last_staged_key` from S3 staging. Returns `(snapshot, is_tombstone)`."""
    if last_staged_key is None:
        return None, False
    loaded = read_staged_snapshot(s3_client, staging_bucket, last_staged_key)
    if isinstance(loaded, StagedArticleDelete):
        return None, True
    return loaded, False


def _register_phase2_aliases(
    conn: psycopg.Connection[Any],
    *,
    article_id: str,
    raw_url: str,
    final_url: str | None,
    canonical_url: str | None,
) -> list[UrlAliasInput]:
    """Register `final_url` (`redirect`) and `canonical_url` (`canonical`) for `article_id`."""
    try:
        raw_hash = url_sha256(normalize_url(raw_url))
    except InvalidUrlError:
        raw_hash = ""

    registered: list[UrlAliasInput] = []
    seen_hashes: set[str] = {raw_hash} if raw_hash else set()

    candidates: list[tuple[str | None, Literal["redirect", "canonical"]]] = [
        (final_url, "redirect"),
        (canonical_url, "canonical"),
    ]
    for candidate_url, kind in candidates:
        cleaned = clean_optional_text(candidate_url)
        if cleaned is None:
            continue
        try:
            normalized = normalize_url(cleaned)
        except InvalidUrlError:
            continue
        alias_hash = url_sha256(normalized)
        if alias_hash in seen_hashes:
            continue
        seen_hashes.add(alias_hash)
        alias_rec = register_url_alias(conn, article_id, normalized, kind)
        if alias_rec.article_id == article_id:
            registered.append(
                UrlAliasInput(
                    url=alias_rec.url,
                    alias_hash=alias_rec.alias_hash,
                    kind=alias_rec.kind,
                )
            )
    return registered


class Processor:
    """Stages Phase 1 feed items and Phase 2 article pages into S3 staging (Invariant 1, §4.3)."""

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

    def process_message(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3PutObjectClient,
        message: ProcessMessage,
        *,
        now: datetime | None = None,
        sqs_client: SQSArticleFetchSendClient | None = None,
        article_fetch_queue_url: str | None = None,
        enqueue_phase2: bool = True,
    ) -> ProcessResult:
        """Dispatch a `ProcessMessage` to Phase 1 (`feed_item`) or Phase 2 (`article_page`)."""
        if message.kind == "feed_item":
            return self.process_feed_item(
                conn,
                s3_client,
                message,
                now=now,
                sqs_client=sqs_client,
                article_fetch_queue_url=article_fetch_queue_url,
                enqueue_phase2=enqueue_phase2,
            )
        if message.kind == "article_page":
            get_obj = getattr(s3_client, "get_object", None)
            if not callable(get_obj):
                raise TypeError(
                    "s3_client must implement get_object and put_object for article_page messages"
                )
            return self.process_article_page(
                conn,
                s3_client,  # type: ignore[arg-type]
                message,
                now=now,
            )
        raise ValueError(f"Unsupported ProcessMessage kind: {message.kind!r}")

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
    ) -> ProcessResult:
        """Validate, identify language, resolve identity, embed, and stage a Phase 1 item."""
        if message.kind != "feed_item":
            raise ValueError(f"Phase1Processor only handles kind='feed_item', got {message.kind!r}")

        # Validate Phase 1 inputs BEFORE any identity creation, embedding, or staging.
        clean_title = _clean_optional_text(message.title)
        if clean_title is None:
            return ProcessResult(status="invalid", reason=InvalidReason.MISSING_TITLE)

        try:
            normalize_url(message.raw_url)
        except InvalidUrlError:
            return ProcessResult(status="invalid", reason=InvalidReason.INVALID_URL)

        publisher = self.seed_config.get_publisher(message.source_id)

        assert_no_open_transaction(conn)

        staged_at = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        raw_clean_summary = _clean_optional_text(message.summary)
        clean_summary = truncate_summary(raw_clean_summary)

        # Stage 3: Language identification + fallback rules (D8, §5.2).
        active_detector: LangPredictor = (
            self.lang_detector if self.lang_detector is not None else get_lang_detector()
        )
        lang_result = identify_language(
            title=clean_title,
            summary=raw_clean_summary,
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
            return ProcessResult(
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
        fingerprint = compute_item_fingerprint(clean_title, raw_clean_summary, updated_at)

        last_staged_key, stored_fingerprint, inflight_staging_key = _load_registry_staging_state(
            conn, identity.article_id
        )
        if last_staged_key is not None and stored_fingerprint == fingerprint:
            return ProcessResult(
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

        # If an earlier written snapshot exists and s3_client supports reading, merge onto it so
        # Phase 2 fields (body, canonical_url, jsonld date) are never lost on a feed update.
        existing_snapshot: StagedArticleUpsert | None = None
        if last_staged_key is not None and callable(getattr(s3_client, "get_object", None)):
            existing_snapshot, is_tombstone = _load_existing_upsert_snapshot(
                s3_client,  # type: ignore[arg-type]
                self.staging_bucket,
                last_staged_key,
            )
            if is_tombstone:
                return ProcessResult(
                    status="filtered",
                    article_id=identity.article_id,
                    reason=FilteredReason.BLOCKED,
                )

        summary_source: SummarySource = "rss" if clean_summary is not None else "none"
        feed_guid = _clean_optional_text(message.feed_guid)
        categories = list(message.categories)

        built_snapshot: StagedArticleUpsert | None = None

        if existing_snapshot is not None:
            incoming = IncomingArticleFields(
                source_kind="feed",
                ingest_path="live",
                source_id=publisher.id,
                raw_url=identity.normalized_url,
                bronze_pointer=message.bronze_pointer,
                feed_bronze_pointer=message.bronze_pointer,
                staged_at=staged_at,
                pipeline_version=self.pipeline_version,
                article_id=identity.article_id,
                published_day=identity.published_day,
                first_seen_at=identity.first_seen_at,
                feed_guid=feed_guid,
                categories=tuple(categories),
                title=clean_title,
                summary=clean_summary,
                summary_source=summary_source,
                published_at=message.published_at,
                published_at_source="feed" if message.published_at is not None else None,
                updated_at=updated_at,
                lang=lang_result.lang,
                lang_confidence=lang_result.lang_confidence,
                lang_source=lang_result.lang_source,
                aliases=(
                    UrlAliasInput(
                        url=identity.normalized_url,
                        alias_hash=identity.alias_hash,
                        kind="raw",
                    ),
                ),
            )
            merged = merge_article_fields(
                existing_snapshot,
                incoming,
                embedding_model=self.embedder.embedding_model,
                reference_time=staged_at,
            )
            embedding = (
                self.embedder.embed_passage(merged.passage_text)
                if merged.needs_reembed
                else list(existing_snapshot.embedding)
            )

            def _build_merged_feed_snapshot(version: int) -> StagedArticleUpsert:
                nonlocal built_snapshot
                built_snapshot = build_merged_snapshot(
                    merged,
                    version=version,
                    embedding=embedding,
                )
                return built_snapshot

            snapshot_builder = _build_merged_feed_snapshot
        else:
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

            def _build_fresh_snapshot(version: int) -> StagedArticleUpsert:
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

            snapshot_builder = _build_fresh_snapshot

        staged = stage_snapshot(
            conn,
            s3_client,
            bucket=self.staging_bucket,
            article_id=identity.article_id,
            path="live",
            staged_at=staged_at,
            build_snapshot=snapshot_builder,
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

        return ProcessResult(
            status="staged",
            article_id=identity.article_id,
            version=staged.version,
            staging_key=staged.staging_key,
            reason=None,
            snapshot=built_snapshot,
        )

    def process_article_page(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3ReadWriteClient,
        message: ProcessMessage,
        *,
        now: datetime | None = None,
    ) -> ProcessResult:
        """Extract, identify language, merge (§4.3), embed, and stage a Phase 2 page."""
        if message.kind != "article_page":
            raise ValueError(
                f"Processor.process_article_page only handles kind='article_page', "
                f"got {message.kind!r}"
            )

        publisher = self.seed_config.get_publisher(message.source_id)
        assert_no_open_transaction(conn)

        staged_at = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        fetched_at = (
            coerce_utc_datetime(message.fetched_at, field_name="fetched_at")
            if message.fetched_at is not None
            else staged_at
        )

        # 1. Resolve target article_id (following superseded_by) and check inflight state.
        target = _resolve_phase2_target(conn, message)
        if target.inflight_staging_key is not None:
            raise StagingInProgressError(
                article_id=target.article_id,
                inflight_staging_key=target.inflight_staging_key,
            )

        # Load last `written` snapshot and raw bronze HTML outside any DB transaction.
        assert_no_open_transaction(conn)
        existing_snapshot, is_tombstone = _load_existing_upsert_snapshot(
            s3_client,
            self.staging_bucket,
            target.last_staged_key,
        )
        if is_tombstone:
            _mark_phase2_skipped(conn, target.article_id, now=staged_at)
            return ProcessResult(
                status="filtered",
                article_id=target.article_id,
                reason=FilteredReason.BLOCKED,
            )

        raw_html_bytes = _read_bronze_html_bytes(s3_client, message.bronze_pointer)

        # 2. Check TDM opt-out in ctl.host_state across URL hosts + publisher hosts (D4).
        check_url = message.final_url or target.raw_url
        tdm_opted_out = is_tdm_reserved(
            conn,
            check_url,
            publisher_hosts=publisher.article_hosts,
            fetch_if_missing=False,
            now=staged_at,
        )
        if not tdm_opted_out and message.final_url and message.final_url != target.raw_url:
            tdm_opted_out = is_tdm_reserved(
                conn,
                target.raw_url,
                publisher_hosts=publisher.article_hosts,
                fetch_if_missing=False,
                now=staged_at,
            )

        if tdm_opted_out:
            lang_for_counts = (
                existing_snapshot.lang if existing_snapshot is not None else publisher.lang
            )
            record_filtered_reason(
                conn,
                publisher.id,
                FilteredReason.TDM_OPT_OUT,
                lang=lang_for_counts,
                day=staged_at.date(),
            )
            _mark_phase2_skipped(conn, target.article_id, now=staged_at)
            if existing_snapshot is not None and existing_snapshot.body_text is not None:
                strip_incoming = IncomingArticleFields(
                    source_kind="html",
                    ingest_path=existing_snapshot.ingest_path,
                    source_id=publisher.id,
                    raw_url=existing_snapshot.raw_url,
                    bronze_pointer=message.bronze_pointer,
                    staged_at=staged_at,
                    fetched_at=fetched_at,
                    pipeline_version=self.pipeline_version,
                    tdm_reserved=True,
                    lang=existing_snapshot.lang,
                    lang_confidence=existing_snapshot.lang_confidence,
                    lang_source=existing_snapshot.lang_source,
                )
                stripped = merge_article_fields(
                    existing_snapshot,
                    strip_incoming,
                    embedding_model=self.embedder.embedding_model,
                    reference_time=staged_at,
                )
                strip_embedding = (
                    self.embedder.embed_passage(stripped.passage_text)
                    if stripped.needs_reembed
                    else list(existing_snapshot.embedding)
                )
                stage_snapshot(
                    conn,
                    s3_client,
                    bucket=self.staging_bucket,
                    article_id=target.article_id,
                    path=stripped.ingest_path,
                    staged_at=staged_at,
                    build_snapshot=lambda v: build_merged_snapshot(
                        stripped,
                        version=v,
                        embedding=strip_embedding,
                    ),
                    set_phase2_pending=False,
                    source_id=publisher.id,
                    raw_url=existing_snapshot.raw_url,
                )
            return ProcessResult(
                status="filtered",
                article_id=target.article_id,
                reason=FilteredReason.TDM_OPT_OUT,
            )

        # 3. Extract article HTML (TASK-25).
        extraction_url = message.final_url or target.raw_url
        extraction = extract_article(
            raw_html_bytes,
            url=extraction_url,
            http_charset=message.http_charset,
        )
        if extraction.status == "invalid":
            invalid_reason = extraction.invalid_reason or InvalidReason.EMPTY_EXTRACTION
            count_lang = (
                extraction.declared_lang
                or (existing_snapshot.lang if existing_snapshot is not None else None)
                or publisher.lang
            )
            record_invalid_reason(
                conn,
                publisher.id,
                invalid_reason,
                lang=count_lang,
                day=staged_at.date(),
            )
            return ProcessResult(
                status="invalid",
                article_id=target.article_id,
                reason=invalid_reason,
            )

        # 4. Identify language on extracted body (when stored) or title + summary (§5.2, TASK-26).
        active_detector: LangPredictor = (
            self.lang_detector if self.lang_detector is not None else get_lang_detector()
        )
        langid_title = (
            existing_snapshot.title if existing_snapshot is not None else extraction.title
        )
        langid_summary = (
            existing_snapshot.summary
            if (existing_snapshot is not None and existing_snapshot.summary is not None)
            else extraction.meta_description
        )
        lang_result = identify_language(
            title=langid_title,
            summary=langid_summary,
            body=extraction.body,
            declared_lang=extraction.declared_lang,
            seed_lang=publisher.lang,
            supported_languages=self.seed_config.supported_languages,
            predictor=active_detector,
        )
        if lang_result.lang_disagreement:
            record_lang_disagreement(
                conn,
                publisher.id,
                lang_result.lang,
                day=staged_at.date(),
            )
        if not lang_result.accepted:
            filtered_reason = lang_result.filtered_reason or FilteredReason.UNSUPPORTED_LANGUAGE
            record_filtered_reason(
                conn,
                publisher.id,
                filtered_reason,
                lang=lang_result.lang,
                day=staged_at.date(),
            )
            _mark_phase2_skipped(conn, target.article_id, now=staged_at)
            return ProcessResult(
                status="filtered",
                article_id=target.article_id,
                reason=filtered_reason,
            )

        # 5. Register final_url (redirect) and rel=canonical (canonical) as aliases of article_id.
        new_aliases = _register_phase2_aliases(
            conn,
            article_id=target.article_id,
            raw_url=target.raw_url,
            final_url=message.final_url,
            canonical_url=extraction.canonical_url,
        )

        # 6. Merge incoming Phase 2 fields onto last `written` snapshot (§4.3).
        incoming_summary = truncate_summary(extraction.meta_description)
        incoming_summary_source: SummarySource = (
            "meta_description" if incoming_summary is not None else "none"
        )
        incoming = IncomingArticleFields(
            source_kind="html",
            ingest_path=existing_snapshot.ingest_path if existing_snapshot is not None else "live",
            source_id=publisher.id,
            raw_url=existing_snapshot.raw_url if existing_snapshot is not None else target.raw_url,
            bronze_pointer=message.bronze_pointer,
            staged_at=staged_at,
            article_id=target.article_id,
            fetched_at=fetched_at,
            final_url=message.final_url,
            canonical_url=extraction.canonical_url,
            categories=extraction.categories,
            title=extraction.title,
            summary=incoming_summary,
            summary_source=incoming_summary_source,
            published_at=extraction.published_at,
            published_at_source=extraction.published_at_source,
            updated_at=extraction.updated_at,
            body_text=extraction.body,
            content_hash=extraction.content_hash,
            tdm_reserved=False,
            lang=lang_result.lang,
            lang_confidence=lang_result.lang_confidence,
            lang_source=lang_result.lang_source,
            aliases=tuple(new_aliases),
            pipeline_version=self.pipeline_version,
        )
        merged = merge_article_fields(
            existing_snapshot,
            incoming,
            embedding_model=self.embedder.embedding_model,
            reference_time=staged_at,
        )

        # 7. Handle body_too_short (< 200 chars): count filtered, never quarantine, keep <= 2.
        if extraction.status == "filtered":
            short_reason = extraction.filtered_reason or FilteredReason.BODY_TOO_SHORT
            record_filtered_reason(
                conn,
                publisher.id,
                short_reason,
                lang=lang_result.lang,
                day=staged_at.date(),
            )
            record_page_extraction_outcome(
                conn,
                publisher.id,
                merged.lang,
                body_stored=False,
                day=staged_at.date(),
            )

            staged_short_version: int | None = None
            staged_short_key: str | None = None
            built_short: StagedArticleUpsert | None = None
            if existing_snapshot is not None and needs_new_version(existing_snapshot, merged):
                short_embedding = (
                    self.embedder.embed_passage(merged.passage_text)
                    if merged.needs_reembed
                    else list(existing_snapshot.embedding)
                )

                def _build_short(version: int) -> StagedArticleUpsert:
                    nonlocal built_short
                    built_short = build_merged_snapshot(
                        merged,
                        version=version,
                        embedding=short_embedding,
                    )
                    return built_short

                staged_short = stage_snapshot(
                    conn,
                    s3_client,
                    bucket=self.staging_bucket,
                    article_id=target.article_id,
                    path=merged.ingest_path,
                    staged_at=staged_at,
                    build_snapshot=_build_short,
                    set_phase2_pending=False,
                    source_id=publisher.id,
                    raw_url=merged.raw_url,
                )
                staged_short_version = staged_short.version
                staged_short_key = staged_short.staging_key

            complete_phase2_fetch(
                conn,
                target.article_id,
                body_content_hash=None,
                is_recheck=message.recheck,
                now=staged_at,
            )
            return ProcessResult(
                status="filtered",
                article_id=target.article_id,
                version=staged_short_version,
                staging_key=staged_short_key,
                reason=short_reason,
                snapshot=built_short,
            )

        # 8. Body content_hash deduplication & no-op check (AC #5).
        if (
            extraction.content_hash is not None
            and should_skip_unchanged_body(
                conn,
                target.article_id,
                extraction.content_hash,
                is_recheck=message.recheck,
                now=staged_at,
            )
            and not needs_new_version(existing_snapshot, merged)
        ):
            return ProcessResult(
                status="skipped_unchanged",
                article_id=target.article_id,
                version=None,
                staging_key=target.last_staged_key,
            )

        if existing_snapshot is not None and not needs_new_version(existing_snapshot, merged):
            complete_phase2_fetch(
                conn,
                target.article_id,
                body_content_hash=merged.content_hash,
                is_recheck=message.recheck,
                now=staged_at,
            )
            return ProcessResult(
                status="skipped_unchanged",
                article_id=target.article_id,
                version=None,
                staging_key=target.last_staged_key,
            )

        # 9. Recompute embedding only when input changed (D14), stage version = prev + 1.
        embedding = (
            self.embedder.embed_passage(merged.passage_text)
            if (existing_snapshot is None or merged.needs_reembed)
            else list(existing_snapshot.embedding)
        )

        built_snapshot: StagedArticleUpsert | None = None

        def _build_phase2_snapshot(version: int) -> StagedArticleUpsert:
            nonlocal built_snapshot
            built_snapshot = build_merged_snapshot(
                merged,
                version=version,
                embedding=embedding,
            )
            return built_snapshot

        staged = stage_snapshot(
            conn,
            s3_client,
            bucket=self.staging_bucket,
            article_id=target.article_id,
            path=merged.ingest_path,
            staged_at=staged_at,
            build_snapshot=_build_phase2_snapshot,
            set_phase2_pending=False,
            source_id=publisher.id,
            raw_url=merged.raw_url,
        )

        record_page_extraction_outcome(
            conn,
            publisher.id,
            merged.lang,
            body_stored=merged.body_text is not None,
            day=staged_at.date(),
        )
        complete_phase2_fetch(
            conn,
            target.article_id,
            body_content_hash=merged.content_hash,
            is_recheck=message.recheck,
            now=staged_at,
        )

        return ProcessResult(
            status="staged",
            article_id=target.article_id,
            version=staged.version,
            staging_key=staged.staging_key,
            reason=None,
            snapshot=built_snapshot,
        )


Phase1Processor = Processor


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
) -> ProcessResult:
    """Convenience function to process a single Phase 1 `ProcessMessage`."""
    processor = Processor(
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
    processor: Processor,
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
    skipped_unchanged_count = 0
    filtered_count = 0
    invalid_count = 0
    deferred_count = 0
    failed_count = 0
    results: list[ProcessResult] = []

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
            result = processor.process_message(conn, s3_client, process_msg, now=now)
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
                ProcessResult(
                    status="deferred",
                    article_id=exc.article_id,
                    staging_key=exc.inflight_staging_key,
                )
            )
            continue
        except Exception:
            logger.exception(
                "Unexpected error processing SQS message_id=%s kind=%s source=%s url=%s",
                message_id,
                process_msg.kind,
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
            elif result.status == "skipped_unchanged":
                skipped_unchanged_count += 1
            elif result.status == "filtered":
                filtered_count += 1
                logger.info(
                    "Filtered %s item: message_id=%s source=%s reason=%s",
                    process_msg.kind,
                    message_id,
                    process_msg.source_id,
                    result.reason,
                )
            elif result.status == "invalid":
                invalid_count += 1
                logger.info(
                    "Dropped invalid %s item: message_id=%s source=%s reason=%s",
                    process_msg.kind,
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
        skipped_unchanged=skipped_unchanged_count,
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
    """Run the Phase 1 & Phase 2 SQS processor continuously (or once with `once=True`)."""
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
    processor = Processor(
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
                    "skipped_unchanged=%d filtered=%d invalid=%d deferred=%d failed=%d",
                    batch.received,
                    batch.staged,
                    batch.unchanged,
                    batch.skipped_unchanged,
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
        description="Process SQS feed items and article pages into staged snapshots.",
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
