"""Resumable streaming CC-NEWS WARC backfill runner (D3, D6, D8, §4.1, §4.3)."""

from __future__ import annotations

import io
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from email.message import Message
from typing import Any, BinaryIO, Protocol, cast
from urllib.parse import urlsplit

import httpx
import psycopg
from pydantic import ValidationError
from warcio.archiveiterator import ArchiveIterator

import nse
from nse.backfill.cc_news import validate_cc_news_base_url
from nse.backfill.ledger import (
    DEFAULT_BACKFILL_LEASE_SECONDS,
    MAX_BACKFILL_ATTEMPTS,
    BackfillLedgerCounters,
    claim_next_warc,
    complete_warc,
    fail_warc,
    renew_warc_lease,
)
from nse.backfill.policy import filter_backfill_record_if_blocked
from nse.config import Settings, get_settings
from nse.contracts.reasons import FilteredReason, InvalidReason, OutcomeKind
from nse.contracts.snapshots import (
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.db.blocklist import is_blocked
from nse.db.quality import (
    record_lang_check,
    record_page_extraction_outcome,
    record_staged_quality_metrics,
)
from nse.embeddings.e5 import Embedder, get_embedder
from nse.extraction import extract_article
from nse.extraction.metadata import parse_html_datetime
from nse.langid import LangPredictor, get_lang_detector, identify_language
from nse.politeness.client import PolitenessClient
from nse.politeness.state import ensure_connection_idle, resolve_utc_now
from nse.politeness.tdm import is_tdm_reserved
from nse.seeds import PublisherConfig, SeedConfig, load_seed_config
from nse.staging.commit import (
    S3PutObjectClient,
    assert_no_open_transaction,
    stage_snapshot,
)
from nse.staging.keys import S3GetObjectClient, coerce_utc_datetime, read_staged_snapshot
from nse.staging.merge import (
    IncomingArticleFields,
    build_merged_snapshot,
    clean_optional_text,
    merge_article_fields,
    merge_loser_snapshot_onto_survivor,
    needs_new_version,
    should_recompute_embedding,
)
from nse.urls.identity import (
    ArticleIdentity,
    resolve_or_create_article_identity,
)
from nse.urls.normalize import InvalidUrlError, normalize_url, url_sha256
from nse.validation import (
    S3QuarantinePutClient,
    route_filtered_outcome,
    route_invalid_outcome,
    validate_phase2_extraction,
)
from nse.workers.processor import (
    _register_phase2_aliases_and_resolve_collisions,
    _stage_collision_tombstones,
)

logger = logging.getLogger(__name__)

_HTML_MEDIA_TYPES: frozenset[str] = frozenset({"text/html", "application/xhtml+xml"})
_MAX_SUPERSEDED_HOPS: int = 10
_DEFAULT_LEASE_RENEW_INTERVAL_RECORDS: int = 500


class S3BackfillClient(S3PutObjectClient, S3GetObjectClient, Protocol):
    """S3 client supporting staging reads/writes and quarantine envelope writes."""


class _HttpChunkStream(io.RawIOBase):
    """Stream adapter exposing an `httpx.Response.iter_bytes()` iterator as a readable stream."""

    def __init__(self, chunks: Iterator[bytes]) -> None:
        self._chunks = chunks
        self._buffer = bytearray()
        self._eof = False

    def readable(self) -> bool:
        return True

    def readinto(self, b: bytearray | memoryview) -> int:  # type: ignore[override]
        if self._eof and not self._buffer:
            return 0
        while not self._buffer and not self._eof:
            try:
                chunk = next(self._chunks)
            except StopIteration:
                self._eof = True
                break
            if chunk:
                self._buffer.extend(chunk)
        if not self._buffer:
            return 0
        n = min(len(b), len(self._buffer))
        b[:n] = self._buffer[:n]
        del self._buffer[:n]
        return n


@dataclass(frozen=True, slots=True)
class BackfillRunResult:
    """Structured summary returned by `run_backfill`."""

    warcs_processed: int
    warcs_succeeded: int
    warcs_failed: int
    records_read: int
    records_matched: int
    records_staged: int
    records_filtered: int
    records_invalid: int

    def to_dict(self) -> dict[str, int]:
        """Serialize summary to a JSON-friendly dictionary."""
        return {
            "warcs_processed": self.warcs_processed,
            "warcs_succeeded": self.warcs_succeeded,
            "warcs_failed": self.warcs_failed,
            "records_read": self.records_read,
            "records_matched": self.records_matched,
            "records_staged": self.records_staged,
            "records_filtered": self.records_filtered,
            "records_invalid": self.records_invalid,
        }


def build_warc_bronze_pointer(warc_path: str, *, offset: int, length: int) -> str:
    """Build a D3 `warc://` bronze pointer with byte offset and length."""
    cleaned = warc_path.strip().lstrip("/")
    if not cleaned:
        raise ValueError("warc_path must be a non-empty string")
    if isinstance(offset, bool) or offset < 0:
        raise ValueError(f"offset must be >= 0, got {offset!r}")
    if isinstance(length, bool) or length <= 0:
        raise ValueError(f"length must be > 0, got {length!r}")
    return f"warc://{cleaned}#offset={offset}&length={length}"


def parse_warc_date(raw_value: str | None) -> datetime | None:
    """Parse a `WARC-Date` header into a UTC-aware datetime."""
    if raw_value is None or not raw_value.strip():
        return None
    return parse_html_datetime(raw_value.strip())


def parse_content_type_header(raw_header: str | None) -> tuple[str | None, str | None]:
    """Extract `(media_type, charset)` from an HTTP `Content-Type` header."""
    if raw_header is None or not raw_header.strip():
        return None, None
    msg = Message()
    msg["content-type"] = raw_header.strip()
    media_type = msg.get_content_type().lower().strip()
    charset = msg.get_content_charset()
    if charset is not None:
        charset = charset.strip() or None
    return media_type or None, charset


def is_html_media_type(media_type: str | None) -> bool:
    """Return True if an HTTP media type is HTML or XHTML."""
    return media_type in _HTML_MEDIA_TYPES


def _load_registry_state(
    conn: psycopg.Connection[Any],
    article_id: str,
) -> tuple[str | None, str | None, str | None]:
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT last_staged_key, inflight_staging_key, superseded_by
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (article_id,),
        )
        row = cur.fetchone()
    if row is None:
        return None, None, None
    return (
        str(row[0]) if row[0] is not None else None,
        str(row[1]) if row[1] is not None else None,
        str(row[2]) if row[2] is not None else None,
    )


def _load_existing_upsert_snapshot(
    s3_client: S3GetObjectClient,
    staging_bucket: str,
    last_staged_key: str | None,
) -> tuple[StagedArticleUpsert | None, bool]:
    if not last_staged_key:
        return None, False
    snapshot = read_staged_snapshot(s3_client, staging_bucket, last_staged_key)
    if isinstance(snapshot, StagedArticleDelete):
        return None, True
    return snapshot, False


def _dedupe_alias_inputs(aliases: list[UrlAliasInput]) -> list[UrlAliasInput]:
    by_hash: dict[str, UrlAliasInput] = {}
    for alias in aliases:
        by_hash.setdefault(alias.alias_hash, alias)
    return list(by_hash.values())


def _stage_collision_tombstone(
    conn: psycopg.Connection[Any],
    s3_client: S3BackfillClient,
    *,
    staging_bucket: str,
    loser_id: str,
    survivor_id: str,
    staged_at: datetime,
    pipeline_version: str,
) -> None:
    last_staged_key, _inflight, _superseded = _load_registry_state(conn, loser_id)
    loser_snapshot, is_tombstone = _load_existing_upsert_snapshot(
        s3_client,
        staging_bucket,
        last_staged_key,
    )
    if is_tombstone:
        return

    published_day = loser_snapshot.published_day if loser_snapshot is not None else staged_at.date()
    source_id = loser_snapshot.source_id if loser_snapshot is not None else None
    raw_url = loser_snapshot.raw_url if loser_snapshot is not None else None

    def _build_tombstone(version: int) -> StagedArticleDelete:
        return StagedArticleDelete(
            article_id=loser_id,
            published_day=published_day,
            version=version,
            staged_at=staged_at,
            superseded_by=survivor_id,
            pipeline_version=pipeline_version,
        )

    stage_snapshot(
        conn,
        s3_client,
        bucket=staging_bucket,
        article_id=loser_id,
        path="backfill",
        staged_at=staged_at,
        build_snapshot=_build_tombstone,
        set_phase2_pending=False,
        source_id=source_id,
        raw_url=raw_url,
    )


class BackfillRunner:
    """Streams CC-NEWS WARCs, applies D3 checks, extracts, merges, embeds, and stages."""

    def __init__(
        self,
        *,
        seed_config: SeedConfig,
        staging_bucket: str,
        quarantine_bucket: str,
        embedder: Embedder,
        lang_detector: LangPredictor,
        politeness: PolitenessClient,
        pipeline_version: str = nse.__version__,
    ) -> None:
        if not staging_bucket or not staging_bucket.strip():
            raise ValueError("staging_bucket must be a non-empty string")
        if not quarantine_bucket or not quarantine_bucket.strip():
            raise ValueError("quarantine_bucket must be a non-empty string")
        self.seed_config = seed_config
        self.staging_bucket = staging_bucket.strip()
        self.quarantine_bucket = quarantine_bucket.strip()
        self.embedder = embedder
        self.lang_detector = lang_detector
        self.politeness = politeness
        self.pipeline_version = pipeline_version

    def _resolve_target_identity(
        self,
        conn: psycopg.Connection[Any],
        *,
        normalized_url: str,
        source_id: str,
        now: datetime,
    ) -> tuple[ArticleIdentity, str | None]:
        identity = resolve_or_create_article_identity(
            conn,
            raw_url=normalized_url,
            source_id=source_id,
            first_seen_at=now,
        )
        current_id = identity.article_id
        for _ in range(_MAX_SUPERSEDED_HOPS):
            last_staged_key, inflight_key, superseded_by = _load_registry_state(conn, current_id)
            if superseded_by is None:
                return (
                    ArticleIdentity(
                        article_id=current_id,
                        normalized_url=identity.normalized_url,
                        alias_hash=identity.alias_hash,
                        published_day=identity.published_day,
                        first_seen_at=identity.first_seen_at,
                        is_new=identity.is_new,
                    ),
                    last_staged_key,
                )
            if inflight_key is not None:
                logger.debug("Skipping in-flight superseded article %s", current_id)
            current_id = superseded_by
        raise RuntimeError(f"Exceeded superseded_by chain limit for {identity.article_id}")

    def _process_matched_record(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3BackfillClient,
        *,
        warc_path: str,
        publisher: PublisherConfig,
        target_uri: str,
        host: str,
        record: Any,
        archive_iter: ArchiveIterator,
        staged_at: datetime,
    ) -> str:
        """Process a single matched WARC response record.

        Returns one of `"staged"`, `"filtered"`, `"invalid"`, `"skipped"`.
        """
        http_headers = record.http_headers
        if http_headers is None:
            return "skipped"

        raw_status = http_headers.get_statuscode()
        if str(raw_status).strip() != "200":
            return "skipped"

        media_type, http_charset = parse_content_type_header(
            http_headers.get_header("Content-Type")
        )
        if not is_html_media_type(media_type):
            return "skipped"

        try:
            normalized_url = normalize_url(target_uri)
        except InvalidUrlError as exc:
            route_invalid_outcome(
                conn,
                cast(S3QuarantinePutClient, s3_client),
                quarantine_bucket=self.quarantine_bucket,
                source_id=publisher.id,
                reason=InvalidReason.INVALID_URL,
                stage="validate",
                ingest_path="backfill",
                occurred_at=staged_at,
                lang=publisher.lang,
                host=host,
                raw_url=target_uri,
                error=str(exc),
                pipeline_version=self.pipeline_version,
            )
            return "invalid"

        # D3 step 3: robots.txt check (using pre-resolved DB cache from `backfill prepare`).
        robots_res = self.politeness.check_robots(conn, normalized_url, now=staged_at)
        if not robots_res.allowed:
            route_filtered_outcome(
                conn,
                source_id=publisher.id,
                reason=FilteredReason.ROBOTS_DISALLOWED,
                stage="validate",
                ingest_path="backfill",
                occurred_at=staged_at,
                lang=publisher.lang,
                host=host,
                raw_url=normalized_url,
                detail="Disallowed by robots.txt",
                pipeline_version=self.pipeline_version,
            )
            return "filtered"

        # D4 blocklist check.
        block_res = filter_backfill_record_if_blocked(
            conn,
            url=normalized_url,
            source_id=publisher.id,
            publisher_hosts=publisher.article_hosts,
            lang=publisher.lang,
            host=host,
            occurred_at=staged_at,
            pipeline_version=self.pipeline_version,
        )
        if block_res.blocked:
            return "filtered"

        # D4 TDM reservation check (pre-resolved in `ctl.host_state`).
        if is_tdm_reserved(
            conn,
            normalized_url,
            publisher_hosts=publisher.article_hosts,
            fetch_if_missing=False,
            now=staged_at,
        ):
            route_filtered_outcome(
                conn,
                source_id=publisher.id,
                reason=FilteredReason.TDM_OPT_OUT,
                stage="validate",
                ingest_path="backfill",
                occurred_at=staged_at,
                lang=publisher.lang,
                host=host,
                raw_url=normalized_url,
                detail="TDM opt-out reserved for host",
                pipeline_version=self.pipeline_version,
            )
            return "filtered"

        # D3 step 4: read payload via warcio (strips chunked & gzip Content-Encoding),
        # then capture exact gzip member offset & length for the warc:// pointer.
        raw_html_bytes = record.content_stream().read()
        offset = int(archive_iter.get_record_offset())
        length = int(archive_iter.get_record_length())
        bronze_pointer = build_warc_bronze_pointer(warc_path, offset=offset, length=length)
        warc_date = parse_warc_date(record.rec_headers.get_header("WARC-Date")) or staged_at

        extraction = extract_article(
            raw_html_bytes,
            url=normalized_url,
            http_charset=http_charset,
        )
        lang_result = None
        if extraction.status != "invalid":
            lang_result = identify_language(
                title=extraction.title,
                summary=extraction.meta_description,
                body=extraction.body,
                seed_lang=publisher.lang,
                declared_lang=extraction.declared_lang,
                supported_languages=self.seed_config.supported_languages,
                predictor=self.lang_detector,
            )
            record_lang_check(
                conn,
                publisher.id,
                lang_result.lang,
                disagreement=lang_result.lang_disagreement,
                day=staged_at.date(),
            )

        # D3 step 5 & D8: validate including stale_in_crawl (>30d before WARC-Date).
        validation = validate_phase2_extraction(
            extraction,
            reference_time=staged_at,
            warc_date=warc_date,
            lang_result=lang_result,
            tdm_reserved=False,
            blocked=False,
        )
        if not validation.valid:
            if validation.outcome_kind == OutcomeKind.INVALID:
                route_invalid_outcome(
                    conn,
                    cast(S3QuarantinePutClient, s3_client),
                    quarantine_bucket=self.quarantine_bucket,
                    source_id=publisher.id,
                    reason=validation.reason or InvalidReason.EMPTY_EXTRACTION,  # type: ignore[arg-type]
                    stage=validation.stage,
                    ingest_path="backfill",
                    occurred_at=staged_at,
                    lang=lang_result.lang if lang_result is not None else publisher.lang,
                    host=host,
                    raw_url=normalized_url,
                    bronze_pointer=bronze_pointer,
                    error=validation.detail or "Backfill validation failed",
                    pipeline_version=self.pipeline_version,
                )
                return "invalid"

            route_filtered_outcome(
                conn,
                source_id=publisher.id,
                reason=validation.reason or FilteredReason.STALE_IN_CRAWL,  # type: ignore[arg-type]
                stage=validation.stage,
                ingest_path="backfill",
                occurred_at=staged_at,
                lang=lang_result.lang if lang_result is not None else publisher.lang,
                host=host,
                raw_url=normalized_url,
                bronze_pointer=bronze_pointer,
                detail=validation.detail,
                pipeline_version=self.pipeline_version,
            )
            return "filtered"

        assert lang_result is not None
        assert_no_open_transaction(conn)

        identity, last_staged_key = self._resolve_target_identity(
            conn,
            normalized_url=normalized_url,
            source_id=publisher.id,
            now=staged_at,
        )
        existing_snapshot, is_tombstone = _load_existing_upsert_snapshot(
            s3_client,
            self.staging_bucket,
            last_staged_key,
        )
        if is_tombstone:
            route_filtered_outcome(
                conn,
                source_id=publisher.id,
                reason=FilteredReason.BLOCKED,
                stage="validate",
                ingest_path="backfill",
                occurred_at=staged_at,
                lang=lang_result.lang,
                host=host,
                raw_url=normalized_url,
                article_id=identity.article_id,
                bronze_pointer=bronze_pointer,
                detail="Article already superseded or tombstoned",
                pipeline_version=self.pipeline_version,
            )
            return "filtered"

        canonical_url: str | None = None
        if extraction.canonical_url:
            try:
                candidate_canonical = normalize_url(extraction.canonical_url)
                if not is_blocked(
                    conn,
                    candidate_canonical,
                    publisher_hosts=publisher.article_hosts,
                ):
                    canonical_url = candidate_canonical
            except InvalidUrlError:
                canonical_url = None

        survivor_id, new_aliases, resolutions = _register_phase2_aliases_and_resolve_collisions(
            conn,
            article_id=identity.article_id,
            raw_url=normalized_url,
            final_url=None,
            canonical_url=canonical_url,
            now=staged_at,
        )

        original_survivor_snapshot = existing_snapshot
        base_survivor_snapshot = existing_snapshot
        survivor_first_seen = (
            existing_snapshot.first_seen_at
            if existing_snapshot is not None
            else identity.first_seen_at
        )
        survivor_published_day = (
            existing_snapshot.published_day
            if existing_snapshot is not None
            else identity.published_day
        )
        effective_raw_url = (
            existing_snapshot.raw_url if existing_snapshot is not None else normalized_url
        )
        effective_source_id = (
            existing_snapshot.source_id if existing_snapshot is not None else publisher.id
        )

        if resolutions:
            survivor_record = resolutions[-1].survivor_record
            survivor_published_day = survivor_record.published_day
            survivor_first_seen = survivor_record.first_seen_at
            effective_raw_url = survivor_record.raw_url
            effective_source_id = survivor_record.source_id

            if survivor_id != identity.article_id:
                original_survivor_snapshot, survivor_is_tombstone = _load_existing_upsert_snapshot(
                    s3_client,
                    self.staging_bucket,
                    survivor_record.last_staged_key,
                )
                if survivor_is_tombstone:
                    _stage_collision_tombstones(
                        conn,
                        s3_client,
                        staging_bucket=self.staging_bucket,
                        resolutions=resolutions,
                        survivor_id=survivor_id,
                        staged_at=staged_at,
                        pipeline_version=self.pipeline_version,
                    )
                    route_filtered_outcome(
                        conn,
                        source_id=publisher.id,
                        reason=FilteredReason.BLOCKED,
                        stage="validate",
                        ingest_path="backfill",
                        occurred_at=staged_at,
                        lang=lang_result.lang,
                        host=host,
                        raw_url=effective_raw_url,
                        article_id=survivor_id,
                        bronze_pointer=bronze_pointer,
                        detail="Survivor article already tombstoned",
                        pipeline_version=self.pipeline_version,
                    )
                    return "filtered"

            base_survivor_snapshot = original_survivor_snapshot
            for resolution in resolutions:
                loser_snap = (
                    existing_snapshot
                    if resolution.loser_id == identity.article_id
                    else _load_existing_upsert_snapshot(
                        s3_client,
                        self.staging_bucket,
                        resolution.loser_record.last_staged_key,
                    )[0]
                )
                base_survivor_snapshot = merge_loser_snapshot_onto_survivor(
                    base_survivor_snapshot,
                    loser_snap,
                    survivor_article_id=survivor_id,
                    survivor_published_day=survivor_published_day,
                    survivor_first_seen_at=survivor_first_seen,
                    survivor_raw_url=effective_raw_url,
                    survivor_source_id=effective_source_id,
                    repointed_aliases=resolution.repointed_aliases,
                    reference_time=staged_at,
                )

            if base_survivor_snapshot is not None:
                effective_raw_url = base_survivor_snapshot.raw_url
                effective_source_id = base_survivor_snapshot.source_id
                survivor_published_day = base_survivor_snapshot.published_day
                survivor_first_seen = base_survivor_snapshot.first_seen_at

        url_aliases: list[UrlAliasInput] = [
            UrlAliasInput(
                alias_hash=url_sha256(normalized_url),
                url=normalized_url,
                kind="raw",
            ),
            *new_aliases,
        ]
        deduped_aliases = _dedupe_alias_inputs(url_aliases)

        incoming_summary = clean_optional_text(extraction.meta_description)
        incoming = IncomingArticleFields(
            article_id=survivor_id,
            raw_url=effective_raw_url,
            source_id=effective_source_id,
            source_kind="backfill",
            ingest_path="backfill",
            staged_at=staged_at,
            pipeline_version=self.pipeline_version,
            first_seen_at=survivor_first_seen,
            published_day=survivor_published_day,
            bronze_pointer=bronze_pointer,
            title=extraction.title,
            summary=incoming_summary,
            summary_source="meta_description" if incoming_summary is not None else "none",
            published_at=extraction.published_at,
            published_at_source=extraction.published_at_source,
            updated_at=extraction.updated_at,
            warc_date=warc_date,
            fetched_at=warc_date,
            canonical_url=canonical_url,
            categories=extraction.categories,
            body_text=extraction.body,
            content_hash=extraction.content_hash,
            lang=lang_result.lang,
            lang_confidence=lang_result.lang_confidence,
            lang_source=lang_result.lang_source,
            aliases=tuple(deduped_aliases),
            tdm_reserved=False,
        )
        merged = merge_article_fields(
            base_survivor_snapshot,
            incoming,
            embedding_model=self.embedder.embedding_model,
            reference_time=staged_at,
        )

        if not resolutions and not needs_new_version(original_survivor_snapshot, merged):
            return "skipped"

        if resolutions:
            _stage_collision_tombstones(
                conn,
                s3_client,
                staging_bucket=self.staging_bucket,
                resolutions=resolutions,
                survivor_id=survivor_id,
                staged_at=staged_at,
                pipeline_version=self.pipeline_version,
            )

        _, needs_reembed = should_recompute_embedding(
            original_survivor_snapshot,
            title=merged.title,
            summary=merged.summary,
            summary_source=merged.summary_source,
            body_text=merged.body_text,
            embedding_model=self.embedder.embedding_model,
        )
        embedding = (
            self.embedder.embed_passage(merged.passage_text)
            if (original_survivor_snapshot is None or needs_reembed)
            else list(original_survivor_snapshot.embedding)
        )

        built_snapshot: StagedArticleUpsert | None = None

        def _build_snapshot(version: int) -> StagedArticleUpsert:
            nonlocal built_snapshot
            built_snapshot = build_merged_snapshot(
                merged,
                version=version,
                embedding=embedding,
            )
            return built_snapshot

        try:
            _build_snapshot(1)
        except ValidationError as exc:
            route_invalid_outcome(
                conn,
                cast(S3QuarantinePutClient, s3_client),
                quarantine_bucket=self.quarantine_bucket,
                source_id=effective_source_id,
                reason=InvalidReason.SCHEMA_VALIDATION_FAILED,
                stage="validate",
                ingest_path="backfill",
                occurred_at=staged_at,
                lang=merged.lang,
                host=host,
                raw_url=effective_raw_url,
                article_id=survivor_id,
                bronze_pointer=bronze_pointer,
                error=str(exc),
                pipeline_version=self.pipeline_version,
            )
            return "invalid"

        stage_snapshot(
            conn,
            s3_client,
            bucket=self.staging_bucket,
            article_id=survivor_id,
            path="backfill",
            staged_at=staged_at,
            build_snapshot=_build_snapshot,
            set_phase2_pending=False,
            source_id=effective_source_id,
            raw_url=effective_raw_url,
            emitted_key=bronze_pointer,
        )
        record_page_extraction_outcome(
            conn,
            effective_source_id,
            merged.lang,
            body_stored=merged.body_text is not None,
            day=staged_at.date(),
        )
        if built_snapshot is not None:
            record_staged_quality_metrics(
                conn,
                effective_source_id,
                built_snapshot.lang,
                summary_source=built_snapshot.summary_source,
                published_at_source=built_snapshot.published_at_source,
                day=staged_at.date(),
            )
        return "staged"

    def process_warc_stream(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3BackfillClient,
        *,
        warc_path: str,
        stream: BinaryIO,
        now: datetime | None = None,
        lease_seconds: int = DEFAULT_BACKFILL_LEASE_SECONDS,
        lease_renew_interval_records: int = _DEFAULT_LEASE_RENEW_INTERVAL_RECORDS,
    ) -> BackfillLedgerCounters:
        """Stream a single WARC file and return its per-file D3 counters."""
        ensure_connection_idle(conn)
        ref_now = resolve_utc_now(now).astimezone(UTC)

        records_read = 0
        records_matched = 0
        records_staged = 0
        records_filtered = 0
        records_invalid = 0

        archive_iter = ArchiveIterator(stream)
        for record in archive_iter:
            records_read += 1
            if (
                lease_renew_interval_records > 0
                and records_read % lease_renew_interval_records == 0
            ):
                renew_warc_lease(conn, warc_path, lease_seconds=lease_seconds, now=now)

            # D3 step 1: cheapest check first — WARC-Type == response.
            if record.rec_type != "response":
                continue

            # D3 step 2: host in article_hosts and path allowed (skips >90% before any parsing).
            target_uri = record.rec_headers.get_header("WARC-Target-URI")
            if not target_uri or not isinstance(target_uri, str):
                continue
            try:
                parsed = urlsplit(target_uri.strip())
            except ValueError:
                continue
            if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
                continue
            host = parsed.hostname.lower().rstrip(".")
            publisher = self.seed_config.publisher_for_article_host(host)
            if publisher is None:
                continue
            if not publisher.allows_path(parsed.path or "/"):
                continue

            records_matched += 1
            staged_at = coerce_utc_datetime(ref_now, field_name="now")
            outcome = self._process_matched_record(
                conn,
                s3_client,
                warc_path=warc_path,
                publisher=publisher,
                target_uri=target_uri.strip(),
                host=host,
                record=record,
                archive_iter=archive_iter,
                staged_at=staged_at,
            )
            if outcome == "staged":
                records_staged += 1
            elif outcome == "filtered":
                records_filtered += 1
            elif outcome == "invalid":
                records_invalid += 1

        return BackfillLedgerCounters(
            records_read=records_read,
            records_matched=records_matched,
            records_staged=records_staged,
            records_filtered=records_filtered,
            records_invalid=records_invalid,
        )


def _reset_aborted_transaction(conn: psycopg.Connection[Any]) -> None:
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status == psycopg.pq.TransactionStatus.INERROR:
        conn.rollback()


def run_backfill(
    conn: psycopg.Connection[Any],
    s3_client: S3BackfillClient,
    *,
    settings: Settings | None = None,
    seed_config: SeedConfig | None = None,
    http_client: httpx.Client | None = None,
    runner: BackfillRunner | None = None,
    max_warcs: int | None = None,
    lease_seconds: int = DEFAULT_BACKFILL_LEASE_SECONDS,
    max_attempts: int = MAX_BACKFILL_ATTEMPTS,
    now: datetime | None = None,
) -> BackfillRunResult:
    """Claim and stream WARCs one by one from `ctl.backfill_ledger` until drained."""
    ensure_connection_idle(conn)
    if max_warcs is not None and (isinstance(max_warcs, bool) or max_warcs < 1):
        raise ValueError(f"max_warcs must be >= 1, got {max_warcs!r}")

    cfg = settings or get_settings()
    base_url = validate_cc_news_base_url(cfg.cc_news_base_url)

    owns_client = http_client is None
    client = (
        http_client
        if http_client is not None
        else httpx.Client(timeout=cfg.http_timeout_seconds, follow_redirects=True)
    )
    try:
        active_runner = runner
        if active_runner is None:
            seeds = seed_config or load_seed_config(cfg.seeds_dir)
            embedder = get_embedder(cfg.embedding_model_dir)
            lang_detector = get_lang_detector(cfg.lid_model_path)
            politeness = PolitenessClient(cfg, http_client=client)
            active_runner = BackfillRunner(
                seed_config=seeds,
                staging_bucket=cfg.staging_bucket,
                quarantine_bucket=cfg.quarantine_bucket,
                embedder=embedder,
                lang_detector=lang_detector,
                politeness=politeness,
            )

        warcs_processed = 0
        warcs_succeeded = 0
        warcs_failed = 0
        total_read = 0
        total_matched = 0
        total_staged = 0
        total_filtered = 0
        total_invalid = 0

        headers = {"User-Agent": cfg.user_agent}
        while max_warcs is None or warcs_processed < max_warcs:
            entry = claim_next_warc(
                conn,
                now=now,
                lease_seconds=lease_seconds,
                max_attempts=max_attempts,
            )
            if entry is None:
                break

            warcs_processed += 1
            warc_url = f"{base_url}/{entry.warc_path.lstrip('/')}"
            try:
                with client.stream("GET", warc_url, headers=headers) as response:
                    response.raise_for_status()
                    raw_stream = io.BufferedReader(_HttpChunkStream(response.iter_bytes()))
                    counters = active_runner.process_warc_stream(
                        conn,
                        s3_client,
                        warc_path=entry.warc_path,
                        stream=raw_stream,
                        now=now,
                        lease_seconds=lease_seconds,
                    )
                complete_warc(conn, entry.warc_path, counters=counters, now=now)
                warcs_succeeded += 1
                total_read += counters.records_read
                total_matched += counters.records_matched
                total_staged += counters.records_staged
                total_filtered += counters.records_filtered
                total_invalid += counters.records_invalid
                logger.info(
                    "Backfill WARC done: warc_path=%s read=%d matched=%d staged=%d "
                    "filtered=%d invalid=%d",
                    entry.warc_path,
                    counters.records_read,
                    counters.records_matched,
                    counters.records_staged,
                    counters.records_filtered,
                    counters.records_invalid,
                )
            except Exception as exc:
                logger.exception("Backfill WARC failed: warc_path=%s", entry.warc_path)
                _reset_aborted_transaction(conn)
                fail_warc(
                    conn,
                    entry.warc_path,
                    error=str(exc),
                    now=now,
                    max_attempts=max_attempts,
                )
                warcs_failed += 1
    finally:
        if owns_client:
            client.close()

    return BackfillRunResult(
        warcs_processed=warcs_processed,
        warcs_succeeded=warcs_succeeded,
        warcs_failed=warcs_failed,
        records_read=total_read,
        records_matched=total_matched,
        records_staged=total_staged,
        records_filtered=total_filtered,
        records_invalid=total_invalid,
    )


__all__ = [
    "BackfillRunResult",
    "BackfillRunner",
    "S3BackfillClient",
    "build_warc_bronze_pointer",
    "is_html_media_type",
    "parse_content_type_header",
    "parse_warc_date",
    "run_backfill",
]
