"""Phase 2 article-fetcher with atomic host slot, SQS deferral, and bronze archive (D4/D5/D8/D9)."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import logging
import signal
import sys
import threading
from dataclasses import dataclass
from datetime import UTC, datetime
from email.message import Message
from types import FrameType, TracebackType
from typing import Any, Literal, Protocol

import httpx
import psycopg

from nse.config import Settings, get_settings
from nse.contracts.messages import ArticleFetchMessage, ProcessMessage
from nse.contracts.reasons import FilteredReason
from nse.db.blocklist import is_blocked
from nse.local_stack import create_s3_client, create_sqs_client
from nse.politeness import (
    MAX_DEFERRAL_SECONDS,
    PolitenessClient,
    host_from_url,
    normalize_host,
)
from nse.politeness.breaker import record_success_in_tx
from nse.politeness.state import ensure_connection_idle
from nse.reconciliation.logs import mark_emitted_sent, record_emitted_in_tx
from nse.seeds import SeedConfig, load_seed_config
from nse.staging.keys import coerce_utc_datetime
from nse.urls.normalize import InvalidUrlError, normalize_url
from nse.validation.routing import route_filtered_outcome
from nse.workers.feed_poller import build_bronze_key, build_bronze_pointer

logger = logging.getLogger(__name__)

type FetchStatus = Literal["fetched", "deferred", "filtered", "http_error", "failed"]

MAX_DEFERRALS = 12
DEFAULT_MAX_MESSAGES = 10
DEFAULT_WAIT_TIME_SECONDS = 20

_ARTICLE_ACCEPT_HEADER = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"


class S3PutObjectClient(Protocol):
    """Minimal S3 client interface required for article bronze uploads."""

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = ...,
    ) -> Any: ...


class SQSArticleFetchClient(Protocol):
    """Minimal SQS client interface required by `ArticleFetcher`."""

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int,
        WaitTimeSeconds: int,
    ) -> Any: ...

    def send_message(
        self,
        *,
        QueueUrl: str,
        MessageBody: str,
        DelaySeconds: int = ...,
    ) -> Any: ...

    def delete_message(
        self,
        *,
        QueueUrl: str,
        ReceiptHandle: str,
    ) -> Any: ...


@dataclass(frozen=True, slots=True)
class FetchResult:
    """Outcome of handling a single `ArticleFetchMessage`."""

    status: FetchStatus
    article_id: str
    raw_url: str
    host: str
    final_url: str | None = None
    http_status: int | None = None
    bronze_key: str | None = None
    bronze_pointer: str | None = None
    reason: FilteredReason | None = None
    deferral_count: int = 0
    delay_seconds: int | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class FetcherBatchResult:
    """Summary returned by a single `fetch_sqs_once` pass."""

    received: int = 0
    fetched: int = 0
    deferred: int = 0
    filtered: int = 0
    http_error: int = 0
    failed: int = 0
    results: tuple[FetchResult, ...] = ()


def parse_http_charset(content_type: str | None) -> str | None:
    """Extract normalized lowercase charset parameter from a `Content-Type` header."""
    if not content_type or not content_type.strip():
        return None
    msg = Message()
    msg["content-type"] = content_type
    charset = msg.get_param("charset")
    if isinstance(charset, str):
        cleaned = charset.strip().strip('"').strip("'").lower()
        return cleaned or None
    return None


def compute_emitted_page_key(article_id: str, body_sha256: str) -> str:
    """Compute deterministic reconciliation `emitted_key` for an article page (§5.1)."""
    return f"page:{article_id}:{body_sha256}"


def _mark_phase2_skipped(conn: psycopg.Connection[Any], article_id: str) -> None:
    """Mark pending/enqueued Phase 2 work as skipped when permanently dropped."""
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
                phase2_updated_at = now(),
                updated_at = now()
            WHERE article_id = %s
              AND phase2_state IN ('pending', 'enqueued', 'recheck_enqueued');
            """,
            (article_id,),
        )


def _reset_aborted_transaction(conn: psycopg.Connection[Any]) -> None:
    """Roll back an aborted Postgres connection before handling the next SQS message."""
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status == psycopg.pq.TransactionStatus.INERROR:
        conn.rollback()


def _clamp_deferral_delay(wait_seconds: float) -> int:
    """Clamp a positive deferral delay to `[1, MAX_DEFERRAL_SECONDS]` (1..900s)."""
    from nse.politeness.slots import compute_deferral_delay_seconds

    delay = compute_deferral_delay_seconds(wait_seconds)
    return max(1, min(delay, MAX_DEFERRAL_SECONDS))


class ArticleFetcher:
    """Fetches article pages politely with atomic host slots and SQS deferral (D5)."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        seed_config: SeedConfig | None = None,
        http_client: httpx.Client | None = None,
        politeness_client: PolitenessClient | None = None,
        user_agent: str | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.seed_config = seed_config
        self.user_agent = user_agent or self.settings.user_agent
        self._owns_http_client = http_client is None
        self._http_client = (
            http_client
            if http_client is not None
            else httpx.Client(
                timeout=self.settings.http_timeout_seconds,
                follow_redirects=True,
            )
        )
        self._owns_politeness_client = politeness_client is None
        self._politeness = (
            politeness_client
            if politeness_client is not None
            else PolitenessClient(
                self.settings,
                http_client=self._http_client,
                user_agent=self.user_agent,
            )
        )

    def close(self) -> None:
        """Close owned politeness/HTTP clients."""
        if self._owns_politeness_client:
            self._politeness.close()
        if self._owns_http_client:
            self._http_client.close()

    def __enter__(self) -> ArticleFetcher:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def _publisher_hosts_for(self, source_id: str) -> list[str] | None:
        if self.seed_config is None:
            return None
        try:
            return list(self.seed_config.get_publisher(source_id).article_hosts)
        except KeyError:
            return None

    def _record_filtered_drop(
        self,
        conn: psycopg.Connection[Any],
        *,
        message: ArticleFetchMessage,
        reason: FilteredReason,
        host: str,
        occurred_at: datetime,
        detail: str | None = None,
    ) -> None:
        route_filtered_outcome(
            conn,
            source_id=message.source_id,
            reason=reason,
            stage="fetch",
            ingest_path="live",
            occurred_at=occurred_at,
            host=host,
            raw_url=message.raw_url,
            article_id=message.article_id,
            emitted_key=message.emitted_key,
            detail=detail,
        )

    def _defer_or_drop_budget(
        self,
        conn: psycopg.Connection[Any],
        sqs_client: SQSArticleFetchClient,
        *,
        message: ArticleFetchMessage,
        receipt_handle: str,
        fetch_queue_url: str,
        target_host: str,
        wait_seconds: float,
        now: datetime,
        http_status: int | None = None,
    ) -> FetchResult:
        """Defer message with `DelaySeconds = min(wait, 900)`, or drop at 13th deferral."""
        if message.deferral_count >= MAX_DEFERRALS:
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.HOST_BUDGET_EXCEEDED,
                host=target_host,
                occurred_at=now,
                detail=f"Exceeded max deferrals ({MAX_DEFERRALS})",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            logger.info(
                "Dropped article fetch (%s): article_id=%s host=%s deferral_count=%d",
                FilteredReason.HOST_BUDGET_EXCEEDED.value,
                message.article_id,
                target_host,
                message.deferral_count,
            )
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=target_host,
                http_status=http_status,
                reason=FilteredReason.HOST_BUDGET_EXCEEDED,
                deferral_count=message.deferral_count,
            )

        delay_seconds = _clamp_deferral_delay(wait_seconds)
        next_deferral_count = message.deferral_count + 1
        deferred_msg = message.model_copy(
            update={
                "deferral_count": next_deferral_count,
                "enqueued_at": now,
            }
        )
        # Send the replacement message before deleting the original so deferrals never
        # increment ApproximateReceiveCount toward maxReceiveCount or lose the job.
        sqs_client.send_message(
            QueueUrl=fetch_queue_url,
            MessageBody=deferred_msg.model_dump_json(),
            DelaySeconds=delay_seconds,
        )
        sqs_client.delete_message(
            QueueUrl=fetch_queue_url,
            ReceiptHandle=receipt_handle,
        )
        return FetchResult(
            status="deferred",
            article_id=message.article_id,
            raw_url=message.raw_url,
            host=target_host,
            http_status=http_status,
            deferral_count=next_deferral_count,
            delay_seconds=delay_seconds,
        )

    def process_message(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3PutObjectClient,
        sqs_client: SQSArticleFetchClient,
        message: ArticleFetchMessage,
        *,
        receipt_handle: str,
        fetch_queue_url: str,
        process_queue_url: str,
        bronze_bucket: str,
        now: datetime | None = None,
    ) -> FetchResult:
        """Process a single `ArticleFetchMessage` with policy gates, atomic slot, and archive."""
        ensure_connection_idle(conn)
        ref_now = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )

        try:
            normalized_raw_url = normalize_url(message.raw_url)
            target_host = host_from_url(normalized_raw_url)
        except InvalidUrlError as exc:
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            logger.warning(
                "Dropped invalid article URL: article_id=%s raw_url=%r error=%s",
                message.article_id,
                message.raw_url,
                exc,
            )
            return FetchResult(
                status="http_error",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=message.host,
                deferral_count=message.deferral_count,
                error=f"Invalid URL: {exc}",
            )

        publisher_hosts = self._publisher_hosts_for(message.source_id)
        blocklist_hosts = list(publisher_hosts) if publisher_hosts else []
        try:
            msg_host = normalize_host(message.host)
        except InvalidUrlError:
            msg_host = target_host
        if msg_host != target_host and msg_host not in blocklist_hosts:
            blocklist_hosts.append(msg_host)

        # Gate 1: Blocklist (pure DB check, 0 HTTP)
        if is_blocked(conn, normalized_raw_url, publisher_hosts=blocklist_hosts or None):
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.BLOCKED,
                host=target_host,
                occurred_at=ref_now,
                detail="Blocked by ctl.blocklist",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=target_host,
                reason=FilteredReason.BLOCKED,
                deferral_count=message.deferral_count,
            )

        # Gate 2: DB host_state fast-path (no HTTP on known opt-out or open breaker)
        host_state = self._politeness.load_host_state(conn, target_host)
        if host_state is not None and host_state.tdm_reserved:
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.TDM_OPT_OUT,
                host=target_host,
                occurred_at=ref_now,
                detail="TDM opt-out cached in ctl.host_state",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=target_host,
                reason=FilteredReason.TDM_OPT_OUT,
                deferral_count=message.deferral_count,
            )

        if (
            host_state is not None
            and host_state.breaker_open_until is not None
            and host_state.breaker_open_until > ref_now
        ):
            target_dt = max(host_state.breaker_open_until, host_state.next_allowed_at)
            wait_seconds = max(0.0, (target_dt - ref_now).total_seconds())
            return self._defer_or_drop_budget(
                conn,
                sqs_client,
                message=message,
                receipt_handle=receipt_handle,
                fetch_queue_url=fetch_queue_url,
                target_host=target_host,
                wait_seconds=wait_seconds,
                now=ref_now,
            )

        # Gate 3: TDM reservation (`/.well-known/tdmrep.json` + DB + publisher hosts)
        if self._politeness.is_tdm_reserved(
            conn,
            normalized_raw_url,
            publisher_hosts=publisher_hosts,
            now=ref_now,
        ):
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.TDM_OPT_OUT,
                host=target_host,
                occurred_at=ref_now,
                detail="TDM opt-out reserved for host",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=target_host,
                reason=FilteredReason.TDM_OPT_OUT,
                deferral_count=message.deferral_count,
            )

        # Gate 4: robots.txt (24h cached in ctl.host_state; sets crawl_delay_s)
        robots_res = self._politeness.check_robots(conn, normalized_raw_url, now=ref_now)
        if not robots_res.allowed:
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.ROBOTS_DISALLOWED,
                host=target_host,
                occurred_at=ref_now,
                detail=robots_res.error or "Disallowed by robots.txt",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=target_host,
                reason=FilteredReason.ROBOTS_DISALLOWED,
                deferral_count=message.deferral_count,
            )

        # Atomic host start-slot claim (§4.1, D5)
        slot = self._politeness.claim_slot(conn, target_host, now=now)
        if not slot.claimed:
            return self._defer_or_drop_budget(
                conn,
                sqs_client,
                message=message,
                receipt_handle=receipt_handle,
                fetch_queue_url=fetch_queue_url,
                target_host=target_host,
                wait_seconds=slot.wait_seconds,
                now=ref_now,
            )

        # Fetch the article page immediately after claiming the slot
        try:
            response = self._http_client.get(
                message.raw_url,
                headers={
                    "User-Agent": self.user_agent,
                    "Accept": _ARTICLE_ACCEPT_HEADER,
                },
                follow_redirects=True,
            )
        except httpx.HTTPError as exc:
            err_now = datetime.now(UTC) if now is None else ref_now
            self._politeness.record_failure(
                conn,
                target_host,
                status_code=None,
                now=err_now,
            )
            logger.warning(
                "Article fetch transport error: article_id=%s url=%s error=%s",
                message.article_id,
                message.raw_url,
                exc,
            )
            return FetchResult(
                status="failed",
                article_id=message.article_id,
                raw_url=message.raw_url,
                host=target_host,
                deferral_count=message.deferral_count,
                error=f"HTTP request failed: {exc}",
            )

        fetched_at = datetime.now(UTC) if now is None else ref_now
        status_code = response.status_code
        final_url = str(response.url) if response.url else message.raw_url
        try:
            final_host = host_from_url(final_url)
        except InvalidUrlError:
            final_host = target_host

        # Inspect response headers for `tdm-reservation: 1` (D4)
        tdm_hosts = list(publisher_hosts) if publisher_hosts else []
        if final_host != target_host and final_host not in tdm_hosts:
            tdm_hosts.append(final_host)
        if self._politeness.record_response_headers(
            conn,
            target_host,
            response.headers,
            publisher_hosts=tdm_hosts or None,
            now=fetched_at,
        ):
            if 200 <= status_code < 300:
                self._politeness.record_success(conn, target_host, now=fetched_at)
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.TDM_OPT_OUT,
                host=target_host,
                occurred_at=fetched_at,
                detail="TDM-Reservation response header",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                final_url=final_url,
                host=target_host,
                http_status=status_code,
                reason=FilteredReason.TDM_OPT_OUT,
                deferral_count=message.deferral_count,
            )

        if status_code in (429, 503):
            host_after = self._politeness.record_failure(
                conn,
                target_host,
                status_code=status_code,
                retry_after=response.headers.get("Retry-After"),
                now=fetched_at,
            )
            target_dt = host_after.next_allowed_at
            if host_after.breaker_open_until is not None:
                target_dt = max(target_dt, host_after.breaker_open_until)
            wait_seconds = max(0.0, (target_dt - fetched_at).total_seconds())
            return self._defer_or_drop_budget(
                conn,
                sqs_client,
                message=message,
                receipt_handle=receipt_handle,
                fetch_queue_url=fetch_queue_url,
                target_host=target_host,
                wait_seconds=wait_seconds,
                now=fetched_at,
                http_status=status_code,
            )

        if 500 <= status_code < 600:
            self._politeness.record_failure(
                conn,
                target_host,
                status_code=status_code,
                now=fetched_at,
            )
            # Leave message in queue for SQS redelivery -> DLQ on persistent 5xx (D8)
            return FetchResult(
                status="failed",
                article_id=message.article_id,
                raw_url=message.raw_url,
                final_url=final_url,
                host=target_host,
                http_status=status_code,
                deferral_count=message.deferral_count,
                error=f"Upstream HTTP {status_code}",
            )

        if 400 <= status_code < 500:
            # Permanent client/not-found status (404/410/403): drop without poisoning DLQ
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="http_error",
                article_id=message.article_id,
                raw_url=message.raw_url,
                final_url=final_url,
                host=target_host,
                http_status=status_code,
                deferral_count=message.deferral_count,
                error=f"HTTP {status_code}",
            )

        if status_code != 200:
            self._politeness.record_failure(
                conn,
                target_host,
                status_code=status_code,
                now=fetched_at,
            )
            return FetchResult(
                status="failed",
                article_id=message.article_id,
                raw_url=message.raw_url,
                final_url=final_url,
                host=target_host,
                http_status=status_code,
                deferral_count=message.deferral_count,
                error=f"Unexpected HTTP {status_code}",
            )

        self._politeness.record_success(conn, target_host, now=fetched_at)

        # Re-check blocklist on final_url (covers both same-host URL redirects and cross-host)
        if final_url != message.raw_url and is_blocked(
            conn, final_url, publisher_hosts=publisher_hosts
        ):
            self._record_filtered_drop(
                conn,
                message=message,
                reason=FilteredReason.BLOCKED,
                host=final_host,
                occurred_at=fetched_at,
                detail="Redirect target blocked by ctl.blocklist",
            )
            sqs_client.delete_message(
                QueueUrl=fetch_queue_url,
                ReceiptHandle=receipt_handle,
            )
            _mark_phase2_skipped(conn, message.article_id)
            return FetchResult(
                status="filtered",
                article_id=message.article_id,
                raw_url=message.raw_url,
                final_url=final_url,
                host=target_host,
                http_status=status_code,
                reason=FilteredReason.BLOCKED,
                deferral_count=message.deferral_count,
            )

        # Re-check policy if redirected to a different host
        if final_host != target_host:
            if self._politeness.is_tdm_reserved(
                conn,
                final_url,
                publisher_hosts=publisher_hosts,
                now=fetched_at,
            ):
                self._record_filtered_drop(
                    conn,
                    message=message,
                    reason=FilteredReason.TDM_OPT_OUT,
                    host=final_host,
                    occurred_at=fetched_at,
                    detail="Redirect target has TDM opt-out",
                )
                sqs_client.delete_message(
                    QueueUrl=fetch_queue_url,
                    ReceiptHandle=receipt_handle,
                )
                _mark_phase2_skipped(conn, message.article_id)
                return FetchResult(
                    status="filtered",
                    article_id=message.article_id,
                    raw_url=message.raw_url,
                    final_url=final_url,
                    host=target_host,
                    http_status=status_code,
                    reason=FilteredReason.TDM_OPT_OUT,
                    deferral_count=message.deferral_count,
                )

            final_robots = self._politeness.check_robots(conn, final_url, now=fetched_at)
            if not final_robots.allowed:
                self._record_filtered_drop(
                    conn,
                    message=message,
                    reason=FilteredReason.ROBOTS_DISALLOWED,
                    host=final_host,
                    occurred_at=fetched_at,
                    detail=final_robots.error or "Redirect target disallowed by robots.txt",
                )
                sqs_client.delete_message(
                    QueueUrl=fetch_queue_url,
                    ReceiptHandle=receipt_handle,
                )
                _mark_phase2_skipped(conn, message.article_id)
                return FetchResult(
                    status="filtered",
                    article_id=message.article_id,
                    raw_url=message.raw_url,
                    final_url=final_url,
                    host=target_host,
                    http_status=status_code,
                    reason=FilteredReason.ROBOTS_DISALLOWED,
                    deferral_count=message.deferral_count,
                )

        raw_bytes = response.content
        body_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        bronze_key = build_bronze_key("article", target_host, fetched_at, body_sha256)
        bronze_pointer = build_bronze_pointer(bronze_bucket, bronze_key)
        compressed_body = gzip.compress(raw_bytes, mtime=0)

        raw_content_type = response.headers.get("content-type")
        media_type = (raw_content_type or "text/html").split(";")[0].strip() or "text/html"
        cleaned_content_type = (
            raw_content_type.strip()
            if (raw_content_type is not None and raw_content_type.strip())
            else media_type
        )
        http_charset = parse_http_charset(raw_content_type)

        s3_client.put_object(
            Bucket=bronze_bucket,
            Key=bronze_key,
            Body=compressed_body,
            ContentType=media_type,
            ContentEncoding="gzip",
        )

        emitted_key = compute_emitted_page_key(message.article_id, body_sha256)
        process_msg = ProcessMessage(
            kind="article_page",
            source_id=message.source_id,
            raw_url=message.raw_url,
            bronze_pointer=bronze_pointer,
            article_id=message.article_id,
            final_url=final_url,
            fetched_at=fetched_at,
            http_status=status_code,
            content_type=cleaned_content_type,
            http_charset=http_charset,
            recheck=message.recheck,
            emitted_key=emitted_key,
        )

        # Record ops.emitted_log ('emitted') atomically with ctl.host_state success checkpoint
        # before any SQS send (§5.1).
        ensure_connection_idle(conn)
        with conn.transaction(), conn.cursor() as cur:
            record_success_in_tx(cur, target_host, now=fetched_at)
            record_emitted_in_tx(
                cur,
                emitted_key=emitted_key,
                emitter="article_fetcher",
                ingest_path="live",
                source_id=message.source_id,
                emitted_at=fetched_at,
                article_id=message.article_id,
                raw_url=message.raw_url,
                bronze_pointer=bronze_pointer,
            )

        resp = sqs_client.send_message(
            QueueUrl=process_queue_url,
            MessageBody=process_msg.model_dump_json(),
        )
        sqs_message_id = resp.get("MessageId") if isinstance(resp, dict) else None
        mark_emitted_sent(
            conn,
            emitted_key,
            sqs_message_id=str(sqs_message_id) if sqs_message_id is not None else None,
        )
        sqs_client.delete_message(
            QueueUrl=fetch_queue_url,
            ReceiptHandle=receipt_handle,
        )

        return FetchResult(
            status="fetched",
            article_id=message.article_id,
            raw_url=message.raw_url,
            final_url=final_url,
            host=target_host,
            http_status=status_code,
            bronze_key=bronze_key,
            bronze_pointer=bronze_pointer,
            deferral_count=message.deferral_count,
        )

    def run_forever(
        self,
        *,
        fetch_queue_url: str | None = None,
        process_queue_url: str | None = None,
        bronze_bucket: str | None = None,
        max_messages: int = DEFAULT_MAX_MESSAGES,
        wait_time_seconds: int | None = None,
        once: bool = False,
        stop_event: threading.Event | None = None,
        s3_client: S3PutObjectClient | None = None,
        sqs_client: SQSArticleFetchClient | None = None,
    ) -> int:
        """Continuously poll `nse-article-fetch` and process Phase 2 page fetches."""
        cfg = self.settings
        effective_wait = (
            wait_time_seconds
            if wait_time_seconds is not None
            else (0 if once else DEFAULT_WAIT_TIME_SECONDS)
        )
        if not 1 <= max_messages <= 10:
            raise ValueError(f"max_messages must be between 1 and 10, got {max_messages!r}")
        if not 0 <= effective_wait <= 20:
            raise ValueError(f"wait_time_seconds must be between 0 and 20, got {effective_wait!r}")

        resolved_s3 = s3_client or create_s3_client(cfg)
        if sqs_client is not None:
            resolved_sqs: SQSArticleFetchClient = sqs_client
            if fetch_queue_url is None or process_queue_url is None:
                raise ValueError(
                    "fetch_queue_url and process_queue_url are required with a custom sqs_client"
                )
            resolved_fetch_url = fetch_queue_url
            resolved_process_url = process_queue_url
        else:
            boto_sqs = create_sqs_client(cfg)
            resolved_sqs = boto_sqs
            resolved_fetch_url = (
                fetch_queue_url
                if fetch_queue_url is not None
                else boto_sqs.get_queue_url(QueueName=cfg.queue_article_fetch)["QueueUrl"]
            )
            resolved_process_url = (
                process_queue_url
                if process_queue_url is not None
                else boto_sqs.get_queue_url(QueueName=cfg.queue_process)["QueueUrl"]
            )
        resolved_bronze = bronze_bucket if bronze_bucket is not None else cfg.bronze_bucket

        shutdown = stop_event or threading.Event()
        install_signals = (
            stop_event is None and threading.current_thread() is threading.main_thread()
        )
        if install_signals:

            def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
                shutdown.set()

            signal.signal(signal.SIGTERM, _handle_shutdown)
            signal.signal(signal.SIGINT, _handle_shutdown)

        with psycopg.connect(cfg.database_url) as conn:
            while not shutdown.is_set():
                batch = fetch_sqs_once(
                    conn,
                    resolved_s3,
                    resolved_sqs,
                    fetcher=self,
                    fetch_queue_url=resolved_fetch_url,
                    process_queue_url=resolved_process_url,
                    bronze_bucket=resolved_bronze,
                    max_messages=max_messages,
                    wait_time_seconds=effective_wait,
                )
                if batch.received > 0:
                    logger.info(
                        "Article-fetcher batch: received=%d fetched=%d deferred=%d "
                        "filtered=%d http_error=%d failed=%d",
                        batch.received,
                        batch.fetched,
                        batch.deferred,
                        batch.filtered,
                        batch.http_error,
                        batch.failed,
                    )
                if once:
                    break

        return 0


def fetch_sqs_once(
    conn: psycopg.Connection[Any],
    s3_client: S3PutObjectClient,
    sqs_client: SQSArticleFetchClient,
    *,
    fetcher: ArticleFetcher,
    fetch_queue_url: str,
    process_queue_url: str,
    bronze_bucket: str,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    wait_time_seconds: int = 0,
    now: datetime | None = None,
) -> FetcherBatchResult:
    """Receive one batch from `nse-article-fetch`, fetch/defer/drop, and summarize."""
    if not 1 <= max_messages <= 10:
        raise ValueError(f"max_messages must be between 1 and 10, got {max_messages!r}")
    if not 0 <= wait_time_seconds <= 20:
        raise ValueError(f"wait_time_seconds must be between 0 and 20, got {wait_time_seconds!r}")

    response = sqs_client.receive_message(
        QueueUrl=fetch_queue_url,
        MaxNumberOfMessages=max_messages,
        WaitTimeSeconds=wait_time_seconds,
    )
    raw_messages: list[dict[str, Any]] = list(response.get("Messages", []))

    fetched_count = 0
    deferred_count = 0
    filtered_count = 0
    http_error_count = 0
    failed_count = 0
    results: list[FetchResult] = []

    for raw_msg in raw_messages:
        receipt_handle = str(raw_msg["ReceiptHandle"])
        message_id = raw_msg.get("MessageId", "<unknown>")
        body = raw_msg.get("Body", "")

        try:
            fetch_msg = ArticleFetchMessage.model_validate_json(body)
        except Exception:
            logger.exception(
                "Failed to parse ArticleFetchMessage from SQS message_id=%s",
                message_id,
            )
            failed_count += 1
            continue

        try:
            result = fetcher.process_message(
                conn,
                s3_client,
                sqs_client,
                fetch_msg,
                receipt_handle=receipt_handle,
                fetch_queue_url=fetch_queue_url,
                process_queue_url=process_queue_url,
                bronze_bucket=bronze_bucket,
                now=now,
            )
        except Exception:
            logger.exception(
                "Unexpected error fetching SQS message_id=%s article_id=%s url=%s",
                message_id,
                fetch_msg.article_id,
                fetch_msg.raw_url,
            )
            _reset_aborted_transaction(conn)
            failed_count += 1
            continue

        results.append(result)
        if result.status == "fetched":
            fetched_count += 1
        elif result.status == "deferred":
            deferred_count += 1
        elif result.status == "filtered":
            filtered_count += 1
        elif result.status == "http_error":
            http_error_count += 1
        else:
            failed_count += 1

    return FetcherBatchResult(
        received=len(raw_messages),
        fetched=fetched_count,
        deferred=deferred_count,
        filtered=filtered_count,
        http_error=http_error_count,
        failed=failed_count,
        results=tuple(results),
    )


def run_article_fetcher_loop(
    *,
    settings: Settings | None = None,
    seed_config: SeedConfig | None = None,
    once: bool = False,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    wait_time_seconds: int | None = None,
    stop_event: threading.Event | None = None,
    http_client: httpx.Client | None = None,
    politeness_client: PolitenessClient | None = None,
) -> int:
    """Run the article-fetcher service continuously (or once with `once=True`)."""
    cfg = settings or get_settings()
    resolved_seeds = seed_config if seed_config is not None else load_seed_config(cfg.seeds_dir)
    with ArticleFetcher(
        cfg,
        seed_config=resolved_seeds,
        http_client=http_client,
        politeness_client=politeness_client,
    ) as fetcher:
        return fetcher.run_forever(
            once=once,
            max_messages=max_messages,
            wait_time_seconds=wait_time_seconds,
            stop_event=stop_event,
        )


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse article-fetcher`."""
    parser = argparse.ArgumentParser(
        prog="nse article-fetcher",
        description="Fetch article pages politely with atomic host slots and SQS deferral.",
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
    return run_article_fetcher_loop(
        once=args.once,
        max_messages=args.max_messages,
        wait_time_seconds=args.wait_time,
    )


if __name__ == "__main__":
    sys.exit(main())
