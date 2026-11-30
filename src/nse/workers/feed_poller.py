"""RSS/Atom feed poller with adaptive scheduling, politeness, and quarantine (D2, D5, D8, D9)."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import re
import signal
import sys
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from types import FrameType, TracebackType
from typing import Any, Literal, Protocol
from urllib.parse import urljoin

import feedparser
import httpx
import psycopg

from nse.config import Settings, get_settings
from nse.contracts.messages import ProcessMessage
from nse.contracts.reasons import FilteredReason, InvalidReason, OutcomeKind
from nse.db.blocklist import is_blocked
from nse.db.quality import record_outcome_event
from nse.local_stack import create_s3_client, create_sqs_client
from nse.politeness import PolitenessClient
from nse.reconciliation.logs import mark_emitted_sent, record_emitted_in_tx
from nse.seeds import PublisherConfig, SeedConfig, load_seed_config
from nse.staging.keys import coerce_utc_datetime
from nse.staging.phase2_outbox import (
    DEFAULT_PHASE2_ENQUEUED_STALE_AFTER,
    DEFAULT_PHASE2_PENDING_STALE_AFTER,
    DEFAULT_PHASE2_SWEEP_BATCH_SIZE,
    Phase2SweepReport,
    SQSArticleFetchSendClient,
    sweep_phase2_outbox,
)
from nse.urls.normalize import InvalidUrlError, extract_url_host, normalize_url
from nse.validation.routing import (
    QUARANTINE_KEY_PREFIX as QUARANTINE_KEY_PREFIX,
)
from nse.validation.routing import (
    build_quarantine_key as build_quarantine_key,
)
from nse.validation.routing import (
    build_quarantine_pointer as build_quarantine_pointer,
)
from nse.validation.routing import (
    route_filtered_outcome,
)

logger = logging.getLogger(__name__)

type BronzeKind = Literal["feed", "article"]

BRONZE_KEY_PREFIX = "bronze/v1"
MIN_POLL_INTERVAL_SECONDS = 120
MAX_POLL_INTERVAL_SECONDS = 600
DEFAULT_POLL_INTERVAL_SECONDS = 300
FAILING_POLL_INTERVAL_SECONDS = 3600
DEAD_FEED_4XX_AGE = timedelta(days=7)
DEAD_FEED_DISABLED_REASON = "http_4xx_7d"
DEFAULT_HEALTH_CHECK_INTERVAL = timedelta(hours=24)
DEFAULT_PHASE2_SWEEP_INTERVAL = timedelta(minutes=5)
DEFAULT_LOOP_TICK_SECONDS = 60

_VALID_BRONZE_KINDS: frozenset[str] = frozenset({"feed", "article"})
_LANG_PRIMARY_RE = re.compile(r"^[a-z]{2,8}$")
_FEED_ACCEPT_HEADER = (
    "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.1"
)
_BLOCK_TAGS: frozenset[str] = frozenset(
    {
        "p",
        "br",
        "div",
        "li",
        "ul",
        "ol",
        "tr",
        "td",
        "th",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "blockquote",
        "hr",
        "section",
        "article",
    }
)
_IGNORED_TAGS: frozenset[str] = frozenset({"script", "style"})

_FEED_POLL_STATE_COLUMNS = """
    feed_url,
    source_id,
    etag,
    last_modified,
    last_body_sha256,
    last_polled_at,
    last_http_status,
    next_poll_at,
    poll_interval_s,
    consecutive_failures,
    updated_at,
    is_stale,
    first_4xx_at,
    disabled,
    disabled_at,
    disabled_reason
"""


class FeedParseError(ValueError):
    """Raised when feed bytes cannot be parsed as a valid RSS or Atom feed."""


class S3PutObjectClient(Protocol):
    """Minimal S3 client interface required for bronze and quarantine object uploads."""

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = ...,
    ) -> Any: ...


class SQSSendMessageClient(Protocol):
    """Minimal SQS client interface required to emit process messages."""

    def send_message(
        self,
        *,
        QueueUrl: str,
        MessageBody: str,
    ) -> Any: ...


class _HTMLTextExtractor(HTMLParser):
    """Lightweight HTML-to-plain-text extractor preserving word boundaries."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: list[str] = []
        self._ignored_depth = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        lowered = tag.lower()
        if lowered in _IGNORED_TAGS:
            self._ignored_depth += 1
        elif lowered in _BLOCK_TAGS:
            self._parts.append(" ")

    def handle_endtag(self, tag: str) -> None:
        lowered = tag.lower()
        if lowered in _IGNORED_TAGS:
            if self._ignored_depth > 0:
                self._ignored_depth -= 1
        elif lowered in _BLOCK_TAGS:
            self._parts.append(" ")

    def handle_startendtag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() in _BLOCK_TAGS:
            self._parts.append(" ")

    def handle_data(self, data: str) -> None:
        if self._ignored_depth == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        return " ".join("".join(self._parts).split())


def _clean_text(raw_value: Any) -> str | None:
    """Strip HTML tags/entities and normalize whitespace; return None if empty."""
    if not isinstance(raw_value, str):
        return None
    stripped = raw_value.strip()
    if not stripped:
        return None
    extractor = _HTMLTextExtractor()
    extractor.feed(stripped)
    extractor.close()
    cleaned = extractor.get_text()
    return cleaned or None


def _normalize_feed_lang(raw_lang: Any) -> str | None:
    """Normalize a feed-level BCP-47 language tag to its lowercase primary subtag."""
    if not isinstance(raw_lang, str):
        return None
    cleaned = raw_lang.strip().lower()
    if not cleaned:
        return None
    primary = re.split(r"[-_]", cleaned, maxsplit=1)[0].strip()
    if not _LANG_PRIMARY_RE.fullmatch(primary):
        return None
    return primary


def _struct_time_to_utc(value: Any) -> datetime | None:
    """Convert feedparser's UTC time.struct_time into a timezone-aware UTC datetime."""
    if value is None:
        return None
    if isinstance(value, time.struct_time) or (isinstance(value, tuple) and len(value) >= 6):
        try:
            year, month, day, hour, minute, second = (int(value[i]) for i in range(6))
            # Clamp leap second (60) to 59 so datetime construction does not fail.
            if second == 60:
                second = 59
            return datetime(year, month, day, hour, minute, second, tzinfo=UTC)
        except (TypeError, ValueError):
            return None
    return None


def _extract_entry_link(entry: dict[str, Any], *, feed_url: str) -> str | None:
    """Extract and resolve the canonical entry link from an RSS or Atom entry."""
    candidates: list[str] = []
    direct = entry.get("link")
    if isinstance(direct, str) and direct.strip():
        candidates.append(direct.strip())

    raw_links = entry.get("links")
    if isinstance(raw_links, list):
        alternate_hrefs: list[str] = []
        other_hrefs: list[str] = []
        for link_obj in raw_links:
            if not isinstance(link_obj, dict):
                continue
            href = link_obj.get("href")
            if not isinstance(href, str) or not href.strip():
                continue
            rel = str(link_obj.get("rel", "")).strip().lower()
            if rel in {"", "alternate"}:
                alternate_hrefs.append(href.strip())
            else:
                other_hrefs.append(href.strip())
        candidates.extend(alternate_hrefs)
        candidates.extend(other_hrefs)

    for candidate in candidates:
        resolved = urljoin(feed_url, candidate)
        try:
            normalize_url(resolved)
        except InvalidUrlError:
            continue
        return resolved
    return None


def _extract_entry_categories(entry: dict[str, Any]) -> list[str]:
    """Extract deduplicated category terms from a feedparser entry."""
    raw_tags = entry.get("tags")
    if not isinstance(raw_tags, list):
        return []
    seen: set[str] = set()
    categories: list[str] = []
    for tag in raw_tags:
        if not isinstance(tag, dict):
            continue
        raw_term = tag.get("term") or tag.get("label")
        if not isinstance(raw_term, str):
            continue
        term = " ".join(raw_term.split())
        if not term:
            continue
        dedup_key = term.lower()
        if dedup_key in seen:
            continue
        seen.add(dedup_key)
        categories.append(term)
    return categories


def _normalize_storage_host(host: str, *, label: str) -> str:
    normalized_host = host.strip().lower().rstrip(".")
    if (
        not normalized_host
        or "://" in normalized_host
        or "/" in normalized_host
        or any(ch.isspace() for ch in normalized_host)
    ):
        raise ValueError(f"Invalid {label} host {host!r}")
    return normalized_host


def _normalize_storage_sha256(body_sha256: str) -> str:
    normalized_sha = body_sha256.strip().lower()
    if not normalized_sha or "/" in normalized_sha or any(ch.isspace() for ch in normalized_sha):
        raise ValueError(f"Invalid body_sha256 {body_sha256!r}")
    return normalized_sha


def build_bronze_key(
    kind: BronzeKind,
    host: str,
    fetched_at: datetime,
    body_sha256: str,
) -> str:
    """Build the content-addressed bronze S3 key with host first for takedown prefix delete (D9).

    Format: `bronze/v1/kind={kind}/host={host}/dt={YYYY-MM-DD}/{sha256}.gz`
    """
    if kind not in _VALID_BRONZE_KINDS:
        raise ValueError(f"Invalid bronze kind {kind!r}; expected 'feed' or 'article'")

    normalized_host = _normalize_storage_host(host, label="bronze")
    normalized_sha = _normalize_storage_sha256(body_sha256)
    fetched_utc = coerce_utc_datetime(fetched_at, field_name="fetched_at")
    dt_str = fetched_utc.strftime("%Y-%m-%d")
    return f"{BRONZE_KEY_PREFIX}/kind={kind}/host={normalized_host}/dt={dt_str}/{normalized_sha}.gz"


def build_bronze_pointer(bucket: str, bronze_key: str) -> str:
    """Build the canonical `s3://{bucket}/{key}` bronze pointer URI."""
    cleaned_bucket = bucket.strip()
    cleaned_key = bronze_key.strip().lstrip("/")
    if not cleaned_bucket:
        raise ValueError("bucket must be a non-empty string")
    if not cleaned_key:
        raise ValueError("bronze_key must be a non-empty string")
    return f"s3://{cleaned_bucket}/{cleaned_key}"


def build_feed_quarantine_payload(
    *,
    reason: InvalidReason,
    bronze_pointer: str,
    feed_url: str,
    publisher_id: str,
    host: str,
    error: str,
    quarantined_at: datetime,
    body_sha256: str,
    quarantine_pointer: str | None = None,
) -> dict[str, Any]:
    """Build the structured JSON envelope written to S3 quarantine for unparsable feeds."""
    quarantined_utc = coerce_utc_datetime(quarantined_at, field_name="quarantined_at")
    payload: dict[str, Any] = {
        "schema_version": 1,
        "kind": "feed",
        "outcome": OutcomeKind.INVALID.value,
        "outcome_kind": OutcomeKind.INVALID.value,
        "reason": reason.value,
        "reason_code": reason.value,
        "bronze_pointer": bronze_pointer,
        "feed_url": feed_url,
        "publisher_id": publisher_id,
        "source_id": publisher_id,
        "host": host,
        "body_sha256": body_sha256,
        "error": error,
        "quarantined_at": quarantined_utc.isoformat(),
    }
    if quarantine_pointer is not None:
        payload["quarantine_pointer"] = quarantine_pointer
    return payload


def compute_next_poll_interval(
    current_interval_s: int,
    *,
    has_new_items: bool,
    failed: bool = False,
    min_interval_s: int = MIN_POLL_INTERVAL_SECONDS,
    max_interval_s: int = MAX_POLL_INTERVAL_SECONDS,
    failure_interval_s: int = FAILING_POLL_INTERVAL_SECONDS,
) -> int:
    """Compute the adaptive next poll interval in seconds (D5, §2.2).

    - Failing poll: backs off to `failure_interval_s` (3600s = 60 minutes).
    - Healthy poll with new items: `clamp(round(current * 0.5), 120, 600)`.
    - Healthy poll without new items (304 / unchanged): `clamp(round(current * 1.5), 120, 600)`.
    """
    if min_interval_s < 1 or max_interval_s < min_interval_s:
        raise ValueError(f"Invalid interval bounds: min={min_interval_s!r}, max={max_interval_s!r}")
    if failure_interval_s < 1:
        raise ValueError(f"failure_interval_s must be >= 1, got {failure_interval_s!r}")

    if failed:
        return failure_interval_s

    factor = 0.5 if has_new_items else 1.5
    scaled = round(current_interval_s * factor)
    return max(min_interval_s, min(max_interval_s, scaled))


def is_4xx_dead_status(status_code: int | None) -> bool:
    """Return True for HTTP 4xx errors that trigger 7-day dead-feed disabling (excludes 429)."""
    return status_code is not None and 400 <= status_code < 500 and status_code != 429


def compute_next_first_4xx_at(
    previous_first_4xx_at: datetime | None,
    *,
    status_code: int | None,
    polled_at: datetime,
    is_http_success: bool,
) -> datetime | None:
    """Compute the updated `first_4xx_at` streak timestamp for a feed poll outcome."""
    if is_http_success:
        return None
    if is_4xx_dead_status(status_code):
        return previous_first_4xx_at if previous_first_4xx_at is not None else polled_at
    return previous_first_4xx_at


def compute_item_fingerprint(
    title: str | None,
    summary: str | None,
    updated_at: datetime | None,
) -> str:
    """Compute a deterministic SHA-256 fingerprint over normalized `(title, summary, updated_at)`.

    Shared across feed-poller dedup and Phase 1 processor change detection (D5).
    """
    norm_title = "" if title is None else " ".join(title.split())
    norm_summary = "" if summary is None else " ".join(summary.split())
    norm_updated = (
        ""
        if updated_at is None
        else coerce_utc_datetime(updated_at, field_name="updated_at").isoformat()
    )
    canonical = json.dumps(
        [norm_title, norm_summary, norm_updated],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def compute_emitted_key(feed_url: str, item_key: str, fingerprint: str) -> str:
    """Compute a deterministic reconciliation `emitted_key` for an emitted feed item (§5.1)."""
    payload = json.dumps(
        [feed_url, item_key, fingerprint],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return f"feed:{hashlib.sha256(payload).hexdigest()}"


@dataclass(frozen=True, slots=True)
class ParsedFeedItem:
    """Normalized entry extracted from an RSS 2.0 or Atom 1.0 document."""

    raw_url: str
    feed_guid: str | None
    title: str | None
    summary: str | None
    published_at: datetime | None
    updated_at: datetime | None
    categories: list[str]
    item_key: str
    fingerprint: str


@dataclass(frozen=True, slots=True)
class ParsedFeed:
    """Parsed feed metadata and normalized items."""

    feed_url: str
    feed_lang: str | None
    items: list[ParsedFeedItem]


@dataclass(frozen=True, slots=True)
class FeedPollState:
    """Persisted per-feed conditional GET and health state from `ctl.feed_poll_state`."""

    feed_url: str
    source_id: str
    etag: str | None
    last_modified: str | None
    last_body_sha256: str | None
    last_polled_at: datetime | None
    last_http_status: int | None
    next_poll_at: datetime | None
    poll_interval_s: int
    consecutive_failures: int
    updated_at: datetime
    is_stale: bool = False
    first_4xx_at: datetime | None = None
    disabled: bool = False
    disabled_at: datetime | None = None
    disabled_reason: str | None = None

    @property
    def poll_interval_seconds(self) -> int:
        """Return `poll_interval_s` using the migration `0008_feed_health` column name."""
        return self.poll_interval_s


@dataclass(frozen=True, slots=True)
class FeedPollResult:
    """Outcome summary returned by `FeedPoller.poll_feed`."""

    feed_url: str
    source_id: str
    http_status: int | None
    not_modified: bool = False
    unchanged_body: bool = False
    body_sha256: str | None = None
    bronze_key: str | None = None
    bronze_pointer: str | None = None
    items_parsed: int = 0
    emitted: int = 0
    skipped_unchanged: int = 0
    skipped_blocked_items: int = 0
    error: str | None = None
    poll_interval_seconds: int | None = None
    next_poll_at: datetime | None = None
    is_stale: bool = False
    skipped_disabled: bool = False
    skipped_blocked: bool = False
    skipped_robots: bool = False
    skipped_breaker: bool = False
    quarantine_key: str | None = None
    quarantine_pointer: str | None = None

    @property
    def ok(self) -> bool:
        """Return whether the feed poll completed without error."""
        return self.error is None


def is_feed_due(
    state: FeedPollState | None,
    *,
    now: datetime,
    force: bool = False,
) -> bool:
    """Return True if an enabled feed is due to be polled at `now`."""
    now_utc = coerce_utc_datetime(now, field_name="now")
    if state is None:
        return True
    if state.disabled:
        return False
    if force:
        return True
    if state.next_poll_at is None:
        return True
    return state.next_poll_at <= now_utc


def parse_feed_bytes(raw_bytes: bytes, *, feed_url: str) -> ParsedFeed:
    """Parse raw RSS 2.0 or Atom 1.0 feed bytes into a normalized `ParsedFeed`."""
    if not raw_bytes or not raw_bytes.strip():
        raise FeedParseError(f"Empty feed body for {feed_url!r}")

    parsed = feedparser.parse(raw_bytes)
    entries = list(parsed.get("entries", []))
    version = str(parsed.get("version") or "")
    if parsed.get("bozo") and not entries and not version:
        bozo_exc = parsed.get("bozo_exception")
        raise FeedParseError(f"Failed to parse feed {feed_url!r}: {bozo_exc}")

    feed_meta = parsed.get("feed") or {}
    feed_lang = _normalize_feed_lang(feed_meta.get("language"))

    items: list[ParsedFeedItem] = []
    seen_keys: set[str] = set()

    for entry in entries:
        raw_url = _extract_entry_link(entry, feed_url=feed_url)
        if raw_url is None:
            continue

        item_key = normalize_url(raw_url)
        if item_key in seen_keys:
            continue
        seen_keys.add(item_key)

        raw_guid = dict.get(entry, "id") or dict.get(entry, "guid")
        feed_guid = raw_guid.strip() if isinstance(raw_guid, str) and raw_guid.strip() else None

        title = _clean_text(dict.get(entry, "title"))
        raw_summary = dict.get(entry, "summary")
        if raw_summary is None:
            raw_summary = dict.get(entry, "description")
        summary = _clean_text(raw_summary)

        # Read directly via dict.get to avoid FeedParserDict's legacy updated<->published aliasing.
        published_parsed = dict.get(entry, "published_parsed") or dict.get(entry, "created_parsed")
        updated_parsed = dict.get(entry, "updated_parsed")
        published_at = _struct_time_to_utc(published_parsed)
        updated_at = _struct_time_to_utc(updated_parsed)

        categories = _extract_entry_categories(entry)
        fingerprint = compute_item_fingerprint(title, summary, updated_at)

        items.append(
            ParsedFeedItem(
                raw_url=raw_url,
                feed_guid=feed_guid,
                title=title,
                summary=summary,
                published_at=published_at,
                updated_at=updated_at,
                categories=categories,
                item_key=item_key,
                fingerprint=fingerprint,
            )
        )

    return ParsedFeed(feed_url=feed_url, feed_lang=feed_lang, items=items)


def _ensure_connection_idle(conn: psycopg.Connection[Any]) -> None:
    info = getattr(conn, "info", None)
    status = getattr(info, "transaction_status", None)
    if status is not None and status != psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError(
            "FeedPoller expects an IDLE Postgres connection so no transaction is held "
            f"across HTTP, S3, or SQS calls (got {status!r})."
        )


def _row_to_feed_poll_state(row: tuple[Any, ...]) -> FeedPollState:
    return FeedPollState(
        feed_url=str(row[0]),
        source_id=str(row[1]),
        etag=str(row[2]) if row[2] is not None else None,
        last_modified=str(row[3]) if row[3] is not None else None,
        last_body_sha256=str(row[4]) if row[4] is not None else None,
        last_polled_at=row[5],
        last_http_status=int(row[6]) if row[6] is not None else None,
        next_poll_at=row[7],
        poll_interval_s=int(row[8]),
        consecutive_failures=int(row[9]),
        updated_at=row[10],
        is_stale=bool(row[11]) if len(row) > 11 else False,
        first_4xx_at=row[12] if len(row) > 12 else None,
        disabled=bool(row[13]) if len(row) > 13 else False,
        disabled_at=row[14] if len(row) > 14 else None,
        disabled_reason=str(row[15]) if (len(row) > 15 and row[15] is not None) else None,
    )


def load_feed_poll_state(
    conn: psycopg.Connection[Any],
    feed_url: str,
) -> FeedPollState | None:
    """Load persisted poll state for `feed_url`, or return None if never polled."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                {_FEED_POLL_STATE_COLUMNS}
            FROM ctl.feed_poll_state
            WHERE feed_url = %s;
            """,
            (feed_url,),
        )
        row = cur.fetchone()
    if row is None:
        return None
    return _row_to_feed_poll_state(row)


def load_all_feed_poll_states(
    conn: psycopg.Connection[Any],
    feed_urls: Sequence[str] | None = None,
) -> dict[str, FeedPollState]:
    """Load persisted `ctl.feed_poll_state` rows keyed by `feed_url`."""
    if feed_urls is not None and len(feed_urls) == 0:
        return {}

    with conn.transaction(), conn.cursor() as cur:
        if feed_urls is None:
            cur.execute(
                f"""
                SELECT
                    {_FEED_POLL_STATE_COLUMNS}
                FROM ctl.feed_poll_state;
                """
            )
        else:
            cur.execute(
                f"""
                SELECT
                    {_FEED_POLL_STATE_COLUMNS}
                FROM ctl.feed_poll_state
                WHERE feed_url = ANY(%s);
                """,
                (list(feed_urls),),
            )
        rows = cur.fetchall()
    return {str(row[0]): _row_to_feed_poll_state(row) for row in rows}


def load_feed_seen_items(
    conn: psycopg.Connection[Any],
    feed_url: str,
) -> dict[str, str]:
    """Load `{item_key: item_fingerprint}` for all previously seen items of `feed_url`."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT item_key, item_fingerprint
            FROM ctl.feed_seen_items
            WHERE feed_url = %s;
            """,
            (feed_url,),
        )
        return {str(row[0]): str(row[1]) for row in cur.fetchall()}


def _save_feed_poll_state(
    conn: psycopg.Connection[Any],
    *,
    feed_url: str,
    source_id: str,
    etag: str | None,
    last_modified: str | None,
    last_body_sha256: str | None,
    last_polled_at: datetime | None,
    last_http_status: int | None,
    next_poll_at: datetime,
    poll_interval_s: int,
    consecutive_failures: int,
    is_stale: bool,
    first_4xx_at: datetime | None,
    updated_at: datetime,
    seen_items: Sequence[ParsedFeedItem] = (),
    emitted_messages: Sequence[ProcessMessage] = (),
) -> None:
    """Atomically upsert `ctl.feed_poll_state`, seen items, and `ops.emitted_log` in one tx."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.feed_poll_state (
                feed_url,
                source_id,
                etag,
                last_modified,
                last_body_sha256,
                last_polled_at,
                last_http_status,
                next_poll_at,
                poll_interval_s,
                poll_interval_seconds,
                consecutive_failures,
                is_stale,
                first_4xx_at,
                updated_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (feed_url) DO UPDATE SET
                source_id = EXCLUDED.source_id,
                etag = EXCLUDED.etag,
                last_modified = EXCLUDED.last_modified,
                last_body_sha256 = EXCLUDED.last_body_sha256,
                last_polled_at = EXCLUDED.last_polled_at,
                last_http_status = EXCLUDED.last_http_status,
                next_poll_at = EXCLUDED.next_poll_at,
                poll_interval_s = EXCLUDED.poll_interval_s,
                poll_interval_seconds = EXCLUDED.poll_interval_seconds,
                consecutive_failures = EXCLUDED.consecutive_failures,
                is_stale = EXCLUDED.is_stale,
                first_4xx_at = EXCLUDED.first_4xx_at,
                updated_at = EXCLUDED.updated_at;
            """,
            (
                feed_url,
                source_id,
                etag,
                last_modified,
                last_body_sha256,
                last_polled_at,
                last_http_status,
                next_poll_at,
                poll_interval_s,
                poll_interval_s,
                consecutive_failures,
                is_stale,
                first_4xx_at,
                updated_at,
            ),
        )

        if seen_items:
            cur.executemany(
                """
                INSERT INTO ctl.feed_seen_items (
                    feed_url,
                    item_key,
                    item_fingerprint,
                    first_seen_at,
                    last_seen_at
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (feed_url, item_key) DO UPDATE SET
                    item_fingerprint = EXCLUDED.item_fingerprint,
                    last_seen_at = EXCLUDED.last_seen_at;
                """,
                [
                    (
                        feed_url,
                        item.item_key,
                        item.fingerprint,
                        updated_at,
                        updated_at,
                    )
                    for item in seen_items
                ],
            )

        for msg in emitted_messages:
            if msg.emitted_key is not None:
                record_emitted_in_tx(
                    cur,
                    emitted_key=msg.emitted_key,
                    emitter="feed_poller",
                    ingest_path="live",
                    source_id=source_id,
                    emitted_at=updated_at,
                    raw_url=msg.raw_url,
                    bronze_pointer=msg.bronze_pointer,
                )


def disable_dead_feeds(
    conn: psycopg.Connection[Any],
    *,
    now: datetime | None = None,
    min_4xx_age: timedelta = DEAD_FEED_4XX_AGE,
    reason: str = DEAD_FEED_DISABLED_REASON,
) -> list[str]:
    """Disable enabled feeds whose consecutive 4xx streak has lasted at least `min_4xx_age` (§6)."""
    _ensure_connection_idle(conn)
    if min_4xx_age < timedelta(0):
        raise ValueError(f"min_4xx_age must be >= 0, got {min_4xx_age!r}")

    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    cutoff = ref_now - min_4xx_age

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.feed_poll_state
            SET    disabled = TRUE,
                   disabled_at = %s,
                   disabled_reason = %s,
                   updated_at = %s
            WHERE  disabled = FALSE
              AND  first_4xx_at IS NOT NULL
              AND  first_4xx_at <= %s
            RETURNING feed_url;
            """,
            (ref_now, reason, ref_now, cutoff),
        )
        disabled_urls = sorted(str(row[0]) for row in cur.fetchall())

    if disabled_urls:
        logger.warning(
            "Disabled %d dead feed(s) (reason=%s, cutoff=%s): %s",
            len(disabled_urls),
            reason,
            cutoff.isoformat(),
            ", ".join(disabled_urls),
        )
    return disabled_urls


class FeedPoller:
    """Polls curated RSS/Atom feeds with adaptive intervals, politeness, and quarantine."""

    def __init__(
        self,
        settings: Settings | None = None,
        *,
        http_client: httpx.Client | None = None,
        politeness_client: PolitenessClient | None = None,
    ) -> None:
        self.settings = settings or get_settings()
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
            else PolitenessClient(self.settings, http_client=self._http_client)
        )

    def close(self) -> None:
        """Close the underlying HTTP client if owned by this poller."""
        if self._owns_politeness_client:
            self._politeness.close()
        if self._owns_http_client:
            self._http_client.close()

    def __enter__(self) -> FeedPoller:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def poll_feed(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3PutObjectClient,
        sqs_client: SQSSendMessageClient,
        *,
        publisher: PublisherConfig,
        feed_url: str,
        queue_url: str,
        bronze_bucket: str,
        quarantine_bucket: str | None = None,
        now: datetime | None = None,
    ) -> FeedPollResult:
        """Poll a single feed, archiving changed bodies to bronze and emitting new/changed items."""
        _ensure_connection_idle(conn)
        polled_at = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        target_quarantine_bucket = (
            quarantine_bucket if quarantine_bucket is not None else self.settings.quarantine_bucket
        )

        state = load_feed_poll_state(conn, feed_url)
        current_interval_s = (
            state.poll_interval_s if state is not None else self.settings.feed_poll_interval_seconds
        )

        if state is not None and state.disabled:
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=None,
                poll_interval_seconds=current_interval_s,
                next_poll_at=state.next_poll_at,
                is_stale=state.is_stale,
                skipped_disabled=True,
            )

        if is_blocked(conn, feed_url, publisher_hosts=publisher.article_hosts):
            feed_host = extract_url_host(feed_url)
            route_filtered_outcome(
                conn,
                source_id=publisher.id,
                reason=FilteredReason.BLOCKED,
                stage="feed_poll",
                ingest_path="live",
                occurred_at=polled_at,
                lang=publisher.lang,
                host=feed_host,
                raw_url=feed_url,
                detail="Blocked by ctl.blocklist",
            )
            logger.info(
                "Skipping feed %s blocked by ctl.blocklist (source=%s)",
                feed_url,
                publisher.id,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=None,
                poll_interval_seconds=current_interval_s,
                next_poll_at=state.next_poll_at if state is not None else None,
                is_stale=state.is_stale if state is not None else False,
                skipped_blocked=True,
            )

        host_state = self._politeness.load_host_state(conn, feed_url)
        if (
            host_state is not None
            and host_state.breaker_open_until is not None
            and host_state.breaker_open_until > polled_at
        ):
            existing_next = (
                state.next_poll_at
                if (state is not None and state.next_poll_at is not None)
                else polled_at
            )
            pushed_next_poll_at = max(existing_next, host_state.breaker_open_until)
            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=state.etag if state is not None else None,
                last_modified=state.last_modified if state is not None else None,
                last_body_sha256=state.last_body_sha256 if state is not None else None,
                last_polled_at=state.last_polled_at if state is not None else None,
                last_http_status=state.last_http_status if state is not None else None,
                next_poll_at=pushed_next_poll_at,
                poll_interval_s=current_interval_s,
                consecutive_failures=state.consecutive_failures if state is not None else 0,
                is_stale=state.is_stale if state is not None else False,
                first_4xx_at=state.first_4xx_at if state is not None else None,
                updated_at=polled_at,
            )
            logger.warning(
                "Skipping feed %s because host circuit breaker is open until %s",
                feed_url,
                host_state.breaker_open_until.isoformat(),
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=None,
                poll_interval_seconds=current_interval_s,
                next_poll_at=pushed_next_poll_at,
                is_stale=state.is_stale if state is not None else False,
                skipped_breaker=True,
            )

        robots_result = self._politeness.check_robots(conn, feed_url, now=polled_at)
        if not robots_result.allowed:
            route_filtered_outcome(
                conn,
                source_id=publisher.id,
                reason=FilteredReason.ROBOTS_DISALLOWED,
                stage="feed_poll",
                ingest_path="live",
                occurred_at=polled_at,
                lang=publisher.lang,
                host=robots_result.host,
                raw_url=feed_url,
                detail=robots_result.error or "Disallowed by robots.txt",
            )
            next_poll_at = polled_at + timedelta(seconds=current_interval_s)
            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=state.etag if state is not None else None,
                last_modified=state.last_modified if state is not None else None,
                last_body_sha256=state.last_body_sha256 if state is not None else None,
                last_polled_at=state.last_polled_at if state is not None else None,
                last_http_status=state.last_http_status if state is not None else None,
                next_poll_at=next_poll_at,
                poll_interval_s=current_interval_s,
                consecutive_failures=state.consecutive_failures if state is not None else 0,
                is_stale=state.is_stale if state is not None else False,
                first_4xx_at=state.first_4xx_at if state is not None else None,
                updated_at=polled_at,
            )
            logger.warning(
                "Skipping feed %s disallowed by robots.txt (host=%s, error=%s)",
                feed_url,
                robots_result.host,
                robots_result.error,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=None,
                poll_interval_seconds=current_interval_s,
                next_poll_at=next_poll_at,
                is_stale=state.is_stale if state is not None else False,
                skipped_robots=True,
            )

        headers: dict[str, str] = {
            "User-Agent": self.settings.user_agent,
            "Accept": _FEED_ACCEPT_HEADER,
        }
        if state is not None:
            if state.etag:
                headers["If-None-Match"] = state.etag
            if state.last_modified:
                headers["If-Modified-Since"] = state.last_modified

        try:
            response = self._http_client.get(feed_url, headers=headers)
        except httpx.HTTPError as exc:
            host_after = self._politeness.record_failure(
                conn,
                feed_url,
                status_code=None,
                now=polled_at,
            )
            failures = (state.consecutive_failures if state is not None else 0) + 1
            next_interval_s = compute_next_poll_interval(
                current_interval_s,
                has_new_items=False,
                failed=True,
            )
            next_poll_at = polled_at + timedelta(seconds=next_interval_s)
            if host_after.breaker_open_until is not None:
                next_poll_at = max(next_poll_at, host_after.breaker_open_until)
            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=state.etag if state is not None else None,
                last_modified=state.last_modified if state is not None else None,
                last_body_sha256=state.last_body_sha256 if state is not None else None,
                last_polled_at=polled_at,
                last_http_status=None,
                next_poll_at=next_poll_at,
                poll_interval_s=next_interval_s,
                consecutive_failures=failures,
                is_stale=True,
                first_4xx_at=state.first_4xx_at if state is not None else None,
                updated_at=polled_at,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=None,
                error=f"HTTP request failed: {exc}",
                poll_interval_seconds=next_interval_s,
                next_poll_at=next_poll_at,
                is_stale=True,
            )

        status_code = response.status_code
        response_etag = response.headers.get("etag")
        response_last_modified = response.headers.get("last-modified")
        self._politeness.record_response_headers(
            conn,
            feed_url,
            response.headers,
            publisher_hosts=publisher.article_hosts,
            now=polled_at,
        )

        if status_code == 304:
            self._politeness.record_success(conn, feed_url, now=polled_at)
            effective_etag = (
                response_etag
                if response_etag is not None
                else (state.etag if state is not None else None)
            )
            effective_last_modified = (
                response_last_modified
                if response_last_modified is not None
                else (state.last_modified if state is not None else None)
            )
            next_interval_s = compute_next_poll_interval(
                current_interval_s,
                has_new_items=False,
                failed=False,
            )
            next_poll_at = polled_at + timedelta(seconds=next_interval_s)
            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=effective_etag,
                last_modified=effective_last_modified,
                last_body_sha256=state.last_body_sha256 if state is not None else None,
                last_polled_at=polled_at,
                last_http_status=304,
                next_poll_at=next_poll_at,
                poll_interval_s=next_interval_s,
                consecutive_failures=0,
                is_stale=False,
                first_4xx_at=None,
                updated_at=polled_at,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=304,
                not_modified=True,
                body_sha256=state.last_body_sha256 if state is not None else None,
                poll_interval_seconds=next_interval_s,
                next_poll_at=next_poll_at,
                is_stale=False,
            )

        if status_code != 200:
            failures = (state.consecutive_failures if state is not None else 0) + 1
            next_interval_s = compute_next_poll_interval(
                current_interval_s,
                has_new_items=False,
                failed=True,
            )
            next_poll_at = polled_at + timedelta(seconds=next_interval_s)
            first_4xx_at = compute_next_first_4xx_at(
                state.first_4xx_at if state is not None else None,
                status_code=status_code,
                polled_at=polled_at,
                is_http_success=False,
            )
            if not is_4xx_dead_status(status_code):
                host_after = self._politeness.record_failure(
                    conn,
                    feed_url,
                    status_code=status_code,
                    retry_after=response.headers.get("retry-after"),
                    now=polled_at,
                )
                next_poll_at = max(next_poll_at, host_after.next_allowed_at)
                if host_after.breaker_open_until is not None:
                    next_poll_at = max(next_poll_at, host_after.breaker_open_until)

            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=state.etag if state is not None else None,
                last_modified=state.last_modified if state is not None else None,
                last_body_sha256=state.last_body_sha256 if state is not None else None,
                last_polled_at=polled_at,
                last_http_status=status_code,
                next_poll_at=next_poll_at,
                poll_interval_s=next_interval_s,
                consecutive_failures=failures,
                is_stale=True,
                first_4xx_at=first_4xx_at,
                updated_at=polled_at,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=status_code,
                error=f"Unexpected HTTP status {status_code}",
                poll_interval_seconds=next_interval_s,
                next_poll_at=next_poll_at,
                is_stale=True,
            )

        self._politeness.record_success(conn, feed_url, now=polled_at)

        raw_bytes = response.content
        body_sha256 = hashlib.sha256(raw_bytes).hexdigest()
        effective_etag = (
            response_etag
            if response_etag is not None
            else (state.etag if state is not None else None)
        )
        effective_last_modified = (
            response_last_modified
            if response_last_modified is not None
            else (state.last_modified if state is not None else None)
        )

        if state is not None and state.last_body_sha256 == body_sha256:
            next_interval_s = compute_next_poll_interval(
                current_interval_s,
                has_new_items=False,
                failed=False,
            )
            next_poll_at = polled_at + timedelta(seconds=next_interval_s)
            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=effective_etag,
                last_modified=effective_last_modified,
                last_body_sha256=body_sha256,
                last_polled_at=polled_at,
                last_http_status=200,
                next_poll_at=next_poll_at,
                poll_interval_s=next_interval_s,
                consecutive_failures=0,
                is_stale=False,
                first_4xx_at=None,
                updated_at=polled_at,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=200,
                unchanged_body=True,
                body_sha256=body_sha256,
                poll_interval_seconds=next_interval_s,
                next_poll_at=next_poll_at,
                is_stale=False,
            )

        feed_host = extract_url_host(feed_url)
        bronze_key = build_bronze_key("feed", feed_host, polled_at, body_sha256)
        bronze_pointer = build_bronze_pointer(bronze_bucket, bronze_key)
        compressed_body = gzip.compress(raw_bytes, mtime=0)
        content_type = response.headers.get("content-type", "application/xml").split(";")[0].strip()
        if not content_type:
            content_type = "application/xml"

        s3_client.put_object(
            Bucket=bronze_bucket,
            Key=bronze_key,
            Body=compressed_body,
            ContentType=content_type,
            ContentEncoding="gzip",
        )

        try:
            parsed = parse_feed_bytes(raw_bytes, feed_url=feed_url)
        except FeedParseError as exc:
            quarantine_key = build_quarantine_key(feed_host, polled_at, body_sha256)
            quarantine_pointer = build_quarantine_pointer(
                target_quarantine_bucket,
                quarantine_key,
            )
            quarantine_payload = build_feed_quarantine_payload(
                reason=InvalidReason.UNPARSABLE_XML,
                bronze_pointer=bronze_pointer,
                feed_url=feed_url,
                publisher_id=publisher.id,
                host=feed_host,
                error=str(exc),
                quarantined_at=polled_at,
                body_sha256=body_sha256,
                quarantine_pointer=quarantine_pointer,
            )
            s3_client.put_object(
                Bucket=target_quarantine_bucket,
                Key=quarantine_key,
                Body=json.dumps(
                    quarantine_payload,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8"),
                ContentType="application/json",
            )
            record_outcome_event(
                conn,
                source_id=publisher.id,
                reason=InvalidReason.UNPARSABLE_XML,
                stage="feed_poll",
                ingest_path="live",
                occurred_at=polled_at,
                lang=publisher.lang,
                host=feed_host,
                raw_url=feed_url,
                bronze_pointer=bronze_pointer,
                quarantine_pointer=quarantine_pointer,
                detail=str(exc),
            )

            failures = (state.consecutive_failures if state is not None else 0) + 1
            next_interval_s = compute_next_poll_interval(
                current_interval_s,
                has_new_items=False,
                failed=True,
            )
            next_poll_at = polled_at + timedelta(seconds=next_interval_s)
            _save_feed_poll_state(
                conn,
                feed_url=feed_url,
                source_id=publisher.id,
                etag=state.etag if state is not None else None,
                last_modified=state.last_modified if state is not None else None,
                last_body_sha256=state.last_body_sha256 if state is not None else None,
                last_polled_at=polled_at,
                last_http_status=200,
                next_poll_at=next_poll_at,
                poll_interval_s=next_interval_s,
                consecutive_failures=failures,
                is_stale=True,
                first_4xx_at=None,
                updated_at=polled_at,
            )
            return FeedPollResult(
                feed_url=feed_url,
                source_id=publisher.id,
                http_status=200,
                body_sha256=body_sha256,
                bronze_key=bronze_key,
                bronze_pointer=bronze_pointer,
                error=str(exc),
                poll_interval_seconds=next_interval_s,
                next_poll_at=next_poll_at,
                is_stale=True,
                quarantine_key=quarantine_key,
                quarantine_pointer=quarantine_pointer,
            )

        seen_fingerprints = load_feed_seen_items(conn, feed_url)

        pending_messages: list[ProcessMessage] = []
        skipped_unchanged = 0
        skipped_blocked_items = 0
        for item in parsed.items:
            if seen_fingerprints.get(item.item_key) == item.fingerprint:
                skipped_unchanged += 1
                continue

            if is_blocked(conn, item.raw_url, publisher_hosts=publisher.article_hosts):
                route_filtered_outcome(
                    conn,
                    source_id=publisher.id,
                    reason=FilteredReason.BLOCKED,
                    stage="feed_poll",
                    ingest_path="live",
                    occurred_at=polled_at,
                    lang=parsed.feed_lang or publisher.lang,
                    host=extract_url_host(item.raw_url),
                    raw_url=item.raw_url,
                    bronze_pointer=bronze_pointer,
                    detail="Blocked by ctl.blocklist",
                )
                skipped_blocked_items += 1
                continue

            emitted_key = compute_emitted_key(feed_url, item.item_key, item.fingerprint)
            message = ProcessMessage(
                kind="feed_item",
                source_id=publisher.id,
                raw_url=item.raw_url,
                bronze_pointer=bronze_pointer,
                feed_url=feed_url,
                feed_guid=item.feed_guid,
                title=item.title,
                summary=item.summary,
                published_at=item.published_at,
                updated_at=item.updated_at,
                categories=item.categories,
                feed_lang=parsed.feed_lang,
                discovered_at=polled_at,
                emitted_key=emitted_key,
            )
            pending_messages.append(message)

        next_interval_s = compute_next_poll_interval(
            current_interval_s,
            has_new_items=len(pending_messages) > 0,
            failed=False,
        )
        next_poll_at = polled_at + timedelta(seconds=next_interval_s)
        _save_feed_poll_state(
            conn,
            feed_url=feed_url,
            source_id=publisher.id,
            etag=effective_etag,
            last_modified=effective_last_modified,
            last_body_sha256=body_sha256,
            last_polled_at=polled_at,
            last_http_status=200,
            next_poll_at=next_poll_at,
            poll_interval_s=next_interval_s,
            consecutive_failures=0,
            is_stale=False,
            first_4xx_at=None,
            updated_at=polled_at,
            seen_items=parsed.items,
            emitted_messages=pending_messages,
        )

        emitted_count = 0
        for message in pending_messages:
            resp = sqs_client.send_message(
                QueueUrl=queue_url,
                MessageBody=message.model_dump_json(),
            )
            sqs_message_id = resp.get("MessageId") if isinstance(resp, dict) else None
            if message.emitted_key is not None:
                mark_emitted_sent(
                    conn,
                    message.emitted_key,
                    sqs_message_id=str(sqs_message_id) if sqs_message_id is not None else None,
                )
            emitted_count += 1

        return FeedPollResult(
            feed_url=feed_url,
            source_id=publisher.id,
            http_status=200,
            body_sha256=body_sha256,
            bronze_key=bronze_key,
            bronze_pointer=bronze_pointer,
            items_parsed=len(parsed.items),
            emitted=emitted_count,
            skipped_unchanged=skipped_unchanged,
            skipped_blocked_items=skipped_blocked_items,
            poll_interval_seconds=next_interval_s,
            next_poll_at=next_poll_at,
            is_stale=False,
        )

    def poll_all_feeds(
        self,
        conn: psycopg.Connection[Any],
        s3_client: S3PutObjectClient,
        sqs_client: SQSSendMessageClient,
        *,
        seed_config: SeedConfig,
        queue_url: str,
        bronze_bucket: str,
        quarantine_bucket: str | None = None,
        now: datetime | None = None,
        force: bool = False,
    ) -> list[FeedPollResult]:
        """Poll due enabled feeds across all publishers in `seed_config`."""
        _ensure_connection_idle(conn)
        polled_at = (
            coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
        )
        all_urls = [
            feed_url for publisher in seed_config.publishers for feed_url in publisher.feeds
        ]
        states_by_url = load_all_feed_poll_states(conn, all_urls)

        results: list[FeedPollResult] = []
        for publisher in seed_config.publishers:
            for feed_url in publisher.feeds:
                state = states_by_url.get(feed_url)
                if not is_feed_due(state, now=polled_at, force=force):
                    continue
                result = self.poll_feed(
                    conn,
                    s3_client,
                    sqs_client,
                    publisher=publisher,
                    feed_url=feed_url,
                    queue_url=queue_url,
                    bronze_bucket=bronze_bucket,
                    quarantine_bucket=quarantine_bucket,
                    now=polled_at,
                )
                results.append(result)
        return results

    def sweep_phase2_once(
        self,
        conn: psycopg.Connection[Any],
        sqs_client: SQSArticleFetchSendClient,
        *,
        article_fetch_queue_url: str,
        now: datetime | None = None,
        pending_stale_after: timedelta = DEFAULT_PHASE2_PENDING_STALE_AFTER,
        enqueued_stale_after: timedelta = DEFAULT_PHASE2_ENQUEUED_STALE_AFTER,
        batch_size: int = DEFAULT_PHASE2_SWEEP_BATCH_SIZE,
    ) -> Phase2SweepReport:
        """Run a single Phase 2 outbox sweeper pass (D5, D6)."""
        _ensure_connection_idle(conn)
        return sweep_phase2_outbox(
            conn,
            sqs_client,
            article_fetch_queue_url,
            now=now,
            pending_stale_after=pending_stale_after,
            enqueued_stale_after=enqueued_stale_after,
            batch_size=batch_size,
        )

    def run_forever(
        self,
        *,
        seed_config: SeedConfig | None = None,
        queue_url: str | None = None,
        article_fetch_queue_url: str | None = None,
        bronze_bucket: str | None = None,
        quarantine_bucket: str | None = None,
        interval_seconds: int | None = None,
        health_check_interval: timedelta = DEFAULT_HEALTH_CHECK_INTERVAL,
        phase2_sweep_interval: timedelta = DEFAULT_PHASE2_SWEEP_INTERVAL,
        once: bool = False,
        force: bool = False,
        check_health: bool = False,
        sweep_phase2: bool = False,
        stop_event: threading.Event | None = None,
        s3_client: S3PutObjectClient | None = None,
        sqs_client: SQSSendMessageClient | None = None,
        now_fn: Callable[[], datetime] | None = None,
    ) -> int:
        """Run the adaptive polling loop, daily dead-feed health job, and Phase 2 outbox sweeper."""
        cfg = self.settings
        sleep_seconds = (
            interval_seconds
            if interval_seconds is not None
            else min(cfg.feed_poll_interval_seconds, DEFAULT_LOOP_TICK_SECONDS)
        )
        if sleep_seconds < 1:
            raise ValueError(f"interval_seconds must be >= 1, got {sleep_seconds!r}")
        if phase2_sweep_interval < timedelta(0):
            raise ValueError(f"phase2_sweep_interval must be >= 0, got {phase2_sweep_interval!r}")

        if check_health and not once:
            with psycopg.connect(cfg.database_url) as conn:
                disabled = disable_dead_feeds(conn)
            logger.info("Feed health check complete: disabled %d feed(s).", len(disabled))
            return 0

        if sweep_phase2 and not once:
            sweep_sqs: SQSArticleFetchSendClient = (
                sqs_client if sqs_client is not None else create_sqs_client(cfg)
            )
            if article_fetch_queue_url is not None:
                resolved_oneoff_fetch_url = article_fetch_queue_url
            else:
                get_url_fn = getattr(sweep_sqs, "get_queue_url", None)
                if not callable(get_url_fn):
                    raise ValueError(
                        "article_fetch_queue_url is required when passing a custom sqs_client"
                    )
                resolved_oneoff_fetch_url = str(
                    get_url_fn(QueueName=cfg.queue_article_fetch)["QueueUrl"]
                )
            pass_now = now_fn() if now_fn is not None else datetime.now(UTC)
            with psycopg.connect(cfg.database_url) as conn:
                report = self.sweep_phase2_once(
                    conn,
                    sweep_sqs,
                    article_fetch_queue_url=resolved_oneoff_fetch_url,
                    now=pass_now,
                )
            logger.info(
                "Phase 2 outbox sweep complete: total_sent=%d pending=%d "
                "stale_enqueued=%d recheck=%d",
                report.total_sent,
                report.enqueued_pending,
                report.re_enqueued_stale,
                report.enqueued_recheck,
            )
            return 0

        resolved_seed_config = seed_config or load_seed_config(cfg.seeds_dir)
        resolved_s3 = s3_client or create_s3_client(cfg)
        if sqs_client is not None:
            resolved_sqs: SQSSendMessageClient = sqs_client
            if queue_url is None:
                raise ValueError("queue_url is required when passing a custom sqs_client")
            resolved_queue_url = queue_url
            if article_fetch_queue_url is not None:
                resolved_fetch_queue_url: str | None = article_fetch_queue_url
            else:
                get_url_fn = getattr(sqs_client, "get_queue_url", None)
                resolved_fetch_queue_url = (
                    str(get_url_fn(QueueName=cfg.queue_article_fetch)["QueueUrl"])
                    if callable(get_url_fn)
                    else None
                )
        else:
            boto_sqs = create_sqs_client(cfg)
            resolved_sqs = boto_sqs
            resolved_queue_url = (
                queue_url
                if queue_url is not None
                else boto_sqs.get_queue_url(QueueName=cfg.queue_process)["QueueUrl"]
            )
            resolved_fetch_queue_url = (
                article_fetch_queue_url
                if article_fetch_queue_url is not None
                else boto_sqs.get_queue_url(QueueName=cfg.queue_article_fetch)["QueueUrl"]
            )
        resolved_bronze = bronze_bucket if bronze_bucket is not None else cfg.bronze_bucket
        resolved_quarantine = (
            quarantine_bucket if quarantine_bucket is not None else cfg.quarantine_bucket
        )

        shutdown = stop_event or threading.Event()
        install_signals = (
            stop_event is None and threading.current_thread() is threading.main_thread()
        )
        if install_signals:

            def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
                shutdown.set()

            signal.signal(signal.SIGTERM, _handle_shutdown)
            signal.signal(signal.SIGINT, _handle_shutdown)

        last_health_check: datetime | None = None
        last_phase2_sweep: datetime | None = None
        while not shutdown.is_set():
            pass_now = now_fn() if now_fn is not None else datetime.now(UTC)
            with psycopg.connect(cfg.database_url) as conn:
                results = self.poll_all_feeds(
                    conn,
                    resolved_s3,
                    resolved_sqs,
                    seed_config=resolved_seed_config,
                    queue_url=resolved_queue_url,
                    bronze_bucket=resolved_bronze,
                    quarantine_bucket=resolved_quarantine,
                    now=pass_now,
                    force=force,
                )
                if (
                    check_health
                    or last_health_check is None
                    or (pass_now - last_health_check) >= health_check_interval
                ):
                    disable_dead_feeds(conn, now=pass_now)
                    last_health_check = pass_now
                if resolved_fetch_queue_url is not None and (
                    sweep_phase2
                    or last_phase2_sweep is None
                    or (pass_now - last_phase2_sweep) >= phase2_sweep_interval
                ):
                    sweep_report = self.sweep_phase2_once(
                        conn,
                        resolved_sqs,
                        article_fetch_queue_url=resolved_fetch_queue_url,
                        now=pass_now,
                    )
                    last_phase2_sweep = pass_now
                    if sweep_report.total_sent > 0:
                        logger.info(
                            "Phase 2 outbox sweep: total_sent=%d pending=%d "
                            "stale_enqueued=%d recheck=%d",
                            sweep_report.total_sent,
                            sweep_report.enqueued_pending,
                            sweep_report.re_enqueued_stale,
                            sweep_report.enqueued_recheck,
                        )

            for res in results:
                if res.skipped_robots:
                    logger.warning(
                        "Feed skipped (robots.txt disallow): source=%s feed=%s next_poll_at=%s",
                        res.source_id,
                        res.feed_url,
                        res.next_poll_at,
                    )
                elif res.skipped_breaker:
                    logger.warning(
                        "Feed skipped (circuit breaker open): source=%s feed=%s next_poll_at=%s",
                        res.source_id,
                        res.feed_url,
                        res.next_poll_at,
                    )
                elif res.skipped_disabled:
                    logger.info(
                        "Feed skipped (disabled): source=%s feed=%s",
                        res.source_id,
                        res.feed_url,
                    )
                elif res.skipped_blocked:
                    logger.info(
                        "Feed skipped (blocked): source=%s feed=%s",
                        res.source_id,
                        res.feed_url,
                    )
                elif res.error is not None:
                    logger.warning(
                        "Feed poll failed: source=%s feed=%s status=%s stale=%s "
                        "next_interval_s=%s quarantine=%s error=%s",
                        res.source_id,
                        res.feed_url,
                        res.http_status,
                        res.is_stale,
                        res.poll_interval_seconds,
                        res.quarantine_pointer,
                        res.error,
                    )
                else:
                    logger.info(
                        "Feed polled: source=%s feed=%s status=%s not_modified=%s "
                        "unchanged_body=%s parsed=%d emitted=%d skipped=%d next_interval_s=%s",
                        res.source_id,
                        res.feed_url,
                        res.http_status,
                        res.not_modified,
                        res.unchanged_body,
                        res.items_parsed,
                        res.emitted,
                        res.skipped_unchanged,
                        res.poll_interval_seconds,
                    )

            if once:
                break
            shutdown.wait(timeout=sleep_seconds)

        return 0


def run_feed_poller_loop(
    *,
    settings: Settings | None = None,
    once: bool = False,
    interval_seconds: int | None = None,
    force: bool = False,
    check_health: bool = False,
    sweep_phase2: bool = False,
    phase2_sweep_interval: timedelta = DEFAULT_PHASE2_SWEEP_INTERVAL,
    article_fetch_queue_url: str | None = None,
    stop_event: threading.Event | None = None,
    http_client: httpx.Client | None = None,
    politeness_client: PolitenessClient | None = None,
) -> int:
    """Run the feed-poller service periodically (or once with `once=True`)."""
    cfg = settings or get_settings()
    with FeedPoller(
        cfg,
        http_client=http_client,
        politeness_client=politeness_client,
    ) as poller:
        return poller.run_forever(
            once=once,
            interval_seconds=interval_seconds,
            force=force,
            check_health=check_health,
            sweep_phase2=sweep_phase2,
            phase2_sweep_interval=phase2_sweep_interval,
            article_fetch_queue_url=article_fetch_queue_url,
            stop_event=stop_event,
        )


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse feed-poller`."""
    parser = argparse.ArgumentParser(
        prog="nse feed-poller",
        description="Poll curated RSS/Atom feeds with adaptive scheduling and feed health checks.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single poll pass across due enabled feeds and exit.",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Seconds to sleep between poll passes (defaults to <= 60s adaptive tick).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Poll all enabled feeds regardless of next_poll_at.",
    )
    parser.add_argument(
        "--check-health",
        action="store_true",
        help="Run the daily dead-feed health check (disable 7-day 4xx feeds) and exit.",
    )
    parser.add_argument(
        "--sweep-phase2",
        action="store_true",
        help="Run a single Phase 2 outbox sweep pass and exit.",
    )
    args = parser.parse_args(argv)
    return run_feed_poller_loop(
        once=args.once,
        interval_seconds=args.interval,
        force=args.force,
        check_health=args.check_health,
        sweep_phase2=args.sweep_phase2,
    )


if __name__ == "__main__":
    sys.exit(main())
