"""Unit tests for feed parsing, adaptive scheduling, quarantine, 4xx health, and politeness."""

from __future__ import annotations

import gzip
import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast

import httpx
import psycopg
import pytest

from nse.config import DEFAULT_USER_AGENT, Settings
from nse.contracts.messages import ProcessMessage
from nse.contracts.reasons import InvalidReason
from nse.politeness.state import MIN_CRAWL_DELAY_SECONDS
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.workers.feed_poller import (
    FAILING_POLL_INTERVAL_SECONDS,
    MAX_POLL_INTERVAL_SECONDS,
    MIN_POLL_INTERVAL_SECONDS,
    FeedParseError,
    FeedPoller,
    FeedPollState,
    build_bronze_key,
    build_bronze_pointer,
    build_feed_quarantine_payload,
    build_quarantine_key,
    build_quarantine_pointer,
    compute_item_fingerprint,
    compute_next_first_4xx_at,
    compute_next_poll_interval,
    disable_dead_feeds,
    is_4xx_dead_status,
    is_feed_due,
    load_feed_poll_state,
    parse_feed_bytes,
)

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "feeds"
BBC_RSS_PATH = FIXTURES_DIR / "bbc_rss.xml"
SAMPLE_ATOM_PATH = FIXTURES_DIR / "sample_atom.xml"

BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"
ATOM_FEED_URL = "https://feeds.example-presse.fr/actualites/atom.xml"

_USER_AGENT_RE = re.compile(r"^NewsSearchEngineBot/0\.1 \(\+\S+; .+\)$")


def _bbc_publisher() -> PublisherConfig:
    return PublisherConfig(
        id="bbc-news",
        name="BBC News",
        lang="en",
        tier=1,
        feeds=[BBC_FEED_URL],
        article_hosts=["www.bbc.co.uk", "www.bbc.com"],
        article_path_allow=["^/news/"],
    )


class _InMemoryFeedDB:
    """In-memory fake psycopg connection for feed_poll_state, seen_items, and host_state."""

    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.states: dict[str, dict[str, Any]] = {}
        self.seen: dict[tuple[str, str], tuple[str, datetime, datetime]] = {}
        self.hosts: dict[str, dict[str, Any]] = {}
        self.reason_counts: dict[tuple[date, str, str, str], int] = {}
        self.outcome_log: dict[str, dict[str, Any]] = {}

    def transaction(self) -> _InMemoryFeedDB:
        return self

    def __enter__(self) -> _InMemoryFeedDB:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _InMemoryFeedCursor:
        return _InMemoryFeedCursor(self)


def _feed_row_tuple(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row["feed_url"],
        row["source_id"],
        row["etag"],
        row["last_modified"],
        row["last_body_sha256"],
        row["last_polled_at"],
        row["last_http_status"],
        row["next_poll_at"],
        row["poll_interval_s"],
        row["consecutive_failures"],
        row["updated_at"],
        row["is_stale"],
        row["first_4xx_at"],
        row["disabled"],
        row["disabled_at"],
        row["disabled_reason"],
    )


def _host_row_tuple(row: dict[str, Any]) -> tuple[Any, ...]:
    return (
        row["host"],
        row["robots_txt"],
        row["robots_fetched_at"],
        row["robots_expires_at"],
        row["crawl_delay_s"],
        row["tdm_reserved"],
        row["tdm_checked_at"],
        row["tdm_expires_at"],
        row["tdm_source"],
        row["tdmrep_json"],
        row["next_allowed_at"],
        row["last_claimed_at"],
        row["consecutive_failures"],
        row["breaker_open_until"],
        row["updated_at"],
    )


class _InMemoryFeedCursor:
    def __init__(self, db: _InMemoryFeedDB) -> None:
        self._db = db
        self._result_one: tuple[Any, ...] | None = None
        self._result_all: list[tuple[Any, ...]] = []

    def __enter__(self) -> _InMemoryFeedCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: str, params: Any = ()) -> None:
        normalized = " ".join(query.split()).upper()
        if "FROM CTL.FEED_POLL_STATE" in normalized:
            if "WHERE FEED_URL = ANY" in normalized:
                urls = set(params[0])
                self._result_all = [
                    _feed_row_tuple(row) for url, row in self._db.states.items() if url in urls
                ]
                self._result_one = self._result_all[0] if self._result_all else None
            elif "WHERE FEED_URL = %S" in normalized:
                feed_url = str(params[0])
                row = self._db.states.get(feed_url)
                self._result_one = _feed_row_tuple(row) if row is not None else None
                self._result_all = [self._result_one] if self._result_one is not None else []
            else:
                self._result_all = [_feed_row_tuple(row) for row in self._db.states.values()]
                self._result_one = self._result_all[0] if self._result_all else None
        elif "FROM CTL.FEED_SEEN_ITEMS" in normalized:
            feed_url = str(params[0])
            self._result_all = [
                (item_key, fp)
                for (f_url, item_key), (fp, _, _) in self._db.seen.items()
                if f_url == feed_url
            ]
            self._result_one = self._result_all[0] if self._result_all else None
        elif "INSERT INTO CTL.FEED_POLL_STATE" in normalized:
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
                _poll_interval_seconds,
                consecutive_failures,
                is_stale,
                first_4xx_at,
                updated_at,
            ) = params
            existing = self._db.states.get(str(feed_url), {})
            self._db.states[str(feed_url)] = {
                "feed_url": str(feed_url),
                "source_id": str(source_id),
                "etag": etag,
                "last_modified": last_modified,
                "last_body_sha256": last_body_sha256,
                "last_polled_at": last_polled_at,
                "last_http_status": last_http_status,
                "next_poll_at": next_poll_at,
                "poll_interval_s": int(poll_interval_s),
                "consecutive_failures": int(consecutive_failures),
                "is_stale": bool(is_stale),
                "first_4xx_at": first_4xx_at,
                "updated_at": updated_at,
                "disabled": existing.get("disabled", False),
                "disabled_at": existing.get("disabled_at"),
                "disabled_reason": existing.get("disabled_reason"),
            }
        elif "UPDATE CTL.FEED_POLL_STATE SET DISABLED = TRUE" in normalized:
            ref_now, reason, _updated_at, cutoff = params
            disabled_rows: list[tuple[Any, ...]] = []
            for url, row in self._db.states.items():
                first_4xx = row["first_4xx_at"]
                if not row["disabled"] and first_4xx is not None and first_4xx <= cutoff:
                    row["disabled"] = True
                    row["disabled_at"] = ref_now
                    row["disabled_reason"] = reason
                    row["updated_at"] = ref_now
                    disabled_rows.append((url,))
            self._result_all = disabled_rows
            self._result_one = disabled_rows[0] if disabled_rows else None
        elif "INSERT INTO OPS.REASON_COUNTS" in normalized:
            target_day, outcome_kind, reason_code, source_id, delta = params
            rkey = (target_day, outcome_kind, reason_code, source_id)
            self._db.reason_counts[rkey] = self._db.reason_counts.get(rkey, 0) + delta
        elif "INSERT INTO OPS.OUTCOME_LOG" in normalized:
            outcome_key = str(params[0])
            self._db.outcome_log.setdefault(
                outcome_key,
                {
                    "outcome_key": outcome_key,
                    "outcome_kind": params[4],
                    "reason_code": params[5],
                    "stage": params[6],
                },
            )
        elif "FROM CTL.HOST_STATE" in normalized:
            assert isinstance(params, Mapping)
            host = str(params["host"])
            row = self._db.hosts.get(host)
            self._result_one = _host_row_tuple(row) if row is not None else None
            self._result_all = [self._result_one] if self._result_one is not None else []
        elif "INSERT INTO CTL.HOST_STATE" in normalized:
            assert isinstance(params, Mapping)
            host = str(params["host"])
            if host not in self._db.hosts:
                now_val = params.get("now") or datetime.now(UTC)
                self._db.hosts[host] = {
                    "host": host,
                    "robots_txt": None,
                    "robots_fetched_at": None,
                    "robots_expires_at": None,
                    "crawl_delay_s": MIN_CRAWL_DELAY_SECONDS,
                    "tdm_reserved": False,
                    "tdm_checked_at": None,
                    "tdm_expires_at": None,
                    "tdm_source": None,
                    "tdmrep_json": None,
                    "next_allowed_at": now_val,
                    "last_claimed_at": None,
                    "consecutive_failures": 0,
                    "breaker_open_until": None,
                    "updated_at": now_val,
                }
        elif "UPDATE CTL.HOST_STATE" in normalized:
            assert isinstance(params, Mapping)
            host = str(params["host"])
            row = self._db.hosts[host]
            if "ROBOTS_TXT =" in normalized:
                row["robots_txt"] = params["robots_txt"]
                row["robots_fetched_at"] = params["fetched_at"]
                row["robots_expires_at"] = params["expires_at"]
                row["crawl_delay_s"] = params["crawl_delay_s"]
                row["updated_at"] = params["fetched_at"]
            elif "CONSECUTIVE_FAILURES = 0" in normalized:
                now_val = params["now"]
                row["consecutive_failures"] = 0
                if row["breaker_open_until"] is not None and row["breaker_open_until"] <= now_val:
                    row["breaker_open_until"] = None
                row["updated_at"] = now_val
            elif "CONSECUTIVE_FAILURES = CONSECUTIVE_FAILURES + 1" in normalized:
                row["consecutive_failures"] += 1
                if row["consecutive_failures"] >= int(params["threshold"]):
                    breaker_until = params["breaker_until"]
                    if (
                        row["breaker_open_until"] is None
                        or breaker_until > row["breaker_open_until"]
                    ):
                        row["breaker_open_until"] = breaker_until
                retry_after_at = params.get("retry_after_at")
                if retry_after_at is not None and retry_after_at > row["next_allowed_at"]:
                    row["next_allowed_at"] = retry_after_at
                row["updated_at"] = params["now"]
            elif "TDM_RESERVED = TRUE" in normalized:
                row["tdm_reserved"] = True
                row["tdm_checked_at"] = params["checked_at"]
                row["tdm_source"] = params["source"]
                row["updated_at"] = params["checked_at"]
            else:
                raise AssertionError(f"Unexpected host_state UPDATE in fake DB: {query}")
            self._result_one = _host_row_tuple(row)
            self._result_all = [self._result_one]
        elif "INSERT INTO OPS.EMITTED_LOG" in normalized:
            self._result_one = None
            self._result_all = []
        elif "UPDATE OPS.EMITTED_LOG" in normalized:
            assert params is not None and isinstance(params, tuple)
            self._result_one = (params[2],)
            self._result_all = [self._result_one]
        elif "FROM CTL.BLOCKLIST" in normalized:
            self._result_one = None
            self._result_all = []
        else:
            raise AssertionError(f"Unexpected SQL in fake DB: {query}")

    def executemany(self, query: str, params_seq: Iterable[tuple[Any, ...]]) -> None:
        normalized = " ".join(query.split()).upper()
        assert "INSERT INTO CTL.FEED_SEEN_ITEMS" in normalized
        for feed_url, item_key, fingerprint, first_seen_at, last_seen_at in params_seq:
            key = (str(feed_url), str(item_key))
            existing = self._db.seen.get(key)
            first = existing[1] if existing is not None else first_seen_at
            self._db.seen[key] = (str(fingerprint), first, last_seen_at)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._result_one

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._result_all)


class _RecordingS3:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = "",
    ) -> dict[str, Any]:
        self.puts.append(
            {
                "Bucket": Bucket,
                "Key": Key,
                "Body": Body,
                "ContentType": ContentType,
                "ContentEncoding": ContentEncoding,
            }
        )
        return {"ETag": '"mock-etag"'}


class _RecordingSQS:
    def __init__(self) -> None:
        self.messages: list[dict[str, str]] = []

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, str]:
        self.messages.append({"QueueUrl": QueueUrl, "MessageBody": MessageBody})
        return {"MessageId": f"msg-{len(self.messages)}"}


def test_parse_recorded_bbc_rss_fixture() -> None:
    raw = BBC_RSS_PATH.read_bytes()
    parsed = parse_feed_bytes(raw, feed_url=BBC_FEED_URL)

    assert parsed.feed_url == BBC_FEED_URL
    assert parsed.feed_lang == "en"
    assert len(parsed.items) == 3

    first = parsed.items[0]
    assert first.title == "European leaders agree grid investment pact in Brussels"
    assert first.summary == (
        "Energy ministers pledge £40bn to connect offshore wind farms "
        "& cross-border power grids by 2032."
    )
    assert first.raw_url == (
        "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?at_medium=RSS&utm_source=feed"
    )
    assert first.item_key == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    assert first.feed_guid == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o#0"
    assert first.published_at == datetime(2026, 11, 29, 14, 12, 0, tzinfo=UTC)
    assert first.updated_at is None
    assert first.categories == ["World", "Europe"]
    assert len(first.fingerprint) == 64

    second = parsed.items[1]
    assert second.title == "Central banks signal slower pace of rate cuts into 2027"
    assert second.published_at == datetime(2026, 11, 29, 12, 45, 30, tzinfo=UTC)
    assert second.categories == ["Business"]

    third = parsed.items[2]
    assert third.item_key == "https://www.bbc.com/news/articles/c2v8wz5k7y3p"
    assert third.categories == ["Science", "Climate"]


def test_parse_recorded_atom_fixture() -> None:
    raw = SAMPLE_ATOM_PATH.read_bytes()
    parsed = parse_feed_bytes(raw, feed_url=ATOM_FEED_URL)

    assert parsed.feed_url == ATOM_FEED_URL
    assert parsed.feed_lang == "fr"
    assert len(parsed.items) == 2

    first = parsed.items[0]
    assert first.feed_guid == "urn:uuid:8f1c9a20-7b3d-4e55-a101-000000000001"
    assert first.title == "Le rail européen accélère sur les liaisons nocturnes transfrontalières"
    assert (
        first.summary
        == "Trois nouveaux itinéraires relieront Paris, Munich & Vienne dès l'hiver prochain."
    )
    assert first.item_key == "https://www.example-presse.fr/transports/trains-de-nuit-europe-2026"
    # 11:00+01:00 -> 10:00Z, 14:45+01:00 -> 13:45Z
    assert first.published_at == datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)
    assert first.updated_at == datetime(2026, 11, 29, 13, 45, 0, tzinfo=UTC)
    assert first.categories == ["Transports", "Europe"]

    second = parsed.items[1]
    assert second.feed_guid == "urn:uuid:8f1c9a20-7b3d-4e55-a101-000000000002"
    assert second.title == "Budget recherche : hausse ciblée sur le calcul scientifique"
    assert second.summary == (
        "Les laboratoires publics bénéficieront d'un nouveau supercalculateur mutualisé à Saclay."
    )
    assert second.published_at == datetime(2026, 11, 29, 7, 30, 0, tzinfo=UTC)
    assert second.updated_at == datetime(2026, 11, 29, 8, 15, 0, tzinfo=UTC)
    assert second.categories == ["Sciences"]


def test_parse_feed_bytes_rejects_empty_or_unparsable_content() -> None:
    with pytest.raises(FeedParseError, match="Empty feed body"):
        parse_feed_bytes(b"   ", feed_url=BBC_FEED_URL)

    with pytest.raises(FeedParseError, match="Failed to parse feed"):
        parse_feed_bytes(b"<<<not valid xml at all>>>", feed_url=BBC_FEED_URL)


@pytest.mark.parametrize(
    ("kind", "host", "fetched_at", "sha256", "expected"),
    [
        (
            "feed",
            "Feeds.BBCI.co.uk",
            datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC),
            "ABCDEF012345",
            "bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/abcdef012345.gz",
        ),
        (
            "article",
            "WWW.BBC.CO.UK.",
            datetime(2026, 11, 29, 23, 30, 0, tzinfo=timezone(timedelta(hours=-2))),
            "deadbeef",
            "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/deadbeef.gz",
        ),
    ],
)
def test_build_bronze_key_format_and_utc_date(
    kind: Any,
    host: str,
    fetched_at: datetime,
    sha256: str,
    expected: str,
) -> None:
    assert build_bronze_key(kind, host, fetched_at, sha256) == expected
    assert build_bronze_pointer("nse-bronze", expected) == f"s3://nse-bronze/{expected}"


def test_build_bronze_key_rejects_invalid_inputs() -> None:
    aware = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    naive = datetime(2026, 11, 29, 12, 0, 0)

    with pytest.raises(ValueError, match="Invalid bronze kind"):
        build_bronze_key(cast(Any, "other"), "feeds.bbci.co.uk", aware, "abc")
    with pytest.raises(ValueError, match="Invalid bronze host"):
        build_bronze_key("feed", "https://feeds.bbci.co.uk", aware, "abc")
    with pytest.raises(ValueError, match="Invalid bronze host"):
        build_bronze_key("feed", "", aware, "abc")
    with pytest.raises(ValueError, match="timezone-aware"):
        build_bronze_key("feed", "feeds.bbci.co.uk", naive, "abc")
    with pytest.raises(ValueError, match="Invalid body_sha256"):
        build_bronze_key("feed", "feeds.bbci.co.uk", aware, "bad/hash")


def test_build_quarantine_key_and_payload_structure() -> None:
    ts = datetime(2026, 11, 29, 23, 30, 0, tzinfo=timezone(timedelta(hours=-2)))
    key = build_quarantine_key("Feeds.BBCI.co.uk.", ts, "DEADBEEF")
    assert key == "quarantine/v1/host=feeds.bbci.co.uk/dt=2026-11-30/deadbeef.json"
    assert build_quarantine_pointer("nse-quarantine", key) == f"s3://nse-quarantine/{key}"

    payload = build_feed_quarantine_payload(
        reason=InvalidReason.UNPARSABLE_XML,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-30/deadbeef.gz",
        feed_url=BBC_FEED_URL,
        publisher_id="bbc-news",
        host="feeds.bbci.co.uk",
        error="Failed to parse feed",
        quarantined_at=ts,
        body_sha256="deadbeef",
    )
    assert payload["reason"] == "unparsable_xml"
    assert payload["outcome"] == "invalid"
    assert payload["kind"] == "feed"
    assert payload["bronze_pointer"].startswith("s3://nse-bronze/")
    assert payload["feed_url"] == BBC_FEED_URL
    assert payload["publisher_id"] == "bbc-news"
    assert payload["host"] == "feeds.bbci.co.uk"
    assert payload["error"] == "Failed to parse feed"
    assert payload["quarantined_at"] == "2026-11-30T01:30:00+00:00"

    with pytest.raises(ValueError, match="Invalid quarantine host"):
        build_quarantine_key("https://feeds.bbci.co.uk", ts, "deadbeef")
    with pytest.raises(ValueError, match="Invalid body_sha256"):
        build_quarantine_key("feeds.bbci.co.uk", ts, "bad/sha")


@pytest.mark.parametrize(
    ("current", "has_new", "failed", "expected"),
    [
        # Healthy with new items -> x0.5, clamped to [120, 600]
        (300, True, False, 150),
        (150, True, False, 120),
        (120, True, False, 120),
        (600, True, False, 300),
        # Healthy without new items -> x1.5, clamped to [120, 600]
        (300, False, False, 450),
        (450, False, False, 600),
        (600, False, False, 600),
        (120, False, False, 180),
        # Failing poll -> 3600s (60 min)
        (300, False, True, FAILING_POLL_INTERVAL_SECONDS),
        (120, True, True, FAILING_POLL_INTERVAL_SECONDS),
        (3600, False, True, FAILING_POLL_INTERVAL_SECONDS),
        # Recovery from failing interval (3600) -> clamped back to [120, 600]
        (3600, True, False, MAX_POLL_INTERVAL_SECONDS),
        (3600, False, False, MAX_POLL_INTERVAL_SECONDS),
    ],
)
def test_compute_next_poll_interval_adaptive_bounds_and_recovery(
    current: int,
    has_new: bool,
    failed: bool,
    expected: int,
) -> None:
    got = compute_next_poll_interval(current, has_new_items=has_new, failed=failed)
    assert got == expected
    if not failed:
        assert MIN_POLL_INTERVAL_SECONDS <= got <= MAX_POLL_INTERVAL_SECONDS


def test_compute_next_poll_interval_validates_bounds() -> None:
    with pytest.raises(ValueError, match="Invalid interval bounds"):
        compute_next_poll_interval(300, has_new_items=True, min_interval_s=0)
    with pytest.raises(ValueError, match="Invalid interval bounds"):
        compute_next_poll_interval(300, has_new_items=True, min_interval_s=300, max_interval_s=200)
    with pytest.raises(ValueError, match="failure_interval_s"):
        compute_next_poll_interval(300, has_new_items=True, failed=True, failure_interval_s=0)


def test_4xx_streak_helpers_distinguish_dead_4xx_429_and_recovery() -> None:
    t0 = datetime(2026, 11, 20, 12, 0, 0, tzinfo=UTC)
    t1 = t0 + timedelta(days=2)

    assert is_4xx_dead_status(404) is True
    assert is_4xx_dead_status(410) is True
    assert is_4xx_dead_status(403) is True
    assert is_4xx_dead_status(429) is False
    assert is_4xx_dead_status(500) is False
    assert is_4xx_dead_status(200) is False
    assert is_4xx_dead_status(None) is False

    # First 404 starts streak
    s1 = compute_next_first_4xx_at(None, status_code=404, polled_at=t0, is_http_success=False)
    assert s1 == t0
    # Subsequent 410 preserves original streak start
    s2 = compute_next_first_4xx_at(s1, status_code=410, polled_at=t1, is_http_success=False)
    assert s2 == t0
    # 429 does not start a dead-4xx streak
    assert (
        compute_next_first_4xx_at(None, status_code=429, polled_at=t0, is_http_success=False)
        is None
    )
    # 500 preserves existing streak without starting a new one
    assert (
        compute_next_first_4xx_at(None, status_code=500, polled_at=t0, is_http_success=False)
        is None
    )
    assert compute_next_first_4xx_at(s2, status_code=503, polled_at=t1, is_http_success=False) == t0
    # 200 or 304 clears the 4xx streak
    assert (
        compute_next_first_4xx_at(s2, status_code=200, polled_at=t1, is_http_success=True) is None
    )
    assert (
        compute_next_first_4xx_at(s2, status_code=304, polled_at=t1, is_http_success=True) is None
    )


def test_is_feed_due_respects_disabled_next_poll_at_and_force() -> None:
    now = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    assert is_feed_due(None, now=now) is True

    due_state = FeedPollState(
        feed_url=BBC_FEED_URL,
        source_id="bbc-news",
        etag=None,
        last_modified=None,
        last_body_sha256=None,
        last_polled_at=now - timedelta(minutes=5),
        last_http_status=200,
        next_poll_at=now,
        poll_interval_s=300,
        consecutive_failures=0,
        updated_at=now - timedelta(minutes=5),
    )
    assert is_feed_due(due_state, now=now) is True

    not_due_state = FeedPollState(
        feed_url=BBC_FEED_URL,
        source_id="bbc-news",
        etag=None,
        last_modified=None,
        last_body_sha256=None,
        last_polled_at=now,
        last_http_status=200,
        next_poll_at=now + timedelta(minutes=2),
        poll_interval_s=120,
        consecutive_failures=0,
        updated_at=now,
    )
    assert is_feed_due(not_due_state, now=now) is False
    assert is_feed_due(not_due_state, now=now, force=True) is True

    disabled_state = FeedPollState(
        feed_url=BBC_FEED_URL,
        source_id="bbc-news",
        etag=None,
        last_modified=None,
        last_body_sha256=None,
        last_polled_at=now - timedelta(days=8),
        last_http_status=404,
        next_poll_at=now - timedelta(days=7),
        poll_interval_s=3600,
        consecutive_failures=50,
        updated_at=now - timedelta(days=1),
        is_stale=True,
        first_4xx_at=now - timedelta(days=8),
        disabled=True,
        disabled_at=now - timedelta(days=1),
        disabled_reason="http_4xx_7d",
    )
    assert is_feed_due(disabled_state, now=now) is False
    assert is_feed_due(disabled_state, now=now, force=True) is False


def test_compute_item_fingerprint_stability_and_change_detection() -> None:
    ts_utc = datetime(2026, 11, 29, 13, 45, 0, tzinfo=UTC)
    ts_plus_one = datetime(2026, 11, 29, 14, 45, 0, tzinfo=timezone(timedelta(hours=1)))

    fp_base = compute_item_fingerprint("Headline", "Short summary.", ts_utc)
    fp_whitespace = compute_item_fingerprint("  Headline  ", "Short\n  summary. ", ts_plus_one)
    assert fp_base == fp_whitespace
    assert len(fp_base) == 64

    assert compute_item_fingerprint("Updated headline", "Short summary.", ts_utc) != fp_base
    assert compute_item_fingerprint("Headline", "Edited summary.", ts_utc) != fp_base
    assert (
        compute_item_fingerprint("Headline", "Short summary.", ts_utc + timedelta(minutes=1))
        != fp_base
    )
    assert compute_item_fingerprint("Headline", "Short summary.", None) != fp_base

    with pytest.raises(ValueError, match="timezone-aware"):
        compute_item_fingerprint("Headline", "Summary", datetime(2026, 11, 29, 13, 45, 0))


def test_user_agent_format_and_conditional_get_304_and_unchanged_body() -> None:
    assert _USER_AGENT_RE.fullmatch(DEFAULT_USER_AGENT)

    raw_rss = BBC_RSS_PATH.read_bytes()
    expected_sha = hashlib.sha256(raw_rss).hexdigest()
    captured_requests: list[httpx.Request] = []
    call_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        call_count += 1
        captured_requests.append(request)
        if call_count == 1:
            return httpx.Response(
                200,
                content=raw_rss,
                headers={
                    "Content-Type": "application/rss+xml; charset=utf-8",
                    "ETag": '"bbc-etag-v1"',
                    "Last-Modified": "Sun, 29 Nov 2026 14:35:00 GMT",
                },
            )
        if call_count == 2:
            return httpx.Response(304)
        return httpx.Response(
            200,
            content=raw_rss,
            headers={
                "Content-Type": "application/rss+xml",
                "ETag": '"bbc-etag-v1-reissued"',
                "Last-Modified": "Sun, 29 Nov 2026 14:40:00 GMT",
            },
        )

    transport = httpx.MockTransport(handler)
    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    publisher = _bbc_publisher()
    settings = Settings()

    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(settings, http_client=client) as poller,
    ):
        t1 = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)
        r1 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t1,
        )

        # Poll 1: archives gzipped bronze, emits 3 ProcessMessages, interval shrinks 300 -> 150.
        assert r1.ok
        assert r1.http_status == 200
        assert not r1.not_modified
        assert not r1.unchanged_body
        assert r1.poll_interval_seconds == 150
        assert r1.next_poll_at == t1 + timedelta(seconds=150)
        assert r1.is_stale is False
        assert r1.body_sha256 == expected_sha
        assert r1.bronze_key == (
            f"bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/{expected_sha}.gz"
        )
        assert r1.emitted == 3
        assert len(s3.puts) == 1
        assert s3.puts[0]["ContentEncoding"] == "gzip"
        assert gzip.decompress(s3.puts[0]["Body"]) == raw_rss
        assert len(sqs.messages) == 3
        first_msg = ProcessMessage.model_validate_json(sqs.messages[0]["MessageBody"])
        assert first_msg.kind == "feed_item"
        assert first_msg.bronze_pointer == f"s3://nse-bronze/{r1.bronze_key}"

        req1 = captured_requests[0]
        assert _USER_AGENT_RE.fullmatch(req1.headers["user-agent"])
        assert "if-none-match" not in req1.headers
        assert "if-modified-since" not in req1.headers

        # Poll 2: 304 Not Modified sends conditional headers, interval grows 150 -> 225.
        t2 = t1 + timedelta(minutes=5)
        r2 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t2,
        )
        assert r2.ok
        assert r2.http_status == 304
        assert r2.not_modified is True
        assert r2.emitted == 0
        assert r2.poll_interval_seconds == 225
        assert len(s3.puts) == 1
        assert len(sqs.messages) == 3

        req2 = captured_requests[1]
        assert req2.headers["user-agent"] == settings.user_agent
        assert req2.headers["if-none-match"] == '"bbc-etag-v1"'
        assert req2.headers["if-modified-since"] == "Sun, 29 Nov 2026 14:35:00 GMT"

        # Poll 3: 200 OK with identical body hash writes 0 bronze, interval grows 225 -> 338.
        t3 = t2 + timedelta(minutes=5)
        r3 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t3,
        )
        assert r3.ok
        assert r3.http_status == 200
        assert r3.unchanged_body is True
        assert r3.emitted == 0
        assert r3.poll_interval_seconds == 338
        assert len(s3.puts) == 1
        assert len(sqs.messages) == 3


def test_poll_feed_quarantines_unparsable_xml_and_backs_off() -> None:
    bad_xml = b"<<<not valid xml>>>"
    bad_sha = hashlib.sha256(bad_xml).hexdigest()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, content=bad_xml, headers={"Content-Type": "application/xml"})

    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    publisher = _bbc_publisher()
    t1 = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
        FeedPoller(Settings(), http_client=client) as poller,
    ):
        res = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            quarantine_bucket="nse-quarantine",
            now=t1,
        )

    assert not res.ok
    assert res.http_status == 200
    assert res.is_stale is True
    assert res.poll_interval_seconds == 3600
    assert res.next_poll_at == t1 + timedelta(hours=1)
    assert res.quarantine_key == f"quarantine/v1/host=feeds.bbci.co.uk/dt=2026-11-29/{bad_sha}.json"
    assert res.quarantine_pointer == f"s3://nse-quarantine/{res.quarantine_key}"
    assert len(sqs.messages) == 0

    # Bronze + quarantine written
    assert len(s3.puts) == 2
    assert s3.puts[0]["Bucket"] == "nse-bronze"
    assert s3.puts[1]["Bucket"] == "nse-quarantine"
    assert s3.puts[1]["Key"] == res.quarantine_key
    assert s3.puts[1]["ContentType"] == "application/json"
    envelope = json.loads(s3.puts[1]["Body"].decode("utf-8"))
    assert envelope["reason"] == InvalidReason.UNPARSABLE_XML.value
    assert envelope["bronze_pointer"] == res.bronze_pointer
    assert envelope["feed_url"] == BBC_FEED_URL
    assert envelope["publisher_id"] == "bbc-news"
    assert envelope["host"] == "feeds.bbci.co.uk"
    assert envelope["quarantined_at"] == t1.isoformat()

    state = load_feed_poll_state(cast(Any, db), BBC_FEED_URL)
    assert state is not None
    assert state.is_stale is True
    assert state.poll_interval_seconds == 3600
    assert state.consecutive_failures == 1
    assert state.last_body_sha256 is None


def test_poll_feed_tracks_4xx_streak_429_and_disables_at_7_days() -> None:
    statuses = iter([404, 410, 429, 200])
    raw_rss = BBC_RSS_PATH.read_bytes()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        code = next(statuses)
        if code == 200:
            return httpx.Response(
                200, content=raw_rss, headers={"Content-Type": "application/rss+xml"}
            )
        if code == 429:
            return httpx.Response(429, headers={"Retry-After": "120"})
        return httpx.Response(code, content=b"error")

    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    publisher = _bbc_publisher()
    other_feed = "https://feeds.example-presse.fr/dead/rss.xml"
    other_pub = PublisherConfig(
        id="exemple-presse",
        name="Exemple Presse",
        lang="fr",
        tier=2,
        feeds=[other_feed],
        article_hosts=["www.example-presse.fr"],
    )

    t0 = datetime(2026, 11, 1, 12, 0, 0, tzinfo=UTC)

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
        FeedPoller(Settings(), http_client=client) as poller,
    ):
        # 1. BBC gets 404 at t0 -> first_4xx_at = t0, stale=True, 3600s
        r1 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0,
        )
        assert not r1.ok
        s1 = load_feed_poll_state(cast(Any, db), BBC_FEED_URL)
        assert s1 is not None and s1.first_4xx_at == t0 and s1.is_stale is True

        # 2. BBC gets 410 at t0 + 3d -> first_4xx_at preserved as t0
        r2 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0 + timedelta(days=3),
        )
        assert not r2.ok
        s2 = load_feed_poll_state(cast(Any, db), BBC_FEED_URL)
        assert s2 is not None and s2.first_4xx_at == t0 and s2.last_http_status == 410

        # 3. Other feed gets 429 -> first_4xx_at stays None (rate limit, not dead 4xx)
        r3 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=other_pub,
            feed_url=other_feed,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0,
        )
        assert not r3.ok
        s_other = load_feed_poll_state(cast(Any, db), other_feed)
        assert s_other is not None and s_other.first_4xx_at is None and s_other.is_stale is True

        # Before 7 days: disable_dead_feeds disables nothing
        assert disable_dead_feeds(cast(Any, db), now=t0 + timedelta(days=6, hours=23)) == []

        # 4. If BBC recovers with 200 before 7d check, first_4xx_at clears and interval <= 600
        r4 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0 + timedelta(days=6),
        )
        assert r4.ok
        assert r4.is_stale is False
        assert r4.poll_interval_seconds == 600
        s4 = load_feed_poll_state(cast(Any, db), BBC_FEED_URL)
        assert s4 is not None
        assert s4.first_4xx_at is None
        assert s4.is_stale is False
        assert s4.consecutive_failures == 0
        assert disable_dead_feeds(cast(Any, db), now=t0 + timedelta(days=7)) == []


def test_poll_all_feeds_skips_not_due_unless_forced() -> None:
    raw_rss = BBC_RSS_PATH.read_bytes()
    fetch_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        fetch_urls.append(str(request.url))
        return httpx.Response(200, content=raw_rss, headers={"Content-Type": "application/rss+xml"})

    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    seed = SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english")},
        publishers=[_bbc_publisher()],
    )
    t0 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
        FeedPoller(Settings(), http_client=client) as poller,
    ):
        res1 = poller.poll_all_feeds(
            cast(Any, db),
            s3,
            sqs,
            seed_config=seed,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0,
        )
        assert len(res1) == 1
        assert res1[0].poll_interval_seconds == 150

        # 60s later (< 150s): skipped
        res2 = poller.poll_all_feeds(
            cast(Any, db),
            s3,
            sqs,
            seed_config=seed,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0 + timedelta(seconds=60),
        )
        assert res2 == []
        assert len(fetch_urls) == 1

        # With force=True: polled immediately even though not yet due
        res3 = poller.poll_all_feeds(
            cast(Any, db),
            s3,
            sqs,
            seed_config=seed,
            queue_url="q",
            bronze_bucket="nse-bronze",
            now=t0 + timedelta(seconds=60),
            force=True,
        )
        assert len(res3) == 1
        assert len(fetch_urls) == 2


def test_poll_feed_rejects_open_transaction() -> None:
    class _InTransConn:
        class _Info:
            transaction_status = psycopg.pq.TransactionStatus.INTRANS

        info = _Info()

    transport = httpx.MockTransport(lambda _: httpx.Response(200, content=b""))
    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(Settings(), http_client=client) as poller,
        pytest.raises(RuntimeError, match="IDLE"),
    ):
        poller.poll_feed(
            cast(Any, _InTransConn()),
            _RecordingS3(),
            _RecordingSQS(),
            publisher=_bbc_publisher(),
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
        )


def test_tracking_param_change_does_not_reemit_unchanged_item() -> None:
    raw_v1 = BBC_RSS_PATH.read_bytes()
    # Change only tracking query params on item 1 (feed body hash changes, item_key & fp identical).
    raw_v2 = raw_v1.replace(b"utm_source=feed", b"utm_source=feed_v2&fbclid=xyz999")
    assert raw_v1 != raw_v2

    responses = iter(
        [
            httpx.Response(200, content=raw_v1, headers={"Content-Type": "application/rss+xml"}),
            httpx.Response(200, content=raw_v2, headers={"Content-Type": "application/rss+xml"}),
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return next(responses)

    transport = httpx.MockTransport(handler)
    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    publisher = _bbc_publisher()
    t1 = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)

    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(Settings(), http_client=client) as poller,
    ):
        r1 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t1,
        )
        assert r1.emitted == 3

        r2 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t1 + timedelta(minutes=5),
        )
        assert r2.ok
        assert not r2.unchanged_body
        assert r2.emitted == 0
        assert r2.skipped_unchanged == 3
        assert len(sqs.messages) == 3


def test_cli_dispatches_feed_poller_role(monkeypatch: pytest.MonkeyPatch) -> None:
    import nse.cli as cli_module

    captured: dict[str, Any] = {}

    def fake_run(
        *,
        once: bool = False,
        interval_seconds: int | None = None,
        force: bool = False,
        check_health: bool = False,
        **kwargs: Any,
    ) -> int:
        captured["once"] = once
        captured["interval_seconds"] = interval_seconds
        captured["force"] = force
        captured["check_health"] = check_health
        return 0

    monkeypatch.setattr("nse.workers.feed_poller.run_feed_poller_loop", fake_run)
    rc = cli_module.main(["feed-poller", "--once", "--interval", "60"])
    assert rc == 0
    assert captured == {
        "once": True,
        "interval_seconds": 60,
        "force": False,
        "check_health": False,
    }

    rc_health = cli_module.main(["feed-poller", "--check-health", "--force"])
    assert rc_health == 0
    assert captured == {
        "once": False,
        "interval_seconds": None,
        "force": True,
        "check_health": True,
    }
