"""Offline unit tests for politeness: robots.txt, TDM opt-out, host slots, Retry-After, breaker."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import psycopg
import pytest

from nse.config import DEFAULT_USER_AGENT
from nse.contracts.reasons import FilteredReason
from nse.politeness import (
    BREAKER_OPEN_DURATION,
    MIN_CRAWL_DELAY_SECONDS,
    ROBOTS_CACHE_TTL,
    ROBOTS_ERROR_RETRY_TTL,
    TDM_CACHE_TTL,
    PolitenessClient,
    SlotDenialReason,
    can_fetch,
    can_fetch_body,
    check_robots,
    check_tdm_reservation,
    claim_host_slot,
    compute_deferral_delay_seconds,
    evaluate_tdmrep_json,
    extract_effective_crawl_delay,
    has_tdm_reservation_header,
    host_from_url,
    is_tdm_reserved,
    normalize_host,
    parse_retry_after,
    parse_robots_txt,
    parse_tdmrep_json,
    record_failure,
    record_response_headers,
    record_success,
    resolve_host_and_path,
)
from nse.urls.normalize import InvalidUrlError

T0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)


class _InMemoryHostStateDB:
    """In-memory fake psycopg connection faithfully modeling `ctl.host_state` SQL."""

    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self, *, now_fn: Any = None) -> None:
        self.info = self._Info()
        self.rows: dict[str, dict[str, Any]] = {}
        self.now_fn = now_fn or (lambda: datetime.now(UTC))

    def transaction(self) -> _InMemoryHostStateDB:
        return self

    def __enter__(self) -> _InMemoryHostStateDB:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _InMemoryHostStateCursor:
        return _InMemoryHostStateCursor(self)

    def row_tuple(self, row: dict[str, Any]) -> tuple[Any, ...]:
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


class _InMemoryHostStateCursor:
    def __init__(self, db: _InMemoryHostStateDB) -> None:
        self._db = db
        self._result_one: tuple[Any, ...] | None = None

    def __enter__(self) -> _InMemoryHostStateCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: str, params: dict[str, Any] | None = None) -> None:
        p = params or {}
        sql_norm = " ".join(query.split()).upper()
        self._result_one = None

        if sql_norm.startswith("INSERT INTO CTL.HOST_STATE"):
            host = str(p["host"])
            if host not in self._db.rows:
                ref_now = p.get("now") or self._db.now_fn()
                self._db.rows[host] = {
                    "host": host,
                    "robots_txt": None,
                    "robots_fetched_at": None,
                    "robots_expires_at": None,
                    "crawl_delay_s": 5.0,
                    "tdm_reserved": False,
                    "tdm_checked_at": None,
                    "tdm_expires_at": None,
                    "tdm_source": None,
                    "tdmrep_json": None,
                    "next_allowed_at": ref_now,
                    "last_claimed_at": None,
                    "consecutive_failures": 0,
                    "breaker_open_until": None,
                    "updated_at": ref_now,
                }
            return

        host = str(p["host"])
        row = self._db.rows.get(host)

        if "SELECT NEXT_ALLOWED_AT, BREAKER_OPEN_UNTIL, CRAWL_DELAY_S" in sql_norm:
            if row is not None:
                ref_now = p.get("now") or self._db.now_fn()
                self._result_one = (
                    row["next_allowed_at"],
                    row["breaker_open_until"],
                    row["crawl_delay_s"],
                    ref_now,
                )
            return

        if sql_norm.startswith("SELECT "):
            if row is not None:
                self._result_one = self._db.row_tuple(row)
            return

        if row is None:
            return

        if "SET ROBOTS_TXT =" in sql_norm:
            row["robots_txt"] = p["robots_txt"]
            row["robots_fetched_at"] = p["fetched_at"]
            row["robots_expires_at"] = p["expires_at"]
            row["crawl_delay_s"] = p["crawl_delay_s"]
            row["updated_at"] = p["fetched_at"]
            self._result_one = self._db.row_tuple(row)
            return

        if "SET TDM_RESERVED = CTL.HOST_STATE.TDM_RESERVED OR" in sql_norm:
            incoming_reserved = bool(p["tdm_reserved"])
            incoming_source = p["tdm_source"]
            was_reserved = bool(row["tdm_reserved"])
            row["tdm_reserved"] = was_reserved or incoming_reserved
            row["tdm_checked_at"] = p["checked_at"]
            row["tdm_expires_at"] = p["expires_at"]
            if was_reserved and not incoming_reserved:
                row["tdm_source"] = row["tdm_source"] or "header"
            elif row["tdm_source"] == "header" and incoming_source == "none":
                row["tdm_source"] = "header"
            else:
                row["tdm_source"] = incoming_source
            if p["tdmrep_json"] is not None:
                row["tdmrep_json"] = p["tdmrep_json"]
            row["updated_at"] = p["checked_at"]
            self._result_one = self._db.row_tuple(row)
            return

        if "SET TDM_RESERVED = TRUE" in sql_norm:
            row["tdm_reserved"] = True
            row["tdm_checked_at"] = p["checked_at"]
            row["tdm_source"] = p["source"]
            row["updated_at"] = p["checked_at"]
            return

        if "SET NEXT_ALLOWED_AT =" in sql_norm and "RETURNING HOST, NEXT_ALLOWED_AT" in sql_norm:
            ref_now = p.get("now") or self._db.now_fn()
            breaker_until = row["breaker_open_until"]
            breaker_ok = breaker_until is None or breaker_until <= ref_now
            if row["next_allowed_at"] <= ref_now and breaker_ok:
                delay = max(float(row["crawl_delay_s"]), MIN_CRAWL_DELAY_SECONDS)
                row["next_allowed_at"] = ref_now + timedelta(seconds=delay)
                row["last_claimed_at"] = ref_now
                row["updated_at"] = ref_now
                self._result_one = (row["host"], row["next_allowed_at"], row["crawl_delay_s"])
            return

        if "SET CONSECUTIVE_FAILURES = 0" in sql_norm:
            ref_now = p["now"]
            row["consecutive_failures"] = 0
            if row["breaker_open_until"] is not None and row["breaker_open_until"] <= ref_now:
                row["breaker_open_until"] = None
            row["updated_at"] = ref_now
            self._result_one = self._db.row_tuple(row)
            return

        if "SET CONSECUTIVE_FAILURES = CONSECUTIVE_FAILURES + 1" in sql_norm:
            row["consecutive_failures"] += 1
            if row["consecutive_failures"] >= int(p["threshold"]):
                candidate = p["breaker_until"]
                existing = row["breaker_open_until"]
                row["breaker_open_until"] = (
                    max(existing, candidate) if existing is not None else candidate
                )
            retry_after_at = p["retry_after_at"]
            if retry_after_at is not None:
                row["next_allowed_at"] = max(row["next_allowed_at"], retry_after_at)
            row["updated_at"] = p["now"]
            self._result_one = self._db.row_tuple(row)
            return

        raise AssertionError(f"Unexpected SQL in fake host_state DB: {query}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._result_one


def _mock_http(
    routes: dict[str, tuple[int, str, dict[str, str]] | Exception],
    calls: list[tuple[str, str | None]] | None = None,
) -> httpx.Client:
    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if calls is not None:
            calls.append((url, request.headers.get("user-agent")))
        outcome = routes.get(url)
        if isinstance(outcome, Exception):
            raise outcome
        if outcome is None:
            return httpx.Response(404, text="Not Found", request=request)
        status, body, headers = outcome
        return httpx.Response(status, text=body, headers=headers, request=request)

    return httpx.Client(transport=httpx.MockTransport(_handler))


# ---------------------------------------------------------------------------
# Host normalization
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("WWW.BBC.CO.UK", "www.bbc.co.uk"),
        ("www.lemonde.fr.", "www.lemonde.fr"),
        ("  Example.COM.. ", "example.com"),
    ],
)
def test_normalize_host_valid(raw: str, expected: str) -> None:
    assert normalize_host(raw) == expected


@pytest.mark.parametrize("bad", ["", "   ", ".", "https://a.com", "a.com/path", "a b.com"])
def test_normalize_host_invalid(bad: str) -> None:
    with pytest.raises(InvalidUrlError):
        normalize_host(bad)


def test_host_from_url_and_resolve_host_and_path() -> None:
    assert host_from_url("HTTPS://WWW.BBC.CO.UK./news/1") == "www.bbc.co.uk"
    assert resolve_host_and_path("Example.COM.") == ("example.com", "https", "/")
    assert resolve_host_and_path("http://Example.COM/news/story?a=1") == (
        "example.com",
        "http",
        "/news/story",
    )


# ---------------------------------------------------------------------------
# robots.txt parsing, crawl delay, 24h caching, 404/410, 5xx/network error
# ---------------------------------------------------------------------------


def test_robots_allow_disallow_and_crawl_delay_for_user_agent() -> None:
    robots_txt = """
    User-agent: *
    Disallow: /admin/
    Crawl-delay: 2

    User-agent: NewsSearchEngineBot
    Disallow: /private/
    Allow: /private/public-note
    Crawl-delay: 12.5
    """
    parser = parse_robots_txt(robots_txt)
    assert parser.can_fetch("https://example.com/news/1", DEFAULT_USER_AGENT) is True
    assert parser.can_fetch("https://example.com/private/secret", DEFAULT_USER_AGENT) is False
    assert parser.can_fetch("https://example.com/private/public-note", DEFAULT_USER_AGENT) is True
    assert extract_effective_crawl_delay(parser, user_agent=DEFAULT_USER_AGENT) == 12.5

    low_delay_parser = parse_robots_txt("User-agent: *\nCrawl-delay: 1\n")
    assert extract_effective_crawl_delay(low_delay_parser) == MIN_CRAWL_DELAY_SECONDS

    zero_delay_parser = parse_robots_txt("User-agent: *\nCrawl-delay: 0\n")
    assert extract_effective_crawl_delay(zero_delay_parser) == MIN_CRAWL_DELAY_SECONDS

    no_delay_parser = parse_robots_txt("User-agent: *\nAllow: /\n")
    assert extract_effective_crawl_delay(no_delay_parser) == MIN_CRAWL_DELAY_SECONDS


def test_robots_fetched_at_most_once_per_24h_and_uses_default_user_agent() -> None:
    db = _InMemoryHostStateDB()
    calls: list[tuple[str, str | None]] = []
    robots_body = "User-agent: *\nDisallow: /blocked/\nCrawl-delay: 8\n"
    client = _mock_http(
        {"https://news.example.com/robots.txt": (200, robots_body, {})},
        calls=calls,
    )

    with client:
        res1 = check_robots(
            db,  # type: ignore[arg-type]
            "https://news.example.com/articles/1",
            http_client=client,
            now=T0,
        )
        assert res1.allowed is True
        assert res1.from_cache is False
        assert res1.crawl_delay_s == 8.0
        assert len(calls) == 1
        assert calls[0][1] == DEFAULT_USER_AGENT

        # 23h59m later: still cached, no HTTP call, disallowed path respected
        res2 = check_robots(
            db,  # type: ignore[arg-type]
            "https://news.example.com/blocked/secret",
            http_client=client,
            now=T0 + ROBOTS_CACHE_TTL - timedelta(minutes=1),
        )
        assert res2.allowed is False
        assert res2.from_cache is True
        assert res2.crawl_delay_s == 8.0
        assert len(calls) == 1

        # At exactly 24h: cache expired -> re-fetches once
        res3 = check_robots(
            db,  # type: ignore[arg-type]
            "https://news.example.com/articles/2",
            http_client=client,
            now=T0 + ROBOTS_CACHE_TTL,
        )
        assert res3.allowed is True
        assert res3.from_cache is False
        assert len(calls) == 2


@pytest.mark.parametrize("status_code", [404, 410])
def test_robots_404_and_410_allow_all_with_default_5s_cached_24h(status_code: int) -> None:
    db = _InMemoryHostStateDB()
    calls: list[tuple[str, str | None]] = []
    client = _mock_http(
        {"https://open.example.com/robots.txt": (status_code, "", {})},
        calls=calls,
    )

    with client:
        assert (
            can_fetch(
                db,  # type: ignore[arg-type]
                "https://open.example.com/any/path",
                http_client=client,
                now=T0,
            )
            is True
        )
        assert (
            can_fetch(
                db,  # type: ignore[arg-type]
                "https://open.example.com/other/path",
                http_client=client,
                now=T0 + timedelta(hours=12),
            )
            is True
        )
    assert len(calls) == 1
    assert db.rows["open.example.com"]["crawl_delay_s"] == MIN_CRAWL_DELAY_SECONDS


def test_robots_5xx_and_network_error_conservative_short_cache() -> None:
    db = _InMemoryHostStateDB()
    calls: list[tuple[str, str | None]] = []
    client = _mock_http(
        {
            "https://err500.example.com/robots.txt": (503, "unavailable", {}),
            "https://down.example.com/robots.txt": httpx.ConnectError("connection refused"),
        },
        calls=calls,
    )

    with client:
        res_503 = check_robots(
            db,  # type: ignore[arg-type]
            "https://err500.example.com/news/1",
            http_client=client,
            now=T0,
        )
        assert res_503.allowed is False
        assert res_503.error is not None

        # Within short cooldown: does not re-hit HTTP, remains conservative False
        res_503_cached = check_robots(
            db,  # type: ignore[arg-type]
            "https://err500.example.com/news/2",
            http_client=client,
            now=T0 + timedelta(minutes=1),
        )
        assert res_503_cached.allowed is False
        assert res_503_cached.from_cache is True
        assert len([c for c in calls if "err500" in c[0]]) == 1

        # After short cooldown expires: retries
        check_robots(
            db,  # type: ignore[arg-type]
            "https://err500.example.com/news/3",
            http_client=client,
            now=T0 + ROBOTS_ERROR_RETRY_TTL,
        )
        assert len([c for c in calls if "err500" in c[0]]) == 2

        res_net = check_robots(
            db,  # type: ignore[arg-type]
            "https://down.example.com/news/1",
            http_client=client,
            now=T0,
        )
        assert res_net.allowed is False
        assert res_net.error is not None


# ---------------------------------------------------------------------------
# TDM Reservation (D4): /.well-known/tdmrep.json & tdm-reservation header
# ---------------------------------------------------------------------------


def test_tdmrep_json_parsing_and_matching() -> None:
    array_payload = json.dumps(
        [
            {"location": "/", "tdm-reservation": 1, "tdm-policy": "https://example.com/tdm"},
            {"location": "/open-access/*", "tdm-reservation": 0},
        ]
    )
    rules = parse_tdmrep_json(array_payload)
    assert len(rules) == 2
    assert evaluate_tdmrep_json(array_payload, "/news/article-1") is True
    assert evaluate_tdmrep_json(array_payload, "/open-access/free-story") is False

    # Subpath-only opt-out
    subpath_payload = json.dumps([{"location": "/premium/*.html$", "tdm-reservation": "1"}])
    assert evaluate_tdmrep_json(subpath_payload, "/premium/story.html") is True
    assert evaluate_tdmrep_json(subpath_payload, "/premium/story.html/extra") is False
    assert evaluate_tdmrep_json(subpath_payload, "/free/story.html") is False

    # Simple object form
    simple_reserved = json.dumps({"tdm-reservation": 1})
    assert evaluate_tdmrep_json(simple_reserved, "/anything") is True
    simple_unreserved = json.dumps({"location": "/", "tdm-reservation": 0})
    assert evaluate_tdmrep_json(simple_unreserved, "/anything") is False

    # Invalid JSON / unexpected payloads never crash
    assert evaluate_tdmrep_json("{not valid json", "/") is False
    assert evaluate_tdmrep_json("123", "/") is False
    assert evaluate_tdmrep_json("", "/") is False


def test_tdm_well_known_marks_host_and_caches_24h() -> None:
    db = _InMemoryHostStateDB()
    calls: list[tuple[str, str | None]] = []
    client = _mock_http(
        {
            "https://optedout.example.com/.well-known/tdmrep.json": (
                200,
                json.dumps([{"location": "/", "tdm-reservation": 1}]),
                {},
            ),
            "https://subpath.example.com/.well-known/tdmrep.json": (
                200,
                json.dumps([{"location": "/paid/*", "tdm-reservation": 1}]),
                {},
            ),
            "https://open.example.com/.well-known/tdmrep.json": (404, "", {}),
        },
        calls=calls,
    )

    with client:
        assert (
            can_fetch_body(
                db,  # type: ignore[arg-type]
                "https://optedout.example.com/news/1",
                http_client=client,
                now=T0,
            )
            is False
        )
        assert db.rows["optedout.example.com"]["tdm_reserved"] is True
        assert db.rows["optedout.example.com"]["tdm_source"] == "well_known"

        # Repeated check uses DB state without extra HTTP request
        assert (
            is_tdm_reserved(
                db,  # type: ignore[arg-type]
                "https://optedout.example.com/news/2",
                http_client=client,
                now=T0 + timedelta(hours=5),
            )
            is True
        )
        assert len([c for c in calls if "optedout" in c[0]]) == 1

        # Subpath rule blocks matching path and allows non-matching path
        assert (
            can_fetch_body(
                db,  # type: ignore[arg-type]
                "https://subpath.example.com/paid/story-1",
                http_client=client,
                now=T0,
            )
            is False
        )
        assert (
            can_fetch_body(
                db,  # type: ignore[arg-type]
                "https://subpath.example.com/news/story-1",
                http_client=client,
                now=T0,
            )
            is True
        )
        assert len([c for c in calls if "subpath" in c[0]]) == 1

        # 404 tdmrep.json is cached 24h as unreserved
        assert (
            can_fetch_body(
                db,  # type: ignore[arg-type]
                "https://open.example.com/news/1",
                http_client=client,
                now=T0,
            )
            is True
        )
        assert (
            can_fetch_body(
                db,  # type: ignore[arg-type]
                "https://open.example.com/news/2",
                http_client=client,
                now=T0 + TDM_CACHE_TTL - timedelta(minutes=1),
            )
            is True
        )
        assert len([c for c in calls if "open.example.com" in c[0]]) == 1


def test_tdm_header_detection_and_publisher_opt_out_persistence() -> None:
    assert has_tdm_reservation_header({"TDM-Reservation": "1"}) is True
    assert has_tdm_reservation_header({"tdm-reservation": " 1 "}) is True
    assert has_tdm_reservation_header([("Tdm-Reservation", "1")]) is True
    assert has_tdm_reservation_header(httpx.Headers([("TDM-RESERVATION", "1")])) is True
    assert has_tdm_reservation_header({"tdm-reservation": "0"}) is False
    assert has_tdm_reservation_header({"x-other": "1"}) is False

    db = _InMemoryHostStateDB()
    detected = record_response_headers(
        db,  # type: ignore[arg-type]
        "https://www.bbc.co.uk/news/123",
        {"TDM-Reservation": "1"},
        publisher_hosts=["www.bbc.co.uk", "www.bbc.com"],
        now=T0,
    )
    assert detected is True
    assert db.rows["www.bbc.co.uk"]["tdm_reserved"] is True
    assert db.rows["www.bbc.co.uk"]["tdm_source"] == "header"
    assert db.rows["www.bbc.com"]["tdm_reserved"] is True
    assert db.rows["www.bbc.com"]["tdm_source"] == "header"

    # A subsequent response without the header does NOT clear existing opt-out
    detected_again = record_response_headers(
        db,  # type: ignore[arg-type]
        "https://www.bbc.co.uk/news/456",
        {"Content-Type": "text/html"},
        now=T0 + timedelta(minutes=5),
    )
    assert detected_again is False
    assert (
        can_fetch_body(
            db,  # type: ignore[arg-type]
            "https://www.bbc.co.uk/news/456",
            now=T0 + timedelta(minutes=5),
        )
        is False
    )

    # Sibling host opt-out blocks body fetch when publisher_hosts is passed
    assert (
        can_fetch_body(
            db,  # type: ignore[arg-type]
            "https://alt.bbc.co.uk/news/1",
            publisher_hosts=["www.bbc.co.uk", "alt.bbc.co.uk"],
            now=T0 + timedelta(minutes=5),
        )
        is False
    )

    # Refreshing a 404 tdmrep.json must not wipe out a prior header opt-out
    res = check_tdm_reservation(
        db,  # type: ignore[arg-type]
        "www.bbc.co.uk",
        http_client=_mock_http({"https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {})}),
        now=T0 + TDM_CACHE_TTL,
        force_refresh=True,
    )
    assert res.reserved is True
    assert db.rows["www.bbc.co.uk"]["tdm_reserved"] is True


# ---------------------------------------------------------------------------
# Retry-After parsing (RFC 9110)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("header_val", "expected"),
    [
        ("0", T0),
        ("120", T0 + timedelta(seconds=120)),
        ("  45  ", T0 + timedelta(seconds=45)),
        ("Wed, 30 Nov 2026 12:05:00 GMT", datetime(2026, 11, 30, 12, 5, 0, tzinfo=UTC)),
        ("Monday, 30-Nov-26 12:10:00 GMT", datetime(2026, 11, 30, 12, 10, 0, tzinfo=UTC)),
        ("Mon Nov 30 12:15:00 2026", datetime(2026, 11, 30, 12, 15, 0, tzinfo=UTC)),
    ],
)
def test_parse_retry_after_valid(header_val: str, expected: datetime) -> None:
    assert parse_retry_after(header_val, now=T0) == expected


@pytest.mark.parametrize(
    "bad_val",
    [
        None,
        "",
        "   ",
        "-5",
        "12.5",
        "not-a-date",
        "Wed, 32 Oct 2026 07:28:00 GMT",
        "²",
    ],
)
def test_parse_retry_after_invalid(bad_val: str | None) -> None:
    assert parse_retry_after(bad_val, now=T0) is None


# ---------------------------------------------------------------------------
# Circuit breaker, Retry-After updates, and atomic slot claim
# ---------------------------------------------------------------------------


def test_circuit_breaker_opens_after_5_failures_and_resets_on_success() -> None:
    db = _InMemoryHostStateDB()
    host = "flaky.example.com"

    for i in range(1, 5):
        state = record_failure(db, host, status_code=500, now=T0 + timedelta(seconds=i))  # type: ignore[arg-type]
        assert state.consecutive_failures == i
        assert state.breaker_open_until is None

    # 5th consecutive failure opens the breaker for 1 hour
    t_open = T0 + timedelta(seconds=5)
    opened = record_failure(db, host, status_code=500, now=t_open)  # type: ignore[arg-type]
    assert opened.consecutive_failures == 5
    assert opened.breaker_open_until == t_open + BREAKER_OPEN_DURATION

    # Slot claim is denied with BREAKER_OPEN while open
    denied = claim_host_slot(db, host, now=t_open + timedelta(minutes=10))  # type: ignore[arg-type]
    assert denied.claimed is False
    assert denied.reason == SlotDenialReason.BREAKER_OPEN
    assert denied.wait_seconds == pytest.approx(3000.0)
    assert denied.delay_seconds == 900  # capped at 900s for SQS

    # After 1h, probe succeeds and record_success resets counter and clears expired breaker
    t_after = t_open + BREAKER_OPEN_DURATION
    claimed = claim_host_slot(db, host, now=t_after)  # type: ignore[arg-type]
    assert claimed.claimed is True

    reset = record_success(db, host, now=t_after + timedelta(seconds=1))  # type: ignore[arg-type]
    assert reset.consecutive_failures == 0
    assert reset.breaker_open_until is None


@pytest.mark.parametrize("status_code", [429, 503])
def test_429_and_503_with_retry_after_pushes_next_allowed_at(status_code: int) -> None:
    db = _InMemoryHostStateDB()
    host = "ratelimited.example.com"

    # Delta-seconds Retry-After
    s1 = record_failure(
        db,  # type: ignore[arg-type]
        host,
        status_code=status_code,
        retry_after="180",
        now=T0,
    )
    assert s1.consecutive_failures == 1
    assert s1.next_allowed_at == T0 + timedelta(seconds=180)

    # HTTP-date Retry-After pushes further
    http_date = "Mon, 30 Nov 2026 12:10:00 GMT"
    s2 = record_failure(
        db,  # type: ignore[arg-type]
        host,
        status_code=status_code,
        retry_after=http_date,
        now=T0 + timedelta(seconds=10),
    )
    assert s2.consecutive_failures == 2
    assert s2.next_allowed_at == datetime(2026, 11, 30, 12, 10, 0, tzinfo=UTC)

    # Shorter Retry-After never moves next_allowed_at backwards (GREATEST)
    s3 = record_failure(
        db,  # type: ignore[arg-type]
        host,
        status_code=status_code,
        retry_after="30",
        now=T0 + timedelta(seconds=20),
    )
    assert s3.next_allowed_at == datetime(2026, 11, 30, 12, 10, 0, tzinfo=UTC)


def test_slot_claim_spacing_uses_max_crawl_delay_and_5s() -> None:
    db = _InMemoryHostStateDB()
    client = _mock_http(
        {
            "https://slow.example.com/robots.txt": (
                200,
                "User-agent: *\nCrawl-delay: 12\n",
                {},
            )
        }
    )

    with client:
        assert (
            can_fetch(
                db,  # type: ignore[arg-type]
                "https://slow.example.com/a",
                http_client=client,
                now=T0,
            )
            is True
        )

    c1 = claim_host_slot(db, "https://slow.example.com/a", now=T0)  # type: ignore[arg-type]
    assert c1.claimed is True
    assert c1.crawl_delay_s == 12.0
    assert c1.next_allowed_at == T0 + timedelta(seconds=12)

    c2 = claim_host_slot(db, "slow.example.com", now=T0 + timedelta(seconds=5))  # type: ignore[arg-type]
    assert c2.claimed is False
    assert c2.reason == SlotDenialReason.SLOT_BUSY
    assert c2.wait_seconds == pytest.approx(7.0)
    assert c2.delay_seconds == 7

    c3 = claim_host_slot(db, "slow.example.com", now=T0 + timedelta(seconds=12))  # type: ignore[arg-type]
    assert c3.claimed is True
    assert c3.next_allowed_at == T0 + timedelta(seconds=24)


def test_compute_deferral_delay_seconds() -> None:
    assert compute_deferral_delay_seconds(-1.0) == 0
    assert compute_deferral_delay_seconds(0.0) == 0
    assert compute_deferral_delay_seconds(0.2) == 1
    assert compute_deferral_delay_seconds(4.9) == 5
    assert compute_deferral_delay_seconds(900.0) == 900
    assert compute_deferral_delay_seconds(3600.0) == 900
    assert compute_deferral_delay_seconds(float("inf")) == 900
    assert compute_deferral_delay_seconds(float("nan")) == 0


def test_politeness_client_evaluate_article_fetch_and_pre_resolve() -> None:
    db = _InMemoryHostStateDB()
    http_client = _mock_http(
        {
            "https://robots-no.example.com/robots.txt": (
                200,
                "User-agent: *\nDisallow: /secret/\n",
                {},
            ),
            "https://robots-no.example.com/.well-known/tdmrep.json": (404, "", {}),
            "https://tdm-no.example.com/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
            "https://tdm-no.example.com/.well-known/tdmrep.json": (
                200,
                json.dumps([{"location": "/", "tdm-reservation": 1}]),
                {},
            ),
            "https://ok.example.com/robots.txt": (200, "User-agent: *\nCrawl-delay: 7\n", {}),
            "https://ok.example.com/.well-known/tdmrep.json": (404, "", {}),
        }
    )

    with PolitenessClient(http_client=http_client) as politeness:
        d1 = politeness.evaluate_article_fetch(
            db,  # type: ignore[arg-type]
            "https://robots-no.example.com/secret/1",
            now=T0,
        )
        assert d1.allowed is False
        assert d1.reason == FilteredReason.ROBOTS_DISALLOWED

        d2 = politeness.evaluate_article_fetch(
            db,  # type: ignore[arg-type]
            "https://tdm-no.example.com/news/1",
            now=T0,
        )
        assert d2.allowed is False
        assert d2.reason == FilteredReason.TDM_OPT_OUT

        state = politeness.pre_resolve_host(db, "ok.example.com", now=T0)  # type: ignore[arg-type]
        assert state.crawl_delay_s == 7.0
        assert state.tdm_reserved is False

        d3 = politeness.evaluate_article_fetch(
            db,  # type: ignore[arg-type]
            "https://ok.example.com/news/1",
            now=T0,
        )
        assert d3.allowed is True
        assert d3.reason is None
        assert d3.crawl_delay_s == 7.0
