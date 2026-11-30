"""Integration tests for ctl.host_state, atomic slot claims, breaker, robots, and TDM."""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import psycopg
import pytest

from nse.db.migrate import apply_migrations
from nse.politeness import (
    MIN_CRAWL_DELAY_SECONDS,
    PolitenessClient,
    SlotClaimResult,
    SlotDenialReason,
    can_fetch_body,
    check_robots,
    claim_host_slot,
    load_host_state,
    record_failure,
    record_response_headers,
    record_success,
)


def _mock_http(
    routes: dict[str, tuple[int, str, dict[str, str]]], calls: list[str]
) -> httpx.Client:
    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        calls.append(url)
        outcome = routes.get(url)
        if outcome is None:
            return httpx.Response(404, text="Not Found", request=request)
        status, body, headers = outcome
        return httpx.Response(status, text=body, headers=headers, request=request)

    return httpx.Client(transport=httpx.MockTransport(_handler))


def test_migration_0007_host_state_schema_and_indexes(
    pg_conn: psycopg.Connection[Any],
) -> None:
    assert apply_migrations(pg_conn) == []

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, name
            FROM ctl.schema_migrations
            WHERE version = '0007';
            """
        )
        assert cur.fetchone() == ("0007", "host_state")

        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'ctl' AND table_name = 'host_state';
            """
        )
        assert cur.fetchone() == ("host_state",)

        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ctl'
              AND tablename = 'host_state'
              AND indexname IN (
                  'idx_host_state_next_allowed_at',
                  'idx_host_state_breaker_open_until',
                  'idx_host_state_tdm_reserved'
              )
            ORDER BY indexname;
            """
        )
        assert [row[0] for row in cur.fetchall()] == [
            "idx_host_state_breaker_open_until",
            "idx_host_state_next_allowed_at",
            "idx_host_state_tdm_reserved",
        ]


def test_atomic_host_slot_claim_allows_busy_and_resumes(
    pg_conn: psycopg.Connection[Any],
) -> None:
    host = "www.lemonde.fr"

    first = claim_host_slot(pg_conn, host)
    assert first.claimed is True
    assert first.reason is None
    assert first.crawl_delay_s == MIN_CRAWL_DELAY_SECONDS
    assert first.next_allowed_at is not None

    busy = claim_host_slot(pg_conn, host)
    assert busy.claimed is False
    assert busy.reason == SlotDenialReason.SLOT_BUSY
    assert 0.0 < busy.wait_seconds <= 5.0
    assert 1 <= busy.delay_seconds <= 5

    # Simulate elapsed cooldown by moving next_allowed_at into the past.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.host_state
            SET next_allowed_at = now() - interval '1 second'
            WHERE host = %s;
            """,
            (host,),
        )

    resumed = claim_host_slot(pg_conn, host)
    assert resumed.claimed is True
    assert resumed.reason is None


@pytest.mark.parametrize("pre_seed_row", [False, True])
def test_concurrent_host_slot_claims_never_both_succeed(
    db_url: str,
    pre_seed_row: bool,
) -> None:
    host = "www.bbc.co.uk"
    if pre_seed_row:
        with (
            psycopg.connect(db_url) as seed_conn,
            seed_conn.transaction(),
            seed_conn.cursor() as cur,
        ):
            cur.execute(
                """
                INSERT INTO ctl.host_state (host, next_allowed_at)
                VALUES (%s, now() - interval '10 seconds');
                """,
                (host,),
            )

    barrier = threading.Barrier(2)

    def _worker() -> SlotClaimResult:
        with psycopg.connect(db_url) as conn:
            barrier.wait(timeout=10.0)
            return claim_host_slot(conn, host)

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_a = pool.submit(_worker)
        fut_b = pool.submit(_worker)
        results = [fut_a.result(timeout=15.0), fut_b.result(timeout=15.0)]

    winners = [r for r in results if r.claimed]
    losers = [r for r in results if not r.claimed]

    assert len(winners) == 1
    assert len(losers) == 1
    assert losers[0].reason == SlotDenialReason.SLOT_BUSY
    assert losers[0].wait_seconds > 0.0
    assert losers[0].delay_seconds >= 1


def test_slot_claim_spacing_uses_max_crawl_delay_and_5s(
    pg_conn: psycopg.Connection[Any],
) -> None:
    calls: list[str] = []
    http_client = _mock_http(
        {
            "https://slow.example.org/robots.txt": (200, "User-agent: *\nCrawl-delay: 15\n", {}),
            "https://fast.example.org/robots.txt": (200, "User-agent: *\nCrawl-delay: 1\n", {}),
        },
        calls,
    )

    with http_client:
        check_robots(pg_conn, "https://slow.example.org/news/1", http_client=http_client)
        check_robots(pg_conn, "https://fast.example.org/news/1", http_client=http_client)

    slow_claim = claim_host_slot(pg_conn, "slow.example.org")
    assert slow_claim.claimed is True
    assert slow_claim.crawl_delay_s == 15.0
    slow_state = load_host_state(pg_conn, "slow.example.org")
    assert slow_state is not None
    assert slow_state.last_claimed_at is not None
    assert (
        slow_state.next_allowed_at - slow_state.last_claimed_at
    ).total_seconds() == pytest.approx(15.0, abs=0.01)

    fast_claim = claim_host_slot(pg_conn, "fast.example.org")
    assert fast_claim.claimed is True
    assert fast_claim.crawl_delay_s == 5.0
    fast_state = load_host_state(pg_conn, "fast.example.org")
    assert fast_state is not None
    assert fast_state.last_claimed_at is not None
    assert (
        fast_state.next_allowed_at - fast_state.last_claimed_at
    ).total_seconds() == pytest.approx(5.0, abs=0.01)


def test_circuit_breaker_opens_for_1h_and_blocks_slot_claims(
    pg_conn: psycopg.Connection[Any],
) -> None:
    host = "broken.example.net"
    t0 = datetime(2026, 11, 30, 14, 0, 0, tzinfo=UTC)

    for i in range(4):
        state = record_failure(pg_conn, host, status_code=500, now=t0 + timedelta(seconds=i))
        assert state.consecutive_failures == i + 1
        assert state.breaker_open_until is None

    # 5th failure opens the breaker for 1h
    t_open = t0 + timedelta(seconds=4)
    opened = record_failure(pg_conn, host, status_code=502, now=t_open)
    assert opened.consecutive_failures == 5
    assert opened.breaker_open_until == t_open + timedelta(hours=1)

    denied = claim_host_slot(pg_conn, host, now=t_open + timedelta(minutes=5))
    assert denied.claimed is False
    assert denied.reason == SlotDenialReason.BREAKER_OPEN
    assert denied.wait_seconds == pytest.approx(3300.0)
    assert denied.delay_seconds == 900

    # After 1h, claim succeeds and record_success clears expired breaker
    t_expired = t_open + timedelta(hours=1)
    claimed = claim_host_slot(pg_conn, host, now=t_expired)
    assert claimed.claimed is True

    reset = record_success(pg_conn, host, now=t_expired + timedelta(seconds=1))
    assert reset.consecutive_failures == 0
    assert reset.breaker_open_until is None


def test_429_and_503_with_retry_after_push_next_allowed_at(
    pg_conn: psycopg.Connection[Any],
) -> None:
    host = "throttled.example.com"
    t0 = datetime(2026, 11, 30, 15, 0, 0, tzinfo=UTC)

    s1 = record_failure(pg_conn, host, status_code=429, retry_after="120", now=t0)
    assert s1.consecutive_failures == 1
    assert s1.next_allowed_at == t0 + timedelta(seconds=120)

    denied = claim_host_slot(pg_conn, host, now=t0 + timedelta(seconds=30))
    assert denied.claimed is False
    assert denied.reason == SlotDenialReason.SLOT_BUSY
    assert denied.wait_seconds == pytest.approx(90.0)
    assert denied.delay_seconds == 90

    s2 = record_failure(
        pg_conn,
        host,
        status_code=503,
        retry_after="Mon, 30 Nov 2026 15:10:00 GMT",
        now=t0 + timedelta(seconds=40),
    )
    assert s2.consecutive_failures == 2
    assert s2.next_allowed_at == datetime(2026, 11, 30, 15, 10, 0, tzinfo=UTC)


def test_robots_24h_db_cache_and_tdm_persistence(
    pg_conn: psycopg.Connection[Any],
) -> None:
    calls: list[str] = []
    http_client = _mock_http(
        {
            "https://publisher.example.eu/robots.txt": (
                200,
                "User-agent: *\nDisallow: /paywall/\nCrawl-delay: 9\n",
                {},
            ),
            "https://publisher.example.eu/.well-known/tdmrep.json": (
                200,
                json.dumps([{"location": "/", "tdm-reservation": 1}]),
                {},
            ),
            "https://header-optout.example.eu/robots.txt": (404, "", {}),
            "https://header-optout.example.eu/.well-known/tdmrep.json": (404, "", {}),
        },
        calls,
    )

    with PolitenessClient(http_client=http_client) as client:
        r1 = client.check_robots(pg_conn, "https://publisher.example.eu/news/1")
        assert r1.allowed is True
        assert r1.from_cache is False
        assert r1.crawl_delay_s == 9.0

        # Second check hits Postgres 24h cache without issuing another HTTP request
        r2 = client.check_robots(pg_conn, "https://publisher.example.eu/paywall/secret")
        assert r2.allowed is False
        assert r2.from_cache is True
        assert calls.count("https://publisher.example.eu/robots.txt") == 1

        # Well-known TDM opt-out persists in ctl.host_state
        assert client.can_fetch_body(pg_conn, "https://publisher.example.eu/news/1") is False
        pub_state = load_host_state(pg_conn, "publisher.example.eu")
        assert pub_state is not None
        assert pub_state.tdm_reserved is True
        assert pub_state.tdm_source == "well_known"

        # Header-based TDM opt-out persists in ctl.host_state
        assert client.can_fetch_body(pg_conn, "https://header-optout.example.eu/news/1") is True
        recorded = record_response_headers(
            pg_conn,
            "https://header-optout.example.eu/news/1",
            {"TDM-Reservation": "1"},
        )
        assert recorded is True
        assert can_fetch_body(pg_conn, "https://header-optout.example.eu/news/2") is False
        hdr_state = load_host_state(pg_conn, "header-optout.example.eu")
        assert hdr_state is not None
        assert hdr_state.tdm_reserved is True
        assert hdr_state.tdm_source == "header"
