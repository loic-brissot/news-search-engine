"""Offline unit tests for publisher degradation logic, stats aggregation, and /v1/stats auth."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from typing import Any

import psycopg
import pytest
import pytest_socket
from fastapi.testclient import TestClient

import nse.api.app as api_app_module
from nse.admin.apikeys import ApiKeyRecord
from nse.api import (
    DISCOVERY_SLO_TARGET_SECONDS,
    MAX_MEDIAN_DROP_POINTS,
    MIN_EXTRACTION_SUCCESS_RATE,
    PIPELINE_SLO_TARGET_SECONDS,
    StatsResponse,
    collect_stats,
    compute_rate,
    create_app,
    evaluate_publisher_degraded,
)
from nse.config import Settings
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig


@pytest.fixture(autouse=True)
def _allow_asyncio_unix_self_pipe(pytestconfig: pytest.Config) -> Iterator[None]:
    """Allow AF_UNIX socketpair for asyncio's event loop while keeping IP sockets blocked."""
    if pytestconfig.getoption("--disable-socket"):
        pytest_socket.enable_socket()
        pytest_socket.disable_socket(allow_unix_socket=True)
    yield


def _active_key_record() -> ApiKeyRecord:
    now = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    return ApiKeyRecord(
        key_id="00000000-0000-0000-0000-000000000001",
        owner="unit-test-agent",
        key_prefix="nse_unit1234",
        created_at=now,
        revoked_at=None,
        last_used_at=now,
    )


class _StubStatsCursor:
    def __init__(
        self,
        *,
        fetchone_results: list[tuple[Any, ...] | None],
        fetchall_results: list[list[tuple[Any, ...]]],
    ) -> None:
        self._fetchone_results = list(fetchone_results)
        self._fetchall_results = list(fetchall_results)
        self.executed: list[tuple[str, Any]] = []
        self._last_query = ""

    def __enter__(self) -> _StubStatsCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        self._last_query = query
        self.executed.append((query, params))

    def fetchone(self) -> Any:
        return self._fetchone_results.pop(0) if self._fetchone_results else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._fetchall_results.pop(0) if self._fetchall_results else []


class _StubStatsConnection:
    def __init__(
        self,
        *,
        fetchone_results: list[tuple[Any, ...] | None] | None = None,
        fetchall_results: list[list[tuple[Any, ...]]] | None = None,
    ) -> None:
        self.cursor_obj = _StubStatsCursor(
            fetchone_results=fetchone_results or [],
            fetchall_results=fetchall_results or [],
        )

    @contextmanager
    def transaction(self) -> Iterator[None]:
        yield

    def cursor(self) -> _StubStatsCursor:
        return self.cursor_obj

    def __enter__(self) -> _StubStatsConnection:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


class _StubSQSClient:
    def __init__(
        self,
        attrs_by_queue: dict[str, dict[str, str]],
        *,
        fail_queues: set[str] | None = None,
    ) -> None:
        self._attrs_by_queue = attrs_by_queue
        self._fail_queues = fail_queues or set()

    def get_queue_url(self, *, QueueName: str) -> dict[str, str]:
        if QueueName in self._fail_queues:
            raise RuntimeError(f"Queue {QueueName} unreachable")
        return {"QueueUrl": f"https://sqs.local/{QueueName}"}

    def get_queue_attributes(self, *, QueueUrl: str, AttributeNames: list[str]) -> dict[str, Any]:
        del AttributeNames
        name = QueueUrl.rsplit("/", 1)[-1]
        return {"Attributes": self._attrs_by_queue.get(name, {})}


def test_evaluate_publisher_degraded_exact_boundaries() -> None:
    assert pytest.approx(0.60) == MIN_EXTRACTION_SUCCESS_RATE
    assert pytest.approx(0.20) == MAX_MEDIAN_DROP_POINTS

    # Zero pages fetched or None rate -> never degraded.
    assert evaluate_publisher_degraded(0.0, 0.90, pages_fetched_24h=0) == (False, [])
    assert evaluate_publisher_degraded(None, 0.90, pages_fetched_24h=10) == (False, [])

    # 60.0% is healthy; 59.9% is degraded.
    assert evaluate_publisher_degraded(0.60, None, pages_fetched_24h=100) == (False, [])
    assert evaluate_publisher_degraded(0.599, None, pages_fetched_24h=100) == (
        True,
        ["extraction_success_below_60pct"],
    )

    # 85% -> 65% (20.0pp drop) is healthy; 80% -> 60% (IEEE-754 edge) is also healthy.
    assert evaluate_publisher_degraded(0.65, 0.85, pages_fetched_24h=100) == (False, [])
    assert evaluate_publisher_degraded(0.60, 0.80, pages_fetched_24h=100) == (False, [])

    # 85% -> 64.9% (20.1pp drop) is degraded due to >20pp drop.
    assert evaluate_publisher_degraded(0.649, 0.85, pages_fetched_24h=100) == (
        True,
        ["extraction_success_drop_over_20pp"],
    )

    # Both thresholds breached simultaneously.
    assert evaluate_publisher_degraded(0.59, 0.85, pages_fetched_24h=100) == (
        True,
        ["extraction_success_below_60pct", "extraction_success_drop_over_20pp"],
    )


def test_compute_rate_zero_denominator_safety() -> None:
    assert compute_rate(5, 0) is None
    assert compute_rate(0, 0) is None
    assert compute_rate(5, -1) is None
    assert compute_rate(3, 4) == pytest.approx(0.75)


def test_collect_stats_aggregates_7d_median_rates_and_handles_sqs_errors() -> None:
    ref_now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    ref_day = date(2026, 11, 30)

    # Query execution order in collect_stats:
    # fetchone: 1) freshness, 2) feeds
    # fetchall: 1) volumes, 2) reasons, 3) lake, 4) reconciliation,
    #           5) publishers today, 6) publishers prior 7d
    conn = _StubStatsConnection(
        fetchone_results=[
            (42, 120.0, 480.0, 15.5, 95.0),  # freshness
            (10, 8, 2, 1),  # feeds: total=10, enabled=8, disabled=2, stale=1
        ],
        fetchall_results=[
            [("live", "en", 30), ("live", "fr", 12), ("backfill", "de", 8)],  # volumes
            [("filtered", "body_too_short", 4), ("invalid", "empty_extraction", 1)],  # reasons
            [
                (
                    "articles",
                    ref_now,
                    ref_now,
                    0.5,
                    12,
                    3,
                    {"2026-11-29": 3},
                    date(2026, 11, 29),
                    ref_now,
                    "dumps/ctl.sql.gz",
                    ref_now,
                )
            ],  # lake
            [
                (
                    ref_now,
                    "T2",
                    100,
                    95,
                    5,
                    0,
                    5.0,
                    False,
                    0,
                )
            ],  # reconciliation
            [
                # (source_id, languages, pages_fetched, bodies_stored, body_too_short,
                #  empty_extractions, lang_disagreement, lang_checks, articles_staged,
                #  summary_rss, summary_meta, summary_none,
                #  date_jsonld, date_html_meta, date_feed, date_warc_date, date_first_seen)
                ("bbc-news", ["en"], 100, 90, 5, 1, 2, 100, 100, 80, 15, 5, 60, 10, 25, 0, 5),
                ("degraded-pub", ["fr"], 100, 50, 30, 10, 15, 50, 50, 10, 20, 20, 5, 5, 30, 0, 10),
                ("zero-pub", ["de"], 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
            ],
            [
                # prior 7 days: bbc-news median of [0.80, 0.90, 0.95] = 0.90
                ("bbc-news", date(2026, 11, 27), 100, 80),
                ("bbc-news", date(2026, 11, 28), 100, 90),
                ("bbc-news", date(2026, 11, 29), 100, 95),
                # degraded-pub median of [0.80, 0.85, 0.90] = 0.85 -> today 0.50 breaches both!
                ("degraded-pub", date(2026, 11, 27), 100, 80),
                ("degraded-pub", date(2026, 11, 28), 100, 85),
                ("degraded-pub", date(2026, 11, 29), 100, 90),
            ],
        ],
    )

    sqs = _StubSQSClient(
        attrs_by_queue={
            "nse-process": {
                "ApproximateNumberOfMessages": "3",
                "ApproximateNumberOfMessagesNotVisible": "1",
                "ApproximateNumberOfMessagesDelayed": "0",
            }
        },
        fail_queues={"nse-index-backfill-dlq"},
    )

    stats = collect_stats(
        conn,  # type: ignore[arg-type]
        sqs_client=sqs,
        settings=Settings(),
        now=ref_now,
    )
    assert isinstance(stats, StatsResponse)
    assert stats.generated_at == ref_now
    assert stats.freshness.sample_size == 42
    assert stats.freshness.slo_target_seconds == DISCOVERY_SLO_TARGET_SECONDS
    assert stats.freshness.pipeline_target_seconds == PIPELINE_SLO_TARGET_SECONDS
    assert stats.volumes.total_articles == 50
    assert stats.volumes.by_path == {"live": 42, "backfill": 8}
    assert stats.volumes.by_lang == {"en": 30, "fr": 12, "de": 8}
    assert stats.feeds.stale_ratio == pytest.approx(1 / 8)
    assert stats.lake.articles_watermark_lag_hours == pytest.approx(0.5)
    assert stats.reconciliation.recon_divergence is False
    assert stats.reconciliation.hours[0].in_flight_count == 5

    by_queue = {q.name: q for q in stats.queues}
    assert len(by_queue) == 8
    assert by_queue["nse-process"].total == 4
    assert by_queue["nse-index-backfill-dlq"].error is not None
    assert by_queue["nse-index-backfill-dlq"].total == 0

    by_pub = {p.source_id: p for p in stats.publishers}
    assert by_pub["bbc-news"].extraction_success_rate == pytest.approx(0.90)
    assert by_pub["bbc-news"].extraction_success_7d_median == pytest.approx(0.90)
    assert by_pub["bbc-news"].lang_disagreement_rate == pytest.approx(0.02)
    assert by_pub["bbc-news"].summary_coverage.rss_rate == pytest.approx(0.80)
    assert by_pub["bbc-news"].date_source_mix.jsonld_rate == pytest.approx(0.60)
    assert by_pub["bbc-news"].degraded is False

    assert by_pub["degraded-pub"].extraction_success_rate == pytest.approx(0.50)
    assert by_pub["degraded-pub"].extraction_success_7d_median == pytest.approx(0.85)
    assert by_pub["degraded-pub"].body_too_short_rate == pytest.approx(0.30)
    assert by_pub["degraded-pub"].lang_disagreement_rate == pytest.approx(0.30)
    assert by_pub["degraded-pub"].degraded is True
    assert by_pub["degraded-pub"].degraded_reasons == [
        "extraction_success_below_60pct",
        "extraction_success_drop_over_20pp",
    ]

    assert by_pub["zero-pub"].extraction_success_rate is None
    assert by_pub["zero-pub"].degraded is False
    assert ref_day == ref_now.date()


def test_v1_stats_requires_bearer_api_key_and_returns_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seeds = SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english", unaccent=True)},
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["www.bbc.co.uk"],
            )
        ],
    )
    sqs = _StubSQSClient(attrs_by_queue={})
    app = create_app(Settings(), seed_config=seeds, sqs_client=sqs)
    client = TestClient(app)

    # 1. Missing / malformed Authorization -> 401 without touching Postgres.
    resp_missing = client.get("/v1/stats")
    assert resp_missing.status_code == 401
    assert resp_missing.headers.get("www-authenticate") == "Bearer"

    for bad_header in ("Basic dXNlcjpwYXNz", "Bearer", "Bearer   ", "Bearer bad token"):
        resp_bad = client.get("/v1/stats", headers={"Authorization": bad_header})
        assert resp_bad.status_code == 401

    # 2. Unknown / revoked token -> 401.
    monkeypatch.setattr(psycopg, "connect", lambda _url: _StubStatsConnection())
    monkeypatch.setattr(api_app_module, "verify_api_key", lambda _conn, _token: None)
    resp_revoked = client.get("/v1/stats", headers={"Authorization": "Bearer nse_invalid_key"})
    assert resp_revoked.status_code == 401

    # 3. Valid token -> 200 with full StatsResponse payload.
    empty_stats_conn = _StubStatsConnection(
        fetchone_results=[
            (0, None, None, None, None),
            (0, 0, 0, 0),
        ],
        fetchall_results=[[], [], [], [], [], []],
    )
    monkeypatch.setattr(psycopg, "connect", lambda _url: empty_stats_conn)
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )
    resp_ok = client.get("/v1/stats", headers={"Authorization": "Bearer nse_valid_test_token"})
    assert resp_ok.status_code == 200
    parsed = StatsResponse.model_validate(resp_ok.json())
    assert parsed.volumes.total_articles == 0
    assert len(parsed.queues) == 8

    # 4. Custom freshness_window_hours=1 is accepted, out-of-range -> 422.
    empty_stats_conn_1h = _StubStatsConnection(
        fetchone_results=[
            (0, None, None, None, None),
            (0, 0, 0, 0),
        ],
        fetchall_results=[[], [], [], [], [], []],
    )
    monkeypatch.setattr(psycopg, "connect", lambda _url: empty_stats_conn_1h)
    resp_1h = client.get(
        "/v1/stats?freshness_window_hours=1",
        headers={"Authorization": "Bearer nse_valid_test_token"},
    )
    assert resp_1h.status_code == 200
    resp_invalid_win = client.get(
        "/v1/stats?freshness_window_hours=0",
        headers={"Authorization": "Bearer nse_valid_test_token"},
    )
    assert resp_invalid_win.status_code == 422
