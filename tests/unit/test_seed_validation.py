from __future__ import annotations

import threading
from pathlib import Path

import httpx
import pytest

from nse.config import DEFAULT_USER_AGENT
from nse.seed_validation import (
    MIN_HOST_SPACING_SECONDS,
    PerHostRateLimiter,
    check_seed_invariants,
    validate_seeds,
)
from nse.seeds import (
    LanguageAnalyzerConfig,
    PublisherConfig,
    SeedConfig,
    load_seed_config,
)

VALID_RSS_BYTES = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Example News</title>
    <link>https://www.example.com/</link>
    <description>Latest headlines</description>
    <item>
      <title>Breaking story</title>
      <link>https://www.example.com/news/story-1</link>
      <guid>story-1</guid>
      <pubDate>Sun, 29 Nov 2026 12:00:00 GMT</pubDate>
      <description>Summary text.</description>
    </item>
  </channel>
</rss>
"""

EMPTY_RSS_BYTES = b"""<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0">
  <channel>
    <title>Empty Feed</title>
    <link>https://www.example.com/</link>
  </channel>
</rss>
"""


def _make_seed(publishers: list[PublisherConfig]) -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english", unaccent=True),
            "fr": LanguageAnalyzerConfig(base="french", unaccent=True),
            "de": LanguageAnalyzerConfig(base="german", unaccent=True),
        },
        publishers=publishers,
    )


def test_check_seed_invariants_passes_on_real_seed() -> None:
    summary = check_seed_invariants(load_seed_config())

    assert summary.valid is True
    assert summary.invariant_errors == []
    assert summary.total_publishers >= 55
    assert summary.total_feeds >= 140
    assert summary.publishers_by_lang["fr"] > summary.publishers_by_lang["en"]
    assert summary.publishers_by_lang["fr"] > summary.publishers_by_lang["de"]
    assert all(summary.publishers_by_lang[lang] >= 12 for lang in ("en", "fr", "de"))
    assert summary.duplicate_feed_urls == []


def test_check_seed_invariants_detects_violations() -> None:
    tiny_seed = _make_seed(
        [
            PublisherConfig(
                id="pub-en",
                name="Pub EN",
                lang="en",
                tier=1,
                feeds=["https://feeds.example.com/shared.xml"],
                article_hosts=["www.example.com"],
            ),
            PublisherConfig(
                id="pub-fr",
                name="Pub FR",
                lang="fr",
                tier=1,
                feeds=["https://feeds.example.com/shared.xml"],
                article_hosts=["www.example.fr"],
            ),
        ]
    )

    summary = check_seed_invariants(tiny_seed)

    assert summary.valid is False
    assert summary.duplicate_feed_urls == ["https://feeds.example.com/shared.xml"]
    joined = "\n".join(summary.invariant_errors)
    assert "55 publishers" in joined
    assert "140 feeds" in joined
    assert "'fr' (1)" in joined
    assert "Duplicate feed URLs" in joined


def test_per_host_rate_limiter_enforces_5s_spacing_per_host() -> None:
    now = 100.0
    clock_lock = threading.Lock()
    sleep_calls: list[float] = []

    def fake_clock() -> float:
        with clock_lock:
            return now

    def fake_sleep(seconds: float) -> None:
        nonlocal now
        with clock_lock:
            sleep_calls.append(seconds)
            now += seconds

    limiter = PerHostRateLimiter(
        min_interval_seconds=MIN_HOST_SPACING_SECONDS,
        clock=fake_clock,
        sleeper=fake_sleep,
    )

    t1 = limiter.acquire("feeds.example.com")
    t2 = limiter.acquire("feeds.other.org")
    t3 = limiter.acquire("FEEDS.EXAMPLE.COM.")
    t4 = limiter.acquire("feeds.example.com")

    assert t1 == pytest.approx(100.0)
    assert t2 == pytest.approx(100.0)  # distinct host does not wait for example.com
    assert t3 == pytest.approx(105.0)
    assert t4 == pytest.approx(110.0)
    assert sleep_calls == [pytest.approx(5.0), pytest.approx(5.0)]
    assert limiter.min_observed_spacing() == pytest.approx(5.0)


def test_per_host_rate_limiter_rejects_negative_interval() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        PerHostRateLimiter(min_interval_seconds=-1.0)


def test_validate_seeds_checks_user_agent_spacing_and_feed_status() -> None:
    seen_user_agents: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_user_agents.append(request.headers["User-Agent"])
        url = str(request.url)
        if url.endswith("/ok1.xml") or url.endswith("/ok2.xml"):
            return httpx.Response(200, content=VALID_RSS_BYTES)
        if url.endswith("/empty.xml"):
            return httpx.Response(200, content=EMPTY_RSS_BYTES)
        if url.endswith("/badxml.xml"):
            return httpx.Response(200, content=b"<rss><broken")
        return httpx.Response(404, text="Not Found")

    now = 0.0
    lock = threading.Lock()

    def fake_clock() -> float:
        with lock:
            return now

    def fake_sleep(seconds: float) -> None:
        nonlocal now
        with lock:
            now += seconds

    limiter = PerHostRateLimiter(min_interval_seconds=5.0, clock=fake_clock, sleeper=fake_sleep)
    seed = _make_seed(
        [
            PublisherConfig(
                id="pub-a",
                name="Pub A",
                lang="fr",
                tier=1,
                feeds=[
                    "https://feeds.alpha.test/ok1.xml",
                    "https://feeds.alpha.test/ok2.xml",
                ],
                article_hosts=["www.alpha.test"],
            ),
            PublisherConfig(
                id="pub-b",
                name="Pub B",
                lang="en",
                tier=2,
                feeds=[
                    "https://feeds.beta.test/empty.xml",
                    "https://feeds.beta.test/badxml.xml",
                    "https://feeds.beta.test/missing.xml",
                ],
                article_hosts=["www.beta.test"],
            ),
        ]
    )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        report = validate_seeds(
            seed,
            http_client=client,
            rate_limiter=limiter,
            max_workers=2,
        )

    assert report.user_agent == DEFAULT_USER_AGENT
    assert all(ua == DEFAULT_USER_AGENT for ua in seen_user_agents)
    assert report.passed_count == 2
    assert report.failed_count == 3
    assert report.min_observed_spacing_seconds is not None
    assert report.min_observed_spacing_seconds >= 5.0
    assert report.all_passed is False

    by_url = {r.feed_url: r for r in report.results}
    assert by_url["https://feeds.alpha.test/ok1.xml"].ok is True
    assert by_url["https://feeds.alpha.test/ok1.xml"].items_parsed == 1
    assert by_url["https://feeds.beta.test/empty.xml"].ok is False
    assert "0 valid entries" in (by_url["https://feeds.beta.test/empty.xml"].error or "")
    assert by_url["https://feeds.beta.test/badxml.xml"].ok is False
    assert by_url["https://feeds.beta.test/missing.xml"].http_status == 404

    text = report.format_text()
    assert "Seed Validation Report" in text
    assert "Failures:" in text
    assert Path("scripts/validate_seeds.py").is_file()
