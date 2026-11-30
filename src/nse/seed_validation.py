"""Live feed and invariant validation for `seeds/` (D2, D5, TASK-20)."""

from __future__ import annotations

import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from typing import Any

import feedparser
import httpx

from nse.config import DEFAULT_USER_AGENT
from nse.seeds import SeedConfig, load_seed_config
from nse.urls.normalize import extract_url_host
from nse.workers.feed_poller import FeedParseError, parse_feed_bytes

MIN_HOST_SPACING_SECONDS: float = 5.0
MIN_PUBLISHERS: int = 55
MIN_FEEDS: int = 140
MIN_PUBLISHERS_PER_LANG: int = 12
REQUIRED_LANGUAGES: tuple[str, ...] = ("en", "fr", "de")

_FEED_ACCEPT_HEADER = (
    "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.1"
)


class PerHostRateLimiter:
    """Thread-safe limiter spacing request starts per host by `min_interval_seconds`."""

    def __init__(
        self,
        min_interval_seconds: float = MIN_HOST_SPACING_SECONDS,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if min_interval_seconds < 0:
            raise ValueError(
                f"min_interval_seconds must be non-negative, got {min_interval_seconds!r}"
            )
        self._min_interval_seconds = float(min_interval_seconds)
        self._clock = clock
        self._sleeper = sleeper
        self._registry_lock = threading.Lock()
        self._host_locks: dict[str, threading.Lock] = {}
        self._last_start_by_host: dict[str, float] = {}
        self._start_times_by_host: dict[str, list[float]] = {}

    @property
    def min_interval_seconds(self) -> float:
        """Minimum required gap between request starts to the same host."""
        return self._min_interval_seconds

    def _get_host_lock(self, host: str) -> threading.Lock:
        with self._registry_lock:
            lock = self._host_locks.get(host)
            if lock is None:
                lock = threading.Lock()
                self._host_locks[host] = lock
            return lock

    def acquire(self, host: str) -> float:
        """Wait until a request to `host` may start and record its start timestamp."""
        normalized_host = host.strip().lower().rstrip(".")
        if not normalized_host:
            raise ValueError("host must be a non-empty string")

        host_lock = self._get_host_lock(normalized_host)
        with host_lock:
            while True:
                now = self._clock()
                last_start = self._last_start_by_host.get(normalized_host)
                if last_start is None:
                    break
                elapsed = now - last_start
                if elapsed >= self._min_interval_seconds:
                    break
                remaining = self._min_interval_seconds - elapsed
                self._sleeper(remaining)

            started_at = self._clock()
            self._last_start_by_host[normalized_host] = started_at
            self._start_times_by_host.setdefault(normalized_host, []).append(started_at)
            return started_at

    def start_times(self) -> dict[str, list[float]]:
        """Return recorded monotonic start timestamps per host."""
        with self._registry_lock:
            return {host: list(times) for host, times in self._start_times_by_host.items()}

    def observed_spacings(self) -> dict[str, list[float]]:
        """Return consecutive inter-start deltas per host for hosts with >= 2 requests."""
        spacings: dict[str, list[float]] = {}
        for host, times in self.start_times().items():
            if len(times) >= 2:
                spacings[host] = [times[idx + 1] - times[idx] for idx in range(len(times) - 1)]
        return spacings

    def min_observed_spacing(self) -> float | None:
        """Return minimum observed same-host inter-start delta, or None if no host repeated."""
        all_deltas = [delta for deltas in self.observed_spacings().values() for delta in deltas]
        if not all_deltas:
            return None
        return min(all_deltas)


@dataclass(frozen=True, slots=True)
class SeedSummary:
    """Counts and invariant checks for a `SeedConfig`."""

    total_publishers: int
    total_feeds: int
    publishers_by_lang: dict[str, int]
    feeds_by_lang: dict[str, int]
    duplicate_feed_urls: list[str]
    invariant_errors: list[str]

    @property
    def valid(self) -> bool:
        """Return whether all seed count and structural invariants hold."""
        return not self.invariant_errors


@dataclass(frozen=True, slots=True)
class FeedCheckResult:
    """Outcome of fetching and parsing one seed feed URL."""

    publisher_id: str
    publisher_name: str
    lang: str
    tier: int
    feed_url: str
    host: str
    started_at: float
    duration_s: float
    http_status: int | None
    final_url: str | None
    redirected: bool
    bozo: bool
    bozo_exception: str | None
    feed_version: str | None
    items_parsed: int
    ok: bool
    error: str | None


@dataclass(frozen=True, slots=True)
class SeedValidationReport:
    """Complete seed validation report covering invariants, spacing, and per-feed checks."""

    user_agent: str
    min_host_spacing_seconds: float
    min_observed_spacing_seconds: float | None
    summary: SeedSummary
    results: list[FeedCheckResult]

    @property
    def passed_count(self) -> int:
        """Count of feeds that passed validation."""
        return sum(1 for item in self.results if item.ok)

    @property
    def failed_count(self) -> int:
        """Count of feeds that failed validation."""
        return sum(1 for item in self.results if not item.ok)

    @property
    def redirected_count(self) -> int:
        """Count of feeds whose final URL differed from the configured feed URL."""
        return sum(1 for item in self.results if item.redirected)

    @property
    def all_passed(self) -> bool:
        """Return whether invariants, host spacing, and every feed check passed."""
        spacing_ok = (
            self.min_observed_spacing_seconds is None
            or self.min_observed_spacing_seconds >= self.min_host_spacing_seconds
        )
        return self.summary.valid and spacing_ok and self.failed_count == 0

    def to_dict(self) -> dict[str, Any]:
        """Serialize the report to a JSON-friendly dictionary."""
        return {
            "user_agent": self.user_agent,
            "min_host_spacing_seconds": self.min_host_spacing_seconds,
            "min_observed_spacing_seconds": self.min_observed_spacing_seconds,
            "passed_count": self.passed_count,
            "failed_count": self.failed_count,
            "redirected_count": self.redirected_count,
            "all_passed": self.all_passed,
            "summary": asdict(self.summary),
            "results": [asdict(r) for r in self.results],
        }

    def format_text(self) -> str:
        """Render a concise human-readable report suitable for CLI output and PR notes."""
        spacing_str = (
            f"{self.min_observed_spacing_seconds:.3f}s"
            if self.min_observed_spacing_seconds is not None
            else "n/a (single request per host)"
        )
        lines = [
            "Seed Validation Report",
            f"  User-Agent: {self.user_agent}",
            f"  Total publishers: {self.summary.total_publishers}",
            f"  Total feeds: {self.summary.total_feeds}",
            f"  Publishers by lang: {self.summary.publishers_by_lang}",
            f"  Feeds by lang: {self.summary.feeds_by_lang}",
            f"  Host spacing floor: >= {self.min_host_spacing_seconds:.1f}s "
            f"(min observed: {spacing_str})",
            f"  Feed checks: {self.passed_count}/{len(self.results)} passed, "
            f"{self.failed_count} failed, {self.redirected_count} redirected",
        ]
        if self.summary.invariant_errors:
            lines.append("  Invariant errors:")
            for err in self.summary.invariant_errors:
                lines.append(f"    - {err}")

        failures = [r for r in self.results if not r.ok]
        if failures:
            lines.append("  Failures:")
            for r in failures:
                lines.append(
                    f"    - [{r.lang}] {r.publisher_id} | {r.feed_url} | "
                    f"status={r.http_status} items={r.items_parsed} bozo={r.bozo} "
                    f"error={r.error}"
                )

        redirects = [r for r in self.results if r.redirected]
        if redirects:
            lines.append("  Redirects:")
            for r in redirects:
                lines.append(f"    - {r.publisher_id}: {r.feed_url} -> {r.final_url}")

        return "\n".join(lines)


def check_seed_invariants(seed_config: SeedConfig) -> SeedSummary:
    """Evaluate TASK-20 publisher/feed count and uniqueness invariants."""
    pub_counts: Counter[str] = Counter()
    feed_counts: Counter[str] = Counter()
    seen_feeds: Counter[str] = Counter()

    for pub in seed_config.publishers:
        pub_counts[pub.lang] += 1
        feed_counts[pub.lang] += len(pub.feeds)
        for feed_url in pub.feeds:
            seen_feeds[feed_url] += 1

    total_publishers = len(seed_config.publishers)
    total_feeds = sum(len(pub.feeds) for pub in seed_config.publishers)
    duplicate_feed_urls = sorted(url for url, count in seen_feeds.items() if count > 1)

    errors: list[str] = []
    if total_publishers < MIN_PUBLISHERS:
        errors.append(f"Expected at least {MIN_PUBLISHERS} publishers, found {total_publishers}")
    if total_feeds < MIN_FEEDS:
        errors.append(f"Expected at least {MIN_FEEDS} feeds, found {total_feeds}")

    for lang in REQUIRED_LANGUAGES:
        count = pub_counts.get(lang, 0)
        if count < MIN_PUBLISHERS_PER_LANG:
            errors.append(
                f"Expected at least {MIN_PUBLISHERS_PER_LANG} publishers for {lang!r}, "
                f"found {count}"
            )

    fr_count = pub_counts.get("fr", 0)
    for other_lang in ("en", "de"):
        other_count = pub_counts.get(other_lang, 0)
        if fr_count <= other_count:
            errors.append(
                f"Expected 'fr' ({fr_count}) to have strictly more publishers than "
                f"{other_lang!r} ({other_count})"
            )

    if duplicate_feed_urls:
        errors.append(f"Duplicate feed URLs across publishers: {duplicate_feed_urls}")

    return SeedSummary(
        total_publishers=total_publishers,
        total_feeds=total_feeds,
        publishers_by_lang={lang: pub_counts[lang] for lang in sorted(pub_counts)},
        feeds_by_lang={lang: feed_counts[lang] for lang in sorted(feed_counts)},
        duplicate_feed_urls=duplicate_feed_urls,
        invariant_errors=errors,
    )


def validate_single_feed(
    *,
    publisher_id: str,
    publisher_name: str,
    lang: str,
    tier: int,
    feed_url: str,
    http_client: httpx.Client,
    rate_limiter: PerHostRateLimiter,
    user_agent: str = DEFAULT_USER_AGENT,
    allow_bozo: bool = False,
) -> FeedCheckResult:
    """Fetch and parse a single feed URL after acquiring a polite per-host start slot."""
    host = extract_url_host(feed_url)
    started_at = rate_limiter.acquire(host)
    t0 = time.monotonic()

    headers = {
        "User-Agent": user_agent,
        "Accept": _FEED_ACCEPT_HEADER,
    }

    try:
        response = http_client.get(feed_url, headers=headers)
    except httpx.HTTPError as exc:
        return FeedCheckResult(
            publisher_id=publisher_id,
            publisher_name=publisher_name,
            lang=lang,
            tier=tier,
            feed_url=feed_url,
            host=host,
            started_at=started_at,
            duration_s=time.monotonic() - t0,
            http_status=None,
            final_url=None,
            redirected=False,
            bozo=False,
            bozo_exception=None,
            feed_version=None,
            items_parsed=0,
            ok=False,
            error=f"HTTP error: {exc}",
        )

    duration_s = time.monotonic() - t0
    final_url = str(response.url)
    redirected = final_url != feed_url
    status_code = response.status_code

    if status_code != 200:
        return FeedCheckResult(
            publisher_id=publisher_id,
            publisher_name=publisher_name,
            lang=lang,
            tier=tier,
            feed_url=feed_url,
            host=host,
            started_at=started_at,
            duration_s=duration_s,
            http_status=status_code,
            final_url=final_url,
            redirected=redirected,
            bozo=False,
            bozo_exception=None,
            feed_version=None,
            items_parsed=0,
            ok=False,
            error=f"Expected HTTP 200, got {status_code}",
        )

    raw_bytes = response.content
    raw_parsed = feedparser.parse(raw_bytes)
    bozo = bool(raw_parsed.get("bozo"))
    bozo_exc_obj = raw_parsed.get("bozo_exception")
    bozo_exception = repr(bozo_exc_obj) if bozo_exc_obj is not None else None
    feed_version = str(raw_parsed.get("version") or "") or None

    try:
        parsed_feed = parse_feed_bytes(raw_bytes, feed_url=feed_url)
    except FeedParseError as exc:
        return FeedCheckResult(
            publisher_id=publisher_id,
            publisher_name=publisher_name,
            lang=lang,
            tier=tier,
            feed_url=feed_url,
            host=host,
            started_at=started_at,
            duration_s=duration_s,
            http_status=status_code,
            final_url=final_url,
            redirected=redirected,
            bozo=bozo,
            bozo_exception=bozo_exception,
            feed_version=feed_version,
            items_parsed=0,
            ok=False,
            error=str(exc),
        )

    items_parsed = len(parsed_feed.items)
    error: str | None = None
    if items_parsed == 0:
        error = "Feed parsed 0 valid entries"
    elif bozo and not allow_bozo:
        error = f"Feed reported bozo XML/encoding error: {bozo_exception}"

    return FeedCheckResult(
        publisher_id=publisher_id,
        publisher_name=publisher_name,
        lang=lang,
        tier=tier,
        feed_url=feed_url,
        host=host,
        started_at=started_at,
        duration_s=duration_s,
        http_status=status_code,
        final_url=final_url,
        redirected=redirected,
        bozo=bozo,
        bozo_exception=bozo_exception,
        feed_version=feed_version,
        items_parsed=items_parsed,
        ok=error is None,
        error=error,
    )


def validate_seeds(
    seed_config: SeedConfig | None = None,
    *,
    user_agent: str = DEFAULT_USER_AGENT,
    min_host_spacing_seconds: float = MIN_HOST_SPACING_SECONDS,
    timeout_seconds: float = 20.0,
    max_workers: int = 16,
    allow_bozo: bool = False,
    http_client: httpx.Client | None = None,
    rate_limiter: PerHostRateLimiter | None = None,
) -> SeedValidationReport:
    """Validate seed invariants and fetch/parse every feed respecting per-host spacing."""
    resolved_seed = seed_config if seed_config is not None else load_seed_config()
    summary = check_seed_invariants(resolved_seed)
    limiter = (
        rate_limiter
        if rate_limiter is not None
        else PerHostRateLimiter(min_interval_seconds=min_host_spacing_seconds)
    )

    jobs: list[tuple[str, str, str, int, str]] = [
        (pub.id, pub.name, pub.lang, pub.tier, feed_url)
        for pub in resolved_seed.publishers
        for feed_url in pub.feeds
    ]

    thread_local = threading.local()
    created_clients: list[httpx.Client] = []
    clients_lock = threading.Lock()

    def _get_client() -> httpx.Client:
        if http_client is not None:
            return http_client
        client = getattr(thread_local, "client", None)
        if client is None:
            client = httpx.Client(
                timeout=httpx.Timeout(timeout_seconds, connect=10.0),
                follow_redirects=True,
            )
            thread_local.client = client
            with clients_lock:
                created_clients.append(client)
        return client

    def _run_job(job: tuple[str, str, str, int, str]) -> FeedCheckResult:
        pub_id, pub_name, lang, tier, feed_url = job
        return validate_single_feed(
            publisher_id=pub_id,
            publisher_name=pub_name,
            lang=lang,
            tier=tier,
            feed_url=feed_url,
            http_client=_get_client(),
            rate_limiter=limiter,
            user_agent=user_agent,
            allow_bozo=allow_bozo,
        )

    try:
        worker_count = max(1, min(max_workers, len(jobs))) if jobs else 1
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            results = list(executor.map(_run_job, jobs))
    finally:
        for client in created_clients:
            client.close()

    return SeedValidationReport(
        user_agent=user_agent,
        min_host_spacing_seconds=min_host_spacing_seconds,
        min_observed_spacing_seconds=limiter.min_observed_spacing(),
        summary=summary,
        results=results,
    )
