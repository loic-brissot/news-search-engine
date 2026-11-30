"""CC-NEWS WARC discovery over HTTPS (`warc.paths.gz`, D3)."""

from __future__ import annotations

import gzip
import logging
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import httpx

from nse.config import DEFAULT_USER_AGENT

logger = logging.getLogger(__name__)

CC_NEWS_BASE_URL = "https://data.commoncrawl.org"
_CC_NEWS_WARC_PATH_RE = re.compile(
    r"^crawl-data/CC-NEWS/(\d{4})/(\d{2})/CC-NEWS-(\d{4})(\d{2})(\d{2})\d{6}-[^/]+\.warc\.gz$"
)


@dataclass(frozen=True, slots=True)
class CcNewsWarcEntry:
    """A single CC-NEWS WARC file entry discovered from `warc.paths.gz`."""

    warc_path: str
    crawl_day: date


def validate_cc_news_base_url(base_url: str) -> str:
    """Validate and normalize the CC-NEWS base URL (must use HTTPS per D3)."""
    normalized = base_url.strip().rstrip("/")
    if not normalized.startswith("https://"):
        raise ValueError(f"CC-NEWS base URL must use https://, got {base_url!r}")
    return normalized


def complete_day_window(days: int, *, today: date | None = None) -> tuple[date, date]:
    """Return inclusive `(start_day, end_day)` for the `days` most recent complete UTC days."""
    if isinstance(days, bool) or days < 1:
        raise ValueError(f"days must be >= 1, got {days!r}")
    ref_today = today if today is not None else datetime.now(UTC).date()
    end_day = ref_today - timedelta(days=1)
    start_day = ref_today - timedelta(days=days)
    return start_day, end_day


def iter_months_in_range(start_day: date, end_day: date) -> list[tuple[int, int]]:
    """Return chronological `(year, month)` tuples covering `[start_day, end_day]`."""
    if end_day < start_day:
        return []
    months: list[tuple[int, int]] = []
    year = start_day.year
    month = start_day.month
    while (year, month) <= (end_day.year, end_day.month):
        months.append((year, month))
        if month == 12:
            year += 1
            month = 1
        else:
            month += 1
    return months


def parse_warc_crawl_day(warc_path: str) -> date | None:
    """Extract `crawl_day` from a CC-NEWS WARC path, or return None if invalid."""
    normalized = warc_path.strip()
    match = _CC_NEWS_WARC_PATH_RE.match(normalized)
    if match is None:
        return None
    _, _, year_s, month_s, day_s = match.groups()
    try:
        return date(int(year_s), int(month_s), int(day_s))
    except ValueError:
        return None


def parse_warc_paths_gz(payload: bytes) -> list[CcNewsWarcEntry]:
    """Decompress and parse a CC-NEWS `warc.paths.gz` payload."""
    try:
        raw_text = gzip.decompress(payload).decode("utf-8", errors="replace")
    except OSError as exc:
        raise ValueError(f"Invalid gzip payload for warc.paths.gz: {exc}") from exc

    entries: list[CcNewsWarcEntry] = []
    seen_paths: set[str] = set()
    for raw_line in raw_text.splitlines():
        path = raw_line.strip()
        if not path or path in seen_paths:
            continue
        crawl_day = parse_warc_crawl_day(path)
        if crawl_day is None:
            continue
        seen_paths.add(path)
        entries.append(CcNewsWarcEntry(warc_path=path, crawl_day=crawl_day))
    return entries


def fetch_cc_news_warc_entries(
    days: int,
    *,
    base_url: str = CC_NEWS_BASE_URL,
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    timeout_seconds: float = 15.0,
    today: date | None = None,
) -> list[CcNewsWarcEntry]:
    """Fetch CC-NEWS WARC entries for the `days` most recent complete UTC days over HTTPS."""
    if not user_agent.strip():
        raise ValueError("user_agent must be non-empty")
    normalized_base = validate_cc_news_base_url(base_url)
    start_day, end_day = complete_day_window(days, today=today)
    months = iter_months_in_range(start_day, end_day)

    owns_client = http_client is None
    client = (
        http_client
        if http_client is not None
        else httpx.Client(timeout=timeout_seconds, follow_redirects=True)
    )
    entries_by_path: dict[str, CcNewsWarcEntry] = {}
    headers = {"User-Agent": user_agent}
    try:
        for year, month in months:
            index_url = f"{normalized_base}/crawl-data/CC-NEWS/{year:04d}/{month:02d}/warc.paths.gz"
            response = client.get(index_url, headers=headers)
            if response.status_code == 404:
                logger.warning("CC-NEWS index not found at %s (HTTP 404); skipping", index_url)
                continue
            response.raise_for_status()
            for entry in parse_warc_paths_gz(response.content):
                if start_day <= entry.crawl_day <= end_day:
                    entries_by_path.setdefault(entry.warc_path, entry)
    finally:
        if owns_client:
            client.close()

    return sorted(entries_by_path.values(), key=lambda e: (e.crawl_day, e.warc_path))


__all__ = [
    "CC_NEWS_BASE_URL",
    "CcNewsWarcEntry",
    "complete_day_window",
    "fetch_cc_news_warc_entries",
    "iter_months_in_range",
    "parse_warc_crawl_day",
    "parse_warc_paths_gz",
    "validate_cc_news_base_url",
]
