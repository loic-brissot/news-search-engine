from __future__ import annotations

import gzip
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

import nse.cli as root_cli
from nse.backfill.cc_news import (
    CC_NEWS_BASE_URL,
    CcNewsWarcEntry,
    complete_day_window,
    fetch_cc_news_warc_entries,
    iter_months_in_range,
    parse_warc_crawl_day,
    parse_warc_paths_gz,
)
from nse.backfill.cli import main as backfill_cli_main
from nse.backfill.prepare import prepare_backfill
from nse.config import DEFAULT_USER_AGENT, Settings
from nse.seeds import load_seed_config


class _FakeTransaction:
    def __enter__(self) -> _FakeTransaction:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


class _FakeBackfillCursor:
    def __init__(self, db: _FakeBackfillDB) -> None:
        self._db = db
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _FakeBackfillCursor:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, query: str, params: dict[str, Any] | None = None) -> None:
        normalized = " ".join(query.split())
        p = params or {}
        if normalized.startswith("INSERT INTO ctl.backfill_ledger"):
            inserted: list[tuple[Any, ...]] = []
            for warc_path, crawl_day in zip(p["warc_paths"], p["crawl_days"], strict=True):
                if warc_path not in self._db.ledger:
                    self._db.ledger[warc_path] = {
                        "warc_path": warc_path,
                        "crawl_day": crawl_day,
                        "status": "pending",
                    }
                    inserted.append((warc_path,))
            self._rows = inserted
            return

        if normalized.startswith("INSERT INTO ctl.host_state"):
            host = p["host"]
            if host not in self._db.hosts:
                self._db.hosts[host] = {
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
                    "next_allowed_at": p["now"],
                    "last_claimed_at": None,
                    "consecutive_failures": 0,
                    "breaker_open_until": None,
                    "updated_at": p["now"],
                }
            self._rows = []
            return

        if normalized.startswith("UPDATE ctl.host_state SET robots_txt"):
            row = self._db.hosts[p["host"]]
            row["robots_txt"] = p["robots_txt"]
            row["robots_fetched_at"] = p["fetched_at"]
            row["robots_expires_at"] = p["expires_at"]
            row["crawl_delay_s"] = p["crawl_delay_s"]
            row["updated_at"] = p["fetched_at"]
            self._rows = [self._db.host_tuple(p["host"])]
            return

        if normalized.startswith("UPDATE ctl.host_state SET tdm_reserved"):
            row = self._db.hosts[p["host"]]
            existing_reserved = bool(row["tdm_reserved"])
            new_reserved = bool(p["tdm_reserved"])
            row["tdm_reserved"] = existing_reserved or new_reserved
            row["tdm_checked_at"] = p["checked_at"]
            row["tdm_expires_at"] = p["expires_at"]
            if existing_reserved and not new_reserved:
                row["tdm_source"] = row["tdm_source"] or "header"
            elif row["tdm_source"] == "header" and p["tdm_source"] == "none":
                row["tdm_source"] = "header"
            else:
                row["tdm_source"] = p["tdm_source"]
            if p["tdmrep_json"] is not None:
                row["tdmrep_json"] = p["tdmrep_json"]
            row["updated_at"] = p["checked_at"]
            self._rows = [self._db.host_tuple(p["host"])]
            return

        raise AssertionError(f"Unexpected SQL in fake backfill DB: {normalized}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeInfo:
    transaction_status = 0


class _FakeBackfillDB:
    def __init__(self) -> None:
        self.ledger: dict[str, dict[str, Any]] = {}
        self.hosts: dict[str, dict[str, Any]] = {}
        self.info = _FakeInfo()

    def transaction(self) -> _FakeTransaction:
        return _FakeTransaction()

    def cursor(self) -> _FakeBackfillCursor:
        return _FakeBackfillCursor(self)

    def host_tuple(self, host: str) -> tuple[Any, ...]:
        row = self.hosts[host]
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


def _gzip_lines(lines: list[str]) -> bytes:
    return gzip.compress(("\n".join(lines) + "\n").encode("utf-8"))


def test_complete_day_window_and_month_range() -> None:
    assert complete_day_window(1, today=date(2026, 11, 30)) == (
        date(2026, 11, 29),
        date(2026, 11, 29),
    )
    assert complete_day_window(2, today=date(2026, 12, 1)) == (
        date(2026, 11, 29),
        date(2026, 11, 30),
    )
    assert iter_months_in_range(date(2025, 12, 30), date(2026, 1, 2)) == [
        (2025, 12),
        (2026, 1),
    ]

    with pytest.raises(ValueError, match="days must be >= 1"):
        complete_day_window(0, today=date(2026, 11, 30))
    with pytest.raises(ValueError, match="days must be >= 1"):
        complete_day_window(True, today=date(2026, 11, 30))


def test_parse_warc_paths_gz_filters_invalid_and_deduplicates() -> None:
    valid_a = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz"
    valid_b = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261128120000-00002.warc.gz"
    payload = _gzip_lines(
        [
            "",
            valid_a,
            valid_a,
            "crawl-data/CC-NEWS/2026/11/not-a-warc.txt",
            "crawl-data/CC-NEWS/2026/11/CC-NEWS-20260230000000-00003.warc.gz",
            valid_b,
        ]
    )
    assert parse_warc_crawl_day(valid_a) == date(2026, 11, 29)
    assert parse_warc_crawl_day("invalid") is None
    assert parse_warc_paths_gz(payload) == [
        CcNewsWarcEntry(warc_path=valid_a, crawl_day=date(2026, 11, 29)),
        CcNewsWarcEntry(warc_path=valid_b, crawl_day=date(2026, 11, 28)),
    ]

    with pytest.raises(ValueError, match="Invalid gzip payload"):
        parse_warc_paths_gz(b"not-gzip")


def test_fetch_cc_news_warc_entries_over_https_with_d5_user_agent() -> None:
    seen_requests: list[tuple[str, str]] = []
    nov_paths = [
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz",
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261130000000-00002.warc.gz",
    ]
    dec_paths = [
        "crawl-data/CC-NEWS/2026/12/CC-NEWS-20261201000000-00003.warc.gz",
        "crawl-data/CC-NEWS/2026/12/CC-NEWS-20261202000000-00004.warc.gz",  # today (incomplete)
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.scheme == "https"
        seen_requests.append((str(request.url), request.headers.get("User-Agent", "")))
        if request.url.path.endswith("/2026/11/warc.paths.gz"):
            return httpx.Response(200, content=_gzip_lines(nov_paths))
        if request.url.path.endswith("/2026/12/warc.paths.gz"):
            return httpx.Response(200, content=_gzip_lines(dec_paths))
        return httpx.Response(404)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        entries = fetch_cc_news_warc_entries(
            2,
            base_url=CC_NEWS_BASE_URL,
            user_agent=DEFAULT_USER_AGENT,
            http_client=client,
            today=date(2026, 12, 2),
        )

    assert [e.warc_path for e in entries] == [
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261130000000-00002.warc.gz",
        "crawl-data/CC-NEWS/2026/12/CC-NEWS-20261201000000-00003.warc.gz",
    ]
    assert all(url.startswith("https://") for url, _ in seen_requests)
    assert all(ua == DEFAULT_USER_AGENT for _, ua in seen_requests)

    with pytest.raises(ValueError, match="https://"):
        fetch_cc_news_warc_entries(1, base_url="http://data.commoncrawl.org")


def test_prepare_backfill_idempotent_and_pre_resolves_all_seed_hosts(tmp_path: Path) -> None:
    seeds_dir = tmp_path / "seeds"
    seeds_dir.mkdir()
    (seeds_dir / "languages.yaml").write_text(
        "languages:\n  en:\n    base: english\n"
        "    unaccent: true\n    ts_config: english_unaccent\n",
        encoding="utf-8",
    )
    (seeds_dir / "publishers.yaml").write_text(
        """
publishers:
  - id: alpha
    name: Alpha News
    lang: en
    tier: 1
    article_hosts:
      - news.alpha.example
      - www.alpha.example
    feeds:
      - https://www.alpha.example/rss.xml
  - id: beta
    name: Beta News
    lang: en
    tier: 1
    article_hosts:
      - www.beta.example
    feeds:
      - https://www.beta.example/rss.xml
""".strip(),
        encoding="utf-8",
    )
    seed_config = load_seed_config(seeds_dir)

    warc_paths = [
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261128010000-00001.warc.gz",
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129020000-00002.warc.gz",
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261130000000-00003.warc.gz",  # today (excluded)
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.scheme == "https"
        assert request.headers.get("User-Agent") == DEFAULT_USER_AGENT
        if request.url.host == "data.commoncrawl.org":
            return httpx.Response(200, content=_gzip_lines(warc_paths))
        if request.url.path == "/robots.txt":
            if request.url.host == "www.beta.example":
                return httpx.Response(200, text="User-agent: *\nCrawl-delay: 12\nDisallow:\n")
            return httpx.Response(200, text="User-agent: *\nDisallow:\n")
        if request.url.path == "/.well-known/tdmrep.json":
            if request.url.host == "news.alpha.example":
                return httpx.Response(
                    200,
                    json=[{"location": "/", "tdm-reservation": 1}],
                )
            if request.url.host == "www.beta.example":
                return httpx.Response(
                    404,
                    headers={"tdm-reservation": "1"},
                    text="Not Found",
                )
            return httpx.Response(404, text="Not Found")
        return httpx.Response(404)

    db = _FakeBackfillDB()
    settings = Settings(seeds_dir=seeds_dir)
    now = datetime(2026, 11, 30, 16, 0, tzinfo=UTC)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        first = prepare_backfill(
            db,  # type: ignore[arg-type]
            days=2,
            settings=settings,
            seed_config=seed_config,
            http_client=client,
            now=now,
        )
        second = prepare_backfill(
            db,  # type: ignore[arg-type]
            days=2,
            settings=settings,
            seed_config=seed_config,
            http_client=client,
            now=now,
        )

    assert first.warcs_discovered == 2
    assert first.warcs_inserted == 2
    assert first.warcs_existing == 0
    assert first.hosts_resolved == 3
    assert first.hosts_tdm_reserved == 2

    assert second.warcs_discovered == 2
    assert second.warcs_inserted == 0
    assert second.warcs_existing == 2
    assert len(db.ledger) == 2
    assert all(row["status"] == "pending" for row in db.ledger.values())

    assert set(db.hosts.keys()) == {"news.alpha.example", "www.alpha.example", "www.beta.example"}
    assert db.hosts["news.alpha.example"]["tdm_reserved"] is True
    assert db.hosts["www.alpha.example"]["tdm_reserved"] is False
    assert db.hosts["www.beta.example"]["tdm_reserved"] is True
    assert db.hosts["www.beta.example"]["tdm_source"] == "header"
    assert db.hosts["www.beta.example"]["crawl_delay_s"] == 12.0


def test_backfill_cli_and_settings(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert "backfill" not in root_cli.PLANNED_ROLES

    with pytest.raises(ValueError, match="cc_news_base_url must use https://"):
        Settings(cc_news_base_url="http://data.commoncrawl.org")

    monkeypatch.setattr(root_cli, "backfill_main", lambda args: 0 if args == ["prepare"] else 1)
    assert root_cli.main(["backfill", "prepare"]) == 0

    class _DummyConn:
        def __enter__(self) -> _DummyConn:
            return self

        def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
            return None

    import psycopg

    import nse.backfill.cli as backfill_cli_mod

    monkeypatch.setattr(psycopg, "connect", lambda _url: _DummyConn())
    monkeypatch.setattr(
        backfill_cli_mod,
        "prepare_backfill",
        lambda _conn, *, days, settings: type(
            "Res",
            (),
            {
                "to_dict": lambda self: {
                    "days": days,
                    "start_day": "2026-11-28",
                    "end_day": "2026-11-29",
                    "warcs_discovered": 22,
                    "warcs_inserted": 22,
                    "warcs_existing": 0,
                    "hosts_resolved": 60,
                    "hosts_tdm_reserved": 4,
                }
            },
        )(),
    )

    rc = backfill_cli_main(["prepare", "--days", "2", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["days"] == 2
    assert payload["warcs_inserted"] == 22

    assert backfill_cli_main(["prepare", "--days", "0"]) == 2
