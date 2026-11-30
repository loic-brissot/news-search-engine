from __future__ import annotations

import gzip
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import psycopg

from nse.backfill.prepare import prepare_backfill
from nse.config import DEFAULT_USER_AGENT, Settings
from nse.seeds import load_seed_config


def test_backfill_prepare_postgres_idempotent_and_host_state(
    pg_conn: psycopg.Connection[Any],
    tmp_path: Path,
) -> None:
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
  - id: example-pub
    name: Example Publisher
    lang: en
    tier: 1
    article_hosts:
      - www.example.org
      - news.example.org
    feeds:
      - https://www.example.org/rss.xml
""".strip(),
        encoding="utf-8",
    )
    seed_config = load_seed_config(seeds_dir)

    warc_paths = [
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261128000000-00001.warc.gz",
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00002.warc.gz",
    ]
    gz_payload = gzip.compress(("\n".join(warc_paths) + "\n").encode("utf-8"))

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.scheme == "https"
        assert request.headers.get("User-Agent") == DEFAULT_USER_AGENT
        if request.url.host == "data.commoncrawl.org":
            return httpx.Response(200, content=gz_payload)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nCrawl-delay: 8\nDisallow:\n")
        if request.url.path == "/.well-known/tdmrep.json":
            if request.url.host == "news.example.org":
                return httpx.Response(200, json=[{"location": "/", "tdm-reservation": 1}])
            return httpx.Response(404, text="Not Found")
        return httpx.Response(404)

    settings = Settings(seeds_dir=seeds_dir)
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        first = prepare_backfill(
            pg_conn,
            days=2,
            settings=settings,
            seed_config=seed_config,
            http_client=client,
            now=now,
        )
        second = prepare_backfill(
            pg_conn,
            days=2,
            settings=settings,
            seed_config=seed_config,
            http_client=client,
            now=now,
        )

    assert first.warcs_inserted == 2
    assert second.warcs_inserted == 0
    assert second.warcs_existing == 2

    with pg_conn.cursor() as cur:
        cur.execute(
            "SELECT warc_path, crawl_day::text, status FROM ctl.backfill_ledger ORDER BY warc_path;"
        )
        ledger_rows = cur.fetchall()
        cur.execute(
            "SELECT host, crawl_delay_s, tdm_reserved, tdm_source "
            "FROM ctl.host_state ORDER BY host;"
        )
        host_rows = cur.fetchall()

    assert ledger_rows == [
        (
            "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261128000000-00001.warc.gz",
            "2026-11-28",
            "pending",
        ),
        (
            "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00002.warc.gz",
            "2026-11-29",
            "pending",
        ),
    ]
    assert host_rows == [
        ("news.example.org", 8.0, True, "well_known"),
        ("www.example.org", 8.0, False, "none"),
    ]
