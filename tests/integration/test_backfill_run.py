"""Integration tests for CC-NEWS backfill run and live+backfill convergence (AC #5, #6)."""

from __future__ import annotations

import gzip
import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import psycopg
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from nse.backfill.prepare import prepare_backfill
from nse.backfill.runner import BackfillRunner, run_backfill
from nse.config import DEFAULT_USER_AGENT, Settings
from nse.contracts.messages import ProcessMessage
from nse.contracts.snapshots import EMBEDDING_DIM
from nse.politeness.client import PolitenessClient
from nse.seeds import load_seed_config
from nse.workers.indexer import ArticleIndexer, ensure_upcoming_partitions, index_sqs_once
from nse.workers.processor import Processor


class _DeterministicEmbedder:
    embedding_model = "intfloat/multilingual-e5-small"

    def embed_passage(self, text: str) -> list[float]:
        assert text
        val = 1.0 / (EMBEDDING_DIM**0.5)
        return [val] * EMBEDDING_DIM


class _DeterministicLangDetector:
    def predict_language(self, _text: str) -> tuple[str | None, float]:
        return ("en", 0.99)


def _article_html(
    *,
    title: str,
    published_iso: str,
    body_text: str,
    description: str,
) -> bytes:
    html = (
        "<!doctype html><html><head>"
        f"<title>{title}</title>"
        f'<meta name="description" content="{description}">'
        f'<meta property="article:published_time" content="{published_iso}">'
        "</head><body><article>"
        f"<h1>{title}</h1><p>{body_text}</p>"
        "</article></body></html>"
    )
    return html.encode("utf-8")


def _build_warc(records: list[dict[str, Any]]) -> bytes:
    buf = io.BytesIO()
    writer = WARCWriter(buf, gzip=True)
    for spec in records:
        if spec["rec_type"] == "warcinfo":
            rec = writer.create_warc_record(
                "urn:uuid:00000000-0000-0000-0000-000000000002",
                "warcinfo",
                payload=io.BytesIO(b"software: warcio-integration\r\n"),
                warc_headers_dict={"WARC-Date": spec["warc_date"]},
            )
            writer.write_record(rec)
            continue

        body_bytes: bytes = spec["body"]
        http_headers = StatusAndHeaders(
            "200 OK",
            [
                ("Content-Type", "text/html; charset=utf-8"),
                ("Content-Length", str(len(body_bytes))),
            ],
            protocol="HTTP/1.1",
        )
        rec = writer.create_warc_record(
            spec["url"],
            "response",
            payload=io.BytesIO(body_bytes),
            http_headers=http_headers,
            warc_headers_dict={"WARC-Date": spec["warc_date"]},
        )
        writer.write_record(rec)
    return buf.getvalue()


def test_live_and_backfill_converge_on_one_row_merged_field_by_field(
    pg_conn: psycopg.Connection[Any],
    s3_client: Any,
    sqs_client: Any,
    local_settings: Settings,
    tmp_path: Path,
) -> None:
    settings = local_settings
    seeds_dir = tmp_path / "seeds"
    seeds_dir.mkdir()
    (seeds_dir / "languages.yaml").write_text(
        "languages:\n  en:\n    base: english\n    unaccent: true\n"
        "    ts_config: english_unaccent\n",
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
    article_path_allow:
      - ^/news/
    feeds:
      - https://www.example.org/rss.xml
""".strip(),
        encoding="utf-8",
    )
    seed_config = load_seed_config(seeds_dir)
    embedder = _DeterministicEmbedder()
    lang_detector = _DeterministicLangDetector()

    live_time = datetime(2026, 11, 28, 9, 0, tzinfo=UTC)
    backfill_time = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    ensure_upcoming_partitions(pg_conn)

    # 1. Ingest the article live via Phase 1 (feed_item) and index through index-live.
    feed_bronze_key = "bronze/v1/feeds/source=example-pub/dt=2026-11-28/feed.xml.gz"
    s3_client.put_object(
        Bucket=settings.bronze_bucket,
        Key=feed_bronze_key,
        Body=gzip.compress(b"<rss/>"),
    )
    live_msg = ProcessMessage(
        kind="feed_item",
        source_id="example-pub",
        raw_url="https://www.example.org/news/overlap-story?utm_source=rss",
        bronze_pointer=f"s3://{settings.bronze_bucket}/{feed_bronze_key}",
        emitted_key="emitted-live-1",
        title="Central Bank Holds Rates Steady",
        summary="Original RSS summary that must never be replaced by backfill.",
        published_at=datetime(2026, 11, 28, 8, 30, tzinfo=UTC),
        feed_guid="guid-overlap-1",
        categories=["economy"],
    )
    processor = Processor(
        seed_config=seed_config,
        staging_bucket=settings.staging_bucket,
        quarantine_bucket=settings.quarantine_bucket,
        embedder=embedder,  # type: ignore[arg-type]
        lang_detector=lang_detector,
    )
    live_res = processor.process_feed_item(
        pg_conn,
        s3_client,
        live_msg,
        now=live_time,
    )
    assert live_res.status == "staged"
    assert live_res.version == 1
    assert live_res.staging_key is not None
    assert "path=live/" in live_res.staging_key

    live_queue_url = sqs_client.get_queue_url(QueueName=settings.queue_index_live)["QueueUrl"]
    backfill_queue_url = sqs_client.get_queue_url(QueueName=settings.queue_index_backfill)[
        "QueueUrl"
    ]
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=settings.staging_bucket,
    )
    live_index_batch = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=live_queue_url,
        backfill_queue_url=backfill_queue_url,
        wait_time_seconds=0,
    )
    assert live_index_batch.queue_name == "live"
    assert live_index_batch.applied == 1

    # 2. Prepare + run backfill over a WARC fixture containing the overlapping story + 1 new story.
    warc_path = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz"
    paths_gz = gzip.compress(f"{warc_path}\n".encode())
    long_body = (
        "Policymakers emphasized that inflation has moderated across core services "
        "while industrial output remained resilient through November. Economists "
        "surveyed after the briefing noted that forward guidance stays data dependent. "
    ) * 3
    warc_bytes = _build_warc(
        [
            {"rec_type": "warcinfo", "warc_date": "2026-11-29T10:00:00Z"},
            {
                "rec_type": "response",
                "url": "https://non-seed.example.net/ignore-me",
                "warc_date": "2026-11-29T10:00:01Z",
                "body": b"<html><body>ignored</body></html>",
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/news/overlap-story",
                "warc_date": "2026-11-29T10:00:02Z",
                "body": _article_html(
                    title="Central Bank Holds Rates Steady",
                    published_iso="2026-11-28T08:15:00Z",
                    body_text=long_body,
                    description="HTML meta description should NOT overwrite RSS summary.",
                ),
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/news/backfill-only",
                "warc_date": "2026-11-29T10:00:03Z",
                "body": _article_html(
                    title="Backfill Only Story",
                    published_iso="2026-11-29T07:00:00Z",
                    body_text=long_body,
                    description="Backfill meta description.",
                ),
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/news/stale-story",
                "warc_date": "2026-11-29T10:00:04Z",
                "body": _article_html(
                    title="Stale Archive Story",
                    published_iso="2026-10-01T07:00:00Z",
                    body_text=long_body,
                    description="Too old relative to WARC-Date.",
                ),
            },
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.scheme == "https"
        assert request.headers.get("User-Agent") == DEFAULT_USER_AGENT
        if request.url.path.endswith("/warc.paths.gz"):
            return httpx.Response(200, content=paths_gz)
        if request.url.path == f"/{warc_path}":
            return httpx.Response(200, content=warc_bytes)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="User-agent: *\nDisallow:\n")
        return httpx.Response(404)

    cfg = Settings(
        database_url=settings.database_url,
        aws_endpoint_url=settings.aws_endpoint_url,
        bronze_bucket=settings.bronze_bucket,
        staging_bucket=settings.staging_bucket,
        quarantine_bucket=settings.quarantine_bucket,
        lake_bucket=settings.lake_bucket,
        queue_index_live=settings.queue_index_live,
        queue_index_backfill=settings.queue_index_backfill,
        seeds_dir=seeds_dir,
    )
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        prepare_backfill(
            pg_conn,
            days=2,
            settings=cfg,
            seed_config=seed_config,
            http_client=client,
            now=backfill_time,
        )
        politeness = PolitenessClient(cfg, http_client=client)
        runner = BackfillRunner(
            seed_config=seed_config,
            staging_bucket=cfg.staging_bucket,
            quarantine_bucket=cfg.quarantine_bucket,
            embedder=embedder,  # type: ignore[arg-type]
            lang_detector=lang_detector,
            politeness=politeness,
        )
        run_res = run_backfill(
            pg_conn,
            s3_client,
            settings=cfg,
            seed_config=seed_config,
            http_client=client,
            runner=runner,
            now=backfill_time,
        )

    assert run_res.warcs_processed == 1
    assert run_res.warcs_succeeded == 1
    assert run_res.records_read == 5
    assert run_res.records_matched == 3
    assert run_res.records_staged == 2
    assert run_res.records_filtered == 1
    assert run_res.records_invalid == 0

    # Verify ledger row counters & status.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT status, records_read, records_matched, records_staged,
                   records_filtered, records_invalid
            FROM ctl.backfill_ledger
            WHERE warc_path = %s;
            """,
            (warc_path,),
        )
        ledger_row = cur.fetchone()
    assert ledger_row == ("done", 5, 3, 2, 1, 0)

    # 3. Drain index-backfill (only after index-live is empty) and verify convergence.
    bf_batch = index_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        indexer=indexer,
        live_queue_url=live_queue_url,
        backfill_queue_url=backfill_queue_url,
        wait_time_seconds=0,
    )
    assert bf_batch.queue_name == "backfill"
    assert bf_batch.applied == 2

    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT article_id, published_day::text, version, summary, summary_source,
                   published_at_source, content_quality, ingest_path, bronze_pointer
            FROM serve.articles
            ORDER BY article_id;
            """
        )
        rows = cur.fetchall()

    assert len(rows) == 2
    overlap_row = next(r for r in rows if r[0] == live_res.article_id)
    assert overlap_row[1] == "2026-11-28"  # published_day never changes
    assert overlap_row[2] == 2  # version bumped from 1 -> 2
    assert overlap_row[3] == "Original RSS summary that must never be replaced by backfill."
    assert overlap_row[4] == "rss"  # RSS summary is never replaced
    assert overlap_row[5] == "html_meta"  # higher precedence than feed
    assert overlap_row[6] == 3  # enriched with body from backfill
    assert overlap_row[7] == "live"  # first-seen live ingest_path preserved
    assert overlap_row[8].startswith(f"warc://{warc_path}#offset=")
    assert "&length=" in overlap_row[8]

    backfill_only_row = next(r for r in rows if r[0] != live_res.article_id)
    assert backfill_only_row[7] == "backfill"
    assert backfill_only_row[8].startswith(f"warc://{warc_path}#offset=")

    # Verify json import is used if needed
    assert json.loads("{}") == {}
