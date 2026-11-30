"""Unit tests for resumable CC-NEWS WARC backfill runner and ledger (D3, D6, TASK-41)."""

from __future__ import annotations

import gzip
import io
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from warcio.statusandheaders import StatusAndHeaders
from warcio.warcwriter import WARCWriter

from nse.backfill.cli import main as backfill_cli_main
from nse.backfill.ledger import (
    MAX_BACKFILL_ATTEMPTS,
    BackfillLedgerCounters,
    claim_next_warc,
    complete_warc,
    expire_exhausted_leases,
    fail_warc,
    renew_warc_lease,
)
from nse.backfill.runner import (
    BackfillRunner,
    build_warc_bronze_pointer,
    parse_content_type_header,
    parse_warc_date,
    run_backfill,
)
from nse.config import DEFAULT_USER_AGENT, Settings
from nse.contracts.reasons import FilteredReason, InvalidReason
from nse.contracts.snapshots import EMBEDDING_DIM
from nse.langid.detector import LangIdResult
from nse.politeness.client import PolitenessClient
from nse.seeds import load_seed_config
from nse.staging.keys import deserialize_snapshot


class _FakeTx:
    def __enter__(self) -> _FakeTx:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None


class _FakeLedgerCursor:
    def __init__(self, db: _FakeLedgerDB) -> None:
        self._db = db
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _FakeLedgerCursor:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        sql = " ".join(query.split())
        p: dict[str, Any] = params if isinstance(params, dict) else {}

        if "SET status = 'failed'" in sql and "WHERE status = 'running'" in sql:
            now = p["now"]
            max_attempts = p["max_attempts"]
            expired: list[tuple[Any, ...]] = []
            for row in self._db.ledger.values():
                if (
                    row["status"] == "running"
                    and row["lease_until"] is not None
                    and row["lease_until"] <= now
                    and row["attempts"] >= max_attempts
                ):
                    row["status"] = "failed"
                    row["lease_until"] = None
                    row["finished_at"] = now
                    row["last_error"] = row["last_error"] or "Lease expired after max attempts"
                    expired.append((row["warc_path"],))
            self._rows = expired
            return

        if "WITH candidate AS" in sql and "UPDATE ctl.backfill_ledger AS ledger" in sql:
            now = p["now"]
            lease_until = p["lease_until"]
            max_attempts = p["max_attempts"]
            candidates = [
                row
                for row in self._db.ledger.values()
                if row["attempts"] < max_attempts
                and (
                    row["status"] == "pending"
                    or (
                        row["status"] == "running"
                        and row["lease_until"] is not None
                        and row["lease_until"] <= now
                    )
                )
            ]
            candidates.sort(key=lambda r: (r["crawl_day"], r["warc_path"]))
            if not candidates:
                self._rows = []
                return
            chosen = candidates[0]
            chosen["status"] = "running"
            chosen["attempts"] += 1
            chosen["lease_until"] = lease_until
            if chosen["started_at"] is None:
                chosen["started_at"] = now
            chosen["finished_at"] = None
            self._rows = [self._db.row_tuple(chosen)]
            return

        if sql.startswith("UPDATE ctl.backfill_ledger SET lease_until = %(lease_until)s"):
            leased_row = self._db.ledger.get(p["warc_path"])
            if leased_row is not None and leased_row["status"] == "running":
                leased_row["lease_until"] = p["lease_until"]
                self._rows = [(leased_row["warc_path"],)]
            else:
                self._rows = []
            return

        if sql.startswith("UPDATE ctl.backfill_ledger SET status = 'done'"):
            done_row = self._db.ledger.get(p["warc_path"])
            if done_row is None:
                self._rows = []
                return
            done_row["status"] = "done"
            done_row["lease_until"] = None
            done_row["records_read"] = p["records_read"]
            done_row["records_matched"] = p["records_matched"]
            done_row["records_staged"] = p["records_staged"]
            done_row["records_filtered"] = p["records_filtered"]
            done_row["records_invalid"] = p["records_invalid"]
            done_row["last_error"] = None
            done_row["finished_at"] = p["now"]
            self._rows = [self._db.row_tuple(done_row)]
            return

        if "SET status = CASE WHEN attempts >= %(max_attempts)s THEN 'failed'" in sql:
            failed_row = self._db.ledger.get(p["warc_path"])
            if failed_row is None:
                self._rows = []
                return
            exhausted = failed_row["attempts"] >= p["max_attempts"]
            failed_row["status"] = "failed" if exhausted else "pending"
            failed_row["lease_until"] = None
            failed_row["last_error"] = p["last_error"]
            failed_row["finished_at"] = p["now"] if exhausted else None
            for col in (
                "records_read",
                "records_matched",
                "records_staged",
                "records_filtered",
                "records_invalid",
            ):
                if p.get(col) is not None:
                    failed_row[col] = p[col]
            self._rows = [self._db.row_tuple(failed_row)]
            return

        raise AssertionError(f"Unexpected SQL in fake ledger DB: {sql}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeInfo:
    transaction_status = 0


class _FakeLedgerDB:
    def __init__(self, rows: list[tuple[str, date]]) -> None:
        self.info = _FakeInfo()
        self.ledger: dict[str, dict[str, Any]] = {}
        for warc_path, crawl_day in rows:
            self.ledger[warc_path] = {
                "warc_path": warc_path,
                "crawl_day": crawl_day,
                "status": "pending",
                "attempts": 0,
                "lease_until": None,
                "records_read": None,
                "records_matched": None,
                "records_staged": None,
                "records_filtered": None,
                "records_invalid": None,
                "last_error": None,
                "started_at": None,
                "finished_at": None,
            }

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    def cursor(self) -> _FakeLedgerCursor:
        return _FakeLedgerCursor(self)

    @staticmethod
    def row_tuple(row: dict[str, Any]) -> tuple[Any, ...]:
        return (
            row["warc_path"],
            row["crawl_day"],
            row["status"],
            row["attempts"],
            row["lease_until"],
            row["records_read"],
            row["records_matched"],
            row["records_staged"],
            row["records_filtered"],
            row["records_invalid"],
            row["last_error"],
            row["started_at"],
            row["finished_at"],
        )


class _DummyEmbedder:
    embedding_model = "intfloat/multilingual-e5-small"

    def embed_passage(self, text: str) -> list[float]:
        assert text
        val = 1.0 / (EMBEDDING_DIM**0.5)
        return [val] * EMBEDDING_DIM


class _DummyLangDetector:
    def predict_language(self, _text: str) -> tuple[str | None, float]:
        return ("en", 0.99)


class _DummyS3:
    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, **kwargs: Any) -> dict[str, Any]:
        self.objects[(kwargs["Bucket"], kwargs["Key"])] = kwargs["Body"]
        return {"ETag": '"test"'}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}


def _make_seed_config(tmp_path: Path) -> Any:
    seeds_dir = tmp_path / "seeds"
    seeds_dir.mkdir(exist_ok=True)
    (seeds_dir / "languages.yaml").write_text(
        "languages:\n  en:\n    base: english\n    unaccent: true\n"
        "    ts_config: english_unaccent\n",
        encoding="utf-8",
    )
    (seeds_dir / "publishers.yaml").write_text(
        """
publishers:
  - id: example-news
    name: Example News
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
    return load_seed_config(seeds_dir)


def _article_html(
    *,
    title: str,
    published_iso: str,
    body_text: str,
    description: str = "Publisher meta description for the article.",
    encoding: str = "utf-8",
    meta_charset: str | None = None,
) -> bytes:
    meta_tag = f'<meta charset="{meta_charset}">' if meta_charset else ""
    html = (
        f"<!doctype html><html><head>{meta_tag}"
        f"<title>{title}</title>"
        f'<meta name="description" content="{description}">'
        f'<meta property="article:published_time" content="{published_iso}">'
        f"</head><body><article><h1>{title}</h1><p>{body_text}</p></article></body></html>"
    )
    return html.encode(encoding)


def _build_warc_fixture(records: list[dict[str, Any]]) -> bytes:
    buf = io.BytesIO()
    writer = WARCWriter(buf, gzip=True)
    for spec in records:
        rec_type = spec["rec_type"]
        if rec_type == "warcinfo":
            rec = writer.create_warc_record(
                "urn:uuid:00000000-0000-0000-0000-000000000001",
                "warcinfo",
                payload=io.BytesIO(b"software: warcio-test\r\n"),
                warc_headers_dict={"WARC-Date": spec["warc_date"]},
            )
            writer.write_record(rec)
            continue

        if rec_type == "request":
            req_headers = StatusAndHeaders(
                "GET /news/1 HTTP/1.1",
                [("Host", "www.example.org")],
                protocol="HTTP/1.1",
                is_http_request=True,
            )
            rec = writer.create_warc_record(
                spec["url"],
                "request",
                payload=io.BytesIO(b""),
                http_headers=req_headers,
                warc_headers_dict={"WARC-Date": spec["warc_date"]},
            )
            writer.write_record(rec)
            continue

        payload_bytes: bytes = spec["body"]
        headers_list = list(spec.get("http_headers", []))
        if spec.get("gzip_content_encoding"):
            payload_bytes = gzip.compress(payload_bytes)
            headers_list.append(("Content-Encoding", "gzip"))
        headers_list.append(("Content-Length", str(len(payload_bytes))))
        http_headers = StatusAndHeaders(
            spec.get("status", "200 OK"),
            headers_list,
            protocol="HTTP/1.1",
        )
        rec = writer.create_warc_record(
            spec["url"],
            "response",
            payload=io.BytesIO(payload_bytes),
            http_headers=http_headers,
            warc_headers_dict={"WARC-Date": spec["warc_date"]},
        )
        writer.write_record(rec)
    return buf.getvalue()


def test_ledger_leases_retries_exhaustion_and_counters() -> None:
    warc_a = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261128000000-00001.warc.gz"
    warc_b = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00002.warc.gz"
    db = _FakeLedgerDB([(warc_a, date(2026, 11, 28)), (warc_b, date(2026, 11, 29))])
    t0 = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)

    # Attempt 1 on warc_a: claim and let lease expire without completing.
    claimed1 = claim_next_warc(db, now=t0, lease_seconds=60)  # type: ignore[arg-type]
    assert claimed1 is not None
    assert claimed1.warc_path == warc_a
    assert claimed1.status == "running"
    assert claimed1.attempts == 1

    # Before lease expiry, next claim moves to warc_b.
    claimed_b = claim_next_warc(db, now=t0 + timedelta(seconds=30), lease_seconds=60)  # type: ignore[arg-type]
    assert claimed_b is not None
    assert claimed_b.warc_path == warc_b
    complete_warc(
        db,  # type: ignore[arg-type]
        warc_b,
        counters=BackfillLedgerCounters(
            records_read=10,
            records_matched=2,
            records_staged=1,
            records_filtered=1,
            records_invalid=0,
        ),
        now=t0 + timedelta(seconds=40),
    )
    assert db.ledger[warc_b]["status"] == "done"
    assert db.ledger[warc_b]["records_read"] == 10
    assert db.ledger[warc_b]["records_staged"] == 1

    # After lease expiry on warc_a, it becomes claimable again (attempts 2..5).
    assert renew_warc_lease(db, warc_a, now=t0 + timedelta(seconds=50)) is True  # type: ignore[arg-type]
    t_expired = t0 + timedelta(seconds=1200)
    for expected_attempt in range(2, MAX_BACKFILL_ATTEMPTS + 1):
        reclaimed = claim_next_warc(db, now=t_expired, lease_seconds=60)  # type: ignore[arg-type]
        assert reclaimed is not None
        assert reclaimed.warc_path == warc_a
        assert reclaimed.attempts == expected_attempt
        failed = fail_warc(
            db,  # type: ignore[arg-type]
            warc_a,
            error=f"boom {expected_attempt}",
            now=t_expired + timedelta(seconds=10),
        )
        if expected_attempt < MAX_BACKFILL_ATTEMPTS:
            assert failed.status == "pending"
        else:
            assert failed.status == "failed"
        t_expired += timedelta(seconds=120)

    # After 5 attempts, warc_a is never claimed again.
    assert claim_next_warc(db, now=t_expired, lease_seconds=60) is None  # type: ignore[arg-type]

    # Also verify an expired running lease that already reached 5 attempts is marked failed.
    db.ledger[warc_a]["status"] = "running"
    db.ledger[warc_a]["lease_until"] = t_expired - timedelta(seconds=1)
    assert expire_exhausted_leases(db, now=t_expired) == 1  # type: ignore[arg-type]
    assert db.ledger[warc_a]["status"] == "failed"


def test_warc_bronze_pointer_and_header_parsers() -> None:
    ptr = build_warc_bronze_pointer(
        "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz",
        offset=1024,
        length=4096,
    )
    assert ptr == (
        "warc://crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz"
        "#offset=1024&length=4096"
    )
    assert parse_content_type_header("text/html; charset=ISO-8859-1") == (
        "text/html",
        "iso-8859-1",
    )
    assert parse_warc_date("2026-11-29T12:00:00Z") == datetime(2026, 11, 29, 12, 0, tzinfo=UTC)


def test_d3_warc_stream_filtering_gzip_cp1252_and_stale_in_crawl(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_config = _make_seed_config(tmp_path)
    s3 = _DummyS3()
    politeness = PolitenessClient(
        Settings(seeds_dir=tmp_path / "seeds"),
        http_client=httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(404))),
    )
    runner = BackfillRunner(
        seed_config=seed_config,
        staging_bucket="nse-staging",
        quarantine_bucket="nse-quarantine",
        embedder=_DummyEmbedder(),  # type: ignore[arg-type]
        lang_detector=_DummyLangDetector(),
        politeness=politeness,
    )

    long_body = (
        "European markets reacted calmly on Monday after central bank officials "
        "released updated inflation projections across the eurozone and confirmed "
        "that liquidity facilities remain steady through the end of the quarter. "
    ) * 3

    # Record 1: non-response warcinfo -> skipped
    # Record 2: non-response request -> skipped
    # Record 3: non-seed host -> skipped BEFORE any URL normalization or extraction
    # Record 4: seed host disallowed path (/sport/) -> skipped BEFORE any extraction
    # Record 5: seed host /news/ non-200 (404) -> skipped
    # Record 6: seed host /news/ valid gzip + mislabelled ISO-8859-1 (windows-1252 bytes) -> staged
    # Record 7: seed host /news/ stale (>30d before WARC-Date) -> filtered stale_in_crawl
    cp1252_title = "Market\u2019s Euro \u20ac Outlook"
    cp1252_body = f"It\u2019s valued at \u20ac100m. {long_body}"
    warc_bytes = _build_warc_fixture(
        [
            {"rec_type": "warcinfo", "warc_date": "2026-11-29T10:00:00Z"},
            {
                "rec_type": "request",
                "url": "https://www.example.org/news/1",
                "warc_date": "2026-11-29T10:00:01Z",
            },
            {
                "rec_type": "response",
                "url": "https://unrelated.other.com/article/99",
                "warc_date": "2026-11-29T10:00:02Z",
                "http_headers": [("Content-Type", "text/html; charset=utf-8")],
                "body": b"<html><body>ignored</body></html>",
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/sport/match-1",
                "warc_date": "2026-11-29T10:00:03Z",
                "http_headers": [("Content-Type", "text/html; charset=utf-8")],
                "body": b"<html><body>ignored sport</body></html>",
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/news/missing",
                "warc_date": "2026-11-29T10:00:04Z",
                "status": "404 Not Found",
                "http_headers": [("Content-Type", "text/html; charset=utf-8")],
                "body": b"<html><body>Not Found</body></html>",
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/news/cp1252-story?utm_source=cc",
                "warc_date": "2026-11-29T10:00:05Z",
                "http_headers": [("Content-Type", "text/html; charset=ISO-8859-1")],
                "gzip_content_encoding": True,
                "body": _article_html(
                    title=cp1252_title,
                    published_iso="2026-11-28T08:00:00Z",
                    body_text=cp1252_body,
                    encoding="cp1252",
                    meta_charset="ISO-8859-1",
                ),
            },
            {
                "rec_type": "response",
                "url": "https://www.example.org/news/old-story",
                "warc_date": "2026-11-29T10:00:06Z",
                "http_headers": [("Content-Type", "text/html; charset=utf-8")],
                "body": _article_html(
                    title="Old Archive Article",
                    published_iso="2026-10-15T08:00:00Z",  # 45 days before WARC-Date
                    body_text=long_body,
                ),
            },
        ]
    )

    import nse.backfill.runner as runner_mod
    import nse.extraction as extraction_mod

    extracted_urls: list[str] = []
    real_extract = extraction_mod.extract_article

    def spy_extract(raw_html: bytes | str, **kwargs: Any) -> Any:
        extracted_urls.append(str(kwargs.get("url")))
        return real_extract(raw_html, **kwargs)

    monkeypatch.setattr(runner_mod, "extract_article", spy_extract)
    monkeypatch.setattr(runner_mod, "ensure_connection_idle", lambda _c: None)
    monkeypatch.setattr(runner_mod, "assert_no_open_transaction", lambda _c: None)
    monkeypatch.setattr(
        politeness,
        "check_robots",
        lambda _c, _u, **_kw: type("RobotsRes", (), {"allowed": True})(),
    )
    monkeypatch.setattr(
        runner_mod,
        "filter_backfill_record_if_blocked",
        lambda *_a, **_kw: type("Blk", (), {"blocked": False})(),
    )
    monkeypatch.setattr(runner_mod, "is_tdm_reserved", lambda *_a, **_kw: False)
    monkeypatch.setattr(runner_mod, "record_lang_check", lambda *_a, **_kw: None)
    monkeypatch.setattr(runner_mod, "record_page_extraction_outcome", lambda *_a, **_kw: None)
    monkeypatch.setattr(runner_mod, "record_staged_quality_metrics", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        runner_mod,
        "identify_language",
        lambda **_kw: LangIdResult(
            lang="en",
            lang_confidence=0.99,
            lang_source="detected",
            accepted=True,
            detected_lang="en",
            detected_confidence=0.99,
            declared_lang="en",
            seed_lang="en",
            lang_disagreement=False,
            text_length=500,
            filtered_reason=None,
        ),
    )

    filtered_reasons: list[FilteredReason] = []

    def fake_route_filtered(_c: Any, **kw: Any) -> Any:
        filtered_reasons.append(kw["reason"])
        return type("Routed", (), {"outcome_key": "k"})()

    monkeypatch.setattr(runner_mod, "route_filtered_outcome", fake_route_filtered)

    staged_calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        runner_mod,
        "resolve_or_create_article_identity",
        lambda _c, *, raw_url, source_id, first_seen_at: type(
            "Id",
            (),
            {
                "article_id": "a" * 64,
                "normalized_url": raw_url,
                "alias_hash": "b" * 64,
                "published_day": first_seen_at.date(),
                "first_seen_at": first_seen_at,
                "is_new": True,
            },
        )(),
    )
    monkeypatch.setattr(runner_mod, "_load_registry_state", lambda _c, _id: (None, None, None))
    monkeypatch.setattr(
        runner_mod,
        "_register_phase2_aliases_and_resolve_collisions",
        lambda _c, *, article_id, raw_url, final_url, canonical_url, now: (article_id, [], []),
    )

    def fake_stage_snapshot(_c: Any, s3_client: Any, **kw: Any) -> Any:
        snap = kw["build_snapshot"](1)
        staged_calls.append({"path": kw["path"], "snapshot": snap})
        key = f"staging/v1/path={kw['path']}/dt=2026-11-29/hour=10/{kw['article_id']}-1.json.gz"
        s3_client.put_object(Bucket=kw["bucket"], Key=key, Body=b"{}")
        return type("Staged", (), {"version": 1, "staging_key": key})()

    monkeypatch.setattr(runner_mod, "stage_snapshot", fake_stage_snapshot)

    warc_path = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz"
    counters = runner.process_warc_stream(
        object(),  # type: ignore[arg-type]
        s3,
        warc_path=warc_path,
        stream=io.BytesIO(warc_bytes),
        now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
    )

    assert counters.records_read == 7
    assert counters.records_matched == 3  # missing (404), cp1252-story, old-story
    assert counters.records_staged == 1
    assert counters.records_filtered == 1
    assert counters.records_invalid == 0

    # Non-seed host & disallowed path were never passed to extract_article.
    assert extracted_urls == [
        "https://www.example.org/news/cp1252-story",
        "https://www.example.org/news/old-story",
    ]
    assert filtered_reasons == [FilteredReason.STALE_IN_CRAWL]

    assert len(staged_calls) == 1
    assert staged_calls[0]["path"] == "backfill"
    snap = staged_calls[0]["snapshot"]
    assert snap.ingest_path == "backfill"
    assert snap.bronze_pointer.startswith(f"warc://{warc_path}#offset=")
    assert "&length=" in snap.bronze_pointer
    assert "€" in (snap.body_text or "")
    assert "\u2019" in (snap.title or "")


def test_run_backfill_streams_over_https_and_cli_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed_config = _make_seed_config(tmp_path)
    warc_path = "crawl-data/CC-NEWS/2026/11/CC-NEWS-20261129000000-00001.warc.gz"
    db = _FakeLedgerDB([(warc_path, date(2026, 11, 29))])
    s3 = _DummyS3()

    warc_bytes = _build_warc_fixture(
        [
            {"rec_type": "warcinfo", "warc_date": "2026-11-29T10:00:00Z"},
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.scheme == "https"
        assert request.headers.get("User-Agent") == DEFAULT_USER_AGENT
        assert request.url.path == f"/{warc_path}"
        return httpx.Response(200, content=warc_bytes)

    import nse.backfill.runner as runner_mod

    monkeypatch.setattr(runner_mod, "ensure_connection_idle", lambda _c: None)
    import nse.backfill.ledger as ledger_mod

    monkeypatch.setattr(ledger_mod, "ensure_connection_idle", lambda _c: None)

    settings = Settings(seeds_dir=tmp_path / "seeds")
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        runner = BackfillRunner(
            seed_config=seed_config,
            staging_bucket=settings.staging_bucket,
            quarantine_bucket=settings.quarantine_bucket,
            embedder=_DummyEmbedder(),  # type: ignore[arg-type]
            lang_detector=_DummyLangDetector(),
            politeness=PolitenessClient(settings, http_client=client),
        )
        res = run_backfill(
            db,  # type: ignore[arg-type]
            s3,
            settings=settings,
            seed_config=seed_config,
            http_client=client,
            runner=runner,
            now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
        )

    assert res.warcs_processed == 1
    assert res.warcs_succeeded == 1
    assert res.warcs_failed == 0
    assert res.records_read == 1
    assert db.ledger[warc_path]["status"] == "done"

    # CLI `run --json`
    import psycopg

    import nse.backfill.cli as backfill_cli_mod

    class _DummyConn:
        def __enter__(self) -> _DummyConn:
            return self

        def __exit__(self, *_a: Any) -> None:
            return None

    monkeypatch.setattr(psycopg, "connect", lambda _u: _DummyConn())
    monkeypatch.setattr(backfill_cli_mod, "create_s3_client", lambda _s: s3)
    monkeypatch.setattr(backfill_cli_mod, "run_backfill", lambda *_a, **_kw: res)
    rc = backfill_cli_main(["run", "--max-warcs", "1", "--json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["warcs_succeeded"] == 1
    assert backfill_cli_main(["run", "--max-warcs", "0"]) == 2

    # Verify InvalidReason / deserialize_snapshot imports are exercised
    assert InvalidReason.EMPTY_EXTRACTION.value == "empty_extraction"
    assert deserialize_snapshot is not None
