"""Offline unit tests for article-fetcher, blocklist lookup, deferral, and policy gates."""

from __future__ import annotations

import gzip
import hashlib
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx
import psycopg
import pytest

import nse.cli as root_cli
from nse.config import DEFAULT_USER_AGENT
from nse.contracts.messages import ArticleFetchMessage, ProcessMessage
from nse.contracts.reasons import FilteredReason
from nse.db.blocklist import add_blocklist_entry, is_blocked
from nse.politeness.state import BREAKER_OPEN_DURATION, MIN_CRAWL_DELAY_SECONDS
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.workers.article_fetcher import (
    MAX_DEFERRALS,
    ArticleFetcher,
    fetch_sqs_once,
    parse_http_charset,
)

T0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
FETCH_QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/nse-article-fetch"
PROCESS_QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/nse-process"
BRONZE_BUCKET = "nse-bronze"


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english", unaccent=True)},
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["www.bbc.co.uk", "www.bbc.com"],
                article_path_allow=["^/news/"],
            )
        ],
    )


class _InMemoryFetcherDB:
    """In-memory fake psycopg connection supporting host_state, blocklist, and article_registry."""

    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.hosts: dict[str, dict[str, Any]] = {}
        self.blocklist: dict[tuple[str, str], str | None] = {}
        self.registry: dict[str, dict[str, Any]] = {}
        self.reason_counts: dict[tuple[date, str, str, str], int] = {}
        self.outcome_log: dict[str, dict[str, Any]] = {}

    def transaction(self) -> _InMemoryFetcherDB:
        return self

    def __enter__(self) -> _InMemoryFetcherDB:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _InMemoryFetcherCursor:
        return _InMemoryFetcherCursor(self)


def _host_row_tuple(row: dict[str, Any]) -> tuple[Any, ...]:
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


class _InMemoryFetcherCursor:
    def __init__(self, db: _InMemoryFetcherDB) -> None:
        self._db = db
        self._one: tuple[Any, ...] | None = None

    def __enter__(self) -> _InMemoryFetcherCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        sql_norm = " ".join(query.split()).upper()
        self._one = None

        if sql_norm.startswith("INSERT INTO CTL.BLOCKLIST"):
            kind, value, reason = params
            self._db.blocklist[(str(kind), str(value))] = reason
            return

        if "FROM CTL.BLOCKLIST" in sql_norm:
            if len(params) == 2:
                hosts, url = params
                if ("url", str(url)) in self._db.blocklist:
                    self._one = (1,)
                    return
                for h in hosts:
                    if ("host", str(h)) in self._db.blocklist:
                        self._one = (1,)
                        return
            else:
                (hosts,) = params
                for h in hosts:
                    if ("host", str(h)) in self._db.blocklist:
                        self._one = (1,)
                        return
            return

        if sql_norm.startswith("INSERT INTO OPS.REASON_COUNTS"):
            target_day, outcome_kind, reason_code, source_id, delta = params
            rkey = (target_day, outcome_kind, reason_code, source_id)
            self._db.reason_counts[rkey] = self._db.reason_counts.get(rkey, 0) + delta
            return

        if sql_norm.startswith("INSERT INTO OPS.OUTCOME_LOG"):
            outcome_key = str(params[0])
            self._db.outcome_log.setdefault(
                outcome_key,
                {
                    "outcome_key": outcome_key,
                    "outcome_kind": params[4],
                    "reason_code": params[5],
                    "stage": params[6],
                },
            )
            return

        if sql_norm.startswith("UPDATE CTL.ARTICLE_REGISTRY SET PHASE2_STATE = 'SKIPPED'"):
            (article_id,) = params
            reg = self._db.registry.get(str(article_id))
            if reg is not None and reg.get("phase2_state") in ("pending", "enqueued"):
                reg["phase2_state"] = "skipped"
            return

        # Host state queries use dict parameters
        p: dict[str, Any] = params or {}
        if sql_norm.startswith("INSERT INTO CTL.HOST_STATE"):
            host = str(p["host"])
            if host not in self._db.hosts:
                ref_now = p.get("now") or T0
                self._db.hosts[host] = {
                    "host": host,
                    "robots_txt": None,
                    "robots_fetched_at": None,
                    "robots_expires_at": None,
                    "crawl_delay_s": MIN_CRAWL_DELAY_SECONDS,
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

        if "INSERT INTO OPS.EMITTED_LOG" in sql_norm:
            self._one = None
            return
        if "UPDATE OPS.EMITTED_LOG" in sql_norm:
            self._one = (params[2],) if params else None
            return

        host = str(p["host"])
        row = self._db.hosts.get(host)

        if "SELECT NEXT_ALLOWED_AT, BREAKER_OPEN_UNTIL, CRAWL_DELAY_S" in sql_norm:
            if row is not None:
                ref_now = p.get("now") or T0
                self._one = (
                    row["next_allowed_at"],
                    row["breaker_open_until"],
                    row["crawl_delay_s"],
                    ref_now,
                )
            return

        if sql_norm.startswith("SELECT ") and "FROM CTL.HOST_STATE" in sql_norm:
            if row is not None:
                self._one = _host_row_tuple(row)
            return

        if row is None:
            return

        if "SET ROBOTS_TXT =" in sql_norm:
            row["robots_txt"] = p["robots_txt"]
            row["robots_fetched_at"] = p["fetched_at"]
            row["robots_expires_at"] = p["expires_at"]
            row["crawl_delay_s"] = p["crawl_delay_s"]
            row["updated_at"] = p["fetched_at"]
            self._one = _host_row_tuple(row)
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
            self._one = _host_row_tuple(row)
            return

        if "SET TDM_RESERVED = TRUE" in sql_norm:
            row["tdm_reserved"] = True
            row["tdm_checked_at"] = p["checked_at"]
            row["tdm_source"] = p["source"]
            row["updated_at"] = p["checked_at"]
            return

        if "SET NEXT_ALLOWED_AT =" in sql_norm and "RETURNING HOST, NEXT_ALLOWED_AT" in sql_norm:
            ref_now = p.get("now") or T0
            breaker_until = row["breaker_open_until"]
            breaker_ok = breaker_until is None or breaker_until <= ref_now
            if row["next_allowed_at"] <= ref_now and breaker_ok:
                delay = max(float(row["crawl_delay_s"]), MIN_CRAWL_DELAY_SECONDS)
                row["next_allowed_at"] = ref_now + timedelta(seconds=delay)
                row["last_claimed_at"] = ref_now
                row["updated_at"] = ref_now
                self._one = (row["host"], row["next_allowed_at"], row["crawl_delay_s"])
            return

        if "SET CONSECUTIVE_FAILURES = 0" in sql_norm:
            ref_now = p["now"]
            row["consecutive_failures"] = 0
            if row["breaker_open_until"] is not None and row["breaker_open_until"] <= ref_now:
                row["breaker_open_until"] = None
            row["updated_at"] = ref_now
            self._one = _host_row_tuple(row)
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
            self._one = _host_row_tuple(row)
            return

        raise AssertionError(f"Unexpected SQL in fake fetcher DB: {query}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._one


class _FakeS3:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = "gzip",
    ) -> dict[str, Any]:
        self.puts.append(
            {
                "Bucket": Bucket,
                "Key": Key,
                "Body": Body,
                "ContentType": ContentType,
                "ContentEncoding": ContentEncoding,
            }
        )
        return {"ETag": '"etag"'}


class _FakeSQS:
    def __init__(self) -> None:
        self.queues: dict[str, list[dict[str, Any]]] = {
            FETCH_QUEUE_URL: [],
            PROCESS_QUEUE_URL: [],
        }
        self.sent: list[dict[str, Any]] = []
        self.deleted: list[tuple[str, str]] = []
        self.ops: list[tuple[str, str]] = []
        self._seq = 0

    def enqueue(self, queue_url: str, msg: ArticleFetchMessage) -> str:
        self._seq += 1
        receipt = f"rcpt-{self._seq}"
        self.queues[queue_url].append(
            {
                "MessageId": f"msg-{self._seq}",
                "ReceiptHandle": receipt,
                "Body": msg.model_dump_json(),
            }
        )
        return receipt

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int,
        WaitTimeSeconds: int,
    ) -> dict[str, Any]:
        del WaitTimeSeconds
        batch = self.queues[QueueUrl][:MaxNumberOfMessages]
        self.queues[QueueUrl] = self.queues[QueueUrl][MaxNumberOfMessages:]
        return {"Messages": batch}

    def send_message(
        self,
        *,
        QueueUrl: str,
        MessageBody: str,
        DelaySeconds: int = 0,
    ) -> dict[str, Any]:
        self.ops.append(("send", QueueUrl))
        self.sent.append(
            {
                "QueueUrl": QueueUrl,
                "MessageBody": MessageBody,
                "DelaySeconds": DelaySeconds,
            }
        )
        self._seq += 1
        self.queues.setdefault(QueueUrl, []).append(
            {
                "MessageId": f"msg-{self._seq}",
                "ReceiptHandle": f"rcpt-{self._seq}",
                "Body": MessageBody,
                "DelaySeconds": DelaySeconds,
            }
        )
        return {"MessageId": f"msg-{self._seq}"}

    def delete_message(
        self,
        *,
        QueueUrl: str,
        ReceiptHandle: str,
    ) -> dict[str, Any]:
        self.ops.append(("delete", QueueUrl))
        self.deleted.append((QueueUrl, ReceiptHandle))
        return {}


def _mock_http(
    routes: dict[str, tuple[int, bytes | str, dict[str, str]] | Exception],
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
        if status in (301, 302, 307, 308) and "location" in {k.lower() for k in headers}:
            return httpx.Response(status, headers=headers, request=request)
        if isinstance(body, bytes):
            return httpx.Response(status, content=body, headers=headers, request=request)
        return httpx.Response(status, text=body, headers=headers, request=request)

    return httpx.Client(transport=httpx.MockTransport(_handler), follow_redirects=True)


def _fetch_message(
    *,
    article_id: str = "art-123",
    raw_url: str = "https://www.bbc.co.uk/news/story-1",
    source_id: str = "bbc-news",
    host: str = "www.bbc.co.uk",
    deferral_count: int = 0,
) -> ArticleFetchMessage:
    return ArticleFetchMessage(
        article_id=article_id,
        raw_url=raw_url,
        source_id=source_id,
        host=host,
        deferral_count=deferral_count,
        recheck=False,
        enqueued_at=T0,
        emitted_key=f"outbox:{article_id}:0",
    )


def test_parse_http_charset() -> None:
    assert parse_http_charset(None) is None
    assert parse_http_charset("") is None
    assert parse_http_charset("text/html") is None
    assert parse_http_charset("text/html; charset=UTF-8") == "utf-8"
    assert parse_http_charset('text/html; CHARSET="ISO-8859-1"') == "iso-8859-1"
    assert parse_http_charset("application/xhtml+xml; charset='windows-1252'; q=0.9") == (
        "windows-1252"
    )


def test_is_blocked_normalizes_urls_hosts_and_publisher_hosts() -> None:
    db = _InMemoryFetcherDB()
    add_blocklist_entry(db, "host", "WWW.BBC.CO.UK.", reason="takedown")  # type: ignore[arg-type]
    add_blocklist_entry(
        db,  # type: ignore[arg-type]
        "url",
        "HTTPS://Example.COM:443/news/bad?utm_source=x&b=2&a=1#frag",
        reason="gdpr",
    )

    assert is_blocked(db, "https://www.bbc.co.uk/news/1") is True  # type: ignore[arg-type]
    assert (
        is_blocked(
            db,  # type: ignore[arg-type]
            "https://www.bbc.com/news/1",
            publisher_hosts=["www.bbc.co.uk", "www.bbc.com"],
        )
        is True
    )
    assert (
        is_blocked(db, "https://example.com/news/bad?a=1&b=2")  # type: ignore[arg-type]
        is True
    )
    assert (
        is_blocked(db, "https://example.com/news/good")  # type: ignore[arg-type]
        is False
    )


def test_fetch_success_archives_bronze_and_emits_process_message() -> None:
    db = _InMemoryFetcherDB()
    s3 = _FakeS3()
    sqs = _FakeSQS()
    calls: list[tuple[str, str | None]] = []
    html_bytes = b"<html><body><h1>Article Headline</h1><p>Body copy.</p></body></html>"

    http = _mock_http(
        {
            "https://www.bbc.co.uk/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
            "https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {}),
            "https://www.bbc.co.uk/news/story-1": (
                301,
                "",
                {"Location": "https://www.bbc.com/news/story-1-canonical"},
            ),
            "https://www.bbc.com/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
            "https://www.bbc.com/.well-known/tdmrep.json": (404, "", {}),
            "https://www.bbc.com/news/story-1-canonical": (
                200,
                html_bytes,
                {"Content-Type": "text/html; charset=UTF-8"},
            ),
        },
        calls=calls,
    )

    msg = _fetch_message()
    sqs.enqueue(FETCH_QUEUE_URL, msg)

    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )

    assert batch.received == 1
    assert batch.fetched == 1
    result = batch.results[0]
    assert result.status == "fetched"
    assert result.final_url == "https://www.bbc.com/news/story-1-canonical"

    expected_sha = hashlib.sha256(html_bytes).hexdigest()
    expected_key = f"bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/{expected_sha}.gz"
    assert result.bronze_key == expected_key
    assert result.bronze_pointer == f"s3://{BRONZE_BUCKET}/{expected_key}"

    assert len(s3.puts) == 1
    put = s3.puts[0]
    assert put["Bucket"] == BRONZE_BUCKET
    assert put["Key"] == expected_key
    assert put["ContentType"] == "text/html"
    assert put["ContentEncoding"] == "gzip"
    assert gzip.decompress(put["Body"]) == html_bytes

    process_msgs = sqs.queues[PROCESS_QUEUE_URL]
    assert len(process_msgs) == 1
    emitted = ProcessMessage.model_validate_json(process_msgs[0]["Body"])
    assert emitted.kind == "article_page"
    assert emitted.article_id == "art-123"
    assert emitted.source_id == "bbc-news"
    assert emitted.raw_url == "https://www.bbc.co.uk/news/story-1"
    assert emitted.final_url == "https://www.bbc.com/news/story-1-canonical"
    assert emitted.bronze_pointer == f"s3://{BRONZE_BUCKET}/{expected_key}"
    assert emitted.http_status == 200
    assert emitted.content_type == "text/html; charset=UTF-8"
    assert emitted.http_charset == "utf-8"
    assert emitted.fetched_at == T0

    # Original SQS message deleted
    assert len(sqs.deleted) == 1
    assert sqs.deleted[0][0] == FETCH_QUEUE_URL

    # User-Agent sent on article GET
    article_calls = [c for c in calls if "story-1" in c[0]]
    assert len(article_calls) >= 1
    assert all(ua == DEFAULT_USER_AGENT for _, ua in article_calls)


def test_slot_busy_defers_with_capped_delay_and_deletes_original() -> None:
    db = _InMemoryFetcherDB()
    # Host slot busy for another 2000s -> DelaySeconds must clamp to 900
    db.hosts["www.bbc.co.uk"] = {
        "host": "www.bbc.co.uk",
        "robots_txt": "User-agent: *\nAllow: /\n",
        "robots_fetched_at": T0,
        "robots_expires_at": T0 + timedelta(hours=24),
        "crawl_delay_s": 5.0,
        "tdm_reserved": False,
        "tdm_checked_at": T0,
        "tdm_expires_at": T0 + timedelta(hours=24),
        "tdm_source": "none",
        "tdmrep_json": "",
        "next_allowed_at": T0 + timedelta(seconds=2000),
        "last_claimed_at": T0 - timedelta(seconds=5),
        "consecutive_failures": 0,
        "breaker_open_until": None,
        "updated_at": T0,
    }
    s3 = _FakeS3()
    sqs = _FakeSQS()
    calls: list[tuple[str, str | None]] = []
    http = _mock_http({}, calls=calls)

    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message(deferral_count=2))

    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )

    assert batch.deferred == 1
    assert batch.results[0].deferral_count == 3
    assert batch.results[0].delay_seconds == 900
    assert calls == []
    assert s3.puts == []
    assert len(sqs.queues[PROCESS_QUEUE_URL]) == 0

    # Send happened before delete, with DelaySeconds=900 and deferral_count=3
    assert sqs.ops == [("send", FETCH_QUEUE_URL), ("delete", FETCH_QUEUE_URL)]
    assert sqs.sent[0]["DelaySeconds"] == 900
    deferred = ArticleFetchMessage.model_validate_json(sqs.sent[0]["MessageBody"])
    assert deferred.deferral_count == 3
    assert deferred.article_id == "art-123"


def test_13th_deferral_drops_with_host_budget_exceeded_without_fetching() -> None:
    db = _InMemoryFetcherDB()
    db.registry["art-123"] = {"phase2_state": "enqueued"}
    db.hosts["www.bbc.co.uk"] = {
        "host": "www.bbc.co.uk",
        "robots_txt": "User-agent: *\nAllow: /\n",
        "robots_fetched_at": T0,
        "robots_expires_at": T0 + timedelta(hours=24),
        "crawl_delay_s": 5.0,
        "tdm_reserved": False,
        "tdm_checked_at": T0,
        "tdm_expires_at": T0 + timedelta(hours=24),
        "tdm_source": "none",
        "tdmrep_json": "",
        "next_allowed_at": T0 + timedelta(seconds=10),
        "last_claimed_at": T0,
        "consecutive_failures": 0,
        "breaker_open_until": None,
        "updated_at": T0,
    }
    s3 = _FakeS3()
    sqs = _FakeSQS()
    calls: list[tuple[str, str | None]] = []
    http = _mock_http({}, calls=calls)

    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message(deferral_count=MAX_DEFERRALS))

    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )

    assert batch.filtered == 1
    assert batch.results[0].reason == FilteredReason.HOST_BUDGET_EXCEEDED
    assert calls == []
    assert s3.puts == []
    assert sqs.sent == []
    assert len(sqs.deleted) == 1
    assert db.registry["art-123"]["phase2_state"] == "skipped"


def test_policy_gates_never_fetch_blocked_tdm_robots_or_breaker_open() -> None:
    # 1. Blocklisted host & URL
    for block_kind, block_val in [
        ("host", "www.bbc.co.uk"),
        ("url", "https://www.bbc.co.uk/news/story-1"),
    ]:
        db = _InMemoryFetcherDB()
        db.registry["art-123"] = {"phase2_state": "enqueued"}
        add_blocklist_entry(db, block_kind, block_val, reason="takedown")  # type: ignore[arg-type]
        s3 = _FakeS3()
        sqs = _FakeSQS()
        calls: list[tuple[str, str | None]] = []
        http = _mock_http(
            {"https://www.bbc.co.uk/news/story-1": (200, "<html></html>", {})},
            calls=calls,
        )
        sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())
        with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
            batch = fetch_sqs_once(
                db,  # type: ignore[arg-type]
                s3,
                sqs,
                fetcher=fetcher,
                fetch_queue_url=FETCH_QUEUE_URL,
                process_queue_url=PROCESS_QUEUE_URL,
                bronze_bucket=BRONZE_BUCKET,
                now=T0,
            )
        assert batch.filtered == 1
        assert batch.results[0].reason == FilteredReason.BLOCKED
        assert calls == []
        assert s3.puts == []
        assert len(sqs.deleted) == 1
        assert db.registry["art-123"]["phase2_state"] == "skipped"

    # 2. Well-known TDM opt-out
    db = _InMemoryFetcherDB()
    calls = []
    http = _mock_http(
        {
            "https://www.bbc.co.uk/.well-known/tdmrep.json": (
                200,
                '[{"location": "/", "tdm-reservation": 1}]',
                {},
            ),
            "https://www.bbc.co.uk/news/story-1": (200, "<html></html>", {}),
        },
        calls=calls,
    )
    sqs = _FakeSQS()
    s3 = _FakeS3()
    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())
    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )
    assert batch.filtered == 1
    assert batch.results[0].reason == FilteredReason.TDM_OPT_OUT
    assert not any("story-1" in c[0] for c in calls)
    assert s3.puts == []
    assert len(sqs.deleted) == 1

    # 3. robots.txt disallow
    db = _InMemoryFetcherDB()
    calls = []
    http = _mock_http(
        {
            "https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {}),
            "https://www.bbc.co.uk/robots.txt": (200, "User-agent: *\nDisallow: /news/\n", {}),
            "https://www.bbc.co.uk/news/story-1": (200, "<html></html>", {}),
        },
        calls=calls,
    )
    sqs = _FakeSQS()
    s3 = _FakeS3()
    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())
    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )
    assert batch.filtered == 1
    assert batch.results[0].reason == FilteredReason.ROBOTS_DISALLOWED
    assert not any("story-1" in c[0] for c in calls)
    assert s3.puts == []
    assert len(sqs.deleted) == 1

    # 4. Breaker open: ZERO HTTP calls of any kind, deferred with DelaySeconds=900
    db = _InMemoryFetcherDB()
    db.hosts["www.bbc.co.uk"] = {
        "host": "www.bbc.co.uk",
        "robots_txt": None,
        "robots_fetched_at": None,
        "robots_expires_at": None,
        "crawl_delay_s": 5.0,
        "tdm_reserved": False,
        "tdm_checked_at": None,
        "tdm_expires_at": None,
        "tdm_source": None,
        "tdmrep_json": None,
        "next_allowed_at": T0,
        "last_claimed_at": T0,
        "consecutive_failures": 5,
        "breaker_open_until": T0 + BREAKER_OPEN_DURATION,
        "updated_at": T0,
    }
    calls = []
    http = _mock_http({}, calls=calls)
    sqs = _FakeSQS()
    s3 = _FakeS3()
    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())
    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )
    assert batch.deferred == 1
    assert batch.results[0].delay_seconds == 900
    assert calls == []
    assert s3.puts == []
    assert len(sqs.deleted) == 1


def test_tdm_response_header_persists_opt_out_and_skips_storage() -> None:
    db = _InMemoryFetcherDB()
    s3 = _FakeS3()
    sqs = _FakeSQS()
    http = _mock_http(
        {
            "https://www.bbc.co.uk/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
            "https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {}),
            "https://www.bbc.co.uk/news/story-1": (
                200,
                "<html><body>Opted out via header</body></html>",
                {"TDM-Reservation": "1"},
            ),
        }
    )
    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())

    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )

    assert batch.filtered == 1
    assert batch.results[0].reason == FilteredReason.TDM_OPT_OUT
    assert db.hosts["www.bbc.co.uk"]["tdm_reserved"] is True
    assert db.hosts["www.bbc.com"]["tdm_reserved"] is True
    assert s3.puts == []
    assert len(sqs.queues[PROCESS_QUEUE_URL]) == 0
    assert len(sqs.deleted) == 1


@pytest.mark.parametrize("status_code", [429, 503])
def test_429_and_503_record_failure_with_retry_after_and_defer(status_code: int) -> None:
    db = _InMemoryFetcherDB()
    s3 = _FakeS3()
    sqs = _FakeSQS()
    http = _mock_http(
        {
            "https://www.bbc.co.uk/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
            "https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {}),
            "https://www.bbc.co.uk/news/story-1": (
                status_code,
                "Slow down",
                {"Retry-After": "120"},
            ),
        }
    )
    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message(deferral_count=0))

    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )

    assert batch.deferred == 1
    assert batch.results[0].delay_seconds == 120
    assert db.hosts["www.bbc.co.uk"]["consecutive_failures"] == 1
    assert db.hosts["www.bbc.co.uk"]["next_allowed_at"] == T0 + timedelta(seconds=120)
    assert s3.puts == []
    assert len(sqs.queues[PROCESS_QUEUE_URL]) == 0
    assert sqs.sent[0]["DelaySeconds"] == 120
    assert len(sqs.deleted) == 1


def test_5xx_and_transport_error_record_failure_and_leave_for_redelivery() -> None:
    outcomes: list[tuple[int, bytes | str, dict[str, str]] | Exception] = [
        (500, "Server error", {}),
        httpx.ConnectTimeout("timed out"),
    ]
    for outcome in outcomes:
        db = _InMemoryFetcherDB()
        s3 = _FakeS3()
        sqs = _FakeSQS()
        http = _mock_http(
            {
                "https://www.bbc.co.uk/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
                "https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {}),
                "https://www.bbc.co.uk/news/story-1": outcome,
            }
        )
        sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())

        with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
            batch = fetch_sqs_once(
                db,  # type: ignore[arg-type]
                s3,
                sqs,
                fetcher=fetcher,
                fetch_queue_url=FETCH_QUEUE_URL,
                process_queue_url=PROCESS_QUEUE_URL,
                bronze_bucket=BRONZE_BUCKET,
                now=T0,
            )

        assert batch.failed == 1
        assert db.hosts["www.bbc.co.uk"]["consecutive_failures"] == 1
        assert s3.puts == []
        assert sqs.deleted == []
        assert sqs.sent == []


def test_404_drops_cleanly_without_poisoning_dlq_or_breaker() -> None:
    db = _InMemoryFetcherDB()
    db.registry["art-123"] = {"phase2_state": "enqueued"}
    s3 = _FakeS3()
    sqs = _FakeSQS()
    http = _mock_http(
        {
            "https://www.bbc.co.uk/robots.txt": (200, "User-agent: *\nAllow: /\n", {}),
            "https://www.bbc.co.uk/.well-known/tdmrep.json": (404, "", {}),
            "https://www.bbc.co.uk/news/story-1": (404, "Gone", {}),
        }
    )
    sqs.enqueue(FETCH_QUEUE_URL, _fetch_message())

    with ArticleFetcher(seed_config=_seed_config(), http_client=http) as fetcher:
        batch = fetch_sqs_once(
            db,  # type: ignore[arg-type]
            s3,
            sqs,
            fetcher=fetcher,
            fetch_queue_url=FETCH_QUEUE_URL,
            process_queue_url=PROCESS_QUEUE_URL,
            bronze_bucket=BRONZE_BUCKET,
            now=T0,
        )

    assert batch.http_error == 1
    assert db.hosts["www.bbc.co.uk"]["consecutive_failures"] == 0
    assert s3.puts == []
    assert len(sqs.deleted) == 1
    assert db.registry["art-123"]["phase2_state"] == "skipped"


def test_article_fetcher_cli_wired() -> None:
    assert "article-fetcher" not in root_cli.PLANNED_ROLES
