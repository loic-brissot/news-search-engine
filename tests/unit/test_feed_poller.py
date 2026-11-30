"""Unit tests for RSS/Atom feed parsing, bronze keys, fingerprints, and conditional GET."""

from __future__ import annotations

import gzip
import hashlib
import re
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast

import httpx
import psycopg
import pytest

from nse.config import DEFAULT_USER_AGENT, Settings
from nse.contracts.messages import ProcessMessage
from nse.seeds import PublisherConfig
from nse.workers.feed_poller import (
    FeedParseError,
    FeedPoller,
    build_bronze_key,
    build_bronze_pointer,
    compute_item_fingerprint,
    parse_feed_bytes,
)

FIXTURES_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "feeds"
BBC_RSS_PATH = FIXTURES_DIR / "bbc_rss.xml"
SAMPLE_ATOM_PATH = FIXTURES_DIR / "sample_atom.xml"

BBC_FEED_URL = "https://feeds.bbci.co.uk/news/world/rss.xml"
ATOM_FEED_URL = "https://feeds.example-presse.fr/actualites/atom.xml"

_USER_AGENT_RE = re.compile(r"^NewsSearchEngineBot/0\.1 \(\+\S+; .+\)$")


def _bbc_publisher() -> PublisherConfig:
    return PublisherConfig(
        id="bbc-news",
        name="BBC News",
        lang="en",
        tier=1,
        feeds=[BBC_FEED_URL],
        article_hosts=["www.bbc.co.uk", "www.bbc.com"],
        article_path_allow=["^/news/"],
    )


class _InMemoryFeedDB:
    """Minimal in-memory fake psycopg connection supporting `ctl.feed_poll_state` & seen items."""

    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.states: dict[str, tuple[Any, ...]] = {}
        self.seen: dict[tuple[str, str], tuple[str, datetime, datetime]] = {}

    def transaction(self) -> _InMemoryFeedDB:
        return self

    def __enter__(self) -> _InMemoryFeedDB:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def cursor(self) -> _InMemoryFeedCursor:
        return _InMemoryFeedCursor(self)


class _InMemoryFeedCursor:
    def __init__(self, db: _InMemoryFeedDB) -> None:
        self._db = db
        self._result_one: tuple[Any, ...] | None = None
        self._result_all: list[tuple[Any, ...]] = []

    def __enter__(self) -> _InMemoryFeedCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: str, params: tuple[Any, ...] = ()) -> None:
        normalized = " ".join(query.split()).upper()
        if "FROM CTL.FEED_POLL_STATE" in normalized:
            feed_url = str(params[0])
            self._result_one = self._db.states.get(feed_url)
            self._result_all = [self._result_one] if self._result_one is not None else []
        elif "FROM CTL.FEED_SEEN_ITEMS" in normalized:
            feed_url = str(params[0])
            self._result_all = [
                (item_key, fp)
                for (f_url, item_key), (fp, _, _) in self._db.seen.items()
                if f_url == feed_url
            ]
            self._result_one = self._result_all[0] if self._result_all else None
        elif "INSERT INTO CTL.FEED_POLL_STATE" in normalized:
            feed_url = str(params[0])
            self._db.states[feed_url] = params
        else:
            raise AssertionError(f"Unexpected SQL in fake DB: {query}")

    def executemany(self, query: str, params_seq: Iterable[tuple[Any, ...]]) -> None:
        normalized = " ".join(query.split()).upper()
        assert "INSERT INTO CTL.FEED_SEEN_ITEMS" in normalized
        for feed_url, item_key, fingerprint, first_seen_at, last_seen_at in params_seq:
            key = (str(feed_url), str(item_key))
            existing = self._db.seen.get(key)
            first = existing[1] if existing is not None else first_seen_at
            self._db.seen[key] = (str(fingerprint), first, last_seen_at)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._result_one

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._result_all)


class _RecordingS3:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str,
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
        return {"ETag": '"mock-etag"'}


class _RecordingSQS:
    def __init__(self) -> None:
        self.messages: list[dict[str, str]] = []

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, str]:
        self.messages.append({"QueueUrl": QueueUrl, "MessageBody": MessageBody})
        return {"MessageId": f"msg-{len(self.messages)}"}


def test_parse_recorded_bbc_rss_fixture() -> None:
    raw = BBC_RSS_PATH.read_bytes()
    parsed = parse_feed_bytes(raw, feed_url=BBC_FEED_URL)

    assert parsed.feed_url == BBC_FEED_URL
    assert parsed.feed_lang == "en"
    assert len(parsed.items) == 3

    first = parsed.items[0]
    assert first.title == "European leaders agree grid investment pact in Brussels"
    assert first.summary == (
        "Energy ministers pledge £40bn to connect offshore wind farms "
        "& cross-border power grids by 2032."
    )
    assert first.raw_url == (
        "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?at_medium=RSS&utm_source=feed"
    )
    assert first.item_key == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    assert first.feed_guid == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o#0"
    assert first.published_at == datetime(2026, 11, 29, 14, 12, 0, tzinfo=UTC)
    assert first.updated_at is None
    assert first.categories == ["World", "Europe"]
    assert len(first.fingerprint) == 64

    second = parsed.items[1]
    assert second.title == "Central banks signal slower pace of rate cuts into 2027"
    assert second.published_at == datetime(2026, 11, 29, 12, 45, 30, tzinfo=UTC)
    assert second.categories == ["Business"]

    third = parsed.items[2]
    assert third.item_key == "https://www.bbc.com/news/articles/c2v8wz5k7y3p"
    assert third.categories == ["Science", "Climate"]


def test_parse_recorded_atom_fixture() -> None:
    raw = SAMPLE_ATOM_PATH.read_bytes()
    parsed = parse_feed_bytes(raw, feed_url=ATOM_FEED_URL)

    assert parsed.feed_url == ATOM_FEED_URL
    assert parsed.feed_lang == "fr"
    assert len(parsed.items) == 2

    first = parsed.items[0]
    assert first.feed_guid == "urn:uuid:8f1c9a20-7b3d-4e55-a101-000000000001"
    assert first.title == "Le rail européen accélère sur les liaisons nocturnes transfrontalières"
    assert (
        first.summary
        == "Trois nouveaux itinéraires relieront Paris, Munich & Vienne dès l'hiver prochain."
    )
    assert first.item_key == "https://www.example-presse.fr/transports/trains-de-nuit-europe-2026"
    # 11:00+01:00 -> 10:00Z, 14:45+01:00 -> 13:45Z
    assert first.published_at == datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)
    assert first.updated_at == datetime(2026, 11, 29, 13, 45, 0, tzinfo=UTC)
    assert first.categories == ["Transports", "Europe"]

    second = parsed.items[1]
    assert second.feed_guid == "urn:uuid:8f1c9a20-7b3d-4e55-a101-000000000002"
    assert second.title == "Budget recherche : hausse ciblée sur le calcul scientifique"
    assert second.summary == (
        "Les laboratoires publics bénéficieront d'un nouveau supercalculateur mutualisé à Saclay."
    )
    assert second.published_at == datetime(2026, 11, 29, 7, 30, 0, tzinfo=UTC)
    assert second.updated_at == datetime(2026, 11, 29, 8, 15, 0, tzinfo=UTC)
    assert second.categories == ["Sciences"]


def test_parse_feed_bytes_rejects_empty_or_unparsable_content() -> None:
    with pytest.raises(FeedParseError, match="Empty feed body"):
        parse_feed_bytes(b"   ", feed_url=BBC_FEED_URL)

    with pytest.raises(FeedParseError, match="Failed to parse feed"):
        parse_feed_bytes(b"<<<not valid xml at all>>>", feed_url=BBC_FEED_URL)


@pytest.mark.parametrize(
    ("kind", "host", "fetched_at", "sha256", "expected"),
    [
        (
            "feed",
            "Feeds.BBCI.co.uk",
            datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC),
            "ABCDEF012345",
            "bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/abcdef012345.gz",
        ),
        (
            "article",
            "WWW.BBC.CO.UK.",
            datetime(2026, 11, 29, 23, 30, 0, tzinfo=timezone(timedelta(hours=-2))),
            "deadbeef",
            "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/deadbeef.gz",
        ),
    ],
)
def test_build_bronze_key_format_and_utc_date(
    kind: Any,
    host: str,
    fetched_at: datetime,
    sha256: str,
    expected: str,
) -> None:
    assert build_bronze_key(kind, host, fetched_at, sha256) == expected
    assert build_bronze_pointer("nse-bronze", expected) == f"s3://nse-bronze/{expected}"


def test_build_bronze_key_rejects_invalid_inputs() -> None:
    aware = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    naive = datetime(2026, 11, 29, 12, 0, 0)

    with pytest.raises(ValueError, match="Invalid bronze kind"):
        build_bronze_key(cast(Any, "other"), "feeds.bbci.co.uk", aware, "abc")
    with pytest.raises(ValueError, match="Invalid bronze host"):
        build_bronze_key("feed", "https://feeds.bbci.co.uk", aware, "abc")
    with pytest.raises(ValueError, match="Invalid bronze host"):
        build_bronze_key("feed", "", aware, "abc")
    with pytest.raises(ValueError, match="timezone-aware"):
        build_bronze_key("feed", "feeds.bbci.co.uk", naive, "abc")
    with pytest.raises(ValueError, match="Invalid body_sha256"):
        build_bronze_key("feed", "feeds.bbci.co.uk", aware, "bad/hash")


def test_compute_item_fingerprint_stability_and_change_detection() -> None:
    ts_utc = datetime(2026, 11, 29, 13, 45, 0, tzinfo=UTC)
    ts_plus_one = datetime(2026, 11, 29, 14, 45, 0, tzinfo=timezone(timedelta(hours=1)))

    fp_base = compute_item_fingerprint("Headline", "Short summary.", ts_utc)
    fp_whitespace = compute_item_fingerprint("  Headline  ", "Short\n  summary. ", ts_plus_one)
    assert fp_base == fp_whitespace
    assert len(fp_base) == 64

    assert compute_item_fingerprint("Updated headline", "Short summary.", ts_utc) != fp_base
    assert compute_item_fingerprint("Headline", "Edited summary.", ts_utc) != fp_base
    assert (
        compute_item_fingerprint("Headline", "Short summary.", ts_utc + timedelta(minutes=1))
        != fp_base
    )
    assert compute_item_fingerprint("Headline", "Short summary.", None) != fp_base

    with pytest.raises(ValueError, match="timezone-aware"):
        compute_item_fingerprint("Headline", "Summary", datetime(2026, 11, 29, 13, 45, 0))


def test_user_agent_format_and_conditional_get_304_and_unchanged_body() -> None:
    assert _USER_AGENT_RE.fullmatch(DEFAULT_USER_AGENT)

    raw_rss = BBC_RSS_PATH.read_bytes()
    expected_sha = hashlib.sha256(raw_rss).hexdigest()
    captured_requests: list[httpx.Request] = []
    call_count = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal call_count
        call_count += 1
        captured_requests.append(request)
        if call_count == 1:
            return httpx.Response(
                200,
                content=raw_rss,
                headers={
                    "Content-Type": "application/rss+xml; charset=utf-8",
                    "ETag": '"bbc-etag-v1"',
                    "Last-Modified": "Sun, 29 Nov 2026 14:35:00 GMT",
                },
            )
        if call_count == 2:
            return httpx.Response(304)
        return httpx.Response(
            200,
            content=raw_rss,
            headers={
                "Content-Type": "application/rss+xml",
                "ETag": '"bbc-etag-v1-reissued"',
                "Last-Modified": "Sun, 29 Nov 2026 14:40:00 GMT",
            },
        )

    transport = httpx.MockTransport(handler)
    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    publisher = _bbc_publisher()
    settings = Settings()

    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(settings, http_client=client) as poller,
    ):
        t1 = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)
        r1 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t1,
        )

        # Poll 1: archives gzipped bronze, emits 3 ProcessMessages, sends User-Agent only.
        assert r1.ok
        assert r1.http_status == 200
        assert not r1.not_modified
        assert not r1.unchanged_body
        assert r1.body_sha256 == expected_sha
        assert r1.bronze_key == (
            f"bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/{expected_sha}.gz"
        )
        assert r1.emitted == 3
        assert len(s3.puts) == 1
        assert s3.puts[0]["ContentEncoding"] == "gzip"
        assert gzip.decompress(s3.puts[0]["Body"]) == raw_rss
        assert len(sqs.messages) == 3
        first_msg = ProcessMessage.model_validate_json(sqs.messages[0]["MessageBody"])
        assert first_msg.kind == "feed_item"
        assert first_msg.bronze_pointer == f"s3://nse-bronze/{r1.bronze_key}"

        req1 = captured_requests[0]
        assert _USER_AGENT_RE.fullmatch(req1.headers["user-agent"])
        assert "if-none-match" not in req1.headers
        assert "if-modified-since" not in req1.headers

        # Poll 2: 304 Not Modified sends conditional headers, writes 0 bronze, emits 0 messages.
        t2 = t1 + timedelta(minutes=5)
        r2 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t2,
        )
        assert r2.ok
        assert r2.http_status == 304
        assert r2.not_modified is True
        assert r2.emitted == 0
        assert len(s3.puts) == 1
        assert len(sqs.messages) == 3

        req2 = captured_requests[1]
        assert req2.headers["user-agent"] == settings.user_agent
        assert req2.headers["if-none-match"] == '"bbc-etag-v1"'
        assert req2.headers["if-modified-since"] == "Sun, 29 Nov 2026 14:35:00 GMT"

        # Poll 3: 200 OK with identical body hash writes 0 bronze, emits 0 messages.
        t3 = t2 + timedelta(minutes=5)
        r3 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t3,
        )
        assert r3.ok
        assert r3.http_status == 200
        assert r3.unchanged_body is True
        assert r3.emitted == 0
        assert len(s3.puts) == 1
        assert len(sqs.messages) == 3


def test_poll_feed_rejects_open_transaction() -> None:
    class _InTransConn:
        class _Info:
            transaction_status = psycopg.pq.TransactionStatus.INTRANS

        info = _Info()

    transport = httpx.MockTransport(lambda _: httpx.Response(200, content=b""))
    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(Settings(), http_client=client) as poller,
        pytest.raises(RuntimeError, match="IDLE"),
    ):
        poller.poll_feed(
            cast(Any, _InTransConn()),
            _RecordingS3(),
            _RecordingSQS(),
            publisher=_bbc_publisher(),
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
        )


def test_tracking_param_change_does_not_reemit_unchanged_item() -> None:
    raw_v1 = BBC_RSS_PATH.read_bytes()
    # Change only tracking query params on item 1 (feed body hash changes, item_key & fp identical).
    raw_v2 = raw_v1.replace(b"utm_source=feed", b"utm_source=feed_v2&fbclid=xyz999")
    assert raw_v1 != raw_v2

    responses = iter(
        [
            httpx.Response(200, content=raw_v1, headers={"Content-Type": "application/rss+xml"}),
            httpx.Response(200, content=raw_v2, headers={"Content-Type": "application/rss+xml"}),
        ]
    )
    transport = httpx.MockTransport(lambda _: next(responses))
    db = _InMemoryFeedDB()
    s3 = _RecordingS3()
    sqs = _RecordingSQS()
    publisher = _bbc_publisher()
    t1 = datetime(2026, 11, 29, 14, 40, 0, tzinfo=UTC)

    with (
        httpx.Client(transport=transport) as client,
        FeedPoller(Settings(), http_client=client) as poller,
    ):
        r1 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t1,
        )
        assert r1.emitted == 3

        r2 = poller.poll_feed(
            cast(Any, db),
            s3,
            sqs,
            publisher=publisher,
            feed_url=BBC_FEED_URL,
            queue_url="http://localhost:5055/000000000000/nse-process",
            bronze_bucket="nse-bronze",
            now=t1 + timedelta(minutes=5),
        )
        assert r2.ok
        assert not r2.unchanged_body
        assert r2.emitted == 0
        assert r2.skipped_unchanged == 3
        assert len(sqs.messages) == 3


def test_cli_dispatches_feed_poller_role(monkeypatch: pytest.MonkeyPatch) -> None:
    import nse.cli as cli_module

    captured: dict[str, Any] = {}

    def fake_run(*, once: bool = False, interval_seconds: int | None = None, **kwargs: Any) -> int:
        captured["once"] = once
        captured["interval_seconds"] = interval_seconds
        return 0

    monkeypatch.setattr("nse.workers.feed_poller.run_feed_poller_loop", fake_run)
    rc = cli_module.main(["feed-poller", "--once", "--interval", "60"])
    assert rc == 0
    assert captured == {"once": True, "interval_seconds": 60}
