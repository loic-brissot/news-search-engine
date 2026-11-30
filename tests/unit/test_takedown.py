"""Offline unit tests for takedown CLI, S3 key filtering, and writer blocklist guards (TASK-36)."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from io import BytesIO
from typing import Any
from unittest.mock import MagicMock, patch

import httpx
import psycopg
import pytest

from nse.admin.cli import build_parser, main
from nse.admin.takedown import (
    TakedownResult,
    _is_article_bronze_key,
    _key_matches_article_ids,
    _matching_quarantine_keys_for_url,
    execute_takedown,
)
from nse.backfill.policy import filter_backfill_record_if_blocked, is_backfill_record_blocked
from nse.contracts import (
    EMBEDDING_DIM,
    ArticleFetchMessage,
    FilteredReason,
    ProcessMessage,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.db.blocklist import normalize_blocklist_value
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.staging.keys import build_staging_key, serialize_snapshot
from nse.urls import url_sha256
from nse.workers.article_fetcher import ArticleFetcher
from nse.workers.feed_poller import FeedPoller
from nse.workers.indexer import ArticleIndexer


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
            "de": LanguageAnalyzerConfig(base="german"),
        },
        publishers=[
            PublisherConfig(
                id="example-news",
                name="Example News",
                lang="en",
                tier=1,
                feeds=["https://example.com/rss.xml"],
                article_hosts=["example.com", "www.example.com"],
            )
        ],
    )


class _FakeConnInfo:
    transaction_status = psycopg.pq.TransactionStatus.IDLE


class _FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._rows = list(rows or [])
        self.executed: list[tuple[str, Any]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        self.executed.append((query, params))

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeTx:
    def __enter__(self) -> _FakeTx:
        return self

    def __exit__(self, *args: object) -> None:
        return None


class _FakeConn:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self.info = _FakeConnInfo()
        self.cursor_obj = _FakeCursor(rows)

    def transaction(self) -> _FakeTx:
        return _FakeTx()

    def cursor(self) -> _FakeCursor:
        return self.cursor_obj


class _InMemoryS3:
    def __init__(self, initial: dict[tuple[str, str], bytes] | None = None) -> None:
        self.objects: dict[tuple[str, str], bytes] = dict(initial or {})

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str,
        ContinuationToken: str | None = None,
    ) -> dict[str, Any]:
        del ContinuationToken
        matched = [
            {"Key": key}
            for (bucket, key) in sorted(self.objects.keys())
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return {"Contents": matched, "IsTruncated": False}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        return {"Body": BytesIO(self.objects[(Bucket, Key)])}

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str = "application/json",
        ContentEncoding: str = "gzip",
        IfNoneMatch: str | None = None,
    ) -> dict[str, Any]:
        del ContentType, ContentEncoding, IfNoneMatch
        self.objects[(Bucket, Key)] = Body
        return {"ETag": '"fake"'}

    def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        self.objects.pop((Bucket, Key), None)
        return {}


def test_takedown_cli_requires_mutually_exclusive_url_or_host() -> None:
    parser = build_parser()
    with pytest.raises(SystemExit):
        parser.parse_args(["takedown"])
    with pytest.raises(SystemExit):
        parser.parse_args(["takedown", "--url", "https://example.com/a", "--host", "example.com"])

    args_host = parser.parse_args(
        ["takedown", "--host", "Example.COM.", "--reason", "gdpr", "--dry-run", "--json"]
    )
    assert args_host.host == "Example.COM."
    assert args_host.url is None
    assert args_host.reason == "gdpr"
    assert args_host.dry_run is True
    assert args_host.as_json is True


def test_takedown_cli_main_emits_json(capsys: pytest.CaptureFixture[str]) -> None:
    fake_result = TakedownResult(
        kind="host",
        target="example.com",
        normalized_value="example.com",
        target_host="example.com",
        reason="gdpr",
        dry_run=True,
        blocklist_added=False,
        matched_article_ids=("art-1",),
        bronze_keys_deleted=("bronze/v1/kind=article/host=example.com/dt=2026-11-30/abc.gz",),
    )
    with patch("nse.admin.cli.run_takedown", return_value=fake_result) as mock_run:
        exit_code = main(
            ["takedown", "--host", "example.com", "--reason", "gdpr", "--dry-run", "--json"]
        )
    assert exit_code == 0
    mock_run.assert_called_once_with(
        kind="host",
        target="example.com",
        reason="gdpr",
        dry_run=True,
        database_url=None,
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["kind"] == "host"
    assert payload["normalized_value"] == "example.com"
    assert payload["dry_run"] is True
    assert payload["matched_article_ids"] == ["art-1"]


def test_normalize_blocklist_value_for_url_and_host() -> None:
    assert normalize_blocklist_value("host", "  Example.COM. ") == "example.com"
    assert (
        normalize_blocklist_value("url", "https://Example.COM:443/news/a?utm_source=x&id=1#frag")
        == "https://example.com/news/a?id=1"
    )


def test_key_matching_and_bronze_article_key_filter() -> None:
    assert _key_matches_article_ids(
        "staging/v1/path=live/dt=2026-11-30/hour=10/art-123-2.json.gz",
        {"art-123"},
    )
    assert not _key_matches_article_ids(
        "staging/v1/path=live/dt=2026-11-30/hour=10/art-123-2.json.gz",
        {"art-999"},
    )
    assert _is_article_bronze_key("bronze/v1/kind=article/host=example.com/dt=2026-11-30/a.gz")
    assert not _is_article_bronze_key("bronze/v1/kind=feed/host=example.com/dt=2026-11-30/f.gz")


def test_matching_quarantine_keys_for_url_filters_only_target_url() -> None:
    s3 = _InMemoryS3(
        {
            ("q-bucket", "quarantine/v1/host=example.com/dt=2026-11-30/match.json"): json.dumps(
                {
                    "raw_url": "https://example.com/bad?utm_source=rss",
                    "article_id": "art-other",
                }
            ).encode("utf-8"),
            ("q-bucket", "quarantine/v1/host=example.com/dt=2026-11-30/keep.json"): json.dumps(
                {
                    "raw_url": "https://example.com/good",
                    "article_id": "art-keep",
                }
            ).encode("utf-8"),
        }
    )
    matched = _matching_quarantine_keys_for_url(
        s3,
        quarantine_bucket="q-bucket",
        target_host="example.com",
        normalized_url="https://example.com/bad",
        matched_article_ids={"art-1"},
    )
    assert matched == ["quarantine/v1/host=example.com/dt=2026-11-30/match.json"]


def test_execute_takedown_keeps_tombstones_and_deletes_upserts() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    upsert = StagedArticleUpsert(
        article_id="art-1",
        version=1,
        published_day=date(2026, 11, 30),
        ingest_path="live",
        source_id="example-news",
        raw_url="https://example.com/story-1",
        url_host="example.com",
        lang="en",
        lang_confidence=0.99,
        lang_source="seed",
        title="Story 1",
        summary="Summary",
        summary_source="rss",
        published_at=now,
        published_at_source="feed",
        first_seen_at=now,
        staged_at=now,
        content_quality=2,
        bronze_pointer="s3://b-bucket/bronze/v1/kind=article/host=example.com/dt=2026-11-30/1.gz",
        embedding_model="e5",
        embedding_input="title_summary",
        embedding=[0.1] * EMBEDDING_DIM,
        aliases=[
            UrlAliasInput(
                url="https://example.com/story-1",
                alias_hash=url_sha256("https://example.com/story-1"),
                kind="raw",
            )
        ],
        pipeline_version="0.1.0",
    )
    prior_tombstone = StagedArticleDelete(
        article_id="art-1",
        version=2,
        published_day=date(2026, 11, 30),
        staged_at=now,
        superseded_by=None,
        reason="identity_collision",
        pipeline_version="0.1.0",
    )
    upsert_key = build_staging_key("live", now, "art-1", 1)
    prior_tomb_key = build_staging_key("live", now, "art-1", 2)
    new_tomb_key = build_staging_key("live", now, "art-1", 3)

    s3 = _InMemoryS3(
        {
            ("b-bucket", "bronze/v1/kind=article/host=example.com/dt=2026-11-30/1.gz"): b"html",
            ("b-bucket", "bronze/v1/kind=feed/host=example.com/dt=2026-11-30/feed.gz"): b"rss",
            ("q-bucket", "quarantine/v1/host=example.com/dt=2026-11-30/q1.json"): b"{}",
            ("s-bucket", upsert_key): serialize_snapshot(upsert),
            ("s-bucket", prior_tomb_key): serialize_snapshot(prior_tombstone),
        }
    )

    conn = _FakeConn()
    from nse.admin.takedown import _MatchedArticle

    with (
        patch("nse.admin.takedown.add_blocklist_entry", return_value="example.com"),
        patch(
            "nse.admin.takedown._discover_matching_articles",
            return_value=[
                _MatchedArticle(
                    article_id="art-1",
                    published_day=date(2026, 11, 30),
                    last_staged_key=prior_tomb_key,
                    inflight_staging_key=None,
                )
            ],
        ),
        patch(
            "nse.admin.takedown.stage_snapshot",
            return_value=MagicMock(staging_key=new_tomb_key, version=3),
        ),
        patch("nse.admin.takedown._collect_staged_log_keys", return_value=set()),
    ):
        res = execute_takedown(
            conn,  # type: ignore[arg-type]
            s3,
            kind="host",
            target="example.com",
            bronze_bucket="b-bucket",
            staging_bucket="s-bucket",
            quarantine_bucket="q-bucket",
            now=now,
        )
        # Put the new tombstone into s3 to verify tombstones are kept when pre-existing
        assert res.staging_keys_deleted == (upsert_key,)
        assert prior_tomb_key in res.staging_tombstones_kept
        assert new_tomb_key in res.staging_tombstones_kept
        assert ("s-bucket", upsert_key) not in s3.objects
        assert ("s-bucket", prior_tomb_key) in s3.objects
        assert (
            "b-bucket",
            "bronze/v1/kind=article/host=example.com/dt=2026-11-30/1.gz",
        ) not in s3.objects
        assert (
            "b-bucket",
            "bronze/v1/kind=feed/host=example.com/dt=2026-11-30/feed.gz",
        ) not in s3.objects
        assert (
            "q-bucket",
            "quarantine/v1/host=example.com/dt=2026-11-30/q1.json",
        ) not in s3.objects


def test_feed_poller_skips_blocked_feed_without_http() -> None:
    conn = _FakeConn()
    http_client = MagicMock(spec=httpx.Client)
    poller = FeedPoller(http_client=http_client, politeness_client=MagicMock())
    publisher = _seed_config().publishers[0]

    with (
        patch("nse.workers.feed_poller.load_feed_poll_state", return_value=None),
        patch("nse.workers.feed_poller.is_blocked", return_value=True),
        patch("nse.workers.feed_poller.route_filtered_outcome") as mock_route,
    ):
        result = poller.poll_feed(
            conn,  # type: ignore[arg-type]
            MagicMock(),
            MagicMock(),
            publisher=publisher,
            feed_url="https://example.com/rss.xml",
            queue_url="https://sqs.local/nse-process",
            bronze_bucket="bronze",
            now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
        )

    assert result.skipped_blocked is True
    assert result.emitted == 0
    http_client.get.assert_not_called()
    assert mock_route.call_args.kwargs["reason"] == FilteredReason.BLOCKED


def test_feed_poller_filters_blocked_item_before_emitting() -> None:
    conn = _FakeConn()
    rss_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><title>Example</title>
    <item><title>Blocked Story</title><link>https://example.com/blocked</link></item>
    <item><title>Allowed Story</title><link>https://example.com/allowed</link></item>
    </channel></rss>"""

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=rss_xml, headers={"content-type": "application/xml"})

    http_client = httpx.Client(transport=httpx.MockTransport(_handler))
    politeness = MagicMock()
    politeness.load_host_state.return_value = None
    politeness.check_robots.return_value = MagicMock(allowed=True, host="example.com", error=None)
    poller = FeedPoller(http_client=http_client, politeness_client=politeness)
    publisher = _seed_config().publishers[0]
    sqs_client = MagicMock()
    sqs_client.send_message.return_value = {"MessageId": "msg-1"}

    def _is_blocked(_conn: Any, url: str, **_kwargs: Any) -> bool:
        return "blocked" in url

    with (
        patch("nse.workers.feed_poller.load_feed_poll_state", return_value=None),
        patch("nse.workers.feed_poller.load_feed_seen_items", return_value={}),
        patch("nse.workers.feed_poller._save_feed_poll_state"),
        patch("nse.workers.feed_poller.mark_emitted_sent"),
        patch("nse.workers.feed_poller.is_blocked", side_effect=_is_blocked),
        patch("nse.workers.feed_poller.route_filtered_outcome") as mock_route,
    ):
        result = poller.poll_feed(
            conn,  # type: ignore[arg-type]
            MagicMock(),
            sqs_client,
            publisher=publisher,
            feed_url="https://example.com/rss.xml",
            queue_url="https://sqs.local/nse-process",
            bronze_bucket="bronze",
            now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
        )

    assert result.items_parsed == 2
    assert result.emitted == 1
    assert result.skipped_blocked_items == 1
    assert mock_route.call_args.kwargs["reason"] == FilteredReason.BLOCKED
    assert sqs_client.send_message.call_count == 1
    emitted_msg = ProcessMessage.model_validate_json(
        sqs_client.send_message.call_args.kwargs["MessageBody"]
    )
    assert emitted_msg.raw_url == "https://example.com/allowed"


def test_article_fetcher_catches_same_host_redirect_to_blocked_url() -> None:
    conn = _FakeConn()

    def _handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://example.com/start":
            return httpx.Response(302, headers={"location": "https://example.com/blocked-target"})
        return httpx.Response(200, text="<html><body>ok</body></html>")

    http_client = httpx.Client(transport=httpx.MockTransport(_handler), follow_redirects=True)
    politeness = MagicMock()
    politeness.load_host_state.return_value = None
    politeness.is_tdm_reserved.return_value = False
    politeness.check_robots.return_value = MagicMock(allowed=True, host="example.com", error=None)
    politeness.claim_slot.return_value = MagicMock(claimed=True, wait_seconds=0.0)
    politeness.record_response_headers.return_value = False

    fetcher = ArticleFetcher(
        seed_config=_seed_config(),
        http_client=http_client,
        politeness_client=politeness,
    )
    sqs_client = MagicMock()
    msg = ArticleFetchMessage(
        article_id="art-1",
        source_id="example-news",
        raw_url="https://example.com/start",
        host="example.com",
        enqueued_at=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
    )

    def _is_blocked(_conn: Any, url: str, **_kwargs: Any) -> bool:
        return "blocked-target" in url

    with (
        patch("nse.workers.article_fetcher.is_blocked", side_effect=_is_blocked),
        patch("nse.workers.article_fetcher.route_filtered_outcome") as mock_route,
        patch("nse.workers.article_fetcher._mark_phase2_skipped"),
    ):
        res = fetcher.process_message(
            conn,  # type: ignore[arg-type]
            MagicMock(),
            sqs_client,
            msg,
            receipt_handle="rh-1",
            fetch_queue_url="https://sqs.local/fetch",
            process_queue_url="https://sqs.local/process",
            bronze_bucket="bronze",
            now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC),
        )

    assert res.status == "filtered"
    assert res.reason == FilteredReason.BLOCKED
    assert mock_route.call_args.kwargs["reason"] == FilteredReason.BLOCKED


def test_indexer_skips_blocked_upsert_but_never_skips_tombstone() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    upsert = StagedArticleUpsert(
        article_id="art-1",
        version=1,
        published_day=date(2026, 11, 30),
        ingest_path="live",
        source_id="example-news",
        raw_url="https://example.com/blocked",
        url_host="example.com",
        lang="en",
        lang_confidence=0.99,
        lang_source="seed",
        title="Blocked",
        summary=None,
        summary_source="none",
        published_at=now,
        published_at_source="feed",
        first_seen_at=now,
        staged_at=now,
        content_quality=1,
        bronze_pointer="s3://b/bronze/v1/kind=feed/host=example.com/dt=2026-11-30/1.gz",
        embedding_model="e5",
        embedding_input="title",
        embedding=[0.1] * EMBEDDING_DIM,
        aliases=[],
        pipeline_version="0.1.0",
    )
    tombstone = StagedArticleDelete(
        article_id="art-1",
        version=2,
        published_day=date(2026, 11, 30),
        staged_at=now,
        superseded_by=None,
        reason="takedown",
        pipeline_version="0.1.0",
    )
    up_key = build_staging_key("live", now, "art-1", 1)
    del_key = build_staging_key("live", now, "art-1", 2)
    s3 = _InMemoryS3(
        {
            ("staging", up_key): serialize_snapshot(upsert),
            ("staging", del_key): serialize_snapshot(tombstone),
        }
    )
    indexer = ArticleIndexer(seed_config=_seed_config(), staging_bucket="staging")

    conn_up = _FakeConn()
    with (
        patch(
            "nse.workers.indexer.get_staged_intent",
            return_value=MagicMock(article_id="art-1", version=1, state="written"),
        ),
        patch("nse.workers.indexer.is_blocked", return_value=True),
    ):
        res_up = indexer.index_staging_key(conn_up, s3, up_key)  # type: ignore[arg-type]
    assert res_up.status == "skipped_blocked"

    conn_del = _FakeConn(rows=[(1,)])
    with (
        patch(
            "nse.workers.indexer.get_staged_intent",
            return_value=MagicMock(article_id="art-1", version=2, state="written"),
        ),
        patch("nse.workers.indexer.ensure_week_partition"),
        patch("nse.workers.indexer.is_blocked", return_value=True),
    ):
        res_del = indexer.index_staging_key(conn_del, s3, del_key)  # type: ignore[arg-type]
    assert res_del.status == "deleted"


def test_backfill_policy_helper_checks_blocklist_and_routes_outcome() -> None:
    conn = _FakeConn()
    with patch("nse.backfill.policy.is_blocked", return_value=True):
        assert is_backfill_record_blocked(conn, "https://example.com/a") is True  # type: ignore[arg-type]

    with (
        patch("nse.backfill.policy.is_blocked", return_value=True),
        patch(
            "nse.backfill.policy.route_filtered_outcome",
            return_value=MagicMock(outcome_key="out-1"),
        ) as mock_route,
    ):
        res = filter_backfill_record_if_blocked(
            conn,  # type: ignore[arg-type]
            url="https://example.com/a",
            source_id="example-news",
            lang="en",
            host="example.com",
        )
    assert res.blocked is True
    assert res.reason == FilteredReason.BLOCKED
    assert res.outcome_key == "out-1"
    assert mock_route.call_args.kwargs["ingest_path"] == "backfill"
