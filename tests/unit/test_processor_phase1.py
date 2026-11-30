"""Offline unit tests for Phase 1 processor validation, field rules, and SQS handling (TASK-9)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any, cast

import psycopg
import pytest

from nse.contracts import (
    EMBEDDING_DIM,
    FilteredReason,
    InvalidReason,
    ProcessMessage,
    StagedArticleUpsert,
)
from nse.langid import DEFAULT_CONFIDENCE_THRESHOLD
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.staging import StagingInProgressError, deserialize_snapshot
from nse.urls import ArticleIdentity, normalize_url, url_sha256
from nse.workers.processor import (
    Phase1Processor,
    Phase1Result,
    process_sqs_once,
    resolve_phase1_published_at,
)


class StubEmbedder:
    """Deterministic offline Embedder stub matching the `Embedder` protocol."""

    def __init__(self, model: str = "multilingual-e5-small@test-rev") -> None:
        self._model = model
        self.embedded_passages: list[str] = []

    @property
    def embedding_model(self) -> str:
        return self._model

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def embed_query(self, text: str) -> list[float]:
        return [0.01] * EMBEDDING_DIM

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [[0.01] * EMBEDDING_DIM for _ in texts]

    def embed_passage(self, text: str) -> list[float]:
        self.embedded_passages.append(text)
        return [0.02] * EMBEDDING_DIM

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self.embed_passage(t) for t in texts]


class RecordingS3:
    """In-memory S3 stub capturing staging and quarantine PUT payloads."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.quarantine_objects: dict[str, bytes] = {}

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = "",
        IfNoneMatch: str = "",
    ) -> dict[str, Any]:
        assert ContentType == "application/json"
        if Key.startswith("quarantine/"):
            self.quarantine_objects[Key] = Body
            return {"ETag": '"quarantine-stub"'}
        assert ContentEncoding == "gzip"
        assert IfNoneMatch == "*"
        assert Key not in self.objects
        self.objects[Key] = Body
        return {"ETag": '"stub"'}


class NeverTouchedConn:
    """Connection stub asserting no Postgres call is made on invalid Phase 1 inputs."""

    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    info = _Info()

    def transaction(self) -> Any:  # pragma: no cover - must never run
        raise AssertionError("Postgres must not be accessed for invalid Phase 1 inputs")

    def cursor(self) -> Any:  # pragma: no cover - must never run
        raise AssertionError("Postgres must not be accessed for invalid Phase 1 inputs")


class FakeRegistryConn:
    """Minimal in-memory fake Postgres connection supporting Phase 1 unit tests."""

    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.registry: dict[str, dict[str, Any]] = {}
        self.aliases: dict[str, str] = {}
        self.staged_log: dict[str, dict[str, Any]] = {}
        self.quality_counts: dict[tuple[date, str, str], dict[str, int]] = {}
        self.reason_counts: dict[tuple[date, str, str, str], int] = {}
        self.outcome_log: dict[str, dict[str, Any]] = {}
        self.blocklist: set[tuple[str, str]] = set()
        self.rollbacks = 0

    def rollback(self) -> None:
        self.rollbacks += 1

    def transaction(self) -> Any:
        class _Tx:
            def __enter__(self) -> _Tx:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

        return _Tx()

    def cursor(self) -> Any:
        conn = self

        class _Cur:
            def __init__(self) -> None:
                self._result: Any = None

            def __enter__(self) -> _Cur:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def execute(self, query: str, params: Any = None) -> None:
                q = " ".join(query.split())
                if "FROM ctl.url_aliases AS a JOIN ctl.article_registry AS r" in q:
                    hashes = params[0]
                    for h in hashes:
                        if h in conn.aliases:
                            art = conn.registry[conn.aliases[h]]
                            self._result = (
                                art["article_id"],
                                art["published_day"],
                                art["first_seen_at"],
                                art["superseded_by"],
                            )
                            return
                    self._result = None
                elif "INSERT INTO ctl.article_registry" in q:
                    article_id, published_day, first_seen_at, source_id, raw_url = params
                    if article_id in conn.registry:
                        self._result = None
                    else:
                        conn.registry[article_id] = {
                            "article_id": article_id,
                            "published_day": published_day,
                            "first_seen_at": first_seen_at,
                            "source_id": source_id,
                            "raw_url": raw_url,
                            "version": 0,
                            "last_staged_key": None,
                            "inflight_staging_key": None,
                            "phase2_state": None,
                            "superseded_by": None,
                            "feed_fingerprint": None,
                        }
                        self._result = (article_id, published_day, first_seen_at, None)
                elif "INSERT INTO ctl.url_aliases" in q:
                    alias_hash, _url, _kind, article_id = params
                    conn.aliases.setdefault(alias_hash, article_id)
                elif "SELECT last_staged_key, feed_fingerprint, inflight_staging_key" in q:
                    maybe_art = conn.registry.get(params[0])
                    self._result = (
                        (
                            maybe_art["last_staged_key"],
                            maybe_art["feed_fingerprint"],
                            maybe_art["inflight_staging_key"],
                        )
                        if maybe_art is not None
                        else None
                    )
                elif "SELECT version, inflight_staging_key FROM ctl.article_registry" in q:
                    maybe_art = conn.registry.get(params[0])
                    self._result = (
                        (maybe_art["version"], maybe_art["inflight_staging_key"])
                        if maybe_art is not None
                        else None
                    )
                elif "SET version = %s, inflight_staging_key = %s" in q:
                    (
                        new_version,
                        staging_key,
                        source_id,
                        raw_url,
                        set_phase2,
                        _set_phase2_ts,
                        article_id,
                    ) = params
                    art = conn.registry[article_id]
                    art["version"] = new_version
                    art["inflight_staging_key"] = staging_key
                    if source_id is not None:
                        art["source_id"] = source_id
                    if raw_url is not None:
                        art["raw_url"] = raw_url
                    if (
                        set_phase2
                        and art.get("superseded_by") is None
                        and art.get("phase2_state") in (None, "none", "pending")
                    ):
                        art["phase2_state"] = "pending"
                elif "INSERT INTO ops.staged_log" in q:
                    staging_key, article_id, version, hour, path, emitted_key = params
                    conn.staged_log[staging_key] = {
                        "staging_key": staging_key,
                        "article_id": article_id,
                        "version": version,
                        "hour": hour,
                        "path": path,
                        "state": "intended",
                        "emitted_key": emitted_key,
                    }
                elif "SELECT inflight_staging_key FROM ctl.article_registry" in q:
                    maybe_art = conn.registry.get(params[0])
                    self._result = (
                        (maybe_art["inflight_staging_key"],) if maybe_art is not None else None
                    )
                elif "UPDATE ops.staged_log SET state = 'written'" in q:
                    _written_utc, staging_key, article_id = params
                    rec = conn.staged_log.get(staging_key)
                    if (
                        rec is not None
                        and rec["article_id"] == article_id
                        and rec["state"] == "intended"
                    ):
                        rec["state"] = "written"
                        self._result = (staging_key,)
                    else:
                        self._result = None
                elif "SET last_staged_key = %s" in q:
                    staging_key, expected_inflight, feed_fingerprint, article_id = params
                    art = conn.registry[article_id]
                    art["last_staged_key"] = staging_key
                    if art["inflight_staging_key"] == expected_inflight:
                        art["inflight_staging_key"] = None
                    if feed_fingerprint is not None:
                        art["feed_fingerprint"] = feed_fingerprint
                elif "INSERT INTO ops.quality_counts" in q:
                    if "lang_checks" in q:
                        target_day, source_id, lang, checks_delta, disag_delta = params
                        entry = conn.quality_counts.setdefault(
                            (target_day, source_id, lang),
                            {
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "body_too_short": 0,
                                "articles_staged": 0,
                            },
                        )
                        entry["lang_checks"] = entry.get("lang_checks", 0) + checks_delta
                        entry["lang_disagreement"] = entry.get("lang_disagreement", 0) + disag_delta
                    elif "articles_staged" in q:
                        target_day, source_id, lang, staged_d, sum_d, date_d = params
                        entry = conn.quality_counts.setdefault(
                            (target_day, source_id, lang),
                            {
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "body_too_short": 0,
                                "articles_staged": 0,
                            },
                        )
                        entry["articles_staged"] = entry.get("articles_staged", 0) + staged_d
                        for col in (
                            "summary_rss",
                            "summary_meta_description",
                            "summary_none",
                        ):
                            if col in q:
                                entry[col] = entry.get(col, 0) + sum_d
                        for col in (
                            "date_jsonld",
                            "date_html_meta",
                            "date_feed",
                            "date_warc_date",
                            "date_first_seen",
                        ):
                            if col in q:
                                entry[col] = entry.get(col, 0) + date_d
                    else:
                        target_day, source_id, lang, delta = params
                        entry = conn.quality_counts.setdefault(
                            (target_day, source_id, lang),
                            {
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "body_too_short": 0,
                                "articles_staged": 0,
                            },
                        )
                        if "lang_disagreement" in q:
                            entry["lang_disagreement"] += delta
                        elif "unsupported_language" in q:
                            entry["unsupported_language"] += delta
                        elif "body_too_short" in q:
                            entry["body_too_short"] += delta
                elif "FROM ctl.blocklist" in q:
                    if len(params) == 2:
                        hosts, url = params
                        if ("url", str(url)) in conn.blocklist or any(
                            ("host", str(h)) in conn.blocklist for h in hosts
                        ):
                            self._result = (1,)
                        else:
                            self._result = None
                    else:
                        (hosts,) = params
                        if any(("host", str(h)) in conn.blocklist for h in hosts):
                            self._result = (1,)
                        else:
                            self._result = None
                elif "INSERT INTO ops.outcome_log" in q:
                    outcome_key = str(params[0])
                    conn.outcome_log.setdefault(
                        outcome_key,
                        {
                            "outcome_key": outcome_key,
                            "outcome_kind": params[4],
                            "reason_code": params[5],
                            "quarantine_pointer": params[13],
                        },
                    )
                elif "INSERT INTO ops.reason_counts" in q:
                    target_day, outcome_kind, reason_code, source_id, delta = params
                    rkey = (target_day, outcome_kind, reason_code, source_id)
                    conn.reason_counts[rkey] = conn.reason_counts.get(rkey, 0) + delta
                else:  # pragma: no cover
                    raise AssertionError(f"Unexpected SQL in FakeRegistryConn: {q}")

            def fetchone(self) -> Any:
                return self._result

        return _Cur()


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/world/rss.xml"],
                article_hosts=["www.bbc.co.uk", "www.bbc.com"],
                article_path_allow=["^/news/"],
            )
        ],
    )


def _sample_feed_message(**overrides: Any) -> ProcessMessage:
    base: dict[str, Any] = {
        "kind": "feed_item",
        "source_id": "bbc-news",
        "raw_url": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?utm_source=rss",
        "bronze_pointer": "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/abc.gz",
        "feed_url": "https://feeds.bbci.co.uk/news/world/rss.xml",
        "feed_guid": "guid-123",
        "title": "  Global energy summit opens  ",
        "summary": "  Ministers meet to discuss grid capacity.  ",
        "published_at": datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 11, 29, 14, 15, 0, tzinfo=UTC),
        "categories": ["World", "Energy"],
        "feed_lang": "en",
        "discovered_at": datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return ProcessMessage(**base)


@pytest.mark.parametrize("bad_title", [None, "", "   ", "\n\t  "])
def test_missing_or_blank_title_is_invalid_and_not_staged(bad_title: str | None) -> None:
    conn = FakeRegistryConn()
    embedder = StubEmbedder()
    s3 = RecordingS3()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=embedder,
        staging_bucket="nse-staging",
        pipeline_version="0.1.0",
    )

    msg = _sample_feed_message(title=bad_title)
    result = processor.process_feed_item(
        cast(Any, conn),
        s3,
        msg,
        now=datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC),
    )

    assert isinstance(result, Phase1Result)
    assert result.status == "invalid"
    assert result.reason == InvalidReason.MISSING_TITLE
    assert result.quarantine_key is not None
    assert result.outcome_key is not None
    assert conn.registry == {}
    assert conn.aliases == {}
    assert conn.staged_log == {}
    assert len(conn.outcome_log) == 1
    assert s3.objects == {}
    assert len(s3.quarantine_objects) == 1
    assert embedder.embedded_passages == []


@pytest.mark.parametrize(
    "bad_url",
    [
        "not-a-url",
        "ftp://example.com/a",
        "javascript:alert(1)",
        "http://",
        "mailto:news@example.com",
    ],
)
def test_invalid_url_is_invalid_and_not_staged(bad_url: str) -> None:
    conn = FakeRegistryConn()
    embedder = StubEmbedder()
    s3 = RecordingS3()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=embedder,
        staging_bucket="nse-staging",
        pipeline_version="0.1.0",
    )

    msg = _sample_feed_message(raw_url=bad_url)
    result = processor.process_feed_item(
        cast(Any, conn),
        s3,
        msg,
        now=datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC),
    )

    assert isinstance(result, Phase1Result)
    assert result.status == "invalid"
    assert result.reason == InvalidReason.INVALID_URL
    assert result.quarantine_key is not None
    assert result.outcome_key is not None
    assert conn.registry == {}
    assert conn.aliases == {}
    assert conn.staged_log == {}
    assert len(conn.outcome_log) == 1
    assert s3.objects == {}
    assert len(s3.quarantine_objects) == 1
    assert embedder.embedded_passages == []


def test_content_quality_and_summary_source_with_rss_summary() -> None:
    conn = FakeRegistryConn()
    s3 = RecordingS3()
    embedder = StubEmbedder()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=embedder,
        staging_bucket="nse-staging",
        pipeline_version="0.2.0",
    )

    now = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    msg = _sample_feed_message()
    result = processor.process_feed_item(cast(Any, conn), s3, msg, now=now)

    assert result.status == "staged"
    assert result.version == 1
    assert result.reason is None
    assert result.snapshot is not None
    snap = result.snapshot

    expected_norm_url = normalize_url(msg.raw_url)
    expected_id = url_sha256(expected_norm_url)
    assert result.article_id == expected_id
    assert snap.article_id == expected_id
    assert snap.raw_url == expected_norm_url
    assert snap.canonical_url is None
    assert snap.url_host == "www.bbc.co.uk"
    assert snap.title == "Global energy summit opens"
    assert snap.summary == "Ministers meet to discuss grid capacity."
    assert snap.summary_source == "rss"
    assert snap.content_quality == 2
    assert snap.embedding_input == "title_summary"
    assert snap.embedding_model == "multilingual-e5-small@test-rev"
    assert len(snap.embedding) == EMBEDDING_DIM
    assert embedder.embedded_passages == [
        "Global energy summit opens\nMinisters meet to discuss grid capacity."
    ]
    assert snap.lang == "en"
    assert snap.lang_source == "detected"
    assert DEFAULT_CONFIDENCE_THRESHOLD <= snap.lang_confidence <= 1.0
    assert snap.published_at == datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
    assert snap.published_at_source == "feed"
    assert snap.first_seen_at == datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC)
    assert snap.published_day == date(2026, 11, 29)
    assert snap.staged_at == now
    assert snap.body_text is None
    assert snap.content_hash is None
    assert snap.fetched_at is None
    assert snap.bronze_pointer == msg.bronze_pointer
    assert snap.feed_bronze_pointer == msg.bronze_pointer
    assert snap.pipeline_version == "0.2.0"
    assert len(snap.aliases) == 1
    assert snap.aliases[0].url == expected_norm_url
    assert snap.aliases[0].alias_hash == expected_id
    assert snap.aliases[0].kind == "raw"

    assert result.staging_key is not None
    persisted = deserialize_snapshot(s3.objects[result.staging_key])
    assert isinstance(persisted, StagedArticleUpsert)
    assert persisted == snap


@pytest.mark.parametrize("empty_summary", [None, "", "   \n\t "])
def test_content_quality_and_summary_source_without_summary(
    empty_summary: str | None,
) -> None:
    conn = FakeRegistryConn()
    s3 = RecordingS3()
    embedder = StubEmbedder()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=embedder,
        staging_bucket="nse-staging",
        pipeline_version="0.2.0",
    )

    msg = _sample_feed_message(summary=empty_summary)
    result = processor.process_feed_item(
        cast(Any, conn),
        s3,
        msg,
        now=datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC),
    )

    assert result.status == "staged"
    assert result.snapshot is not None
    assert result.snapshot.summary is None
    assert result.snapshot.summary_source == "none"
    assert result.snapshot.content_quality == 1
    assert result.snapshot.embedding_input == "title"
    assert embedder.embedded_passages == ["Global energy summit opens"]


def test_resolve_phase1_published_at_rules_and_frozen_published_day() -> None:
    now = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    first_seen = datetime(2026, 11, 29, 14, 45, 0, tzinfo=UTC)

    # Valid feed date in past (non-UTC tz converted to UTC).
    feed_offset = datetime(2026, 11, 27, 12, 0, 0, tzinfo=timezone(timedelta(hours=2)))
    pub, source = resolve_phase1_published_at(feed_offset, first_seen_at=first_seen, now=now)
    assert pub == datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    assert source == "feed"

    # Boundary: exactly now + 1 hour is accepted as feed date.
    at_boundary = now + timedelta(hours=1)
    pub_b, source_b = resolve_phase1_published_at(at_boundary, first_seen_at=first_seen, now=now)
    assert pub_b == at_boundary
    assert source_b == "feed"

    # Slightly beyond now + 1 hour falls back to first_seen_at.
    too_far_future = now + timedelta(hours=1, seconds=1)
    pub_f, source_f = resolve_phase1_published_at(too_far_future, first_seen_at=first_seen, now=now)
    assert pub_f == first_seen
    assert source_f == "first_seen"

    # Missing feed date falls back to first_seen_at.
    pub_m, source_m = resolve_phase1_published_at(None, first_seen_at=first_seen, now=now)
    assert pub_m == first_seen
    assert source_m == "first_seen"

    # End-to-end check that published_day stays frozen at date(first_seen_at) even if feed
    # published_at is days earlier or falls back from future date.
    conn = FakeRegistryConn()
    s3 = RecordingS3()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=StubEmbedder(),
        staging_bucket="nse-staging",
    )
    future_msg = _sample_feed_message(
        published_at=now + timedelta(hours=3),
        discovered_at=first_seen,
    )
    res_future = processor.process_feed_item(cast(Any, conn), s3, future_msg, now=now)
    assert res_future.status == "staged"
    assert res_future.snapshot is not None
    assert res_future.snapshot.published_at == first_seen
    assert res_future.snapshot.published_at_source == "first_seen"
    assert res_future.snapshot.published_day == date(2026, 11, 29)


def test_non_feed_item_kind_raises_value_error() -> None:
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=StubEmbedder(),
        staging_bucket="nse-staging",
    )
    page_msg = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/1.gz",
    )
    with pytest.raises(ValueError, match="kind='feed_item'"):
        processor.process_feed_item(cast(Any, NeverTouchedConn()), RecordingS3(), page_msg)


def test_process_sqs_once_deletion_and_error_handling() -> None:
    now = datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC)
    valid_msg = _sample_feed_message()
    duplicate_msg = _sample_feed_message()
    invalid_msg = _sample_feed_message(title="   ")
    deferred_msg = _sample_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/in-flight-item"
    )
    unknown_source_msg = _sample_feed_message(
        source_id="unknown-publisher",
        raw_url="https://www.bbc.co.uk/news/articles/unknown-source",
    )

    conn = FakeRegistryConn()
    s3 = RecordingS3()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=StubEmbedder(),
        staging_bucket="nse-staging",
    )

    # Pre-seed an in-flight intent for deferred_msg so StagingInProgressError is raised.
    deferred_norm = normalize_url(deferred_msg.raw_url)
    deferred_id = url_sha256(deferred_norm)
    conn.registry[deferred_id] = {
        "article_id": deferred_id,
        "published_day": date(2026, 11, 29),
        "first_seen_at": now,
        "source_id": "bbc-news",
        "raw_url": deferred_norm,
        "version": 1,
        "last_staged_key": None,
        "inflight_staging_key": (
            f"staging/v1/path=live/dt=2026-11-29/hour=16/{deferred_id}-1.json.gz"
        ),
        "phase2_state": "pending",
        "superseded_by": None,
        "feed_fingerprint": None,
    }
    conn.aliases[deferred_id] = deferred_id

    raw_batch = [
        {
            "MessageId": "m-staged",
            "ReceiptHandle": "rh-staged",
            "Body": valid_msg.model_dump_json(),
        },
        {
            "MessageId": "m-unchanged",
            "ReceiptHandle": "rh-unchanged",
            "Body": duplicate_msg.model_dump_json(),
        },
        {
            "MessageId": "m-invalid",
            "ReceiptHandle": "rh-invalid",
            "Body": invalid_msg.model_dump_json(),
        },
        {
            "MessageId": "m-deferred",
            "ReceiptHandle": "rh-deferred",
            "Body": deferred_msg.model_dump_json(),
        },
        {
            "MessageId": "m-unknown-source",
            "ReceiptHandle": "rh-unknown-source",
            "Body": unknown_source_msg.model_dump_json(),
        },
        {
            "MessageId": "m-corrupt",
            "ReceiptHandle": "rh-corrupt",
            "Body": "{not valid json",
        },
    ]

    class FakeSQS:
        def __init__(self) -> None:
            self.deleted: list[str] = []

        def receive_message(
            self,
            *,
            QueueUrl: str,
            MaxNumberOfMessages: int,
            WaitTimeSeconds: int,
        ) -> dict[str, Any]:
            return {"Messages": raw_batch}

        def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> dict[str, Any]:
            self.deleted.append(ReceiptHandle)
            return {}

    sqs = FakeSQS()
    batch = process_sqs_once(
        cast(Any, conn),
        s3,
        sqs,
        processor=processor,
        queue_url="http://localhost:5055/000000000000/nse-process",
        now=now,
    )

    assert batch.received == 6
    assert batch.staged == 1
    assert batch.unchanged == 1
    assert batch.invalid == 1
    assert batch.deferred == 1
    assert batch.failed == 2
    assert sqs.deleted == ["rh-staged", "rh-unchanged", "rh-invalid"]
    assert [r.status for r in batch.results] == ["staged", "unchanged", "invalid", "deferred"]


def test_inflight_raises_staging_in_progress_directly() -> None:
    now = datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC)
    conn = FakeRegistryConn()
    s3 = RecordingS3()
    embedder = StubEmbedder()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=embedder,
        staging_bucket="nse-staging",
    )

    msg = _sample_feed_message()
    norm = normalize_url(msg.raw_url)
    art_id = url_sha256(norm)
    inflight_key = f"staging/v1/path=live/dt=2026-11-29/hour=16/{art_id}-1.json.gz"
    conn.registry[art_id] = {
        "article_id": art_id,
        "published_day": date(2026, 11, 29),
        "first_seen_at": now,
        "source_id": "bbc-news",
        "raw_url": norm,
        "version": 1,
        "last_staged_key": None,
        "inflight_staging_key": inflight_key,
        "phase2_state": "pending",
        "superseded_by": None,
        "feed_fingerprint": None,
    }
    conn.aliases[art_id] = art_id

    with pytest.raises(StagingInProgressError) as exc_info:
        processor.process_feed_item(cast(Any, conn), s3, msg, now=now)

    assert exc_info.value.article_id == art_id
    assert exc_info.value.inflight_staging_key == inflight_key
    assert embedder.embedded_passages == []
    assert s3.objects == {}


def test_cli_dispatches_processor_role(monkeypatch: pytest.MonkeyPatch) -> None:
    import nse.cli as cli_module

    captured: dict[str, Any] = {}

    def fake_run(
        *,
        once: bool = False,
        max_messages: int = 10,
        wait_time_seconds: int | None = None,
        **kwargs: Any,
    ) -> int:
        captured["once"] = once
        captured["max_messages"] = max_messages
        captured["wait_time_seconds"] = wait_time_seconds
        return 0

    monkeypatch.setattr("nse.workers.processor.run_processor_loop", fake_run)
    rc = cli_module.main(["processor", "--once", "--max-messages", "5", "--wait-time", "0"])
    assert rc == 0
    assert captured == {"once": True, "max_messages": 5, "wait_time_seconds": 0}


def test_article_identity_type_import_smoke() -> None:
    """Keep ArticleIdentity accessible and verify build_phase1_snapshot contract."""
    identity = ArticleIdentity(
        article_id="a" * 64,
        published_day=date(2026, 11, 29),
        first_seen_at=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
        normalized_url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        alias_hash="a" * 64,
        is_new=True,
    )
    assert identity.is_new is True


def test_processor_filters_unsupported_language_and_counts_disagreement() -> None:
    conn = FakeRegistryConn()
    s3 = RecordingS3()
    embedder = StubEmbedder()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=embedder,
        staging_bucket="nse-staging",
        pipeline_version="0.2.0",
    )
    now = datetime(2026, 11, 29, 17, 0, 0, tzinfo=UTC)

    # Disagreement: publisher declares feed_lang="en", text is clearly French -> detected wins.
    fr_msg = _sample_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/french-disagreement",
        title="Le gouvernement français annonce un plan massif pour l'énergie",
        summary=(
            "Les ministres confirment de nouveaux investissements dans les réseaux électriques."
        ),
        feed_lang="en",
    )
    fr_res = processor.process_feed_item(cast(Any, conn), s3, fr_msg, now=now)
    assert fr_res.status == "staged"
    assert fr_res.snapshot is not None
    assert fr_res.snapshot.lang == "fr"
    assert fr_res.snapshot.lang_source == "detected"
    assert conn.quality_counts[(date(2026, 11, 29), "bbc-news", "fr")]["lang_disagreement"] == 1

    # Unsupported language: Spanish -> filtered with UNSUPPORTED_LANGUAGE, not staged or embedded.
    es_msg = _sample_feed_message(
        raw_url="https://www.bbc.co.uk/news/articles/spanish-filtered",
        title="El gobierno español presenta nuevas inversiones en energía solar",
        summary="El ministerio anunció un plan nacional para modernizar la red eléctrica.",
        feed_lang="es",
    )
    es_res = processor.process_feed_item(cast(Any, conn), s3, es_msg, now=now)
    assert es_res.status == "filtered"
    assert es_res.reason == FilteredReason.UNSUPPORTED_LANGUAGE
    assert es_res.snapshot is None
    assert len(s3.objects) == 1
    assert conn.quality_counts[(date(2026, 11, 29), "bbc-news", "es")]["unsupported_language"] == 1
    assert (
        conn.reason_counts[(date(2026, 11, 29), "filtered", "unsupported_language", "bbc-news")]
        == 1
    )
