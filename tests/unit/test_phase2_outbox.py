"""Unit tests for Phase 2 outbox, sweeper thresholds, +24h re-check, and FeedPoller wiring."""

from __future__ import annotations

import threading
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import httpx
import psycopg
import pytest

import nse.cli as cli_module
from nse.config import Settings
from nse.contracts import EMBEDDING_DIM
from nse.contracts.messages import ArticleFetchMessage, ProcessMessage
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.staging.phase2_outbox import (
    DEFAULT_PHASE2_ENQUEUED_STALE_AFTER,
    DEFAULT_PHASE2_PENDING_STALE_AFTER,
    DEFAULT_PHASE2_RECHECK_DELAY,
    complete_phase2_fetch,
    compute_body_content_hash,
    enqueue_phase2_if_pending,
    mark_phase2_enqueued,
    should_skip_unchanged_body,
    sweep_phase2_outbox,
)
from nse.workers.feed_poller import DEFAULT_PHASE2_SWEEP_INTERVAL, FeedPoller
from nse.workers.processor import (
    Phase1Processor,
    handle_phase2_body_check,
    process_article_page_dedup,
)

T0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
FETCH_QUEUE_URL = "https://sqs.eu-west-1.amazonaws.com/123456789012/nse-article-fetch"


class _StubEmbedder:
    def __init__(self, model: str = "multilingual-e5-small@test-rev") -> None:
        self._model = model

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
        return [0.02] * EMBEDDING_DIM

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self.embed_passage(t) for t in texts]


class _RecordingS3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = "gzip",
        IfNoneMatch: str = "*",
    ) -> dict[str, Any]:
        self.objects[Key] = Body
        return {"ETag": '"stub"'}


def _sample_feed_message(**overrides: Any) -> ProcessMessage:
    base: dict[str, Any] = {
        "kind": "feed_item",
        "source_id": "bbc-news",
        "raw_url": "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?utm_source=rss",
        "bronze_pointer": "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/abc.gz",
        "feed_url": "https://feeds.bbci.co.uk/news/world/rss.xml",
        "feed_guid": "guid-123",
        "title": "Global energy summit opens",
        "summary": "Ministers meet to discuss grid capacity.",
        "published_at": datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 11, 29, 14, 15, 0, tzinfo=UTC),
        "categories": ["World", "Energy"],
        "feed_lang": "en",
        "discovered_at": datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC),
    }
    base.update(overrides)
    return ProcessMessage(**base)


class _FakeSQSSender:
    def __init__(self, *, on_send: Any = None) -> None:
        self.sent: list[dict[str, str]] = []
        self._on_send = on_send

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, Any]:
        if self._on_send is not None:
            self._on_send(QueueUrl, MessageBody)
        self.sent.append({"QueueUrl": QueueUrl, "MessageBody": MessageBody})
        return {"MessageId": f"msg-{len(self.sent)}"}

    @property
    def messages(self) -> list[ArticleFetchMessage]:
        return [ArticleFetchMessage.model_validate_json(m["MessageBody"]) for m in self.sent]


class _InMemoryOutboxConn:
    """In-memory fake Postgres connection modeling ctl.article_registry and ops.staged_log."""

    class _Info:
        def __init__(self) -> None:
            self.transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.registry: dict[str, dict[str, Any]] = {}
        self.aliases: dict[str, str] = {}
        self.staged_log: dict[str, dict[str, Any]] = {}
        self.now = T0

    def transaction(self) -> Any:
        conn = self

        class _Tx:
            def __enter__(self) -> _Tx:
                conn.info.transaction_status = psycopg.pq.TransactionStatus.INTRANS
                return self

            def __exit__(self, *args: Any) -> None:
                conn.info.transaction_status = psycopg.pq.TransactionStatus.IDLE

        return _Tx()

    def cursor(self) -> Any:
        conn = self

        class _Cur:
            def __init__(self) -> None:
                self._one: tuple[Any, ...] | None = None
                self._all: list[tuple[Any, ...]] = []

            def __enter__(self) -> _Cur:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def execute(self, query: str, params: Any = ()) -> None:
                q = " ".join(query.split())
                self._one = None
                self._all = []

                if "FROM ctl.blocklist" in q:
                    return

                if "FROM ctl.url_aliases AS a JOIN ctl.article_registry AS r" in q:
                    hashes = params[0]
                    for h in hashes:
                        if h in conn.aliases:
                            art = conn.registry[conn.aliases[h]]
                            self._one = (
                                art["article_id"],
                                art["published_day"],
                                art["first_seen_at"],
                                art["superseded_by"],
                            )
                            return
                    return

                if "INSERT INTO ctl.article_registry" in q:
                    article_id, published_day, first_seen_at, source_id, raw_url = params
                    if article_id not in conn.registry:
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
                            "phase2_due_at": None,
                            "phase2_enqueued_at": None,
                            "phase2_updated_at": None,
                            "phase2_recheck_done": False,
                            "last_body_content_hash": None,
                            "superseded_by": None,
                            "feed_fingerprint": None,
                            "created_at": first_seen_at,
                            "updated_at": first_seen_at,
                        }
                        self._one = (article_id, published_day, first_seen_at, None)
                    return

                if "INSERT INTO ctl.url_aliases" in q:
                    alias_hash, _url, _kind, article_id = params
                    conn.aliases.setdefault(alias_hash, article_id)
                    return

                if "SELECT last_staged_key, feed_fingerprint, inflight_staging_key" in q:
                    maybe_art = conn.registry.get(params[0])
                    if maybe_art is not None:
                        self._one = (
                            maybe_art["last_staged_key"],
                            maybe_art["feed_fingerprint"],
                            maybe_art["inflight_staging_key"],
                        )
                    return

                if "SELECT version, inflight_staging_key FROM ctl.article_registry" in q:
                    maybe_art = conn.registry.get(params[0])
                    if maybe_art is not None:
                        self._one = (maybe_art["version"], maybe_art["inflight_staging_key"])
                    return

                if "SET version = %s, inflight_staging_key = %s" in q:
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
                        and art["superseded_by"] is None
                        and art["phase2_state"] in (None, "none", "pending")
                    ):
                        art["phase2_state"] = "pending"
                        art["phase2_updated_at"] = conn.now
                    return

                if "INSERT INTO ops.staged_log" in q:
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
                    return

                if "SELECT inflight_staging_key FROM ctl.article_registry" in q:
                    maybe_art = conn.registry.get(params[0])
                    if maybe_art is not None:
                        self._one = (maybe_art["inflight_staging_key"],)
                    return

                if "UPDATE ops.staged_log SET state = 'written'" in q:
                    _written_utc, staging_key, article_id = params
                    rec = conn.staged_log.get(staging_key)
                    if (
                        rec is not None
                        and rec["article_id"] == article_id
                        and rec["state"] == "intended"
                    ):
                        rec["state"] = "written"
                        self._one = (staging_key,)
                    return

                if "SET last_staged_key = %s" in q:
                    staging_key, expected_inflight, feed_fingerprint, article_id = params
                    art = conn.registry[article_id]
                    art["last_staged_key"] = staging_key
                    if art["inflight_staging_key"] == expected_inflight:
                        art["inflight_staging_key"] = None
                    if feed_fingerprint is not None:
                        art["feed_fingerprint"] = feed_fingerprint
                    return

                if "SELECT phase2_state, superseded_by FROM ctl.article_registry" in q:
                    maybe_art = conn.registry.get(params[0])
                    if maybe_art is not None:
                        self._one = (maybe_art["phase2_state"], maybe_art["superseded_by"])
                    return

                if (
                    "SET phase2_state = 'recheck_enqueued'" in q
                    and "WHERE article_id = %s AND superseded_by" in q
                ):
                    ts1, ts2, article_id = params
                    maybe_art = conn.registry.get(article_id)
                    if (
                        maybe_art is not None
                        and maybe_art["superseded_by"] is None
                        and maybe_art["phase2_state"] in ("done", "recheck_enqueued")
                        and not maybe_art["phase2_recheck_done"]
                    ):
                        maybe_art["phase2_state"] = "recheck_enqueued"
                        maybe_art["phase2_enqueued_at"] = ts1 or conn.now
                        maybe_art["phase2_updated_at"] = ts2 or conn.now
                        maybe_art["phase2_due_at"] = None
                        self._one = (article_id,)
                    return

                if (
                    "SET phase2_state = 'enqueued'" in q
                    and "AND phase2_state IN ('pending', 'enqueued')" in q
                ):
                    ts1, ts2, article_id = params
                    maybe_art = conn.registry.get(article_id)
                    if (
                        maybe_art is not None
                        and maybe_art["superseded_by"] is None
                        and maybe_art["phase2_state"] in ("pending", "enqueued")
                    ):
                        maybe_art["phase2_state"] = "enqueued"
                        maybe_art["phase2_enqueued_at"] = ts1 or conn.now
                        maybe_art["phase2_updated_at"] = ts2 or conn.now
                        self._one = (article_id,)
                    return

                if "SELECT last_body_content_hash, phase2_state, phase2_recheck_done" in q:
                    maybe_art = conn.registry.get(params[0])
                    if maybe_art is not None:
                        self._one = (
                            maybe_art["last_body_content_hash"],
                            maybe_art["phase2_state"],
                            maybe_art["phase2_recheck_done"],
                        )
                    return

                if (
                    "SELECT phase2_state, phase2_due_at, phase2_recheck_done, "
                    "last_body_content_hash"
                ) in q:
                    maybe_art = conn.registry.get(params[0])
                    if maybe_art is not None:
                        self._one = (
                            maybe_art["phase2_state"],
                            maybe_art["phase2_due_at"],
                            maybe_art["phase2_recheck_done"],
                            maybe_art["last_body_content_hash"],
                        )
                    return

                if "SET phase2_state = 'frozen', phase2_recheck_done = TRUE" in q:
                    if len(params) == 2:
                        ref_now, article_id = params
                        body_hash = None
                    else:
                        ref_now, body_hash, article_id = params
                    art = conn.registry[article_id]
                    art["phase2_state"] = "frozen"
                    art["phase2_recheck_done"] = True
                    art["phase2_due_at"] = None
                    art["phase2_updated_at"] = ref_now
                    if body_hash is not None:
                        art["last_body_content_hash"] = body_hash
                    return

                if "SET last_body_content_hash = %s, phase2_updated_at = %s" in q:
                    body_hash, ref_now, article_id = params
                    art = conn.registry[article_id]
                    art["last_body_content_hash"] = body_hash
                    art["phase2_updated_at"] = ref_now
                    return

                if "SET phase2_state = 'done', phase2_due_at = %s" in q:
                    due_at, ref_now, body_hash, article_id = params
                    art = conn.registry[article_id]
                    art["phase2_state"] = "done"
                    art["phase2_due_at"] = due_at
                    art["phase2_updated_at"] = ref_now
                    if body_hash is not None:
                        art["last_body_content_hash"] = body_hash
                    return

                if "WHERE r.phase2_state = 'pending'" in q:
                    (limit,) = params
                    rows = []
                    for art in conn.registry.values():
                        if art["phase2_state"] != "pending" or art["superseded_by"] is not None:
                            continue
                        has_written = any(
                            sl["article_id"] == art["article_id"] and sl["state"] == "written"
                            for sl in conn.staged_log.values()
                        )
                        if has_written:
                            ts = art["phase2_updated_at"] or art["updated_at"] or art["created_at"]
                            rows.append((art["article_id"], art["source_id"], art["raw_url"], ts))
                    rows.sort(key=lambda r: (r[3], r[0]))
                    self._all = rows[:limit]
                    return

                if "WHERE r.phase2_state IN ('enqueued', 'recheck_enqueued')" in q:
                    cutoff, limit = params
                    stale_rows: list[tuple[Any, ...]] = []
                    for art in conn.registry.values():
                        if (
                            art["phase2_state"] in ("enqueued", "recheck_enqueued")
                            and art["superseded_by"] is None
                        ):
                            ts = (
                                art["phase2_enqueued_at"]
                                or art["phase2_updated_at"]
                                or art["updated_at"]
                                or art["created_at"]
                            )
                            if ts <= cutoff:
                                stale_rows.append(
                                    (
                                        art["article_id"],
                                        art["source_id"],
                                        art["raw_url"],
                                        art["phase2_state"],
                                        ts,
                                    )
                                )
                    stale_rows.sort(key=lambda r: (r[4], r[0]))
                    self._all = [(r[0], r[1], r[2], r[3]) for r in stale_rows[:limit]]
                    return

                if "WHERE r.phase2_state = 'done'" in q:
                    ref_now, limit = params
                    due_rows: list[tuple[Any, ...]] = []
                    for art in conn.registry.values():
                        if (
                            art["phase2_state"] == "done"
                            and not art["phase2_recheck_done"]
                            and art["superseded_by"] is None
                            and art["phase2_due_at"] is not None
                            and art["phase2_due_at"] <= ref_now
                        ):
                            due_rows.append(
                                (
                                    art["article_id"],
                                    art["source_id"],
                                    art["raw_url"],
                                    art["phase2_due_at"],
                                )
                            )
                    due_rows.sort(key=lambda r: (r[3], r[0]))
                    self._all = [(r[0], r[1], r[2]) for r in due_rows[:limit]]
                    return

                if "SET phase2_state = 'enqueued', phase2_enqueued_at = %s" in q:
                    ref_now1, ref_now2, article_id = params
                    maybe_art = conn.registry.get(article_id)
                    if (
                        maybe_art is not None
                        and maybe_art["phase2_state"] == "pending"
                        and maybe_art["superseded_by"] is None
                    ):
                        maybe_art["phase2_state"] = "enqueued"
                        maybe_art["phase2_enqueued_at"] = ref_now1
                        maybe_art["phase2_updated_at"] = ref_now2
                        self._one = (article_id,)
                    return

                if "SET phase2_enqueued_at = %s, phase2_updated_at = %s" in q:
                    ref_now1, ref_now2, article_id, current_state = params
                    maybe_art = conn.registry.get(article_id)
                    if (
                        maybe_art is not None
                        and maybe_art["phase2_state"] == current_state
                        and maybe_art["superseded_by"] is None
                    ):
                        maybe_art["phase2_enqueued_at"] = ref_now1
                        maybe_art["phase2_updated_at"] = ref_now2
                        self._one = (article_id,)
                    return

                if "SET phase2_state = 'recheck_enqueued', phase2_enqueued_at = %s" in q:
                    ref_now1, ref_now2, article_id = params
                    maybe_art = conn.registry.get(article_id)
                    if (
                        maybe_art is not None
                        and maybe_art["phase2_state"] == "done"
                        and not maybe_art["phase2_recheck_done"]
                        and maybe_art["superseded_by"] is None
                    ):
                        maybe_art["phase2_state"] = "recheck_enqueued"
                        maybe_art["phase2_enqueued_at"] = ref_now1
                        maybe_art["phase2_updated_at"] = ref_now2
                        maybe_art["phase2_due_at"] = None
                        self._one = (article_id,)
                    return

                if "INSERT INTO ops.quality_counts" in q:
                    return

                raise AssertionError(f"Unexpected SQL in _InMemoryOutboxConn: {q}")

            def fetchone(self) -> tuple[Any, ...] | None:
                return self._one

            def fetchall(self) -> list[tuple[Any, ...]]:
                return self._all

        return _Cur()


def _seed_article(
    conn: _InMemoryOutboxConn,
    article_id: str,
    *,
    phase2_state: str | None = "pending",
    phase2_due_at: datetime | None = None,
    phase2_enqueued_at: datetime | None = None,
    phase2_updated_at: datetime | None = None,
    phase2_recheck_done: bool = False,
    last_body_content_hash: str | None = None,
    superseded_by: str | None = None,
    staged_state: str | None = "written",
    raw_url: str | None = None,
) -> None:
    url = raw_url or f"https://www.bbc.co.uk/news/articles/{article_id}"
    conn.registry[article_id] = {
        "article_id": article_id,
        "published_day": date(2026, 11, 29),
        "first_seen_at": T0,
        "source_id": "bbc-news",
        "raw_url": url,
        "version": 1,
        "last_staged_key": (
            f"staging/v1/path=live/dt=2026-11-29/hour=12/{article_id}-1.json.gz"
            if staged_state == "written"
            else None
        ),
        "inflight_staging_key": None,
        "phase2_state": phase2_state,
        "phase2_due_at": phase2_due_at,
        "phase2_enqueued_at": phase2_enqueued_at,
        "phase2_updated_at": phase2_updated_at or T0,
        "phase2_recheck_done": phase2_recheck_done,
        "last_body_content_hash": last_body_content_hash,
        "superseded_by": superseded_by,
        "feed_fingerprint": "fp-1",
        "created_at": T0,
        "updated_at": T0,
    }
    if staged_state is not None:
        key = f"staging/v1/path=live/dt=2026-11-29/hour=12/{article_id}-1.json.gz"
        conn.staged_log[key] = {
            "staging_key": key,
            "article_id": article_id,
            "version": 1,
            "hour": T0,
            "path": "live",
            "state": staged_state,
        }


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english")},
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


def test_sweeper_pending_written_vs_intended_and_abandoned() -> None:
    conn = _InMemoryOutboxConn()
    sqs = _FakeSQSSender()

    _seed_article(conn, "art-written-fresh", phase2_state="pending", staged_state="written")
    _seed_article(
        conn,
        "art-written-stale",
        phase2_state="pending",
        staged_state="written",
        phase2_updated_at=T0 - timedelta(minutes=10),
    )
    _seed_article(conn, "art-intended-only", phase2_state="pending", staged_state="intended")
    _seed_article(conn, "art-abandoned-only", phase2_state="pending", staged_state="abandoned")
    _seed_article(conn, "art-no-log", phase2_state="pending", staged_state=None)

    tx_statuses: list[psycopg.pq.TransactionStatus] = []
    spy_sqs = _FakeSQSSender(
        on_send=lambda _q, _b: tx_statuses.append(conn.info.transaction_status)
    )

    report = sweep_phase2_outbox(cast(Any, conn), spy_sqs, FETCH_QUEUE_URL, now=T0)

    assert report.inspected_pending == 2
    assert report.enqueued_pending == 2
    assert report.stale_pending == 1
    assert report.total_sent == 2
    assert set(report.enqueued_pending_ids) == {"art-written-fresh", "art-written-stale"}
    assert tx_statuses == [
        psycopg.pq.TransactionStatus.IDLE,
        psycopg.pq.TransactionStatus.IDLE,
    ]
    assert conn.registry["art-written-fresh"]["phase2_state"] == "enqueued"
    assert conn.registry["art-written-stale"]["phase2_state"] == "enqueued"
    assert conn.registry["art-intended-only"]["phase2_state"] == "pending"
    assert conn.registry["art-abandoned-only"]["phase2_state"] == "pending"
    assert conn.registry["art-no-log"]["phase2_state"] == "pending"
    assert all(m.recheck is False for m in spy_sqs.messages)

    # Second sweep immediately after does not re-send fresh enqueued rows.
    report2 = sweep_phase2_outbox(
        cast(Any, conn), sqs, FETCH_QUEUE_URL, now=T0 + timedelta(minutes=1)
    )
    assert report2.total_sent == 0


def test_sweeper_stale_enqueued_2h_and_terminal_exclusions() -> None:
    conn = _InMemoryOutboxConn()
    sqs = _FakeSQSSender()

    _seed_article(
        conn,
        "art-enqueued-fresh",
        phase2_state="enqueued",
        phase2_enqueued_at=T0 - timedelta(hours=1, minutes=59),
    )
    _seed_article(
        conn,
        "art-enqueued-stale",
        phase2_state="enqueued",
        phase2_enqueued_at=T0 - timedelta(hours=2, minutes=1),
    )
    _seed_article(
        conn,
        "art-recheck-stale",
        phase2_state="recheck_enqueued",
        phase2_enqueued_at=T0 - timedelta(hours=2, minutes=5),
    )
    _seed_article(
        conn,
        "art-superseded",
        phase2_state="enqueued",
        phase2_enqueued_at=T0 - timedelta(hours=5),
        superseded_by="survivor-1",
    )
    _seed_article(conn, "art-none", phase2_state="none")
    _seed_article(conn, "art-skipped", phase2_state="skipped")
    _seed_article(conn, "art-frozen", phase2_state="frozen", phase2_recheck_done=True)

    report = sweep_phase2_outbox(
        cast(Any, conn),
        sqs,
        FETCH_QUEUE_URL,
        now=T0,
        pending_stale_after=DEFAULT_PHASE2_PENDING_STALE_AFTER,
        enqueued_stale_after=DEFAULT_PHASE2_ENQUEUED_STALE_AFTER,
    )

    assert report.re_enqueued_stale == 2
    assert report.total_sent == 2
    assert set(report.re_enqueued_stale_ids) == {"art-enqueued-stale", "art-recheck-stale"}
    by_id = {m.article_id: m for m in sqs.messages}
    assert by_id["art-enqueued-stale"].recheck is False
    assert by_id["art-recheck-stale"].recheck is True
    assert conn.registry["art-enqueued-stale"]["phase2_enqueued_at"] == T0
    assert conn.registry["art-enqueued-fresh"]["phase2_enqueued_at"] == T0 - timedelta(
        hours=1, minutes=59
    )


def test_24h_recheck_and_strict_frozen_guarantee() -> None:
    conn = _InMemoryOutboxConn()
    sqs = _FakeSQSSender()
    _seed_article(conn, "art-lifecycle", phase2_state="enqueued")

    body_hash_v1 = compute_body_content_hash("Initial long body text " * 20)
    t_done = T0
    outcome1 = complete_phase2_fetch(
        cast(Any, conn),
        "art-lifecycle",
        body_content_hash=body_hash_v1,
        is_recheck=False,
        now=t_done,
    )
    assert outcome1.new_state == "done"
    assert outcome1.phase2_due_at == t_done + DEFAULT_PHASE2_RECHECK_DELAY
    assert outcome1.phase2_recheck_done is False
    assert outcome1.last_body_content_hash == body_hash_v1

    # Duplicate initial fetch with same hash must NOT reset phase2_due_at.
    dup_outcome = complete_phase2_fetch(
        cast(Any, conn),
        "art-lifecycle",
        body_content_hash=body_hash_v1,
        is_recheck=False,
        now=t_done + timedelta(hours=3),
    )
    assert dup_outcome.new_state == "done"
    assert dup_outcome.phase2_due_at == t_done + DEFAULT_PHASE2_RECHECK_DELAY
    assert dup_outcome.unchanged_body is True

    # At +23h59m -> nothing sent.
    r_23h = sweep_phase2_outbox(
        cast(Any, conn),
        sqs,
        FETCH_QUEUE_URL,
        now=t_done + timedelta(hours=23, minutes=59),
    )
    assert r_23h.total_sent == 0

    # At +24h -> exactly 1 re-check sent.
    t_24h = t_done + timedelta(hours=24)
    r_24h = sweep_phase2_outbox(cast(Any, conn), sqs, FETCH_QUEUE_URL, now=t_24h)
    assert r_24h.enqueued_recheck == 1
    assert r_24h.total_sent == 1
    assert r_24h.enqueued_recheck_ids == ("art-lifecycle",)
    assert len(sqs.messages) == 1
    assert sqs.messages[0].recheck is True
    assert conn.registry["art-lifecycle"]["phase2_state"] == "recheck_enqueued"
    assert conn.registry["art-lifecycle"]["phase2_due_at"] is None

    # Complete re-check -> frozen forever.
    t_recheck_done = t_24h + timedelta(minutes=2)
    outcome2 = complete_phase2_fetch(
        cast(Any, conn),
        "art-lifecycle",
        body_content_hash=compute_body_content_hash("Updated body text " * 20),
        is_recheck=True,
        now=t_recheck_done,
    )
    assert outcome2.new_state == "frozen"
    assert outcome2.phase2_recheck_done is True
    assert outcome2.phase2_due_at is None

    # Further completion calls or sweeps at +48h and +72h send ZERO messages.
    outcome3 = complete_phase2_fetch(
        cast(Any, conn),
        "art-lifecycle",
        body_content_hash="other-hash",
        is_recheck=False,
        now=t_done + timedelta(hours=30),
    )
    assert outcome3.already_frozen is True
    assert outcome3.new_state == "frozen"
    assert outcome3.phase2_due_at is None

    r_48h = sweep_phase2_outbox(
        cast(Any, conn), sqs, FETCH_QUEUE_URL, now=t_done + timedelta(hours=48)
    )
    r_72h = sweep_phase2_outbox(
        cast(Any, conn), sqs, FETCH_QUEUE_URL, now=t_done + timedelta(hours=72)
    )
    assert r_48h.total_sent == 0
    assert r_72h.total_sent == 0
    assert len(sqs.messages) == 1


def test_unchanged_body_content_hash_skips_and_freezes_recheck() -> None:
    conn = _InMemoryOutboxConn()
    body_text = "Full article body text with enough content to pass threshold. " * 10
    body_hash = compute_body_content_hash(body_text)
    _seed_article(
        conn,
        "art-dedup",
        phase2_state="done",
        phase2_due_at=T0 + timedelta(hours=24),
        last_body_content_hash=body_hash,
    )

    assert should_skip_unchanged_body(cast(Any, conn), "art-dedup", body_hash) is True
    assert should_skip_unchanged_body(cast(Any, conn), "art-dedup", "different-hash") is False
    assert should_skip_unchanged_body(cast(Any, conn), "art-dedup", None) is False

    # Simulate +24h recheck arriving with identical body -> freezes without new version.
    conn.registry["art-dedup"]["phase2_state"] = "recheck_enqueued"
    conn.registry["art-dedup"]["phase2_due_at"] = None
    msg = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/art-dedup",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/b.gz",
        article_id="art-dedup",
    )
    check = process_article_page_dedup(
        cast(Any, conn),
        msg,
        body_text=body_text,
        is_recheck=True,
        now=T0 + timedelta(hours=24),
    )
    assert check.status == "unchanged"
    assert conn.registry["art-dedup"]["phase2_state"] == "frozen"
    assert conn.registry["art-dedup"]["phase2_recheck_done"] is True
    assert conn.registry["art-dedup"]["phase2_due_at"] is None
    assert conn.registry["art-dedup"]["version"] == 1

    # Different body text reports changed.
    changed = handle_phase2_body_check(
        cast(Any, conn),
        article_id="art-dedup",
        body_text="New corrected body text " * 20,
    )
    assert changed.status == "changed"


def test_processor_enqueues_phase2_after_tx2_and_preserves_done_frozen_on_tx1() -> None:
    conn = _InMemoryOutboxConn()
    s3 = _RecordingS3()
    sqs = _FakeSQSSender()
    processor = Phase1Processor(
        seed_config=_seed_config(),
        embedder=_StubEmbedder(),
        staging_bucket="nse-staging",
        sqs_client=sqs,
        article_fetch_queue_url=FETCH_QUEUE_URL,
    )
    msg = _sample_feed_message()
    res = processor.process_feed_item(cast(Any, conn), s3, msg, now=T0)
    assert res.status == "staged"
    assert res.article_id is not None
    assert len(sqs.messages) == 1
    assert sqs.messages[0].article_id == res.article_id
    assert sqs.messages[0].recheck is False
    assert conn.registry[res.article_id]["phase2_state"] == "enqueued"
    assert conn.registry[res.article_id]["phase2_enqueued_at"] == T0

    # Complete Phase 2 -> done; subsequent Tx1 feed update must NOT reset phase2_state to pending.
    complete_phase2_fetch(
        cast(Any, conn),
        res.article_id,
        body_content_hash="hash-1",
        now=T0 + timedelta(minutes=5),
    )
    updated_msg = _sample_feed_message(summary="Updated RSS summary")
    res2 = processor.process_feed_item(
        cast(Any, conn),
        s3,
        updated_msg,
        now=T0 + timedelta(minutes=10),
    )
    assert res2.status == "staged"
    assert res2.version == 2
    assert conn.registry[res.article_id]["phase2_state"] == "done"
    assert len(sqs.messages) == 1  # No extra fetch message emitted.

    # enqueue_phase2_if_pending returns False when state != 'pending'.
    assert (
        enqueue_phase2_if_pending(
            cast(Any, conn),
            sqs,
            FETCH_QUEUE_URL,
            article_id=res.article_id,
            raw_url=msg.raw_url,
            source_id="bbc-news",
        )
        is False
    )

    # mark_phase2_enqueued returns False for frozen/done.
    assert mark_phase2_enqueued(cast(Any, conn), res.article_id, is_recheck=False) is False

    # Also verify stage_snapshot sets source_id/raw_url cleanly.
    assert conn.registry[res.article_id]["source_id"] == "bbc-news"
    assert (
        conn.registry[res.article_id]["raw_url"]
        == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    )


def test_feed_poller_5m_sweeper_scheduling_and_cli_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert DEFAULT_PHASE2_SWEEP_INTERVAL.total_seconds() == 300

    # 1. CLI --sweep-phase2 dispatches cleanly
    captured: dict[str, Any] = {}

    def _fake_run(**kwargs: Any) -> int:
        captured.update(kwargs)
        return 0

    monkeypatch.setattr("nse.workers.feed_poller.run_feed_poller_loop", _fake_run)
    rc = cli_module.main(["feed-poller", "--sweep-phase2"])
    assert rc == 0
    assert captured["sweep_phase2"] is True

    # 2. run_forever invokes sweep_phase2_once at 5-minute intervals
    conn = _InMemoryOutboxConn()
    sweep_times: list[datetime] = []
    stop_event = threading.Event()
    times = iter(
        [
            T0,
            T0 + timedelta(minutes=2),
            T0 + timedelta(minutes=4, seconds=59),
            T0 + timedelta(minutes=5),
        ]
    )

    class _DummyPgConnect:
        def __call__(self, _url: str) -> Any:
            return self

        def __enter__(self) -> Any:
            return conn

        def __exit__(self, *args: Any) -> None:
            return None

    monkeypatch.setattr("nse.workers.feed_poller.psycopg.connect", _DummyPgConnect())
    monkeypatch.setattr("nse.workers.feed_poller.disable_dead_feeds", lambda *_a, **_kw: [])

    http = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(304)))
    with FeedPoller(Settings(), http_client=http) as poller:
        monkeypatch.setattr(poller, "poll_all_feeds", lambda *_a, **_kw: [])

        def _fake_sweep(
            _conn: Any,
            _sqs: Any,
            *,
            article_fetch_queue_url: str,
            now: datetime | None = None,
            **_kw: Any,
        ) -> Any:
            assert article_fetch_queue_url == FETCH_QUEUE_URL
            assert now is not None
            sweep_times.append(now)
            if len(sweep_times) == 2:
                stop_event.set()
            return sweep_phase2_outbox(cast(Any, conn), _FakeSQSSender(), FETCH_QUEUE_URL, now=now)

        monkeypatch.setattr(poller, "sweep_phase2_once", _fake_sweep)
        monkeypatch.setattr(stop_event, "wait", lambda timeout=None: stop_event.is_set())

        rc_loop = poller.run_forever(
            seed_config=_seed_config(),
            queue_url="https://sqs.eu-west-1.amazonaws.com/123456789012/nse-process",
            article_fetch_queue_url=FETCH_QUEUE_URL,
            bronze_bucket="nse-bronze",
            interval_seconds=1,
            stop_event=stop_event,
            s3_client=cast(Any, _RecordingS3()),
            sqs_client=cast(Any, _FakeSQSSender()),
            now_fn=lambda: next(times),
        )

    assert rc_loop == 0
    assert sweep_times == [T0, T0 + timedelta(minutes=5)]
