"""Offline unit tests for in-process search result and query-embedding cache (TASK-44, D15)."""

from __future__ import annotations

import logging
import string
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
import pytest_socket
from fastapi.testclient import TestClient

import nse.api.app as api_app_module
from nse.admin.apikeys import ApiKeyRecord
from nse.api import (
    DEFAULT_EMBEDDING_CACHE_MAXSIZE,
    DEFAULT_EMBEDDING_CACHE_TTL_SECONDS,
    DEFAULT_RESULT_CACHE_MAXSIZE,
    DEFAULT_RESULT_CACHE_TTL_SECONDS,
    BoundedTTLCache,
    SearchCache,
    create_app,
    hash_embedding_key,
    hash_search_result_key,
    hybrid_search,
)
from nse.config import Settings
from nse.contracts.snapshots import EMBEDDING_DIM
from nse.seeds import load_seed_config

_HEX_DIGITS = frozenset("0123456789abcdef")


@pytest.fixture(autouse=True)
def _allow_asyncio_unix_self_pipe(pytestconfig: pytest.Config) -> Iterator[None]:
    """Allow AF_UNIX socketpair for asyncio's event loop while keeping IP sockets blocked."""
    if pytestconfig.getoption("--disable-socket"):
        pytest_socket.enable_socket()
        pytest_socket.disable_socket(allow_unix_socket=True)
    yield


class _CountingEmbedder:
    def __init__(self) -> None:
        self.calls: list[str] = []

    @property
    def embedding_model(self) -> str:
        return "stub-e5@cache-test"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def _vec(self) -> list[float]:
        vec = [0.0] * EMBEDDING_DIM
        vec[0] = 1.0
        return vec

    def embed_query(self, text: str) -> list[float]:
        self.calls.append(text)
        return self._vec()

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [self.embed_query(t) for t in texts]

    def embed_passage(self, text: str) -> list[float]:
        return self._vec()

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._vec() for _ in texts]


class _CountingCursor:
    def __init__(self, fetchall_results: list[list[tuple[Any, ...]]], log: list[str]) -> None:
        self._fetchall_results = list(fetchall_results)
        self._log = log

    def __enter__(self) -> _CountingCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, query: str, _params: Any = None) -> None:
        self._log.append(query)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._fetchall_results.pop(0) if self._fetchall_results else []


class _CountingConnection:
    def __init__(self, rows_per_call: list[list[tuple[Any, ...]]]) -> None:
        self._rows_per_call = rows_per_call
        self.search_transactions = 0
        self.executed_queries: list[str] = []

    @contextmanager
    def transaction(self) -> Any:
        self.search_transactions += 1
        yield

    def cursor(self) -> _CountingCursor:
        return _CountingCursor(self._rows_per_call, self.executed_queries)

    def __enter__(self) -> _CountingConnection:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def _active_key_record() -> ApiKeyRecord:
    now = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    return ApiKeyRecord(
        key_id="00000000-0000-0000-0000-000000000044",
        owner="cache-unit-test",
        key_prefix="nse_cache44",
        created_at=now,
        revoked_at=None,
        last_used_at=now,
    )


def _sample_article_rows(now: datetime) -> list[list[tuple[Any, ...]]]:
    return [
        [("art-1",)],  # lexical
        [("art-1",)],  # dense
        [
            (
                "art-1",
                "https://www.bbc.co.uk/news/energy-1",
                None,
                "European grid expansion",
                "Summary of European grid expansion.",
                "rss",
                "bbc-news",
                "en",
                now,
                None,
            )
        ],
    ]


def test_default_cache_ttls_and_bounds() -> None:
    cfg = Settings()
    assert DEFAULT_RESULT_CACHE_TTL_SECONDS == 120
    assert DEFAULT_EMBEDDING_CACHE_TTL_SECONDS == 86400
    assert cfg.search_result_cache_ttl_seconds == 120
    assert cfg.query_embedding_cache_ttl_seconds == 86400
    assert cfg.search_result_cache_maxsize == DEFAULT_RESULT_CACHE_MAXSIZE > 0
    assert cfg.query_embedding_cache_maxsize == DEFAULT_EMBEDDING_CACHE_MAXSIZE > 0


def test_bounded_ttl_cache_evicts_lru_and_expires_entries() -> None:
    now = [100.0]
    cache: BoundedTTLCache[str] = BoundedTTLCache(
        maxsize=2,
        ttl_seconds=10.0,
        clock=lambda: now[0],
    )

    cache.set("k1", "v1")
    cache.set("k2", "v2")
    assert len(cache) == 2

    # Touch k1 so k2 becomes least-recently-used.
    assert cache.get("k1") == "v1"
    cache.set("k3", "v3")
    assert len(cache) == 2
    assert cache.get("k2") is None
    assert cache.get("k1") == "v1"
    assert cache.get("k3") == "v3"

    # Advance past TTL -> remaining entries expire.
    now[0] = 110.0
    assert cache.get("k1") is None
    assert cache.get("k3") is None
    assert len(cache) == 0


def test_repeated_identical_request_within_2_minutes_is_served_from_cache(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now_s = [0.0]
    t0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    embedder = _CountingEmbedder()
    db_calls: list[_CountingConnection] = []

    def _fake_connect(_url: str) -> _CountingConnection:
        conn = _CountingConnection(_sample_article_rows(t0))
        db_calls.append(conn)
        return conn

    monkeypatch.setattr(psycopg, "connect", _fake_connect)
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    search_cache = SearchCache.from_settings(clock=lambda: now_s[0])
    app = create_app(
        Settings(),
        seed_config=load_seed_config(),
        embedder=embedder,
        search_cache=search_cache,
    )
    client = TestClient(app)
    headers = {"Authorization": "Bearer nse_valid_test_token_123456"}

    # 1. First request -> cache miss: calls embedder and queries serve.articles.
    resp1 = client.get(
        "/v1/search",
        params={"q": "renewable energy", "lang": "en", "limit": 5},
        headers=headers,
    )
    assert resp1.status_code == 200
    assert len(embedder.calls) == 1
    assert db_calls[0].search_transactions == 1
    assert len(db_calls[0].executed_queries) == 3

    # 2. Repeated identical request at t=60s (< 120s) -> served from result cache!
    now_s[0] = 60.0
    resp2 = client.get(
        "/v1/search",
        params={"q": "  renewable energy  ", "lang": "en", "limit": 5},
        headers=headers,
    )
    assert resp2.status_code == 200
    assert resp2.json() == resp1.json()
    assert len(embedder.calls) == 1
    # Second connection was opened for auth only; zero search transactions or SQL queries ran.
    assert db_calls[1].search_transactions == 0
    assert db_calls[1].executed_queries == []
    assert search_cache.results.hits == 1
    assert search_cache.results.misses == 1


def test_result_expires_after_120s_and_embedding_expires_after_86400s() -> None:
    now_s = [0.0]
    t0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    seeds = load_seed_config()
    embedder = _CountingEmbedder()
    cache = SearchCache.from_settings(clock=lambda: now_s[0])

    # t = 0: both result and embedding miss.
    conn0 = _CountingConnection(_sample_article_rows(t0))
    hybrid_search(
        conn0,  # type: ignore[arg-type]
        query="european grid",
        embedder=embedder,
        seed_config=seeds,
        now=t0,
        cache=cache,
    )
    assert len(embedder.calls) == 1
    assert conn0.search_transactions == 1

    # t = 119.9: result cache still valid -> neither DB nor embedder called.
    now_s[0] = 119.9
    conn1 = _CountingConnection(_sample_article_rows(t0))
    hybrid_search(
        conn1,  # type: ignore[arg-type]
        query="european grid",
        embedder=embedder,
        seed_config=seeds,
        now=t0,
        cache=cache,
    )
    assert len(embedder.calls) == 1
    assert conn1.search_transactions == 0

    # t = 120.0: result cache expired (2 min), embedding cache still valid (< 24h).
    now_s[0] = 120.0
    conn2 = _CountingConnection(_sample_article_rows(t0))
    hybrid_search(
        conn2,  # type: ignore[arg-type]
        query="european grid",
        embedder=embedder,
        seed_config=seeds,
        now=t0,
        cache=cache,
    )
    assert conn2.search_transactions == 1
    assert len(embedder.calls) == 1  # Still 1: embedding served from 24h cache!

    # t = 86399.9: different limit (result miss), embedding still valid (< 24h).
    now_s[0] = 86399.9
    conn3 = _CountingConnection(_sample_article_rows(t0))
    hybrid_search(
        conn3,  # type: ignore[arg-type]
        query="european grid",
        embedder=embedder,
        seed_config=seeds,
        limit=5,
        now=t0,
        cache=cache,
    )
    assert conn3.search_transactions == 1
    assert len(embedder.calls) == 1

    # t = 86400.0: embedding cache expired (24h) -> embedder called again.
    now_s[0] = 86400.0
    conn4 = _CountingConnection(_sample_article_rows(t0))
    hybrid_search(
        conn4,  # type: ignore[arg-type]
        query="european grid",
        embedder=embedder,
        seed_config=seeds,
        limit=6,
        now=t0,
        cache=cache,
    )
    assert conn4.search_transactions == 1
    assert len(embedder.calls) == 2


def test_cache_keys_are_sha256_hashes_and_raw_query_never_appears_in_keys_entries_or_logs(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sentinel_query = "SECRET_CACHE_RAW_QUERY_SENTINEL_44"
    t0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    embedder = _CountingEmbedder()

    monkeypatch.setattr(
        psycopg,
        "connect",
        lambda _url: _CountingConnection(_sample_article_rows(t0)),
    )
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    search_cache = SearchCache.from_settings()
    app = create_app(
        Settings(),
        seed_config=load_seed_config(),
        embedder=embedder,
        search_cache=search_cache,
    )
    client = TestClient(app)
    headers = {"Authorization": "Bearer nse_valid_test_token_123456"}

    caplog.set_level(logging.DEBUG)
    for logger_name in ("nse", "nse.api", "fastapi", "uvicorn"):
        caplog.set_level(logging.DEBUG, logger=logger_name)

    client_loggers = [logging.getLogger(name) for name in ("httpx", "httpx2", "httpcore")]
    prev_disabled = [lg.disabled for lg in client_loggers]
    for lg in client_loggers:
        lg.disabled = True
    try:
        resp1 = client.get("/v1/search", params={"q": sentinel_query}, headers=headers)
        resp2 = client.get("/v1/search", params={"q": sentinel_query}, headers=headers)
    finally:
        for lg, prev in zip(client_loggers, prev_disabled, strict=True):
            lg.disabled = prev

    assert resp1.status_code == 200
    assert resp2.status_code == 200
    assert sentinel_query not in resp1.text
    assert sentinel_query not in resp2.text

    result_keys = search_cache.results.keys()
    emb_keys = search_cache.embeddings.keys()
    assert len(result_keys) == 1
    assert len(emb_keys) == 1

    # Keys must be 64-char SHA-256 hex digests, never containing raw query text.
    for key in (*result_keys, *emb_keys):
        assert len(key) == 64
        assert set(key) <= _HEX_DIGITS
        assert sentinel_query not in key

    # Cached values/entries must never contain raw query text.
    assert sentinel_query not in repr(search_cache.results._entries)
    assert sentinel_query not in repr(search_cache.embeddings._entries)

    # Direct key helpers also produce deterministic SHA-256 hex digests.
    emb_key = hash_embedding_key(sentinel_query, embedding_model=embedder.embedding_model)
    res_key = hash_search_result_key(
        clean_query=sentinel_query,
        embedding_model=embedder.embedding_model,
        lang=None,
        source=None,
        from_dt=None,
        to_dt=None,
        sort="relevance",
        recency_bias=1.0,
        limit=10,
        cursor=None,
        debug=False,
        candidate_limit=100,
        rrf_k=60,
    )
    assert emb_key == emb_keys[0]
    assert res_key == result_keys[0]
    assert all(ch in string.hexdigits for ch in emb_key)

    # Logs must never contain the raw query on miss or hit.
    for record in caplog.records:
        assert sentinel_query not in record.getMessage()
        assert sentinel_query not in repr(record.args)
        assert sentinel_query not in repr(record.__dict__)


def test_app_cache_respects_bounded_maxsize_lru_eviction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    t0 = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    embedder = _CountingEmbedder()

    monkeypatch.setattr(
        psycopg,
        "connect",
        lambda _url: _CountingConnection(_sample_article_rows(t0)),
    )
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    cfg = Settings(
        search_result_cache_maxsize=2,
        query_embedding_cache_maxsize=2,
    )
    app = create_app(cfg, seed_config=load_seed_config(), embedder=embedder)
    client = TestClient(app)
    headers = {"Authorization": "Bearer nse_valid_test_token_123456"}

    assert client.get("/v1/search", params={"q": "query one"}, headers=headers).status_code == 200
    assert client.get("/v1/search", params={"q": "query two"}, headers=headers).status_code == 200
    assert len(embedder.calls) == 2

    # Access "query one" with a different limit -> misses result cache, hits embedding cache
    # so "query one" becomes MRU in BOTH caches and "query two" becomes LRU in BOTH caches.
    assert (
        client.get("/v1/search", params={"q": "query one", "limit": 5}, headers=headers).status_code
        == 200
    )
    assert len(embedder.calls) == 2

    # Insert "query three" -> evicts "query two" from embeddings; "query one" (limit=5) and
    # "query three" remain in results.
    assert client.get("/v1/search", params={"q": "query three"}, headers=headers).status_code == 200
    assert len(embedder.calls) == 3
    assert len(app.state.search_cache.results) == 2
    assert len(app.state.search_cache.embeddings) == 2

    # "query one" (limit=5) is still in both caches (no new embedder call);
    # "query two" was evicted from both caches (miss -> embedder called).
    assert (
        client.get("/v1/search", params={"q": "query one", "limit": 5}, headers=headers).status_code
        == 200
    )
    assert len(embedder.calls) == 3
    assert client.get("/v1/search", params={"q": "query two"}, headers=headers).status_code == 200
    assert len(embedder.calls) == 4
