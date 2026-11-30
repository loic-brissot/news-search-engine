"""Offline unit tests for hybrid search, RRF, truncation, and FastAPI app (TASK-12)."""

from __future__ import annotations

import logging
import math
import tomllib
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pytest
import pytest_socket
import uvicorn
from fastapi.testclient import TestClient
from pydantic import ValidationError

import nse
import nse.api.app as api_app_module
import nse.cli as root_cli
from nse.admin.apikeys import ApiKeyRecord, create_api_key
from nse.api import (
    CANDIDATE_LIMIT,
    MAX_SUMMARY_CHARS,
    RRF_K,
    SearchArticleResult,
    create_app,
    fuse_rrf,
    hybrid_search,
    run_api_server,
    truncate_summary,
)
from nse.config import Settings
from nse.contracts.snapshots import EMBEDDING_DIM
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig, load_seed_config

REPO_ROOT = Path(__file__).resolve().parents[2]
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"


@pytest.fixture(autouse=True)
def _allow_asyncio_unix_self_pipe(pytestconfig: pytest.Config) -> Iterator[None]:
    """Allow AF_UNIX socketpair for asyncio's event loop while keeping IP sockets blocked."""
    if pytestconfig.getoption("--disable-socket"):
        pytest_socket.enable_socket()
        pytest_socket.disable_socket(allow_unix_socket=True)
    yield


class _StubEmbedder:
    """Deterministic offline Embedder stub that records calls without network or ONNX."""

    def __init__(self, hot_index: int = 0) -> None:
        self._hot_index = hot_index
        self.queries: list[str] = []

    @property
    def embedding_model(self) -> str:
        return "stub-e5@test"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def _vec(self) -> list[float]:
        vec = [0.0] * EMBEDDING_DIM
        vec[self._hot_index] = 1.0
        return vec

    def embed_query(self, text: str) -> list[float]:
        self.queries.append(text)
        return self._vec()

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [self.embed_query(t) for t in texts]

    def embed_passage(self, text: str) -> list[float]:
        return self._vec()

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._vec() for _ in texts]


class _FakeCursor:
    def __init__(self, fetchall_results: list[list[tuple[Any, ...]]]) -> None:
        self._fetchall_results = list(fetchall_results)
        self.executed: list[tuple[str, Any]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        self.executed.append((query, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._fetchall_results.pop(0) if self._fetchall_results else []

    def fetchone(self) -> Any:
        rows = self.fetchall()
        return rows[0] if rows else None


class _FakeConnection:
    def __init__(self, fetchall_results: list[list[tuple[Any, ...]]] | None = None) -> None:
        self.cursor_obj = _FakeCursor(fetchall_results or [])

    @contextmanager
    def transaction(self) -> Any:
        yield

    def cursor(self) -> _FakeCursor:
        return self.cursor_obj

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def _active_key_record() -> ApiKeyRecord:
    now = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    return ApiKeyRecord(
        key_id="00000000-0000-0000-0000-000000000001",
        owner="unit-test-agent",
        key_prefix="nse_unit1234",
        created_at=now,
        revoked_at=None,
        last_used_at=now,
    )


def test_fuse_rrf_exact_math_and_ranking() -> None:
    assert RRF_K == 60
    assert CANDIDATE_LIMIT == 100

    # "both" is rank 1 in both lists -> 2 / 61.
    # "lex_only" is rank 2 in lexical -> 1 / 62.
    # "dense_only" is rank 2 in dense -> 1 / 62.
    # "shared_low" is rank 3 in lexical + rank 3 in dense -> 2 / 63 > 1 / 62!
    scores = fuse_rrf(
        ["both", "lex_only", "shared_low"],
        ["both", "dense_only", "shared_low"],
        k=60,
    )

    assert scores["both"] == pytest.approx(2.0 / 61.0)
    assert scores["shared_low"] == pytest.approx(2.0 / 63.0)
    assert scores["lex_only"] == pytest.approx(1.0 / 62.0)
    assert scores["dense_only"] == pytest.approx(1.0 / 62.0)

    # Item in both branches outranks single-branch items, and equal scores break deterministically.
    assert list(scores.keys()) == ["both", "shared_low", "dense_only", "lex_only"]


def test_fuse_rrf_respects_top_100_cap_and_deduplicates_within_branch() -> None:
    lexical_ids = [f"lex-{i:03d}" for i in range(120)]
    dense_ids = ["lex-000", "lex-000", *[f"den-{i:03d}" for i in range(110)]]

    scores = fuse_rrf(lexical_ids, dense_ids)

    # Items past index 99 (rank > 100) are dropped.
    assert "lex-099" in scores
    assert "lex-100" not in scores
    assert "den-097" in scores
    assert "den-098" not in scores  # 2 leading "lex-000" entries occupy slots 0 and 1.

    # Duplicate "lex-000" within dense branch counted only once at rank 1 (not twice).
    assert scores["lex-000"] == pytest.approx(1.0 / 61.0 + 1.0 / 61.0)

    with pytest.raises(ValueError, match="RRF k"):
        fuse_rrf(["a"], ["a"], k=0)
    with pytest.raises(ValueError, match="max_candidates"):
        fuse_rrf(["a"], ["a"], max_candidates=0)


def test_truncate_summary_handles_none_blank_short_and_word_boundaries() -> None:
    assert MAX_SUMMARY_CHARS == 200
    assert truncate_summary(None) is None
    assert truncate_summary("") is None
    assert truncate_summary("   \n\t  ") is None

    short = "  European   energy   ministers met in Brussels.  "
    assert truncate_summary(short) == "European energy ministers met in Brussels."

    exact_200 = "x" * 200
    assert truncate_summary(exact_200) == exact_200

    # Long 500-char realistic summary -> <= 200 chars, ends with "…", no mid-word chop.
    words = [f"policy{i}" for i in range(60)]
    long_summary = " ".join(words)
    assert len(long_summary) > 500
    truncated = truncate_summary(long_summary)
    assert truncated is not None
    assert len(truncated) <= 200
    assert truncated.endswith("…")
    # The final word before "…" must be one of the complete words from the original text.
    last_word = truncated[:-1].split()[-1]
    assert last_word in words

    # Exact space at index max_chars - 1 keeps the preceding full word.
    assert truncate_summary("hello world extra", max_chars=12) == "hello world…"

    # Single unbroken token with no spaces falls back to hard cut + "…".
    unbroken = "a" * 250
    hard = truncate_summary(unbroken)
    assert hard == ("a" * 199) + "…"
    assert len(hard) == 200


def test_search_article_result_forbids_body_fields() -> None:
    now = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    with pytest.raises(ValidationError):
        SearchArticleResult(
            id="art-1",
            url="https://example.com/news/1",
            title="Title",
            summary="Summary",
            summary_source="rss",
            source="bbc-news",
            lang="en",
            published_at=now,
            score=0.03,
            body="forbidden",  # type: ignore[call-arg]
        )
    with pytest.raises(ValidationError):
        SearchArticleResult(
            id="art-1",
            url="https://example.com/news/1",
            title="Title",
            summary="Summary",
            summary_source="rss",
            source="bbc-news",
            lang="en",
            published_at=now,
            score=0.03,
            body_text="forbidden",  # type: ignore[call-arg]
        )


def test_hybrid_search_sql_pushes_lang_filter_and_is_config_driven() -> None:
    custom_seeds = SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english", unaccent=True),
            "es": LanguageAnalyzerConfig(base="spanish", unaccent=True),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["www.bbc.co.uk"],
            )
        ],
    )
    t_old = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)
    t_new = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)

    # 1. lang=None dynamically generates CASE mapping from seed_config.languages (including "es").
    conn_all = _FakeConnection(
        fetchall_results=[
            [("art-b",), ("art-a",)],  # lexical
            [("art-a",), ("art-b",)],  # dense -> both get 1/61 + 1/62 (tied score!)
            [
                (
                    "art-a",
                    "https://www.bbc.co.uk/raw-a",
                    "https://www.bbc.com/canonical-a",
                    "Article A",
                    " ".join(["summary"] * 60),
                    "rss",
                    "bbc-news",
                    "en",
                    t_old,
                    None,
                ),
                (
                    "art-b",
                    "https://www.bbc.co.uk/raw-b",
                    None,
                    "Article B",
                    None,
                    "none",
                    "bbc-news",
                    "en",
                    t_new,
                    None,
                ),
            ],
        ]
    )
    embedder = _StubEmbedder()
    response = hybrid_search(
        conn_all,  # type: ignore[arg-type]
        query="renewable energy",
        embedder=embedder,
        seed_config=custom_seeds,
        lang=None,
        limit=10,
    )
    assert embedder.queries == ["renewable energy"]
    assert response.total_candidates == 2
    assert response.limit == 10
    # Tied RRF scores break by published_at DESC -> art-b before art-a.
    assert [r.id for r in response.results] == ["art-b", "art-a"]
    assert response.results[0].url == "https://www.bbc.co.uk/raw-b"
    assert response.results[0].summary is None
    assert response.results[1].url == "https://www.bbc.com/canonical-a"
    assert response.results[1].summary is not None
    assert len(response.results[1].summary) <= 200
    assert response.results[1].summary.endswith("…")
    assert math.isclose(response.results[0].score, 1.0 / 61.0 + 1.0 / 62.0)

    lexical_sql, lexical_params = conn_all.cursor_obj.executed[0]
    assert "CASE a.lang" in lexical_sql
    assert "spanish_unaccent" in lexical_params
    assert "english_unaccent" in lexical_params

    metadata_sql, _ = conn_all.cursor_obj.executed[2]
    assert "body" not in metadata_sql.lower()

    # 2. lang="es" pushes WHERE lang = %s before LIMIT in BOTH lexical and dense queries.
    conn_es = _FakeConnection(fetchall_results=[[], []])
    empty_resp = hybrid_search(
        conn_es,  # type: ignore[arg-type]
        query="energia solar",
        embedder=embedder,
        seed_config=custom_seeds,
        lang="ES",
    )
    assert empty_resp.results == []
    assert empty_resp.total_candidates == 0
    lex_es_sql, lex_es_params = conn_es.cursor_obj.executed[0]
    dense_es_sql, dense_es_params = conn_es.cursor_obj.executed[1]
    assert "WHERE lang = %s" in lex_es_sql
    assert lex_es_sql.index("WHERE lang = %s") < lex_es_sql.index("LIMIT %s")
    assert lex_es_params[0] == "es"
    assert lex_es_params[1] == "spanish_unaccent"
    assert "WHERE lang = %s" in dense_es_sql
    assert dense_es_sql.index("WHERE lang = %s") < dense_es_sql.index("LIMIT %s")
    assert dense_es_params[0] == "es"

    # 3. Unsupported language raises ValueError.
    with pytest.raises(ValueError, match="Unsupported language"):
        hybrid_search(
            conn_es,  # type: ignore[arg-type]
            query="energia",
            embedder=embedder,
            seed_config=custom_seeds,
            lang="ja",
        )


def test_healthz_returns_pyproject_version_without_auth() -> None:
    pyproject_data = tomllib.loads(PYPROJECT_PATH.read_text(encoding="utf-8"))
    expected_version = pyproject_data["project"]["version"]
    assert nse.__version__ == expected_version

    app = create_app(
        Settings(),
        seed_config=load_seed_config(),
        embedder=_StubEmbedder(),
    )
    client = TestClient(app)

    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "version": expected_version}


def test_search_requires_valid_bearer_api_key(monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(
        Settings(),
        seed_config=load_seed_config(),
        embedder=_StubEmbedder(),
    )
    client = TestClient(app)

    # Missing Authorization header -> 401 (without touching Postgres).
    resp_missing = client.get("/v1/search", params={"q": "energy"})
    assert resp_missing.status_code == 401
    assert resp_missing.headers.get("www-authenticate") == "Bearer"

    # Missing Authorization AND missing q -> still 401.
    resp_bare = client.get("/v1/search")
    assert resp_bare.status_code == 401

    # Wrong scheme -> 401.
    resp_basic = client.get(
        "/v1/search",
        params={"q": "energy"},
        headers={"Authorization": "Basic dXNlcjpwYXNz"},
    )
    assert resp_basic.status_code == 401

    # Malformed Bearer header -> 401.
    for bad_header in ("Bearer", "Bearer   ", "Bearer token with spaces"):
        resp_bad = client.get(
            "/v1/search",
            params={"q": "energy"},
            headers={"Authorization": bad_header},
        )
        assert resp_bad.status_code == 401

    # Unknown / revoked Bearer token -> 401.
    monkeypatch.setattr(psycopg, "connect", lambda _url: _FakeConnection())
    monkeypatch.setattr(api_app_module, "verify_api_key", lambda _conn, _token: None)
    resp_invalid = client.get(
        "/v1/search",
        params={"q": "energy"},
        headers={"Authorization": "Bearer nse_invalid_token_value"},
    )
    assert resp_invalid.status_code == 401
    assert resp_invalid.headers.get("www-authenticate") == "Bearer"


def test_search_validates_query_lang_and_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(psycopg, "connect", lambda _url: _FakeConnection())
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    app = create_app(
        Settings(),
        seed_config=load_seed_config(),
        embedder=_StubEmbedder(),
    )
    client = TestClient(app)
    headers = {"Authorization": "Bearer nse_valid_test_token_123456"}

    # Missing q -> 422.
    assert client.get("/v1/search", headers=headers).status_code == 422

    # Empty or whitespace-only q -> 422.
    assert client.get("/v1/search", params={"q": ""}, headers=headers).status_code == 422
    assert client.get("/v1/search", params={"q": "   \t  "}, headers=headers).status_code == 422

    # Unsupported lang -> 422.
    resp_lang = client.get(
        "/v1/search",
        params={"q": "energy", "lang": "es"},
        headers=headers,
    )
    assert resp_lang.status_code == 422

    # Out-of-range limit -> 422.
    assert (
        client.get("/v1/search", params={"q": "energy", "limit": 0}, headers=headers).status_code
        == 422
    )
    assert (
        client.get("/v1/search", params={"q": "energy", "limit": 51}, headers=headers).status_code
        == 422
    )


def test_raw_query_and_token_are_never_logged_and_uvicorn_disables_access_log(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sentinel_query = "SECRET_RAW_QUERY_SENTINEL_XYZ"
    sentinel_token = "nse_SECRET_BEARER_TOKEN_SENTINEL_999"

    fake_conn = _FakeConnection(fetchall_results=[[], []])
    monkeypatch.setattr(psycopg, "connect", lambda _url: fake_conn)
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    app = create_app(
        Settings(),
        seed_config=load_seed_config(),
        embedder=_StubEmbedder(),
    )
    client = TestClient(app)

    # Capture DEBUG logs across root, nse, fastapi, and uvicorn loggers.
    caplog.set_level(logging.DEBUG)
    for logger_name in ("nse", "nse.api", "fastapi", "uvicorn", "uvicorn.access", "uvicorn.error"):
        caplog.set_level(logging.DEBUG, logger=logger_name)

    # Silence only client-side TestClient transport loggers (not server/API loggers).
    client_loggers = [logging.getLogger(name) for name in ("httpx", "httpx2", "httpcore")]
    prev_disabled = [lg.disabled for lg in client_loggers]
    for lg in client_loggers:
        lg.disabled = True
    try:
        # 1. Authenticated 200 request.
        resp_ok = client.get(
            "/v1/search",
            params={"q": sentinel_query, "lang": "en", "limit": 5},
            headers={"Authorization": f"Bearer {sentinel_token}"},
        )
        assert resp_ok.status_code == 200
        assert sentinel_query not in resp_ok.text
        assert sentinel_token not in resp_ok.text

        # 2. Validation error (422) path with sentinel in q.
        resp_422 = client.get(
            "/v1/search",
            params={"q": sentinel_query, "lang": "zz"},
            headers={"Authorization": f"Bearer {sentinel_token}"},
        )
        assert resp_422.status_code == 422
        assert sentinel_query not in resp_422.text

        # 3. Unauthenticated (401) path with sentinel in q.
        resp_401 = client.get("/v1/search", params={"q": sentinel_query})
        assert resp_401.status_code == 401
        assert sentinel_query not in resp_401.text
    finally:
        for lg, prev in zip(client_loggers, prev_disabled, strict=True):
            lg.disabled = prev

    # Verify our structured request logs fired and contain ONLY safe metadata.
    api_records = [r for r in caplog.records if r.name == "nse.api"]
    assert len(api_records) == 3
    for rec in api_records:
        assert getattr(rec, "method", None) == "GET"
        assert getattr(rec, "path", None) == "/v1/search"
        assert isinstance(getattr(rec, "status_code", None), int)
        assert isinstance(getattr(rec, "duration_ms", None), float)

    # Assert sentinel query and Bearer token NEVER appear anywhere in ANY captured log record.
    for record in caplog.records:
        formatted = record.getMessage()
        assert sentinel_query not in formatted
        assert sentinel_token not in formatted
        assert sentinel_query not in repr(record.args)
        assert sentinel_token not in repr(record.args)
        assert sentinel_query not in repr(record.__dict__)
        assert sentinel_token not in repr(record.__dict__)

    # Verify uvicorn is ALWAYS launched with access_log=False.
    uvicorn_calls: list[dict[str, Any]] = []

    def fake_uvicorn_run(app_arg: Any, **kwargs: Any) -> None:
        uvicorn_calls.append({"app": app_arg, **kwargs})

    monkeypatch.setattr(uvicorn, "run", fake_uvicorn_run)
    exit_code = run_api_server(Settings(), host="127.0.0.1", port=8123)
    assert exit_code == 0
    assert len(uvicorn_calls) == 1
    assert uvicorn_calls[0]["host"] == "127.0.0.1"
    assert uvicorn_calls[0]["port"] == 8123
    assert uvicorn_calls[0]["access_log"] is False


def test_root_cli_wires_api_role_to_fastapi_server(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[list[str] | None] = []

    def fake_api_main(argv: list[str] | None = None) -> int:
        captured.append(argv)
        return 0

    monkeypatch.setattr(root_cli, "api_main", fake_api_main)
    assert root_cli.main(["api", "--port", "9001"]) == 0
    assert captured == [["--port", "9001"]]
    assert callable(create_api_key)


def test_hybrid_search_collapses_duplicate_groups_and_populates_duplicates() -> None:
    """D13 / D16 / TASK-42: one result per group, others in duplicates[] before limit."""
    t_old = datetime(2026, 11, 30, 8, 0, 0, tzinfo=UTC)
    t_mid = datetime(2026, 11, 30, 9, 0, 0, tzinfo=UTC)
    t_new = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)

    seeds = load_seed_config()
    # Lexical: art-a (group-1), art-b (group-1), art-c (group-2)
    # Dense:   art-a (group-1), art-b (group-1), art-c (group-2)
    # limit=2 -> must collapse art-a & art-b into 1 result and still return art-c!
    conn = _FakeConnection(
        fetchall_results=[
            [("art-a",), ("art-b",), ("art-c",)],
            [("art-a",), ("art-b",), ("art-c",)],
            [
                (
                    "art-a",
                    "https://www.bbc.co.uk/a",
                    None,
                    "Wire story A",
                    "Summary A",
                    "rss",
                    "bbc-news",
                    "en",
                    t_new,
                    "hash-group-1",
                ),
                (
                    "art-b",
                    "https://www.theguardian.com/b",
                    "https://www.theguardian.com/b-canonical",
                    "Wire story B",
                    "Summary B",
                    "rss",
                    "the-guardian",
                    "en",
                    t_mid,
                    "hash-group-1",
                ),
                (
                    "art-c",
                    "https://www.lemonde.fr/c",
                    None,
                    "Independent story C",
                    None,
                    "none",
                    "le-monde",
                    "fr",
                    t_old,
                    None,
                ),
            ],
            [
                (
                    "art-a",
                    "https://www.bbc.co.uk/a",
                    None,
                    "Wire story A",
                    "bbc-news",
                    "en",
                    t_new,
                    "hash-group-1",
                ),
                (
                    "art-b",
                    "https://www.theguardian.com/b",
                    "https://www.theguardian.com/b-canonical",
                    "Wire story B",
                    "the-guardian",
                    "en",
                    t_mid,
                    "hash-group-1",
                ),
                # Include a 3rd group member that was outside the top-K candidates.
                (
                    "art-d",
                    "https://www.reuters.com/d",
                    None,
                    "Wire story D",
                    "reuters",
                    "en",
                    t_old,
                    "hash-group-1",
                ),
            ],
        ]
    )

    resp = hybrid_search(
        conn,  # type: ignore[arg-type]
        query="wire story",
        embedder=_StubEmbedder(),
        seed_config=seeds,
        limit=2,
    )

    assert [r.id for r in resp.results] == ["art-a", "art-c"]
    assert [d.id for d in resp.results[0].duplicates] == ["art-b", "art-d"]
    assert resp.results[0].duplicates[0].url == "https://www.theguardian.com/b-canonical"
    assert resp.results[0].duplicates[0].source == "the-guardian"
    assert resp.results[0].duplicates[1].source == "reuters"
    assert resp.results[1].duplicates == []

    # Verify duplicates query uses duplicate_group_id = ANY(%s) and never touches body_text
    dup_sql, dup_params = conn.cursor_obj.executed[3]
    assert "duplicate_group_id = ANY" in dup_sql
    assert dup_params == (["hash-group-1"],)
    assert "body" not in dup_sql.lower()
