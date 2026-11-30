"""Offline unit tests for hybrid search, RRF, truncation, and FastAPI app (TASK-12)."""

from __future__ import annotations

import logging
import math
import tomllib
from collections import Counter
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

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
    InvalidCursorError,
    SearchArticleResult,
    create_app,
    fuse_rrf,
    get_article_by_id,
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
        now=t_new,
    )
    assert embedder.queries == ["renewable energy"]
    assert response.total_candidates == 2
    assert response.limit == 10
    assert response.next_cursor is None
    # Tied RRF scores, same tier -> newer art-b has recency=1.0 vs art-a recency=0.5^(24/48).
    assert [r.id for r in response.results] == ["art-b", "art-a"]
    assert response.results[0].url == "https://www.bbc.co.uk/raw-b"
    assert response.results[0].summary is None
    assert response.results[1].url == "https://www.bbc.com/canonical-a"
    assert response.results[1].summary is not None
    assert len(response.results[1].summary) <= 200
    assert response.results[1].summary.endswith("…")
    # bbc-news is tier 1 -> source_prior=1.2, art-b age_h=0 -> recency=1.0
    assert math.isclose(response.results[0].score, (1.0 / 61.0 + 1.0 / 62.0) * 1.0 * 1.2)
    assert "debug" not in response.results[0].model_dump()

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


def test_hybrid_search_recency_source_prior_and_debug_components() -> None:
    """AC #3: Score = RRF * recency * source_prior, recency_bias override, debug=true."""
    custom_seeds = SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english", unaccent=True)},
        publishers=[
            PublisherConfig(
                id="tier1-pub",
                name="Tier 1",
                lang="en",
                tier=1,
                feeds=["https://tier1.example.com/rss.xml"],
                article_hosts=["tier1.example.com"],
            ),
            PublisherConfig(
                id="tier3-pub",
                name="Tier 3",
                lang="en",
                tier=3,
                feeds=["https://tier3.example.com/rss.xml"],
                article_hosts=["tier3.example.com"],
            ),
        ],
    )
    now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    t_48h_ago = now - timedelta(hours=48)

    rows = [
        (
            "art-t1-old",
            "https://tier1.example.com/1",
            None,
            "Tier 1 Old",
            "Summary",
            "rss",
            "tier1-pub",
            "en",
            t_48h_ago,
            None,
        ),
        (
            "art-t3-new",
            "https://tier3.example.com/2",
            None,
            "Tier 3 New",
            "Summary",
            "rss",
            "tier3-pub",
            "en",
            now,
            None,
        ),
    ]
    # Equal RRF: each appears at rank 1 in one branch -> 1/61.
    conn = _FakeConnection(fetchall_results=[[("art-t1-old",)], [("art-t3-new",)], rows])
    resp = hybrid_search(
        conn,  # type: ignore[arg-type]
        query="energy",
        embedder=_StubEmbedder(),
        seed_config=custom_seeds,
        debug=True,
        now=now,
    )
    by_id = {r.id: r for r in resp.results}

    # art-t1-old: rrf=1/61, recency=0.5^(48/48)=0.5, source_prior=1.2 -> 0.6/61
    # art-t3-new: rrf=1/61, recency=1.0, source_prior=0.8 -> 0.8/61
    assert [r.id for r in resp.results] == ["art-t3-new", "art-t1-old"]
    d_old = by_id["art-t1-old"].debug
    assert d_old is not None
    assert d_old.rrf == pytest.approx(1.0 / 61.0)
    assert d_old.recency == pytest.approx(0.5)
    assert d_old.source_prior == pytest.approx(1.2)
    assert d_old.lexical_rank == 1
    assert d_old.dense_rank is None
    assert d_old.age_hours == pytest.approx(48.0)
    assert d_old.recency_bias == pytest.approx(1.0)
    assert d_old.final_score == pytest.approx((1.0 / 61.0) * 0.5 * 1.2)
    assert by_id["art-t1-old"].score == pytest.approx(d_old.final_score)

    # With recency_bias=0.0, recency becomes 1.0 -> tier1 (1.2) beats tier3 (0.8)!
    conn_nobias = _FakeConnection(fetchall_results=[[("art-t1-old",)], [("art-t3-new",)], rows])
    resp_nobias = hybrid_search(
        conn_nobias,  # type: ignore[arg-type]
        query="energy",
        embedder=_StubEmbedder(),
        seed_config=custom_seeds,
        recency_bias=0.0,
        debug=True,
        now=now,
    )
    assert [r.id for r in resp_nobias.results] == ["art-t1-old", "art-t3-new"]
    assert resp_nobias.results[0].debug is not None
    assert resp_nobias.results[0].debug.recency == pytest.approx(1.0)


def test_hybrid_search_pushes_all_filters_before_limit_in_both_branches() -> None:
    """AC #2: lang, source, from, to are pushed into WHERE before LIMIT 100 in both branches."""
    seeds = load_seed_config()
    from_dt = datetime(2026, 11, 28, 0, 0, 0, tzinfo=UTC)
    to_dt = datetime(2026, 11, 30, 0, 0, 0, tzinfo=UTC)

    conn = _FakeConnection(fetchall_results=[[], []])
    hybrid_search(
        conn,  # type: ignore[arg-type]
        query="climate policy",
        embedder=_StubEmbedder(),
        seed_config=seeds,
        lang="fr",
        source="le-monde",
        from_dt=from_dt,
        to_dt=to_dt,
    )
    lex_sql, lex_params = conn.cursor_obj.executed[0]
    dense_sql, dense_params = conn.cursor_obj.executed[1]

    for sql_text in (lex_sql, dense_sql):
        limit_pos = sql_text.index("LIMIT %s")
        for col in ("lang = %s", "source_id = %s", "published_at >= %s", "published_at <= %s"):
            assert col in sql_text
            assert sql_text.index(col) < limit_pos

    assert "fr" in lex_params
    assert "le-monde" in lex_params
    assert from_dt in lex_params
    assert to_dt in lex_params
    assert "fr" in dense_params
    assert "le-monde" in dense_params
    assert from_dt in dense_params
    assert to_dt in dense_params


def test_hybrid_search_top_10_host_cap_and_cursor_pagination() -> None:
    """AC #4 & #5: <= 3 results per host in top 10; cursor pagination has no duplicate or gap."""
    seeds = load_seed_config()
    now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)

    # 15 articles across 4 hosts: 6 from host-a (highest RRF), 3 from host-b, 3 from host-c,
    # 3 from host-d.
    hosts = [
        ("host-a.example.com", 6),
        ("host-b.example.com", 3),
        ("host-c.example.com", 3),
        ("host-d.example.com", 3),
    ]
    ordered_ids: list[str] = []
    rows: list[tuple[Any, ...]] = []
    idx = 0
    for host, count in hosts:
        for _ in range(count):
            art_id = f"art-{idx:02d}"
            ordered_ids.append(art_id)
            rows.append(
                (
                    art_id,
                    f"https://{host}/news/{idx}",
                    None,
                    f"Title {idx}",
                    "Summary",
                    "rss",
                    "bbc-news",
                    "en",
                    now,
                    None,
                )
            )
            idx += 1

    # Page through all 15 with limit=4 (4 pages: 4, 4, 4, 3).
    collected_ids: list[str] = []
    cursor: str | None = None
    while True:
        conn = _FakeConnection(fetchall_results=[[(aid,) for aid in ordered_ids], [], rows])
        resp = hybrid_search(
            conn,  # type: ignore[arg-type]
            query="global news",
            embedder=_StubEmbedder(),
            seed_config=seeds,
            limit=4,
            cursor=cursor,
            now=now,
        )
        collected_ids.extend(r.id for r in resp.results)
        if resp.next_cursor is None:
            break
        cursor = resp.next_cursor

    assert len(collected_ids) == 15
    assert len(set(collected_ids)) == 15
    assert set(collected_ids) == set(ordered_ids)

    # Verify top 10 has at most 3 results per host.
    conn_top10 = _FakeConnection(fetchall_results=[[(aid,) for aid in ordered_ids], [], rows])
    top10_resp = hybrid_search(
        conn_top10,  # type: ignore[arg-type]
        query="global news",
        embedder=_StubEmbedder(),
        seed_config=seeds,
        limit=10,
        now=now,
    )
    assert len(top10_resp.results) == 10
    host_counts = Counter(urlsplit(r.url).hostname for r in top10_resp.results)
    assert max(host_counts.values()) <= 3
    assert host_counts["host-a.example.com"] == 3

    # Invalid or mismatched cursor raises InvalidCursorError.
    conn_err = _FakeConnection(fetchall_results=[[], []])
    with pytest.raises(InvalidCursorError):
        hybrid_search(
            conn_err,  # type: ignore[arg-type]
            query="global news",
            embedder=_StubEmbedder(),
            seed_config=seeds,
            cursor="not-valid-base64!",
        )
    assert top10_resp.next_cursor is not None
    with pytest.raises(InvalidCursorError, match="match query parameters"):
        hybrid_search(
            conn_err,  # type: ignore[arg-type]
            query="different query",
            embedder=_StubEmbedder(),
            seed_config=seeds,
            cursor=top10_resp.next_cursor,
        )


def test_search_params_and_get_article_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    """AC #1 & #6: /v1/search accepts all 10 params; /v1/articles/{id} returns article or 404."""
    now = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    article_row = (
        "art-found-1",
        "https://www.bbc.co.uk/news/1",
        "https://www.bbc.com/news/1",
        "Headline",
        "Publisher summary.",
        "rss",
        "bbc-news",
        "en",
        now,
        None,
    )

    def _fake_connect(_url: str) -> _FakeConnection:
        return _FakeConnection(fetchall_results=[[article_row]])

    monkeypatch.setattr(psycopg, "connect", _fake_connect)
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    app = create_app(Settings(), seed_config=load_seed_config(), embedder=_StubEmbedder())
    client = TestClient(app)
    headers = {"Authorization": "Bearer nse_valid_test_token_123456"}

    # Unauthenticated /v1/articles/{id} -> 401.
    assert client.get("/v1/articles/art-found-1").status_code == 401

    # Found article -> 200 without body fields.
    resp_ok = client.get("/v1/articles/art-found-1", headers=headers)
    assert resp_ok.status_code == 200
    body = resp_ok.json()
    assert body["id"] == "art-found-1"
    assert body["url"] == "https://www.bbc.com/news/1"
    assert "body" not in body
    assert "body_text" not in body

    # Unknown / tombstoned article -> 404.
    monkeypatch.setattr(psycopg, "connect", lambda _url: _FakeConnection(fetchall_results=[[]]))
    resp_404 = client.get("/v1/articles/unknown-id", headers=headers)
    assert resp_404.status_code == 404

    # Invalid sort / recency_bias / from > to / cursor -> 422.
    assert (
        client.get("/v1/search", params={"q": "x", "sort": "invalid"}, headers=headers).status_code
        == 422
    )
    assert (
        client.get(
            "/v1/search", params={"q": "x", "recency_bias": -0.5}, headers=headers
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/v1/search",
            params={"q": "x", "from": "2026-11-30T00:00:00Z", "to": "2026-11-29T00:00:00Z"},
            headers=headers,
        ).status_code
        == 422
    )
    assert (
        client.get(
            "/v1/search", params={"q": "x", "cursor": "bad-cursor"}, headers=headers
        ).status_code
        == 422
    )
    assert get_article_by_id(_FakeConnection(), article_id="   ") is None  # type: ignore[arg-type]
