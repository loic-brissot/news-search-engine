"""Offline unit tests for the Basic-auth server-rendered Jinja2 + HTMX search UI (TASK-46)."""

from __future__ import annotations

import base64
import hmac
import logging
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
import pytest_socket
from fastapi.testclient import TestClient

import nse.api.ui as ui_module
from nse.api import (
    SearchArticleResult,
    SearchDuplicateResult,
    SearchResponse,
    create_app,
)
from nse.config import Settings
from nse.contracts.snapshots import EMBEDDING_DIM
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig


@pytest.fixture(autouse=True)
def _allow_asyncio_unix_self_pipe(pytestconfig: pytest.Config) -> Iterator[None]:
    """Allow AF_UNIX socketpair for asyncio's event loop while keeping IP sockets blocked."""
    if pytestconfig.getoption("--disable-socket"):
        pytest_socket.enable_socket()
        pytest_socket.disable_socket(allow_unix_socket=True)
    yield


class _StubEmbedder:
    @property
    def embedding_model(self) -> str:
        return "stub-e5@test"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def _vec(self) -> list[float]:
        vec = [0.0] * EMBEDDING_DIM
        vec[0] = 1.0
        return vec

    def embed_query(self, text: str) -> list[float]:
        return self._vec()

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._vec() for _ in texts]

    def embed_passage(self, text: str) -> list[float]:
        return self._vec()

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._vec() for _ in texts]


def _sample_seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english", ts_config="english_unaccent"),
            "fr": LanguageAnalyzerConfig(base="french", ts_config="french_unaccent"),
            "de": LanguageAnalyzerConfig(base="german", ts_config="german_unaccent"),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["www.bbc.co.uk", "www.bbc.com"],
            ),
            PublisherConfig(
                id="le-monde",
                name="Le Monde",
                lang="fr",
                tier=1,
                feeds=["https://www.lemonde.fr/rss/une.xml"],
                article_hosts=["www.lemonde.fr"],
            ),
        ],
    )


def _basic_header(username: str, password: str) -> dict[str, str]:
    token = base64.b64encode(f"{username}:{password}".encode()).decode("ascii")
    return {"Authorization": f"Basic {token}"}


class _DummyConn:
    def __enter__(self) -> _DummyConn:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def _make_test_client(
    *,
    username: str = "ui-user",
    password: str = "s3cr3t:pass",
) -> TestClient:
    settings = Settings(
        database_url="postgresql://nse:nse@localhost:5432/nse",
        ui_basic_auth_username=username,
        ui_basic_auth_password=password,
        metrics_enabled=False,
    )
    app = create_app(
        settings,
        seed_config=_sample_seed_config(),
        embedder=_StubEmbedder(),
    )
    return TestClient(app)


@pytest.mark.parametrize("path", ["/", "/ui/search"])
def test_ui_routes_require_http_basic_auth(path: str) -> None:
    client = _make_test_client()

    # Missing Authorization header -> 401 with WWW-Authenticate: Basic
    unauth = client.get(path)
    assert unauth.status_code == 401
    assert unauth.headers["www-authenticate"].startswith("Basic")

    # Wrong scheme (Bearer instead of Basic) -> 401
    bearer = client.get(path, headers={"Authorization": "Bearer some-api-key"})
    assert bearer.status_code == 401
    assert bearer.headers["www-authenticate"].startswith("Basic")

    # Malformed base64 / missing colon -> 401
    bad_b64 = client.get(path, headers={"Authorization": "Basic !!!not-base64!!!"})
    assert bad_b64.status_code == 401
    no_colon = base64.b64encode(b"nocolon").decode("ascii")
    assert client.get(path, headers={"Authorization": f"Basic {no_colon}"}).status_code == 401

    # Wrong username or password -> 401
    assert client.get(path, headers=_basic_header("wrong", "s3cr3t:pass")).status_code == 401
    assert client.get(path, headers=_basic_header("ui-user", "wrong-pass")).status_code == 401

    # Valid credentials (including ':' in password) -> 200
    ok = client.get(path, headers=_basic_header("ui-user", "s3cr3t:pass"))
    assert ok.status_code == 200


def test_ui_basic_auth_uses_constant_time_compare_digest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[bytes, bytes]] = []
    real_compare = hmac.compare_digest

    def _spy_compare(a: Any, b: Any) -> bool:
        calls.append((bytes(a), bytes(b)))
        return bool(real_compare(a, b))

    monkeypatch.setattr(hmac, "compare_digest", _spy_compare)
    assert ui_module.verify_basic_auth(
        _basic_header("ui-user", "s3cr3t:pass")["Authorization"],
        expected_username="ui-user",
        expected_password="s3cr3t:pass",
    )
    assert len(calls) == 2
    assert (b"ui-user", b"ui-user") in calls
    assert (b"s3cr3t:pass", b"s3cr3t:pass") in calls


def test_ui_full_page_renders_query_box_and_filters_without_db_on_empty_query(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _fail_connect(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Postgres should not be queried when q is empty")

    monkeypatch.setattr(psycopg, "connect", _fail_connect)

    client = _make_test_client()
    resp = client.get("/", headers=_basic_header("ui-user", "s3cr3t:pass"))
    assert resp.status_code == 200
    html = resp.text

    assert "<!doctype html>" in html.lower()
    assert 'name="q"' in html
    assert 'name="lang"' in html
    assert 'name="source"' in html
    assert 'name="from"' in html
    assert 'name="to"' in html
    assert 'name="sort"' in html
    assert "BBC News (EN)" in html
    assert "Le Monde (FR)" in html
    assert "htmx.org" in html
    assert 'id="search-results"' in html


def test_ui_search_renders_legal_fields_duplicates_filters_and_htmx_partial(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    captured_calls: list[dict[str, Any]] = []

    def _fake_connect(*_args: Any, **_kwargs: Any) -> _DummyConn:
        return _DummyConn()

    def _fake_hybrid_search(_conn: Any, **kwargs: Any) -> SearchResponse:
        captured_calls.append(kwargs)
        return SearchResponse(
            results=[
                SearchArticleResult(
                    id="art-1",
                    url="https://www.bbc.co.uk/news/world-123",
                    title="Climate summit <opens> in Paris",
                    summary="Leaders met to discuss climate targets and energy transition.",
                    summary_source="rss",
                    source="bbc-news",
                    lang="en",
                    published_at=datetime(2026, 11, 29, 14, 30, tzinfo=UTC),
                    duplicates=[
                        SearchDuplicateResult(
                            id="art-2",
                            url="https://www.lemonde.fr/planete/article/456",
                            title="Sommet climat à Paris (wire)",
                            source="le-monde",
                            lang="fr",
                            published_at=datetime(2026, 11, 29, 15, 0, tzinfo=UTC),
                        )
                    ],
                    score=0.042,
                )
            ],
            total_candidates=2,
            limit=10,
            next_cursor="cursor-page-2",
        )

    monkeypatch.setattr(psycopg, "connect", _fake_connect)
    monkeypatch.setattr("nse.api.app.hybrid_search", _fake_hybrid_search)

    client = _make_test_client()
    query_params = {
        "q": "climate summit secret-query",
        "lang": "en",
        "source": "bbc-news",
        "from": "2026-11-28",
        "to": "2026-11-29",
        "sort": "date",
    }

    # 1. Full page load with query + filters
    with caplog.at_level(logging.INFO, logger="nse.api"):
        full_resp = client.get(
            "/",
            params=query_params,
            headers=_basic_header("ui-user", "s3cr3t:pass"),
        )

    assert full_resp.status_code == 200
    full_html = full_resp.text
    assert "<!doctype html>" in full_html.lower()
    assert 'href="https://www.bbc.co.uk/news/world-123"' in full_html
    assert "Climate summit &lt;opens&gt; in Paris" in full_html
    assert "BBC News" in full_html
    assert "2026-11-29 14:30 UTC" in full_html
    assert ">EN<" in full_html
    assert "Leaders met to discuss climate targets and energy transition." in full_html
    assert "1 duplicate" in full_html
    assert 'href="https://www.lemonde.fr/planete/article/456"' in full_html
    assert "Sommet climat à Paris (wire)" in full_html
    assert "Le Monde" in full_html
    assert "Next page" in full_html
    assert "cursor=cursor-page-2" in full_html
    # D4: never leak full body_text
    assert "body_text" not in full_html

    # Verify filter propagation (from=start-of-day, to=end-of-day)
    assert len(captured_calls) == 1
    call = captured_calls[0]
    assert call["query"] == "climate summit secret-query"
    assert call["lang"] == "en"
    assert call["source"] == "bbc-news"
    assert call["from_dt"] == datetime(2026, 11, 28, 0, 0, 0, tzinfo=UTC)
    assert call["to_dt"] == datetime(2026, 11, 29, 23, 59, 59, 999999, tzinfo=UTC)
    assert call["sort"] == "date"

    # Privacy invariant: query text and Basic auth credentials must never appear in request logs
    joined_logs = "\n".join(rec.getMessage() for rec in caplog.records)
    assert "secret-query" not in joined_logs
    assert "s3cr3t:pass" not in joined_logs

    # 2. HTMX partial rendering on `/` and `/ui/search`
    for endpoint in ("/", "/ui/search"):
        htmx_resp = client.get(
            endpoint,
            params={"q": "climate", "lang": "", "source": "", "from": "", "to": ""},
            headers={**_basic_header("ui-user", "s3cr3t:pass"), "HX-Request": "true"},
        )
        assert htmx_resp.status_code == 200
        partial_html = htmx_resp.text
        assert "<!doctype html>" not in partial_html.lower()
        assert "<html" not in partial_html.lower()
        assert 'href="https://www.bbc.co.uk/news/world-123"' in partial_html
        assert "1 duplicate" in partial_html


def test_ui_invalid_filter_renders_error_banner_cleanly() -> None:
    client = _make_test_client()
    resp = client.get(
        "/",
        params={"q": "news", "from": "not-a-date"},
        headers=_basic_header("ui-user", "s3cr3t:pass"),
    )
    assert resp.status_code == 200
    assert 'class="error-banner"' in resp.text
    assert "Invalid isoformat string" in resp.text
