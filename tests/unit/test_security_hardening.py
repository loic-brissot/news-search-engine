"""Offline unit tests for origin verification, rate limits, and auth boundaries (TASK-50)."""

from __future__ import annotations

import base64
import hmac
import logging
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
import pytest_socket
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

import nse.api.app as api_app_module
from nse.admin.apikeys import ApiKeyRecord
from nse.admin.cli import build_parser as build_admin_parser
from nse.api import TokenBucketRateLimiter, create_app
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


class _FakeCursor:
    def __init__(self, fetchall_results: list[list[tuple[Any, ...]]]) -> None:
        self._fetchall_results = list(fetchall_results)

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, _query: str, _params: Any = None) -> None:
        return None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._fetchall_results.pop(0) if self._fetchall_results else []

    def fetchone(self) -> Any:
        rows = self.fetchall()
        return rows[0] if rows else None


class _FakeConnection:
    def __init__(self, fetchall_results: list[list[tuple[Any, ...]]] | None = None) -> None:
        self._cursor = _FakeCursor(fetchall_results or [])

    @contextmanager
    def transaction(self) -> Iterator[None]:
        yield

    def cursor(self) -> _FakeCursor:
        return self._cursor

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def _sample_seeds() -> SeedConfig:
    return SeedConfig(
        languages={"en": LanguageAnalyzerConfig(base="english", ts_config="english_unaccent")},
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


def _active_key_record() -> ApiKeyRecord:
    now = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    return ApiKeyRecord(
        key_id="00000000-0000-0000-0000-000000000001",
        owner="security-test-agent",
        key_prefix="nse_sec12345",
        created_at=now,
        revoked_at=None,
        last_used_at=now,
    )


def _basic_header(username: str = "nse", password: str = "ui-secret") -> dict[str, str]:
    token = base64.b64encode(f"{username}:{password}".encode()).decode("ascii")
    return {"Authorization": f"Basic {token}"}


# ---------------------------------------------------------------------------
# Origin verification (AC #1)
# ---------------------------------------------------------------------------


def test_origin_verify_allows_local_dev_when_unset() -> None:
    settings = Settings(origin_verify_secret="", metrics_enabled=False)
    app = create_app(settings, seed_config=_sample_seeds(), embedder=_StubEmbedder())
    client = TestClient(app)

    assert client.get("/healthz").status_code == 200
    assert client.get("/", headers=_basic_header("nse", "nse-local-dev")).status_code == 200


def test_origin_verify_rejects_missing_or_bad_header_in_constant_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "origin-secret-token-value-123456"
    settings = Settings(
        origin_verify_secret=secret,
        ui_basic_auth_username="nse",
        ui_basic_auth_password="ui-secret",
        metrics_enabled=False,
    )
    app = create_app(settings, seed_config=_sample_seeds(), embedder=_StubEmbedder())
    client = TestClient(app)

    # All endpoints reject missing or wrong X-Origin-Verify with HTTP 403
    protected_paths = (
        "/healthz",
        "/",
        "/ui/search",
        "/v1/search?q=test",
        "/v1/articles/abc",
        "/v1/stats",
    )
    for path in protected_paths:
        resp_missing = client.get(path)
        assert resp_missing.status_code == 403, f"Expected 403 for missing header on {path}"

        resp_wrong = client.get(path, headers={"X-Origin-Verify": "wrong-secret"})
        assert resp_wrong.status_code == 403, f"Expected 403 for wrong header on {path}"

    # Verify constant-time hmac.compare_digest is used
    compare_calls: list[tuple[bytes, bytes]] = []
    real_compare = hmac.compare_digest

    def _spy_compare(a: Any, b: Any) -> bool:
        compare_calls.append((bytes(a), bytes(b)))
        return bool(real_compare(a, b))

    monkeypatch.setattr(hmac, "compare_digest", _spy_compare)
    resp_ok = client.get("/healthz", headers={"X-Origin-Verify": secret})
    assert resp_ok.status_code == 200
    assert (secret.encode("utf-8"), secret.encode("utf-8")) in compare_calls


# ---------------------------------------------------------------------------
# Token-bucket rate limiter (AC #3)
# ---------------------------------------------------------------------------


def test_token_bucket_rate_limiter_burst_refill_and_eviction() -> None:
    now = [100.0]
    limiter = TokenBucketRateLimiter(
        rate_per_minute=60.0,  # 1 token/sec
        burst=3,
        max_buckets=2,
        clock=lambda: now[0],
    )

    assert limiter.consume("k1") == (True, 0)
    assert limiter.consume("k1") == (True, 0)
    assert limiter.consume("k1") == (True, 0)

    allowed, retry_after = limiter.consume("k1")
    assert allowed is False
    assert retry_after == 1

    # Different key has its own independent bucket
    assert limiter.consume("k2") == (True, 0)

    # Advance clock by 2.0s -> 2 tokens refilled for k1
    now[0] += 2.0
    assert limiter.consume("k1") == (True, 0)
    assert limiter.consume("k1") == (True, 0)
    assert limiter.consume("k1")[0] is False

    # Adding a 3rd key evicts LRU ("k2") when max_buckets=2
    assert limiter.consume("k3") == (True, 0)
    assert limiter.consume("k2") == (True, 0)


def test_http_rate_limiting_per_api_key_and_per_ip_with_privacy(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(psycopg, "connect", lambda _url: _FakeConnection([[], []]))
    monkeypatch.setattr(
        api_app_module,
        "verify_api_key",
        lambda _conn, _token: _active_key_record(),
    )

    clock_now = [0.0]
    api_limiter = TokenBucketRateLimiter(
        rate_per_minute=60.0,
        burst=2,
        clock=lambda: clock_now[0],
    )
    ip_limiter = TokenBucketRateLimiter(
        rate_per_minute=30.0,
        burst=2,
        clock=lambda: clock_now[0],
    )

    settings = Settings(
        origin_verify_secret="cf-secret",
        ui_basic_auth_username="nse",
        ui_basic_auth_password="ui-secret",
        metrics_enabled=False,
    )
    app = create_app(
        settings,
        seed_config=_sample_seeds(),
        embedder=_StubEmbedder(),
        api_rate_limiter=api_limiter,
        ip_rate_limiter=ip_limiter,
    )
    client = TestClient(app)

    sentinel_query = "PRIVATE_QUERY_SENTINEL_429"
    key_a = "nse_KEY_A_SECRET_TOKEN_VALUE_111"
    key_b = "nse_KEY_B_SECRET_TOKEN_VALUE_222"

    caplog.set_level(logging.DEBUG)
    client_loggers = [logging.getLogger(name) for name in ("httpx", "httpx2", "httpcore")]
    prev_disabled = [lg.disabled for lg in client_loggers]
    for lg in client_loggers:
        lg.disabled = True

    try:
        # Key A: 2 requests allowed, 3rd returns 429 with Retry-After
        for _ in range(2):
            r = client.get(
                "/v1/search",
                params={"q": sentinel_query},
                headers={"X-Origin-Verify": "cf-secret", "Authorization": f"Bearer {key_a}"},
            )
            assert r.status_code == 200

        r_limited = client.get(
            "/v1/search",
            params={"q": sentinel_query},
            headers={"X-Origin-Verify": "cf-secret", "Authorization": f"Bearer {key_a}"},
        )
        assert r_limited.status_code == 429
        assert int(r_limited.headers["Retry-After"]) >= 1

        # Key B is unaffected by Key A's exhausted bucket
        r_b = client.get(
            "/v1/search",
            params={"q": sentinel_query},
            headers={"X-Origin-Verify": "cf-secret", "Authorization": f"Bearer {key_b}"},
        )
        assert r_b.status_code == 200

        # IP fallback on UI / and /healthz
        for _ in range(2):
            r_ui = client.get(
                "/",
                headers={
                    "X-Origin-Verify": "cf-secret",
                    "X-Forwarded-For": "203.0.113.10, 10.0.0.1",
                    **_basic_header("nse", "ui-secret"),
                },
            )
            assert r_ui.status_code == 200

        r_ui_429 = client.get(
            "/healthz",
            headers={
                "X-Origin-Verify": "cf-secret",
                "X-Forwarded-For": "203.0.113.10",
            },
        )
        assert r_ui_429.status_code == 429
        assert int(r_ui_429.headers["Retry-After"]) >= 1

        # Different client IP is unaffected
        r_other_ip = client.get(
            "/healthz",
            headers={
                "X-Origin-Verify": "cf-secret",
                "X-Forwarded-For": "203.0.113.99",
            },
        )
        assert r_other_ip.status_code == 200
    finally:
        for lg, prev in zip(client_loggers, prev_disabled, strict=True):
            lg.disabled = prev

    # Zero retention of raw query text, full API keys, or origin secret in logs
    for record in caplog.records:
        msg = record.getMessage()
        assert sentinel_query not in msg
        assert key_a not in msg
        assert key_b not in msg
        assert "cf-secret" not in msg
        assert "ui-secret" not in msg


# ---------------------------------------------------------------------------
# Credential boundary & public auth behavior (AC #4, AC #5)
# ---------------------------------------------------------------------------


def test_no_http_credential_management_routes_and_admin_cli_owns_keys() -> None:
    app = create_app(
        Settings(metrics_enabled=False),
        seed_config=_sample_seeds(),
        embedder=_StubEmbedder(),
    )
    api_routes = {
        (route.path, tuple(sorted(route.methods or ())))
        for route in app.routes
        if isinstance(route, APIRoute)
    }
    assert api_routes == {
        ("/healthz", ("GET",)),
        ("/", ("GET",)),
        ("/ui/search", ("GET",)),
        ("/v1/search", ("GET",)),
        ("/v1/articles/{article_id}", ("GET",)),
        ("/v1/stats", ("GET",)),
    }

    client = TestClient(app)
    for forbidden_path in (
        "/v1/apikeys",
        "/apikeys",
        "/admin/apikeys",
        "/credentials",
        "/ui/credentials",
    ):
        assert client.get(forbidden_path).status_code == 404
        assert client.post(forbidden_path, json={"owner": "attacker"}).status_code == 404
        assert client.delete(f"{forbidden_path}/123").status_code == 404

    # Verify nse-admin CLI provides apikey create/revoke/list
    parser = build_admin_parser()
    args = parser.parse_args(["apikey", "create", "--owner", "agent-1"])
    assert args.command == "apikey"
    assert args.apikey_command == "create"
    assert args.owner == "agent-1"


def test_public_path_auth_requirements_hold_behind_origin_verify(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(psycopg, "connect", lambda _url: _FakeConnection())
    monkeypatch.setattr(api_app_module, "verify_api_key", lambda _conn, _token: None)

    settings = Settings(
        origin_verify_secret="cf-secret",
        ui_basic_auth_username="nse",
        ui_basic_auth_password="ui-secret",
        metrics_enabled=False,
    )
    app = create_app(settings, seed_config=_sample_seeds(), embedder=_StubEmbedder())
    client = TestClient(app)
    cf_headers = {"X-Origin-Verify": "cf-secret"}

    # Bearer API key required on /v1/search, /v1/articles/{id}, /v1/stats
    for v1_path in ("/v1/search?q=news", "/v1/articles/art-1", "/v1/stats"):
        resp = client.get(v1_path, headers=cf_headers)
        assert resp.status_code == 401
        assert resp.headers.get("www-authenticate") == "Bearer"

    # Basic auth required on UI routes
    for ui_path in ("/", "/ui/search"):
        resp_unauth = client.get(ui_path, headers=cf_headers)
        assert resp_unauth.status_code == 401
        assert resp_unauth.headers.get("www-authenticate", "").startswith("Basic")

        resp_auth = client.get(ui_path, headers={**cf_headers, **_basic_header("nse", "ui-secret")})
        assert resp_auth.status_code == 200
