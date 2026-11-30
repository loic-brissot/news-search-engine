"""Minimal FastAPI hybrid search API and `/healthz` endpoint (D4, D11, D12, D14, D15, D16)."""

from __future__ import annotations

import argparse
import hmac
import logging
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Any, cast

import psycopg
import uvicorn
from fastapi import FastAPI, Header, HTTPException, Path, Query, Request, Response, status
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, ConfigDict

import nse
from nse.admin.apikeys import verify_api_key
from nse.api.cache import SearchCache
from nse.api.ratelimit import TokenBucketRateLimiter, hash_api_key_bucket_id
from nse.api.search import (
    DEFAULT_RECENCY_BIAS,
    DEFAULT_SEARCH_LIMIT,
    MAX_SEARCH_LIMIT,
    VALID_SEARCH_SORTS,
    ArticleResponse,
    InvalidCursorError,
    SearchResponse,
    SearchSort,
    get_article_by_id,
    hybrid_search,
)
from nse.api.stats import StatsResponse, collect_stats
from nse.api.ui import (
    build_ui_context,
    create_ui_templates,
    is_htmx_request,
    normalize_optional_param,
    parse_ui_date_bound,
    require_basic_auth,
)
from nse.config import Settings, get_settings
from nse.embeddings.e5 import Embedder, get_embedder
from nse.metrics import CloudWatchMetricsPublisher
from nse.seeds import SeedConfig, load_seed_config

logger = logging.getLogger("nse.api")

_UNAUTHORIZED_HEADERS = {"WWW-Authenticate": "Bearer"}


class HealthResponse(BaseModel):
    """Unauthenticated liveness response exposing package version."""

    model_config = ConfigDict(extra="forbid")

    status: str
    version: str


def _extract_bearer_token(authorization: str | None) -> str | None:
    """Extract a non-empty Bearer token from an `Authorization` header, or `None`."""
    if not authorization:
        return None
    scheme, sep, rest = authorization.strip().partition(" ")
    if not sep or scheme.lower() != "bearer":
        return None
    token = rest.strip()
    if not token or any(ch.isspace() for ch in token):
        return None
    return token


def _extract_client_ip(request: Request) -> str:
    """Extract client IP from `X-Forwarded-For` (CloudFront) or peer socket address."""
    forwarded_for = request.headers.get("X-Forwarded-For", "")
    if forwarded_for:
        first_ip = forwarded_for.split(",", 1)[0].strip()
        if first_ip:
            return first_ip
    if request.client is not None and request.client.host:
        return request.client.host
    return "unknown"


def create_app(
    settings: Settings | None = None,
    *,
    seed_config: SeedConfig | None = None,
    embedder: Embedder | None = None,
    sqs_client: Any | None = None,
    metrics_publisher: CloudWatchMetricsPublisher | None = None,
    search_cache: SearchCache | None = None,
    api_rate_limiter: TokenBucketRateLimiter | None = None,
    ip_rate_limiter: TokenBucketRateLimiter | None = None,
) -> FastAPI:
    """Construct the FastAPI application for `/healthz`, `/v1/search`, and `/v1/stats`."""
    cfg = settings or get_settings()
    resolved_seeds = seed_config or load_seed_config(cfg.seeds_dir)
    metrics = metrics_publisher or CloudWatchMetricsPublisher.from_settings(cfg)
    active_cache = search_cache or SearchCache.from_settings(
        result_ttl_seconds=cfg.search_result_cache_ttl_seconds,
        result_maxsize=cfg.search_result_cache_maxsize,
        embedding_ttl_seconds=cfg.query_embedding_cache_ttl_seconds,
        embedding_maxsize=cfg.query_embedding_cache_maxsize,
    )
    active_api_limiter = api_rate_limiter or TokenBucketRateLimiter(
        rate_per_minute=cfg.rate_limit_api_per_minute if cfg.rate_limit_enabled else 0.0,
        burst=cfg.rate_limit_api_burst,
    )
    active_ip_limiter = ip_rate_limiter or TokenBucketRateLimiter(
        rate_per_minute=cfg.rate_limit_ip_per_minute if cfg.rate_limit_enabled else 0.0,
        burst=cfg.rate_limit_ip_burst,
    )
    expected_origin_secret = cfg.origin_verify_secret.strip()

    @asynccontextmanager
    async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
        metrics.start()
        try:
            yield
        finally:
            metrics.stop()

    app = FastAPI(
        title="News Search Engine API",
        version=nse.__version__,
        lifespan=_lifespan,
    )
    app.state.search_cache = active_cache
    app.state.api_rate_limiter = active_api_limiter
    app.state.ip_rate_limiter = active_ip_limiter
    templates = create_ui_templates()

    def _resolve_embedder() -> Embedder:
        if embedder is not None:
            return embedder
        return get_embedder(cfg.embedding_model_dir)

    @app.middleware("http")
    async def _origin_verify_and_rate_limit(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Enforce CloudFront `X-Origin-Verify` and per-key / per-IP token-bucket limits."""
        if expected_origin_secret:
            provided_secret = request.headers.get("X-Origin-Verify")
            if not provided_secret or not hmac.compare_digest(
                provided_secret.encode("utf-8"),
                expected_origin_secret.encode("utf-8"),
            ):
                return JSONResponse(
                    status_code=status.HTTP_403_FORBIDDEN,
                    content={"detail": "Forbidden."},
                )

        if cfg.rate_limit_enabled:
            bearer_token = (
                _extract_bearer_token(request.headers.get("Authorization"))
                if request.url.path.startswith("/v1/")
                else None
            )
            if bearer_token is not None:
                allowed, retry_after = active_api_limiter.consume(
                    hash_api_key_bucket_id(bearer_token)
                )
            else:
                client_ip = _extract_client_ip(request)
                allowed, retry_after = active_ip_limiter.consume(f"ip:{client_ip}")

            if not allowed:
                return JSONResponse(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    content={"detail": "Rate limit exceeded."},
                    headers={"Retry-After": str(retry_after)},
                )

        return await call_next(request)

    @app.middleware("http")
    async def _structured_request_logging(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Log method, path, status code, and latency only — NEVER query strings or auth."""
        start = time.perf_counter()
        status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
        try:
            response = await call_next(request)
            status_code = response.status_code
            return response
        finally:
            metrics.increment("api_requests")
            if status_code >= status.HTTP_500_INTERNAL_SERVER_ERROR:
                metrics.increment("api_5xx_errors")
            duration_ms = round((time.perf_counter() - start) * 1000.0, 2)
            # Privacy invariant (D15, §4.4): log ONLY `request.url.path`, never `request.url.query`,
            # raw query text `q`, or the `Authorization` header.
            logger.info(
                "http_request method=%s path=%s status_code=%d duration_ms=%.2f",
                request.method,
                request.url.path,
                status_code,
                duration_ms,
                extra={
                    "method": request.method,
                    "path": request.url.path,
                    "status_code": status_code,
                    "duration_ms": duration_ms,
                },
            )

    @app.get("/healthz", response_model=HealthResponse)
    async def healthz() -> HealthResponse:
        """Return service health and `pyproject.toml` version without authentication."""
        return HealthResponse(status="ok", version=nse.__version__)

    def _render_ui_search(
        request: Request,
        *,
        q: str | None,
        lang: str | None,
        source: str | None,
        from_raw: str | None,
        to_raw: str | None,
        sort: str,
        cursor: str | None,
        authorization: str | None,
        force_partial: bool = False,
    ) -> HTMLResponse:
        require_basic_auth(
            authorization,
            expected_username=cfg.ui_basic_auth_username,
            expected_password=cfg.ui_basic_auth_password,
        )

        clean_q = normalize_optional_param(q) or ""
        clean_lang = (normalize_optional_param(lang) or "").lower()
        clean_source = normalize_optional_param(source) or ""
        clean_from_raw = normalize_optional_param(from_raw) or ""
        clean_to_raw = normalize_optional_param(to_raw) or ""
        clean_sort = (normalize_optional_param(sort) or "relevance").lower()
        clean_cursor = normalize_optional_param(cursor)

        search_response: SearchResponse | None = None
        error_message: str | None = None

        if clean_q:
            try:
                if clean_lang and clean_lang not in resolved_seeds.supported_languages:
                    supported = ", ".join(sorted(resolved_seeds.supported_languages))
                    raise ValueError(
                        f"Unsupported language filter. Supported languages: {supported}."
                    )
                if clean_sort not in VALID_SEARCH_SORTS:
                    raise ValueError("Unsupported sort parameter. Expected 'relevance' or 'date'.")
                from_dt = parse_ui_date_bound(clean_from_raw, end_of_day=False)
                to_dt = parse_ui_date_bound(clean_to_raw, end_of_day=True)
                active_embedder = _resolve_embedder()
                with psycopg.connect(cfg.database_url) as conn:
                    search_response = hybrid_search(
                        conn,
                        query=clean_q,
                        embedder=active_embedder,
                        seed_config=resolved_seeds,
                        lang=clean_lang or None,
                        source=clean_source or None,
                        from_dt=from_dt,
                        to_dt=to_dt,
                        sort=cast(SearchSort, clean_sort),
                        limit=DEFAULT_SEARCH_LIMIT,
                        cursor=clean_cursor,
                        cache=active_cache,
                    )
            except (InvalidCursorError, ValueError) as exc:
                error_message = str(exc)

        template_name = (
            "_results.html" if (force_partial or is_htmx_request(request)) else "search.html"
        )
        context = build_ui_context(
            request,
            seed_config=resolved_seeds,
            q=clean_q,
            lang=clean_lang,
            source=clean_source,
            from_value=clean_from_raw,
            to_value=clean_to_raw,
            sort=clean_sort if clean_sort in VALID_SEARCH_SORTS else "relevance",
            search_response=search_response,
            error_message=error_message,
            version=nse.__version__,
        )
        return templates.TemplateResponse(request, template_name, context)

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    def ui_home(
        request: Request,
        q: Annotated[str | None, Query()] = None,
        lang: Annotated[str | None, Query()] = None,
        source: Annotated[str | None, Query()] = None,
        from_raw: Annotated[str | None, Query(alias="from")] = None,
        to_raw: Annotated[str | None, Query(alias="to")] = None,
        sort: Annotated[str, Query()] = "relevance",
        cursor: Annotated[str | None, Query()] = None,
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    ) -> HTMLResponse:
        """Server-rendered search UI (Jinja2 + HTMX) behind HTTP Basic auth (D17)."""
        return _render_ui_search(
            request,
            q=q,
            lang=lang,
            source=source,
            from_raw=from_raw,
            to_raw=to_raw,
            sort=sort,
            cursor=cursor,
            authorization=authorization,
            force_partial=False,
        )

    @app.get("/ui/search", response_class=HTMLResponse, include_in_schema=False)
    def ui_search_partial(
        request: Request,
        q: Annotated[str | None, Query()] = None,
        lang: Annotated[str | None, Query()] = None,
        source: Annotated[str | None, Query()] = None,
        from_raw: Annotated[str | None, Query(alias="from")] = None,
        to_raw: Annotated[str | None, Query(alias="to")] = None,
        sort: Annotated[str, Query()] = "relevance",
        cursor: Annotated[str | None, Query()] = None,
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    ) -> HTMLResponse:
        """HTMX partial search results endpoint behind HTTP Basic auth (D17)."""
        return _render_ui_search(
            request,
            q=q,
            lang=lang,
            source=source,
            from_raw=from_raw,
            to_raw=to_raw,
            sort=sort,
            cursor=cursor,
            authorization=authorization,
            force_partial=is_htmx_request(request),
        )

    @app.get("/v1/search", response_model=SearchResponse)
    def search(
        q: Annotated[str | None, Query(description="Search query text.")] = None,
        lang: Annotated[
            str | None,
            Query(description="Optional ISO language filter configured in seeds/languages.yaml."),
        ] = None,
        source: Annotated[
            str | None,
            Query(description="Optional publisher source_id filter."),
        ] = None,
        from_dt: Annotated[
            datetime | None,
            Query(alias="from", description="Optional lower bound on published_at (ISO-8601)."),
        ] = None,
        to_dt: Annotated[
            datetime | None,
            Query(alias="to", description="Optional upper bound on published_at (ISO-8601)."),
        ] = None,
        sort: Annotated[
            str,
            Query(description="Result ordering: 'relevance' (default) or 'date'."),
        ] = "relevance",
        recency_bias: Annotated[
            float,
            Query(
                ge=0.0,
                description="Recency decay multiplier (default 1.0 -> 48h half-life; 0 disables).",
            ),
        ] = DEFAULT_RECENCY_BIAS,
        limit: Annotated[
            int,
            Query(ge=1, le=MAX_SEARCH_LIMIT, description="Maximum results to return (1..50)."),
        ] = DEFAULT_SEARCH_LIMIT,
        cursor: Annotated[
            str | None,
            Query(description="Opaque pagination cursor returned by a previous search."),
        ] = None,
        debug: Annotated[
            bool,
            Query(description="Include score component breakdown in each result."),
        ] = False,
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    ) -> SearchResponse:
        """Hybrid lexical + dense article search with RRF (k=60) behind Bearer API key auth."""
        token = _extract_bearer_token(authorization)
        if token is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing or invalid Bearer API key.",
                headers=_UNAUTHORIZED_HEADERS,
            )

        with psycopg.connect(cfg.database_url) as conn:
            api_key_record = verify_api_key(conn, token)
            if api_key_record is None:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid or revoked Bearer API key.",
                    headers=_UNAUTHORIZED_HEADERS,
                )

            # Validate search parameters after authentication so unauthenticated requests
            # consistently receive 401 rather than 422, and never echo raw `q` in error details.
            if q is None or not q.strip():
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="Query parameter 'q' must be a non-empty string.",
                )

            normalized_lang: str | None = None
            if lang is not None:
                normalized_lang = lang.strip().lower()
                if normalized_lang not in resolved_seeds.supported_languages:
                    supported = ", ".join(sorted(resolved_seeds.supported_languages))
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        detail=f"Unsupported language filter. Supported languages: {supported}.",
                    )

            normalized_source: str | None = None
            if source is not None:
                normalized_source = source.strip()
                if not normalized_source:
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                        detail="Filter 'source' must be a non-empty string.",
                    )

            normalized_sort = sort.strip().lower()
            if normalized_sort not in VALID_SEARCH_SORTS:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail="Unsupported sort parameter. Expected 'relevance' or 'date'.",
                )

            active_embedder = _resolve_embedder()
            try:
                return hybrid_search(
                    conn,
                    query=q,
                    embedder=active_embedder,
                    seed_config=resolved_seeds,
                    lang=normalized_lang,
                    source=normalized_source,
                    from_dt=from_dt,
                    to_dt=to_dt,
                    sort=cast(SearchSort, normalized_sort),
                    recency_bias=recency_bias,
                    limit=limit,
                    cursor=cursor,
                    debug=debug,
                    cache=active_cache,
                )
            except (InvalidCursorError, ValueError) as exc:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                    detail=str(exc),
                ) from exc

    @app.get("/v1/articles/{article_id}", response_model=ArticleResponse)
    def get_article(
        article_id: Annotated[str, Path(description="Article SHA-256 ID.")],
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
    ) -> ArticleResponse:
        """Return legal metadata for a single live article, or 404 if unknown/tombstoned."""
        token = _extract_bearer_token(authorization)
        if token is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing or invalid Bearer API key.",
                headers=_UNAUTHORIZED_HEADERS,
            )

        with psycopg.connect(cfg.database_url) as conn:
            api_key_record = verify_api_key(conn, token)
            if api_key_record is None:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid or revoked Bearer API key.",
                    headers=_UNAUTHORIZED_HEADERS,
                )
            article = get_article_by_id(conn, article_id=article_id)
            if article is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Article not found.",
                )
            return article

    @app.get("/v1/stats", response_model=StatsResponse)
    def stats(
        authorization: Annotated[str | None, Header(alias="Authorization")] = None,
        freshness_window_hours: Annotated[int, Query(ge=1, le=24)] = 24,
    ) -> StatsResponse:
        """Return D18 observability stats behind Bearer API key auth."""
        token = _extract_bearer_token(authorization)
        if token is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing or invalid Bearer API key.",
                headers=_UNAUTHORIZED_HEADERS,
            )

        with psycopg.connect(cfg.database_url) as conn:
            api_key_record = verify_api_key(conn, token)
            if api_key_record is None:
                raise HTTPException(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    detail="Invalid or revoked Bearer API key.",
                    headers=_UNAUTHORIZED_HEADERS,
                )
            return collect_stats(
                conn,
                sqs_client=sqs_client,
                settings=cfg,
                freshness_window_hours=freshness_window_hours,
            )

    return app


def run_api_server(
    settings: Settings | None = None,
    *,
    host: str | None = None,
    port: int | None = None,
) -> int:
    """Run the FastAPI server with uvicorn (`access_log=False` to never log `?q=...`)."""
    cfg = settings or get_settings()
    effective_host = host if host is not None else cfg.api_host
    effective_port = port if port is not None else cfg.api_port
    app = create_app(cfg)
    uvicorn.run(
        app,
        host=effective_host,
        port=effective_port,
        access_log=False,
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for `nse api`."""
    cfg = get_settings()
    parser = argparse.ArgumentParser(
        prog="nse api",
        description="Run the News Search Engine FastAPI search server.",
    )
    parser.add_argument(
        "--host",
        default=cfg.api_host,
        help="Host interface to bind (default from NSE_API_HOST).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=cfg.api_port,
        help="TCP port to bind (default from NSE_API_PORT).",
    )
    args = parser.parse_args(argv)
    return run_api_server(cfg, host=args.host, port=args.port)


__all__ = [
    "HealthResponse",
    "create_app",
    "main",
    "run_api_server",
]


if __name__ == "__main__":
    sys.exit(main())
