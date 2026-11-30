"""Minimal FastAPI hybrid search API and `/healthz` endpoint (D4, D11, D12, D14, D15, D16)."""

from __future__ import annotations

import argparse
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
from pydantic import BaseModel, ConfigDict

import nse
from nse.admin.apikeys import verify_api_key
from nse.api.cache import SearchCache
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


def create_app(
    settings: Settings | None = None,
    *,
    seed_config: SeedConfig | None = None,
    embedder: Embedder | None = None,
    sqs_client: Any | None = None,
    metrics_publisher: CloudWatchMetricsPublisher | None = None,
    search_cache: SearchCache | None = None,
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

    def _resolve_embedder() -> Embedder:
        if embedder is not None:
            return embedder
        return get_embedder(cfg.embedding_model_dir)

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
