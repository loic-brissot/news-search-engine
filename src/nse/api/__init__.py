"""FastAPI hybrid search API and retrieval helpers (TASK-12)."""

from nse.api.app import HealthResponse, create_app, main, run_api_server
from nse.api.search import (
    CANDIDATE_LIMIT,
    DEFAULT_SEARCH_LIMIT,
    MAX_SEARCH_LIMIT,
    MAX_SUMMARY_CHARS,
    RRF_K,
    SearchArticleResult,
    SearchResponse,
    fuse_rrf,
    hybrid_search,
    truncate_summary,
)

__all__ = [
    "CANDIDATE_LIMIT",
    "DEFAULT_SEARCH_LIMIT",
    "MAX_SEARCH_LIMIT",
    "MAX_SUMMARY_CHARS",
    "RRF_K",
    "HealthResponse",
    "SearchArticleResult",
    "SearchResponse",
    "create_app",
    "fuse_rrf",
    "hybrid_search",
    "main",
    "run_api_server",
    "truncate_summary",
]
