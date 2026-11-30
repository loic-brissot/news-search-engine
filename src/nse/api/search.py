"""Hybrid search retrieval (lexical + dense) with Reciprocal Rank Fusion (D4, D12, D14, D16)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import psycopg
from pydantic import BaseModel, ConfigDict

from nse.contracts.snapshots import SummarySource
from nse.embeddings.e5 import Embedder
from nse.seeds import SeedConfig
from nse.workers.indexer import format_halfvec_literal

CANDIDATE_LIMIT: int = 100
RRF_K: int = 60
MAX_SUMMARY_CHARS: int = 200
DEFAULT_SEARCH_LIMIT: int = 10
MAX_SEARCH_LIMIT: int = 50


class SearchArticleResult(BaseModel):
    """Single article result returned by `GET /v1/search` (D4, D16).

    Strictly limited to title, link, source, date, language, and a publisher-authored summary
    truncated to at most ~200 characters; body text is never present.
    """

    model_config = ConfigDict(extra="forbid")

    id: str
    url: str
    title: str
    summary: str | None
    summary_source: SummarySource
    source: str
    lang: str
    published_at: datetime
    score: float


class SearchResponse(BaseModel):
    """Response payload for `GET /v1/search` (never echoes raw query text)."""

    model_config = ConfigDict(extra="forbid")

    results: list[SearchArticleResult]
    total_candidates: int
    limit: int


def truncate_summary(
    summary: str | None,
    max_chars: int = MAX_SUMMARY_CHARS,
) -> str | None:
    """Normalize whitespace and truncate a publisher summary cleanly to `<= max_chars` (D4)."""
    if max_chars < 1:
        raise ValueError(f"max_chars must be >= 1, got {max_chars}")
    if summary is None:
        return None

    clean = " ".join(summary.split())
    if not clean:
        return None
    if len(clean) <= max_chars:
        return clean
    if max_chars == 1:
        return "…"

    budget = max_chars - 1  # reserve 1 char for trailing "…"
    if clean[budget] == " ":
        prefix = clean[:budget].rstrip(" ,;:-")
        if prefix:
            return f"{prefix}…"
        return f"{clean[:budget]}…"

    window = clean[:budget]
    cut = window.rfind(" ")
    if cut > 0:
        trimmed = window[:cut].rstrip(" ,;:-")
        if trimmed:
            return f"{trimmed}…"
        return f"{window[:cut]}…"

    return f"{window}…"


def fuse_rrf(
    lexical_ids: Sequence[str],
    dense_ids: Sequence[str],
    *,
    k: int = RRF_K,
    max_candidates: int = CANDIDATE_LIMIT,
) -> dict[str, float]:
    """Fuse ranked lexical and dense candidate IDs with Reciprocal Rank Fusion (D12).

    Uses 1-based ranks (`1.0 / (k + rank)`) summed across both branches, capped at the top
    `max_candidates` (default 100) from each branch.
    """
    if k < 1:
        raise ValueError(f"RRF k must be >= 1, got {k}")
    if max_candidates < 1:
        raise ValueError(f"max_candidates must be >= 1, got {max_candidates}")

    scores: dict[str, float] = {}

    seen_lexical: set[str] = set()
    for rank, article_id in enumerate(lexical_ids[:max_candidates], start=1):
        if article_id in seen_lexical:
            continue
        seen_lexical.add(article_id)
        scores[article_id] = scores.get(article_id, 0.0) + (1.0 / (k + rank))

    seen_dense: set[str] = set()
    for rank, article_id in enumerate(dense_ids[:max_candidates], start=1):
        if article_id in seen_dense:
            continue
        seen_dense.add(article_id)
        scores[article_id] = scores.get(article_id, 0.0) + (1.0 / (k + rank))

    return dict(sorted(scores.items(), key=lambda item: (-item[1], item[0])))


def _fetch_lexical_candidates(
    cur: psycopg.Cursor[Any],
    *,
    clean_query: str,
    seed_config: SeedConfig,
    lang: str | None,
    candidate_limit: int,
) -> list[str]:
    """Fetch top `candidate_limit` lexical matches with any `lang` filter pushed before `LIMIT`."""
    if lang is not None:
        ts_config = seed_config.get_language_config(lang).ts_config
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE lang = %s
              AND search_tsv @@ websearch_to_tsquery(%s::regconfig, %s)
            ORDER BY
                ts_rank_cd(search_tsv, websearch_to_tsquery(%s::regconfig, %s)) DESC,
                published_at DESC,
                article_id ASC
            LIMIT %s;
            """,
            (lang, ts_config, clean_query, ts_config, clean_query, candidate_limit),
        )
        return [str(row[0]) for row in cur.fetchall()]

    sorted_languages = sorted(seed_config.languages.items())
    when_clauses = "\n                ".join(
        "WHEN %s THEN %s" for _lang_code, _cfg in sorted_languages
    )
    query_sql = f"""
        SELECT a.article_id
        FROM serve.articles AS a
        CROSS JOIN LATERAL (
            SELECT websearch_to_tsquery(
                CASE a.lang
                    {when_clauses}
                    ELSE 'simple'
                END::regconfig,
                %s
            ) AS tsq
        ) AS q
        WHERE a.search_tsv @@ q.tsq
        ORDER BY
            ts_rank_cd(a.search_tsv, q.tsq) DESC,
            a.published_at DESC,
            a.article_id ASC
        LIMIT %s;
    """
    params: list[Any] = []
    for lang_code, lang_cfg in sorted_languages:
        params.append(lang_code)
        params.append(lang_cfg.ts_config)
    params.append(clean_query)
    params.append(candidate_limit)

    cur.execute(query_sql, params)
    return [str(row[0]) for row in cur.fetchall()]


def _fetch_dense_candidates(
    cur: psycopg.Cursor[Any],
    *,
    query_vec_literal: str,
    lang: str | None,
    candidate_limit: int,
) -> list[str]:
    """Fetch top `candidate_limit` dense cosine matches with `lang` pushed before `LIMIT`."""
    if lang is not None:
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            WHERE lang = %s
            ORDER BY
                embedding <=> %s::halfvec(384) ASC,
                published_at DESC,
                article_id ASC
            LIMIT %s;
            """,
            (lang, query_vec_literal, candidate_limit),
        )
    else:
        cur.execute(
            """
            SELECT article_id
            FROM serve.articles
            ORDER BY
                embedding <=> %s::halfvec(384) ASC,
                published_at DESC,
                article_id ASC
            LIMIT %s;
            """,
            (query_vec_literal, candidate_limit),
        )
    return [str(row[0]) for row in cur.fetchall()]


def hybrid_search(
    conn: psycopg.Connection[Any],
    *,
    query: str,
    embedder: Embedder,
    seed_config: SeedConfig,
    lang: str | None = None,
    limit: int = DEFAULT_SEARCH_LIMIT,
    candidate_limit: int = CANDIDATE_LIMIT,
    rrf_k: int = RRF_K,
) -> SearchResponse:
    """Execute lexical + dense retrieval, fuse with RRF (k=60), and return legal metadata."""
    clean_query = query.strip()
    if not clean_query:
        raise ValueError("Search query must be a non-empty string.")
    if not 1 <= limit <= MAX_SEARCH_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_SEARCH_LIMIT}, got {limit}")
    if candidate_limit < 1:
        raise ValueError(f"candidate_limit must be >= 1, got {candidate_limit}")
    if rrf_k < 1:
        raise ValueError(f"rrf_k must be >= 1, got {rrf_k}")

    normalized_lang: str | None = None
    if lang is not None:
        normalized_lang = lang.strip().lower()
        if normalized_lang not in seed_config.supported_languages:
            supported = ", ".join(sorted(seed_config.supported_languages))
            raise ValueError(f"Unsupported language {lang!r} (supported: {supported})")

    # Compute the e5 query embedding outside any database transaction (D14).
    query_vector = embedder.embed_query(clean_query)
    query_vec_literal = format_halfvec_literal(query_vector)

    with conn.transaction(), conn.cursor() as cur:
        lexical_ids = _fetch_lexical_candidates(
            cur,
            clean_query=clean_query,
            seed_config=seed_config,
            lang=normalized_lang,
            candidate_limit=candidate_limit,
        )
        dense_ids = _fetch_dense_candidates(
            cur,
            query_vec_literal=query_vec_literal,
            lang=normalized_lang,
            candidate_limit=candidate_limit,
        )

        rrf_scores = fuse_rrf(
            lexical_ids,
            dense_ids,
            k=rrf_k,
            max_candidates=candidate_limit,
        )
        if not rrf_scores:
            return SearchResponse(results=[], total_candidates=0, limit=limit)

        candidate_ids = list(rrf_scores.keys())
        cur.execute(
            """
            SELECT
                article_id,
                raw_url,
                canonical_url,
                title,
                summary,
                summary_source,
                source_id,
                lang,
                published_at
            FROM serve.articles
            WHERE article_id = ANY(%s);
            """,
            (candidate_ids,),
        )
        rows = cur.fetchall()

    assembled: list[SearchArticleResult] = []
    for row in rows:
        article_id = str(row[0])
        raw_url = str(row[1])
        canonical_url = str(row[2]) if row[2] is not None else None
        title = str(row[3])
        raw_summary = str(row[4]) if row[4] is not None else None
        summary_source: SummarySource = row[5]
        source_id = str(row[6])
        row_lang = str(row[7])
        published_at = row[8]
        assert isinstance(published_at, datetime)

        assembled.append(
            SearchArticleResult(
                id=article_id,
                url=canonical_url or raw_url,
                title=title,
                summary=truncate_summary(raw_summary, max_chars=MAX_SUMMARY_CHARS),
                summary_source=summary_source,
                source=source_id,
                lang=row_lang,
                published_at=published_at.astimezone(UTC),
                score=rrf_scores[article_id],
            )
        )

    assembled.sort(key=lambda item: (-item.score, -item.published_at.timestamp(), item.id))
    return SearchResponse(
        results=assembled[:limit],
        total_candidates=len(rrf_scores),
        limit=limit,
    )


__all__ = [
    "CANDIDATE_LIMIT",
    "DEFAULT_SEARCH_LIMIT",
    "MAX_SEARCH_LIMIT",
    "MAX_SUMMARY_CHARS",
    "RRF_K",
    "SearchArticleResult",
    "SearchResponse",
    "fuse_rrf",
    "hybrid_search",
    "truncate_summary",
]
