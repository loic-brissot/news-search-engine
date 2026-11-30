"""Hybrid search retrieval (lexical + dense) with Reciprocal Rank Fusion (D4, D12, D14, D16)."""

from __future__ import annotations

import base64
import hashlib
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import urlsplit

import psycopg
from pydantic import BaseModel, ConfigDict, Field, SerializerFunctionWrapHandler, model_serializer

from nse.api.cache import SearchCache, hash_embedding_key, hash_search_result_key
from nse.contracts.snapshots import SummarySource
from nse.embeddings.e5 import Embedder
from nse.seeds import SeedConfig
from nse.staging.merge import MAX_SUMMARY_CHARS, truncate_summary
from nse.workers.indexer import format_halfvec_literal

CANDIDATE_LIMIT: int = 100
RRF_K: int = 60
DEFAULT_SEARCH_LIMIT: int = 10
MAX_SEARCH_LIMIT: int = 50
DEFAULT_RECENCY_HALF_LIFE_HOURS: float = 48.0
DEFAULT_RECENCY_BIAS: float = 1.0
TOP_HOST_CAP_WINDOW: int = 10
MAX_RESULTS_PER_HOST_IN_TOP_10: int = 3

SearchSort = Literal["relevance", "date"]
VALID_SEARCH_SORTS: frozenset[str] = frozenset({"relevance", "date"})


class InvalidCursorError(ValueError):
    """Raised when a search pagination cursor is malformed or mismatched."""


class ScoreDebug(BaseModel):
    """Score component breakdown returned when `debug=true` (D12)."""

    model_config = ConfigDict(extra="forbid")

    rrf: float
    recency: float
    source_prior: float
    lexical_rank: int | None = None
    dense_rank: int | None = None
    age_hours: float
    recency_bias: float
    final_score: float


class SearchDuplicateResult(BaseModel):
    """Other member of an exact-duplicate group returned in `duplicates[]` (D4, D13, D16)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    url: str
    title: str
    source: str
    lang: str
    published_at: datetime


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
    duplicates: list[SearchDuplicateResult] = Field(default_factory=list)
    score: float
    debug: ScoreDebug | None = None

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data: dict[str, Any] = handler(self)
        if self.debug is None:
            data.pop("debug", None)
        return data


class ArticleResponse(BaseModel):
    """Single article metadata returned by `GET /v1/articles/{id}` (D4, D16)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    url: str
    title: str
    summary: str | None
    summary_source: SummarySource
    source: str
    lang: str
    published_at: datetime
    duplicates: list[SearchDuplicateResult] = Field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _RankedCandidate:
    id: str
    url: str
    host: str
    title: str
    summary: str | None
    summary_source: SummarySource
    source: str
    lang: str
    published_at: datetime
    duplicate_group_id: str | None
    score: float
    debug: ScoreDebug | None = None


class SearchResponse(BaseModel):
    """Response payload for `GET /v1/search` (never echoes raw query text)."""

    model_config = ConfigDict(extra="forbid")

    results: list[SearchArticleResult]
    total_candidates: int
    limit: int
    next_cursor: str | None = None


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


def _rank_map(ids: Sequence[str], *, max_candidates: int) -> dict[str, int]:
    """Return 1-based first-seen rank per ID up to `max_candidates`."""
    ranks: dict[str, int] = {}
    for rank, article_id in enumerate(ids[:max_candidates], start=1):
        if article_id not in ranks:
            ranks[article_id] = rank
    return ranks


def _compute_params_hash(
    *,
    clean_query: str,
    lang: str | None,
    source: str | None,
    from_dt: datetime | None,
    to_dt: datetime | None,
    sort: SearchSort,
    recency_bias: float,
) -> str:
    """Compute a short deterministic hash binding a pagination cursor to search parameters."""
    payload = json.dumps(
        {
            "q": clean_query,
            "lang": lang,
            "source": source,
            "from": from_dt.isoformat() if from_dt is not None else None,
            "to": to_dt.isoformat() if to_dt is not None else None,
            "sort": sort,
            "recency_bias": recency_bias,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:16]


def _encode_cursor(*, offset: int, ref_ts: float, params_hash: str) -> str:
    raw = json.dumps(
        {"v": 1, "offset": offset, "ref_ts": ref_ts, "h": params_hash},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, *, expected_params_hash: str) -> tuple[int, float]:
    if not cursor or not cursor.strip():
        raise InvalidCursorError("Search cursor must be a non-empty string.")
    padded = cursor.strip() + "=" * (-len(cursor.strip()) % 4)
    try:
        decoded_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        payload = json.loads(decoded_bytes.decode("utf-8"))
    except Exception as exc:
        raise InvalidCursorError("Invalid search cursor.") from exc

    if not isinstance(payload, dict) or payload.get("v") != 1:
        raise InvalidCursorError("Unsupported search cursor version.")
    if payload.get("h") != expected_params_hash:
        raise InvalidCursorError("Search cursor does not match query parameters.")

    offset = payload.get("offset")
    ref_ts = payload.get("ref_ts")
    if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise InvalidCursorError("Invalid cursor offset.")
    if (
        isinstance(ref_ts, bool)
        or not isinstance(ref_ts, (int, float))
        or not math.isfinite(ref_ts)
    ):
        raise InvalidCursorError("Invalid cursor timestamp.")

    return offset, float(ref_ts)


def _build_filter_clauses(
    *,
    alias: str | None,
    lang: str | None,
    source: str | None,
    from_dt: datetime | None,
    to_dt: datetime | None,
) -> tuple[list[str], list[Any]]:
    """Build SQL WHERE predicates and parameters for pushed-down filters."""
    prefix = f"{alias}." if alias else ""
    clauses: list[str] = []
    params: list[Any] = []
    if lang is not None:
        clauses.append(f"{prefix}lang = %s")
        params.append(lang)
    if source is not None:
        clauses.append(f"{prefix}source_id = %s")
        params.append(source)
    if from_dt is not None:
        clauses.append(f"{prefix}published_at >= %s")
        params.append(from_dt)
    if to_dt is not None:
        clauses.append(f"{prefix}published_at <= %s")
        params.append(to_dt)
    return clauses, params


def _fetch_lexical_candidates(
    cur: psycopg.Cursor[Any],
    *,
    clean_query: str,
    seed_config: SeedConfig,
    lang: str | None,
    source: str | None,
    from_dt: datetime | None,
    to_dt: datetime | None,
    candidate_limit: int,
) -> list[str]:
    """Fetch top `candidate_limit` lexical matches with all filters pushed before `LIMIT`."""
    if lang is not None:
        ts_config = seed_config.get_language_config(lang).ts_config
        clauses, filter_params = _build_filter_clauses(
            alias=None,
            lang=lang,
            source=source,
            from_dt=from_dt,
            to_dt=to_dt,
        )
        clauses.append("search_tsv @@ websearch_to_tsquery(%s::regconfig, %s)")
        where_sql = " AND\n              ".join(clauses)
        query_sql = f"""
            SELECT article_id
            FROM serve.articles
            WHERE {where_sql}
            ORDER BY
                ts_rank_cd(search_tsv, websearch_to_tsquery(%s::regconfig, %s)) DESC,
                published_at DESC,
                article_id ASC
            LIMIT %s;
        """
        params: list[Any] = [
            *filter_params,
            ts_config,
            clean_query,
            ts_config,
            clean_query,
            candidate_limit,
        ]
        cur.execute(query_sql, params)
        return [str(row[0]) for row in cur.fetchall()]

    sorted_languages = sorted(seed_config.languages.items())
    when_clauses = "\n                ".join(
        "WHEN %s THEN %s" for _lang_code, _cfg in sorted_languages
    )
    clauses, filter_params = _build_filter_clauses(
        alias="a",
        lang=None,
        source=source,
        from_dt=from_dt,
        to_dt=to_dt,
    )
    clauses.append("a.search_tsv @@ q.tsq")
    where_sql = " AND\n          ".join(clauses)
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
        WHERE {where_sql}
        ORDER BY
            ts_rank_cd(a.search_tsv, q.tsq) DESC,
            a.published_at DESC,
            a.article_id ASC
        LIMIT %s;
    """
    params = []
    for lang_code, lang_cfg in sorted_languages:
        params.append(lang_code)
        params.append(lang_cfg.ts_config)
    params.append(clean_query)
    params.extend(filter_params)
    params.append(candidate_limit)

    cur.execute(query_sql, params)
    return [str(row[0]) for row in cur.fetchall()]


def _fetch_dense_candidates(
    cur: psycopg.Cursor[Any],
    *,
    query_vec_literal: str,
    lang: str | None,
    source: str | None,
    from_dt: datetime | None,
    to_dt: datetime | None,
    candidate_limit: int,
) -> list[str]:
    """Fetch top `candidate_limit` dense cosine matches with all filters pushed before `LIMIT`."""
    clauses, filter_params = _build_filter_clauses(
        alias=None,
        lang=lang,
        source=source,
        from_dt=from_dt,
        to_dt=to_dt,
    )
    where_sql = f"\n            WHERE {' AND '.join(clauses)}" if clauses else ""
    query_sql = f"""
        SELECT article_id
        FROM serve.articles{where_sql}
        ORDER BY
            embedding <=> %s::halfvec(384) ASC,
            published_at DESC,
            article_id ASC
        LIMIT %s;
    """
    cur.execute(query_sql, [*filter_params, query_vec_literal, candidate_limit])
    return [str(row[0]) for row in cur.fetchall()]


def _apply_top_host_cap(
    candidates: Sequence[_RankedCandidate],
    *,
    top_window_size: int = TOP_HOST_CAP_WINDOW,
    max_per_host: int = MAX_RESULTS_PER_HOST_IN_TOP_10,
) -> list[_RankedCandidate]:
    """Enforce at most `max_per_host` results per host in the top `top_window_size` slots."""
    top_window: list[_RankedCandidate] = []
    deferred: list[_RankedCandidate] = []
    host_counts: dict[str, int] = {}

    for candidate in candidates:
        if len(top_window) < top_window_size:
            host = candidate.host
            count = host_counts.get(host, 0)
            if host and count >= max_per_host:
                deferred.append(candidate)
                continue
            host_counts[host] = count + 1
            top_window.append(candidate)
        else:
            deferred.append(candidate)

    if len(top_window) >= top_window_size:
        return [*top_window, *deferred]
    return top_window


def hybrid_search(
    conn: psycopg.Connection[Any],
    *,
    query: str,
    embedder: Embedder,
    seed_config: SeedConfig,
    lang: str | None = None,
    source: str | None = None,
    from_dt: datetime | None = None,
    to_dt: datetime | None = None,
    sort: SearchSort = "relevance",
    recency_bias: float = DEFAULT_RECENCY_BIAS,
    limit: int = DEFAULT_SEARCH_LIMIT,
    cursor: str | None = None,
    debug: bool = False,
    candidate_limit: int = CANDIDATE_LIMIT,
    rrf_k: int = RRF_K,
    now: datetime | None = None,
    cache: SearchCache | None = None,
) -> SearchResponse:
    """Execute lexical + dense retrieval, fuse with RRF (k=60), and apply D12 ranking."""
    clean_query = query.strip()
    if not clean_query:
        raise ValueError("Search query must be a non-empty string.")
    if not 1 <= limit <= MAX_SEARCH_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_SEARCH_LIMIT}, got {limit}")
    if sort not in VALID_SEARCH_SORTS:
        raise ValueError(f"Unsupported sort {sort!r}; expected one of: relevance, date")
    if not math.isfinite(recency_bias) or recency_bias < 0.0:
        raise ValueError(f"recency_bias must be a finite number >= 0.0, got {recency_bias}")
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

    normalized_source: str | None = None
    if source is not None:
        normalized_source = source.strip()
        if not normalized_source:
            raise ValueError("Filter 'source' must be a non-empty string.")

    normalized_from: datetime | None = None
    if from_dt is not None:
        normalized_from = (
            from_dt.replace(tzinfo=UTC) if from_dt.tzinfo is None else from_dt.astimezone(UTC)
        )

    normalized_to: datetime | None = None
    if to_dt is not None:
        normalized_to = to_dt.replace(tzinfo=UTC) if to_dt.tzinfo is None else to_dt.astimezone(UTC)

    if (
        normalized_from is not None
        and normalized_to is not None
        and normalized_from > normalized_to
    ):
        raise ValueError("Filter 'from' must be less than or equal to 'to'.")

    params_hash = _compute_params_hash(
        clean_query=clean_query,
        lang=normalized_lang,
        source=normalized_source,
        from_dt=normalized_from,
        to_dt=normalized_to,
        sort=sort,
        recency_bias=recency_bias,
    )

    if cursor is not None:
        offset, ref_ts = _decode_cursor(cursor, expected_params_hash=params_hash)
        reference_now = datetime.fromtimestamp(ref_ts, tz=UTC)
    else:
        offset = 0
        reference_now = now.astimezone(UTC) if now is not None else datetime.now(UTC)

    result_cache_key: str | None = None
    if cache is not None:
        result_cache_key = hash_search_result_key(
            clean_query=clean_query,
            embedding_model=embedder.embedding_model,
            lang=normalized_lang,
            source=normalized_source,
            from_dt=normalized_from,
            to_dt=normalized_to,
            sort=sort,
            recency_bias=recency_bias,
            limit=limit,
            cursor=cursor.strip() if cursor is not None else None,
            debug=debug,
            candidate_limit=candidate_limit,
            rrf_k=rrf_k,
        )
        cached_response = cache.results.get(result_cache_key)
        if cached_response is not None:
            return cached_response.model_copy(deep=True)

    # Compute (or reuse cached) e5 query embedding outside any database transaction (D14, D15).
    emb_cache_key = hash_embedding_key(clean_query, embedding_model=embedder.embedding_model)
    cached_vector = cache.embeddings.get(emb_cache_key) if cache is not None else None
    if cached_vector is not None:
        query_vector = list(cached_vector)
    else:
        query_vector = embedder.embed_query(clean_query)
        if cache is not None:
            cache.embeddings.set(emb_cache_key, tuple(query_vector))
    query_vec_literal = format_halfvec_literal(query_vector)

    with conn.transaction(), conn.cursor() as cur:
        lexical_ids = _fetch_lexical_candidates(
            cur,
            clean_query=clean_query,
            seed_config=seed_config,
            lang=normalized_lang,
            source=normalized_source,
            from_dt=normalized_from,
            to_dt=normalized_to,
            candidate_limit=candidate_limit,
        )
        dense_ids = _fetch_dense_candidates(
            cur,
            query_vec_literal=query_vec_literal,
            lang=normalized_lang,
            source=normalized_source,
            from_dt=normalized_from,
            to_dt=normalized_to,
            candidate_limit=candidate_limit,
        )

        rrf_scores = fuse_rrf(
            lexical_ids,
            dense_ids,
            k=rrf_k,
            max_candidates=candidate_limit,
        )
        if not rrf_scores:
            empty_response = SearchResponse(
                results=[],
                total_candidates=0,
                limit=limit,
                next_cursor=None,
            )
            if cache is not None and result_cache_key is not None:
                cache.results.set(result_cache_key, empty_response.model_copy(deep=True))
            return empty_response

        lexical_ranks = _rank_map(lexical_ids, max_candidates=candidate_limit)
        dense_ranks = _rank_map(dense_ids, max_candidates=candidate_limit)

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
                published_at,
                duplicate_group_id
            FROM serve.articles
            WHERE article_id = ANY(%s);
            """,
            (candidate_ids,),
        )
        rows = cur.fetchall()

        ranked_candidates: list[_RankedCandidate] = []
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
            published_at_utc = published_at.astimezone(UTC)
            raw_group_id = row[9]
            duplicate_group_id = (
                str(raw_group_id).strip() or None if raw_group_id is not None else None
            )

            resolved_url = canonical_url or raw_url
            host = (urlsplit(resolved_url).hostname or "").lower()

            rrf_score = rrf_scores[article_id]
            age_hours = max(0.0, (reference_now - published_at_utc).total_seconds() / 3600.0)
            recency = 0.5 ** (recency_bias * age_hours / DEFAULT_RECENCY_HALF_LIFE_HOURS)
            try:
                source_prior = seed_config.get_publisher(source_id).source_prior
            except KeyError:
                source_prior = 1.0
            final_score = rrf_score * recency * source_prior

            score_debug = (
                ScoreDebug(
                    rrf=rrf_score,
                    recency=recency,
                    source_prior=source_prior,
                    lexical_rank=lexical_ranks.get(article_id),
                    dense_rank=dense_ranks.get(article_id),
                    age_hours=age_hours,
                    recency_bias=recency_bias,
                    final_score=final_score,
                )
                if debug
                else None
            )

            ranked_candidates.append(
                _RankedCandidate(
                    id=article_id,
                    url=resolved_url,
                    host=host,
                    title=title,
                    summary=truncate_summary(raw_summary, max_chars=MAX_SUMMARY_CHARS),
                    summary_source=summary_source,
                    source=source_id,
                    lang=row_lang,
                    published_at=published_at_utc,
                    duplicate_group_id=duplicate_group_id,
                    score=final_score,
                    debug=score_debug,
                )
            )

        if sort == "date":
            ranked_candidates.sort(
                key=lambda item: (-item.published_at.timestamp(), -item.score, item.id)
            )
        else:
            ranked_candidates.sort(
                key=lambda item: (-item.score, -item.published_at.timestamp(), item.id)
            )

        seen_groups: set[str] = set()
        deduped: list[_RankedCandidate] = []
        for candidate in ranked_candidates:
            if candidate.duplicate_group_id is not None:
                if candidate.duplicate_group_id in seen_groups:
                    continue
                seen_groups.add(candidate.duplicate_group_id)
            deduped.append(candidate)

        ordered = _apply_top_host_cap(deduped)
        winners = ordered[offset : offset + limit]
        next_offset = offset + len(winners)
        next_cursor = (
            _encode_cursor(
                offset=next_offset,
                ref_ts=reference_now.timestamp(),
                params_hash=params_hash,
            )
            if next_offset < len(ordered)
            else None
        )

        winning_group_ids = [
            winner.duplicate_group_id for winner in winners if winner.duplicate_group_id is not None
        ]
        members_by_group: dict[str, list[SearchDuplicateResult]] = {}
        if winning_group_ids:
            cur.execute(
                """
                SELECT
                    article_id,
                    raw_url,
                    canonical_url,
                    title,
                    source_id,
                    lang,
                    published_at,
                    duplicate_group_id
                FROM serve.articles
                WHERE duplicate_group_id = ANY(%s)
                ORDER BY published_at DESC, article_id ASC;
                """,
                (winning_group_ids,),
            )
            for dup_row in cur.fetchall():
                dup_id = str(dup_row[0])
                dup_raw_url = str(dup_row[1])
                dup_canonical_url = str(dup_row[2]) if dup_row[2] is not None else None
                dup_title = str(dup_row[3])
                dup_source = str(dup_row[4])
                dup_lang = str(dup_row[5])
                dup_published_at = dup_row[6]
                assert isinstance(dup_published_at, datetime)
                dup_group_id = str(dup_row[7])

                members_by_group.setdefault(dup_group_id, []).append(
                    SearchDuplicateResult(
                        id=dup_id,
                        url=dup_canonical_url or dup_raw_url,
                        title=dup_title,
                        source=dup_source,
                        lang=dup_lang,
                        published_at=dup_published_at.astimezone(UTC),
                    )
                )

    assembled: list[SearchArticleResult] = []
    for winner in winners:
        duplicates = (
            [
                member
                for member in members_by_group.get(winner.duplicate_group_id, [])
                if member.id != winner.id
            ]
            if winner.duplicate_group_id is not None
            else []
        )
        assembled.append(
            SearchArticleResult(
                id=winner.id,
                url=winner.url,
                title=winner.title,
                summary=winner.summary,
                summary_source=winner.summary_source,
                source=winner.source,
                lang=winner.lang,
                published_at=winner.published_at,
                duplicates=duplicates,
                score=winner.score,
                debug=winner.debug,
            )
        )

    response = SearchResponse(
        results=assembled,
        total_candidates=len(rrf_scores),
        limit=limit,
        next_cursor=next_cursor,
    )
    if cache is not None and result_cache_key is not None:
        cache.results.set(result_cache_key, response.model_copy(deep=True))
    return response


def get_article_by_id(
    conn: psycopg.Connection[Any],
    *,
    article_id: str,
) -> ArticleResponse | None:
    """Fetch a live article by ID for `GET /v1/articles/{id}`, else `None`."""
    clean_id = article_id.strip()
    if not clean_id:
        return None

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                a.article_id,
                a.raw_url,
                a.canonical_url,
                a.title,
                a.summary,
                a.summary_source,
                a.source_id,
                a.lang,
                a.published_at,
                a.duplicate_group_id
            FROM serve.articles AS a
            LEFT JOIN ctl.article_registry AS r
                ON r.article_id = a.article_id
            WHERE a.article_id = %s
              AND r.superseded_by IS NULL
            LIMIT 1;
            """,
            (clean_id,),
        )
        row = cur.fetchone()
        if row is None:
            return None

        resolved_id = str(row[0])
        raw_url = str(row[1])
        canonical_url = str(row[2]) if row[2] is not None else None
        title = str(row[3])
        raw_summary = str(row[4]) if row[4] is not None else None
        summary_source: SummarySource = row[5]
        source_id = str(row[6])
        row_lang = str(row[7])
        published_at = row[8]
        assert isinstance(published_at, datetime)
        raw_group_id = row[9]
        duplicate_group_id = str(raw_group_id).strip() or None if raw_group_id is not None else None

        duplicates: list[SearchDuplicateResult] = []
        if duplicate_group_id is not None:
            cur.execute(
                """
                SELECT
                    article_id,
                    raw_url,
                    canonical_url,
                    title,
                    source_id,
                    lang,
                    published_at
                FROM serve.articles
                WHERE duplicate_group_id = %s
                  AND article_id <> %s
                ORDER BY published_at DESC, article_id ASC;
                """,
                (duplicate_group_id, resolved_id),
            )
            for dup_row in cur.fetchall():
                dup_published_at = dup_row[6]
                assert isinstance(dup_published_at, datetime)
                duplicates.append(
                    SearchDuplicateResult(
                        id=str(dup_row[0]),
                        url=str(dup_row[2]) if dup_row[2] is not None else str(dup_row[1]),
                        title=str(dup_row[3]),
                        source=str(dup_row[4]),
                        lang=str(dup_row[5]),
                        published_at=dup_published_at.astimezone(UTC),
                    )
                )

    return ArticleResponse(
        id=resolved_id,
        url=canonical_url or raw_url,
        title=title,
        summary=truncate_summary(raw_summary, max_chars=MAX_SUMMARY_CHARS),
        summary_source=summary_source,
        source=source_id,
        lang=row_lang,
        published_at=published_at.astimezone(UTC),
        duplicates=duplicates,
    )


__all__ = [
    "CANDIDATE_LIMIT",
    "DEFAULT_RECENCY_BIAS",
    "DEFAULT_RECENCY_HALF_LIFE_HOURS",
    "DEFAULT_SEARCH_LIMIT",
    "MAX_RESULTS_PER_HOST_IN_TOP_10",
    "MAX_SEARCH_LIMIT",
    "MAX_SUMMARY_CHARS",
    "RRF_K",
    "TOP_HOST_CAP_WINDOW",
    "VALID_SEARCH_SORTS",
    "ArticleResponse",
    "InvalidCursorError",
    "ScoreDebug",
    "SearchArticleResult",
    "SearchDuplicateResult",
    "SearchResponse",
    "SearchSort",
    "fuse_rrf",
    "get_article_by_id",
    "hybrid_search",
    "truncate_summary",
]
