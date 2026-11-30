"""Golden-query ranking evaluation and offline fixture corpus harness (TASK-45)."""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter
from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal, cast

import numpy as np
import psycopg
import yaml
from numpy.typing import NDArray
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from nse.api.search import (
    DEFAULT_RECENCY_BIAS,
    DEFAULT_SEARCH_LIMIT,
    SearchArticleResult,
    hybrid_search,
)
from nse.contracts.snapshots import SummarySource
from nse.embeddings.e5 import Embedder, build_passage_text
from nse.seeds import SeedConfig
from nse.staging.phase2_outbox import compute_body_content_hash
from nse.workers.indexer import compute_duplicate_group_id

QueryCategory = Literal["en", "fr", "de", "cross"]

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_STOPWORDS: frozenset[str] = frozenset(
    {
        # English
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "in",
        "is",
        "of",
        "on",
        "or",
        "that",
        "the",
        "to",
        "with",
        # French
        "au",
        "aux",
        "avec",
        "ce",
        "ces",
        "dans",
        "de",
        "des",
        "du",
        "en",
        "et",
        "la",
        "le",
        "les",
        "par",
        "pour",
        "sur",
        "un",
        "une",
        # German
        "auf",
        "aus",
        "bei",
        "das",
        "dem",
        "den",
        "der",
        "die",
        "ein",
        "eine",
        "fur",
        "im",
        "mit",
        "nach",
        "und",
        "von",
        "zu",
        "zum",
        "zur",
    }
)


def _fold_and_tokenize(text: str) -> list[str]:
    """Fold accents and tokenize text into lowercase alphanumeric terms."""
    normalized = unicodedata.normalize("NFKD", text.lower())
    ascii_folded = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    return _TOKEN_RE.findall(ascii_folded)


def _content_tokens(text: str) -> list[str]:
    tokens = _fold_and_tokenize(text)
    filtered = [tok for tok in tokens if tok not in _STOPWORDS and len(tok) > 1]
    return filtered if filtered else tokens


class CorpusArticle(BaseModel):
    """Single article in the offline ranking regression fixture corpus."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(..., min_length=1)
    url: str = Field(..., min_length=1)
    canonical_url: str | None = None
    title: str = Field(..., min_length=1)
    summary: str | None = None
    summary_source: SummarySource = "rss"
    body: str | None = None
    source: str = Field(..., min_length=1)
    lang: str = Field(..., min_length=2)
    published_at: datetime
    content_hash: str | None = None

    @field_validator("published_at")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @property
    def resolved_content_hash(self) -> str | None:
        if self.content_hash is not None:
            stripped = self.content_hash.strip()
            return stripped or None
        if self.body is not None and self.body.strip():
            return compute_body_content_hash(self.body)
        return None

    @property
    def duplicate_group_id(self) -> str | None:
        return compute_duplicate_group_id(self.resolved_content_hash)


class CorpusFile(BaseModel):
    """YAML wrapper for `tests/ranking/corpus.yaml`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    articles: list[CorpusArticle] = Field(..., min_length=1)

    @model_validator(mode="after")
    def _unique_ids(self) -> CorpusFile:
        seen: set[str] = set()
        for article in self.articles:
            if article.id in seen:
                raise ValueError(f"Duplicate article id in corpus: {article.id!r}")
            seen.add(article.id)
        return self


class GoldenQuery(BaseModel):
    """Single golden query with must-have top-10 IDs and graded relevance."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(..., min_length=1)
    query: str = Field(..., min_length=1)
    category: QueryCategory
    lang: str | None = None
    source: str | None = None
    recency_bias: float = DEFAULT_RECENCY_BIAS
    must_have: list[str] = Field(..., min_length=1)
    relevant: dict[str, int] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_relevance(self) -> GoldenQuery:
        for aid, grade in self.relevant.items():
            if grade < 0:
                raise ValueError(
                    f"Relevance grade for {aid!r} in query {self.id!r} must be >= 0, got {grade}"
                )
        return self

    def effective_relevance_grades(self) -> dict[str, float]:
        """Return relevance grades combining `relevant` and `must_have` (default grade 2)."""
        grades: dict[str, float] = {aid: float(grade) for aid, grade in self.relevant.items()}
        for aid in self.must_have:
            grades.setdefault(aid, 2.0)
        return grades


class GoldenSuite(BaseModel):
    """Golden query suite (`tests/ranking/golden.yaml`)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    reference_now: datetime
    queries: list[GoldenQuery] = Field(..., min_length=1)

    @field_validator("reference_now")
    @classmethod
    def _ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @model_validator(mode="after")
    def _unique_query_ids(self) -> GoldenSuite:
        seen: set[str] = set()
        for q in self.queries:
            if q.id in seen:
                raise ValueError(f"Duplicate query id in golden suite: {q.id!r}")
            seen.add(q.id)
        return self


def load_corpus(path: Path) -> list[CorpusArticle]:
    """Load and validate a fixture corpus YAML file."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return CorpusFile.model_validate(raw).articles


def load_golden_suite(path: Path) -> GoldenSuite:
    """Load and validate a golden query suite YAML file."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return GoldenSuite.model_validate(raw)


def recall_at_k(
    ranked_ids: Sequence[str],
    relevant_ids: set[str],
    *,
    k: int = 10,
) -> float:
    """Compute recall@k over unique ranked IDs."""
    if k < 1:
        raise ValueError(f"k must be >= 1, got {k}")
    if not relevant_ids:
        return 1.0
    top_k = set(ranked_ids[:k])
    hits = sum(1 for aid in relevant_ids if aid in top_k)
    return hits / len(relevant_ids)


def ndcg_at_k(
    ranked_ids: Sequence[str],
    relevance_grades: Mapping[str, float],
    *,
    k: int = 10,
) -> float:
    """Compute normalized discounted cumulative gain (nDCG@k)."""
    if k < 1:
        raise ValueError(f"k must be >= 1, got {k}")
    if not relevance_grades:
        return 1.0

    dcg = 0.0
    for idx, aid in enumerate(ranked_ids[:k], start=1):
        rel = relevance_grades.get(aid, 0.0)
        if rel > 0.0:
            dcg += (2.0**rel - 1.0) / math.log2(idx + 1)

    ideal_rels = sorted((rel for rel in relevance_grades.values() if rel > 0.0), reverse=True)[:k]
    idcg = float(
        sum((2.0**rel - 1.0) / math.log2(idx + 1) for idx, rel in enumerate(ideal_rels, start=1))
    )
    if idcg == 0.0:
        return 0.0
    return dcg / idcg


class QueryEvalResult(BaseModel):
    """Evaluation outcome for a single golden query."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    query_id: str
    category: QueryCategory
    query: str
    recall_at_10: float
    ndcg_at_10: float
    top_10_ids: list[str]
    missing_must_have: list[str] = Field(default_factory=list)
    duplicate_content_hashes: list[str] = Field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.missing_must_have and not self.duplicate_content_hashes


class CategorySummary(BaseModel):
    """Aggregated recall@10 and nDCG@10 for one query category."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    category: QueryCategory
    count: int
    passed_count: int
    mean_recall_at_10: float
    mean_ndcg_at_10: float


class RankingEvalReport(BaseModel):
    """Full golden-suite evaluation report."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    query_results: list[QueryEvalResult]
    mean_recall_at_10: float
    mean_ndcg_at_10: float
    by_category: dict[QueryCategory, CategorySummary]
    failures: list[str] = Field(default_factory=list)

    @property
    def passed(self) -> bool:
        return len(self.failures) == 0

    def format_report(self) -> str:
        """Format a human-readable report suitable for terminal output and PR descriptions."""
        lines: list[str] = [
            "Ranking Regression Report",
            "=========================",
            f"Queries: {len(self.query_results)} | "
            f"mean recall@10: {self.mean_recall_at_10:.4f} | "
            f"mean nDCG@10: {self.mean_ndcg_at_10:.4f}",
            "",
            "Category   | Queries | Passed | recall@10 | nDCG@10",
            "-----------|---------|--------|-----------|--------",
        ]
        for cat in ("en", "fr", "de", "cross"):
            summary = self.by_category.get(cat)
            if summary is None:
                continue
            lines.append(
                f"{cat:<10} | {summary.count:>7} | {summary.passed_count:>6} | "
                f"{summary.mean_recall_at_10:>9.4f} | {summary.mean_ndcg_at_10:>7.4f}"
            )
        if self.failures:
            lines.append("")
            lines.append(f"Failures ({len(self.failures)}):")
            for failure in self.failures:
                lines.append(f"  - {failure}")
        else:
            lines.append("")
            lines.append(
                "Status: PASS (all must-have results in top 10, no duplicate content_hash)"
            )
        return "\n".join(lines)


def evaluate_query_result(
    query: GoldenQuery,
    results: Sequence[SearchArticleResult],
    *,
    content_hashes_by_id: Mapping[str, str | None],
) -> QueryEvalResult:
    """Evaluate a single query's top-10 results against must-have and duplicate-hash rules."""
    top_10 = list(results[:10])
    top_10_ids = [item.id for item in top_10]
    top_10_set = set(top_10_ids)

    missing_must_have = [aid for aid in query.must_have if aid not in top_10_set]

    hash_counts: Counter[str] = Counter()
    for aid in top_10_ids:
        content_hash = content_hashes_by_id.get(aid)
        if content_hash:
            hash_counts[content_hash] += 1
    duplicate_hashes = sorted(h for h, count in hash_counts.items() if count > 1)

    relevance_grades = query.effective_relevance_grades()
    relevant_ids = {aid for aid, grade in relevance_grades.items() if grade > 0.0}
    recall = recall_at_k(top_10_ids, relevant_ids, k=10)
    ndcg = ndcg_at_k(top_10_ids, relevance_grades, k=10)

    return QueryEvalResult(
        query_id=query.id,
        category=query.category,
        query=query.query,
        recall_at_10=recall,
        ndcg_at_10=ndcg,
        top_10_ids=top_10_ids,
        missing_must_have=missing_must_have,
        duplicate_content_hashes=duplicate_hashes,
    )


def evaluate_golden_suite(
    suite: GoldenSuite,
    results_by_query_id: Mapping[str, Sequence[SearchArticleResult]],
    *,
    content_hashes_by_id: Mapping[str, str | None],
) -> RankingEvalReport:
    """Aggregate per-query evaluation results into a `RankingEvalReport`."""
    query_results: list[QueryEvalResult] = []
    failures: list[str] = []

    for query in suite.queries:
        results = results_by_query_id.get(query.id, [])
        q_res = evaluate_query_result(
            query,
            results,
            content_hashes_by_id=content_hashes_by_id,
        )
        query_results.append(q_res)
        if q_res.missing_must_have:
            failures.append(
                f"[{query.id}] missing must-have in top 10: {q_res.missing_must_have} "
                f"(got {q_res.top_10_ids})"
            )
        if q_res.duplicate_content_hashes:
            failures.append(
                f"[{query.id}] duplicate content_hash in top 10: {q_res.duplicate_content_hashes}"
            )

    n = len(query_results)
    mean_recall = sum(r.recall_at_10 for r in query_results) / n if n else 0.0
    mean_ndcg = sum(r.ndcg_at_10 for r in query_results) / n if n else 0.0

    by_category: dict[QueryCategory, CategorySummary] = {}
    for cat in ("en", "fr", "de", "cross"):
        cat_results = [r for r in query_results if r.category == cat]
        if not cat_results:
            continue
        c_n = len(cat_results)
        by_category[cat] = CategorySummary(
            category=cat,
            count=c_n,
            passed_count=sum(1 for r in cat_results if r.passed),
            mean_recall_at_10=sum(r.recall_at_10 for r in cat_results) / c_n,
            mean_ndcg_at_10=sum(r.ndcg_at_10 for r in cat_results) / c_n,
        )

    return RankingEvalReport(
        query_results=query_results,
        mean_recall_at_10=mean_recall,
        mean_ndcg_at_10=mean_ndcg,
        by_category=by_category,
        failures=failures,
    )


class _IndexedArticle:
    """Precomputed lexical tokens and dense embedding for one corpus article."""

    __slots__ = ("article", "body_tokens", "summary_tokens", "title_tokens")

    def __init__(self, article: CorpusArticle) -> None:
        self.article = article
        self.title_tokens = Counter(_content_tokens(article.title))
        self.summary_tokens = Counter(_content_tokens(article.summary or ""))
        self.body_tokens = Counter(_content_tokens(article.body or ""))

    def lexical_score(self, query_tokens: Sequence[str]) -> float:
        if not query_tokens:
            return 0.0
        matched_terms = 0
        score = 0.0
        for tok in query_tokens:
            tf = (
                3.0 * self.title_tokens.get(tok, 0)
                + 2.0 * self.summary_tokens.get(tok, 0)
                + 1.0 * self.body_tokens.get(tok, 0)
            )
            if tf > 0.0:
                matched_terms += 1
                score += math.log1p(tf)
        if matched_terms == 0:
            return 0.0
        # Reward matching all query terms (Postgres websearch_to_tsquery AND semantics),
        # while still allowing partial-match fallback when exact AND has few hits.
        coverage = matched_terms / len(query_tokens)
        return score * (coverage**2)


class _InMemoryServeCursor:
    """Cursor implementing the subset of SQL issued by `nse.api.search.hybrid_search`."""

    def __init__(self, conn: InMemoryServeConnection) -> None:
        self._conn = conn
        self._rows: list[tuple[Any, ...]] = []

    def __enter__(self) -> _InMemoryServeCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, sql: str, params: Sequence[Any] | None = None) -> _InMemoryServeCursor:
        bound = list(params or ())
        if "search_tsv @@" in sql:
            self._rows = self._conn._exec_lexical(sql, bound)
        elif "embedding <=>" in sql:
            self._rows = self._conn._exec_dense(sql, bound)
        elif "WHERE article_id = ANY(%s)" in sql:
            ids = set(str(x) for x in bound[0])
            self._rows = [
                (
                    item.article.id,
                    item.article.url,
                    item.article.canonical_url,
                    item.article.title,
                    item.article.summary,
                    item.article.summary_source,
                    item.article.source,
                    item.article.lang,
                    item.article.published_at,
                    item.article.duplicate_group_id,
                )
                for item in self._conn._items
                if item.article.id in ids
            ]
        elif "WHERE duplicate_group_id = ANY(%s)" in sql:
            group_ids = set(str(x) for x in bound[0])
            matching = [
                item.article
                for item in self._conn._items
                if item.article.duplicate_group_id in group_ids
            ]
            matching.sort(key=lambda a: (-a.published_at.timestamp(), a.id))
            self._rows = [
                (
                    a.id,
                    a.url,
                    a.canonical_url,
                    a.title,
                    a.source,
                    a.lang,
                    a.published_at,
                    a.duplicate_group_id,
                )
                for a in matching
            ]
        else:
            raise NotImplementedError(f"Unsupported SQL in InMemoryServeConnection: {sql}")
        return self

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class InMemoryServeConnection:
    """In-memory `serve.articles` connection backed by real `E5Embedder` passage vectors."""

    def __init__(self, articles: Sequence[CorpusArticle], embedder: Embedder) -> None:
        self._items = [_IndexedArticle(a) for a in articles]
        passages = [
            build_passage_text(
                a.title,
                a.summary,
                a.body,
                summary_source=a.summary_source,
            ).text
            for a in articles
        ]
        vectors = embedder.embed_passages(passages)
        self._embeddings: NDArray[np.float32] = np.asarray(vectors, dtype=np.float32)

    def transaction(self) -> AbstractContextManager[None]:
        return nullcontext()

    def cursor(self) -> _InMemoryServeCursor:
        return _InMemoryServeCursor(self)

    def as_psycopg_connection(self) -> psycopg.Connection[Any]:
        return cast(psycopg.Connection[Any], self)

    @staticmethod
    def _extract_filters(sql: str, filter_params: Sequence[Any]) -> list[int]:
        raise NotImplementedError

    def _matching_indices(
        self,
        sql: str,
        filter_params: Sequence[Any],
    ) -> list[int]:
        idx = 0
        lang_filter: str | None = None
        source_filter: str | None = None
        from_dt: datetime | None = None
        to_dt: datetime | None = None

        if "lang = %s" in sql:
            lang_filter = str(filter_params[idx])
            idx += 1
        if "source_id = %s" in sql:
            source_filter = str(filter_params[idx])
            idx += 1
        if "published_at >= %s" in sql:
            from_dt = filter_params[idx]
            idx += 1
        if "published_at <= %s" in sql:
            to_dt = filter_params[idx]
            idx += 1

        indices: list[int] = []
        for pos, item in enumerate(self._items):
            art = item.article
            if lang_filter is not None and art.lang != lang_filter:
                continue
            if source_filter is not None and art.source != source_filter:
                continue
            if from_dt is not None and art.published_at < from_dt:
                continue
            if to_dt is not None and art.published_at > to_dt:
                continue
            indices.append(pos)
        return indices

    def _exec_lexical(self, sql: str, params: list[Any]) -> list[tuple[Any, ...]]:
        n_when = sql.count("WHEN %s THEN %s")
        if n_when > 0:
            clean_query = str(params[2 * n_when])
            filter_params = params[2 * n_when + 1 : -1]
        else:
            clean_query = str(params[-2])
            filter_params = params[:-5]
        candidate_limit = int(params[-1])

        query_tokens = _content_tokens(clean_query)
        indices = self._matching_indices(sql, filter_params)
        scored: list[tuple[float, float, str]] = []
        for pos in indices:
            item = self._items[pos]
            score = item.lexical_score(query_tokens)
            if score > 0.0:
                scored.append((score, item.article.published_at.timestamp(), item.article.id))
        scored.sort(key=lambda row: (-row[0], -row[1], row[2]))
        return [(row[2],) for row in scored[:candidate_limit]]

    def _exec_dense(self, sql: str, params: list[Any]) -> list[tuple[Any, ...]]:
        vec_literal = str(params[-2])
        candidate_limit = int(params[-1])
        filter_params = params[:-2]

        query_vec = np.fromstring(vec_literal.strip("[]"), sep=",", dtype=np.float32)
        indices = self._matching_indices(sql, filter_params)
        if not indices:
            return []
        sub_matrix = self._embeddings[indices]
        similarities = sub_matrix @ query_vec
        scored: list[tuple[float, float, str]] = []
        for local_i, pos in enumerate(indices):
            art = self._items[pos].article
            distance = 1.0 - float(similarities[local_i])
            scored.append((distance, -art.published_at.timestamp(), art.id))
        scored.sort(key=lambda row: (row[0], row[1], row[2]))
        return [(row[2],) for row in scored[:candidate_limit]]


def run_ranking_evaluation(
    *,
    corpus_path: Path,
    golden_path: Path,
    seed_config: SeedConfig,
    embedder: Embedder,
    limit: int = DEFAULT_SEARCH_LIMIT,
    candidate_limit: int = 15,
) -> RankingEvalReport:
    """Load corpus and golden queries, execute `hybrid_search`, and return `RankingEvalReport`."""
    articles = load_corpus(corpus_path)
    suite = load_golden_suite(golden_path)
    conn = InMemoryServeConnection(articles, embedder)
    pg_conn = conn.as_psycopg_connection()

    results_by_query_id: dict[str, list[SearchArticleResult]] = {}
    for q in suite.queries:
        response = hybrid_search(
            pg_conn,
            query=q.query,
            embedder=embedder,
            seed_config=seed_config,
            lang=q.lang,
            source=q.source,
            recency_bias=q.recency_bias,
            limit=limit,
            candidate_limit=candidate_limit,
            now=suite.reference_now,
        )
        results_by_query_id[q.id] = response.results

    content_hashes_by_id = {a.id: a.resolved_content_hash for a in articles}
    return evaluate_golden_suite(
        suite,
        results_by_query_id,
        content_hashes_by_id=content_hashes_by_id,
    )
