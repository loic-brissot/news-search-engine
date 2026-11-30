"""Unit tests for ranking evaluation metrics, failure gates, and offline harness (TASK-45)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest

from nse.api.search import SearchArticleResult, hybrid_search
from nse.contracts.snapshots import EMBEDDING_DIM
from nse.ranking.eval import (
    CorpusArticle,
    GoldenQuery,
    GoldenSuite,
    InMemoryServeConnection,
    evaluate_golden_suite,
    evaluate_query_result,
    ndcg_at_k,
    recall_at_k,
)
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig


def _make_result(
    article_id: str,
    *,
    source: str = "bbc-news",
    lang: str = "en",
) -> SearchArticleResult:
    return SearchArticleResult(
        id=article_id,
        url=f"https://www.bbc.com/news/{article_id}",
        title=f"Title {article_id}",
        summary=f"Summary {article_id}",
        summary_source="rss",
        source=source,
        lang=lang,
        published_at=datetime(2026, 11, 30, 10, 0, tzinfo=UTC),
        duplicates=[],
        score=1.0,
    )


class _KeywordStubEmbedder:
    """Deterministic offline Embedder stub that maps topic keywords to orthogonal basis dims."""

    _TOPICS: tuple[tuple[str, int], ...] = (
        ("ecb", 0),
        ("inflation", 0),
        ("quantum", 1),
        ("climate", 2),
    )

    @property
    def embedding_model(self) -> str:
        return "stub-e5@unit"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def _encode(self, text: str) -> list[float]:
        vec = [0.0] * EMBEDDING_DIM
        lower = text.lower()
        matched = False
        for keyword, dim in self._TOPICS:
            if keyword in lower:
                vec[dim] = 1.0
                matched = True
        if not matched:
            vec[EMBEDDING_DIM - 1] = 1.0
        norm = sum(v * v for v in vec) ** 0.5
        return [v / norm for v in vec]

    def embed_query(self, text: str) -> list[float]:
        return self._encode(text)

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._encode(t) for t in texts]

    def embed_passage(self, text: str) -> list[float]:
        return self._encode(text)

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._encode(t) for t in texts]


def _make_seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english", unaccent=True),
            "fr": LanguageAnalyzerConfig(base="french", unaccent=True),
            "de": LanguageAnalyzerConfig(base="german", unaccent=True),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["www.bbc.com"],
            ),
            PublisherConfig(
                id="sky-news",
                name="Sky News",
                lang="en",
                tier=2,
                feeds=["https://feeds.skynews.com/feeds/rss/home.xml"],
                article_hosts=["news.sky.com"],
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


def test_recall_and_ndcg_metrics() -> None:
    ranked = ["a", "b", "c", "d"]
    assert recall_at_k(ranked, {"a", "c"}, k=10) == pytest.approx(1.0)
    assert recall_at_k(ranked, {"a", "z"}, k=10) == pytest.approx(0.5)
    assert recall_at_k(ranked, {"a", "c"}, k=2) == pytest.approx(0.5)

    grades = {"a": 3.0, "b": 2.0}
    assert ndcg_at_k(["a", "b", "c"], grades, k=10) == pytest.approx(1.0)
    # Swapping order lowers nDCG below 1.0
    swapped_ndcg = ndcg_at_k(["b", "a", "c"], grades, k=10)
    assert 0.8 < swapped_ndcg < 1.0
    assert ndcg_at_k(["x", "y"], grades, k=10) == pytest.approx(0.0)


def test_eval_fails_when_must_have_leaves_top_10() -> None:
    query = GoldenQuery(
        id="q-must-have",
        query="ecb inflation",
        category="en",
        lang="en",
        must_have=["art-1", "art-must"],
    )
    # 11 results where art-must is at rank 11 (outside top 10)
    results = [_make_result(f"art-{i}") for i in range(1, 11)] + [_make_result("art-must")]
    hashes = {r.id: f"sha256:{r.id}" for r in results}

    res = evaluate_query_result(query, results, content_hashes_by_id=hashes)
    assert not res.passed
    assert res.missing_must_have == ["art-must"]

    suite = GoldenSuite(reference_now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC), queries=[query])
    report = evaluate_golden_suite(
        suite,
        {query.id: results},
        content_hashes_by_id=hashes,
    )
    assert not report.passed
    assert any("missing must-have" in failure for failure in report.failures)


def test_eval_fails_when_two_articles_with_same_content_hash_in_top_10() -> None:
    query = GoldenQuery(
        id="q-dup-hash",
        query="ecb inflation",
        category="en",
        lang="en",
        must_have=["art-1"],
    )
    results = [_make_result("art-1"), _make_result("art-dup", source="sky-news")]
    hashes = {
        "art-1": "sha256:identical-wire-copy",
        "art-dup": "sha256:identical-wire-copy",
    }

    res = evaluate_query_result(query, results, content_hashes_by_id=hashes)
    assert not res.passed
    assert res.duplicate_content_hashes == ["sha256:identical-wire-copy"]

    suite = GoldenSuite(reference_now=datetime(2026, 11, 30, 12, 0, tzinfo=UTC), queries=[query])
    report = evaluate_golden_suite(
        suite,
        {query.id: results},
        content_hashes_by_id=hashes,
    )
    assert not report.passed
    assert any("duplicate content_hash" in failure for failure in report.failures)


def test_eval_passes_when_duplicate_is_outside_top_10_or_hash_is_none() -> None:
    query = GoldenQuery(
        id="q-ok",
        query="ecb inflation",
        category="en",
        lang="en",
        must_have=["art-1"],
    )
    results = [_make_result(f"art-{i}") for i in range(1, 11)] + [_make_result("art-11")]
    hashes: dict[str, str | None] = {
        "art-1": "sha256:wire-a",
        "art-2": None,
        "art-3": None,
        "art-11": "sha256:wire-a",
    }
    for i in range(4, 11):
        hashes[f"art-{i}"] = f"sha256:unique-{i}"

    res = evaluate_query_result(query, results, content_hashes_by_id=hashes)
    assert res.passed
    assert res.duplicate_content_hashes == []


def test_in_memory_serve_connection_with_hybrid_search_collapses_duplicates() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    articles = [
        CorpusArticle(
            id="ecb-bbc",
            url="https://www.bbc.com/news/ecb-1",
            title="ECB cuts interest rate as inflation eases",
            summary="The ECB lowered rates by 25 bps.",
            source="bbc-news",
            lang="en",
            published_at=now - timedelta(hours=1),
            content_hash="sha256:wire-ecb",
        ),
        CorpusArticle(
            id="ecb-sky-dup",
            url="https://news.sky.com/story/ecb-1",
            title="ECB cuts interest rate as inflation eases",
            summary="The ECB lowered rates by 25 bps.",
            source="sky-news",
            lang="en",
            published_at=now - timedelta(hours=2),
            content_hash="sha256:wire-ecb",
        ),
        CorpusArticle(
            id="quantum-1",
            url="https://www.bbc.com/news/quantum-1",
            title="Quantum error correction breakthrough",
            summary="Researchers demonstrate logical qubits.",
            source="bbc-news",
            lang="en",
            published_at=now - timedelta(hours=3),
            content_hash="sha256:quantum",
        ),
    ]
    embedder = _KeywordStubEmbedder()
    seed_config = _make_seed_config()
    conn = InMemoryServeConnection(articles, embedder).as_psycopg_connection()

    response = hybrid_search(
        conn,
        query="ECB inflation interest rate",
        embedder=embedder,
        seed_config=seed_config,
        lang="en",
        limit=10,
        now=now,
    )
    returned_ids = [r.id for r in response.results]
    assert returned_ids[0] == "ecb-bbc"
    assert "ecb-sky-dup" not in returned_ids
    assert [d.id for d in response.results[0].duplicates] == ["ecb-sky-dup"]
