"""Golden-query ranking regression suite (CONTRIBUTING §5, TASK-45)."""

from __future__ import annotations

from collections import Counter
from pathlib import Path

from nse.embeddings.e5 import get_embedder
from nse.ranking.eval import load_corpus, load_golden_suite, run_ranking_evaluation
from nse.seeds import load_seed_config

RANKING_DIR = Path(__file__).resolve().parent
CORPUS_PATH = RANKING_DIR / "corpus.yaml"
GOLDEN_PATH = RANKING_DIR / "golden.yaml"


def test_golden_suite_schema_and_coverage() -> None:
    """Ensure golden.yaml has >= 30 queries (>= 8 per language, >= 6 cross-language)."""
    articles = load_corpus(CORPUS_PATH)
    suite = load_golden_suite(GOLDEN_PATH)
    seed_config = load_seed_config()

    article_ids = {article.id for article in articles}
    for article in articles:
        assert article.lang in seed_config.supported_languages
        assert seed_config.get_publisher(article.source).lang == article.lang

    assert len(suite.queries) >= 30
    category_counts = Counter(q.category for q in suite.queries)
    assert category_counts["en"] >= 8
    assert category_counts["fr"] >= 8
    assert category_counts["de"] >= 8
    assert category_counts["cross"] >= 6

    for query in suite.queries:
        for must_id in query.must_have:
            assert must_id in article_ids, (
                f"Query {query.id!r} references unknown article {must_id!r}"
            )
        if query.category == "cross":
            assert query.lang is None
            langs_covered = {
                next(a.lang for a in articles if a.id == must_id) for must_id in query.must_have
            }
            assert len(langs_covered) >= 2, (
                f"Cross-language query {query.id!r} must span >= 2 languages"
            )


def test_ranking_regression_golden_queries() -> None:
    """Run all golden queries offline via `hybrid_search` + `E5Embedder` and report metrics."""
    seed_config = load_seed_config()
    embedder = get_embedder()

    report = run_ranking_evaluation(
        corpus_path=CORPUS_PATH,
        golden_path=GOLDEN_PATH,
        seed_config=seed_config,
        embedder=embedder,
    )

    print("\n" + report.format_report())

    assert report.passed, report.format_report()
    assert report.mean_recall_at_10 >= 0.95
    assert report.mean_ndcg_at_10 >= 0.80
