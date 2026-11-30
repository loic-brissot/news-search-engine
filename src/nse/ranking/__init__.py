"""Golden-query ranking evaluation and offline corpus harness (TASK-45)."""

from nse.ranking.eval import (
    CategorySummary,
    CorpusArticle,
    GoldenQuery,
    GoldenSuite,
    InMemoryServeConnection,
    QueryEvalResult,
    RankingEvalReport,
    evaluate_golden_suite,
    evaluate_query_result,
    load_corpus,
    load_golden_suite,
    ndcg_at_k,
    recall_at_k,
    run_ranking_evaluation,
)

__all__ = [
    "CategorySummary",
    "CorpusArticle",
    "GoldenQuery",
    "GoldenSuite",
    "InMemoryServeConnection",
    "QueryEvalResult",
    "RankingEvalReport",
    "evaluate_golden_suite",
    "evaluate_query_result",
    "load_corpus",
    "load_golden_suite",
    "ndcg_at_k",
    "recall_at_k",
    "run_ranking_evaluation",
]
