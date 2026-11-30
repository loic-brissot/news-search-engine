"""Offline unit tests for the multilingual e5 ONNX int8 embedding module (TASK-6 / D14)."""

from __future__ import annotations

import json
import math
from pathlib import Path

import pytest

from nse.contracts.snapshots import EMBEDDING_DIM
from nse.embeddings import (
    DEFAULT_MODEL_NAME,
    DEFAULT_MODEL_REPO,
    DEFAULT_MODEL_REVISION,
    DEFAULT_QUANTIZATION,
    METADATA_FILENAME,
    MODEL_FILENAME,
    PASSAGE_PREFIX,
    QUERY_PREFIX,
    TOKENIZER_FILENAME,
    E5Embedder,
    Embedder,
    build_passage_text,
    clear_embedder_cache,
    expected_metadata,
    get_embedder,
)
from nse.embeddings.export import _has_matching_export, export_model


def _cosine_similarity(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


def _l2_norm(v: list[float]) -> float:
    return math.sqrt(sum(x * x for x in v))


@pytest.fixture(scope="module")
def embedder() -> E5Embedder:
    """Load the locally exported int8 ONNX model once for the test module."""
    return E5Embedder()


def test_embedder_metadata_and_protocol(embedder: E5Embedder) -> None:
    assert isinstance(embedder, Embedder)
    assert embedder.model_repo == DEFAULT_MODEL_REPO
    assert embedder.model_name == DEFAULT_MODEL_NAME
    assert embedder.revision == DEFAULT_MODEL_REVISION
    assert embedder.dimensions == EMBEDDING_DIM == 384
    assert DEFAULT_MODEL_NAME in embedder.embedding_model
    assert DEFAULT_MODEL_REVISION in embedder.embedding_model
    assert embedder.embedding_model == f"{DEFAULT_MODEL_NAME}@{DEFAULT_MODEL_REVISION}"


def test_embed_passage_and_query_shape_and_unit_norm(embedder: E5Embedder) -> None:
    passage_vec = embedder.embed_passage("Breaking news from Paris on energy policy.")
    query_vec = embedder.embed_query("Paris energy policy")

    for vec in (passage_vec, query_vec):
        assert len(vec) == EMBEDDING_DIM
        assert all(type(x) is float and math.isfinite(x) for x in vec)
        assert abs(_l2_norm(vec) - 1.0) < 1e-5


def test_passage_and_query_apply_distinct_e5_prefixes(embedder: E5Embedder) -> None:
    sample = "European Central Bank cuts benchmark interest rate"
    passage_vec = embedder.embed_passage(sample)
    query_vec = embedder.embed_query(sample)

    # Distinct prefixes produce distinct normalized vectors.
    assert passage_vec != query_vec
    assert _cosine_similarity(passage_vec, query_vec) < 0.995

    # Verify exact correspondence with explicit e5 prefixes.
    explicit_passage = embedder._encode_prefixed([f"{PASSAGE_PREFIX}{sample}"])[0]
    explicit_query = embedder._encode_prefixed([f"{QUERY_PREFIX}{sample}"])[0]
    assert passage_vec == pytest.approx(explicit_passage, abs=1e-6)
    assert query_vec == pytest.approx(explicit_query, abs=1e-6)


def test_batch_embedding_matches_single_and_handles_edge_cases(embedder: E5Embedder) -> None:
    assert embedder.embed_passages([]) == []
    assert embedder.embed_queries([]) == []

    texts = [
        "Short headline.",
        "A much longer multilingual news sentence about inflation, trade agreements, "
        "and renewable energy investments across Europe.",
    ]
    batch_passages = embedder.embed_passages(texts)
    single_passages = [embedder.embed_passage(t) for t in texts]
    assert len(batch_passages) == len(texts)
    # Dynamic int8 activation quantization computes per-tensor scale across the batch,
    # so batched vs single embeddings agree to >0.99 cosine similarity.
    for b_vec, s_vec in zip(batch_passages, single_passages, strict=True):
        assert _cosine_similarity(b_vec, s_vec) > 0.99

    batch_queries = embedder.embed_queries(texts)
    single_queries = [embedder.embed_query(t) for t in texts]
    assert len(batch_queries) == len(texts)
    for b_vec, s_vec in zip(batch_queries, single_queries, strict=True):
        assert _cosine_similarity(b_vec, s_vec) > 0.99

    # Texts well past 512 tokens truncate cleanly without errors.
    long_text = " ".join(["economy"] * 1200)
    long_vec = embedder.embed_passage(long_text)
    assert len(long_vec) == EMBEDDING_DIM
    assert abs(_l2_norm(long_vec) - 1.0) < 1e-5


def test_cross_lingual_french_english_similarity_offline(embedder: E5Embedder) -> None:
    """AC #4: French sentence and its English translation are closer than an unrelated sentence."""
    fr_sentence = "La banque centrale européenne a abaissé ses taux d'intérêt."
    en_translation = "The European Central Bank lowered its interest rates."
    unrelated = "A recipe for chocolate cake with strawberries and cream."

    vec_fr, vec_en, vec_unrelated = embedder.embed_passages(
        [fr_sentence, en_translation, unrelated]
    )

    sim_fr_en = _cosine_similarity(vec_fr, vec_en)
    sim_fr_unrelated = _cosine_similarity(vec_fr, vec_unrelated)
    sim_en_unrelated = _cosine_similarity(vec_en, vec_unrelated)

    assert sim_fr_en > sim_fr_unrelated + 0.10
    assert sim_fr_en > sim_en_unrelated + 0.10

    # Cross-lingual query -> passage check.
    query_en = embedder.embed_query("European Central Bank interest rates")
    assert _cosine_similarity(query_en, vec_fr) > _cosine_similarity(query_en, vec_unrelated) + 0.05


def test_export_model_is_idempotent_and_offline_noop(embedder: E5Embedder) -> None:
    """AC #1: rerunning export when matching artefacts exist is a zero-network no-op."""
    result = export_model(output_dir=embedder.model_dir)
    assert result.exported is False
    assert result.model_path == embedder.model_dir / MODEL_FILENAME
    assert result.tokenizer_path == embedder.model_dir / TOKENIZER_FILENAME
    assert result.metadata_path == embedder.model_dir / METADATA_FILENAME
    assert result.metadata.embedding_model == embedder.embedding_model
    assert result.metadata.quantization == DEFAULT_QUANTIZATION


def test_export_idempotency_checks_artefacts_and_revision(tmp_path: Path) -> None:
    expected = expected_metadata()
    assert _has_matching_export(tmp_path, expected) is False

    (tmp_path / MODEL_FILENAME).write_bytes(b"fake-onnx")
    (tmp_path / TOKENIZER_FILENAME).write_text("{}", encoding="utf-8")
    (tmp_path / METADATA_FILENAME).write_text(
        json.dumps(expected.to_dict()),
        encoding="utf-8",
    )
    assert _has_matching_export(tmp_path, expected) is True

    # Offline no-op when metadata matches.
    res = export_model(output_dir=tmp_path)
    assert res.exported is False

    # Revision mismatch invalidates the cache.
    stale_meta = expected_metadata(revision="0000000000000000000000000000000000000000")
    assert _has_matching_export(tmp_path, stale_meta) is False

    # Missing or empty file invalidates the cache.
    (tmp_path / MODEL_FILENAME).write_bytes(b"")
    assert _has_matching_export(tmp_path, expected) is False


def test_embedder_raises_clear_error_when_model_missing(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="make setup"):
        E5Embedder(model_dir=tmp_path)


def test_get_embedder_caches_by_model_dir(embedder: E5Embedder) -> None:
    clear_embedder_cache()
    try:
        first = get_embedder(embedder.model_dir)
        second = get_embedder(embedder.model_dir)
        assert first is second
    finally:
        clear_embedder_cache()


def test_build_passage_text_phases_and_truncation() -> None:
    # Phase 1: title + RSS summary
    p1 = build_passage_text("  ECB Cuts Rates  ", summary="  Rates dropped by 25 bps. ")
    assert p1.embedding_input == "title_summary"
    assert p1.text == "ECB Cuts Rates\nRates dropped by 25 bps."

    # Backfill: title + meta_description
    p_desc = build_passage_text(
        "ECB Cuts Rates",
        summary="Meta description text.",
        summary_source="meta_description",
    )
    assert p_desc.embedding_input == "title_description"
    assert p_desc.text == "ECB Cuts Rates\nMeta description text."

    # Title only when summary and body are absent/blank
    p_title = build_passage_text("Headline only", summary="   ", body="")
    assert p_title.embedding_input == "title"
    assert p_title.text == "Headline only"

    # Phase 2: body takes precedence over summary and is capped at max_body_tokens (~300)
    long_body = " ".join(f"tok{i}" for i in range(450))
    p2 = build_passage_text("Headline", summary="RSS summary", body=long_body)
    assert p2.embedding_input == "title_body"
    title_line, body_line = p2.text.split("\n", maxsplit=1)
    assert title_line == "Headline"
    body_tokens = body_line.split()
    assert len(body_tokens) == 300
    assert body_tokens[0] == "tok0"
    assert body_tokens[-1] == "tok299"

    # Custom token cap
    p2_custom = build_passage_text("Headline", body="one two three four five", max_body_tokens=3)
    assert p2_custom.text == "Headline\none two three"
    assert p2_custom.embedding_input == "title_body"

    with pytest.raises(ValueError, match="max_body_tokens"):
        build_passage_text("Headline", body="text", max_body_tokens=0)
