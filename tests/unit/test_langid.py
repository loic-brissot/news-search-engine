"""Offline unit tests for language identification, §5.2 rules, and packaging (TASK-26)."""

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import psycopg
import pytest

from nse.config import get_settings
from nse.contracts.reasons import FilteredReason
from nse.db.quality import record_filtered_reason, record_lang_disagreement
from nse.langid import (
    DEFAULT_CONFIDENCE_THRESHOLD,
    SHORT_TEXT_THRESHOLD,
    FastTextLangDetector,
    clear_lang_detector_cache,
    get_lang_detector,
    identify_language,
    normalize_lang_code,
    select_langid_text,
)
from nse.langid.download import (
    DEFAULT_LID_MODEL_SHA256,
    compute_file_sha256,
    download_lid_model,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE_PATH = REPO_ROOT / "deploy" / "Dockerfile"


class StubLangPredictor:
    """Deterministic offline LangPredictor stub for exact threshold and rule tests."""

    def __init__(self, lang: str | None, confidence: float) -> None:
        self.lang = lang
        self.confidence = confidence
        self.calls: list[str] = []

    def predict_language(self, text: str) -> tuple[str | None, float]:
        self.calls.append(text)
        return self.lang, self.confidence


@pytest.fixture(scope="module")
def real_detector() -> FastTextLangDetector:
    model_path = get_settings().lid_model_path
    assert model_path.is_file(), (
        f"Expected lid.176.ftz at {model_path}; run `make export-model` or "
        "`uv run python -m nse.langid.download` first."
    )
    return FastTextLangDetector(model_path)


def test_normalize_lang_code_handles_bcp47_locales_and_fasttext_labels() -> None:
    assert normalize_lang_code("en") == "en"
    assert normalize_lang_code("EN") == "en"
    assert normalize_lang_code("en-GB") == "en"
    assert normalize_lang_code("fr-FR") == "fr"
    assert normalize_lang_code("de_DE") == "de"
    assert normalize_lang_code("de_AT") == "de"
    assert normalize_lang_code("fr-FR, en-US") == "fr"
    assert normalize_lang_code("__label__fr") == "fr"
    assert normalize_lang_code("__LABEL__DE") == "de"
    assert normalize_lang_code("__label__es") == "es"
    assert normalize_lang_code("und") is None
    assert normalize_lang_code("mul") is None
    assert normalize_lang_code("") is None
    assert normalize_lang_code("   ") is None
    assert normalize_lang_code(None) is None


def test_select_langid_text_prefers_body_over_title_and_summary() -> None:
    assert (
        select_langid_text(
            title="  Headline\nwith\tspaces ",
            summary=" Short   summary ",
            body=" Full\narticle   body text here. ",
        )
        == "Full article body text here."
    )
    assert (
        select_langid_text(
            title="  Headline ",
            summary=" Summary\nhere ",
            body="   ",
        )
        == "Headline Summary here"
    )
    assert select_langid_text(title="Only Title", summary=None, body=None) == "Only Title"
    assert select_langid_text(title=None, summary=None, body=None) == ""


def test_rule1_high_confidence_uses_detected_language_stub_boundary() -> None:
    """AC #1: Confidence >= 0.80 (exact boundary 0.80) selects detected language."""
    stub = StubLangPredictor("fr", DEFAULT_CONFIDENCE_THRESHOLD)
    text = "Les dirigeants européens discutent du réseau électrique."
    assert len(text) >= SHORT_TEXT_THRESHOLD

    res = identify_language(
        text=text,
        declared_lang="fr",
        seed_lang="en",
        predictor=stub,
    )
    assert res.lang == "fr"
    assert res.lang_source == "detected"
    assert res.lang_confidence == pytest.approx(0.80)
    assert res.accepted is True
    assert res.filtered_reason is None
    assert res.lang_disagreement is False
    assert stub.calls == [text]


@pytest.mark.parametrize(
    ("expected_lang", "text"),
    [
        (
            "en",
            "European leaders agree on a major offshore wind and electricity pact in Brussels.",
        ),
        (
            "fr",
            "Les dirigeants européens ont conclu un accord majeur sur les réseaux électriques.",
        ),
        (
            "de",
            "Europäische Politiker beschließen ein großes Investitionspaket für Stromnetze.",
        ),
    ],
)
def test_rule1_real_fasttext_detects_supported_languages(
    real_detector: FastTextLangDetector,
    expected_lang: str,
    text: str,
) -> None:
    """AC #1: Real lid.176.ftz detects EN/FR/DE news sentences with confidence >= 0.80."""
    res = identify_language(
        text=text,
        declared_lang=expected_lang,
        seed_lang=expected_lang,
        predictor=real_detector,
    )
    assert res.lang == expected_lang
    assert res.lang_source == "detected"
    assert res.lang_confidence >= DEFAULT_CONFIDENCE_THRESHOLD
    assert res.accepted is True
    assert res.filtered_reason is None
    assert res.lang_disagreement is False


def test_rule2_low_confidence_with_declared_language_falls_back_to_declared() -> None:
    """AC #2: Confidence < 0.80 with feed/html/og:locale declaration yields declared language."""
    stub = StubLangPredictor("en", 0.799)
    res = identify_language(
        title="Breaking update from Paris summit",
        summary=None,
        declared_lang="fr_FR",
        seed_lang="de",
        predictor=stub,
    )
    assert res.lang == "fr"
    assert res.lang_source == "declared"
    assert res.lang_confidence == pytest.approx(0.799)
    assert res.accepted is True
    assert res.filtered_reason is None
    assert res.lang_disagreement is False


def test_rule2_real_fasttext_low_confidence_uses_declared_language(
    real_detector: FastTextLangDetector,
) -> None:
    """AC #2: Ambiguous/short headline where lid.176.ftz < 0.80 falls back to declared_lang."""
    text = "Berlin Paris Summit 2026"
    assert len(text) >= SHORT_TEXT_THRESHOLD
    _detected, conf = real_detector.predict_language(text)
    assert conf < DEFAULT_CONFIDENCE_THRESHOLD

    res = identify_language(
        text=text,
        declared_lang="de-AT",
        seed_lang="en",
        predictor=real_detector,
    )
    assert res.lang == "de"
    assert res.lang_source == "declared"
    assert res.lang_disagreement is False


def test_rule3_short_text_under_20_chars_without_declaration_uses_seed() -> None:
    """AC #3: Text < 20 characters without declared_lang falls back to seed_lang."""
    # Even if predictor guesses aggressively with 0.99 confidence, < 20 chars without
    # a declaration MUST fall back to seed_lang.
    stub = StubLangPredictor("fr", 0.99)
    short_text = "A" * (SHORT_TEXT_THRESHOLD - 1)
    assert len(short_text) == 19

    res = identify_language(
        text=short_text,
        declared_lang=None,
        seed_lang="de",
        predictor=stub,
    )
    assert res.lang == "de"
    assert res.lang_source == "seed"
    assert res.lang_confidence == 0.0
    assert res.accepted is True
    assert res.filtered_reason is None
    assert res.lang_disagreement is False


def test_rule3_real_fasttext_short_text_without_declaration_uses_seed(
    real_detector: FastTextLangDetector,
) -> None:
    """AC #3: Real detector on < 20 char headline without declared_lang gives seed language."""
    res = identify_language(
        title="OK!",
        summary=None,
        declared_lang=None,
        seed_lang="fr",
        predictor=real_detector,
    )
    assert res.text_length < SHORT_TEXT_THRESHOLD
    assert res.lang == "fr"
    assert res.lang_source == "seed"
    assert res.accepted is True
    assert res.lang_disagreement is False


def test_rule3_boundary_at_20_chars_allows_detection() -> None:
    """Exactly 20 characters meets SHORT_TEXT_THRESHOLD so confidence >= 0.80 wins."""
    text_20 = "Bonjour tout le mnde"
    assert len(text_20) == SHORT_TEXT_THRESHOLD
    stub = StubLangPredictor("fr", 0.85)

    res = identify_language(
        text=text_20,
        declared_lang=None,
        seed_lang="en",
        predictor=stub,
    )
    assert res.lang == "fr"
    assert res.lang_source == "detected"
    assert res.lang_confidence == pytest.approx(0.85)


def test_rule4_disagreement_with_high_confidence_detected_wins_and_flags_disagreement(
    real_detector: FastTextLangDetector,
) -> None:
    """AC #4: When declared and detected disagree at >= 0.80, detected wins & flags disagreement."""
    french_text = (
        "Le gouvernement français présente son nouveau budget pour la transition énergétique "
        "et les transports ferroviaires régionaux."
    )
    res = identify_language(
        text=french_text,
        declared_lang="en-GB",
        seed_lang="en",
        predictor=real_detector,
    )
    assert res.detected_lang == "fr"
    assert res.detected_confidence >= DEFAULT_CONFIDENCE_THRESHOLD
    assert res.lang == "fr"
    assert res.lang_source == "detected"
    assert res.lang_disagreement is True
    assert res.accepted is True


def test_rule5_unsupported_languages_filtered_with_reason(
    real_detector: FastTextLangDetector,
) -> None:
    """AC #5: Languages outside supported_languages are filtered with UNSUPPORTED_LANGUAGE."""
    samples = [
        (
            "es",
            "El presidente anunció hoy nuevas inversiones en energía renovable y redes eléctricas.",
        ),
        (
            "it",
            "Il governo italiano ha approvato un nuovo piano per la transizione energetica.",
        ),
        (
            "pt",
            "O governo português apresentou hoje novas medidas económicas para o setor energético.",
        ),
    ]
    for expected_lang, text in samples:
        res = identify_language(
            text=text,
            declared_lang=None,
            seed_lang="en",
            supported_languages=frozenset({"en", "fr", "de"}),
            predictor=real_detector,
        )
        assert res.lang == expected_lang
        assert res.lang_source == "detected"
        assert res.accepted is False
        assert res.filtered_reason == FilteredReason.UNSUPPORTED_LANGUAGE

    # Adding "es" to supported_languages makes it accepted without code changes (§1).
    accepted_es = identify_language(
        text=samples[0][1],
        declared_lang=None,
        seed_lang="en",
        supported_languages=frozenset({"en", "fr", "de", "es"}),
        predictor=real_detector,
    )
    assert accepted_es.lang == "es"
    assert accepted_es.accepted is True
    assert accepted_es.filtered_reason is None


def test_unsupported_declared_fallback_is_also_filtered() -> None:
    """AC #5: Even when declared language wins at low confidence, unsupported lang is filtered."""
    stub = StubLangPredictor("en", 0.40)
    res = identify_language(
        text="Noticias de última hora sobre economía global",
        declared_lang="es-ES",
        seed_lang="en",
        supported_languages=frozenset({"en", "fr", "de"}),
        predictor=stub,
    )
    assert res.lang == "es"
    assert res.lang_source == "declared"
    assert res.accepted is False
    assert res.filtered_reason == FilteredReason.UNSUPPORTED_LANGUAGE


def test_low_confidence_without_declaration_falls_back_to_seed() -> None:
    """Low confidence with no declared_lang falls back cleanly to seed_lang."""
    stub = StubLangPredictor("de", 0.55)
    res = identify_language(
        text="This text has ambiguous signal for testing",
        declared_lang=None,
        seed_lang="en",
        predictor=stub,
    )
    assert res.lang == "en"
    assert res.lang_source == "seed"
    assert res.lang_confidence == pytest.approx(0.55)
    assert res.accepted is True
    assert res.lang_disagreement is False


def test_download_lid_model_idempotent_and_verifies_sha256(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """download_lid_model verifies SHA-256 and skips network when valid file exists."""
    payload = b"fake-fasttext-quantized-model-bytes"
    expected_sha = hashlib.sha256(payload).hexdigest()
    target = tmp_path / "models" / "lid.176.ftz"

    def _fake_stream(method: str, url: str, **_kwargs: Any) -> Any:
        assert method == "GET"

        class _Resp:
            def __enter__(self) -> _Resp:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def raise_for_status(self) -> None:
                return None

            def iter_bytes(self, chunk_size: int = 65_536) -> Any:
                yield payload

        return _Resp()

    monkeypatch.setattr(httpx, "stream", _fake_stream)

    first = download_lid_model(
        target,
        url="https://example.invalid/lid.176.ftz",
        expected_sha256=expected_sha,
    )
    assert first.downloaded is True
    assert first.output_path == target.resolve()
    assert first.sha256 == expected_sha
    assert compute_file_sha256(target) == expected_sha

    # Second call makes zero network requests.
    def _fail_stream(*_args: Any, **_kwargs: Any) -> Any:  # pragma: no cover
        raise AssertionError("Should not hit network when SHA-256 already matches")

    monkeypatch.setattr(httpx, "stream", _fail_stream)
    second = download_lid_model(
        target,
        url="https://example.invalid/lid.176.ftz",
        expected_sha256=expected_sha,
    )
    assert second.downloaded is False
    assert second.sha256 == expected_sha

    # Checksum mismatch removes temp file and raises ValueError.
    monkeypatch.setattr(httpx, "stream", _fake_stream)
    bad_target = tmp_path / "models" / "bad.ftz"
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        download_lid_model(
            bad_target,
            url="https://example.invalid/lid.176.ftz",
            expected_sha256="0" * 64,
        )
    assert not bad_target.exists()


def test_real_model_checksum_and_cached_loader() -> None:
    model_path = get_settings().lid_model_path
    assert compute_file_sha256(model_path) == DEFAULT_LID_MODEL_SHA256
    clear_lang_detector_cache()
    d1 = get_lang_detector(model_path)
    d2 = get_lang_detector(model_path)
    assert d1 is d2


def test_dockerfile_packages_lid_model_for_runtime() -> None:
    """AC #6: Dockerfile configures NSE_LID_MODEL_PATH and downloads lid.176.ftz into image."""
    dockerfile = DOCKERFILE_PATH.read_text(encoding="utf-8")
    assert "NSE_LID_MODEL_PATH=/app/models/lid.176.ftz" in dockerfile
    assert "python -m nse.langid.download --output /app/models/lid.176.ftz" in dockerfile


def test_quality_counter_sql_helpers_record_disagreement_and_filtered_reason() -> None:
    """Verify SQL helper functions issue idempotent upserts into ops tables."""
    executed: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeConn:
        class _Info:
            transaction_status = psycopg.pq.TransactionStatus.IDLE

        info = _Info()

        def transaction(self) -> Any:
            class _Tx:
                def __enter__(self) -> _Tx:
                    return self

                def __exit__(self, *args: Any) -> None:
                    return None

            return _Tx()

        def cursor(self) -> Any:
            class _Cur:
                def __enter__(self) -> _Cur:
                    return self

                def __exit__(self, *args: Any) -> None:
                    return None

                def execute(self, sql: str, params: tuple[Any, ...]) -> None:
                    executed.append((" ".join(sql.split()), params))

            return _Cur()

    conn = cast(Any, _FakeConn())
    day = date(2026, 11, 30)
    record_lang_disagreement(conn, "bbc-news", "fr", day=day)
    record_filtered_reason(
        conn,
        "bbc-news",
        FilteredReason.UNSUPPORTED_LANGUAGE,
        lang="es",
        at=datetime(2026, 11, 30, 10, 0, tzinfo=UTC),
    )

    assert len(executed) == 3
    assert "INSERT INTO ops.quality_counts" in executed[0][0]
    assert "lang_disagreement" in executed[0][0]
    assert executed[0][1] == (day, "bbc-news", "fr", 1)

    assert "INSERT INTO ops.reason_counts" in executed[1][0]
    assert executed[1][1] == (day, "filtered", "unsupported_language", "bbc-news", 1)

    assert "INSERT INTO ops.quality_counts" in executed[2][0]
    assert "unsupported_language" in executed[2][0]
    assert executed[2][1] == (day, "bbc-news", "es", 1)
