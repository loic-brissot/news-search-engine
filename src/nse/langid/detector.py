"""Language identification using fastText `lid.176.ftz` and §5.2 fallback rules (D8, §5.2)."""

from __future__ import annotations

import re
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import fasttext

from nse.config import get_settings
from nse.contracts.reasons import FilteredReason
from nse.contracts.snapshots import LangSource

DEFAULT_CONFIDENCE_THRESHOLD: float = 0.80
SHORT_TEXT_THRESHOLD: int = 20
DEFAULT_SUPPORTED_LANGUAGES: frozenset[str] = frozenset({"en", "fr", "de"})

_LABEL_PREFIX = "__label__"
_PRIMARY_LANG_RE = re.compile(r"^[a-z]{2,3}$")
_IGNORED_LANG_CODES: frozenset[str] = frozenset({"und", "mul", "zxx", "mis"})


@runtime_checkable
class LangPredictor(Protocol):
    """Minimal predictor protocol implemented by `FastTextLangDetector` and test stubs."""

    def predict_language(self, text: str) -> tuple[str | None, float]: ...


@dataclass(frozen=True, slots=True)
class LangIdResult:
    """Outcome of language identification, §5.2 fallback rules, and supported-language filtering."""

    lang: str
    lang_confidence: float
    lang_source: LangSource
    accepted: bool
    filtered_reason: FilteredReason | None
    lang_disagreement: bool
    detected_lang: str | None
    detected_confidence: float
    declared_lang: str | None
    seed_lang: str
    text_length: int


def normalize_lang_code(raw: str | None) -> str | None:
    """Normalize a BCP-47, locale, or fastText `__label__` tag to lowercase primary ISO-639 code.

    Examples: `"fr-FR"` -> `"fr"`, `"de_DE"` -> `"de"`, `"en-GB"` -> `"en"`,
    `"EN"` -> `"en"`, `"__label__fr"` -> `"fr"`.
    """
    if not isinstance(raw, str):
        return None
    first_token = raw.split(",", 1)[0].strip().lower()
    if not first_token:
        return None
    if first_token.startswith(_LABEL_PREFIX):
        first_token = first_token[len(_LABEL_PREFIX) :]
    primary = re.split(r"[-_]", first_token, maxsplit=1)[0].strip()
    if not _PRIMARY_LANG_RE.fullmatch(primary) or primary in _IGNORED_LANG_CODES:
        return None
    return primary


def _clean_single_line(value: str | None) -> str:
    if value is None:
        return ""
    return " ".join(value.split())


def select_langid_text(
    *,
    title: str | None = None,
    summary: str | None = None,
    body: str | None = None,
) -> str:
    """Select the single-line text used for language identification per §5.2.

    Uses `body` when non-empty (Phase 2 / backfill), otherwise `title + summary` (Phase 1).
    """
    clean_body = _clean_single_line(body)
    if clean_body:
        return clean_body
    parts = [part for part in (_clean_single_line(title), _clean_single_line(summary)) if part]
    return " ".join(parts)


class FastTextLangDetector:
    """Offline fastText `lid.176.ftz` language predictor (176 languages)."""

    def __init__(self, model_path: Path | str | None = None) -> None:
        resolved_path = (
            Path(model_path).expanduser().resolve()
            if model_path is not None
            else get_settings().lid_model_path.expanduser().resolve()
        )
        if not resolved_path.is_file() or resolved_path.stat().st_size == 0:
            raise FileNotFoundError(
                f"Missing fastText language identification model at {resolved_path}. "
                "Run `make download-lid-model` or `uv run python -m nse.langid.download` first."
            )
        self._model_path: Path = resolved_path
        self._model: Any = fasttext.load_model(str(resolved_path))

    @property
    def model_path(self) -> Path:
        return self._model_path

    def predict_language(self, text: str) -> tuple[str | None, float]:
        """Predict `(lang_code, confidence)` on single-line normalized `text`."""
        cleaned = _clean_single_line(text)
        if not cleaned:
            return None, 0.0
        labels, probs = self._model.predict(cleaned, k=1)
        if not labels or not probs:
            return None, 0.0
        lang = normalize_lang_code(str(labels[0]))
        if lang is None:
            return None, 0.0
        confidence = max(0.0, min(1.0, float(probs[0])))
        return lang, confidence


@lru_cache(maxsize=4)
def _load_cached_lang_detector(resolved_path: Path) -> FastTextLangDetector:
    return FastTextLangDetector(model_path=resolved_path)


def get_lang_detector(model_path: Path | str | None = None) -> FastTextLangDetector:
    """Return a cached `FastTextLangDetector` instance for `model_path` (or configured default)."""
    resolved_path = (
        Path(model_path).expanduser().resolve()
        if model_path is not None
        else get_settings().lid_model_path.expanduser().resolve()
    )
    return _load_cached_lang_detector(resolved_path)


def clear_lang_detector_cache() -> None:
    """Clear the cached `FastTextLangDetector` instances (useful in tests)."""
    _load_cached_lang_detector.cache_clear()


def identify_language(
    *,
    text: str | None = None,
    title: str | None = None,
    summary: str | None = None,
    body: str | None = None,
    declared_lang: str | None = None,
    seed_lang: str,
    supported_languages: AbstractSet[str] = DEFAULT_SUPPORTED_LANGUAGES,
    predictor: LangPredictor | None = None,
    confidence_threshold: float = DEFAULT_CONFIDENCE_THRESHOLD,
    short_text_threshold: int = SHORT_TEXT_THRESHOLD,
) -> LangIdResult:
    """Identify article language using fastText `lid.176.ftz` and §5.2 fallback rules.

    Fallback rules (§5.2):
    1. Text < `short_text_threshold` chars (20) and no declaration -> `seed_lang` (`"seed"`).
    2. Detector confidence >= `confidence_threshold` (0.80) -> detected language (`"detected"`);
       when `declared_lang` disagrees, detected wins and `lang_disagreement=True`.
    3. Lower confidence with a `declared_lang` -> `declared_lang` (`"declared"`).
    4. Lower confidence without a `declared_lang` -> `seed_lang` (`"seed"`).

    Supported-language filter (D8):
    - If the resulting language is not in `supported_languages`, marks `accepted=False` and
      `filtered_reason=FilteredReason.UNSUPPORTED_LANGUAGE`.
    """
    if not 0.0 <= confidence_threshold <= 1.0:
        raise ValueError(
            f"confidence_threshold must be between 0.0 and 1.0, got {confidence_threshold!r}"
        )
    if short_text_threshold < 0:
        raise ValueError(f"short_text_threshold must be >= 0, got {short_text_threshold!r}")

    norm_seed = normalize_lang_code(seed_lang)
    if norm_seed is None:
        raise ValueError(f"seed_lang must be a valid language code, got {seed_lang!r}")

    norm_declared = normalize_lang_code(declared_lang)
    norm_supported: frozenset[str] = frozenset(
        code for raw in supported_languages if (code := normalize_lang_code(raw)) is not None
    )
    if not norm_supported:
        raise ValueError("supported_languages must contain at least one valid language code")

    cleaned_text = (
        _clean_single_line(text)
        if text is not None
        else select_langid_text(title=title, summary=summary, body=body)
    )
    text_length = len(cleaned_text)

    if cleaned_text:
        active_predictor: LangPredictor = (
            predictor if predictor is not None else get_lang_detector()
        )
        raw_detected, raw_conf = active_predictor.predict_language(cleaned_text)
        detected_lang = normalize_lang_code(raw_detected)
        detected_confidence = (
            max(0.0, min(1.0, float(raw_conf))) if detected_lang is not None else 0.0
        )
    else:
        detected_lang = None
        detected_confidence = 0.0

    lang_disagreement = False
    if text_length < short_text_threshold and norm_declared is None:
        final_lang = norm_seed
        lang_source: LangSource = "seed"
        lang_confidence = 0.0
    elif detected_lang is not None and detected_confidence >= confidence_threshold:
        final_lang = detected_lang
        lang_source = "detected"
        lang_confidence = detected_confidence
        lang_disagreement = norm_declared is not None and detected_lang != norm_declared
    elif norm_declared is not None:
        final_lang = norm_declared
        lang_source = "declared"
        lang_confidence = detected_confidence
    else:
        final_lang = norm_seed
        lang_source = "seed"
        lang_confidence = detected_confidence

    accepted = final_lang in norm_supported
    filtered_reason = None if accepted else FilteredReason.UNSUPPORTED_LANGUAGE

    return LangIdResult(
        lang=final_lang,
        lang_confidence=lang_confidence,
        lang_source=lang_source,
        accepted=accepted,
        filtered_reason=filtered_reason,
        lang_disagreement=lang_disagreement,
        detected_lang=detected_lang,
        detected_confidence=detected_confidence,
        declared_lang=norm_declared,
        seed_lang=norm_seed,
        text_length=text_length,
    )
