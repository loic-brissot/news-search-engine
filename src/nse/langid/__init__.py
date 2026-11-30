"""Language identification package (D8, §5.2)."""

from nse.langid.detector import (
    DEFAULT_CONFIDENCE_THRESHOLD,
    DEFAULT_SUPPORTED_LANGUAGES,
    SHORT_TEXT_THRESHOLD,
    FastTextLangDetector,
    LangIdResult,
    LangPredictor,
    clear_lang_detector_cache,
    get_lang_detector,
    identify_language,
    normalize_lang_code,
    select_langid_text,
)

__all__ = [
    "DEFAULT_CONFIDENCE_THRESHOLD",
    "DEFAULT_SUPPORTED_LANGUAGES",
    "SHORT_TEXT_THRESHOLD",
    "FastTextLangDetector",
    "LangIdResult",
    "LangPredictor",
    "clear_lang_detector_cache",
    "get_lang_detector",
    "identify_language",
    "normalize_lang_code",
    "select_langid_text",
]
