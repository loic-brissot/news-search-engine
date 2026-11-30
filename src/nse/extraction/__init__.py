"""HTML extraction and D3 charset decoding package."""

from __future__ import annotations

from nse.extraction.decoding import (
    CharsetSource,
    DecodedHtml,
    EncodingError,
    decode_html,
    normalize_charset_label,
    scan_meta_charset,
)
from nse.extraction.extractor import (
    MIN_BODY_CHARS,
    ExtractionResult,
    ExtractionStatus,
    extract_article,
    normalize_body_text,
)
from nse.extraction.metadata import (
    HtmlMetadata,
    HtmlPublishedAtSource,
    extract_html_metadata,
    normalize_declared_lang,
    parse_html_datetime,
)

__all__ = [
    "MIN_BODY_CHARS",
    "CharsetSource",
    "DecodedHtml",
    "EncodingError",
    "ExtractionResult",
    "ExtractionStatus",
    "HtmlMetadata",
    "HtmlPublishedAtSource",
    "decode_html",
    "extract_article",
    "extract_html_metadata",
    "normalize_body_text",
    "normalize_charset_label",
    "normalize_declared_lang",
    "parse_html_datetime",
    "scan_meta_charset",
]
