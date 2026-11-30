"""HTML article extraction using trafilatura, D3 decoding, and structured metadata (D3/D4/D8)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import trafilatura

from nse.contracts.reasons import FilteredReason, InvalidReason
from nse.extraction.decoding import CharsetSource, EncodingError, decode_html
from nse.extraction.metadata import HtmlPublishedAtSource, clean_text, extract_html_metadata
from nse.staging.phase2_outbox import compute_body_content_hash

MIN_BODY_CHARS: int = 200

type ExtractionStatus = Literal["extracted", "filtered", "invalid"]


@dataclass(frozen=True, slots=True)
class ExtractionResult:
    """Outcome of decoding and extracting an HTML article page."""

    ok: bool
    status: ExtractionStatus
    title: str | None = None
    body: str | None = None
    body_length: int = 0
    content_hash: str | None = None
    published_at: datetime | None = None
    published_at_source: HtmlPublishedAtSource | None = None
    updated_at: datetime | None = None
    canonical_url: str | None = None
    meta_description: str | None = None
    declared_lang: str | None = None
    categories: tuple[str, ...] = ()
    charset: str | None = None
    charset_source: CharsetSource | None = None
    filtered_reason: FilteredReason | None = None
    invalid_reason: InvalidReason | None = None


def normalize_body_text(raw_body: str | None) -> str | None:
    """Normalize extracted body lines and whitespace, returning None when empty."""
    if not raw_body:
        return None
    lines: list[str] = []
    for raw_line in raw_body.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        cleaned_line = " ".join(raw_line.split())
        if cleaned_line:
            lines.append(cleaned_line)
    normalized = "\n".join(lines).strip()
    return normalized or None


def extract_article(
    raw_html: bytes | str,
    *,
    url: str | None = None,
    http_charset: str | None = None,
) -> ExtractionResult:
    """Decode and extract structured fields and body text from an HTML page.

    D3 decoding runs first on `bytes` inputs (`http_charset` -> `<meta>` -> `charset-normalizer`,
    with ISO-8859-1 mapped to `windows-1252`).
    D8 outcomes:
    - Decoding failure -> `status="invalid"`, `invalid_reason=InvalidReason.ENCODING_ERROR`.
    - Empty extracted body (0 chars) -> `status="invalid"`,
      `invalid_reason=InvalidReason.EMPTY_EXTRACTION`.
    - Short body (`0 < len < MIN_BODY_CHARS`) -> `status="filtered"`,
      `filtered_reason=FilteredReason.BODY_TOO_SHORT`, `body=None` (not quarantined).
    - Valid body (`len >= MIN_BODY_CHARS`) -> `ok=True`, `status="extracted"`,
      `body` and `content_hash` populated.
    """
    if isinstance(raw_html, bytes):
        try:
            decoded = decode_html(raw_html, http_charset=http_charset)
        except EncodingError:
            return ExtractionResult(
                ok=False,
                status="invalid",
                invalid_reason=InvalidReason.ENCODING_ERROR,
            )
        html_text = decoded.text
        charset: str | None = decoded.charset
        charset_source: CharsetSource | None = decoded.source
    else:
        html_text = raw_html
        charset = None
        charset_source = None
        if not html_text or not html_text.strip():
            return ExtractionResult(
                ok=False,
                status="invalid",
                invalid_reason=InvalidReason.EMPTY_EXTRACTION,
            )

    meta = extract_html_metadata(html_text, base_url=url)

    doc = trafilatura.bare_extraction(
        html_text,
        url=url,
        include_comments=False,
        include_tables=False,
        include_links=False,
        include_images=False,
        with_metadata=True,
    )

    trafilatura_title: str | None = None
    raw_body: str | None = None
    if doc is not None:
        if isinstance(doc, dict):
            raw_body = doc.get("text")
            trafilatura_title = clean_text(doc.get("title"))
        else:
            raw_body = doc.text
            trafilatura_title = clean_text(doc.title)

    title = meta.title if meta.title is not None else trafilatura_title
    normalized_body = normalize_body_text(raw_body)
    body_length = len(normalized_body) if normalized_body is not None else 0

    if normalized_body is None or body_length == 0:
        return ExtractionResult(
            ok=False,
            status="invalid",
            title=title,
            body=None,
            body_length=0,
            content_hash=None,
            published_at=meta.published_at,
            published_at_source=meta.published_at_source,
            updated_at=meta.updated_at,
            canonical_url=meta.canonical_url,
            meta_description=meta.meta_description,
            declared_lang=meta.declared_lang,
            categories=meta.categories,
            charset=charset,
            charset_source=charset_source,
            filtered_reason=None,
            invalid_reason=InvalidReason.EMPTY_EXTRACTION,
        )

    if body_length < MIN_BODY_CHARS:
        return ExtractionResult(
            ok=False,
            status="filtered",
            title=title,
            body=None,
            body_length=body_length,
            content_hash=None,
            published_at=meta.published_at,
            published_at_source=meta.published_at_source,
            updated_at=meta.updated_at,
            canonical_url=meta.canonical_url,
            meta_description=meta.meta_description,
            declared_lang=meta.declared_lang,
            categories=meta.categories,
            charset=charset,
            charset_source=charset_source,
            filtered_reason=FilteredReason.BODY_TOO_SHORT,
            invalid_reason=None,
        )

    return ExtractionResult(
        ok=True,
        status="extracted",
        title=title,
        body=normalized_body,
        body_length=body_length,
        content_hash=compute_body_content_hash(normalized_body),
        published_at=meta.published_at,
        published_at_source=meta.published_at_source,
        updated_at=meta.updated_at,
        canonical_url=meta.canonical_url,
        meta_description=meta.meta_description,
        declared_lang=meta.declared_lang,
        categories=meta.categories,
        charset=charset,
        charset_source=charset_source,
        filtered_reason=None,
        invalid_reason=None,
    )
