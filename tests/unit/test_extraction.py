"""Unit tests for HTML extraction, D3 charset decoding, D4 summary rules, and golden fixtures."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from nse.contracts.reasons import FilteredReason, InvalidReason
from nse.extraction import (
    MIN_BODY_CHARS,
    EncodingError,
    decode_html,
    extract_article,
    extract_html_metadata,
    normalize_charset_label,
    normalize_declared_lang,
    parse_html_datetime,
    scan_meta_charset,
)
from nse.seeds import load_seed_config
from nse.staging.phase2_outbox import compute_body_content_hash

FIXTURES_ROOT = Path(__file__).resolve().parents[1] / "fixtures" / "extraction"
ENCODING_FIXTURES_DIR = FIXTURES_ROOT / "_encoding"


def _discover_publisher_fixture_dirs() -> list[Path]:
    return sorted(
        path for path in FIXTURES_ROOT.iterdir() if path.is_dir() and not path.name.startswith("_")
    )


PUBLISHER_FIXTURE_DIRS = _discover_publisher_fixture_dirs()


def _load_expected(fixture_dir: Path) -> dict[str, Any]:
    return dict(json.loads((fixture_dir / "expected.json").read_text(encoding="utf-8")))


def _parse_expected_dt(raw: str | None) -> datetime | None:
    if raw is None:
        return None
    return datetime.fromisoformat(raw).astimezone(UTC)


def test_golden_fixtures_meet_coverage_requirements() -> None:
    """At least 10 real seed publishers spanning en, fr, and de have golden fixtures (§5.2)."""
    assert len(PUBLISHER_FIXTURE_DIRS) >= 10
    seed_config = load_seed_config()

    languages_covered: set[str] = set()
    for fixture_dir in PUBLISHER_FIXTURE_DIRS:
        source_id = fixture_dir.name
        assert (fixture_dir / "page.html").is_file(), f"Missing page.html in {fixture_dir}"
        assert (fixture_dir / "expected.json").is_file(), f"Missing expected.json in {fixture_dir}"

        publisher = seed_config.get_publisher(source_id)
        expected = _load_expected(fixture_dir)
        assert expected["source_id"] == source_id
        assert expected["declared_lang"] == publisher.lang
        languages_covered.add(publisher.lang)

    assert {"en", "fr", "de"}.issubset(languages_covered)


@pytest.mark.parametrize(
    "fixture_dir",
    PUBLISHER_FIXTURE_DIRS,
    ids=[path.name for path in PUBLISHER_FIXTURE_DIRS],
)
def test_golden_publisher_fixture_extraction(fixture_dir: Path) -> None:
    """Each golden publisher fixture extracts exact metadata and expected clean body."""
    raw_bytes = (fixture_dir / "page.html").read_bytes()
    expected = _load_expected(fixture_dir)

    result = extract_article(
        raw_bytes,
        url=expected["url"],
        http_charset=expected.get("http_charset"),
    )

    assert result.ok is True
    assert result.status == "extracted"
    assert result.filtered_reason is None
    assert result.invalid_reason is None

    assert result.title == expected["title"]
    assert result.published_at == _parse_expected_dt(expected["published_at"])
    assert result.published_at_source == expected["published_at_source"]
    assert result.updated_at == _parse_expected_dt(expected.get("updated_at"))
    assert result.canonical_url == expected["canonical_url"]
    assert result.meta_description == expected["meta_description"]
    assert result.declared_lang == expected["declared_lang"]

    if "categories" in expected:
        assert list(result.categories) == expected["categories"]

    assert result.body is not None
    assert result.body.startswith(expected["body_prefix"])
    assert expected["min_body_length"] <= len(result.body) <= expected["max_body_length"]
    assert result.body_length == len(result.body)
    assert result.content_hash == compute_body_content_hash(result.body)

    for forbidden in expected.get("forbidden_substrings", []):
        assert forbidden not in result.body


def test_windows1252_mislabelled_as_iso8859_1_fixture() -> None:
    """Mislabelled ISO-8859-1 HTML decodes as windows-1252, preserving €, quotes, —, œ (AC #2)."""
    fixture_path = ENCODING_FIXTURES_DIR / "windows1252_mislabelled_iso8859_1.html"
    raw_bytes = fixture_path.read_bytes()

    decoded = decode_html(raw_bytes)
    assert decoded.charset == "windows-1252"
    assert decoded.source == "meta"
    for expected_char in ("€", "\u2018", "\u2019", "“", "”", "—", "œ", "é", "è"):
        assert expected_char in decoded.text

    result = extract_article(raw_bytes, url="https://www.example.fr/economie/budget-450-millions")
    assert result.ok is True
    assert result.charset == "windows-1252"
    assert result.charset_source == "meta"
    assert result.title is not None and "€" in result.title and "œ" in result.title
    assert result.meta_description is not None and "“Transition 2030”" in result.meta_description
    assert result.body is not None
    assert "450 millions d\u2019€ — une enveloppe placée au cœur" in result.body
    assert "\u2018l\u2019investissement ciblé\u2019" in result.body


@pytest.mark.parametrize(
    "label",
    [
        "iso-8859-1",
        "ISO-8859-1",
        "iso8859-1",
        "latin-1",
        "latin1",
        "l1",
        "csisolatin1",
        "iso_8859-1",
    ],
)
def test_iso8859_1_aliases_decode_as_windows1252(label: str) -> None:
    """All ISO-8859-1 label aliases map to windows-1252 via both HTTP and meta headers."""
    assert normalize_charset_label(label) == "windows-1252"
    sample = "<html><body><p>Prix: 25 € — «cœur» “test”</p></body></html>".encode("cp1252")
    decoded = decode_html(sample, http_charset=label)
    assert decoded.charset == "windows-1252"
    assert decoded.source == "http"
    assert "25 € — «cœur» “test”" in decoded.text


def test_d3_charset_precedence_http_over_meta() -> None:
    """Explicit http_charset wins over conflicting <meta charset> (D3)."""
    html = (
        '<html><head><meta charset="iso-8859-1"></head><body><p>Café — résumé €</p></body></html>'
    ).encode()
    decoded = decode_html(html, http_charset="utf-8")
    assert decoded.charset == "utf-8"
    assert decoded.source == "http"
    assert "Café — résumé €" in decoded.text


def test_d3_charset_precedence_meta_over_charset_normalizer() -> None:
    """HTML <meta> charset wins over charset-normalizer when http_charset is absent (D3)."""
    html = (
        '<html><head><meta content="text/html; charset=ISO-8859-1" http-equiv="Content-Type">'
        "</head><body><p>€ “hello” — cœur</p></body></html>"
    ).encode("cp1252")
    assert scan_meta_charset(html) == "windows-1252"
    decoded = decode_html(html)
    assert decoded.charset == "windows-1252"
    assert decoded.source == "meta"
    assert "€ “hello” — cœur" in decoded.text


def test_d3_charset_normalizer_fallback() -> None:
    """charset-normalizer decodes UTF-8/CP1252 pages lacking both HTTP and meta charsets."""
    text = (
        "<html><body><p>"
        "L'énergie éolienne et solaire progresse rapidement en Europe grâce aux "
        "investissements dans les réseaux électriques et le stockage par batteries."
        "</p></body></html>"
    )
    decoded = decode_html(text.encode("utf-8"))
    assert decoded.charset == "utf-8"
    assert decoded.source == "charset_normalizer"
    assert "L'énergie éolienne" in decoded.text


def test_utf8_bom_stripped_cleanly() -> None:
    """UTF-8 BOM is stripped when decoding."""
    raw = b"\xef\xbb\xbf<html><body><p>Hello BOM</p></body></html>"
    decoded = decode_html(raw, http_charset="utf-8")
    assert decoded.charset == "utf-8"
    assert not decoded.text.startswith("\ufeff")
    assert decoded.text.startswith("<html>")


@pytest.mark.parametrize(
    "bad_bytes",
    [
        b"",
        b"   \n\t  ",
        b"\x00\x01\x02\x03\xff\xfe\x80\x81" * 16,
        bytes(range(256)),
        b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n",
        b"\xff\xfe\xfd\x81\x8d\x8f",
        ("<html><body>" + ("\ufffd" * 30) + "</body></html>").encode("utf-8"),
    ],
)
def test_encoding_failure_produces_encoding_error_reason(bad_bytes: bytes) -> None:
    """Empty, binary, or un-decodable payloads produce InvalidReason.ENCODING_ERROR (AC #5)."""
    with pytest.raises(EncodingError) as exc_info:
        decode_html(bad_bytes)
    assert exc_info.value.reason == InvalidReason.ENCODING_ERROR

    result = extract_article(bad_bytes, url="https://www.example.com/article")
    assert result.ok is False
    assert result.status == "invalid"
    assert result.invalid_reason == InvalidReason.ENCODING_ERROR
    assert result.filtered_reason is None
    assert result.body is None


def test_short_body_returns_body_too_short_filtered_reason() -> None:
    """Body with 0 < len < 200 chars returns FilteredReason.BODY_TOO_SHORT, not an error (AC #4)."""
    short_paragraph = "This brief breaking news update has fewer than two hundred characters."
    assert 0 < len(short_paragraph) < MIN_BODY_CHARS

    html = f"""<!doctype html>
<html lang="en">
<head>
  <title>Short Flash Update</title>
  <meta name="description" content="Brief publisher meta description.">
  <meta property="article:published_time" content="2026-11-28T12:00:00Z">
  <link rel="canonical" href="https://www.bbc.co.uk/news/flash-1">
</head>
<body>
  <article><p>{short_paragraph}</p></article>
</body>
</html>""".encode()

    result = extract_article(html, url="https://www.bbc.co.uk/news/flash-1")
    assert result.ok is False
    assert result.status == "filtered"
    assert result.filtered_reason == FilteredReason.BODY_TOO_SHORT
    assert result.invalid_reason is None
    assert result.body is None
    assert result.content_hash is None
    assert 0 < result.body_length < MIN_BODY_CHARS
    # Metadata from <head> is still preserved for Phase 2 without storing the short body.
    assert result.title == "Short Flash Update"
    assert result.meta_description == "Brief publisher meta description."
    assert result.canonical_url == "https://www.bbc.co.uk/news/flash-1"
    assert result.published_at == datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    assert result.published_at_source == "html_meta"


def test_body_at_exact_min_threshold_is_extracted() -> None:
    """A body of exactly 200 characters meets MIN_BODY_CHARS and is stored."""
    sentence = "A" * 199 + "."
    assert len(sentence) == MIN_BODY_CHARS
    html = f"<html><body><article><p>{sentence}</p></article></body></html>".encode()

    result = extract_article(html, url="https://www.example.com/exact-200")
    assert result.ok is True
    assert result.status == "extracted"
    assert result.filtered_reason is None
    assert result.invalid_reason is None
    assert result.body == sentence
    assert result.body_length == MIN_BODY_CHARS
    assert result.content_hash == compute_body_content_hash(sentence)


@pytest.mark.parametrize(
    "empty_html",
    [
        b"<html><head><title>Only Head</title></head><body></body></html>",
        b"<html><body><script>window.x = 1;</script><style>.a{color:red}</style></body></html>",
        b"<html><body><div>   </div><!-- comment --></body></html>",
        "   ",
    ],
)
def test_empty_extraction_produces_empty_extraction_reason(empty_html: bytes | str) -> None:
    """Pages with zero extractable body produce InvalidReason.EMPTY_EXTRACTION (AC #5)."""
    result = extract_article(empty_html, url="https://www.example.com/empty")
    assert result.ok is False
    assert result.status == "invalid"
    assert result.invalid_reason == InvalidReason.EMPTY_EXTRACTION
    assert result.filtered_reason is None
    assert result.body is None
    assert result.body_length == 0
    assert result.content_hash is None


def test_body_is_never_used_as_meta_description() -> None:
    """When meta/og/twitter descriptions are absent, meta_description stays None (D4)."""
    body_para = (
        "Long enough article body paragraph explaining European monetary policy and "
        "industrial output trends across major manufacturing hubs in France and Germany "
        "throughout the fourth quarter of the current fiscal year."
    )
    assert len(body_para) >= MIN_BODY_CHARS
    html = f"""<!doctype html>
<html lang="en">
<head><title>No Description Meta Tag</title></head>
<body><main><article><p>{body_para}</p></article></main></body>
</html>""".encode()

    result = extract_article(html, url="https://www.example.com/no-desc")
    assert result.ok is True
    assert result.body is not None
    assert result.meta_description is None


def test_metadata_jsonld_ignores_organization_and_parses_time_tag() -> None:
    """Non-article JSON-LD nodes do not pollute dates; <time datetime> acts as html_meta."""
    html = """<!doctype html>
<html lang="en">
<head>
  <title>Fallback Title</title>
  <script type="application/ld+json">
  {
    "@context": "https://schema.org",
    "@type": "Organization",
    "name": "Wrong Org Name",
    "datePublished": "1990-01-01T00:00:00Z"
  }
  </script>
</head>
<body>
  <article>
    <time datetime="Sun, 29 Nov 2026 08:15:00 GMT">Nov 29</time>
    <p>Paragraph text here.</p>
  </article>
</body>
</html>"""
    meta = extract_html_metadata(html, base_url="https://www.example.com/a/b")
    assert meta.title == "Fallback Title"
    assert meta.published_at == datetime(2026, 11, 29, 8, 15, tzinfo=UTC)
    assert meta.published_at_source == "html_meta"


def test_date_and_lang_normalization_helpers() -> None:
    """Date and language normalization handle edge cases deterministically."""
    assert parse_html_datetime("2026-11-28") == datetime(2026, 11, 28, 0, 0, tzinfo=UTC)
    assert parse_html_datetime("2026-11-28T10:30:00+0200") == datetime(
        2026, 11, 28, 8, 30, tzinfo=UTC
    )
    assert parse_html_datetime("not-a-date") is None

    assert normalize_declared_lang("fr-FR") == "fr"
    assert normalize_declared_lang("en_GB") == "en"
    assert normalize_declared_lang("de-DE, en-US") == "de"
    assert normalize_declared_lang("und") is None
    assert normalize_declared_lang("") is None
