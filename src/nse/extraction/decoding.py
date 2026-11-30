"""D3 charset decoding and HTML metadata extraction helpers (D3, D4, D8)."""

from __future__ import annotations

import codecs
import re
from dataclasses import dataclass
from typing import Literal

from charset_normalizer import from_bytes

from nse.contracts.reasons import InvalidReason

type CharsetSource = Literal["http", "meta", "charset_normalizer"]

_HEAD_SCAN_BYTES = 16_384
_MAX_CONTROL_CHAR_RATIO = 0.05
_MAX_REPLACEMENT_CHAR_RATIO = 0.05

_ISO_8859_1_ALIASES: frozenset[str] = frozenset(
    {
        "iso-8859-1",
        "iso8859-1",
        "iso_8859-1",
        "iso_8859_1",
        "latin-1",
        "latin1",
        "l1",
        "csisolatin1",
        "iso-ir-100",
        "cp819",
        "ibm819",
        "iso8859_1",
    }
)

_WINDOWS_1252_ALIASES: frozenset[str] = frozenset(
    {
        "windows-1252",
        "windows_1252",
        "cp1252",
        "x-cp1252",
    }
)

_UTF8_ALIASES: frozenset[str] = frozenset(
    {
        "utf-8",
        "utf8",
        "utf_8",
        "unicode-1-1-utf-8",
    }
)

_UTF16_ALIASES: frozenset[str] = frozenset(
    {
        "utf-16",
        "utf16",
        "utf_16",
        "utf-16le",
        "utf-16-le",
        "utf_16_le",
        "utf-16be",
        "utf-16-be",
        "utf_16_be",
    }
)

_UTF32_ALIASES: frozenset[str] = frozenset(
    {
        "utf-32",
        "utf32",
        "utf_32",
        "utf-32le",
        "utf-32-le",
        "utf_32_le",
        "utf-32be",
        "utf-32-be",
        "utf_32_be",
    }
)

_BINARY_MAGIC_PREFIXES: tuple[bytes, ...] = (
    b"%PDF-",
    b"\x89PNG\r\n\x1a\n",
    b"\x1f\x8b\x08",  # gzip
    b"PK\x03\x04",  # zip
    b"\xff\xd8\xff",  # jpeg
    b"GIF87a",
    b"GIF89a",
)

# Match <meta ...> tags inside the raw HTML head bytes.
_META_TAG_RE = re.compile(rb"<meta\b[^>]*>", re.IGNORECASE | re.DOTALL)
_META_CHARSET_RE = re.compile(
    rb"""\bcharset\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s"'/>;]+))""",
    re.IGNORECASE,
)
_META_HTTP_EQUIV_RE = re.compile(
    rb"""\bhttp-equiv\s*=\s*(?:"content-type"|'content-type'|content-type\b)""",
    re.IGNORECASE,
)
_META_CONTENT_RE = re.compile(
    rb"""\bcontent\s*=\s*(?:"([^"]+)"|'([^']+)'|([^\s"'/>]+))""",
    re.IGNORECASE,
)


class EncodingError(ValueError):
    """Raised when raw HTML bytes cannot be cleanly decoded into text."""

    reason: InvalidReason = InvalidReason.ENCODING_ERROR

    def __init__(self, message: str) -> None:
        super().__init__(message)


@dataclass(frozen=True, slots=True)
class DecodedHtml:
    """Decoded HTML text along with the winning charset and D3 source."""

    text: str
    charset: str
    source: CharsetSource


def normalize_charset_label(label: str | None) -> str | None:
    """Normalize a charset label, mapping ISO-8859-1 aliases to `windows-1252` (AC #2)."""
    if label is None:
        return None
    cleaned = label.strip().strip('"').strip("'").lower()
    if not cleaned:
        return None

    if cleaned in _ISO_8859_1_ALIASES or cleaned in _WINDOWS_1252_ALIASES:
        return "windows-1252"
    if cleaned in _UTF8_ALIASES:
        return "utf-8"

    try:
        codec_name = codecs.lookup(cleaned).name
    except LookupError:
        return cleaned

    if codec_name == "iso8859-1":
        return "windows-1252"
    if codec_name == "cp1252":
        return "windows-1252"
    if codec_name == "utf-8":
        return "utf-8"
    return cleaned


def _python_codec_for(normalized_charset: str) -> str:
    """Return the Python codec name for a normalized charset label."""
    if normalized_charset == "windows-1252":
        return "cp1252"
    return normalized_charset


def scan_meta_charset(raw_bytes: bytes) -> str | None:
    """Scan `<meta charset>` or `<meta http-equiv="Content-Type">` from raw HTML head bytes."""
    if not raw_bytes:
        return None
    head_bytes = raw_bytes[:_HEAD_SCAN_BYTES]

    for tag_match in _META_TAG_RE.finditer(head_bytes):
        tag_bytes = tag_match.group(0)
        charset_match = _META_CHARSET_RE.search(tag_bytes)
        if charset_match is not None:
            raw_val = next((g for g in charset_match.groups() if g is not None), b"")
            decoded_val = raw_val.decode("ascii", errors="ignore").strip()
            if decoded_val:
                return normalize_charset_label(decoded_val)

        if _META_HTTP_EQUIV_RE.search(tag_bytes) is not None:
            content_match = _META_CONTENT_RE.search(tag_bytes)
            if content_match is not None:
                raw_content = next((g for g in content_match.groups() if g is not None), b"")
                inner = _META_CHARSET_RE.search(raw_content)
                if inner is not None:
                    raw_val = next((g for g in inner.groups() if g is not None), b"")
                    decoded_val = raw_val.decode("ascii", errors="ignore").strip()
                    if decoded_val:
                        return normalize_charset_label(decoded_val)

    return None


def _has_utf16_or_utf32_bom(raw_bytes: bytes) -> bool:
    if raw_bytes.startswith((b"\xff\xfe\x00\x00", b"\x00\x00\xfe\xff")):
        return len(raw_bytes) >= 8 and len(raw_bytes) % 4 == 0
    if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")):
        # Real UTF-16 HTML contains ASCII tags/spaces, so one byte of each pair is 0x00.
        payload = raw_bytes[2:258]
        return len(raw_bytes) >= 6 and len(raw_bytes) % 2 == 0 and b"\x00" in payload
    return False


def _is_multibyte_unicode_label(label: str | None) -> bool:
    if label is None:
        return False
    lowered = label.lower()
    return lowered in _UTF16_ALIASES or lowered in _UTF32_ALIASES


def _looks_binary(raw_bytes: bytes, *, http_charset: str | None) -> bool:
    if any(raw_bytes.startswith(prefix) for prefix in _BINARY_MAGIC_PREFIXES):
        return True
    if _has_utf16_or_utf32_bom(raw_bytes) or _is_multibyte_unicode_label(http_charset):
        return False
    return raw_bytes.count(b"\x00") > 0


def _validate_decoded_text(text: str) -> bool:
    """Return True when decoded text looks like valid textual content."""
    if not text or not text.strip():
        return False
    total = len(text)
    if "\x00" in text:
        return False
    replacement_count = text.count("\ufffd")
    if replacement_count > 0 and (replacement_count / total) > _MAX_REPLACEMENT_CHAR_RATIO:
        return False

    ctrl_count = 0
    for ch in text:
        code = ord(ch)
        if (code < 32 and ch not in "\t\n\r\f") or (0x7F <= code <= 0x9F):
            ctrl_count += 1
    return (ctrl_count / total) <= _MAX_CONTROL_CHAR_RATIO


def _try_strict_decode(raw_bytes: bytes, normalized_charset: str) -> str | None:
    """Decode `raw_bytes` strictly using `normalized_charset`, returning None on failure."""
    codec_name = _python_codec_for(normalized_charset)
    if codec_name == "utf-8" and raw_bytes.startswith(b"\xef\xbb\xbf"):
        codec_name = "utf-8-sig"
    try:
        codecs.lookup(codec_name)
        text = raw_bytes.decode(codec_name, errors="strict")
    except (LookupError, UnicodeDecodeError):
        return None
    if not _validate_decoded_text(text):
        return None
    return text


def decode_html(
    raw_bytes: bytes,
    *,
    http_charset: str | None = None,
) -> DecodedHtml:
    """Decode HTML bytes using the D3 charset precedence order.

    Precedence:
    1. Explicit `http_charset` (from HTTP `Content-Type` header)
    2. HTML `<meta charset="...">` or `<meta http-equiv="Content-Type" ...>`
    3. `charset-normalizer` (`from_bytes`)

    Any label resolving to ISO-8859-1 is decoded as `windows-1252` (WHATWG).
    Raises `EncodingError` (`InvalidReason.ENCODING_ERROR`) when bytes are empty,
    binary, or un-decodable.
    """
    if not isinstance(raw_bytes, bytes) or not raw_bytes or not raw_bytes.strip():
        raise EncodingError("Cannot decode empty HTML byte payload")

    if _looks_binary(raw_bytes, http_charset=http_charset):
        raise EncodingError("Payload appears to be binary rather than HTML text")

    # 1. Explicit HTTP Content-Type charset
    normalized_http = normalize_charset_label(http_charset)
    if normalized_http is not None:
        decoded = _try_strict_decode(raw_bytes, normalized_http)
        if decoded is not None:
            return DecodedHtml(text=decoded, charset=normalized_http, source="http")

    # 2. HTML <meta> charset from head bytes
    meta_charset = scan_meta_charset(raw_bytes)
    if meta_charset is not None and meta_charset != normalized_http:
        decoded = _try_strict_decode(raw_bytes, meta_charset)
        if decoded is not None:
            return DecodedHtml(text=decoded, charset=meta_charset, source="meta")

    # 3. charset-normalizer fallback
    matches = from_bytes(raw_bytes)
    best = matches.best()
    if best is not None:
        detected = normalize_charset_label(best.encoding)
        if detected is not None and not (
            _is_multibyte_unicode_label(detected)
            and not _has_utf16_or_utf32_bom(raw_bytes)
            and not _is_multibyte_unicode_label(http_charset)
        ):
            decoded = _try_strict_decode(raw_bytes, detected)
            if decoded is not None:
                return DecodedHtml(
                    text=decoded,
                    charset=detected,
                    source="charset_normalizer",
                )

    raise EncodingError("Unable to decode HTML bytes across D3 charset candidates")
