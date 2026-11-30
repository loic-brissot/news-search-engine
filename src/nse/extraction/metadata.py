"""Structured HTML metadata, JSON-LD, date, canonical URL, and language extraction."""

from __future__ import annotations

import html as html_lib
import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from typing import Any, Literal
from urllib.parse import urljoin, urlsplit

from lxml import etree
from lxml import html as lxml_html

type HtmlPublishedAtSource = Literal["jsonld", "html_meta"]

_XML_DECL_RE = re.compile(r"^\s*<\?xml\b[^>]*\?>\s*", re.IGNORECASE)
_JSON_COMMENT_RE = re.compile(r"^\s*(?:<!--|/\*<!\[CDATA\[\*/)|(?:-->|/\*\]\]>\*/)\s*$")
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TZ_COMPACT_RE = re.compile(r"([+-]\d{2})(\d{2})$")
_PRIMARY_LANG_RE = re.compile(r"^[a-z]{2,3}$")
_IGNORED_LANG_CODES: frozenset[str] = frozenset({"und", "mul", "zxx", "mis"})

_ARTICLE_LD_TYPES: frozenset[str] = frozenset(
    {
        "newsarticle",
        "reportagenewsarticle",
        "analysisnewsarticle",
        "opinionnewsarticle",
        "reviewnewsarticle",
        "backgroundnewsarticle",
        "liveblogposting",
        "article",
        "blogposting",
        "scholarlyarticle",
        "techarticle",
    }
)
_WEBPAGE_LD_TYPES: frozenset[str] = frozenset(
    {
        "webpage",
        "itempage",
        "collectionpage",
    }
)

_PUBLISHED_META_NAMES: tuple[str, ...] = (
    "article:published_time",
    "og:published_time",
    "pubdate",
    "publishdate",
    "publish-date",
    "publication_date",
    "sailthru.date",
    "parsely-pub-date",
    "cxenseparse:recs:publishtime",
    "date",
    "dc.date.issued",
    "dcterms.issued",
    "dcterms.created",
    "dc.date",
)

_UPDATED_META_NAMES: tuple[str, ...] = (
    "article:modified_time",
    "og:updated_time",
    "dcterms.modified",
    "lastmod",
    "last-modified",
)


@dataclass(frozen=True, slots=True)
class HtmlMetadata:
    """Structured metadata extracted from HTML `<head>`, `<meta>`, `<link>`, and JSON-LD."""

    title: str | None = None
    published_at: datetime | None = None
    published_at_source: HtmlPublishedAtSource | None = None
    updated_at: datetime | None = None
    canonical_url: str | None = None
    meta_description: str | None = None
    declared_lang: str | None = None
    categories: tuple[str, ...] = ()


def clean_text(value: str | None) -> str | None:
    """Collapse internal and surrounding whitespace, returning None when empty."""
    if value is None:
        return None
    cleaned = " ".join(value.split())
    return cleaned or None


def normalize_declared_lang(raw_lang: str | None) -> str | None:
    """Normalize a declared HTML/OG/HTTP language tag to lowercase ISO-639-1/2 primary subtag."""
    if raw_lang is None:
        return None
    # Content-Language can contain comma-separated lists (e.g., "fr-FR, en-US")
    first_token = raw_lang.split(",")[0].strip().lower()
    if not first_token:
        return None
    primary = re.split(r"[-_]", first_token, maxsplit=1)[0]
    if not _PRIMARY_LANG_RE.fullmatch(primary) or primary in _IGNORED_LANG_CODES:
        return None
    return primary


def parse_html_datetime(raw_value: str | None) -> datetime | None:
    """Parse an ISO-8601 or RFC-2822 timestamp into a timezone-aware UTC `datetime`."""
    cleaned = clean_text(raw_value)
    if cleaned is None:
        return None

    # Date-only string YYYY-MM-DD -> midnight UTC
    if _DATE_ONLY_RE.fullmatch(cleaned):
        try:
            parsed_date = date.fromisoformat(cleaned)
        except ValueError:
            return None
        return datetime(parsed_date.year, parsed_date.month, parsed_date.day, tzinfo=UTC)

    iso_candidate = cleaned
    if iso_candidate.endswith(("z", "Z")):
        iso_candidate = f"{iso_candidate[:-1]}+00:00"
    else:
        iso_candidate = _TZ_COMPACT_RE.sub(r"\1:\2", iso_candidate)

    try:
        dt = datetime.fromisoformat(iso_candidate)
    except ValueError:
        dt = None

    if dt is None:
        try:
            dt = parsedate_to_datetime(cleaned)
        except (TypeError, ValueError):
            return None

    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def parse_html_tree(html_text: str) -> lxml_html.HtmlElement | None:
    """Parse decoded HTML unicode text into an `lxml.html.HtmlElement` tree."""
    stripped = _XML_DECL_RE.sub("", html_text).strip()
    if not stripped:
        return None
    try:
        return lxml_html.fromstring(stripped)
    except (etree.ParserError, ValueError):
        return None


def _normalize_ld_types(raw_type: Any) -> set[str]:
    types: set[str] = set()
    items = raw_type if isinstance(raw_type, list) else [raw_type]
    for item in items:
        if not isinstance(item, str):
            continue
        cleaned = item.strip().lower()
        if cleaned.startswith("http://schema.org/"):
            cleaned = cleaned.removeprefix("http://schema.org/")
        elif cleaned.startswith("https://schema.org/"):
            cleaned = cleaned.removeprefix("https://schema.org/")
        elif "/" in cleaned:
            cleaned = cleaned.rsplit("/", 1)[-1]
        if cleaned:
            types.add(cleaned)
    return types


def _collect_jsonld_nodes(payload: Any, out: list[dict[str, Any]]) -> None:
    if isinstance(payload, dict):
        graph = payload.get("@graph")
        if isinstance(graph, list):
            for item in graph:
                _collect_jsonld_nodes(item, out)
        if "@type" in payload or "headline" in payload or "datePublished" in payload:
            out.append(payload)
    elif isinstance(payload, list):
        for item in payload:
            _collect_jsonld_nodes(item, out)


def _extract_prioritized_jsonld_nodes(tree: lxml_html.HtmlElement) -> list[dict[str, Any]]:
    """Extract JSON-LD nodes ordered by article specificity (Article > WebPage)."""
    raw_nodes: list[dict[str, Any]] = []
    for script in tree.xpath("//script"):
        script_type = (script.get("type") or "").split(";")[0].strip().lower()
        if script_type != "application/ld+json":
            continue
        raw_text = script.text or "".join(script.itertext())
        cleaned = _JSON_COMMENT_RE.sub("", raw_text).strip()
        if not cleaned:
            continue
        try:
            parsed = json.loads(cleaned)
        except json.JSONDecodeError:
            continue
        _collect_jsonld_nodes(parsed, raw_nodes)

    article_nodes: list[dict[str, Any]] = []
    webpage_nodes: list[dict[str, Any]] = []
    untyped_article_like: list[dict[str, Any]] = []

    for node in raw_nodes:
        types = _normalize_ld_types(node.get("@type"))
        if types & _ARTICLE_LD_TYPES:
            article_nodes.append(node)
        elif types & _WEBPAGE_LD_TYPES:
            webpage_nodes.append(node)
        elif not types and ("headline" in node or "datePublished" in node):
            untyped_article_like.append(node)

    return [*article_nodes, *untyped_article_like, *webpage_nodes]


def _jsonld_string(node: dict[str, Any], key: str) -> str | None:
    value = node.get(key)
    if isinstance(value, str):
        return clean_text(html_lib.unescape(value))
    if isinstance(value, dict):
        # Some publishers wrap language or text as {"@value": "..."} or {"name": "..."}
        inner = value.get("@value") or value.get("name")
        if isinstance(inner, str):
            return clean_text(html_lib.unescape(inner))
    return None


def _jsonld_string_list(node: dict[str, Any], key: str) -> list[str]:
    value = node.get(key)
    if isinstance(value, str):
        cleaned = clean_text(html_lib.unescape(value))
        return [cleaned] if cleaned else []
    if isinstance(value, list):
        items: list[str] = []
        for entry in value:
            if isinstance(entry, str):
                cleaned = clean_text(html_lib.unescape(entry))
                if cleaned:
                    items.append(cleaned)
        return items
    return []


def _collect_meta_map(tree: lxml_html.HtmlElement) -> dict[str, list[str]]:
    """Build a lowercased lookup mapping from meta property/name/http-equiv to contents."""
    meta_map: dict[str, list[str]] = {}
    for meta in tree.xpath("//meta"):
        content = clean_text(meta.get("content"))
        if content is None:
            continue
        for attr in ("property", "name", "http-equiv"):
            key_raw = meta.get(attr)
            if key_raw:
                key = key_raw.strip().lower()
                if key:
                    meta_map.setdefault(key, []).append(content)
    return meta_map


def _first_meta(meta_map: dict[str, list[str]], keys: Iterable[str]) -> str | None:
    for key in keys:
        values = meta_map.get(key)
        if values:
            return values[0]
    return None


def _extract_canonical_url(tree: lxml_html.HtmlElement, *, base_url: str | None) -> str | None:
    for link in tree.xpath("//link"):
        rel = (link.get("rel") or "").lower().split()
        if "canonical" not in rel:
            continue
        href = clean_text(link.get("href"))
        if href is None:
            continue
        resolved = urljoin(base_url, href) if base_url else href
        parsed = urlsplit(resolved)
        if parsed.scheme.lower() in {"http", "https"} and parsed.netloc:
            return resolved
    return None


def _extract_time_tag_datetime(tree: lxml_html.HtmlElement) -> datetime | None:
    # Prefer <time datetime> inside <article>, then anywhere in the document.
    for xpath_expr in ("//article//time[@datetime]", "//time[@datetime]"):
        for elem in tree.xpath(xpath_expr):
            dt = parse_html_datetime(elem.get("datetime"))
            if dt is not None:
                return dt
    return None


def extract_html_metadata(
    html_text: str,
    *,
    base_url: str | None = None,
    tree: lxml_html.HtmlElement | None = None,
) -> HtmlMetadata:
    """Extract structured title, dates, canonical URL, description, lang, and categories."""
    parsed_tree = tree if tree is not None else parse_html_tree(html_text)
    if parsed_tree is None:
        return HtmlMetadata()

    meta_map = _collect_meta_map(parsed_tree)
    ld_nodes = _extract_prioritized_jsonld_nodes(parsed_tree)

    # Title: og:title -> JSON-LD headline -> twitter:title -> <title>
    title = _first_meta(meta_map, ("og:title",))
    if title is None:
        for node in ld_nodes:
            title = _jsonld_string(node, "headline")
            if title is not None:
                break
        if title is None:
            for node in ld_nodes:
                if _normalize_ld_types(node.get("@type")) & _ARTICLE_LD_TYPES:
                    title = _jsonld_string(node, "name")
                    if title is not None:
                        break
    if title is None:
        title = _first_meta(meta_map, ("twitter:title",))
    if title is None:
        title_elems = parsed_tree.xpath("//title")
        if title_elems:
            title = clean_text("".join(title_elems[0].itertext()))

    # Published date: JSON-LD datePublished -> HTML meta tags -> <time datetime>
    published_at: datetime | None = None
    published_at_source: HtmlPublishedAtSource | None = None

    for node in ld_nodes:
        raw_pub = _jsonld_string(node, "datePublished")
        dt = parse_html_datetime(raw_pub)
        if dt is not None:
            published_at = dt
            published_at_source = "jsonld"
            break

    if published_at is None:
        for meta_key in _PUBLISHED_META_NAMES:
            for candidate in meta_map.get(meta_key, ()):
                dt = parse_html_datetime(candidate)
                if dt is not None:
                    published_at = dt
                    published_at_source = "html_meta"
                    break
            if published_at is not None:
                break

    if published_at is None:
        dt = _extract_time_tag_datetime(parsed_tree)
        if dt is not None:
            published_at = dt
            published_at_source = "html_meta"

    # Updated date: JSON-LD dateModified -> HTML meta tags
    updated_at: datetime | None = None
    for node in ld_nodes:
        raw_mod = _jsonld_string(node, "dateModified")
        dt = parse_html_datetime(raw_mod)
        if dt is not None:
            updated_at = dt
            break

    if updated_at is None:
        for meta_key in _UPDATED_META_NAMES:
            for candidate in meta_map.get(meta_key, ()):
                dt = parse_html_datetime(candidate)
                if dt is not None:
                    updated_at = dt
                    break
            if updated_at is not None:
                break

    canonical_url = _extract_canonical_url(parsed_tree, base_url=base_url)

    # Publisher-authored meta description only (D4: NEVER derived from body)
    meta_description = _first_meta(
        meta_map,
        ("description", "og:description", "twitter:description"),
    )

    # Declared language: <html lang> -> og:locale -> content-language -> JSON-LD inLanguage
    declared_lang = normalize_declared_lang(parsed_tree.get("lang"))
    if declared_lang is None:
        declared_lang = normalize_declared_lang(
            _first_meta(meta_map, ("og:locale", "content-language", "language"))
        )
    if declared_lang is None:
        for node in ld_nodes:
            declared_lang = normalize_declared_lang(_jsonld_string(node, "inLanguage"))
            if declared_lang is not None:
                break

    # Categories / section: article:section + JSON-LD articleSection
    categories: list[str] = []
    seen_cats: set[str] = set()
    for val in meta_map.get("article:section", ()):
        if val not in seen_cats:
            seen_cats.add(val)
            categories.append(val)
    for node in ld_nodes:
        for val in _jsonld_string_list(node, "articleSection"):
            if val not in seen_cats:
                seen_cats.add(val)
                categories.append(val)

    return HtmlMetadata(
        title=title,
        published_at=published_at,
        published_at_source=published_at_source,
        updated_at=updated_at,
        canonical_url=canonical_url,
        meta_description=meta_description,
        declared_lang=declared_lang,
        categories=tuple(categories),
    )
