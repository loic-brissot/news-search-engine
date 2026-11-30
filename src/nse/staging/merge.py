"""Pure §4.3 field merge rules for Phase 1, Phase 2, and backfill snapshots (D4, D7, D14)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Literal

from nse.contracts.snapshots import (
    ContentQuality,
    EmbeddingInput,
    IngestPath,
    LangSource,
    PublishedAtSource,
    StagedArticleUpsert,
    SummarySource,
    UrlAliasInput,
)
from nse.embeddings.e5 import DEFAULT_MAX_BODY_TOKENS, PassageText, build_passage_text
from nse.extraction.extractor import MIN_BODY_CHARS, normalize_body_text
from nse.staging.keys import coerce_utc_datetime
from nse.staging.phase2_outbox import compute_body_content_hash
from nse.urls.normalize import InvalidUrlError, extract_url_host, normalize_url

type SourceKind = Literal["feed", "html", "backfill"]

MAX_SUMMARY_CHARS: int = 200
FUTURE_DATE_TOLERANCE: timedelta = timedelta(hours=1)

SUMMARY_SOURCE_PRECEDENCE: dict[SummarySource, int] = {
    "rss": 3,
    "meta_description": 2,
    "none": 1,
}

PUBLISHED_AT_SOURCE_PRECEDENCE: dict[PublishedAtSource, int] = {
    "jsonld": 5,
    "html_meta": 4,
    "feed": 3,
    "warc_date": 2,
    "first_seen": 1,
}

LANG_SOURCE_PRECEDENCE: dict[LangSource, int] = {
    "detected": 3,
    "declared": 2,
    "seed": 1,
}


@dataclass(frozen=True, slots=True)
class IncomingArticleFields:
    """Incoming candidate fields from feed, Phase 2 HTML, or CC-NEWS backfill."""

    source_kind: SourceKind
    ingest_path: IngestPath
    source_id: str
    raw_url: str
    bronze_pointer: str
    staged_at: datetime
    pipeline_version: str
    article_id: str | None = None
    published_day: date | None = None
    first_seen_at: datetime | None = None
    fetched_at: datetime | None = None
    feed_bronze_pointer: str | None = None
    final_url: str | None = None
    canonical_url: str | None = None
    feed_guid: str | None = None
    categories: tuple[str, ...] = ()
    title: str | None = None
    summary: str | None = None
    summary_source: SummarySource = "none"
    published_at: datetime | None = None
    published_at_source: PublishedAtSource | None = None
    warc_date: datetime | None = None
    updated_at: datetime | None = None
    body_text: str | None = None
    content_hash: str | None = None
    tdm_reserved: bool = False
    lang: str | None = None
    lang_confidence: float = 0.0
    lang_source: LangSource = "seed"
    aliases: tuple[UrlAliasInput, ...] = ()


@dataclass(frozen=True, slots=True)
class MergedArticleFields:
    """Merged snapshot fields (without `version`) ready for embedding check and staging."""

    article_id: str
    published_day: date
    ingest_path: IngestPath
    source_id: str
    raw_url: str
    canonical_url: str | None
    url_host: str | None
    feed_guid: str | None
    categories: tuple[str, ...]
    lang: str
    lang_confidence: float
    lang_source: LangSource
    title: str
    summary: str | None
    summary_source: SummarySource
    published_at: datetime
    published_at_source: PublishedAtSource
    updated_at: datetime | None
    first_seen_at: datetime
    fetched_at: datetime | None
    staged_at: datetime
    content_quality: ContentQuality
    content_hash: str | None
    body_text: str | None
    tdm_reserved: bool
    bronze_pointer: str
    feed_bronze_pointer: str | None
    embedding_model: str
    embedding_input: EmbeddingInput
    passage_text: str
    needs_reembed: bool
    aliases: tuple[UrlAliasInput, ...]
    pipeline_version: str


def clean_optional_text(value: str | None) -> str | None:
    """Collapse internal/surrounding whitespace and return None if empty."""
    if value is None:
        return None
    cleaned = " ".join(value.split())
    return cleaned or None


def truncate_summary(
    summary: str | None,
    max_chars: int = MAX_SUMMARY_CHARS,
) -> str | None:
    """Normalize whitespace and truncate a publisher summary cleanly to `<= max_chars` (D4)."""
    if max_chars < 1:
        raise ValueError(f"max_chars must be >= 1, got {max_chars}")
    if summary is None:
        return None

    clean = " ".join(summary.split())
    if not clean:
        return None
    if len(clean) <= max_chars:
        return clean
    if max_chars == 1:
        return "…"

    budget = max_chars - 1  # reserve 1 char for trailing "…"
    if clean[budget] == " ":
        prefix = clean[:budget].rstrip(" ,;:-")
        if prefix:
            return f"{prefix}…"
        return f"{clean[:budget]}…"

    window = clean[:budget]
    cut = window.rfind(" ")
    if cut > 0:
        trimmed = window[:cut].rstrip(" ,;:-")
        if trimmed:
            return f"{trimmed}…"
        return f"{window[:cut]}…"

    return f"{window}…"


def merge_title(existing_title: str | None, incoming_title: str | None) -> str | None:
    """§4.3 title rule: keep existing non-empty; otherwise fill from incoming."""
    clean_existing = clean_optional_text(existing_title)
    if clean_existing is not None:
        return clean_existing
    return clean_optional_text(incoming_title)


def merge_summary(
    existing_summary: str | None,
    existing_source: SummarySource | None,
    incoming_summary: str | None,
    incoming_source: SummarySource,
    *,
    max_chars: int = MAX_SUMMARY_CHARS,
) -> tuple[str | None, SummarySource]:
    """§4.3 / D4 summary rule: `rss` > `meta_description` > `none`, never downgraded, <= 200 chars.

    The body is never a summary source. An `rss` summary is never replaced by
    `meta_description` or `none`.
    """
    clean_existing = truncate_summary(existing_summary, max_chars=max_chars)
    clean_incoming = truncate_summary(incoming_summary, max_chars=max_chars)

    eff_existing_src: SummarySource = (
        existing_source if (clean_existing is not None and existing_source is not None) else "none"
    )
    eff_incoming_src: SummarySource = incoming_source if clean_incoming is not None else "none"

    existing_rank = SUMMARY_SOURCE_PRECEDENCE[eff_existing_src] if clean_existing is not None else 0
    incoming_rank = SUMMARY_SOURCE_PRECEDENCE[eff_incoming_src] if clean_incoming is not None else 0

    if existing_rank > incoming_rank:
        return clean_existing, eff_existing_src
    if incoming_rank > existing_rank:
        return clean_incoming, eff_incoming_src
    if clean_incoming is not None:
        return clean_incoming, eff_incoming_src
    if clean_existing is not None:
        return clean_existing, eff_existing_src
    return None, "none"


def resolve_published_at(
    candidates: Sequence[tuple[datetime | None, PublishedAtSource]],
    *,
    reference_time: datetime,
    first_seen_at: datetime,
    future_tolerance: timedelta = FUTURE_DATE_TOLERANCE,
) -> tuple[datetime, PublishedAtSource]:
    """Choose `published_at` and its source per §4.3 / D8.

    Precedence: `jsonld` > `html_meta` > `feed` > `warc_date` > `first_seen`.
    Any candidate > `reference_time + future_tolerance` (1h) is rejected and falls
    to the next valid source in precedence order; `first_seen_at` is the ultimate fallback.
    """
    if future_tolerance < timedelta(0):
        raise ValueError(f"future_tolerance must be non-negative, got {future_tolerance!r}")

    ref_utc = coerce_utc_datetime(reference_time, field_name="reference_time")
    max_allowed = ref_utc + future_tolerance
    first_seen_utc = coerce_utc_datetime(first_seen_at, field_name="first_seen_at")

    best_rank = -1
    best_order = 0
    best_dt: datetime | None = None
    best_source: PublishedAtSource | None = None

    for idx, (raw_dt, source) in enumerate(candidates):
        if raw_dt is None:
            continue
        dt_utc = coerce_utc_datetime(raw_dt, field_name="published_at")
        if source != "first_seen" and dt_utc > max_allowed:
            continue
        rank = PUBLISHED_AT_SOURCE_PRECEDENCE[source]
        if rank > best_rank or (rank == best_rank and idx < best_order):
            best_rank = rank
            best_order = idx
            best_dt = dt_utc
            best_source = source

    if best_dt is not None and best_source is not None:
        return best_dt, best_source
    return first_seen_utc, "first_seen"


def merge_published_at(
    existing_at: datetime | None,
    existing_source: PublishedAtSource | None,
    incoming_at: datetime | None,
    incoming_source: PublishedAtSource | None,
    *,
    first_seen_at: datetime,
    reference_time: datetime,
    warc_date: datetime | None = None,
    future_tolerance: timedelta = FUTURE_DATE_TOLERANCE,
) -> tuple[datetime, PublishedAtSource]:
    """Merge existing and incoming `published_at` candidates with §4.3 precedence & 1h guard."""
    candidates: list[tuple[datetime | None, PublishedAtSource]] = []
    if incoming_at is not None and incoming_source is not None:
        candidates.append((incoming_at, incoming_source))
    if existing_at is not None and existing_source is not None:
        candidates.append((existing_at, existing_source))
    if warc_date is not None:
        candidates.append((warc_date, "warc_date"))
    candidates.append((first_seen_at, "first_seen"))
    return resolve_published_at(
        candidates,
        reference_time=reference_time,
        first_seen_at=first_seen_at,
        future_tolerance=future_tolerance,
    )


def merge_updated_at(
    existing_updated_at: datetime | None,
    incoming_updated_at: datetime | None,
    *,
    reference_time: datetime,
    future_tolerance: timedelta = FUTURE_DATE_TOLERANCE,
) -> datetime | None:
    """§4.3 updated_at rule: latest valid non-future-absurd timestamp."""
    ref_utc = coerce_utc_datetime(reference_time, field_name="reference_time")
    max_allowed = ref_utc + future_tolerance

    valid: list[datetime] = []
    for raw_dt in (existing_updated_at, incoming_updated_at):
        if raw_dt is None:
            continue
        dt_utc = coerce_utc_datetime(raw_dt, field_name="updated_at")
        if dt_utc <= max_allowed:
            valid.append(dt_utc)

    return max(valid) if valid else None


def _try_normalize_http_url(raw_url: str | None) -> str | None:
    cleaned = clean_optional_text(raw_url)
    if cleaned is None:
        return None
    try:
        return normalize_url(cleaned)
    except InvalidUrlError:
        return None


def merge_canonical_url(
    existing_canonical_url: str | None,
    *,
    source_kind: SourceKind,
    extracted_canonical_url: str | None = None,
    final_url: str | None = None,
) -> str | None:
    """§4.3 canonical_url rule: set by HTML sources (`rel=canonical`, else `final_url`)."""
    norm_existing = _try_normalize_http_url(existing_canonical_url)
    if source_kind == "feed":
        return norm_existing

    norm_rel = _try_normalize_http_url(extracted_canonical_url)
    if norm_rel is not None:
        return norm_rel

    norm_final = _try_normalize_http_url(final_url)
    if norm_final is not None:
        return norm_final

    return norm_existing


def merge_body_and_hash(
    existing_body: str | None,
    existing_hash: str | None,
    incoming_body: str | None,
    incoming_hash: str | None,
    *,
    tdm_reserved: bool = False,
    min_body_chars: int = MIN_BODY_CHARS,
) -> tuple[str | None, str | None]:
    """§4.3 / D4 body rule: store only if `len(body) >= 200` and `not tdm_reserved`."""
    if tdm_reserved:
        return None, None

    norm_incoming = normalize_body_text(incoming_body)
    if norm_incoming is not None and len(norm_incoming) >= min_body_chars:
        resolved_hash = clean_optional_text(incoming_hash) or compute_body_content_hash(
            norm_incoming
        )
        return norm_incoming, resolved_hash

    norm_existing = normalize_body_text(existing_body)
    if norm_existing is not None and len(norm_existing) >= min_body_chars:
        resolved_existing_hash = clean_optional_text(existing_hash) or compute_body_content_hash(
            norm_existing
        )
        return norm_existing, resolved_existing_hash

    return None, None


def merge_content_quality(
    existing_quality: ContentQuality | None,
    *,
    has_body: bool,
    has_summary: bool,
    tdm_reserved: bool = False,
) -> ContentQuality:
    """§4.3 content_quality rule: `max(existing, incoming)` (3 with body, 2 summary, 1 else)."""
    if tdm_reserved:
        return 2 if has_summary else 1
    computed: ContentQuality = 3 if has_body else (2 if has_summary else 1)
    if existing_quality is not None and existing_quality > computed:
        return existing_quality
    return computed


def merge_language(
    existing_lang: str | None,
    existing_confidence: float,
    existing_source: LangSource,
    incoming_lang: str | None,
    incoming_confidence: float,
    incoming_source: LangSource,
    *,
    prefer_incoming_on_tie: bool = False,
) -> tuple[str, float, LangSource]:
    """§4.3 lang* rule: highest confidence wins (`detected > declared > seed` tie-break)."""
    clean_existing = clean_optional_text(existing_lang)
    clean_incoming = clean_optional_text(incoming_lang)

    if clean_existing is None:
        if clean_incoming is None:
            raise ValueError("At least one of existing_lang or incoming_lang must be non-empty")
        return clean_incoming.lower(), incoming_confidence, incoming_source

    if clean_incoming is None:
        return clean_existing.lower(), existing_confidence, existing_source

    ex_key = (float(existing_confidence), LANG_SOURCE_PRECEDENCE[existing_source])
    in_key = (float(incoming_confidence), LANG_SOURCE_PRECEDENCE[incoming_source])

    if in_key > ex_key or (in_key == ex_key and prefer_incoming_on_tie):
        return clean_incoming.lower(), float(incoming_confidence), incoming_source
    return clean_existing.lower(), float(existing_confidence), existing_source


def merge_feed_guid(existing_feed_guid: str | None, incoming_feed_guid: str | None) -> str | None:
    """§4.3 feed_guid rule: keep existing feed value if set, else accept incoming."""
    clean_existing = clean_optional_text(existing_feed_guid)
    if clean_existing is not None:
        return clean_existing
    return clean_optional_text(incoming_feed_guid)


def _clean_categories(values: Sequence[str]) -> tuple[str, ...]:
    cleaned: list[str] = []
    seen: set[str] = set()
    for val in values:
        item = clean_optional_text(val)
        if item is not None and item not in seen:
            seen.add(item)
            cleaned.append(item)
    return tuple(cleaned)


def merge_categories(
    existing_categories: Sequence[str],
    incoming_categories: Sequence[str],
    *,
    incoming_is_feed: bool = False,
) -> tuple[str, ...]:
    """§4.3 categories rule: keep feed values; accept `article:section` when feed lacked them."""
    clean_existing = _clean_categories(existing_categories)
    clean_incoming = _clean_categories(incoming_categories)

    if incoming_is_feed and clean_incoming:
        return clean_incoming
    if clean_existing:
        return clean_existing
    return clean_incoming


def merge_aliases(
    existing_aliases: Sequence[UrlAliasInput],
    incoming_aliases: Sequence[UrlAliasInput],
) -> tuple[UrlAliasInput, ...]:
    """Merge URL aliases deduplicated by `alias_hash`, preserving order."""
    merged: list[UrlAliasInput] = []
    seen_hashes: set[str] = set()
    for alias in (*existing_aliases, *incoming_aliases):
        if alias.alias_hash in seen_hashes:
            continue
        seen_hashes.add(alias.alias_hash)
        merged.append(alias)
    return tuple(merged)


def should_recompute_embedding(
    existing: StagedArticleUpsert | None,
    *,
    title: str,
    summary: str | None,
    summary_source: SummarySource,
    body_text: str | None,
    embedding_model: str,
    max_body_tokens: int = DEFAULT_MAX_BODY_TOKENS,
) -> tuple[PassageText, bool]:
    """Determine passage text and whether embedding must be recomputed (D14, §4.3)."""
    new_passage = build_passage_text(
        title=title,
        summary=summary,
        body=body_text,
        max_body_tokens=max_body_tokens,
        summary_source=summary_source,
    )
    if existing is None:
        return new_passage, True

    old_passage = build_passage_text(
        title=existing.title,
        summary=existing.summary,
        body=existing.body_text,
        max_body_tokens=max_body_tokens,
        summary_source=existing.summary_source,
    )
    recompute = new_passage != old_passage or existing.embedding_model != embedding_model
    return new_passage, recompute


def merge_article_fields(
    existing: StagedArticleUpsert | None,
    incoming: IncomingArticleFields,
    *,
    embedding_model: str,
    reference_time: datetime | None = None,
    future_tolerance: timedelta = FUTURE_DATE_TOLERANCE,
    max_summary_chars: int = MAX_SUMMARY_CHARS,
    max_body_tokens: int = DEFAULT_MAX_BODY_TOKENS,
) -> MergedArticleFields:
    """Merge `incoming` onto the last `written` snapshot `existing` per §4.3."""
    staged_at = coerce_utc_datetime(incoming.staged_at, field_name="staged_at")

    if existing is not None:
        article_id = existing.article_id
        published_day = existing.published_day
        first_seen_at = existing.first_seen_at.astimezone(UTC)
        raw_url = existing.raw_url
        ingest_path = existing.ingest_path
        source_id = existing.source_id
        feed_bronze_pointer = existing.feed_bronze_pointer or incoming.feed_bronze_pointer
        fetched_at = (
            coerce_utc_datetime(incoming.fetched_at, field_name="fetched_at")
            if incoming.fetched_at is not None
            else (existing.fetched_at.astimezone(UTC) if existing.fetched_at is not None else None)
        )
    else:
        if not incoming.article_id:
            raise ValueError("incoming.article_id is required when existing snapshot is None")
        if incoming.first_seen_at is None:
            raise ValueError("incoming.first_seen_at is required when existing snapshot is None")
        article_id = incoming.article_id
        first_seen_at = coerce_utc_datetime(incoming.first_seen_at, field_name="first_seen_at")
        published_day = (
            incoming.published_day if incoming.published_day is not None else first_seen_at.date()
        )
        raw_url = normalize_url(incoming.raw_url)
        ingest_path = incoming.ingest_path
        source_id = incoming.source_id
        feed_bronze_pointer = incoming.feed_bronze_pointer
        fetched_at = (
            coerce_utc_datetime(incoming.fetched_at, field_name="fetched_at")
            if incoming.fetched_at is not None
            else None
        )

    if reference_time is not None:
        ref_utc = coerce_utc_datetime(reference_time, field_name="reference_time")
    elif incoming.warc_date is not None and ingest_path == "backfill":
        ref_utc = coerce_utc_datetime(incoming.warc_date, field_name="warc_date")
    else:
        ref_utc = staged_at

    merged_title = merge_title(
        existing.title if existing is not None else None,
        incoming.title,
    )
    if merged_title is None:
        raise ValueError("Merged article title must not be empty")

    merged_summary, merged_summary_source = merge_summary(
        existing.summary if existing is not None else None,
        existing.summary_source if existing is not None else None,
        incoming.summary,
        incoming.summary_source,
        max_chars=max_summary_chars,
    )

    merged_published_at, merged_published_at_source = merge_published_at(
        existing.published_at if existing is not None else None,
        existing.published_at_source if existing is not None else None,
        incoming.published_at,
        incoming.published_at_source,
        first_seen_at=first_seen_at,
        reference_time=ref_utc,
        warc_date=incoming.warc_date,
        future_tolerance=future_tolerance,
    )

    merged_updated_at = merge_updated_at(
        existing.updated_at if existing is not None else None,
        incoming.updated_at,
        reference_time=ref_utc,
        future_tolerance=future_tolerance,
    )

    merged_canonical_url = merge_canonical_url(
        existing.canonical_url if existing is not None else None,
        source_kind=incoming.source_kind,
        extracted_canonical_url=incoming.canonical_url,
        final_url=incoming.final_url,
    )
    url_host = extract_url_host(merged_canonical_url or raw_url)

    merged_tdm_reserved = (existing.tdm_reserved if existing is not None else False) or bool(
        incoming.tdm_reserved
    )
    merged_body, merged_content_hash = merge_body_and_hash(
        existing.body_text if existing is not None else None,
        existing.content_hash if existing is not None else None,
        incoming.body_text,
        incoming.content_hash,
        tdm_reserved=merged_tdm_reserved,
    )

    merged_quality = merge_content_quality(
        existing.content_quality if existing is not None else None,
        has_body=merged_body is not None,
        has_summary=merged_summary is not None,
        tdm_reserved=merged_tdm_reserved,
    )

    prefer_incoming_lang = incoming.source_kind in ("html", "backfill") and merged_body is not None
    merged_lang, merged_lang_conf, merged_lang_src = merge_language(
        existing.lang if existing is not None else None,
        existing.lang_confidence if existing is not None else 0.0,
        existing.lang_source if existing is not None else "seed",
        incoming.lang,
        incoming.lang_confidence,
        incoming.lang_source,
        prefer_incoming_on_tie=prefer_incoming_lang,
    )

    merged_feed_guid = merge_feed_guid(
        existing.feed_guid if existing is not None else None,
        incoming.feed_guid,
    )
    merged_categories = merge_categories(
        existing.categories if existing is not None else (),
        incoming.categories,
        incoming_is_feed=incoming.source_kind == "feed",
    )
    merged_aliases = merge_aliases(
        existing.aliases if existing is not None else (),
        incoming.aliases,
    )

    passage, needs_reembed = should_recompute_embedding(
        existing,
        title=merged_title,
        summary=merged_summary,
        summary_source=merged_summary_source,
        body_text=merged_body,
        embedding_model=embedding_model,
        max_body_tokens=max_body_tokens,
    )

    return MergedArticleFields(
        article_id=article_id,
        published_day=published_day,
        ingest_path=ingest_path,
        source_id=source_id,
        raw_url=raw_url,
        canonical_url=merged_canonical_url,
        url_host=url_host,
        feed_guid=merged_feed_guid,
        categories=merged_categories,
        lang=merged_lang,
        lang_confidence=merged_lang_conf,
        lang_source=merged_lang_src,
        title=merged_title,
        summary=merged_summary,
        summary_source=merged_summary_source,
        published_at=merged_published_at,
        published_at_source=merged_published_at_source,
        updated_at=merged_updated_at,
        first_seen_at=first_seen_at,
        fetched_at=fetched_at,
        staged_at=staged_at,
        content_quality=merged_quality,
        content_hash=merged_content_hash,
        body_text=merged_body,
        tdm_reserved=merged_tdm_reserved,
        bronze_pointer=incoming.bronze_pointer,
        feed_bronze_pointer=feed_bronze_pointer,
        embedding_model=embedding_model,
        embedding_input=passage.embedding_input,
        passage_text=passage.text,
        needs_reembed=needs_reembed,
        aliases=merged_aliases,
        pipeline_version=incoming.pipeline_version,
    )


def needs_new_version(
    existing: StagedArticleUpsert | None,
    merged: MergedArticleFields,
) -> bool:
    """Return False when `merged` introduces no substantive change over `existing` (AC #5)."""
    if existing is None:
        return True
    if merged.needs_reembed:
        return True

    existing_updated = (
        existing.updated_at.astimezone(UTC) if existing.updated_at is not None else None
    )
    return (
        existing.title != merged.title
        or existing.summary != merged.summary
        or existing.summary_source != merged.summary_source
        or existing.published_at.astimezone(UTC) != merged.published_at
        or existing.published_at_source != merged.published_at_source
        or existing_updated != merged.updated_at
        or existing.canonical_url != merged.canonical_url
        or existing.url_host != merged.url_host
        or existing.feed_guid != merged.feed_guid
        or tuple(existing.categories) != merged.categories
        or existing.lang != merged.lang
        or existing.lang_confidence != merged.lang_confidence
        or existing.lang_source != merged.lang_source
        or existing.content_quality != merged.content_quality
        or existing.content_hash != merged.content_hash
        or existing.body_text != merged.body_text
        or existing.tdm_reserved != merged.tdm_reserved
        or existing.feed_bronze_pointer != merged.feed_bronze_pointer
        or tuple(existing.aliases) != merged.aliases
    )


def merge_loser_snapshot_onto_survivor(
    survivor_snapshot: StagedArticleUpsert | None,
    loser_snapshot: StagedArticleUpsert | None,
    *,
    survivor_article_id: str,
    survivor_published_day: date,
    survivor_first_seen_at: datetime,
    survivor_raw_url: str,
    survivor_source_id: str,
    repointed_aliases: Sequence[UrlAliasInput] = (),
    reference_time: datetime | None = None,
    future_tolerance: timedelta = FUTURE_DATE_TOLERANCE,
    max_summary_chars: int = MAX_SUMMARY_CHARS,
) -> StagedArticleUpsert | None:
    """Fold a superseded loser's snapshot fields and aliases onto the survivor per §4.3 (D7).

    Keeps the survivor's immutable `article_id`, `published_day`, `first_seen_at`, and `raw_url`
    frozen while preserving any RSS summary, earlier metadata, body, and aliases from the loser.
    """
    first_seen_utc = coerce_utc_datetime(
        survivor_first_seen_at,
        field_name="survivor_first_seen_at",
    )
    norm_survivor_raw = normalize_url(survivor_raw_url)

    if loser_snapshot is None:
        if survivor_snapshot is None:
            return None
        if not repointed_aliases:
            return survivor_snapshot
        merged_aliases = list(merge_aliases(survivor_snapshot.aliases, repointed_aliases))
        return survivor_snapshot.model_copy(update={"aliases": merged_aliases})

    if survivor_snapshot is None:
        ref_utc = (
            coerce_utc_datetime(reference_time, field_name="reference_time")
            if reference_time is not None
            else loser_snapshot.staged_at.astimezone(UTC)
        )
        merged_published_at, merged_published_at_source = resolve_published_at(
            [
                (loser_snapshot.published_at, loser_snapshot.published_at_source),
                (first_seen_utc, "first_seen"),
            ],
            reference_time=ref_utc,
            first_seen_at=first_seen_utc,
            future_tolerance=future_tolerance,
        )
        merged_canonical_url = _try_normalize_http_url(loser_snapshot.canonical_url)
        merged_aliases = list(merge_aliases(loser_snapshot.aliases, repointed_aliases))
        return loser_snapshot.model_copy(
            update={
                "article_id": survivor_article_id,
                "published_day": survivor_published_day,
                "first_seen_at": first_seen_utc,
                "raw_url": norm_survivor_raw,
                "source_id": survivor_source_id,
                "canonical_url": merged_canonical_url,
                "url_host": extract_url_host(merged_canonical_url or norm_survivor_raw),
                "published_at": merged_published_at,
                "published_at_source": merged_published_at_source,
                "aliases": merged_aliases,
            }
        )

    ref_utc = (
        coerce_utc_datetime(reference_time, field_name="reference_time")
        if reference_time is not None
        else max(
            survivor_snapshot.staged_at.astimezone(UTC),
            loser_snapshot.staged_at.astimezone(UTC),
        )
    )

    merged_title = (
        merge_title(survivor_snapshot.title, loser_snapshot.title) or survivor_snapshot.title
    )

    clean_s_sum = truncate_summary(survivor_snapshot.summary, max_chars=max_summary_chars)
    clean_l_sum = truncate_summary(loser_snapshot.summary, max_chars=max_summary_chars)
    s_src: SummarySource = survivor_snapshot.summary_source if clean_s_sum is not None else "none"
    l_src: SummarySource = loser_snapshot.summary_source if clean_l_sum is not None else "none"
    s_rank = SUMMARY_SOURCE_PRECEDENCE[s_src] if clean_s_sum is not None else 0
    l_rank = SUMMARY_SOURCE_PRECEDENCE[l_src] if clean_l_sum is not None else 0
    if l_rank > s_rank:
        merged_summary, merged_summary_source = clean_l_sum, l_src
    else:
        merged_summary, merged_summary_source = clean_s_sum, s_src

    merged_published_at, merged_published_at_source = resolve_published_at(
        [
            (survivor_snapshot.published_at, survivor_snapshot.published_at_source),
            (loser_snapshot.published_at, loser_snapshot.published_at_source),
            (first_seen_utc, "first_seen"),
        ],
        reference_time=ref_utc,
        first_seen_at=first_seen_utc,
        future_tolerance=future_tolerance,
    )
    merged_updated_at = merge_updated_at(
        survivor_snapshot.updated_at,
        loser_snapshot.updated_at,
        reference_time=ref_utc,
        future_tolerance=future_tolerance,
    )
    merged_canonical_url = _try_normalize_http_url(
        survivor_snapshot.canonical_url
    ) or _try_normalize_http_url(loser_snapshot.canonical_url)
    merged_tdm_reserved = survivor_snapshot.tdm_reserved or loser_snapshot.tdm_reserved
    merged_body, merged_content_hash = merge_body_and_hash(
        loser_snapshot.body_text,
        loser_snapshot.content_hash,
        survivor_snapshot.body_text,
        survivor_snapshot.content_hash,
        tdm_reserved=merged_tdm_reserved,
    )
    highest_quality: ContentQuality = max(
        survivor_snapshot.content_quality,
        loser_snapshot.content_quality,
    )
    merged_quality = merge_content_quality(
        highest_quality,
        has_body=merged_body is not None,
        has_summary=merged_summary is not None,
        tdm_reserved=merged_tdm_reserved,
    )
    merged_lang, merged_lang_conf, merged_lang_src = merge_language(
        survivor_snapshot.lang,
        survivor_snapshot.lang_confidence,
        survivor_snapshot.lang_source,
        loser_snapshot.lang,
        loser_snapshot.lang_confidence,
        loser_snapshot.lang_source,
        prefer_incoming_on_tie=False,
    )
    merged_feed_guid = merge_feed_guid(survivor_snapshot.feed_guid, loser_snapshot.feed_guid)
    merged_categories = list(
        merge_categories(
            survivor_snapshot.categories,
            loser_snapshot.categories,
            incoming_is_feed=False,
        )
    )
    merged_feed_bronze = survivor_snapshot.feed_bronze_pointer or loser_snapshot.feed_bronze_pointer
    merged_fetched_at = survivor_snapshot.fetched_at or loser_snapshot.fetched_at
    merged_aliases = list(
        merge_aliases(
            survivor_snapshot.aliases,
            (*loser_snapshot.aliases, *repointed_aliases),
        )
    )

    return survivor_snapshot.model_copy(
        update={
            "article_id": survivor_article_id,
            "published_day": survivor_published_day,
            "first_seen_at": first_seen_utc,
            "raw_url": norm_survivor_raw,
            "source_id": survivor_source_id,
            "canonical_url": merged_canonical_url,
            "url_host": extract_url_host(merged_canonical_url or norm_survivor_raw),
            "title": merged_title,
            "summary": merged_summary,
            "summary_source": merged_summary_source,
            "published_at": merged_published_at,
            "published_at_source": merged_published_at_source,
            "updated_at": merged_updated_at,
            "fetched_at": merged_fetched_at,
            "tdm_reserved": merged_tdm_reserved,
            "body_text": merged_body,
            "content_hash": merged_content_hash,
            "content_quality": merged_quality,
            "lang": merged_lang,
            "lang_confidence": merged_lang_conf,
            "lang_source": merged_lang_src,
            "feed_guid": merged_feed_guid,
            "categories": merged_categories,
            "feed_bronze_pointer": merged_feed_bronze,
            "aliases": merged_aliases,
        }
    )


def build_merged_snapshot(
    merged: MergedArticleFields,
    *,
    version: int,
    embedding: Sequence[float],
) -> StagedArticleUpsert:
    """Materialize a versioned `StagedArticleUpsert` from `MergedArticleFields`."""
    return StagedArticleUpsert(
        article_id=merged.article_id,
        version=version,
        published_day=merged.published_day,
        ingest_path=merged.ingest_path,
        source_id=merged.source_id,
        raw_url=merged.raw_url,
        canonical_url=merged.canonical_url,
        url_host=merged.url_host,
        feed_guid=merged.feed_guid,
        categories=list(merged.categories),
        lang=merged.lang,
        lang_confidence=merged.lang_confidence,
        lang_source=merged.lang_source,
        title=merged.title,
        summary=merged.summary,
        summary_source=merged.summary_source,
        published_at=merged.published_at,
        published_at_source=merged.published_at_source,
        updated_at=merged.updated_at,
        first_seen_at=merged.first_seen_at,
        fetched_at=merged.fetched_at,
        staged_at=merged.staged_at,
        content_quality=merged.content_quality,
        content_hash=merged.content_hash,
        body_text=merged.body_text,
        tdm_reserved=merged.tdm_reserved,
        bronze_pointer=merged.bronze_pointer,
        feed_bronze_pointer=merged.feed_bronze_pointer,
        embedding_model=merged.embedding_model,
        embedding_input=merged.embedding_input,
        embedding=list(embedding),
        aliases=list(merged.aliases),
        pipeline_version=merged.pipeline_version,
    )
