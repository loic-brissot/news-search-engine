"""Unit tests for §4.3 field merge rules and Phase 2 processor handling (TASK-27)."""

from __future__ import annotations

import gzip
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import psycopg

from nse.contracts import (
    EMBEDDING_DIM,
    FilteredReason,
    InvalidReason,
    ProcessMessage,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.embeddings import DEFAULT_MAX_BODY_TOKENS, build_passage_text
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.staging import (
    IncomingArticleFields,
    build_merged_snapshot,
    compute_body_content_hash,
    deserialize_snapshot,
    merge_aliases,
    merge_article_fields,
    merge_body_and_hash,
    merge_canonical_url,
    merge_categories,
    merge_content_quality,
    merge_feed_guid,
    merge_language,
    merge_published_at,
    merge_summary,
    merge_title,
    merge_updated_at,
    needs_new_version,
    resolve_published_at,
    serialize_snapshot,
    should_recompute_embedding,
    truncate_summary,
)
from nse.urls import normalize_url, url_sha256
from nse.workers.processor import Processor

T0 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
T2 = datetime(2026, 11, 30, 15, 0, 0, tzinfo=UTC)


def _vec(val: float = 0.02) -> list[float]:
    return [val] * EMBEDDING_DIM


def _base_snapshot(**overrides: Any) -> StagedArticleUpsert:
    raw_url = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    art_id = url_sha256(raw_url)
    base: dict[str, Any] = {
        "article_id": art_id,
        "version": 1,
        "published_day": date(2026, 11, 29),
        "ingest_path": "live",
        "source_id": "bbc-news",
        "raw_url": raw_url,
        "canonical_url": None,
        "url_host": "www.bbc.co.uk",
        "feed_guid": "guid-feed-1",
        "categories": ["World", "Europe"],
        "lang": "en",
        "lang_confidence": 0.90,
        "lang_source": "detected",
        "title": "European leaders agree grid investment pact",
        "summary": "Ministers pledge 40bn to connect offshore wind farms.",
        "summary_source": "rss",
        "published_at": datetime(2026, 11, 29, 13, 30, 0, tzinfo=UTC),
        "published_at_source": "feed",
        "updated_at": datetime(2026, 11, 29, 13, 45, 0, tzinfo=UTC),
        "first_seen_at": T0,
        "fetched_at": None,
        "staged_at": T0,
        "content_quality": 2,
        "content_hash": None,
        "body_text": None,
        "tdm_reserved": False,
        "bronze_pointer": "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        "feed_bronze_pointer": "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        "embedding_model": "multilingual-e5-small@rev1",
        "embedding_input": "title_summary",
        "embedding": _vec(0.01),
        "aliases": [UrlAliasInput(url=raw_url, alias_hash=art_id, kind="raw")],
        "pipeline_version": "1.0.0",
    }
    base.update(overrides)
    return StagedArticleUpsert(**base)


def _long_body(seed_phrase: str = "Energy ministers signed a binding North Sea grid pact.") -> str:
    return " ".join([seed_phrase] * 8)


# ---------------------------------------------------------------------------
# AC #1, #2, #3, #4, #5: Per-field §4.3 merge rules
# ---------------------------------------------------------------------------


def test_rule_title_keeps_existing_non_empty_and_fills_when_missing() -> None:
    assert merge_title("Existing RSS headline", "Incoming HTML og:title") == "Existing RSS headline"
    assert merge_title("  Existing   spaced  ", "Incoming") == "Existing spaced"
    assert merge_title(None, "  Incoming HTML headline  ") == "Incoming HTML headline"
    assert merge_title("   \n\t ", "Fallback HTML headline") == "Fallback HTML headline"
    assert merge_title(None, "   ") is None


def test_rule_summary_precedence_never_downgrades_rss_and_never_uses_body() -> None:
    # AC #1 & #2: "an RSS summary is never replaced" by meta_description or none.
    rss_sum, rss_src = merge_summary(
        "Publisher RSS summary.",
        "rss",
        "HTML meta description that must not overwrite RSS.",
        "meta_description",
    )
    assert rss_sum == "Publisher RSS summary."
    assert rss_src == "rss"

    # RSS summary is never replaced by none.
    rss_sum2, rss_src2 = merge_summary("Publisher RSS summary.", "rss", None, "none")
    assert rss_sum2 == "Publisher RSS summary."
    assert rss_src2 == "rss"

    # meta_description fills when existing is none, and upgrades when rss arrives later.
    meta_sum, meta_src = merge_summary(None, "none", "Page meta description.", "meta_description")
    assert meta_sum == "Page meta description."
    assert meta_src == "meta_description"

    upgraded_sum, upgraded_src = merge_summary(
        "Page meta description.",
        "meta_description",
        "Late RSS feed summary.",
        "rss",
    )
    assert upgraded_sum == "Late RSS feed summary."
    assert upgraded_src == "rss"

    # meta_description is never downgraded to none.
    kept_meta, kept_meta_src = merge_summary(
        "Page meta description.", "meta_description", None, "none"
    )
    assert kept_meta == "Page meta description."
    assert kept_meta_src == "meta_description"

    # Truncates cleanly to <= 200 chars without mid-word chop.
    long_text = "European energy ministers signed an ambitious agreement " * 8
    truncated, src = merge_summary(None, "none", long_text, "meta_description")
    assert src == "meta_description"
    assert truncated is not None
    assert len(truncated) <= 200
    assert truncated.endswith("…")
    assert truncate_summary(long_text) == truncated

    # Body is never used as a summary source even when Phase 2 has body and no RSS/meta summary.
    snap = _base_snapshot(summary=None, summary_source="none", content_quality=1)
    body = _long_body("Long body paragraph that must never become summary.")
    merged = merge_article_fields(
        snap,
        IncomingArticleFields(
            source_kind="html",
            ingest_path="live",
            source_id="bbc-news",
            raw_url=snap.raw_url,
            bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/p.gz",
            staged_at=T1,
            fetched_at=T1,
            summary=None,
            summary_source="none",
            body_text=body,
            lang="en",
            lang_confidence=0.98,
            lang_source="detected",
            pipeline_version="1.0.0",
        ),
        embedding_model=snap.embedding_model,
    )
    assert merged.summary is None
    assert merged.summary_source == "none"
    assert merged.content_quality == 3


def test_rule_published_at_precedence_and_future_1h_guard_live_and_backfill() -> None:
    # AC #3: jsonld > html_meta > feed > warc_date > first_seen
    ref_live = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    first_seen = datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC)
    d_jsonld = datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC)
    d_meta = datetime(2026, 11, 29, 13, 15, 0, tzinfo=UTC)
    d_feed = datetime(2026, 11, 29, 13, 30, 0, tzinfo=UTC)
    d_warc = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)

    assert resolve_published_at(
        [
            (d_feed, "feed"),
            (d_meta, "html_meta"),
            (d_jsonld, "jsonld"),
            (d_warc, "warc_date"),
            (first_seen, "first_seen"),
        ],
        reference_time=ref_live,
        first_seen_at=first_seen,
    ) == (d_jsonld, "jsonld")

    # Future jsonld (> ref + 1h) falls to html_meta.
    future_live = ref_live + timedelta(hours=1, seconds=1)
    assert resolve_published_at(
        [
            (future_live, "jsonld"),
            (d_meta, "html_meta"),
            (d_feed, "feed"),
            (d_warc, "warc_date"),
        ],
        reference_time=ref_live,
        first_seen_at=first_seen,
    ) == (d_meta, "html_meta")

    # Future jsonld + future html_meta fall to feed.
    assert resolve_published_at(
        [(future_live, "jsonld"), (future_live, "html_meta"), (d_feed, "feed")],
        reference_time=ref_live,
        first_seen_at=first_seen,
    ) == (d_feed, "feed")

    # Boundary: exactly reference_time + 1h is accepted.
    exact_1h = ref_live + timedelta(hours=1)
    assert resolve_published_at(
        [(exact_1h, "jsonld"), (d_feed, "feed")],
        reference_time=ref_live,
        first_seen_at=first_seen,
    ) == (exact_1h, "jsonld")

    # Backfill reference time is warc_date: date > warc_date + 1h falls to warc_date!
    warc_ref = datetime(2026, 11, 20, 12, 0, 0, tzinfo=UTC)
    backfill_first_seen = datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC)
    assert resolve_published_at(
        [(warc_ref + timedelta(hours=2), "jsonld"), (warc_ref, "warc_date")],
        reference_time=warc_ref,
        first_seen_at=backfill_first_seen,
    ) == (warc_ref, "warc_date")

    # All higher sources future -> falls back to first_seen.
    assert resolve_published_at(
        [(future_live, "jsonld"), (future_live, "feed")],
        reference_time=ref_live,
        first_seen_at=first_seen,
    ) == (first_seen, "first_seen")

    # Existing feed date is kept if incoming jsonld is > 1h in the future.
    assert merge_published_at(
        d_feed,
        "feed",
        future_live,
        "jsonld",
        first_seen_at=first_seen,
        reference_time=ref_live,
    ) == (d_feed, "feed")


def test_rule_published_day_never_changes() -> None:
    # AC #1: "published_day never changes" even when JSON-LD published_at is on an earlier day
    # and Phase 2 stages on a subsequent UTC day!
    snap = _base_snapshot(
        published_day=date(2026, 11, 29),
        first_seen_at=datetime(2026, 11, 29, 23, 55, 0, tzinfo=UTC),
    )
    earlier_jsonld_date = datetime(2026, 11, 25, 8, 15, 0, tzinfo=UTC)
    next_day_stage = datetime(2026, 11, 30, 0, 10, 0, tzinfo=UTC)

    merged = merge_article_fields(
        snap,
        IncomingArticleFields(
            source_kind="html",
            ingest_path="live",
            source_id="bbc-news",
            raw_url=snap.raw_url,
            bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/p.gz",
            staged_at=next_day_stage,
            fetched_at=next_day_stage,
            published_at=earlier_jsonld_date,
            published_at_source="jsonld",
            body_text=_long_body(),
            lang="en",
            lang_confidence=0.98,
            lang_source="detected",
            pipeline_version="1.0.0",
        ),
        embedding_model=snap.embedding_model,
    )
    assert merged.published_at == earlier_jsonld_date
    assert merged.published_at_source == "jsonld"
    assert merged.published_day == date(2026, 11, 29)


def test_rule_updated_at_picks_latest_and_ignores_future_absurd() -> None:
    earlier = datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC)
    later = datetime(2026, 11, 29, 14, 30, 0, tzinfo=UTC)
    future_absurd = T1 + timedelta(hours=3)

    assert merge_updated_at(earlier, later, reference_time=T1) == later
    assert merge_updated_at(later, earlier, reference_time=T1) == later
    assert merge_updated_at(earlier, future_absurd, reference_time=T1) == earlier
    assert merge_updated_at(None, future_absurd, reference_time=T1) is None


def test_rule_canonical_url_set_by_html_sources_and_preserved_on_feed_update() -> None:
    # HTML sets rel=canonical over final_url, normalized cleanly.
    c1 = merge_canonical_url(
        None,
        source_kind="html",
        extracted_canonical_url="https://www.BBC.com/news/articles/canon?utm_source=x#frag",
        final_url="https://www.bbc.co.uk/news/articles/redirected",
    )
    assert c1 == "https://www.bbc.com/news/articles/canon"

    # Without rel=canonical (or invalid rel=canonical), falls back to normalized final_url.
    c2 = merge_canonical_url(
        None,
        source_kind="html",
        extracted_canonical_url="javascript:void(0)",
        final_url="https://www.bbc.com/news/articles/redirected?fbclid=123",
    )
    assert c2 == "https://www.bbc.com/news/articles/redirected"

    # Feed source never clears an existing canonical_url.
    assert (
        merge_canonical_url(
            "https://www.bbc.com/news/articles/canon",
            source_kind="feed",
            extracted_canonical_url=None,
            final_url=None,
        )
        == "https://www.bbc.com/news/articles/canon"
    )


def test_rule_body_content_hash_tdm_opt_out_and_content_quality() -> None:
    long_body = _long_body()
    assert len(long_body) >= 200

    # Valid >= 200-char body without TDM opt-out -> stored, quality = 3.
    body, body_hash = merge_body_and_hash(None, None, long_body, None, tdm_reserved=False)
    assert body == long_body
    assert body_hash == compute_body_content_hash(long_body)
    assert merge_content_quality(2, has_body=True, has_summary=True, tdm_reserved=False) == 3
    assert merge_content_quality(1, has_body=True, has_summary=False, tdm_reserved=False) == 3

    # TDM opt-out -> tdm_reserved=True, body=None, content_hash=None, quality <= 2 (D4).
    tdm_body, tdm_hash = merge_body_and_hash(None, None, long_body, None, tdm_reserved=True)
    assert tdm_body is None
    assert tdm_hash is None
    assert merge_content_quality(2, has_body=False, has_summary=True, tdm_reserved=True) == 2
    assert merge_content_quality(3, has_body=False, has_summary=False, tdm_reserved=True) == 1

    # Short body (< 200 chars) -> not stored, quality stays <= 2.
    short_body, short_hash = merge_body_and_hash(
        None, None, "Short stub.", None, tdm_reserved=False
    )
    assert short_body is None
    assert short_hash is None
    assert merge_content_quality(2, has_body=False, has_summary=True, tdm_reserved=False) == 2
    assert merge_content_quality(1, has_body=False, has_summary=False, tdm_reserved=False) == 1

    # AC #4: content_quality takes max(existing, incoming), never drops on non-TDM feed update.
    assert merge_content_quality(3, has_body=True, has_summary=True, tdm_reserved=False) == 3
    assert merge_content_quality(2, has_body=False, has_summary=False, tdm_reserved=False) == 2


def test_rule_language_highest_confidence_and_tie_breaking() -> None:
    # Higher confidence wins.
    assert merge_language("en", 0.88, "detected", "en", 0.97, "detected") == (
        "en",
        0.97,
        "detected",
    )
    assert merge_language("fr", 0.95, "detected", "en", 0.70, "declared") == (
        "fr",
        0.95,
        "detected",
    )

    # Exact confidence tie breaks by detected > declared > seed.
    assert merge_language("en", 0.85, "declared", "fr", 0.85, "detected") == (
        "fr",
        0.85,
        "detected",
    )
    assert merge_language("en", 0.85, "detected", "fr", 0.85, "declared") == (
        "en",
        0.85,
        "detected",
    )
    assert merge_language("en", 0.50, "seed", "fr", 0.50, "declared") == (
        "fr",
        0.50,
        "declared",
    )


def test_rule_feed_guid_and_categories_kept_from_feed_with_section_fallback() -> None:
    assert merge_feed_guid("guid-feed-1", "guid-other") == "guid-feed-1"
    assert merge_feed_guid(None, "guid-feed-2") == "guid-feed-2"

    # Existing feed categories are kept when HTML article:section arrives.
    assert merge_categories(["World", "Europe"], ["Business"], incoming_is_feed=False) == (
        "World",
        "Europe",
    )
    # Empty existing categories accept HTML article:section (deduplicated).
    assert merge_categories([], ["Energy", "Policy", "Energy"], incoming_is_feed=False) == (
        "Energy",
        "Policy",
    )
    # Feed categories override earlier HTML-only article:section.
    assert merge_categories(["Politics"], ["World", "Europe"], incoming_is_feed=True) == (
        "World",
        "Europe",
    )


def test_rule_aliases_deduplicate_by_alias_hash() -> None:
    a_raw = UrlAliasInput(url="https://ex.com/a", alias_hash="h1", kind="raw")
    a_red = UrlAliasInput(url="https://ex.com/b", alias_hash="h2", kind="redirect")
    a_can_dup = UrlAliasInput(url="https://ex.com/a", alias_hash="h1", kind="canonical")
    a_can = UrlAliasInput(url="https://ex.com/c", alias_hash="h3", kind="canonical")

    merged = merge_aliases([a_raw], [a_red, a_can_dup, a_can])
    assert merged == (a_raw, a_red, a_can)


def test_rule_embedding_recomputed_only_when_input_changes() -> None:
    snap_p1 = _base_snapshot()
    long_body = _long_body("Offshore wind and nuclear interconnectors expand across Europe.")

    # Phase 1 (title_summary) -> Phase 2 (title_body): input changed -> recompute!
    passage_p2, recompute_p2 = should_recompute_embedding(
        snap_p1,
        title=snap_p1.title,
        summary=snap_p1.summary,
        summary_source=snap_p1.summary_source,
        body_text=long_body,
        embedding_model=snap_p1.embedding_model,
    )
    assert passage_p2.embedding_input == "title_body"
    assert recompute_p2 is True
    assert passage_p2 == build_passage_text(
        title=snap_p1.title,
        summary=snap_p1.summary,
        body=long_body,
        summary_source=snap_p1.summary_source,
    )

    # Phase 2 snapshot with body -> re-check with identical title and first 300 tokens: no re-embed.
    tokens_300 = " ".join(f"tok{i}" for i in range(DEFAULT_MAX_BODY_TOKENS))
    body_300_plus_a = f"{tokens_300} tail_alpha"
    body_300_plus_b = f"{tokens_300} tail_beta"
    snap_p2 = _base_snapshot(
        version=2,
        content_quality=3,
        body_text=body_300_plus_a,
        content_hash=compute_body_content_hash(body_300_plus_a),
        embedding_input="title_body",
    )

    passage_same_300, recompute_same_300 = should_recompute_embedding(
        snap_p2,
        title=snap_p2.title,
        summary=snap_p2.summary,
        summary_source=snap_p2.summary_source,
        body_text=body_300_plus_b,
        embedding_model=snap_p2.embedding_model,
    )
    assert passage_same_300.embedding_input == "title_body"
    assert recompute_same_300 is False

    # Model revision change triggers recompute.
    _, recompute_new_model = should_recompute_embedding(
        snap_p2,
        title=snap_p2.title,
        summary=snap_p2.summary,
        summary_source=snap_p2.summary_source,
        body_text=body_300_plus_a,
        embedding_model="multilingual-e5-small@rev2",
    )
    assert recompute_new_model is True


def test_immutable_fields_preserved_and_phase2_metadata_updated() -> None:
    snap_p1 = _base_snapshot()
    body = _long_body()
    body_hash = compute_body_content_hash(body)
    canon_url = "https://www.bbc.com/news/articles/c4g7xk2v9q1o"
    red_url = "https://www.bbc.co.uk/news/articles/redirected"

    incoming = IncomingArticleFields(
        source_kind="html",
        ingest_path="live",
        source_id="bbc-news",
        raw_url=snap_p1.raw_url,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/p.gz",
        staged_at=T1,
        fetched_at=T1,
        final_url=red_url,
        canonical_url=canon_url,
        title="Different HTML title ignored",
        summary="HTML meta description ignored",
        summary_source="meta_description",
        published_at=datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC),
        published_at_source="jsonld",
        updated_at=datetime(2026, 11, 29, 14, 20, 0, tzinfo=UTC),
        body_text=body,
        content_hash=body_hash,
        lang="en",
        lang_confidence=0.98,
        lang_source="detected",
        aliases=(
            UrlAliasInput(url=red_url, alias_hash=url_sha256(red_url), kind="redirect"),
            UrlAliasInput(url=canon_url, alias_hash=url_sha256(canon_url), kind="canonical"),
        ),
        pipeline_version="1.1.0",
    )
    merged = merge_article_fields(snap_p1, incoming, embedding_model=snap_p1.embedding_model)
    v2 = build_merged_snapshot(merged, version=2, embedding=_vec(0.05))

    # Preserved / immutable
    assert v2.article_id == snap_p1.article_id
    assert v2.raw_url == snap_p1.raw_url
    assert v2.published_day == snap_p1.published_day
    assert v2.first_seen_at == snap_p1.first_seen_at
    assert v2.feed_bronze_pointer == snap_p1.feed_bronze_pointer
    assert v2.title == snap_p1.title
    assert v2.summary == snap_p1.summary
    assert v2.summary_source == "rss"
    assert v2.feed_guid == snap_p1.feed_guid
    assert v2.categories == snap_p1.categories

    # Updated by Phase 2
    assert v2.version == 2
    assert v2.canonical_url == canon_url
    assert v2.url_host == "www.bbc.com"
    assert v2.published_at == datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC)
    assert v2.published_at_source == "jsonld"
    assert v2.updated_at == datetime(2026, 11, 29, 14, 20, 0, tzinfo=UTC)
    assert v2.body_text == body
    assert v2.content_hash == body_hash
    assert v2.content_quality == 3
    assert v2.bronze_pointer == incoming.bronze_pointer
    assert v2.fetched_at == T1
    assert v2.staged_at == T1
    assert v2.pipeline_version == "1.1.0"
    assert v2.embedding_input == "title_body"
    assert len(v2.aliases) == 3


def test_ac5_recheck_with_identical_body_content_hash_needs_no_new_version() -> None:
    body = _long_body()
    body_hash = compute_body_content_hash(body)
    canon = "https://www.bbc.com/news/articles/c4g7xk2v9q1o"
    snap_v2 = _base_snapshot(
        version=2,
        canonical_url=canon,
        url_host="www.bbc.com",
        published_at=datetime(2026, 11, 29, 13, 0, 0, tzinfo=UTC),
        published_at_source="jsonld",
        fetched_at=T1,
        staged_at=T1,
        content_quality=3,
        content_hash=body_hash,
        body_text=body,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/p1.gz",
        embedding_input="title_body",
        aliases=[
            UrlAliasInput(
                url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
                alias_hash=url_sha256("https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"),
                kind="raw",
            ),
            UrlAliasInput(url=canon, alias_hash=url_sha256(canon), kind="canonical"),
        ],
    )

    recheck_incoming = IncomingArticleFields(
        source_kind="html",
        ingest_path="live",
        source_id="bbc-news",
        raw_url=snap_v2.raw_url,
        # Different bronze pointer / fetched_at / staged_at / pipeline_version at +24h
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/p2.gz",
        staged_at=T2,
        fetched_at=T2,
        canonical_url=canon,
        title="Ignored HTML title",
        summary="Ignored meta desc",
        summary_source="meta_description",
        published_at=snap_v2.published_at,
        published_at_source="jsonld",
        updated_at=snap_v2.updated_at,
        body_text=body,
        content_hash=body_hash,
        lang="en",
        lang_confidence=0.90,
        lang_source="detected",
        aliases=(UrlAliasInput(url=canon, alias_hash=url_sha256(canon), kind="canonical"),),
        pipeline_version="1.2.0",
    )

    merged = merge_article_fields(
        snap_v2, recheck_incoming, embedding_model=snap_v2.embedding_model
    )
    assert merged.needs_reembed is False
    assert needs_new_version(snap_v2, merged) is False

    # Changing body content_hash DOES require a new version.
    updated_body = _long_body("Updated breaking paragraph added at +24h.")
    changed_incoming = IncomingArticleFields(
        source_kind="html",
        ingest_path="live",
        source_id="bbc-news",
        raw_url=snap_v2.raw_url,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-30/p3.gz",
        staged_at=T2,
        fetched_at=T2,
        canonical_url=canon,
        published_at=snap_v2.published_at,
        published_at_source="jsonld",
        body_text=updated_body,
        content_hash=compute_body_content_hash(updated_body),
        lang="en",
        lang_confidence=0.90,
        lang_source="detected",
        pipeline_version="1.2.0",
    )
    merged_changed = merge_article_fields(
        snap_v2, changed_incoming, embedding_model=snap_v2.embedding_model
    )
    assert needs_new_version(snap_v2, merged_changed) is True


# ---------------------------------------------------------------------------
# Processor Phase 2 unit tests (offline FakeConn + FakeS3)
# ---------------------------------------------------------------------------


class _StubEmbedder:
    def __init__(self) -> None:
        self.embedded_passages: list[str] = []

    @property
    def embedding_model(self) -> str:
        return "multilingual-e5-small@test-rev"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def embed_query(self, text: str) -> list[float]:
        return _vec(0.01)

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [_vec(0.01) for _ in texts]

    def embed_passage(self, text: str) -> list[float]:
        self.embedded_passages.append(text)
        return _vec(0.03)

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [self.embed_passage(t) for t in texts]


class _FakeS3:
    def __init__(self) -> None:
        self.buckets: dict[str, dict[str, tuple[bytes, str]]] = {
            "nse-bronze": {},
            "nse-staging": {},
        }

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = "",
        IfNoneMatch: str = "*",
    ) -> dict[str, Any]:
        bucket_map = self.buckets.setdefault(Bucket, {})
        if IfNoneMatch == "*" and Key in bucket_map:
            raise AssertionError(f"Key already exists in {Bucket}: {Key}")
        bucket_map[Key] = (Body, ContentEncoding)
        return {"ETag": '"stub"'}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        body, encoding = self.buckets[Bucket][Key]

        class _Body:
            def read(self) -> bytes:
                return body

        return {"Body": _Body(), "ContentEncoding": encoding}


class _FakePhase2Conn:
    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.registry: dict[str, dict[str, Any]] = {}
        self.aliases: dict[str, tuple[str, str, str]] = {}
        self.staged_log: dict[str, dict[str, Any]] = {}
        self.host_state: dict[str, dict[str, Any]] = {}
        self.quality_counts: dict[tuple[date, str, str], dict[str, int]] = {}
        self.reason_counts: dict[tuple[date, str, str, str], int] = {}
        self.outcome_log: dict[str, dict[str, Any]] = {}
        self.blocklist: set[tuple[str, str]] = set()

    def transaction(self) -> Any:
        class _Tx:
            def __enter__(self) -> _Tx:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

        return _Tx()

    def cursor(self) -> Any:
        conn = self

        class _Cur:
            def __init__(self) -> None:
                self._one: tuple[Any, ...] | None = None

            def __enter__(self) -> _Cur:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def execute(self, query: str, params: Any = ()) -> None:
                q = " ".join(query.split())
                self._one = None

                if (
                    "SELECT article_id, raw_url, last_staged_key, inflight_staging_key, "
                    "phase2_state, last_body_content_hash, superseded_by FROM ctl.article_registry"
                ) in q:
                    art = conn.registry.get(params[0])
                    if art is not None:
                        self._one = (
                            art["article_id"],
                            art["raw_url"],
                            art["last_staged_key"],
                            art["inflight_staging_key"],
                            art["phase2_state"],
                            art["last_body_content_hash"],
                            art["superseded_by"],
                        )
                    return

                if "FROM ctl.host_state" in q:
                    host = params["host"] if isinstance(params, dict) else params[0]
                    hs = conn.host_state.get(host)
                    if hs is not None:
                        self._one = (
                            hs["host"],
                            None,
                            None,
                            None,
                            5.0,
                            hs["tdm_reserved"],
                            None,
                            hs.get("tdm_expires_at"),
                            hs.get("tdm_source", "header"),
                            hs.get("tdmrep_json"),
                            T0,
                            None,
                            0,
                            None,
                            T0,
                        )
                    return

                if "INSERT INTO ctl.url_aliases" in q:
                    alias_hash, url, kind, article_id = params
                    if alias_hash not in conn.aliases:
                        conn.aliases[alias_hash] = (url, kind, article_id)
                        self._one = (alias_hash, url, kind, article_id)
                    return

                if "SELECT alias_hash, url, kind, article_id FROM ctl.url_aliases" in q:
                    entry = conn.aliases.get(params[0])
                    if entry is not None:
                        self._one = (params[0], entry[0], entry[1], entry[2])
                    return

                if "SELECT version, inflight_staging_key FROM ctl.article_registry" in q:
                    art = conn.registry.get(params[0])
                    if art is not None:
                        self._one = (art["version"], art["inflight_staging_key"])
                    return

                if "SET version = %s, inflight_staging_key = %s" in q:
                    (new_ver, key, _src, _raw, _set_p2, _set_p2_ts, art_id) = params
                    art = conn.registry[art_id]
                    art["version"] = new_ver
                    art["inflight_staging_key"] = key
                    return

                if "INSERT INTO ops.staged_log" in q:
                    staging_key, article_id, version, hour, path, emitted_key = params
                    conn.staged_log[staging_key] = {
                        "staging_key": staging_key,
                        "article_id": article_id,
                        "version": version,
                        "hour": hour,
                        "path": path,
                        "state": "intended",
                        "emitted_key": emitted_key,
                    }
                    return

                if "SELECT inflight_staging_key FROM ctl.article_registry" in q:
                    art = conn.registry.get(params[0])
                    if art is not None:
                        self._one = (art["inflight_staging_key"],)
                    return

                if "UPDATE ops.staged_log SET state = 'written'" in q:
                    _w, staging_key, article_id = params
                    rec = conn.staged_log.get(staging_key)
                    if rec is not None and rec["article_id"] == article_id:
                        rec["state"] = "written"
                        self._one = (staging_key,)
                    return

                if "SET last_staged_key = %s" in q:
                    staging_key, expected_inflight, _fp, art_id = params
                    art = conn.registry[art_id]
                    art["last_staged_key"] = staging_key
                    if art["inflight_staging_key"] == expected_inflight:
                        art["inflight_staging_key"] = None
                    return

                if "SELECT last_body_content_hash, phase2_state, phase2_recheck_done" in q:
                    art = conn.registry.get(params[0])
                    if art is not None:
                        self._one = (
                            art["last_body_content_hash"],
                            art["phase2_state"],
                            art["phase2_recheck_done"],
                        )
                    return

                if (
                    "SELECT phase2_state, phase2_due_at, phase2_recheck_done, "
                    "last_body_content_hash"
                ) in q:
                    art = conn.registry.get(params[0])
                    if art is not None:
                        self._one = (
                            art["phase2_state"],
                            art["phase2_due_at"],
                            art["phase2_recheck_done"],
                            art["last_body_content_hash"],
                        )
                    return

                if "SET phase2_state = 'frozen', phase2_recheck_done = TRUE" in q:
                    if len(params) == 2:
                        _now, art_id = params
                        body_hash = None
                    else:
                        _now, body_hash, art_id = params
                    art = conn.registry[art_id]
                    art["phase2_state"] = "frozen"
                    art["phase2_recheck_done"] = True
                    art["phase2_due_at"] = None
                    if body_hash is not None:
                        art["last_body_content_hash"] = body_hash
                    return

                if "SET phase2_state = 'done', phase2_due_at = %s" in q:
                    due_at, _now, body_hash, art_id = params
                    art = conn.registry[art_id]
                    art["phase2_state"] = "done"
                    art["phase2_due_at"] = due_at
                    if body_hash is not None:
                        art["last_body_content_hash"] = body_hash
                    return

                if "SET phase2_state = 'skipped'" in q:
                    _now, art_id = params
                    art = conn.registry[art_id]
                    if art["phase2_state"] in ("pending", "enqueued", "done", "recheck_enqueued"):
                        art["phase2_state"] = "skipped"
                        art["phase2_due_at"] = None
                    return

                if "INSERT INTO ops.quality_counts" in q:
                    if "pages_fetched" in q:
                        day, src_id, lang, pages, bodies = params
                        q_entry = conn.quality_counts.setdefault(
                            (day, src_id, lang),
                            {
                                "pages_fetched": 0,
                                "bodies_stored": 0,
                                "body_too_short": 0,
                                "empty_extractions": 0,
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "articles_staged": 0,
                            },
                        )
                        q_entry["pages_fetched"] += pages
                        q_entry["bodies_stored"] += bodies
                    elif "lang_checks" in q:
                        day, src_id, lang, checks_delta, disag_delta = params
                        q_entry = conn.quality_counts.setdefault(
                            (day, src_id, lang),
                            {
                                "pages_fetched": 0,
                                "bodies_stored": 0,
                                "body_too_short": 0,
                                "empty_extractions": 0,
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "articles_staged": 0,
                            },
                        )
                        q_entry["lang_checks"] = q_entry.get("lang_checks", 0) + checks_delta
                        q_entry["lang_disagreement"] += disag_delta
                    elif "articles_staged" in q:
                        day, src_id, lang, staged_d, sum_d, date_d = params
                        q_entry = conn.quality_counts.setdefault(
                            (day, src_id, lang),
                            {
                                "pages_fetched": 0,
                                "bodies_stored": 0,
                                "body_too_short": 0,
                                "empty_extractions": 0,
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "articles_staged": 0,
                            },
                        )
                        q_entry["articles_staged"] = q_entry.get("articles_staged", 0) + staged_d
                        for col in (
                            "summary_rss",
                            "summary_meta_description",
                            "summary_none",
                        ):
                            if col in q:
                                q_entry[col] = q_entry.get(col, 0) + sum_d
                        for col in (
                            "date_jsonld",
                            "date_html_meta",
                            "date_feed",
                            "date_warc_date",
                            "date_first_seen",
                        ):
                            if col in q:
                                q_entry[col] = q_entry.get(col, 0) + date_d
                    else:
                        day, src_id, lang, delta = params
                        q_entry = conn.quality_counts.setdefault(
                            (day, src_id, lang),
                            {
                                "pages_fetched": 0,
                                "bodies_stored": 0,
                                "body_too_short": 0,
                                "empty_extractions": 0,
                                "lang_checks": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
                                "articles_staged": 0,
                            },
                        )
                        for col in (
                            "body_too_short",
                            "empty_extractions",
                            "lang_disagreement",
                            "unsupported_language",
                        ):
                            if col in q:
                                q_entry[col] += delta
                    return

                if "FROM ctl.blocklist" in q:
                    if len(params) == 2:
                        hosts, url = params
                        if ("url", str(url)) in conn.blocklist or any(
                            ("host", str(h)) in conn.blocklist for h in hosts
                        ):
                            self._one = (1,)
                    else:
                        (hosts,) = params
                        if any(("host", str(h)) in conn.blocklist for h in hosts):
                            self._one = (1,)
                    return

                if "INSERT INTO ops.outcome_log" in q:
                    outcome_key = str(params[0])
                    conn.outcome_log.setdefault(
                        outcome_key,
                        {
                            "outcome_key": outcome_key,
                            "outcome_kind": params[4],
                            "reason_code": params[5],
                            "quarantine_pointer": params[13],
                        },
                    )
                    return

                if "INSERT INTO ops.reason_counts" in q:
                    day, outcome_kind, reason_code, src_id, delta = params
                    key = (day, outcome_kind, reason_code, src_id)
                    conn.reason_counts[key] = conn.reason_counts.get(key, 0) + delta
                    return

                raise AssertionError(f"Unexpected SQL: {q}")

            def fetchone(self) -> tuple[Any, ...] | None:
                return self._one

        return _Cur()


def _seed_cfg() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/world/rss.xml"],
                article_hosts=["www.bbc.co.uk", "www.bbc.com"],
                article_path_allow=["^/news/"],
            )
        ],
    )


def _seed_phase1_state(conn: _FakePhase2Conn, s3: _FakeS3, snap: StagedArticleUpsert) -> str:
    key = f"staging/v1/path=live/dt=2026-11-29/hour=14/{snap.article_id}-1.json.gz"
    s3.buckets["nse-staging"][key] = (serialize_snapshot(snap), "gzip")
    conn.registry[snap.article_id] = {
        "article_id": snap.article_id,
        "raw_url": snap.raw_url,
        "last_staged_key": key,
        "inflight_staging_key": None,
        "phase2_state": "enqueued",
        "phase2_due_at": None,
        "phase2_recheck_done": False,
        "last_body_content_hash": None,
        "superseded_by": None,
        "version": 1,
    }
    conn.aliases[snap.article_id] = (snap.raw_url, "raw", snap.article_id)
    return key


def test_processor_phase2_follows_superseded_by_and_enriches_survivor() -> None:
    conn = _FakePhase2Conn()
    s3 = _FakeS3()
    embedder = _StubEmbedder()
    processor = Processor(
        seed_config=_seed_cfg(),
        embedder=embedder,
        staging_bucket="nse-staging",
        pipeline_version="1.0.0",
    )

    survivor = _base_snapshot()
    _seed_phase1_state(conn, s3, survivor)
    loser_id = "loser-article-id"
    conn.registry[loser_id] = {
        "article_id": loser_id,
        "raw_url": "https://www.bbc.co.uk/news/articles/loser",
        "last_staged_key": None,
        "inflight_staging_key": None,
        "phase2_state": "enqueued",
        "phase2_due_at": None,
        "phase2_recheck_done": False,
        "last_body_content_hash": None,
        "superseded_by": survivor.article_id,
        "version": 1,
    }

    html = (
        b"<!doctype html><html lang='en'><head>"
        b"<title>Ignored Page Title</title>"
        b"<link rel='canonical' href='https://www.bbc.com/news/articles/c4g7xk2v9q1o'>"
        b"<meta name='description' content='Meta description ignored'>"
        b'<script type="application/ld+json">'
        b'{"@context":"https://schema.org","@type":"NewsArticle",'
        b'"datePublished":"2026-11-29T12:15:00Z"}'
        b"</script>"
        b"</head><body><article>"
        b"<p>European energy ministers gathered in Brussels on Sunday to ratify a landmark "
        b"offshore wind and cross-border electricity grid expansion treaty covering twelve "
        b"member states and committing forty billion euros through 2032.</p>"
        b"<p>Transmission operators will coordinate subsea cables and grid storage hubs "
        b"across the North Sea and Atlantic coast to stabilize renewable generation.</p>"
        b"</article></body></html>"
    )
    bronze_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/page1.gz"
    s3.buckets["nse-bronze"][bronze_key] = (gzip.compress(html), "gzip")

    msg = ProcessMessage(
        kind="article_page",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/loser",
        bronze_pointer=f"s3://nse-bronze/{bronze_key}",
        article_id=loser_id,
        final_url="https://www.bbc.co.uk/news/articles/redirected",
        fetched_at=T1,
        http_status=200,
    )

    res = processor.process_message(cast(Any, conn), s3, msg, now=T1)
    assert res.status == "staged"
    assert res.article_id == survivor.article_id
    assert res.version == 2
    assert res.snapshot is not None
    assert res.snapshot.summary_source == "rss"
    assert res.snapshot.summary == survivor.summary
    assert res.snapshot.content_quality == 3
    assert res.snapshot.published_day == date(2026, 11, 29)
    assert res.snapshot.published_at_source == "jsonld"
    assert res.snapshot.canonical_url == "https://www.bbc.com/news/articles/c4g7xk2v9q1o"
    assert res.snapshot.embedding_input == "title_body"
    assert len(embedder.embedded_passages) == 1

    persisted = deserialize_snapshot(s3.buckets["nse-staging"][res.staging_key or ""][0])
    assert isinstance(persisted, StagedArticleUpsert)
    assert persisted.version == 2
    assert {a.kind for a in persisted.aliases} == {"raw", "redirect", "canonical"}
    assert conn.registry[survivor.article_id]["phase2_state"] == "done"

    # Re-check with identical HTML returns skipped_unchanged, creates NO v3, and freezes!
    conn.registry[survivor.article_id]["phase2_state"] = "recheck_enqueued"
    recheck_msg = msg.model_copy(update={"article_id": survivor.article_id, "recheck": True})
    recheck_res = processor.process_message(cast(Any, conn), s3, recheck_msg, now=T2)
    assert recheck_res.status == "skipped_unchanged"
    assert recheck_res.version is None
    assert conn.registry[survivor.article_id]["version"] == 2
    assert conn.registry[survivor.article_id]["phase2_state"] == "frozen"
    assert conn.registry[survivor.article_id]["phase2_recheck_done"] is True


def test_processor_phase2_short_body_invalid_and_tdm_opt_out() -> None:
    conn = _FakePhase2Conn()
    s3 = _FakeS3()
    embedder = _StubEmbedder()
    processor = Processor(
        seed_config=_seed_cfg(),
        embedder=embedder,
        staging_bucket="nse-staging",
    )

    snap = _base_snapshot()
    v1_key = _seed_phase1_state(conn, s3, snap)

    # 1. Empty extraction -> invalid, Phase 1 snapshot untouched.
    empty_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/empty.gz"
    s3.buckets["nse-bronze"][empty_key] = (gzip.compress(b"<html><body></body></html>"), "gzip")
    res_empty = processor.process_article_page(
        cast(Any, conn),
        s3,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=snap.raw_url,
            bronze_pointer=f"s3://nse-bronze/{empty_key}",
            article_id=snap.article_id,
        ),
        now=T1,
    )
    assert res_empty.status == "invalid"
    assert res_empty.reason == InvalidReason.EMPTY_EXTRACTION
    assert conn.registry[snap.article_id]["last_staged_key"] == v1_key
    assert conn.quality_counts[(date(2026, 11, 29), "bbc-news", "en")]["empty_extractions"] == 1

    # 2. Short body (< 200 chars) -> filtered BODY_TOO_SHORT, NOT quarantined, quality <= 2.
    short_html = (
        b"<!doctype html><html lang='en'><head><title>Short</title></head>"
        b"<body><article><p>Brief breaking update from Brussels.</p></article></body></html>"
    )
    short_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/short.gz"
    s3.buckets["nse-bronze"][short_key] = (gzip.compress(short_html), "gzip")
    res_short = processor.process_article_page(
        cast(Any, conn),
        s3,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=snap.raw_url,
            bronze_pointer=f"s3://nse-bronze/{short_key}",
            article_id=snap.article_id,
            final_url=snap.raw_url,
        ),
        now=T1,
    )
    assert res_short.status == "filtered"
    assert res_short.reason == FilteredReason.BODY_TOO_SHORT
    assert conn.quality_counts[(date(2026, 11, 29), "bbc-news", "en")]["body_too_short"] == 1

    # 3. TDM opt-out in host_state -> filtered TDM_OPT_OUT, no body stored.
    conn.host_state["www.bbc.co.uk"] = {"host": "www.bbc.co.uk", "tdm_reserved": True}
    res_tdm = processor.process_article_page(
        cast(Any, conn),
        s3,
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=snap.raw_url,
            bronze_pointer=f"s3://nse-bronze/{short_key}",
            article_id=snap.article_id,
        ),
        now=T1,
    )
    assert res_tdm.status == "filtered"
    assert res_tdm.reason == FilteredReason.TDM_OPT_OUT
    assert conn.registry[snap.article_id]["phase2_state"] == "skipped"


def test_normalize_url_import_smoke() -> None:
    assert (
        normalize_url("https://www.bbc.co.uk/news/articles/x?utm_source=feed")
        == "https://www.bbc.co.uk/news/articles/x"
    )
