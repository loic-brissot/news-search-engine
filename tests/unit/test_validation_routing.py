"""Offline unit tests for phase-aware validation, reason codes, quarantine, and admin tools."""

from __future__ import annotations

import gzip
import json
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast

import psycopg
import pytest

from nse.admin import cli as admin_cli
from nse.admin.dlq import redrive_dlq, resolve_dlq_pair
from nse.admin.quarantine import replay_quarantine, resolve_quarantine_prefix
from nse.config import Settings
from nse.contracts import (
    ALL_FILTERED_REASONS,
    ALL_INVALID_REASONS,
    EMBEDDING_DIM,
    FilteredReason,
    InvalidReason,
    OutcomeKind,
    ProcessMessage,
    StagedArticleUpsert,
)
from nse.extraction import extract_article
from nse.langid import identify_language
from nse.seeds import LanguageAnalyzerConfig, PublisherConfig, SeedConfig
from nse.staging.merge import resolve_published_at
from nse.validation import (
    QuarantineEnvelope,
    build_quarantine_envelope,
    build_quarantine_key,
    resolve_quarantine_host,
    route_filtered_outcome,
    route_invalid_outcome,
    validate_date_not_absurd,
    validate_feed_xml,
    validate_fetch_politeness,
    validate_phase1_feed_item,
    validate_phase2_extraction,
    validate_staged_snapshot_contract,
    validate_stale_in_crawl,
)
from nse.workers.processor import Processor, resolve_phase1_published_at

T0 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)


def _seed_config() -> SeedConfig:
    return SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english"),
            "fr": LanguageAnalyzerConfig(base="french"),
            "de": LanguageAnalyzerConfig(base="german"),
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


class _StubEmbedder:
    @property
    def embedding_model(self) -> str:
        return "multilingual-e5-small@test"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def embed_query(self, text: str) -> list[float]:
        return [0.01] * EMBEDDING_DIM

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [[0.01] * EMBEDDING_DIM for _ in texts]

    def embed_passage(self, text: str) -> list[float]:
        return [0.02] * EMBEDDING_DIM

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [[0.02] * EMBEDDING_DIM for _ in texts]


class _InMemoryValidationConn:
    class _Info:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    def __init__(self) -> None:
        self.info = self._Info()
        self.blocklist: set[tuple[str, str]] = set()
        self.reason_counts: dict[tuple[date, str, str, str], int] = {}
        self.quality_counts: dict[tuple[date, str, str], dict[str, int]] = {}
        self.outcome_log: dict[str, dict[str, Any]] = {}
        self.registry: dict[str, dict[str, Any]] = {}
        self.aliases: dict[str, tuple[str, str, str]] = {}
        self.staged_log: dict[str, dict[str, Any]] = {}
        self.host_state: dict[str, dict[str, Any]] = {}

    def transaction(self) -> Any:
        class _Tx:
            def __enter__(self) -> _Tx:
                return self

            def __exit__(self, *args: object) -> None:
                return None

        return _Tx()

    def cursor(self) -> Any:
        conn = self

        class _Cur:
            def __init__(self) -> None:
                self._one: tuple[Any, ...] | None = None

            def __enter__(self) -> _Cur:
                return self

            def __exit__(self, *args: object) -> None:
                return None

            def execute(self, query: str, params: Any = ()) -> None:
                q = " ".join(query.split())
                self._one = None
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
                if "INSERT INTO ops.reason_counts" in q:
                    day, kind, reason, source_id, delta = params
                    key = (day, kind, reason, source_id)
                    conn.reason_counts[key] = conn.reason_counts.get(key, 0) + delta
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
                        day, src_id, lang, staged_d, _sum_d, _date_d = params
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
                    else:
                        day, src_id, lang, delta = params
                        q_entry = conn.quality_counts.setdefault(
                            (day, src_id, lang),
                            {
                                "pages_fetched": 0,
                                "bodies_stored": 0,
                                "body_too_short": 0,
                                "empty_extractions": 0,
                                "lang_disagreement": 0,
                                "unsupported_language": 0,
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
                if "INSERT INTO ops.outcome_log" in q:
                    outcome_key = str(params[0])
                    conn.outcome_log[outcome_key] = {
                        "outcome_key": outcome_key,
                        "hour": params[1],
                        "occurred_at": params[2],
                        "ingest_path": params[3],
                        "outcome_kind": params[4],
                        "reason_code": params[5],
                        "stage": params[6],
                        "source_id": params[7],
                        "host": params[8],
                        "raw_url": params[9],
                        "article_id": params[10],
                        "emitted_key": params[11],
                        "bronze_pointer": params[12],
                        "quarantine_pointer": params[13],
                        "detail": params[14],
                        "pipeline_version": params[15],
                    }
                    return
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
                if "SELECT published_day, first_seen_at, source_id, raw_url" in q:
                    art = conn.registry.get(params[0])
                    if art is not None:
                        self._one = (
                            art["published_day"],
                            art["first_seen_at"],
                            art["source_id"],
                            art["raw_url"],
                        )
                    return
                if "FROM ctl.host_state" in q:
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
                if "SET phase2_state = 'done', phase2_due_at = %s" in q:
                    due_at, _now, body_hash, art_id = params
                    art = conn.registry[art_id]
                    art["phase2_state"] = "done"
                    art["phase2_due_at"] = due_at
                    if body_hash is not None:
                        art["last_body_content_hash"] = body_hash
                    return
                raise AssertionError(f"Unexpected SQL: {q}")

            def fetchone(self) -> tuple[Any, ...] | None:
                return self._one

        return _Cur()


class _FakeS3:
    def __init__(self) -> None:
        self.buckets: dict[str, dict[str, tuple[bytes, str]]] = {
            "nse-bronze": {},
            "nse-staging": {},
            "nse-quarantine": {},
        }

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str = "",
        IfNoneMatch: str = "",
    ) -> dict[str, Any]:
        del ContentType
        self.buckets.setdefault(Bucket, {})[Key] = (Body, ContentEncoding)
        return {"ETag": '"stub"'}

    def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        body, encoding = self.buckets[Bucket][Key]

        class _Body:
            def read(self) -> bytes:
                return body

        return {"Body": _Body(), "ContentEncoding": encoding}

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str,
        ContinuationToken: str = "",
    ) -> dict[str, Any]:
        del ContinuationToken
        keys = sorted(k for k in self.buckets.get(Bucket, {}) if k.startswith(Prefix))
        return {"Contents": [{"Key": k} for k in keys], "IsTruncated": False}


def _produce_filtered_reason(reason: FilteredReason) -> FilteredReason:
    seeds = _seed_config()
    bbc = seeds.get_publisher("bbc-news")

    if reason == FilteredReason.UNSUPPORTED_LANGUAGE:
        lang_res = identify_language(
            title="El gobierno español presenta nuevas inversiones en energía solar",
            summary="El ministerio anunció un plan nacional para modernizar la red eléctrica.",
            declared_lang="es",
            seed_lang="en",
            supported_languages=seeds.supported_languages,
        )
        outcome = validate_phase1_feed_item(
            title="El gobierno español presenta nuevas inversiones en energía solar",
            raw_url="https://www.bbc.co.uk/news/articles/es-1",
            reference_time=T0,
            publisher=bbc,
            lang_result=lang_res,
        )
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.UNSUPPORTED_LANGUAGE
        return cast(FilteredReason, outcome.reason)

    if reason == FilteredReason.ROBOTS_DISALLOWED:
        outcome = validate_fetch_politeness(robots_allowed=False)
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.ROBOTS_DISALLOWED
        return cast(FilteredReason, outcome.reason)

    if reason == FilteredReason.TDM_OPT_OUT:
        extraction = extract_article(
            b"<html><body><article><p>" + b"A" * 220 + b"</p></article></body></html>",
            url="https://www.bbc.co.uk/news/articles/tdm-1",
        )
        outcome = validate_phase2_extraction(
            extraction,
            reference_time=T0,
            tdm_reserved=True,
        )
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.TDM_OPT_OUT
        return cast(FilteredReason, outcome.reason)

    if reason == FilteredReason.BODY_TOO_SHORT:
        extraction = extract_article(
            b"<html><head><title>Short</title></head>"
            b"<body><article><p>Too short.</p></article></body></html>",
            url="https://www.bbc.co.uk/news/articles/short-1",
        )
        outcome = validate_phase2_extraction(extraction, reference_time=T0)
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.BODY_TOO_SHORT
        return cast(FilteredReason, outcome.reason)

    if reason == FilteredReason.STALE_IN_CRAWL:
        outcome = validate_stale_in_crawl(
            T0 - timedelta(days=45),
            warc_date=T0,
        )
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.STALE_IN_CRAWL
        return cast(FilteredReason, outcome.reason)

    if reason == FilteredReason.HOST_BUDGET_EXCEEDED:
        outcome = validate_fetch_politeness(host_budget_exceeded=True)
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.HOST_BUDGET_EXCEEDED
        return cast(FilteredReason, outcome.reason)

    if reason == FilteredReason.BLOCKED:
        conn = _InMemoryValidationConn()
        conn.blocklist.add(("host", "www.bbc.co.uk"))
        outcome = validate_phase1_feed_item(
            title="Blocked host headline",
            raw_url="https://www.bbc.co.uk/news/articles/blocked-1",
            reference_time=T0,
            publisher=bbc,
            conn=cast(Any, conn),
        )
        assert outcome.outcome_kind == OutcomeKind.FILTERED
        assert outcome.reason == FilteredReason.BLOCKED
        return cast(FilteredReason, outcome.reason)

    raise AssertionError(f"Unhandled FilteredReason: {reason!r}")


def _produce_invalid_reason(reason: InvalidReason) -> InvalidReason:
    if reason == InvalidReason.UNPARSABLE_XML:
        parsed, outcome = validate_feed_xml(
            b"<<<not valid xml>>>",
            feed_url="https://feeds.bbci.co.uk/news/world/rss.xml",
        )
        assert parsed is None
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.UNPARSABLE_XML
        return cast(InvalidReason, outcome.reason)

    if reason == InvalidReason.MISSING_TITLE:
        outcome = validate_phase1_feed_item(
            title="   ",
            raw_url="https://www.bbc.co.uk/news/articles/no-title",
            reference_time=T0,
        )
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.MISSING_TITLE
        return cast(InvalidReason, outcome.reason)

    if reason == InvalidReason.INVALID_URL:
        outcome = validate_phase1_feed_item(
            title="Valid Headline",
            raw_url="ftp://www.bbc.co.uk/news/articles/bad",
            reference_time=T0,
        )
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.INVALID_URL
        return cast(InvalidReason, outcome.reason)

    if reason == InvalidReason.ABSURD_DATE:
        outcome = validate_phase1_feed_item(
            title="Pre-1990 Date",
            raw_url="https://www.bbc.co.uk/news/articles/old-date",
            published_at=datetime(1975, 1, 1, 0, 0, tzinfo=UTC),
            reference_time=T0,
        )
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.ABSURD_DATE
        return cast(InvalidReason, outcome.reason)

    if reason == InvalidReason.ENCODING_ERROR:
        extraction = extract_article(
            b"\xff\xfe\xfd\x81\x8d\x8f",
            url="https://www.bbc.co.uk/news/articles/bad-enc",
        )
        outcome = validate_phase2_extraction(extraction, reference_time=T0)
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.ENCODING_ERROR
        return cast(InvalidReason, outcome.reason)

    if reason == InvalidReason.EMPTY_EXTRACTION:
        extraction = extract_article(
            b"<html><head><title>Empty</title></head><body></body></html>",
            url="https://www.bbc.co.uk/news/articles/empty-html",
        )
        outcome = validate_phase2_extraction(extraction, reference_time=T0)
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.EMPTY_EXTRACTION
        return cast(InvalidReason, outcome.reason)

    if reason == InvalidReason.SCHEMA_VALIDATION_FAILED:
        model, outcome = validate_staged_snapshot_contract(
            {
                "article_id": "art-1",
                "version": 1,
                "published_day": "2026-11-29",
                "ingest_path": "live",
                "source_id": "bbc-news",
                "raw_url": "https://www.bbc.co.uk/news/articles/bad-schema",
                "lang": "en",
                "lang_confidence": 2.5,  # invalid (> 1.0)
                "lang_source": "detected",
                "title": "Bad Confidence",
                "summary_source": "none",
                "published_at": T0,
                "published_at_source": "feed",
                "first_seen_at": T0,
                "staged_at": T0,
                "content_quality": 1,
                "bronze_pointer": "s3://nse-bronze/a.gz",
                "embedding_model": "e5",
                "embedding_input": "title",
                "embedding": [0.1] * 3,  # invalid dim
                "pipeline_version": "1.0.0",
            }
        )
        assert model is None
        assert outcome.outcome_kind == OutcomeKind.INVALID
        assert outcome.reason == InvalidReason.SCHEMA_VALIDATION_FAILED
        return cast(InvalidReason, outcome.reason)

    raise AssertionError(f"Unhandled InvalidReason: {reason!r}")


def test_ac1_every_filtered_and_invalid_reason_code_covered() -> None:
    """AC #1: Every FilteredReason and InvalidReason in D8 is produced deterministically."""
    produced_filtered = {_produce_filtered_reason(reason) for reason in FilteredReason}
    produced_invalid = {_produce_invalid_reason(reason) for reason in InvalidReason}

    assert produced_filtered == set(ALL_FILTERED_REASONS)
    assert produced_invalid == set(ALL_INVALID_REASONS)


def test_absurd_date_vs_normal_one_hour_future_fallback_distinction() -> None:
    """Dates < 1990 or > ref + 365d or unparseable are absurd; +3h falls back per §4.3."""
    # Pre-1990 -> ABSURD_DATE
    assert (
        validate_date_not_absurd(
            datetime(1989, 12, 31, 23, 59, tzinfo=UTC),
            reference_time=T0,
        ).reason
        == InvalidReason.ABSURD_DATE
    )
    # Far future (> 365d) -> ABSURD_DATE
    assert (
        validate_date_not_absurd(T0 + timedelta(days=366), reference_time=T0).reason
        == InvalidReason.ABSURD_DATE
    )
    # Unparseable string -> ABSURD_DATE
    assert (
        validate_date_not_absurd("not-a-valid-date", reference_time=T0).reason
        == InvalidReason.ABSURD_DATE
    )
    # Naive datetime -> ABSURD_DATE
    assert (
        validate_date_not_absurd(datetime(2026, 11, 29, 12, 0), reference_time=T0).reason
        == InvalidReason.ABSURD_DATE
    )

    # Normal > 1h future date (e.g. +3h timezone skew) -> valid, falls back to next source (§4.3)
    skewed_future = T0 + timedelta(hours=3)
    assert validate_date_not_absurd(skewed_future, reference_time=T0).valid is True
    first_seen = T0 - timedelta(minutes=10)
    resolved_dt, resolved_source = resolve_phase1_published_at(
        skewed_future,
        first_seen_at=first_seen,
        now=T0,
    )
    assert resolved_dt == first_seen
    assert resolved_source == "first_seen"

    # Phase 2 fallback from > 1h future jsonld date to feed date
    feed_dt = T0 - timedelta(minutes=30)
    p2_dt, p2_src = resolve_published_at(
        [(skewed_future, "jsonld"), (feed_dt, "feed"), (first_seen, "first_seen")],
        reference_time=T0,
        first_seen_at=first_seen,
    )
    assert p2_dt == feed_dt
    assert p2_src == "feed"


def test_phase1_path_allow_and_no_200_char_body_check() -> None:
    seeds = _seed_config()
    bbc = seeds.get_publisher("bbc-news")

    # Non-news path is filtered when publisher defines article_path_allow
    disallowed = validate_phase1_feed_item(
        title="Football live blog",
        raw_url="https://www.bbc.co.uk/sport/football/123",
        reference_time=T0,
        publisher=bbc,
    )
    assert disallowed.valid is False
    assert disallowed.outcome_kind == OutcomeKind.FILTERED
    assert disallowed.reason == FilteredReason.BLOCKED

    # Phase 1 does NOT apply the 200-char body check (even with no summary at all)
    allowed = validate_phase1_feed_item(
        title="Short headline only",
        raw_url="https://www.bbc.co.uk/news/articles/short-headline",
        reference_time=T0,
        publisher=bbc,
    )
    assert allowed.valid is True


def test_ac2_phase2_short_body_keeps_quality_2_and_never_quarantines() -> None:
    """AC #2: Short body in Phase 2 keeps quality=2, reason=body_too_short, no quarantine."""
    conn = _InMemoryValidationConn()
    s3 = _FakeS3()
    processor = Processor(
        seed_config=_seed_config(),
        embedder=_StubEmbedder(),
        staging_bucket="nse-staging",
        quarantine_bucket="nse-quarantine",
    )

    art_id = "art-short-ac2"
    raw_url = "https://www.bbc.co.uk/news/articles/short-ac2"
    v1_snap = StagedArticleUpsert(
        article_id=art_id,
        version=1,
        published_day=date(2026, 11, 29),
        ingest_path="live",
        source_id="bbc-news",
        raw_url=raw_url,
        url_host="www.bbc.co.uk",
        lang="en",
        lang_confidence=0.95,
        lang_source="detected",
        title="Short article update",
        summary="Original RSS summary under 200 chars.",
        summary_source="rss",
        published_at=T0 - timedelta(minutes=20),
        published_at_source="feed",
        first_seen_at=T0 - timedelta(minutes=15),
        staged_at=T0 - timedelta(minutes=10),
        content_quality=2,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        feed_bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        embedding_model="multilingual-e5-small@test",
        embedding_input="title_summary",
        embedding=[0.02] * EMBEDDING_DIM,
        pipeline_version="1.0.0",
    )
    v1_key = f"staging/v1/path=live/dt=2026-11-29/hour=14/{art_id}-1.json.gz"
    s3.buckets["nse-staging"][v1_key] = (gzip.compress(v1_snap.model_dump_json().encode()), "gzip")
    conn.registry[art_id] = {
        "article_id": art_id,
        "published_day": date(2026, 11, 29),
        "first_seen_at": v1_snap.first_seen_at,
        "source_id": "bbc-news",
        "raw_url": raw_url,
        "version": 1,
        "last_staged_key": v1_key,
        "inflight_staging_key": None,
        "phase2_state": "enqueued",
        "phase2_due_at": None,
        "phase2_recheck_done": False,
        "last_body_content_hash": None,
        "superseded_by": None,
    }

    short_html = (
        b"<!doctype html><html lang='en'><head><title>Short</title>"
        b"<link rel='canonical' href='https://www.bbc.com/news/articles/short-ac2'></head>"
        b"<body><article><p>Brief update under 200 chars.</p></article></body></html>"
    )
    bronze_key = "bronze/v1/kind=article/host=www.bbc.co.uk/dt=2026-11-29/short.gz"
    s3.buckets["nse-bronze"][bronze_key] = (gzip.compress(short_html), "gzip")

    res = processor.process_article_page(
        cast(Any, conn),
        cast(Any, s3),
        ProcessMessage(
            kind="article_page",
            source_id="bbc-news",
            raw_url=raw_url,
            bronze_pointer=f"s3://nse-bronze/{bronze_key}",
            article_id=art_id,
            final_url=raw_url,
        ),
        now=T0,
    )

    assert res.status == "filtered"
    assert res.reason == FilteredReason.BODY_TOO_SHORT
    assert res.quarantine_key is None
    assert res.quarantine_pointer is None
    assert s3.buckets["nse-quarantine"] == {}
    assert res.snapshot is not None
    assert res.snapshot.content_quality == 2
    assert res.snapshot.body_text is None
    assert conn.reason_counts[(date(2026, 11, 29), "filtered", "body_too_short", "bbc-news")] == 1
    assert conn.quality_counts[(date(2026, 11, 29), "bbc-news", "en")]["body_too_short"] == 1
    assert len(conn.outcome_log) == 1
    logged = next(iter(conn.outcome_log.values()))
    assert logged["outcome_kind"] == "filtered"
    assert logged["reason_code"] == "body_too_short"
    assert logged["quarantine_pointer"] is None


def test_quarantine_envelope_serialization_and_key_format() -> None:
    conn = _InMemoryValidationConn()
    s3 = _FakeS3()
    msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="not-a-url",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/b.gz",
        title="Headline",
        emitted_key="feed:item:1",
    )
    routed = route_invalid_outcome(
        cast(Any, conn),
        s3,
        quarantine_bucket="nse-quarantine",
        source_id="bbc-news",
        reason=InvalidReason.INVALID_URL,
        error="Malformed URL",
        stage="validate",
        ingest_path="live",
        occurred_at=T0,
        raw_url="not-a-url",
        emitted_key="feed:item:1",
        bronze_pointer=msg.bronze_pointer,
        pipeline_version="1.0.0",
        replay_message=msg,
        replay_queue="process",
    )

    assert routed.outcome_kind == OutcomeKind.INVALID
    assert routed.quarantine_key is not None
    assert routed.quarantine_key.startswith("quarantine/v1/host=feeds.bbci.co.uk/dt=2026-11-29/")
    assert routed.quarantine_key.endswith(".json")
    assert routed.quarantine_pointer == f"s3://nse-quarantine/{routed.quarantine_key}"

    raw_bytes, _ = s3.buckets["nse-quarantine"][routed.quarantine_key]
    envelope = QuarantineEnvelope.model_validate_json(raw_bytes.decode("utf-8"))
    assert envelope.reason_code == "invalid_url"
    assert envelope.bronze_pointer == msg.bronze_pointer
    assert envelope.quarantine_pointer == routed.quarantine_pointer
    assert envelope.host == "feeds.bbci.co.uk"
    assert envelope.source_id == "bbc-news"
    assert envelope.raw_url == "not-a-url"
    assert envelope.error == "Malformed URL"
    assert envelope.quarantined_at == T0
    assert envelope.replay_message is not None
    assert ProcessMessage.model_validate(envelope.replay_message) == msg

    # Route filtered never touches quarantine
    filt = route_filtered_outcome(
        cast(Any, conn),
        source_id="bbc-news",
        reason=FilteredReason.BLOCKED,
        occurred_at=T0,
        raw_url="https://www.bbc.co.uk/news/1",
    )
    assert filt.quarantine_key is None
    assert len(s3.buckets["nse-quarantine"]) == 1

    # Host fallback & key helper checks
    assert (
        resolve_quarantine_host(raw_url="javascript:alert(1)", source_id="bbc-news") == "bbc-news"
    )
    assert resolve_quarantine_host() == "unknown"
    assert (
        build_quarantine_key("WWW.BBC.CO.UK.", T0, "ABCD")
        == "quarantine/v1/host=www.bbc.co.uk/dt=2026-11-29/abcd.json"
    )
    env2 = build_quarantine_envelope(
        reason=InvalidReason.EMPTY_EXTRACTION,
        stage="extract",
        ingest_path="live",
        source_id="bbc-news",
        host="www.bbc.co.uk",
        raw_url="https://www.bbc.co.uk/news/1",
        article_id="art-1",
        emitted_key=None,
        bronze_pointer="s3://nse-bronze/x.gz",
        quarantine_pointer="s3://nse-quarantine/quarantine/v1/host=www.bbc.co.uk/dt=2026-11-29/1.json",
        error="empty",
        quarantined_at=T0,
        replay_message=None,
    )
    assert env2.replay_message is None


def test_admin_quarantine_replay_dry_run_blocklist_and_cli_parsing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = _InMemoryValidationConn()
    s3 = _FakeS3()
    settings = Settings()

    class _FakeSQS:
        def __init__(self) -> None:
            self.sent: list[dict[str, str]] = []

        def get_queue_url(self, *, QueueName: str) -> dict[str, str]:
            return {"QueueUrl": f"https://sqs.eu-west-1.amazonaws.com/123/{QueueName}"}

        def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, str]:
            self.sent.append({"QueueUrl": QueueUrl, "MessageBody": MessageBody})
            return {"MessageId": f"m-{len(self.sent)}"}

    # 1. Replayable non-blocked item
    msg_ok = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/replay-ok",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/ok.gz",
        title="Recovered title",
    )
    route_invalid_outcome(
        cast(Any, conn),
        s3,
        quarantine_bucket=settings.quarantine_bucket,
        source_id="bbc-news",
        reason=InvalidReason.MISSING_TITLE,
        error="missing",
        occurred_at=T0,
        host="www.bbc.co.uk",
        raw_url=msg_ok.raw_url,
        bronze_pointer=msg_ok.bronze_pointer,
        replay_message=msg_ok,
    )

    # 2. Blocklisted host item (must be skipped on replay per §4.4)
    conn.blocklist.add(("host", "blocked.example.com"))
    msg_blocked = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://blocked.example.com/news/story-1",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=blocked.example.com/dt=2026-11-29/blk.gz",
        title="Blocked",
    )
    route_invalid_outcome(
        cast(Any, conn),
        s3,
        quarantine_bucket=settings.quarantine_bucket,
        source_id="bbc-news",
        reason=InvalidReason.EMPTY_EXTRACTION,
        error="empty",
        occurred_at=T0,
        host="blocked.example.com",
        raw_url=msg_blocked.raw_url,
        bronze_pointer=msg_blocked.bronze_pointer,
        replay_message=msg_blocked,
    )

    # 3. Unreplayable feed envelope (no replay_message)
    s3.buckets[settings.quarantine_bucket][
        "quarantine/v1/host=feeds.bbci.co.uk/dt=2026-11-29/feed-bad.json"
    ] = (
        json.dumps({"reason": "unparsable_xml", "host": "feeds.bbci.co.uk"}).encode("utf-8"),
        "",
    )

    sqs = _FakeSQS()

    dry = replay_quarantine(
        cast(Any, conn),
        s3,
        sqs,
        settings=settings,
        dry_run=True,
    )
    assert dry.dry_run is True
    assert dry.inspected == 3
    assert dry.replayed == 0
    assert dry.would_replay == 1
    assert dry.skipped_blocked == 1
    assert dry.skipped_unreplayable == 1
    assert sqs.sent == []

    real = replay_quarantine(
        cast(Any, conn),
        s3,
        sqs,
        settings=settings,
        dry_run=False,
    )
    assert real.inspected == 3
    assert real.replayed == 1
    assert real.would_replay == 1
    assert real.skipped_blocked == 1
    assert real.skipped_unreplayable == 1
    assert len(sqs.sent) == 1
    assert ProcessMessage.model_validate_json(sqs.sent[0]["MessageBody"]) == msg_ok

    # Prefix helper validations
    assert resolve_quarantine_prefix(host="WWW.BBC.CO.UK.", dt="2026-11-29") == (
        None,
        "quarantine/v1/host=www.bbc.co.uk/dt=2026-11-29/",
        None,
    )
    assert resolve_quarantine_prefix(dt="2026-11-29") == (
        None,
        "quarantine/v1/",
        "/dt=2026-11-29/",
    )
    assert resolve_quarantine_prefix(key="s3://nse-quarantine/quarantine/v1/x.json") == (
        "quarantine/v1/x.json",
        None,
        None,
    )
    with pytest.raises(ValueError, match="--key cannot be combined"):
        resolve_quarantine_prefix(key="k.json", host="www.bbc.co.uk")
    with pytest.raises(ValueError, match="--dt must be YYYY-MM-DD"):
        resolve_quarantine_prefix(dt="29-11-2026")

    # CLI wiring smoke
    captured: dict[str, Any] = {}

    def _fake_replay(**kwargs: Any) -> Any:
        captured.update(kwargs)
        return real

    monkeypatch.setattr("nse.admin.cli.run_quarantine_replay", _fake_replay)
    rc = admin_cli.main(
        [
            "quarantine",
            "replay",
            "--host",
            "www.bbc.co.uk",
            "--dt",
            "2026-11-29",
            "--limit",
            "5",
            "--dry-run",
            "--json",
        ]
    )
    assert rc == 0
    assert captured["host"] == "www.bbc.co.uk"
    assert captured["dt"] == "2026-11-29"
    assert captured["limit"] == 5
    assert captured["dry_run"] is True


def test_admin_dlq_redrive_unit_and_cli_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = Settings()

    class _FakeDlqSQS:
        def __init__(self) -> None:
            self.dlq: list[dict[str, str]] = [
                {"MessageId": "id-1", "ReceiptHandle": "rh-1", "Body": '{"a":1}'},
                {"MessageId": "id-2", "ReceiptHandle": "rh-2", "Body": '{"a":2}'},
            ]
            self.source: list[str] = []
            self.visibility_resets: list[tuple[str, int]] = []
            self._inflight_dry: list[dict[str, str]] = []

        def get_queue_url(self, *, QueueName: str) -> dict[str, str]:
            return {"QueueUrl": f"https://sqs.eu-west-1.amazonaws.com/123/{QueueName}"}

        def get_queue_attributes(
            self,
            *,
            QueueUrl: str,
            AttributeNames: Sequence[Any],
        ) -> dict[str, Any]:
            del QueueUrl, AttributeNames
            return {"Attributes": {"ApproximateNumberOfMessages": str(len(self.dlq))}}

        def receive_message(
            self,
            *,
            QueueUrl: str,
            MaxNumberOfMessages: int,
            WaitTimeSeconds: int,
            VisibilityTimeout: int = 30,
        ) -> dict[str, Any]:
            del QueueUrl, WaitTimeSeconds, VisibilityTimeout
            batch = self.dlq[:MaxNumberOfMessages]
            self.dlq = self.dlq[MaxNumberOfMessages:]
            self._inflight_dry.extend(batch)
            return {"Messages": batch}

        def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, str]:
            del QueueUrl
            self.source.append(MessageBody)
            return {"MessageId": f"sent-{len(self.source)}"}

        def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> dict[str, Any]:
            del QueueUrl
            self._inflight_dry = [
                m for m in self._inflight_dry if m["ReceiptHandle"] != ReceiptHandle
            ]
            return {}

        def change_message_visibility(
            self,
            *,
            QueueUrl: str,
            ReceiptHandle: str,
            VisibilityTimeout: int,
        ) -> dict[str, Any]:
            del QueueUrl
            self.visibility_resets.append((ReceiptHandle, VisibilityTimeout))
            restored = [m for m in self._inflight_dry if m["ReceiptHandle"] == ReceiptHandle]
            self._inflight_dry = [
                m for m in self._inflight_dry if m["ReceiptHandle"] != ReceiptHandle
            ]
            self.dlq.extend(restored)
            return {}

    sqs = _FakeDlqSQS()
    assert resolve_dlq_pair(settings, "process") == ("nse-process", "nse-process-dlq")
    assert resolve_dlq_pair(settings, "article-fetch") == (
        "nse-article-fetch",
        "nse-article-fetch-dlq",
    )

    dry = redrive_dlq(sqs, queue="process", settings=settings, dry_run=True)
    assert dry.dry_run is True
    assert dry.inspected == 2
    assert dry.redriven == 0
    assert dry.would_redrive == 2
    assert dry.remaining_approximate == 2
    assert sqs.source == []
    assert sqs.visibility_resets == [("rh-1", 0), ("rh-2", 0)]

    real = redrive_dlq(sqs, queue="process", settings=settings, dry_run=False)
    assert real.inspected == 2
    assert real.redriven == 2
    assert real.would_redrive == 2
    assert real.remaining_approximate == 0
    assert sorted(sqs.source) == ['{"a":1}', '{"a":2}']

    captured: dict[str, Any] = {}

    def _fake_redrive(**kwargs: Any) -> Any:
        captured.update(kwargs)
        return real

    monkeypatch.setattr("nse.admin.cli.run_dlq_redrive", _fake_redrive)
    rc = admin_cli.main(
        ["dlq", "redrive", "--queue", "article-fetch", "--max-messages", "10", "--json"]
    )
    assert rc == 0
    assert captured == {"queue": "article-fetch", "max_messages": 10, "dry_run": False}
