"""Unit tests for identity collisions, survivor choice, tombstones, and 90d retention (TASK-28)."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import pytest

from nse.contracts import (
    EMBEDDING_DIM,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.staging import (
    deserialize_snapshot,
    merge_loser_snapshot_onto_survivor,
    serialize_snapshot,
)
from nse.urls import (
    LOSER_REGISTRY_RETENTION_DAYS,
    ArticleCandidate,
    choose_survivor,
    is_superseded_row_expired,
    resolve_survivor_id,
    url_sha256,
)

T0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
T1 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)


def _vec(val: float = 0.02) -> list[float]:
    return [val] * EMBEDDING_DIM


def _snapshot(
    *,
    article_id: str,
    raw_url: str,
    first_seen_at: datetime,
    published_day: date,
    **overrides: Any,
) -> StagedArticleUpsert:
    base: dict[str, Any] = {
        "article_id": article_id,
        "version": 1,
        "published_day": published_day,
        "ingest_path": "live",
        "source_id": "bbc-news",
        "raw_url": raw_url,
        "canonical_url": None,
        "url_host": "www.bbc.co.uk",
        "feed_guid": None,
        "categories": [],
        "lang": "en",
        "lang_confidence": 0.92,
        "lang_source": "detected",
        "title": "Default Headline",
        "summary": None,
        "summary_source": "none",
        "published_at": first_seen_at,
        "published_at_source": "feed",
        "updated_at": None,
        "first_seen_at": first_seen_at,
        "fetched_at": None,
        "staged_at": first_seen_at,
        "content_quality": 1,
        "content_hash": None,
        "body_text": None,
        "tdm_reserved": False,
        "bronze_pointer": "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        "feed_bronze_pointer": "s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-29/f.gz",
        "embedding_model": "multilingual-e5-small@rev1",
        "embedding_input": "title",
        "embedding": _vec(0.01),
        "aliases": [UrlAliasInput(url=raw_url, alias_hash=url_sha256(raw_url), kind="raw")],
        "pipeline_version": "1.0.0",
    }
    base.update(overrides)
    return StagedArticleUpsert(**base)


# ---------------------------------------------------------------------------
# AC #2: Table-driven survivor choice tests (earliest first_seen_at, tie-break smaller ID)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("candidates", "expected_id"),
    [
        # Earlier first_seen_at wins even when candidate has lexicographically LARGER article_id.
        pytest.param(
            [
                ArticleCandidate(
                    article_id="zzzz" + "0" * 60,
                    first_seen_at=datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="0000" + "a" * 60,
                    first_seen_at=datetime(2026, 11, 29, 10, 0, 1, tzinfo=UTC),
                ),
            ],
            "zzzz" + "0" * 60,
            id="earlier-timestamp-beats-smaller-id",
        ),
        # Earlier first_seen_at wins regardless of input ordering.
        pytest.param(
            [
                ArticleCandidate(
                    article_id="0000" + "a" * 60,
                    first_seen_at=datetime(2026, 11, 29, 10, 0, 1, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="zzzz" + "0" * 60,
                    first_seen_at=datetime(2026, 11, 29, 10, 0, 0, tzinfo=UTC),
                ),
            ],
            "zzzz" + "0" * 60,
            id="earlier-timestamp-second-in-list",
        ),
        # Identical first_seen_at breaks to lexicographically smaller article_id.
        pytest.param(
            [
                ArticleCandidate(
                    article_id="ff" + "0" * 62,
                    first_seen_at=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="0a" + "f" * 62,
                    first_seen_at=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
                ),
            ],
            "0a" + "f" * 62,
            id="exact-tie-breaks-to-smaller-id-1",
        ),
        pytest.param(
            [
                ArticleCandidate(
                    article_id="0a" + "f" * 62,
                    first_seen_at=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="ff" + "0" * 62,
                    first_seen_at=datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC),
                ),
            ],
            "0a" + "f" * 62,
            id="exact-tie-breaks-to-smaller-id-reversed",
        ),
        # Equivalent instants in different UTC offsets tie-break by smaller article_id.
        pytest.param(
            [
                ArticleCandidate(
                    article_id="b" * 64,
                    first_seen_at=datetime(
                        2026, 11, 29, 14, 0, 0, tzinfo=timezone(timedelta(hours=2))
                    ),
                ),
                ArticleCandidate(
                    article_id="a" * 64,
                    first_seen_at=datetime(
                        2026, 11, 29, 7, 0, 0, tzinfo=timezone(timedelta(hours=-5))
                    ),
                ),
            ],
            "a" * 64,
            id="tz-aware-equivalent-instant-tie-breaks-smaller-id",
        ),
        # Non-UTC timezone that is actually earlier in UTC wins over later UTC wall-clock.
        pytest.param(
            [
                ArticleCandidate(
                    article_id="0" * 64,
                    first_seen_at=datetime(2026, 11, 29, 11, 30, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="9" * 64,
                    first_seen_at=datetime(
                        2026, 11, 29, 13, 0, 0, tzinfo=timezone(timedelta(hours=2))
                    ),  # 11:00 UTC!
                ),
            ],
            "9" * 64,
            id="tz-aware-utc-normalization-earlier-instant-wins",
        ),
        # Multi-candidate chain (3+ candidates) picks global earliest, then smallest ID.
        pytest.param(
            [
                ArticleCandidate(
                    article_id="1" * 64,
                    first_seen_at=datetime(2026, 11, 29, 10, 5, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="d" * 64,
                    first_seen_at=datetime(2026, 11, 29, 9, 0, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="c" * 64,
                    first_seen_at=datetime(2026, 11, 29, 9, 0, 0, tzinfo=UTC),
                ),
                ArticleCandidate(
                    article_id="a" * 64,
                    first_seen_at=datetime(2026, 11, 29, 11, 0, 0, tzinfo=UTC),
                ),
            ],
            "c" * 64,
            id="multi-candidate-earliest-plus-tie-break",
        ),
    ],
)
def test_choose_survivor_d7_step4_table(
    candidates: list[ArticleCandidate],
    expected_id: str,
) -> None:
    winner = choose_survivor(candidates)
    assert winner.article_id == expected_id
    assert resolve_survivor_id(candidates) == expected_id


def test_choose_survivor_validation_errors() -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        choose_survivor([])

    with pytest.raises(ValueError, match="timezone-aware"):
        choose_survivor(
            [
                ArticleCandidate(
                    article_id="a" * 64,
                    first_seen_at=datetime(2026, 11, 29, 12, 0, 0),
                )
            ]
        )

    with pytest.raises(ValueError, match="non-empty"):
        choose_survivor([ArticleCandidate(article_id="   ", first_seen_at=T0)])


# ---------------------------------------------------------------------------
# Tombstone construction and loser->survivor snapshot merging
# ---------------------------------------------------------------------------


def test_tombstone_construction_and_round_trip() -> None:
    tombstone = StagedArticleDelete(
        article_id="loser-id-123",
        version=2,
        published_day=date(2026, 11, 29),
        staged_at=T1,
        superseded_by="survivor-id-456",
        reason="identity_collision",
        pipeline_version="1.0.0",
    )
    assert tombstone.op == "delete"
    assert tombstone.superseded_by == "survivor-id-456"
    assert tombstone.reason == "identity_collision"

    loaded = deserialize_snapshot(serialize_snapshot(tombstone))
    assert isinstance(loaded, StagedArticleDelete)
    assert loaded == tombstone


def test_merge_loser_snapshot_onto_survivor_preserves_frozen_day_and_merges_fields() -> None:
    surv_url = "https://www.bbc.co.uk/news/articles/survivor-story"
    loser_url = "https://www.bbc.co.uk/news/articles/loser-story"
    canon_url = "https://www.bbc.com/news/articles/survivor-story"
    surv_id = url_sha256(surv_url)
    loser_id = url_sha256(loser_url)

    survivor_snap = _snapshot(
        article_id=surv_id,
        raw_url=surv_url,
        first_seen_at=T0,
        published_day=date(2026, 11, 28),  # Survivor's frozen published_day!
        title="Survivor Headline",
        summary=None,
        summary_source="none",
        published_at=T0,
        published_at_source="feed",
        content_quality=1,
    )
    loser_body = " ".join(["Long extracted body paragraph from loser fetch."] * 8)
    loser_snap = _snapshot(
        article_id=loser_id,
        raw_url=loser_url,
        first_seen_at=T1,
        published_day=date(2026, 11, 29),
        title="Loser Headline Ignored",
        summary="Loser RSS summary preserved when survivor lacked one.",
        summary_source="rss",
        published_at=datetime(2026, 11, 28, 8, 0, 0, tzinfo=UTC),
        published_at_source="jsonld",
        canonical_url=canon_url,
        feed_guid="loser-guid-99",
        categories=["Energy", "Europe"],
        body_text=loser_body,
        content_hash="loser-body-hash",
        content_quality=3,
        lang="en",
        lang_confidence=0.99,
        lang_source="detected",
    )
    repointed = [UrlAliasInput(url=loser_url, alias_hash=loser_id, kind="raw")]

    merged = merge_loser_snapshot_onto_survivor(
        survivor_snap,
        loser_snap,
        survivor_article_id=surv_id,
        survivor_published_day=date(2026, 11, 28),
        survivor_first_seen_at=T0,
        survivor_raw_url=surv_url,
        survivor_source_id="bbc-news",
        repointed_aliases=repointed,
        reference_time=T1,
    )
    assert merged is not None
    # Frozen survivor identity & partition
    assert merged.article_id == surv_id
    assert merged.published_day == date(2026, 11, 28)
    assert merged.first_seen_at == T0
    assert merged.raw_url == surv_url

    # Survivor title kept; loser's RSS summary, jsonld date, body, feed_guid, categories preserved!
    assert merged.title == "Survivor Headline"
    assert merged.summary == "Loser RSS summary preserved when survivor lacked one."
    assert merged.summary_source == "rss"
    assert merged.published_at == datetime(2026, 11, 28, 8, 0, 0, tzinfo=UTC)
    assert merged.published_at_source == "jsonld"
    assert merged.canonical_url == canon_url
    assert merged.feed_guid == "loser-guid-99"
    assert merged.categories == ["Energy", "Europe"]
    assert merged.body_text == loser_body
    assert merged.content_hash == "loser-body-hash"
    assert merged.content_quality == 3
    assert {a.alias_hash for a in merged.aliases} == {surv_id, loser_id}


def test_merge_loser_snapshot_never_overwrites_survivor_rss_summary() -> None:
    surv_url = "https://www.bbc.co.uk/news/articles/s1"
    loser_url = "https://www.bbc.co.uk/news/articles/l1"
    surv_id = url_sha256(surv_url)
    loser_id = url_sha256(loser_url)

    survivor_snap = _snapshot(
        article_id=surv_id,
        raw_url=surv_url,
        first_seen_at=T0,
        published_day=date(2026, 11, 29),
        summary="Survivor RSS summary wins tie.",
        summary_source="rss",
        content_quality=2,
    )
    loser_snap = _snapshot(
        article_id=loser_id,
        raw_url=loser_url,
        first_seen_at=T1,
        published_day=date(2026, 11, 29),
        summary="Loser RSS summary must not replace survivor RSS summary.",
        summary_source="rss",
        content_quality=2,
    )

    merged = merge_loser_snapshot_onto_survivor(
        survivor_snap,
        loser_snap,
        survivor_article_id=surv_id,
        survivor_published_day=date(2026, 11, 29),
        survivor_first_seen_at=T0,
        survivor_raw_url=surv_url,
        survivor_source_id="bbc-news",
    )
    assert merged is not None
    assert merged.summary == "Survivor RSS summary wins tie."
    assert merged.summary_source == "rss"


# ---------------------------------------------------------------------------
# AC #5: 90-day loser retention cutoff logic
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("elapsed", "expected_expired"),
    [
        (timedelta(days=0), False),
        (timedelta(days=89), False),
        (timedelta(days=89, hours=23, minutes=59, seconds=59), False),
        (timedelta(days=90), True),
        (timedelta(days=91), True),
    ],
)
def test_loser_retention_90_day_cutoff(
    elapsed: timedelta,
    expected_expired: bool,
) -> None:
    assert LOSER_REGISTRY_RETENTION_DAYS == 90
    superseded_at = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)
    now = superseded_at + elapsed
    assert is_superseded_row_expired(superseded_at, now=now) is expected_expired


def test_loser_retention_falls_back_to_updated_at_and_validates_days() -> None:
    updated_at = datetime(2026, 9, 1, 10, 0, 0, tzinfo=UTC)
    assert is_superseded_row_expired(
        None, updated_at=updated_at, now=updated_at + timedelta(days=90)
    )
    assert not is_superseded_row_expired(None, updated_at=None, now=updated_at + timedelta(days=90))
    with pytest.raises(ValueError, match="positive integer"):
        is_superseded_row_expired(updated_at, now=updated_at, retention_days=0)
