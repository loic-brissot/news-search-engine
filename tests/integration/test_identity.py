"""Integration tests for immutable article identity resolution and migration 0002 (D7, §4.2)."""

from __future__ import annotations

import threading
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any

import psycopg
import pytest

from nse.db.migrate import apply_migrations
from nse.urls import (
    ArticleIdentity,
    compute_article_id,
    normalize_url,
    register_url_alias,
    resolve_or_create_article_identity,
    url_sha256,
)


def test_migration_0002_tables_indexes_and_idempotency(
    pg_conn: psycopg.Connection[Any],
) -> None:
    # Migration 0002 is recorded and re-applying migrations is a no-op.
    assert apply_migrations(pg_conn) == []

    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, name
            FROM ctl.schema_migrations
            WHERE version = '0002';
            """
        )
        assert cur.fetchone() == ("0002", "article_identity")

        cur.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'ctl'
              AND table_name IN ('article_registry', 'url_aliases')
            ORDER BY table_name;
            """
        )
        assert [row[0] for row in cur.fetchall()] == ["article_registry", "url_aliases"]

        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ctl'
              AND indexname IN (
                  'idx_url_aliases_article_id',
                  'idx_article_registry_published_day'
              )
            ORDER BY indexname;
            """
        )
        assert [row[0] for row in cur.fetchall()] == [
            "idx_article_registry_published_day",
            "idx_url_aliases_article_id",
        ]


def test_alias_miss_creates_registry_row_and_raw_alias_with_utc_published_day(
    pg_conn: psycopg.Connection[Any],
) -> None:
    # 2026-11-29T23:30:00-02:00 == 2026-11-30T01:30:00Z -> UTC published_day must be 2026-11-30.
    offset_tz = timezone(timedelta(hours=-2))
    first_seen = datetime(2026, 11, 29, 23, 30, 0, tzinfo=offset_tz)
    raw_url = "HTTPS://WWW.BBC.CO.UK:443/news/world-1?utm_source=rss&b=2&a=1#top"

    identity = resolve_or_create_article_identity(
        pg_conn,
        raw_url,
        source_id="bbc-news",
        first_seen_at=first_seen,
    )

    expected_norm = "https://www.bbc.co.uk/news/world-1?a=1&b=2"
    expected_id = url_sha256(expected_norm)

    assert identity.is_new is True
    assert identity.article_id == expected_id
    assert identity.alias_hash == expected_id
    assert identity.normalized_url == expected_norm
    assert identity.published_day == date(2026, 11, 30)
    assert identity.first_seen_at == datetime(2026, 11, 30, 1, 30, 0, tzinfo=UTC)
    assert identity.superseded_by is None

    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT article_id, published_day, first_seen_at, source_id, raw_url, version
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (expected_id,),
        )
        reg_row = cur.fetchone()
        assert reg_row is not None
        assert reg_row[0] == expected_id
        assert reg_row[1] == date(2026, 11, 30)
        assert reg_row[2].astimezone(UTC) == datetime(2026, 11, 30, 1, 30, 0, tzinfo=UTC)
        assert reg_row[3] == "bbc-news"
        assert reg_row[4] == expected_norm
        assert reg_row[5] == 0

        cur.execute(
            """
            SELECT alias_hash, url, kind, article_id
            FROM ctl.url_aliases
            WHERE article_id = %s;
            """,
            (expected_id,),
        )
        alias_rows = cur.fetchall()
        assert alias_rows == [(expected_id, expected_norm, "raw", expected_id)]


def test_alias_hit_reuses_article_id_and_never_changes_published_day(
    pg_conn: psycopg.Connection[Any],
) -> None:
    day_one = datetime(2026, 11, 28, 8, 15, 0, tzinfo=UTC)
    day_later = datetime(2026, 12, 5, 19, 45, 0, tzinfo=UTC)

    first = resolve_or_create_article_identity(
        pg_conn,
        "https://www.lemonde.fr/economie/article-1.html?xtor=RSS-3208&page=1",
        source_id="le-monde",
        first_seen_at=day_one,
    )
    assert first.is_new is True
    assert first.published_day == date(2026, 11, 28)

    # Re-resolve on a much later date with different tracking params, host casing, port, fragment.
    second = resolve_or_create_article_identity(
        pg_conn,
        "HTTPS://WWW.LEMONDE.FR:443/economie/article-1.html?fbclid=xyz&page=1&utm_source=social#comments",
        source_id="le-monde",
        first_seen_at=day_later,
    )
    assert second.is_new is False
    assert second.article_id == first.article_id
    assert second.published_day == date(2026, 11, 28)
    assert second.first_seen_at == day_one

    with pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ctl.article_registry;")
        assert cur.fetchone() == (1,)
        cur.execute("SELECT count(*) FROM ctl.url_aliases;")
        assert cur.fetchone() == (1,)
        cur.execute(
            "SELECT published_day, first_seen_at FROM ctl.article_registry WHERE article_id = %s;",
            (first.article_id,),
        )
        row = cur.fetchone()
        assert row is not None
        assert row[0] == date(2026, 11, 28)
        assert row[1].astimezone(UTC) == day_one


def test_register_redirect_and_canonical_aliases_and_candidate_lookup(
    pg_conn: psycopg.Connection[Any],
) -> None:
    seen_day1 = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    seen_day3 = datetime(2026, 11, 29, 14, 0, 0, tzinfo=UTC)

    created = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.co.uk/news/short-link",
        source_id="bbc-news",
        first_seen_at=seen_day1,
    )

    redirect_rec = register_url_alias(
        pg_conn,
        created.article_id,
        "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o?utm_medium=redirect",
        "redirect",
    )
    assert redirect_rec.created is True
    assert redirect_rec.article_id == created.article_id
    assert redirect_rec.kind == "redirect"
    assert redirect_rec.url == "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"

    # Re-registering the same alias is idempotent.
    redirect_dup = register_url_alias(
        pg_conn,
        created.article_id,
        "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o#frag",
        "redirect",
    )
    assert redirect_dup.created is False
    assert redirect_dup.alias_hash == redirect_rec.alias_hash

    canonical_rec = register_url_alias(
        pg_conn,
        created.article_id,
        "https://www.bbc.com/news/articles/c4g7xk2v9q1o",
        "canonical",
    )
    assert canonical_rec.created is True
    assert canonical_rec.kind == "canonical"

    # Lookup via canonical URL resolves to the original article_id and frozen published_day.
    hit_via_canonical = resolve_or_create_article_identity(
        pg_conn,
        "https://www.bbc.com/news/articles/c4g7xk2v9q1o?fbclid=999",
        source_id="bbc-news",
        first_seen_at=seen_day3,
    )
    assert hit_via_canonical.is_new is False
    assert hit_via_canonical.article_id == created.article_id
    assert hit_via_canonical.published_day == date(2026, 11, 27)

    # Lookup with a brand-new raw URL plus a known candidate URL reuses the existing ID
    # and registers the new raw URL as an alias.
    new_variant = "https://m.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    hit_via_candidate = resolve_or_create_article_identity(
        pg_conn,
        new_variant,
        source_id="bbc-news",
        first_seen_at=seen_day3,
        candidate_urls=("https://www.bbc.com/news/articles/c4g7xk2v9q1o",),
    )
    assert hit_via_candidate.is_new is False
    assert hit_via_candidate.article_id == created.article_id
    assert hit_via_candidate.published_day == date(2026, 11, 27)

    with pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM ctl.article_registry;")
        assert cur.fetchone() == (1,)
        cur.execute(
            "SELECT article_id FROM ctl.url_aliases WHERE alias_hash = %s;",
            (url_sha256(normalize_url(new_variant)),),
        )
        assert cur.fetchone() == (created.article_id,)


def test_concurrent_first_sights_converge_to_single_article_id(db_url: str) -> None:
    worker_count = 8
    barrier = threading.Barrier(worker_count)

    # All 8 URLs normalize to the exact same URL, with varying tracking params, query order,
    # host casing, default ports, fragments, and distinct first_seen_at dates.
    variants = [
        (
            "https://www.spiegel.de/politik/story-42.html?a=1&b=2&utm_source=rss",
            datetime(2026, 11, 20, 9, 0, 0, tzinfo=UTC),
        ),
        (
            "HTTPS://WWW.SPIEGEL.DE:443/politik/story-42.html?b=2&a=1&fbclid=aaa#top",
            datetime(2026, 11, 21, 10, 0, 0, tzinfo=UTC),
        ),
        (
            "https://www.spiegel.de/politik/story-42.html?gclid=bbb&a=1&b=2",
            datetime(2026, 11, 22, 11, 0, 0, tzinfo=UTC),
        ),
        (
            "https://www.spiegel.de/politik/story-42.html?xtor=RSS-1&b=2&a=1",
            datetime(2026, 11, 23, 12, 0, 0, tzinfo=UTC),
        ),
        (
            "https://www.spiegel.de/politik/story-42.html?at_medium=email&a=1&b=2",
            datetime(2026, 11, 24, 13, 0, 0, tzinfo=UTC),
        ),
        (
            "https://www.spiegel.de/politik/story-42.html?ocid=feed&b=2&a=1",
            datetime(2026, 11, 25, 14, 0, 0, tzinfo=UTC),
        ),
        (
            "https://www.spiegel.de/politik/story-42.html?ns_mchannel=social&a=1&b=2",
            datetime(2026, 11, 26, 15, 0, 0, tzinfo=UTC),
        ),
        (
            "https://www.spiegel.de/politik/story-42.html?utm_campaign=c&b=2&a=1#bottom",
            datetime(2026, 11, 27, 16, 0, 0, tzinfo=UTC),
        ),
    ]

    results: list[ArticleIdentity] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def _worker(raw_url: str, seen_at: datetime) -> None:
        try:
            with psycopg.connect(db_url) as conn:
                barrier.wait(timeout=10.0)
                identity = resolve_or_create_article_identity(
                    conn,
                    raw_url,
                    source_id="der-spiegel",
                    first_seen_at=seen_at,
                )
            with lock:
                results.append(identity)
        except BaseException as exc:  # pragma: no cover - surfaced in assertion below
            with lock:
                errors.append(exc)

    threads = [
        threading.Thread(target=_worker, args=(raw_url, seen_at)) for raw_url, seen_at in variants
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15.0)
        assert not thread.is_alive(), "Worker thread timed out"

    assert errors == []
    assert len(results) == worker_count

    expected_id = compute_article_id("https://www.spiegel.de/politik/story-42.html?a=1&b=2")
    assert {r.article_id for r in results} == {expected_id}
    assert len({r.published_day for r in results}) == 1
    assert len({r.first_seen_at for r in results}) == 1
    assert sum(1 for r in results if r.is_new) == 1
    assert sum(1 for r in results if not r.is_new) == worker_count - 1

    winning_day = results[0].published_day
    winning_seen_at = results[0].first_seen_at

    with psycopg.connect(db_url) as conn, conn.cursor() as cur:
        cur.execute("SELECT article_id, published_day, first_seen_at FROM ctl.article_registry;")
        reg_rows = cur.fetchall()
        assert len(reg_rows) == 1
        assert reg_rows[0][0] == expected_id
        assert reg_rows[0][1] == winning_day
        assert reg_rows[0][2].astimezone(UTC) == winning_seen_at

        cur.execute("SELECT alias_hash, kind, article_id FROM ctl.url_aliases;")
        alias_rows = cur.fetchall()
        assert alias_rows == [(expected_id, "raw", expected_id)]


def test_identity_validation_errors(pg_conn: psycopg.Connection[Any]) -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        resolve_or_create_article_identity(
            pg_conn,
            "https://example.com/news/1",
            source_id="bbc-news",
            first_seen_at=datetime(2026, 11, 29, 12, 0, 0),
        )

    with pytest.raises(ValueError, match="source_id"):
        resolve_or_create_article_identity(
            pg_conn,
            "https://example.com/news/1",
            source_id="   ",
        )
