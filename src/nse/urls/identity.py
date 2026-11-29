"""Immutable article identity resolution backed by Postgres `ctl` tables (D7, §4.2)."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import psycopg

from nse.contracts.snapshots import UrlAliasKind
from nse.urls.normalize import (
    DEFAULT_TRACKING_PARAM_PREFIXES,
    DEFAULT_TRACKING_PARAMS,
    normalize_url,
    url_sha256,
)

_VALID_ALIAS_KINDS: frozenset[str] = frozenset({"raw", "redirect", "canonical"})


@dataclass(frozen=True, slots=True)
class ArticleIdentity:
    """Resolved immutable article identity from `ctl.article_registry` / `ctl.url_aliases`."""

    article_id: str
    published_day: date
    first_seen_at: datetime
    normalized_url: str
    alias_hash: str
    is_new: bool
    superseded_by: str | None = None


@dataclass(frozen=True, slots=True)
class UrlAliasRecord:
    """Result of registering a URL alias in `ctl.url_aliases`."""

    alias_hash: str
    url: str
    kind: UrlAliasKind
    article_id: str
    created: bool


def _coerce_utc_datetime(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("first_seen_at must be timezone-aware")
    return value.astimezone(UTC)


def _dedupe_normalized_urls(
    raw_url: str,
    candidate_urls: Sequence[str],
    *,
    tracking_params: Iterable[str],
    tracking_prefixes: Iterable[str],
) -> tuple[str, str, list[tuple[str, str]]]:
    """Normalize primary and candidate URLs, preserving order and deduplicating by hash."""
    primary_url = normalize_url(
        raw_url,
        tracking_params=tracking_params,
        tracking_prefixes=tracking_prefixes,
    )
    primary_hash = url_sha256(primary_url)

    ordered: list[tuple[str, str]] = [(primary_hash, primary_url)]
    seen_hashes: set[str] = {primary_hash}

    for candidate in candidate_urls:
        norm = normalize_url(
            candidate,
            tracking_params=tracking_params,
            tracking_prefixes=tracking_prefixes,
        )
        digest = url_sha256(norm)
        if digest not in seen_hashes:
            seen_hashes.add(digest)
            ordered.append((digest, norm))

    return primary_url, primary_hash, ordered


def _insert_aliases_if_missing(
    cur: psycopg.Cursor[Any],
    article_id: str,
    aliases: Sequence[tuple[str, str]],
    kind: UrlAliasKind = "raw",
) -> None:
    for alias_hash, normalized_url in aliases:
        cur.execute(
            """
            INSERT INTO ctl.url_aliases (alias_hash, url, kind, article_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (alias_hash) DO NOTHING;
            """,
            (alias_hash, normalized_url, kind, article_id),
        )


def resolve_or_create_article_identity(
    conn: psycopg.Connection[Any],
    raw_url: str,
    *,
    source_id: str,
    first_seen_at: datetime | None = None,
    candidate_urls: Sequence[str] = (),
    tracking_params: Iterable[str] = DEFAULT_TRACKING_PARAMS,
    tracking_prefixes: Iterable[str] = DEFAULT_TRACKING_PARAM_PREFIXES,
) -> ArticleIdentity:
    """Resolve an existing article identity by URL alias or create a new immutable identity.

    Invariant 2 (D7, §4.2):
    - On an alias hit, returns the existing `article_id` and frozen `published_day` without
      ever modifying `published_day`, and registers any additional unseen alias URLs.
    - On an alias miss, assigns `article_id = sha256(normalized_url)` and freezes
      `published_day = date(first_seen_at)` in UTC. Concurrent first sights for the same
      URL converge deterministically onto the single winning `article_id` and `published_day`.
    """
    if not source_id or not source_id.strip():
        raise ValueError("source_id must be a non-empty string")

    seen_at = _coerce_utc_datetime(first_seen_at)
    published_day = seen_at.date()

    primary_url, primary_hash, all_aliases = _dedupe_normalized_urls(
        raw_url,
        candidate_urls,
        tracking_params=tracking_params,
        tracking_prefixes=tracking_prefixes,
    )
    all_hashes = [alias_hash for alias_hash, _ in all_aliases]

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                r.article_id,
                r.published_day,
                r.first_seen_at,
                r.superseded_by
            FROM ctl.url_aliases AS a
            JOIN ctl.article_registry AS r
              ON r.article_id = a.article_id
            WHERE a.alias_hash = ANY(%s)
            ORDER BY r.first_seen_at ASC, r.article_id ASC
            LIMIT 1;
            """,
            (all_hashes,),
        )
        existing = cur.fetchone()
        if existing is not None:
            existing_article_id = str(existing[0])
            existing_published_day: date = existing[1]
            existing_first_seen_at: datetime = existing[2].astimezone(UTC)
            existing_superseded_by: str | None = (
                str(existing[3]) if existing[3] is not None else None
            )

            _insert_aliases_if_missing(cur, existing_article_id, all_aliases, kind="raw")
            return ArticleIdentity(
                article_id=existing_article_id,
                published_day=existing_published_day,
                first_seen_at=existing_first_seen_at,
                normalized_url=primary_url,
                alias_hash=primary_hash,
                is_new=False,
                superseded_by=existing_superseded_by,
            )

        # Alias miss: attempt atomic creation; concurrent writers settle via ON CONFLICT.
        article_id = primary_hash
        cur.execute(
            """
            INSERT INTO ctl.article_registry (
                article_id,
                published_day,
                first_seen_at,
                source_id,
                raw_url
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (article_id) DO NOTHING
            RETURNING article_id, published_day, first_seen_at, superseded_by;
            """,
            (article_id, published_day, seen_at, source_id, primary_url),
        )
        inserted = cur.fetchone()

        if inserted is not None:
            resolved_article_id = str(inserted[0])
            resolved_published_day: date = inserted[1]
            resolved_first_seen_at: datetime = inserted[2].astimezone(UTC)
            resolved_superseded_by: str | None = (
                str(inserted[3]) if inserted[3] is not None else None
            )
            is_new = True
        else:
            cur.execute(
                """
                SELECT article_id, published_day, first_seen_at, superseded_by
                FROM ctl.article_registry
                WHERE article_id = %s;
                """,
                (article_id,),
            )
            reread = cur.fetchone()
            if reread is None:
                raise RuntimeError(
                    f"Article registry row disappeared after conflict for article_id={article_id}"
                )
            resolved_article_id = str(reread[0])
            resolved_published_day = reread[1]
            resolved_first_seen_at = reread[2].astimezone(UTC)
            resolved_superseded_by = str(reread[3]) if reread[3] is not None else None
            is_new = False

        _insert_aliases_if_missing(cur, resolved_article_id, all_aliases, kind="raw")

        return ArticleIdentity(
            article_id=resolved_article_id,
            published_day=resolved_published_day,
            first_seen_at=resolved_first_seen_at,
            normalized_url=primary_url,
            alias_hash=primary_hash,
            is_new=is_new,
            superseded_by=resolved_superseded_by,
        )


def register_url_alias(
    conn: psycopg.Connection[Any],
    article_id: str,
    url: str,
    kind: UrlAliasKind,
    *,
    tracking_params: Iterable[str] = DEFAULT_TRACKING_PARAMS,
    tracking_prefixes: Iterable[str] = DEFAULT_TRACKING_PARAM_PREFIXES,
) -> UrlAliasRecord:
    """Register a normalized URL alias (`raw`, `redirect`, or `canonical`) for an article.

    Idempotent on `alias_hash`: if the alias already exists, does not overwrite it and
    returns the existing stored mapping with `created=False`.
    """
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")
    if kind not in _VALID_ALIAS_KINDS:
        raise ValueError(f"Invalid alias kind {kind!r}; expected one of raw, redirect, canonical")

    normalized = normalize_url(
        url,
        tracking_params=tracking_params,
        tracking_prefixes=tracking_prefixes,
    )
    alias_hash = url_sha256(normalized)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.url_aliases (alias_hash, url, kind, article_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (alias_hash) DO NOTHING
            RETURNING alias_hash, url, kind, article_id;
            """,
            (alias_hash, normalized, kind, article_id),
        )
        inserted = cur.fetchone()
        if inserted is not None:
            return UrlAliasRecord(
                alias_hash=str(inserted[0]),
                url=str(inserted[1]),
                kind=inserted[2],
                article_id=str(inserted[3]),
                created=True,
            )

        cur.execute(
            """
            SELECT alias_hash, url, kind, article_id
            FROM ctl.url_aliases
            WHERE alias_hash = %s;
            """,
            (alias_hash,),
        )
        existing = cur.fetchone()
        if existing is None:
            raise RuntimeError(
                f"URL alias row disappeared after conflict for alias_hash={alias_hash}"
            )
        return UrlAliasRecord(
            alias_hash=str(existing[0]),
            url=str(existing[1]),
            kind=existing[2],
            article_id=str(existing[3]),
            created=False,
        )
