"""Immutable article identity resolution backed by Postgres `ctl` tables (D7, §4.2)."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Final, Protocol

import psycopg

from nse.contracts.snapshots import UrlAliasInput, UrlAliasKind
from nse.urls.normalize import (
    DEFAULT_TRACKING_PARAM_PREFIXES,
    DEFAULT_TRACKING_PARAMS,
    normalize_url,
    url_sha256,
)

_VALID_ALIAS_KINDS: frozenset[str] = frozenset({"raw", "redirect", "canonical"})
LOSER_REGISTRY_RETENTION_DAYS: Final[int] = 90
_MAX_SUPERSEDED_HOPS: Final[int] = 16


class SurvivorCandidate(Protocol):
    """Structural protocol for candidates passed to `choose_survivor` (D7 step 4)."""

    @property
    def article_id(self) -> str: ...

    @property
    def first_seen_at(self) -> datetime: ...


@dataclass(frozen=True, slots=True)
class ArticleCandidate:
    """Pure identity candidate used for deterministic D7 step 4 survivor selection."""

    article_id: str
    first_seen_at: datetime
    published_day: date | None = None


@dataclass(frozen=True, slots=True)
class RegistryArticleRecord:
    """Snapshot of a `ctl.article_registry` row."""

    article_id: str
    published_day: date
    first_seen_at: datetime
    source_id: str
    raw_url: str
    version: int
    last_staged_key: str | None
    inflight_staging_key: str | None
    phase2_state: str | None
    superseded_by: str | None
    superseded_at: datetime | None


@dataclass(frozen=True, slots=True)
class CollisionResolution:
    """Structured result of merging two colliding articles in Postgres (D7 step 4)."""

    survivor_id: str
    loser_id: str
    survivor_record: RegistryArticleRecord
    loser_record: RegistryArticleRecord
    repointed_aliases: list[UrlAliasInput]
    already_merged: bool = False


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


def _require_utc_datetime(value: datetime, *, field_name: str = "first_seen_at") -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(UTC)


def _coerce_utc_datetime(value: datetime | None, *, field_name: str = "first_seen_at") -> datetime:
    if value is None:
        return datetime.now(UTC)
    return _require_utc_datetime(value, field_name=field_name)


def choose_survivor[T: SurvivorCandidate](candidates: Sequence[T]) -> T:
    """Choose the canonical collision survivor per D7 step 4.

    Rules:
    1. Earliest `first_seen_at` (normalized to UTC) wins.
    2. Ties on `first_seen_at` break to the lexicographically smaller `article_id`.
    """
    if not candidates:
        raise ValueError("candidates must not be empty")

    for candidate in candidates:
        if not candidate.article_id or not candidate.article_id.strip():
            raise ValueError("candidate.article_id must be a non-empty string")
        _require_utc_datetime(candidate.first_seen_at, field_name="first_seen_at")

    return min(
        candidates,
        key=lambda c: (
            _require_utc_datetime(c.first_seen_at, field_name="first_seen_at"),
            c.article_id,
        ),
    )


def resolve_survivor_id(candidates: Sequence[SurvivorCandidate]) -> str:
    """Return the winning `article_id` from `candidates` per D7 step 4."""
    return choose_survivor(candidates).article_id


def is_superseded_row_expired(
    superseded_at: datetime | None,
    *,
    updated_at: datetime | None = None,
    now: datetime | None = None,
    retention_days: int = LOSER_REGISTRY_RETENTION_DAYS,
) -> bool:
    """Return True if a superseded registry row has reached the 90-day retention cutoff."""
    if isinstance(retention_days, bool) or retention_days < 1:
        raise ValueError(f"retention_days must be a positive integer, got {retention_days!r}")
    effective_ts = superseded_at if superseded_at is not None else updated_at
    if effective_ts is None:
        return False
    ref_now = _coerce_utc_datetime(now, field_name="now")
    cutoff = ref_now - timedelta(days=retention_days)
    return _require_utc_datetime(effective_ts, field_name="superseded_at") <= cutoff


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


def _resolve_live_article_row_cur(
    cur: psycopg.Cursor[Any],
    article_id: str,
    *,
    max_hops: int = _MAX_SUPERSEDED_HOPS,
) -> tuple[str, date, datetime, str | None]:
    """Follow `superseded_by` transitively with cycle/hop guard and return live identity tuple."""
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")
    if max_hops < 1:
        raise ValueError(f"max_hops must be >= 1, got {max_hops!r}")

    current_id = article_id
    visited: set[str] = set()
    for _ in range(max_hops):
        if current_id in visited:
            raise RuntimeError(
                f"Cycle detected in ctl.article_registry.superseded_by starting from {article_id!r}"
            )
        visited.add(current_id)

        cur.execute(
            """
            SELECT article_id, published_day, first_seen_at, superseded_by
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (current_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise KeyError(f"Article not found in ctl.article_registry: {current_id!r}")

        superseded_by = str(row[3]) if row[3] is not None else None
        if superseded_by is None:
            return (
                str(row[0]),
                row[1],
                row[2].astimezone(UTC),
                None,
            )
        current_id = superseded_by

    raise RuntimeError(f"Exceeded {max_hops} superseded_by hops starting from {article_id!r}")


def resolve_live_article_id(
    conn: psycopg.Connection[Any],
    article_id: str,
    *,
    max_hops: int = _MAX_SUPERSEDED_HOPS,
) -> str:
    """Resolve `article_id` transitively through `superseded_by` to the live canonical survivor."""
    with conn.transaction(), conn.cursor() as cur:
        live_id, _, _, _ = _resolve_live_article_row_cur(cur, article_id, max_hops=max_hops)
        return live_id


def _row_to_registry_record(row: Sequence[Any]) -> RegistryArticleRecord:
    return RegistryArticleRecord(
        article_id=str(row[0]),
        published_day=row[1],
        first_seen_at=row[2].astimezone(UTC),
        source_id=str(row[3]),
        raw_url=str(row[4]),
        version=int(row[5]),
        last_staged_key=str(row[6]) if row[6] is not None else None,
        inflight_staging_key=str(row[7]) if row[7] is not None else None,
        phase2_state=str(row[8]) if row[8] is not None else None,
        superseded_by=str(row[9]) if row[9] is not None else None,
        superseded_at=row[10].astimezone(UTC) if row[10] is not None else None,
    )


def _fetch_registry_records_for_update(
    cur: psycopg.Cursor[Any],
    article_ids: Sequence[str],
) -> dict[str, RegistryArticleRecord]:
    ordered_ids = sorted(set(article_ids))
    cur.execute(
        """
        SELECT
            article_id,
            published_day,
            first_seen_at,
            source_id,
            raw_url,
            version,
            last_staged_key,
            inflight_staging_key,
            phase2_state,
            superseded_by,
            superseded_at
        FROM ctl.article_registry
        WHERE article_id = ANY(%s)
        ORDER BY article_id ASC
        FOR UPDATE;
        """,
        (ordered_ids,),
    )
    records: dict[str, RegistryArticleRecord] = {}
    for row in cur.fetchall():
        rec = _row_to_registry_record(row)
        records[rec.article_id] = rec
    for expected_id in ordered_ids:
        if expected_id not in records:
            raise KeyError(f"Article not found in ctl.article_registry: {expected_id!r}")
    return records


def _repoint_aliases_cur(
    cur: psycopg.Cursor[Any],
    *,
    loser_id: str,
    survivor_id: str,
) -> list[UrlAliasInput]:
    cur.execute(
        """
        UPDATE ctl.url_aliases
        SET article_id = %s
        WHERE article_id = %s
        RETURNING alias_hash, url, kind;
        """,
        (survivor_id, loser_id),
    )
    return [
        UrlAliasInput(url=str(row[1]), alias_hash=str(row[0]), kind=row[2])
        for row in cur.fetchall()
    ]


def repoint_aliases_to_survivor(
    conn: psycopg.Connection[Any],
    *,
    loser_id: str,
    survivor_id: str,
) -> list[UrlAliasInput]:
    """Repoint every `ctl.url_aliases` row belonging to `loser_id` onto `survivor_id`."""
    if not loser_id or not loser_id.strip():
        raise ValueError("loser_id must be a non-empty string")
    if not survivor_id or not survivor_id.strip():
        raise ValueError("survivor_id must be a non-empty string")
    if loser_id == survivor_id:
        return []

    with conn.transaction(), conn.cursor() as cur:
        return _repoint_aliases_cur(cur, loser_id=loser_id, survivor_id=survivor_id)


def repoint_url_alias(
    conn: psycopg.Connection[Any],
    *,
    alias_hash: str,
    survivor_id: str,
) -> None:
    """Repoint a single stale `ctl.url_aliases` row onto `survivor_id`."""
    if not alias_hash or not alias_hash.strip():
        raise ValueError("alias_hash must be a non-empty string")
    if not survivor_id or not survivor_id.strip():
        raise ValueError("survivor_id must be a non-empty string")

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            UPDATE ctl.url_aliases
            SET article_id = %s
            WHERE alias_hash = %s
              AND article_id <> %s;
            """,
            (survivor_id, alias_hash, survivor_id),
        )


def merge_colliding_articles(
    conn: psycopg.Connection[Any],
    article_id_a: str,
    article_id_b: str,
    *,
    now: datetime | None = None,
    max_hops: int = _MAX_SUPERSEDED_HOPS,
) -> CollisionResolution:
    """Resolve an identity collision between two article IDs atomically in Postgres (D7 step 4).

    1. Follows `superseded_by` transitively to live rows.
    2. Locks both registry rows in deterministic `ORDER BY article_id FOR UPDATE` order.
    3. Chooses `(survivor, loser)` via `choose_survivor` (earliest `first_seen_at`, tie-break
       lexicographically smaller `article_id`).
    4. Repoints all `ctl.url_aliases` of `loser` onto `survivor`.
    5. Marks `loser` with `superseded_by = survivor_id`, `superseded_at = COALESCE(superseded_at,
       now)`, `phase2_state = 'skipped'`, `phase2_due_at = NULL`, `updated_at = now()`.
    """
    if not article_id_a or not article_id_a.strip():
        raise ValueError("article_id_a must be a non-empty string")
    if not article_id_b or not article_id_b.strip():
        raise ValueError("article_id_b must be a non-empty string")
    if article_id_a == article_id_b:
        raise ValueError("Cannot merge an article with itself")

    merged_at = _coerce_utc_datetime(now, field_name="now")

    with conn.transaction(), conn.cursor() as cur:
        for _ in range(max_hops):
            live_a, _, _, _ = _resolve_live_article_row_cur(cur, article_id_a, max_hops=max_hops)
            live_b, _, _, _ = _resolve_live_article_row_cur(cur, article_id_b, max_hops=max_hops)

            if live_a == live_b:
                loser_hint = article_id_b if article_id_b != live_a else article_id_a
                locked = _fetch_registry_records_for_update(cur, [live_a, loser_hint])
                survivor_rec = locked[live_a]
                if survivor_rec.superseded_by is not None:
                    continue
                loser_rec = locked[loser_hint]
                repointed = _repoint_aliases_cur(
                    cur,
                    loser_id=loser_rec.article_id,
                    survivor_id=survivor_rec.article_id,
                )
                return CollisionResolution(
                    survivor_id=survivor_rec.article_id,
                    loser_id=loser_rec.article_id,
                    survivor_record=survivor_rec,
                    loser_record=loser_rec,
                    repointed_aliases=repointed,
                    already_merged=True,
                )

            locked = _fetch_registry_records_for_update(cur, [live_a, live_b])
            rec_a = locked[live_a]
            rec_b = locked[live_b]
            if rec_a.superseded_by is not None or rec_b.superseded_by is not None:
                continue

            for rec in (rec_a, rec_b):
                if rec.inflight_staging_key is not None:
                    from nse.staging.commit import StagingInProgressError

                    raise StagingInProgressError(
                        article_id=rec.article_id,
                        inflight_staging_key=rec.inflight_staging_key,
                    )

            survivor_rec = choose_survivor((rec_a, rec_b))
            loser_rec = rec_b if survivor_rec.article_id == rec_a.article_id else rec_a

            repointed = _repoint_aliases_cur(
                cur,
                loser_id=loser_rec.article_id,
                survivor_id=survivor_rec.article_id,
            )

            cur.execute(
                """
                UPDATE ctl.article_registry
                SET superseded_by = %s,
                    superseded_at = COALESCE(superseded_at, %s),
                    phase2_state = 'skipped',
                    phase2_due_at = NULL,
                    phase2_updated_at = %s,
                    updated_at = now()
                WHERE article_id = %s
                RETURNING
                    article_id,
                    published_day,
                    first_seen_at,
                    source_id,
                    raw_url,
                    version,
                    last_staged_key,
                    inflight_staging_key,
                    phase2_state,
                    superseded_by,
                    superseded_at;
                """,
                (
                    survivor_rec.article_id,
                    merged_at,
                    merged_at,
                    loser_rec.article_id,
                ),
            )
            updated_loser_row = cur.fetchone()
            if updated_loser_row is None:
                raise RuntimeError(
                    f"Loser registry row disappeared during merge: {loser_rec.article_id!r}"
                )
            updated_loser = _row_to_registry_record(updated_loser_row)

            # Collapse any transitive pointers that pointed to loser_rec so chains stay shallow.
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET superseded_by = %s,
                    updated_at = now()
                WHERE superseded_by = %s;
                """,
                (survivor_rec.article_id, loser_rec.article_id),
            )

            return CollisionResolution(
                survivor_id=survivor_rec.article_id,
                loser_id=updated_loser.article_id,
                survivor_record=survivor_rec,
                loser_record=updated_loser,
                repointed_aliases=repointed,
                already_merged=False,
            )

    raise RuntimeError(
        f"Failed to lock live collision pair after {max_hops} retries: "
        f"{article_id_a!r}, {article_id_b!r}"
    )


def purge_expired_superseded_registry_rows(
    conn: psycopg.Connection[Any],
    *,
    now: datetime | None = None,
    retention_days: int = LOSER_REGISTRY_RETENTION_DAYS,
) -> int:
    """Delete superseded loser rows in `ctl.article_registry` past `retention_days` (90 days).

    Rows superseded `< retention_days` ago are kept so late messages continue redirecting
    to the canonical survivor.
    """
    if isinstance(retention_days, bool) or retention_days < 1:
        raise ValueError(f"retention_days must be a positive integer, got {retention_days!r}")

    ref_now = _coerce_utc_datetime(now, field_name="now")

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT article_id, superseded_by
            FROM ctl.article_registry
            WHERE superseded_by IS NOT NULL
              AND COALESCE(superseded_at, updated_at) <= %s - make_interval(days => %s)
            ORDER BY article_id ASC
            FOR UPDATE;
            """,
            (ref_now, retention_days),
        )
        expired_rows = cur.fetchall()
        if not expired_rows:
            return 0

        expired_ids = [str(row[0]) for row in expired_rows]
        # Defensive cleanup: ensure no FK-referencing alias or stale ops.staged_log row blocks
        # deleting the expired loser registry row (ops.staged_log has 7-day retention).
        for expired_id, superseded_by in expired_rows:
            if superseded_by is not None:
                cur.execute(
                    """
                    UPDATE ctl.url_aliases
                    SET article_id = %s
                    WHERE article_id = %s
                      AND EXISTS (SELECT 1 FROM ctl.article_registry WHERE article_id = %s);
                    """,
                    (str(superseded_by), str(expired_id), str(superseded_by)),
                )

        cur.execute(
            """
            DELETE FROM ops.staged_log
            WHERE article_id = ANY(%s);
            """,
            (expired_ids,),
        )
        cur.execute(
            """
            DELETE FROM ctl.article_registry
            WHERE article_id = ANY(%s)
              AND superseded_by IS NOT NULL
              AND NOT EXISTS (
                  SELECT 1
                  FROM ctl.url_aliases AS a
                  WHERE a.article_id = ctl.article_registry.article_id
              );
            """,
            (expired_ids,),
        )
        return int(cur.rowcount)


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
    - On an alias hit, returns the live canonical `article_id` (following `superseded_by`) and
      its frozen `published_day` without ever modifying `published_day`, and registers any
      additional unseen alias URLs.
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
            if existing_superseded_by is not None:
                (
                    existing_article_id,
                    existing_published_day,
                    existing_first_seen_at,
                    existing_superseded_by,
                ) = _resolve_live_article_row_cur(cur, existing_superseded_by)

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
            if resolved_superseded_by is not None:
                (
                    resolved_article_id,
                    resolved_published_day,
                    resolved_first_seen_at,
                    resolved_superseded_by,
                ) = _resolve_live_article_row_cur(cur, resolved_superseded_by)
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
