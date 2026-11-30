"""GDPR / publisher takedown by URL or host across every layer (D4, D9, §4.4, TASK-36)."""

from __future__ import annotations

import contextlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from urllib.parse import urlsplit

import psycopg

import nse
from nse.config import get_settings
from nse.contracts.snapshots import StagedArticleDelete, StagedArticleUpsert
from nse.db.blocklist import BlocklistKind, add_blocklist_entry, normalize_blocklist_value
from nse.local_stack import create_s3_client
from nse.politeness.state import ensure_connection_idle, host_from_url
from nse.staging.commit import (
    S3PutObjectClient,
    abandon_staging_intent,
    assert_no_open_transaction,
    stage_snapshot,
)
from nse.staging.keys import STAGING_KEY_PREFIX, coerce_utc_datetime, read_staged_snapshot
from nse.urls.normalize import InvalidUrlError, normalize_url, url_sha256
from nse.validation.routing import QUARANTINE_KEY_PREFIX
from nse.workers.feed_poller import BRONZE_KEY_PREFIX

_VALID_KINDS: frozenset[str] = frozenset({"url", "host"})
_S3_DELETE_BATCH_SIZE = 1000


class S3TakedownClient(S3PutObjectClient, Protocol):
    """S3 client interface required for takedown across bronze, quarantine, and staging."""

    def list_objects_v2(
        self,
        *,
        Bucket: str,
        Prefix: str,
        ContinuationToken: str = ...,
    ) -> Any: ...

    def get_object(self, *, Bucket: str, Key: str) -> Any: ...

    def delete_object(self, *, Bucket: str, Key: str) -> Any: ...


@dataclass(frozen=True, slots=True)
class _MatchedArticle:
    article_id: str
    published_day: Any
    last_staged_key: str | None
    inflight_staging_key: str | None


@dataclass(frozen=True, slots=True)
class TakedownResult:
    """Outcome summary returned by `execute_takedown`."""

    kind: BlocklistKind
    target: str
    normalized_value: str
    target_host: str
    reason: str
    dry_run: bool
    blocklist_added: bool
    matched_article_ids: tuple[str, ...] = ()
    tombstones_staged: tuple[str, ...] = ()
    tombstone_staging_keys: tuple[str, ...] = ()
    bronze_keys_deleted: tuple[str, ...] = ()
    quarantine_keys_deleted: tuple[str, ...] = ()
    staging_keys_deleted: tuple[str, ...] = ()
    staging_tombstones_kept: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize result to a JSON-friendly dictionary."""
        return {
            "kind": self.kind,
            "target": self.target,
            "normalized_value": self.normalized_value,
            "target_host": self.target_host,
            "reason": self.reason,
            "dry_run": self.dry_run,
            "blocklist_added": self.blocklist_added,
            "matched_article_ids": list(self.matched_article_ids),
            "tombstones_staged": list(self.tombstones_staged),
            "tombstone_staging_keys": list(self.tombstone_staging_keys),
            "bronze_keys_deleted": list(self.bronze_keys_deleted),
            "quarantine_keys_deleted": list(self.quarantine_keys_deleted),
            "staging_keys_deleted": list(self.staging_keys_deleted),
            "staging_tombstones_kept": list(self.staging_tombstones_kept),
        }


def _list_keys(
    s3_client: S3TakedownClient,
    *,
    bucket: str,
    prefix: str,
) -> list[str]:
    keys: list[str] = []
    continuation_token: str | None = None
    while True:
        response = (
            s3_client.list_objects_v2(
                Bucket=bucket,
                Prefix=prefix,
                ContinuationToken=continuation_token,
            )
            if continuation_token is not None
            else s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)
        )
        for obj in response.get("Contents", []):
            obj_key = obj.get("Key")
            if isinstance(obj_key, str) and obj_key:
                keys.append(obj_key)
        if not response.get("IsTruncated"):
            break
        next_token = response.get("NextContinuationToken")
        if not next_token:
            break
        continuation_token = str(next_token)
    return keys


def _delete_s3_keys(
    s3_client: S3TakedownClient,
    *,
    bucket: str,
    keys: list[str],
) -> None:
    if not keys:
        return
    delete_objects_fn = getattr(s3_client, "delete_objects", None)
    if callable(delete_objects_fn):
        for start in range(0, len(keys), _S3_DELETE_BATCH_SIZE):
            batch = keys[start : start + _S3_DELETE_BATCH_SIZE]
            delete_objects_fn(
                Bucket=bucket,
                Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
            )
        return

    for key in keys:
        s3_client.delete_object(Bucket=bucket, Key=key)


def _parse_s3_pointer_for_bucket(pointer: str | None, expected_bucket: str) -> str | None:
    if not pointer or not pointer.strip():
        return None
    parsed = urlsplit(pointer.strip())
    if parsed.scheme.lower() != "s3" or parsed.netloc != expected_bucket:
        return None
    key = parsed.path.lstrip("/")
    return key or None


def _is_article_bronze_key(key: str) -> bool:
    return key.startswith(f"{BRONZE_KEY_PREFIX}/kind=article/")


def _safe_host_matches(raw_url: str | None, target_host: str) -> bool:
    if not raw_url:
        return False
    try:
        return host_from_url(raw_url) == target_host
    except InvalidUrlError:
        return False


def _expand_superseded_ids(
    cur: psycopg.Cursor[Any],
    seed_ids: set[str],
) -> set[str]:
    """Expand `seed_ids` across `superseded_by` links in both directions."""
    if not seed_ids:
        return set()
    cur.execute(
        """
        WITH RECURSIVE related AS (
            SELECT article_id, superseded_by
            FROM ctl.article_registry
            WHERE article_id = ANY(%s)
            UNION
            SELECT ar.article_id, ar.superseded_by
            FROM ctl.article_registry AS ar
            JOIN related AS r
              ON ar.article_id = r.superseded_by
              OR ar.superseded_by = r.article_id
        )
        SELECT article_id FROM related;
        """,
        (sorted(seed_ids),),
    )
    expanded = set(seed_ids)
    for row in cur.fetchall():
        if row[0] is not None:
            expanded.add(str(row[0]))
    return expanded


def _discover_matching_articles(
    conn: psycopg.Connection[Any],
    *,
    kind: BlocklistKind,
    normalized_value: str,
    target_host: str,
) -> list[_MatchedArticle]:
    """Find all `ctl.article_registry` rows (live and superseded) matching `kind` and target."""
    ensure_connection_idle(conn)
    seed_ids: set[str] = set()

    with conn.transaction(), conn.cursor() as cur:
        if kind == "url":
            alias_hash = url_sha256(normalized_value)
            cur.execute(
                """
                SELECT DISTINCT article_id
                FROM ctl.url_aliases
                WHERE alias_hash = %s OR url = %s;
                """,
                (alias_hash, normalized_value),
            )
            seed_ids.update(str(row[0]) for row in cur.fetchall() if row[0] is not None)

            cur.execute(
                """
                SELECT article_id
                FROM ctl.article_registry
                WHERE raw_url = %s;
                """,
                (normalized_value,),
            )
            seed_ids.update(str(row[0]) for row in cur.fetchall() if row[0] is not None)

            cur.execute(
                """
                SELECT DISTINCT article_id
                FROM serve.articles
                WHERE raw_url = %s OR canonical_url = %s;
                """,
                (normalized_value, normalized_value),
            )
            seed_ids.update(str(row[0]) for row in cur.fetchall() if row[0] is not None)
        else:
            host_pattern = f"%{target_host}%"
            cur.execute(
                """
                SELECT DISTINCT article_id, url
                FROM ctl.url_aliases
                WHERE url ILIKE %s;
                """,
                (host_pattern,),
            )
            for row in cur.fetchall():
                if row[0] is not None and _safe_host_matches(str(row[1]), target_host):
                    seed_ids.add(str(row[0]))

            cur.execute(
                """
                SELECT article_id, raw_url
                FROM ctl.article_registry
                WHERE raw_url ILIKE %s;
                """,
                (host_pattern,),
            )
            for row in cur.fetchall():
                if row[0] is not None and _safe_host_matches(str(row[1]), target_host):
                    seed_ids.add(str(row[0]))

            cur.execute(
                """
                SELECT DISTINCT article_id
                FROM serve.articles
                WHERE url_host = %s;
                """,
                (target_host,),
            )
            seed_ids.update(str(row[0]) for row in cur.fetchall() if row[0] is not None)

        all_ids = _expand_superseded_ids(cur, seed_ids)
        if not all_ids:
            return []

        cur.execute(
            """
            SELECT article_id, published_day, last_staged_key, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = ANY(%s)
            ORDER BY article_id ASC;
            """,
            (sorted(all_ids),),
        )
        return [
            _MatchedArticle(
                article_id=str(row[0]),
                published_day=row[1],
                last_staged_key=str(row[2]) if row[2] is not None else None,
                inflight_staging_key=str(row[3]) if row[3] is not None else None,
            )
            for row in cur.fetchall()
        ]


def _collect_url_bronze_keys_from_db(
    conn: psycopg.Connection[Any],
    *,
    article_ids: list[str],
    normalized_url: str,
    bronze_bucket: str,
) -> set[str]:
    """Collect `kind=article` bronze keys for the matched URL/articles from DB logs."""
    keys: set[str] = set()
    with conn.transaction(), conn.cursor() as cur:
        if article_ids:
            cur.execute(
                """
                SELECT DISTINCT bronze_pointer
                FROM ops.emitted_log
                WHERE bronze_pointer IS NOT NULL
                  AND (article_id = ANY(%s) OR raw_url = %s);
                """,
                (article_ids, normalized_url),
            )
            for row in cur.fetchall():
                key = _parse_s3_pointer_for_bucket(row[0], bronze_bucket)
                if key is not None and _is_article_bronze_key(key):
                    keys.add(key)

            cur.execute(
                """
                SELECT DISTINCT bronze_pointer
                FROM ops.outcome_log
                WHERE bronze_pointer IS NOT NULL
                  AND (article_id = ANY(%s) OR raw_url = %s);
                """,
                (article_ids, normalized_url),
            )
            for row in cur.fetchall():
                key = _parse_s3_pointer_for_bucket(row[0], bronze_bucket)
                if key is not None and _is_article_bronze_key(key):
                    keys.add(key)

            cur.execute(
                """
                SELECT DISTINCT bronze_pointer
                FROM serve.articles
                WHERE article_id = ANY(%s)
                  AND bronze_pointer IS NOT NULL;
                """,
                (article_ids,),
            )
            for row in cur.fetchall():
                key = _parse_s3_pointer_for_bucket(row[0], bronze_bucket)
                if key is not None and _is_article_bronze_key(key):
                    keys.add(key)
        else:
            for table_name in ("ops.emitted_log", "ops.outcome_log"):
                cur.execute(
                    f"""
                    SELECT DISTINCT bronze_pointer
                    FROM {table_name}
                    WHERE bronze_pointer IS NOT NULL
                      AND raw_url = %s;
                    """,
                    (normalized_url,),
                )
                for row in cur.fetchall():
                    key = _parse_s3_pointer_for_bucket(row[0], bronze_bucket)
                    if key is not None and _is_article_bronze_key(key):
                        keys.add(key)
    return keys


def _collect_staged_log_keys(
    conn: psycopg.Connection[Any],
    article_ids: list[str],
) -> set[str]:
    if not article_ids:
        return set()
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT staging_key
            FROM ops.staged_log
            WHERE article_id = ANY(%s);
            """,
            (article_ids,),
        )
        return {str(row[0]) for row in cur.fetchall() if row[0] is not None}


def _matching_quarantine_keys_for_url(
    s3_client: S3TakedownClient,
    *,
    quarantine_bucket: str,
    target_host: str,
    normalized_url: str,
    matched_article_ids: set[str],
) -> list[str]:
    prefix = f"{QUARANTINE_KEY_PREFIX}/host={target_host}/"
    candidate_keys = _list_keys(s3_client, bucket=quarantine_bucket, prefix=prefix)
    matched: list[str] = []

    for obj_key in candidate_keys:
        resp = s3_client.get_object(Bucket=quarantine_bucket, Key=obj_key)
        raw_bytes = bytes(resp["Body"].read())
        try:
            payload = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if not isinstance(payload, dict):
            continue

        envelope_article_id = payload.get("article_id")
        if isinstance(envelope_article_id, str) and envelope_article_id in matched_article_ids:
            matched.append(obj_key)
            continue

        url_candidates: list[str] = []
        raw_url = payload.get("raw_url")
        if isinstance(raw_url, str):
            url_candidates.append(raw_url)
        replay_msg = payload.get("replay_message")
        if isinstance(replay_msg, dict):
            for field in ("raw_url", "final_url"):
                val = replay_msg.get(field)
                if isinstance(val, str):
                    url_candidates.append(val)

        for candidate in url_candidates:
            with contextlib.suppress(InvalidUrlError):
                if normalize_url(candidate) == normalized_url:
                    matched.append(obj_key)
                    break

    return sorted(set(matched))


def _key_matches_article_ids(obj_key: str, article_ids: set[str]) -> bool:
    if not obj_key.endswith(".json.gz"):
        return False
    filename = obj_key.rsplit("/", maxsplit=1)[-1]
    stem = filename.removesuffix(".json.gz")
    article_id, sep, version_str = stem.rpartition("-")
    if not sep or not version_str.isdigit():
        return False
    return article_id in article_ids


def _list_staging_candidate_keys(
    s3_client: S3TakedownClient,
    *,
    staging_bucket: str,
    staging_retention_days: int,
    ref_now: datetime,
    known_db_keys: set[str],
    article_ids: set[str],
) -> list[str]:
    if not article_ids:
        return []

    candidate_keys: set[str] = {
        key for key in known_db_keys if _key_matches_article_ids(key, article_ids)
    }
    start_day = ref_now.date() - timedelta(days=staging_retention_days)
    end_day = ref_now.date() + timedelta(days=1)
    day_count = (end_day - start_day).days + 1

    for offset in range(day_count):
        dt_str = (start_day + timedelta(days=offset)).isoformat()
        for ingest_path in ("live", "backfill"):
            prefix = f"{STAGING_KEY_PREFIX}/path={ingest_path}/dt={dt_str}/"
            for obj_key in _list_keys(s3_client, bucket=staging_bucket, prefix=prefix):
                if _key_matches_article_ids(obj_key, article_ids):
                    candidate_keys.add(obj_key)

    return sorted(candidate_keys)


def execute_takedown(
    conn: psycopg.Connection[Any],
    s3_client: S3TakedownClient,
    *,
    kind: BlocklistKind,
    target: str,
    reason: str = "takedown",
    bronze_bucket: str,
    staging_bucket: str,
    quarantine_bucket: str,
    staging_retention_days: int = 7,
    dry_run: bool = False,
    now: datetime | None = None,
) -> TakedownResult:
    """Execute a GDPR/publisher takedown by URL or host across every storage layer (§4.4)."""
    if kind not in _VALID_KINDS:
        raise ValueError(f"Invalid takedown kind {kind!r}; expected 'url' or 'host'")
    if not target or not target.strip():
        raise ValueError("target must be a non-empty string")
    if isinstance(staging_retention_days, bool) or staging_retention_days < 1:
        raise ValueError(f"staging_retention_days must be >= 1, got {staging_retention_days!r}")
    if not bronze_bucket.strip() or not staging_bucket.strip() or not quarantine_bucket.strip():
        raise ValueError("bronze_bucket, staging_bucket, and quarantine_bucket must be non-empty")

    assert_no_open_transaction(conn)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    cleaned_reason = reason.strip() if reason and reason.strip() else "takedown"

    normalized_value = normalize_blocklist_value(kind, target)
    target_host = host_from_url(normalized_value) if kind == "url" else normalized_value

    # Step 1: Persist to ctl.blocklist.
    if not dry_run:
        add_blocklist_entry(conn, kind=kind, value=normalized_value, reason=cleaned_reason)

    # Step 2: Discover all matching article_ids (live + superseded).
    matched_articles = _discover_matching_articles(
        conn,
        kind=kind,
        normalized_value=normalized_value,
        target_host=target_host,
    )
    matched_ids = [art.article_id for art in matched_articles]
    matched_id_set = set(matched_ids)

    # Step 3: Mark phase2 skipped and stage content-free StagedArticleDelete tombstones.
    tombstones_staged: list[str] = []
    tombstone_keys: set[str] = set()
    if not dry_run:
        for art in matched_articles:
            if art.inflight_staging_key is not None:
                abandon_staging_intent(
                    conn,
                    staging_key=art.inflight_staging_key,
                    article_id=art.article_id,
                )

            with conn.transaction(), conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE ctl.article_registry
                    SET phase2_state = 'skipped',
                        phase2_due_at = NULL,
                        phase2_updated_at = %s,
                        updated_at = now()
                    WHERE article_id = %s;
                    """,
                    (ref_now, art.article_id),
                )

            def _build_tombstone(
                version: int,
                *,
                matched: _MatchedArticle = art,
            ) -> StagedArticleDelete:
                return StagedArticleDelete(
                    article_id=matched.article_id,
                    version=version,
                    published_day=matched.published_day,
                    staged_at=ref_now,
                    superseded_by=None,
                    reason=cleaned_reason,
                    pipeline_version=nse.__version__,
                )

            staged = stage_snapshot(
                conn,
                s3_client,
                bucket=staging_bucket.strip(),
                article_id=art.article_id,
                path="live",
                staged_at=ref_now,
                build_snapshot=_build_tombstone,
                set_phase2_pending=False,
            )
            tombstones_staged.append(art.article_id)
            tombstone_keys.add(staged.staging_key)

    # Step 4: Inspect staging objects (keep tombstones & collect URL bronze pointers).
    known_staged_keys = _collect_staged_log_keys(conn, matched_ids)
    staging_candidates = _list_staging_candidate_keys(
        s3_client,
        staging_bucket=staging_bucket.strip(),
        staging_retention_days=staging_retention_days,
        ref_now=ref_now,
        known_db_keys=known_staged_keys,
        article_ids=matched_id_set,
    )

    staging_to_delete: list[str] = []
    staging_tombstones_kept: set[str] = set(tombstone_keys)
    snapshot_bronze_keys: set[str] = set()

    for key in staging_candidates:
        if key in tombstone_keys:
            continue
        snap = read_staged_snapshot(s3_client, staging_bucket.strip(), key)
        if isinstance(snap, StagedArticleDelete):
            staging_tombstones_kept.add(key)
            continue
        assert isinstance(snap, StagedArticleUpsert)
        staging_to_delete.append(key)
        if kind == "url":
            b_key = _parse_s3_pointer_for_bucket(snap.bronze_pointer, bronze_bucket.strip())
            if b_key is not None and _is_article_bronze_key(b_key):
                snapshot_bronze_keys.add(b_key)

    # Bronze keys to delete.
    if kind == "host":
        feed_prefix = f"{BRONZE_KEY_PREFIX}/kind=feed/host={target_host}/"
        article_prefix = f"{BRONZE_KEY_PREFIX}/kind=article/host={target_host}/"
        bronze_to_delete = sorted(
            set(_list_keys(s3_client, bucket=bronze_bucket.strip(), prefix=feed_prefix))
            | set(_list_keys(s3_client, bucket=bronze_bucket.strip(), prefix=article_prefix))
        )
    else:
        db_bronze_keys = _collect_url_bronze_keys_from_db(
            conn,
            article_ids=matched_ids,
            normalized_url=normalized_value,
            bronze_bucket=bronze_bucket.strip(),
        )
        bronze_to_delete = sorted(db_bronze_keys | snapshot_bronze_keys)

    # Quarantine keys to delete.
    if kind == "host":
        quarantine_prefix = f"{QUARANTINE_KEY_PREFIX}/host={target_host}/"
        quarantine_to_delete = sorted(
            set(_list_keys(s3_client, bucket=quarantine_bucket.strip(), prefix=quarantine_prefix))
        )
    else:
        quarantine_to_delete = _matching_quarantine_keys_for_url(
            s3_client,
            quarantine_bucket=quarantine_bucket.strip(),
            target_host=target_host,
            normalized_url=normalized_value,
            matched_article_ids=matched_id_set,
        )

    if not dry_run:
        _delete_s3_keys(s3_client, bucket=bronze_bucket.strip(), keys=bronze_to_delete)
        _delete_s3_keys(s3_client, bucket=quarantine_bucket.strip(), keys=quarantine_to_delete)
        _delete_s3_keys(s3_client, bucket=staging_bucket.strip(), keys=staging_to_delete)

    return TakedownResult(
        kind=kind,
        target=target,
        normalized_value=normalized_value,
        target_host=target_host,
        reason=cleaned_reason,
        dry_run=dry_run,
        blocklist_added=not dry_run,
        matched_article_ids=tuple(matched_ids),
        tombstones_staged=tuple(tombstones_staged),
        tombstone_staging_keys=tuple(sorted(tombstone_keys)),
        bronze_keys_deleted=tuple(bronze_to_delete),
        quarantine_keys_deleted=tuple(quarantine_to_delete),
        staging_keys_deleted=tuple(sorted(staging_to_delete)),
        staging_tombstones_kept=tuple(sorted(staging_tombstones_kept)),
    )


def run_takedown(
    *,
    kind: BlocklistKind,
    target: str,
    reason: str = "takedown",
    dry_run: bool = False,
    database_url: str | None = None,
) -> TakedownResult:
    """Connect to Postgres/S3 using runtime settings and execute a takedown."""
    cfg = get_settings()
    resolved_db_url = (
        database_url.strip()
        if database_url is not None and database_url.strip()
        else cfg.database_url
    )
    if not resolved_db_url:
        raise ValueError("database_url must be non-empty")
    s3_client = create_s3_client(cfg)
    with psycopg.connect(resolved_db_url) as conn:
        return execute_takedown(
            conn,
            s3_client,
            kind=kind,
            target=target,
            reason=reason,
            bronze_bucket=cfg.bronze_bucket,
            staging_bucket=cfg.staging_bucket,
            quarantine_bucket=cfg.quarantine_bucket,
            staging_retention_days=cfg.staging_retention_days,
            dry_run=dry_run,
        )


__all__ = [
    "S3TakedownClient",
    "TakedownResult",
    "execute_takedown",
    "run_takedown",
]
