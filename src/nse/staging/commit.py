"""Staging commit point state machine (Invariant 1, §4.1).

No Postgres transaction ever spans an S3 PUT:
1. Tx1 (`allocate_staging_intent`): locks `ctl.article_registry`, checks `inflight_staging_key`,
   increments `version`, records `ops.staged_log` row in state `'intended'`, and commits.
2. Write-once S3 PUT (`put_staged_snapshot`) with `If-None-Match: *` outside any transaction.
3. Tx2 (`confirm_staging_intent`): marks `ops.staged_log` row `'written'`, updates
   `last_staged_key`, clears `inflight_staging_key`, and commits.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

import psycopg

from nse.contracts.snapshots import IngestPath, StagedSnapshot
from nse.staging.keys import (
    build_staging_key,
    coerce_utc_datetime,
    serialize_snapshot,
    utc_hour_floor,
)

type StagingState = Literal["intended", "written", "abandoned"]

_VALID_INGEST_PATHS: frozenset[str] = frozenset({"live", "backfill"})


class S3PutObjectClient(Protocol):
    """Minimal S3 client interface required for write-once staging PUTs."""

    def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        ContentType: str,
        ContentEncoding: str,
        IfNoneMatch: str,
    ) -> Any: ...


class StagingInProgressError(RuntimeError):
    """Raised when another writer already holds an unresolved staging intent for an article."""

    code: str = "staging_in_progress"

    def __init__(self, article_id: str, inflight_staging_key: str) -> None:
        self.article_id = article_id
        self.inflight_staging_key = inflight_staging_key
        self.code = "staging_in_progress"
        super().__init__(
            f"staging_in_progress: article_id={article_id!r} already has "
            f"inflight_staging_key={inflight_staging_key!r}"
        )


@dataclass(frozen=True, slots=True)
class StagingIntent:
    """Committed staging intent allocated by Tx1 before writing to S3."""

    staging_key: str
    article_id: str
    version: int
    hour: datetime
    path: IngestPath
    staged_at: datetime


@dataclass(frozen=True, slots=True)
class StagedIntentRecord:
    """Persisted row from `ops.staged_log` consulted by consumers."""

    staging_key: str
    article_id: str
    version: int
    hour: datetime
    path: IngestPath
    state: StagingState
    created_at: datetime
    written_at: datetime | None
    emitted_key: str | None = None


@dataclass(frozen=True, slots=True)
class StagedResult:
    """Outcome of a completed Tx1 -> S3 PUT -> Tx2 staging commit."""

    intent: StagingIntent
    snapshot: StagedSnapshot
    staging_key: str
    version: int


def assert_no_open_transaction(conn: psycopg.Connection[Any]) -> None:
    """Fail fast if `conn` is inside an open transaction (Invariant 1)."""
    status = conn.info.transaction_status
    if status != psycopg.pq.TransactionStatus.IDLE:
        raise RuntimeError(
            "Postgres transaction must not be open across staging I/O "
            f"(expected IDLE, got {status!r})"
        )


def allocate_staging_intent(
    conn: psycopg.Connection[Any],
    *,
    article_id: str,
    path: IngestPath,
    staged_at: datetime,
    set_phase2_pending: bool = False,
    source_id: str | None = None,
    raw_url: str | None = None,
    emitted_key: str | None = None,
) -> StagingIntent:
    """Run Tx1: allocate the next version and commit an `intended` row in `ops.staged_log`.

    Raises:
        KeyError: if `article_id` does not exist in `ctl.article_registry`.
        StagingInProgressError: if `inflight_staging_key` is already set; rolls back
            without incrementing `version`.
    """
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")
    if path not in _VALID_INGEST_PATHS:
        raise ValueError(f"Invalid ingest path {path!r}; expected 'live' or 'backfill'")

    staged_utc = coerce_utc_datetime(staged_at, field_name="staged_at")
    hour = utc_hour_floor(staged_utc)
    assert_no_open_transaction(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT version, inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s
            FOR UPDATE;
            """,
            (article_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise KeyError(f"Article not found in ctl.article_registry: {article_id!r}")

        current_version = int(row[0])
        inflight_key: str | None = str(row[1]) if row[1] is not None else None
        if inflight_key is not None:
            raise StagingInProgressError(
                article_id=article_id,
                inflight_staging_key=inflight_key,
            )

        new_version = current_version + 1
        staging_key = build_staging_key(path, staged_utc, article_id, new_version)

        cur.execute(
            """
            UPDATE ctl.article_registry
            SET version = %s,
                inflight_staging_key = %s,
                source_id = COALESCE(%s, source_id),
                raw_url = COALESCE(%s, raw_url),
                phase2_state = CASE
                    WHEN %s
                     AND superseded_by IS NULL
                     AND (phase2_state IS NULL OR phase2_state IN ('none', 'pending'))
                    THEN 'pending'
                    ELSE phase2_state
                END,
                phase2_updated_at = CASE
                    WHEN %s
                     AND superseded_by IS NULL
                     AND (phase2_state IS NULL OR phase2_state IN ('none', 'pending'))
                    THEN now()
                    ELSE phase2_updated_at
                END,
                updated_at = now()
            WHERE article_id = %s;
            """,
            (
                new_version,
                staging_key,
                source_id,
                raw_url,
                set_phase2_pending,
                set_phase2_pending,
                article_id,
            ),
        )
        cur.execute(
            """
            INSERT INTO ops.staged_log (
                staging_key,
                article_id,
                version,
                hour,
                path,
                state,
                emitted_key
            )
            VALUES (%s, %s, %s, %s, %s, 'intended', %s);
            """,
            (staging_key, article_id, new_version, hour, path, emitted_key),
        )

    return StagingIntent(
        staging_key=staging_key,
        article_id=article_id,
        version=new_version,
        hour=hour,
        path=path,
        staged_at=staged_utc,
    )


def put_staged_snapshot(
    s3_client: S3PutObjectClient,
    *,
    bucket: str,
    staging_key: str,
    snapshot: StagedSnapshot,
) -> None:
    """Write a serialized gzipped snapshot to S3 staging with write-once `If-None-Match: *`."""
    if not bucket or not bucket.strip():
        raise ValueError("bucket must be a non-empty string")
    if not staging_key or not staging_key.strip():
        raise ValueError("staging_key must be a non-empty string")
    if not snapshot.article_id or not snapshot.article_id.strip():
        raise ValueError("snapshot.article_id must be a non-empty string")
    if isinstance(snapshot.version, bool) or snapshot.version <= 0:
        raise ValueError(f"snapshot.version must be positive, got {snapshot.version!r}")

    expected_suffix = f"/{snapshot.article_id}-{snapshot.version}.json.gz"
    if not staging_key.endswith(expected_suffix):
        raise ValueError(
            f"staging_key {staging_key!r} does not match snapshot "
            f"article_id={snapshot.article_id!r}, version={snapshot.version}"
        )

    payload = serialize_snapshot(snapshot)
    s3_client.put_object(
        Bucket=bucket,
        Key=staging_key,
        Body=payload,
        ContentType="application/json",
        ContentEncoding="gzip",
        IfNoneMatch="*",
    )


def confirm_staging_intent(
    conn: psycopg.Connection[Any],
    *,
    staging_key: str,
    article_id: str,
    written_at: datetime | None = None,
    feed_fingerprint: str | None = None,
) -> bool:
    """Run Tx2: mark an `intended` row `written`, set `last_staged_key`, clear in-flight key.

    Persists `feed_fingerprint` (when provided) only upon confirmation so that an
    abandoned intent never suppresses redelivery of the feed item.

    Returns `True` if this call transitioned the intent from `'intended'` to `'written'`,
    or `False` if the intent was already resolved (or did not exist).
    """
    if not staging_key or not staging_key.strip():
        raise ValueError("staging_key must be a non-empty string")
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")

    written_utc = (
        coerce_utc_datetime(written_at, field_name="written_at") if written_at is not None else None
    )

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s
            FOR UPDATE;
            """,
            (article_id,),
        )
        reg_row = cur.fetchone()
        if reg_row is None:
            return False

        cur.execute(
            """
            UPDATE ops.staged_log
            SET state = 'written',
                written_at = COALESCE(%s, now())
            WHERE staging_key = %s
              AND article_id = %s
              AND state = 'intended'
            RETURNING staging_key;
            """,
            (written_utc, staging_key, article_id),
        )
        if cur.fetchone() is None:
            return False

        cur.execute(
            """
            UPDATE ctl.article_registry
            SET last_staged_key = %s,
                inflight_staging_key = CASE
                    WHEN inflight_staging_key = %s THEN NULL
                    ELSE inflight_staging_key
                END,
                feed_fingerprint = COALESCE(%s, feed_fingerprint),
                updated_at = now()
            WHERE article_id = %s;
            """,
            (staging_key, staging_key, feed_fingerprint, article_id),
        )
        return True


def abandon_staging_intent(
    conn: psycopg.Connection[Any],
    *,
    staging_key: str,
    article_id: str,
) -> bool:
    """Mark an `intended` row `abandoned` and clear `inflight_staging_key` without changing version.

    Returns `True` if transitioned from `'intended'` to `'abandoned'`, or `False` if already
    resolved (or missing).
    """
    if not staging_key or not staging_key.strip():
        raise ValueError("staging_key must be a non-empty string")
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT inflight_staging_key
            FROM ctl.article_registry
            WHERE article_id = %s
            FOR UPDATE;
            """,
            (article_id,),
        )
        reg_row = cur.fetchone()
        if reg_row is None:
            return False

        cur.execute(
            """
            UPDATE ops.staged_log
            SET state = 'abandoned'
            WHERE staging_key = %s
              AND article_id = %s
              AND state = 'intended'
            RETURNING staging_key;
            """,
            (staging_key, article_id),
        )
        if cur.fetchone() is None:
            return False

        cur.execute(
            """
            UPDATE ctl.article_registry
            SET inflight_staging_key = CASE
                    WHEN inflight_staging_key = %s THEN NULL
                    ELSE inflight_staging_key
                END,
                updated_at = now()
            WHERE article_id = %s;
            """,
            (staging_key, article_id),
        )
        return True


def stage_snapshot(
    conn: psycopg.Connection[Any],
    s3_client: S3PutObjectClient,
    *,
    bucket: str,
    article_id: str,
    path: IngestPath,
    staged_at: datetime,
    build_snapshot: Callable[[int], StagedSnapshot],
    set_phase2_pending: bool = False,
    feed_fingerprint: str | None = None,
    source_id: str | None = None,
    raw_url: str | None = None,
    emitted_key: str | None = None,
) -> StagedResult:
    """Execute the full staging commit point: Tx1 -> S3 PUT (no open tx) -> Tx2."""
    assert_no_open_transaction(conn)

    intent = allocate_staging_intent(
        conn,
        article_id=article_id,
        path=path,
        staged_at=staged_at,
        set_phase2_pending=set_phase2_pending,
        source_id=source_id,
        raw_url=raw_url,
        emitted_key=emitted_key,
    )

    assert_no_open_transaction(conn)

    snapshot = build_snapshot(intent.version)
    if snapshot.article_id != intent.article_id or snapshot.version != intent.version:
        raise ValueError(
            "build_snapshot returned mismatched snapshot identity: "
            f"expected ({intent.article_id!r}, {intent.version}), "
            f"got ({snapshot.article_id!r}, {snapshot.version})"
        )

    put_staged_snapshot(
        s3_client,
        bucket=bucket,
        staging_key=intent.staging_key,
        snapshot=snapshot,
    )

    confirm_staging_intent(
        conn,
        staging_key=intent.staging_key,
        article_id=intent.article_id,
        feed_fingerprint=feed_fingerprint,
    )

    return StagedResult(
        intent=intent,
        snapshot=snapshot,
        staging_key=intent.staging_key,
        version=intent.version,
    )


def get_staged_intent(
    conn: psycopg.Connection[Any],
    staging_key: str,
) -> StagedIntentRecord | None:
    """Fetch a single `ops.staged_log` row by `staging_key` for consumer state checks."""
    if not staging_key or not staging_key.strip():
        raise ValueError("staging_key must be a non-empty string")

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                staging_key,
                article_id,
                version,
                hour,
                path,
                state,
                created_at,
                written_at,
                emitted_key
            FROM ops.staged_log
            WHERE staging_key = %s;
            """,
            (staging_key,),
        )
        row = cur.fetchone()
        if row is None:
            return None

        return StagedIntentRecord(
            staging_key=str(row[0]),
            article_id=str(row[1]),
            version=int(row[2]),
            hour=row[3].astimezone(UTC),
            path=row[4],
            state=row[5],
            created_at=row[6].astimezone(UTC),
            written_at=row[7].astimezone(UTC) if row[7] is not None else None,
            emitted_key=str(row[8]) if row[8] is not None else None,
        )
