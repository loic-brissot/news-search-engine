"""Staging-intent sweeper resolving stale `intended` rows against S3 (§4.1)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Protocol

import psycopg
from botocore.exceptions import ClientError

from nse.staging.commit import (
    abandon_staging_intent,
    assert_no_open_transaction,
    confirm_staging_intent,
)
from nse.staging.keys import coerce_utc_datetime, utc_hour_floor

DEFAULT_INTENT_STALE_AFTER = timedelta(minutes=5)


class S3HeadObjectClient(Protocol):
    """Minimal S3 client interface required to probe staged object existence."""

    def head_object(self, *, Bucket: str, Key: str) -> Any: ...


@dataclass(frozen=True, slots=True)
class SweepResult:
    """Summary of a staging-intent sweeper pass."""

    inspected: int
    confirmed: int
    abandoned: int
    confirmed_keys: tuple[str, ...]
    abandoned_keys: tuple[str, ...]


def _s3_object_exists(
    s3_client: S3HeadObjectClient,
    *,
    bucket: str,
    staging_key: str,
) -> bool:
    """Check whether `staging_key` exists in `bucket`; re-raise unexpected S3 errors."""
    try:
        s3_client.head_object(Bucket=bucket, Key=staging_key)
        return True
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        status_code = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status_code == 404 or error_code in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def sweep_stale_intents(
    conn: psycopg.Connection[Any],
    s3_client: S3HeadObjectClient,
    *,
    bucket: str,
    stale_after: timedelta = DEFAULT_INTENT_STALE_AFTER,
    now: datetime | None = None,
    hour: datetime | None = None,
) -> SweepResult:
    """Resolve `ops.staged_log` rows stuck in `'intended'` beyond `stale_after`.

    1. Queries candidate `'intended'` rows in a short read transaction and closes it
       before making any S3 calls.
    2. For each candidate, probes S3 with `head_object` outside any Postgres transaction:
       - Object exists -> executes Tx2 (`confirm_staging_intent`) to mark `'written'`.
       - Object absent (404 / NoSuchKey) -> executes abandonment transaction to mark
         `'abandoned'` and clear `inflight_staging_key` (without decrementing `version`).
       - Unexpected S3 error -> re-raised without mutating Postgres state.
    """
    if not bucket or not bucket.strip():
        raise ValueError("bucket must be a non-empty string")
    if stale_after < timedelta(0):
        raise ValueError("stale_after must be non-negative")

    now_utc = coerce_utc_datetime(now, field_name="now") if now is not None else None
    hour_utc = utc_hour_floor(hour) if hour is not None else None
    assert_no_open_transaction(conn)

    with conn.transaction(), conn.cursor() as cur:
        if now_utc is not None:
            cutoff = now_utc - stale_after
            if hour_utc is None:
                cur.execute(
                    """
                    SELECT staging_key, article_id
                    FROM ops.staged_log
                    WHERE state = 'intended'
                      AND created_at <= %s
                    ORDER BY created_at ASC, staging_key ASC;
                    """,
                    (cutoff,),
                )
            else:
                cur.execute(
                    """
                    SELECT staging_key, article_id
                    FROM ops.staged_log
                    WHERE state = 'intended'
                      AND hour = %s
                      AND created_at <= %s
                    ORDER BY created_at ASC, staging_key ASC;
                    """,
                    (hour_utc, cutoff),
                )
        else:
            if hour_utc is None:
                cur.execute(
                    """
                    SELECT staging_key, article_id
                    FROM ops.staged_log
                    WHERE state = 'intended'
                      AND created_at <= now() - %s::interval
                    ORDER BY created_at ASC, staging_key ASC;
                    """,
                    (stale_after,),
                )
            else:
                cur.execute(
                    """
                    SELECT staging_key, article_id
                    FROM ops.staged_log
                    WHERE state = 'intended'
                      AND hour = %s
                      AND created_at <= now() - %s::interval
                    ORDER BY created_at ASC, staging_key ASC;
                    """,
                    (hour_utc, stale_after),
                )

        candidates = [(str(row[0]), str(row[1])) for row in cur.fetchall()]

    confirmed_keys: list[str] = []
    abandoned_keys: list[str] = []

    for staging_key, article_id in candidates:
        assert_no_open_transaction(conn)
        if _s3_object_exists(s3_client, bucket=bucket, staging_key=staging_key):
            if confirm_staging_intent(
                conn,
                staging_key=staging_key,
                article_id=article_id,
                written_at=now_utc,
            ):
                confirmed_keys.append(staging_key)
        else:
            if abandon_staging_intent(
                conn,
                staging_key=staging_key,
                article_id=article_id,
            ):
                abandoned_keys.append(staging_key)

    return SweepResult(
        inspected=len(candidates),
        confirmed=len(confirmed_keys),
        abandoned=len(abandoned_keys),
        confirmed_keys=tuple(confirmed_keys),
        abandoned_keys=tuple(abandoned_keys),
    )
