"""Phase 2 outbox enqueue, completion/dedup helpers, and sweeper with +24h re-check (D5, §4.1)."""

from __future__ import annotations

import hashlib
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Protocol

import psycopg

from nse.contracts.messages import ArticleFetchMessage
from nse.staging.commit import assert_no_open_transaction
from nse.staging.keys import coerce_utc_datetime
from nse.urls.normalize import extract_url_host

logger = logging.getLogger(__name__)

type Phase2State = Literal[
    "none",
    "pending",
    "enqueued",
    "done",
    "recheck_enqueued",
    "frozen",
    "skipped",
]

DEFAULT_PHASE2_PENDING_STALE_AFTER = timedelta(minutes=5)
DEFAULT_PHASE2_ENQUEUED_STALE_AFTER = timedelta(hours=2)
DEFAULT_PHASE2_RECHECK_DELAY = timedelta(hours=24)
DEFAULT_PHASE2_SWEEP_BATCH_SIZE = 100


class SQSArticleFetchSendClient(Protocol):
    """Minimal SQS client interface required to send `ArticleFetchMessage` payloads."""

    def send_message(
        self,
        *,
        QueueUrl: str,
        MessageBody: str,
    ) -> Any: ...


@dataclass(frozen=True, slots=True)
class Phase2CompletionOutcome:
    """Result of completing an initial Phase 2 fetch or +24h re-check."""

    article_id: str
    previous_state: str | None
    new_state: str
    phase2_due_at: datetime | None
    phase2_recheck_done: bool
    last_body_content_hash: str | None
    unchanged_body: bool = False
    already_frozen: bool = False


@dataclass(frozen=True, slots=True)
class Phase2SweepReport:
    """Summary returned by a single `sweep_phase2_outbox` pass."""

    inspected_pending: int = 0
    enqueued_pending: int = 0
    stale_pending: int = 0
    inspected_stale_enqueued: int = 0
    re_enqueued_stale: int = 0
    inspected_recheck_due: int = 0
    enqueued_recheck: int = 0
    total_sent: int = 0
    enqueued_pending_ids: tuple[str, ...] = ()
    re_enqueued_stale_ids: tuple[str, ...] = ()
    enqueued_recheck_ids: tuple[str, ...] = ()


def compute_body_content_hash(body_text: str) -> str:
    """Compute canonical SHA-256 hex digest for an extracted article body."""
    return hashlib.sha256(body_text.encode("utf-8")).hexdigest()


def build_article_fetch_message(
    *,
    article_id: str,
    raw_url: str,
    source_id: str,
    is_recheck: bool = False,
    enqueued_at: datetime | None = None,
    deferral_count: int = 0,
    emitted_key: str | None = None,
) -> ArticleFetchMessage:
    """Build an `ArticleFetchMessage` contract instance for `nse-article-fetch`."""
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")
    if not raw_url or not raw_url.strip():
        raise ValueError("raw_url must be a non-empty string")
    if not source_id or not source_id.strip():
        raise ValueError("source_id must be a non-empty string")

    ts = (
        coerce_utc_datetime(enqueued_at, field_name="enqueued_at")
        if enqueued_at is not None
        else datetime.now(UTC)
    )
    host = extract_url_host(raw_url)
    return ArticleFetchMessage(
        article_id=article_id,
        raw_url=raw_url,
        source_id=source_id,
        host=host,
        deferral_count=deferral_count,
        recheck=is_recheck,
        enqueued_at=ts,
        emitted_key=emitted_key,
    )


def mark_phase2_enqueued(
    conn: psycopg.Connection[Any],
    article_id: str,
    *,
    enqueued_at: datetime | None = None,
    is_recheck: bool = False,
) -> bool:
    """Transition `ctl.article_registry` to `enqueued` or `recheck_enqueued` after SQS send."""
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")

    ts = (
        coerce_utc_datetime(enqueued_at, field_name="enqueued_at")
        if enqueued_at is not None
        else None
    )
    assert_no_open_transaction(conn)

    with conn.transaction(), conn.cursor() as cur:
        if is_recheck:
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_state = 'recheck_enqueued',
                    phase2_enqueued_at = COALESCE(%s, now()),
                    phase2_updated_at = COALESCE(%s, now()),
                    phase2_due_at = NULL,
                    updated_at = now()
                WHERE article_id = %s
                  AND superseded_by IS NULL
                  AND phase2_state IN ('done', 'recheck_enqueued')
                  AND NOT phase2_recheck_done
                RETURNING article_id;
                """,
                (ts, ts, article_id),
            )
        else:
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_state = 'enqueued',
                    phase2_enqueued_at = COALESCE(%s, now()),
                    phase2_updated_at = COALESCE(%s, now()),
                    updated_at = now()
                WHERE article_id = %s
                  AND superseded_by IS NULL
                  AND phase2_state IN ('pending', 'enqueued')
                RETURNING article_id;
                """,
                (ts, ts, article_id),
            )
        return cur.fetchone() is not None


def enqueue_phase2_if_pending(
    conn: psycopg.Connection[Any],
    sqs_client: SQSArticleFetchSendClient,
    queue_url: str,
    *,
    article_id: str,
    raw_url: str,
    source_id: str,
    now: datetime | None = None,
) -> bool:
    """Send an initial `ArticleFetchMessage` if `article_id` is `pending` and mark `enqueued`.

    Never holds a Postgres transaction open across `sqs_client.send_message`.
    """
    if not queue_url or not queue_url.strip():
        raise ValueError("queue_url must be a non-empty string")
    assert_no_open_transaction(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT phase2_state, superseded_by
            FROM ctl.article_registry
            WHERE article_id = %s;
            """,
            (article_id,),
        )
        row = cur.fetchone()
    if row is None:
        return False
    phase2_state = str(row[0]) if row[0] is not None else None
    superseded_by = row[1]
    if superseded_by is not None or phase2_state != "pending":
        return False

    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    fetch_msg = build_article_fetch_message(
        article_id=article_id,
        raw_url=raw_url,
        source_id=source_id,
        is_recheck=False,
        enqueued_at=ref_now,
    )
    assert_no_open_transaction(conn)
    sqs_client.send_message(
        QueueUrl=queue_url,
        MessageBody=fetch_msg.model_dump_json(),
    )
    return mark_phase2_enqueued(conn, article_id, enqueued_at=ref_now, is_recheck=False)


def should_skip_unchanged_body(
    conn: psycopg.Connection[Any],
    article_id: str,
    content_hash: str | None,
    *,
    is_recheck: bool = False,
    now: datetime | None = None,
) -> bool:
    """Return True if `content_hash` matches `last_body_content_hash` (creates no new version).

    When the match occurs during a +24h re-check (`is_recheck=True` or current state is
    `recheck_enqueued`), also transitions the row to `frozen` with `phase2_recheck_done = TRUE`
    and `phase2_due_at = NULL` without staging a new snapshot version.
    """
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")
    if content_hash is None or not content_hash.strip():
        return False

    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    assert_no_open_transaction(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT last_body_content_hash, phase2_state, phase2_recheck_done
            FROM ctl.article_registry
            WHERE article_id = %s
            FOR UPDATE;
            """,
            (article_id,),
        )
        row = cur.fetchone()
        if row is None:
            return False

        stored_hash = str(row[0]) if row[0] is not None else None
        current_state = str(row[1]) if row[1] is not None else None
        recheck_done = bool(row[2])

        if stored_hash is None or stored_hash != content_hash:
            return False

        if (is_recheck or current_state == "recheck_enqueued") and (
            current_state != "frozen" or not recheck_done
        ):
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_state = 'frozen',
                    phase2_recheck_done = TRUE,
                    phase2_due_at = NULL,
                    phase2_updated_at = %s,
                    updated_at = now()
                WHERE article_id = %s;
                """,
                (ref_now, article_id),
            )
        return True


def complete_phase2_fetch(
    conn: psycopg.Connection[Any],
    article_id: str,
    *,
    body_content_hash: str | None = None,
    is_recheck: bool = False,
    now: datetime | None = None,
) -> Phase2CompletionOutcome:
    """Record completion of initial Phase 2 fetch or +24h re-check in `ctl.article_registry`."""
    if not article_id or not article_id.strip():
        raise ValueError("article_id must be a non-empty string")

    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    assert_no_open_transaction(conn)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT phase2_state, phase2_due_at, phase2_recheck_done, last_body_content_hash
            FROM ctl.article_registry
            WHERE article_id = %s
            FOR UPDATE;
            """,
            (article_id,),
        )
        row = cur.fetchone()
        if row is None:
            raise KeyError(f"Article not found in ctl.article_registry: {article_id!r}")

        prev_state = str(row[0]) if row[0] is not None else None
        prev_due_at: datetime | None = row[1].astimezone(UTC) if row[1] is not None else None
        recheck_done = bool(row[2])
        stored_hash = str(row[3]) if row[3] is not None else None

        unchanged = (
            body_content_hash is not None
            and stored_hash is not None
            and body_content_hash == stored_hash
        )

        # Already frozen or recheck_done=True: never schedule another re-check.
        if prev_state == "frozen" or recheck_done:
            if prev_state != "frozen" or prev_due_at is not None or not recheck_done:
                cur.execute(
                    """
                    UPDATE ctl.article_registry
                    SET phase2_state = 'frozen',
                        phase2_recheck_done = TRUE,
                        phase2_due_at = NULL,
                        phase2_updated_at = %s,
                        updated_at = now()
                    WHERE article_id = %s;
                    """,
                    (ref_now, article_id),
                )
            return Phase2CompletionOutcome(
                article_id=article_id,
                previous_state=prev_state,
                new_state="frozen",
                phase2_due_at=None,
                phase2_recheck_done=True,
                last_body_content_hash=stored_hash,
                unchanged_body=unchanged,
                already_frozen=True,
            )

        # Completing the +24h re-check -> freeze permanently.
        if is_recheck or prev_state == "recheck_enqueued":
            next_hash = body_content_hash if body_content_hash is not None else stored_hash
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_state = 'frozen',
                    phase2_recheck_done = TRUE,
                    phase2_due_at = NULL,
                    phase2_updated_at = %s,
                    last_body_content_hash = COALESCE(%s, last_body_content_hash),
                    updated_at = now()
                WHERE article_id = %s;
                """,
                (ref_now, body_content_hash, article_id),
            )
            return Phase2CompletionOutcome(
                article_id=article_id,
                previous_state=prev_state,
                new_state="frozen",
                phase2_due_at=None,
                phase2_recheck_done=True,
                last_body_content_hash=next_hash,
                unchanged_body=unchanged,
                already_frozen=False,
            )

        # Duplicate initial fetch after initial Phase 2 already completed -> preserve phase2_due_at.
        if prev_state == "done":
            if body_content_hash is not None and not unchanged:
                cur.execute(
                    """
                    UPDATE ctl.article_registry
                    SET last_body_content_hash = %s,
                        phase2_updated_at = %s,
                        updated_at = now()
                    WHERE article_id = %s;
                    """,
                    (body_content_hash, ref_now, article_id),
                )
                next_hash = body_content_hash
            else:
                next_hash = stored_hash
            return Phase2CompletionOutcome(
                article_id=article_id,
                previous_state="done",
                new_state="done",
                phase2_due_at=prev_due_at,
                phase2_recheck_done=False,
                last_body_content_hash=next_hash,
                unchanged_body=unchanged,
                already_frozen=False,
            )

        # Initial Phase 2 completion -> mark done and schedule +24h re-check.
        due_at = ref_now + DEFAULT_PHASE2_RECHECK_DELAY
        next_hash = body_content_hash if body_content_hash is not None else stored_hash
        cur.execute(
            """
            UPDATE ctl.article_registry
            SET phase2_state = 'done',
                phase2_due_at = %s,
                phase2_updated_at = %s,
                last_body_content_hash = COALESCE(%s, last_body_content_hash),
                updated_at = now()
            WHERE article_id = %s;
            """,
            (due_at, ref_now, body_content_hash, article_id),
        )
        return Phase2CompletionOutcome(
            article_id=article_id,
            previous_state=prev_state,
            new_state="done",
            phase2_due_at=due_at,
            phase2_recheck_done=False,
            last_body_content_hash=next_hash,
            unchanged_body=unchanged,
            already_frozen=False,
        )


def sweep_phase2_outbox(
    conn: psycopg.Connection[Any],
    sqs_client: SQSArticleFetchSendClient,
    queue_url: str,
    *,
    now: datetime | None = None,
    pending_stale_after: timedelta = DEFAULT_PHASE2_PENDING_STALE_AFTER,
    enqueued_stale_after: timedelta = DEFAULT_PHASE2_ENQUEUED_STALE_AFTER,
    batch_size: int = DEFAULT_PHASE2_SWEEP_BATCH_SIZE,
) -> Phase2SweepReport:
    """Sweep `ctl.article_registry` Phase 2 outbox rows and send `ArticleFetchMessage`s.

    Never holds a Postgres transaction open across `sqs_client.send_message`:
    - Case A: `phase2_state = 'pending'` with a `'written'` Phase 1 intent in `ops.staged_log`
      (recovers post-staging enqueue crashes immediately, including rows stuck > 5 min).
      Rows whose Phase 1 intent is still `'intended'` or `'abandoned'` are NOT enqueued.
    - Case B: `phase2_state IN ('enqueued', 'recheck_enqueued')` stale beyond
      `enqueued_stale_after` (default 2h) -> re-sent, refreshing timestamps.
    - Case C: `phase2_state = 'done'` with `phase2_recheck_done = FALSE` and
      `phase2_due_at <= now` -> sends ONE +24h re-check and transitions to `'recheck_enqueued'`.
    """
    if not queue_url or not queue_url.strip():
        raise ValueError("queue_url must be a non-empty string")
    if pending_stale_after < timedelta(0):
        raise ValueError(f"pending_stale_after must be >= 0, got {pending_stale_after!r}")
    if enqueued_stale_after < timedelta(0):
        raise ValueError(f"enqueued_stale_after must be >= 0, got {enqueued_stale_after!r}")
    if batch_size <= 0:
        raise ValueError(f"batch_size must be > 0, got {batch_size!r}")

    assert_no_open_transaction(conn)
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    pending_cutoff = ref_now - pending_stale_after
    enqueued_cutoff = ref_now - enqueued_stale_after

    # 1. Short read transaction to collect candidates; closed before any SQS I/O.
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                r.article_id,
                r.source_id,
                r.raw_url,
                COALESCE(r.phase2_updated_at, r.updated_at, r.created_at) AS state_ts
            FROM ctl.article_registry AS r
            WHERE r.phase2_state = 'pending'
              AND r.superseded_by IS NULL
              AND EXISTS (
                  SELECT 1
                  FROM ops.staged_log AS sl
                  WHERE sl.article_id = r.article_id
                    AND sl.state = 'written'
              )
            ORDER BY COALESCE(r.phase2_updated_at, r.updated_at, r.created_at) ASC,
                     r.article_id ASC
            LIMIT %s;
            """,
            (batch_size,),
        )
        pending_candidates = [
            (
                str(row[0]),
                str(row[1]),
                str(row[2]),
                row[3].astimezone(UTC) if row[3] is not None else ref_now,
            )
            for row in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT
                r.article_id,
                r.source_id,
                r.raw_url,
                r.phase2_state
            FROM ctl.article_registry AS r
            WHERE r.phase2_state IN ('enqueued', 'recheck_enqueued')
              AND r.superseded_by IS NULL
              AND COALESCE(r.phase2_enqueued_at, r.phase2_updated_at, r.updated_at, r.created_at)
                  <= %s
            ORDER BY COALESCE(
                r.phase2_enqueued_at, r.phase2_updated_at, r.updated_at, r.created_at
            ) ASC,
            r.article_id ASC
            LIMIT %s;
            """,
            (enqueued_cutoff, batch_size),
        )
        stale_enqueued_candidates = [
            (str(row[0]), str(row[1]), str(row[2]), str(row[3])) for row in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT
                r.article_id,
                r.source_id,
                r.raw_url
            FROM ctl.article_registry AS r
            WHERE r.phase2_state = 'done'
              AND NOT r.phase2_recheck_done
              AND r.superseded_by IS NULL
              AND r.phase2_due_at IS NOT NULL
              AND r.phase2_due_at <= %s
            ORDER BY r.phase2_due_at ASC,
                     r.article_id ASC
            LIMIT %s;
            """,
            (ref_now, batch_size),
        )
        recheck_candidates = [(str(row[0]), str(row[1]), str(row[2])) for row in cur.fetchall()]

    enqueued_pending_ids: list[str] = []
    stale_pending_count = 0
    for article_id, source_id, raw_url, state_ts in pending_candidates:
        if state_ts <= pending_cutoff:
            stale_pending_count += 1
        assert_no_open_transaction(conn)
        msg = build_article_fetch_message(
            article_id=article_id,
            raw_url=raw_url,
            source_id=source_id,
            is_recheck=False,
            enqueued_at=ref_now,
        )
        sqs_client.send_message(QueueUrl=queue_url, MessageBody=msg.model_dump_json())
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_state = 'enqueued',
                    phase2_enqueued_at = %s,
                    phase2_updated_at = %s,
                    updated_at = now()
                WHERE article_id = %s
                  AND phase2_state = 'pending'
                  AND superseded_by IS NULL
                RETURNING article_id;
                """,
                (ref_now, ref_now, article_id),
            )
            if cur.fetchone() is not None:
                enqueued_pending_ids.append(article_id)

    re_enqueued_stale_ids: list[str] = []
    for article_id, source_id, raw_url, current_state in stale_enqueued_candidates:
        assert_no_open_transaction(conn)
        is_recheck = current_state == "recheck_enqueued"
        msg = build_article_fetch_message(
            article_id=article_id,
            raw_url=raw_url,
            source_id=source_id,
            is_recheck=is_recheck,
            enqueued_at=ref_now,
        )
        sqs_client.send_message(QueueUrl=queue_url, MessageBody=msg.model_dump_json())
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_enqueued_at = %s,
                    phase2_updated_at = %s,
                    updated_at = now()
                WHERE article_id = %s
                  AND phase2_state = %s
                  AND superseded_by IS NULL
                RETURNING article_id;
                """,
                (ref_now, ref_now, article_id, current_state),
            )
            if cur.fetchone() is not None:
                re_enqueued_stale_ids.append(article_id)

    enqueued_recheck_ids: list[str] = []
    for article_id, source_id, raw_url in recheck_candidates:
        assert_no_open_transaction(conn)
        msg = build_article_fetch_message(
            article_id=article_id,
            raw_url=raw_url,
            source_id=source_id,
            is_recheck=True,
            enqueued_at=ref_now,
        )
        sqs_client.send_message(QueueUrl=queue_url, MessageBody=msg.model_dump_json())
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ctl.article_registry
                SET phase2_state = 'recheck_enqueued',
                    phase2_enqueued_at = %s,
                    phase2_updated_at = %s,
                    phase2_due_at = NULL,
                    updated_at = now()
                WHERE article_id = %s
                  AND phase2_state = 'done'
                  AND NOT phase2_recheck_done
                  AND superseded_by IS NULL
                RETURNING article_id;
                """,
                (ref_now, ref_now, article_id),
            )
            if cur.fetchone() is not None:
                enqueued_recheck_ids.append(article_id)

    total_sent = len(enqueued_pending_ids) + len(re_enqueued_stale_ids) + len(enqueued_recheck_ids)
    return Phase2SweepReport(
        inspected_pending=len(pending_candidates),
        enqueued_pending=len(enqueued_pending_ids),
        stale_pending=stale_pending_count,
        inspected_stale_enqueued=len(stale_enqueued_candidates),
        re_enqueued_stale=len(re_enqueued_stale_ids),
        inspected_recheck_due=len(recheck_candidates),
        enqueued_recheck=len(enqueued_recheck_ids),
        total_sent=total_sent,
        enqueued_pending_ids=tuple(enqueued_pending_ids),
        re_enqueued_stale_ids=tuple(re_enqueued_stale_ids),
        enqueued_recheck_ids=tuple(enqueued_recheck_ids),
    )
