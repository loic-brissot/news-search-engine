"""Unit tests for hourly tie-outs T1-T4, thresholds, classification, and T2 replay (TASK-32)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest

from nse import cli as root_cli
from nse.contracts.messages import parse_s3_event_records
from nse.reconciliation import (
    DIVERGENCE_AGE,
    TieOutResult,
    build_s3_event_replay_body,
    classify_t1_key,
    classify_t2_key,
    classify_t3_key,
    classify_t4_key,
    compute_divergence_threshold,
    has_recon_divergence,
    is_recon_divergent,
    load_recent_tieouts,
    replay_missing_t2_keys,
)
from nse.workers.indexer import _parse_index_body


def test_divergence_threshold_and_flag_math() -> None:
    assert compute_divergence_threshold(0) == 5.0
    assert compute_divergence_threshold(100) == 5.0
    assert compute_divergence_threshold(1000) == 5.0
    assert compute_divergence_threshold(2000) == 10.0

    # Strictly greater than max(5, 0.5% * total_keys)
    assert is_recon_divergent(5, 100) is False
    assert is_recon_divergent(6, 100) is True
    assert is_recon_divergent(10, 2000) is False
    assert is_recon_divergent(11, 2000) is True

    with pytest.raises(ValueError, match="total_keys"):
        compute_divergence_threshold(-1)
    with pytest.raises(ValueError, match="divergent_count"):
        is_recon_divergent(-1, 10)


def test_t1_classification_and_6h_cutoff() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    young_ts = now - timedelta(hours=5, minutes=59)
    exact_6h_ts = now - DIVERGENCE_AGE
    old_ts = now - timedelta(hours=6, minutes=1)

    assert classify_t1_key(
        emitted_at=old_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=True,
        has_outcome=False,
        has_intended_staged=False,
    ) == ("terminal", None)

    assert classify_t1_key(
        emitted_at=old_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=True,
        has_intended_staged=False,
    ) == ("terminal", None)

    assert classify_t1_key(
        emitted_at=old_ts,
        now=now,
        state="emitted",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=False,
        has_intended_staged=False,
    ) == ("in_flight", "emitted_unacked")

    assert classify_t1_key(
        emitted_at=old_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=False,
        has_intended_staged=True,
    ) == ("in_flight", "intended_staging")

    assert classify_t1_key(
        emitted_at=old_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=False,
        has_intended_staged=False,
        dlq_depth_map={"nse-process-dlq": 3},
    ) == ("in_flight", "dlq_awaiting_redrive")

    assert classify_t1_key(
        emitted_at=young_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=False,
        has_intended_staged=False,
    ) == ("in_flight", "within_6h_window")

    assert classify_t1_key(
        emitted_at=exact_6h_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=False,
        has_intended_staged=False,
    ) == ("in_flight", "within_6h_window")

    assert classify_t1_key(
        emitted_at=old_ts,
        now=now,
        state="sent",
        emitter="feed_poller",
        has_written_staged=False,
        has_outcome=False,
        has_intended_staged=False,
    ) == ("divergent", "missing_staged_or_outcome")


def test_t2_classification_and_6h_cutoff() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    young_ts = now - timedelta(hours=5, minutes=59)
    old_ts = now - timedelta(hours=6, minutes=1)

    assert classify_t2_key(
        written_at=old_ts,
        now=now,
        has_indexed=True,
    ) == ("terminal", None)

    assert classify_t2_key(
        written_at=old_ts,
        now=now,
        has_indexed=False,
        index_queue_depth=2,
    ) == ("in_flight", "index_queue_backlog")

    assert classify_t2_key(
        written_at=old_ts,
        now=now,
        has_indexed=False,
        dlq_depth_map={"nse-index-live-dlq": 1},
    ) == ("in_flight", "dlq_awaiting_redrive")

    assert classify_t2_key(
        written_at=young_ts,
        now=now,
        has_indexed=False,
    ) == ("in_flight", "within_6h_window")

    assert classify_t2_key(
        written_at=old_ts,
        now=now,
        has_indexed=False,
    ) == ("divergent", "missing_indexed_log")


def test_t3_classification_respects_watermark_and_6h_cutoff() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 11, 30, 5, 0, tzinfo=UTC)
    young_ts = now - timedelta(hours=5, minutes=59)
    old_ts = now - timedelta(hours=6, minutes=1)

    assert classify_t3_key(
        written_at=old_ts,
        now=now,
        hour=hour,
        articles_watermark=hour,
        has_lake_applied=True,
    ) == ("terminal", None)

    # Committer behind (watermark < hour or None) -> always in_flight
    assert classify_t3_key(
        written_at=old_ts,
        now=now,
        hour=hour,
        articles_watermark=None,
        has_lake_applied=False,
    ) == ("in_flight", "awaiting_lake_commit")

    assert classify_t3_key(
        written_at=old_ts,
        now=now,
        hour=hour,
        articles_watermark=hour - timedelta(hours=1),
        has_lake_applied=False,
    ) == ("in_flight", "awaiting_lake_commit")

    # Watermark >= hour, but <= 6h -> in_flight
    assert classify_t3_key(
        written_at=young_ts,
        now=now,
        hour=hour,
        articles_watermark=hour,
        has_lake_applied=False,
    ) == ("in_flight", "within_6h_window")

    # Watermark >= hour and > 6h -> divergent
    assert classify_t3_key(
        written_at=old_ts,
        now=now,
        hour=hour,
        articles_watermark=hour,
        has_lake_applied=False,
    ) == ("divergent", "missing_lake_applied")


def test_t4_classification_sweeper_deadlines_and_6h_cutoff() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    old_ts = now - timedelta(hours=6, minutes=1)

    for state in ("done", "frozen", "skipped"):
        assert classify_t4_key(
            phase2_state=state,
            state_at=old_ts,
            enqueued_at=None,
            now=now,
            superseded_by=None,
            has_fetcher_emit=False,
            has_phase2_outcome=False,
        ) == ("terminal", None)

    assert classify_t4_key(
        phase2_state="pending",
        state_at=old_ts,
        enqueued_at=None,
        now=now,
        superseded_by="art_survivor",
        has_fetcher_emit=False,
        has_phase2_outcome=False,
    ) == ("terminal", None)

    assert classify_t4_key(
        phase2_state="enqueued",
        state_at=old_ts,
        enqueued_at=old_ts,
        now=now,
        superseded_by=None,
        has_fetcher_emit=True,
        has_phase2_outcome=False,
    ) == ("terminal", None)

    assert classify_t4_key(
        phase2_state="enqueued",
        state_at=old_ts,
        enqueued_at=old_ts,
        now=now,
        superseded_by=None,
        has_fetcher_emit=False,
        has_phase2_outcome=True,
    ) == ("terminal", None)

    # Inside sweeper deadlines
    assert classify_t4_key(
        phase2_state="pending",
        state_at=now - timedelta(minutes=3),
        enqueued_at=None,
        now=now,
        superseded_by=None,
        has_fetcher_emit=False,
        has_phase2_outcome=False,
    ) == ("in_flight", "within_pending_deadline")

    assert classify_t4_key(
        phase2_state="enqueued",
        state_at=now - timedelta(hours=1),
        enqueued_at=now - timedelta(hours=1),
        now=now,
        superseded_by=None,
        has_fetcher_emit=False,
        has_phase2_outcome=False,
    ) == ("in_flight", "within_enqueued_deadline")

    # Outside sweeper deadline, but <= 6h
    assert classify_t4_key(
        phase2_state="enqueued",
        state_at=now - timedelta(hours=4),
        enqueued_at=now - timedelta(hours=4),
        now=now,
        superseded_by=None,
        has_fetcher_emit=False,
        has_phase2_outcome=False,
    ) == ("in_flight", "within_6h_window")

    # Outside sweeper deadline and > 6h -> divergent
    assert classify_t4_key(
        phase2_state="pending",
        state_at=old_ts,
        enqueued_at=None,
        now=now,
        superseded_by=None,
        has_fetcher_emit=False,
        has_phase2_outcome=False,
    ) == ("divergent", "stuck_pending")


def test_t2_replay_payload_matches_indexer_parser_and_routes_queues() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 11, 30, 4, 0, tzinfo=UTC)
    live_key = "staging/v1/path=live/dt=2026-11-30/hour=04/art_1_v1.json"
    backfill_key = "staging/v1/path=backfill/dt=2026-11-30/hour=04/art_2_v1.json"

    body = build_s3_event_replay_body(
        staging_bucket="nse-staging",
        staging_key=live_key,
        event_time=now,
    )
    parsed_s3 = parse_s3_event_records(body)
    parsed_idx = _parse_index_body(body)
    assert len(parsed_s3) == 1
    assert parsed_s3[0].staging_key == live_key
    assert parsed_s3[0].bucket == "nse-staging"
    assert parsed_s3[0].ingest_path == "live"
    assert parsed_idx == parsed_s3

    class _FakeSQS:
        def __init__(self) -> None:
            self.sent: list[tuple[str, str]] = []

        def send_message(self, *, QueueUrl: str, MessageBody: str) -> dict[str, str]:
            self.sent.append((QueueUrl, MessageBody))
            return {"MessageId": f"msg-{len(self.sent)}"}

    class _FakeCursor:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self._rows = rows

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, query: str, params: tuple[Any, ...] | None = None) -> None:
            return None

        def fetchall(self) -> list[tuple[Any, ...]]:
            return self._rows

    class _FakeConn:
        def __init__(self, rows: list[tuple[Any, ...]]) -> None:
            self.info = SimpleNamespace(transaction_status=psycopg.pq.TransactionStatus.IDLE)
            self._rows = rows

        @contextmanager
        def transaction(self) -> Iterator[None]:
            yield

        def cursor(self) -> _FakeCursor:
            return _FakeCursor(self._rows)

    fake_sqs = _FakeSQS()
    fake_conn = _FakeConn([(live_key, "live"), (backfill_key, "backfill")])
    sent = replay_missing_t2_keys(
        fake_conn,  # type: ignore[arg-type]
        fake_sqs,
        staging_bucket="nse-staging",
        index_live_queue_url="https://sqs/live",
        index_backfill_queue_url="https://sqs/backfill",
        hour=hour,
        now=now,
    )
    assert sent == 2
    assert fake_sqs.sent[0][0] == "https://sqs/live"
    assert fake_sqs.sent[1][0] == "https://sqs/backfill"
    assert _parse_index_body(fake_sqs.sent[0][1])[0].staging_key == live_key
    assert _parse_index_body(fake_sqs.sent[1][1])[0].staging_key == backfill_key


def test_has_recon_divergence_and_load_recent_tieouts() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    ok = TieOutResult(
        hour=now - timedelta(hours=3),
        tieout="T1",
        evaluated_at=now,
        total_keys=10,
        terminal_count=10,
        in_flight_count=0,
        divergent_count=0,
        divergence_threshold=5.0,
        recon_divergence=False,
    )
    bad = TieOutResult(
        hour=now - timedelta(hours=7),
        tieout="T2",
        evaluated_at=now,
        total_keys=10,
        terminal_count=4,
        in_flight_count=0,
        divergent_count=6,
        divergence_threshold=5.0,
        recon_divergence=True,
    )
    assert has_recon_divergence([ok]) is False
    assert has_recon_divergence([ok, bad]) is True

    class _FakeCursor:
        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *args: object) -> None:
            return None

        def execute(self, query: str, params: tuple[Any, ...] | None = None) -> None:
            assert params is not None
            assert params[0] == datetime(2026, 11, 29, 12, 0, tzinfo=UTC)

        def fetchall(self) -> list[tuple[Any, ...]]:
            return [
                (
                    bad.hour,
                    "T2",
                    now,
                    10,
                    4,
                    0,
                    6,
                    5.0,
                    True,
                    0,
                    {"sample_divergent_keys": ["k1"]},
                )
            ]

    class _FakeConn:
        def __init__(self) -> None:
            self.info = SimpleNamespace(transaction_status=psycopg.pq.TransactionStatus.IDLE)

        @contextmanager
        def transaction(self) -> Iterator[None]:
            yield

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

    loaded = load_recent_tieouts(_FakeConn(), hours=24, now=now)  # type: ignore[arg-type]
    assert len(loaded) == 1
    assert loaded[0].tieout == "T2"
    assert loaded[0].recon_divergence is True
    assert loaded[0].divergent_count == 6
    assert loaded[0].details == {"sample_divergent_keys": ["k1"]}


def test_lake_committer_cli_exposes_reconcile_flag(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        root_cli.main(["lake-committer", "--help"])
    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert "--reconcile" in captured.out
