"""Unit tests for reconciliation log helpers, retention cutoff math, and key determinism."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest

from nse.contracts.reasons import FilteredReason
from nse.db.quality import compute_outcome_key
from nse.reconciliation import (
    DEFAULT_RECONCILIATION_RETENTION_DAYS,
    LakeAppliedRow,
    ReconciliationPurgeReport,
    backfill_lake_applied_from_watermarks,
    compute_retention_cutoff,
    mark_emitted_sent,
    purge_expired_reconciliation_logs,
    record_emitted_in_tx,
    record_lake_applied_batch,
)
from nse.workers.article_fetcher import compute_emitted_page_key
from nse.workers.feed_poller import compute_emitted_key


class _FakeCursor:
    def __init__(self, conn: _FakeConn) -> None:
        self._conn = conn
        self._rows: list[tuple[Any, ...]] = []
        self.rowcount = 0

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def execute(self, query: str, params: tuple[Any, ...] | None = None) -> None:
        q = " ".join(query.split())
        self._conn.executed.append((q, params))
        if "DELETE FROM ops.emitted_log" in q:
            cutoff = params[0]  # type: ignore[index]
            before = len(self._conn.emitted_log)
            self._conn.emitted_log = {
                k: v for k, v in self._conn.emitted_log.items() if v["emitted_at"] >= cutoff
            }
            self.rowcount = before - len(self._conn.emitted_log)
            return
        if "DELETE FROM ops.outcome_log" in q:
            cutoff = params[0]  # type: ignore[index]
            before = len(self._conn.outcome_log)
            self._conn.outcome_log = {
                k: v for k, v in self._conn.outcome_log.items() if v["occurred_at"] >= cutoff
            }
            self.rowcount = before - len(self._conn.outcome_log)
            return
        if "DELETE FROM ops.staged_log" in q:
            cutoff = params[0]  # type: ignore[index]
            before = len(self._conn.staged_log)
            self._conn.staged_log = {
                k: v
                for k, v in self._conn.staged_log.items()
                if v["state"] == "intended" or (v["written_at"] or v["created_at"]) >= cutoff
            }
            self.rowcount = before - len(self._conn.staged_log)
            return
        if "DELETE FROM ops.indexed_log" in q:
            cutoff = params[0]  # type: ignore[index]
            before = len(self._conn.indexed_log)
            self._conn.indexed_log = {
                k: v for k, v in self._conn.indexed_log.items() if v["indexed_at"] >= cutoff
            }
            self.rowcount = before - len(self._conn.indexed_log)
            return
        if "DELETE FROM ops.lake_applied_log" in q:
            cutoff = params[0]  # type: ignore[index]
            before = len(self._conn.lake_applied_log)
            self._conn.lake_applied_log = {
                k: v for k, v in self._conn.lake_applied_log.items() if v["applied_at"] >= cutoff
            }
            self.rowcount = before - len(self._conn.lake_applied_log)
            return
        if "DELETE FROM ops.tieout_results" in q:
            cutoff = params[0]  # type: ignore[index]
            before = len(self._conn.tieout_results)
            self._conn.tieout_results = {
                k: v for k, v in self._conn.tieout_results.items() if v["hour"] >= cutoff
            }
            self.rowcount = before - len(self._conn.tieout_results)
            return
        if "INSERT INTO ops.emitted_log" in q:
            assert params is not None
            key, hour, emitted_at, emitter, path, src, art_id, raw_url, bronze_ptr = params
            if key not in self._conn.emitted_log:
                self._conn.emitted_log[key] = {
                    "emitted_key": key,
                    "hour": hour,
                    "emitted_at": emitted_at,
                    "sent_at": None,
                    "state": "emitted",
                    "emitter": emitter,
                    "ingest_path": path,
                    "source_id": src,
                    "article_id": art_id,
                    "raw_url": raw_url,
                    "bronze_pointer": bronze_ptr,
                    "sqs_message_id": None,
                }
            self._rows = []
            return
        if "UPDATE ops.emitted_log" in q:
            assert params is not None
            sent_at, msg_id, key, _ = params
            row = self._conn.emitted_log.get(key)
            if row is not None and (
                row["state"] == "emitted" or (row["sqs_message_id"] is None and msg_id is not None)
            ):
                row["state"] = "sent"
                if row["sent_at"] is None:
                    row["sent_at"] = sent_at or datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
                if row["sqs_message_id"] is None:
                    row["sqs_message_id"] = msg_id
                self._rows = [(key,)]
            else:
                self._rows = []
            return
        if "INSERT INTO ops.lake_applied_log" in q and "UNNEST" in q:
            assert params is not None
            t_names, keys, art_ids, vers, hrs, snap_ids, app_ats, bflags = params
            inserted: list[tuple[int]] = []
            for idx in range(len(keys)):
                pk = (t_names[idx], keys[idx])
                if pk not in self._conn.lake_applied_log:
                    self._conn.lake_applied_log[pk] = {
                        "table_name": t_names[idx],
                        "staging_key": keys[idx],
                        "article_id": art_ids[idx],
                        "version": vers[idx],
                        "hour": hrs[idx],
                        "snapshot_id": snap_ids[idx],
                        "applied_at": app_ats[idx],
                        "backfilled": bflags[idx],
                    }
                    inserted.append((1,))
            self._rows = inserted
            return
        if "INSERT INTO ops.lake_applied_log" in q and "FROM ops.outcome_log" in q:
            assert params is not None
            snap_id, ref_now, watermark, window_start = params
            inserted = []
            for ok, o_row in self._conn.outcome_log.items():
                if o_row["hour"] <= watermark and o_row["hour"] >= window_start:
                    pk = ("rejections", ok)
                    if pk not in self._conn.lake_applied_log:
                        self._conn.lake_applied_log[pk] = {
                            "table_name": "rejections",
                            "staging_key": ok,
                            "article_id": o_row.get("article_id"),
                            "version": None,
                            "hour": o_row["hour"],
                            "snapshot_id": snap_id,
                            "applied_at": ref_now,
                            "backfilled": True,
                        }
                        inserted.append((1,))
            self._rows = inserted
            return
        if "INSERT INTO ops.lake_applied_log" in q and "WITH winning AS" in q:
            assert params is not None
            watermark, window_start, table_name, snap_id, ref_now, _ = params
            best: dict[tuple[datetime, str], dict[str, Any]] = {}
            for s_row in self._conn.staged_log.values():
                if (
                    s_row["state"] == "written"
                    and s_row["hour"] <= watermark
                    and s_row["hour"] >= window_start
                ):
                    key = (s_row["hour"], s_row["article_id"])
                    if key not in best or s_row["version"] > best[key]["version"]:
                        best[key] = s_row
            inserted = []
            for w_row in best.values():
                pk = (table_name, w_row["staging_key"])
                if pk not in self._conn.lake_applied_log:
                    self._conn.lake_applied_log[pk] = {
                        "table_name": table_name,
                        "staging_key": w_row["staging_key"],
                        "article_id": w_row["article_id"],
                        "version": w_row["version"],
                        "hour": w_row["hour"],
                        "snapshot_id": snap_id,
                        "applied_at": ref_now,
                        "backfilled": True,
                    }
                    inserted.append((1,))
            self._rows = inserted
            return
        raise AssertionError(f"Unexpected query: {q}")

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakeConn:
    def __init__(self) -> None:
        self.info = SimpleNamespace(transaction_status=psycopg.pq.TransactionStatus.IDLE)
        self.executed: list[tuple[str, tuple[Any, ...] | None]] = []
        self.emitted_log: dict[str, dict[str, Any]] = {}
        self.outcome_log: dict[str, dict[str, Any]] = {}
        self.staged_log: dict[str, dict[str, Any]] = {}
        self.indexed_log: dict[str, dict[str, Any]] = {}
        self.lake_applied_log: dict[tuple[str, str], dict[str, Any]] = {}
        self.tieout_results: dict[tuple[datetime, str], dict[str, Any]] = {}

    @contextmanager
    def transaction(self) -> Iterator[None]:
        yield

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)


def test_key_determinism() -> None:
    k1 = compute_emitted_key("https://example.com/feed.xml", "guid-1", "fp-1")
    k2 = compute_emitted_key("https://example.com/feed.xml", "guid-1", "fp-1")
    assert k1 == k2
    assert k1 != compute_emitted_key("https://example.com/feed.xml", "guid-1", "fp-2")

    p1 = compute_emitted_page_key("art-123", "deadbeef")
    assert p1 == "page:art-123:deadbeef"
    assert p1 == compute_emitted_page_key("art-123", "deadbeef")

    t = datetime(2026, 11, 29, 10, 45, tzinfo=UTC)
    o1 = compute_outcome_key(
        outcome_kind="filtered",
        reason_code=FilteredReason.BLOCKED,
        stage="fetch",
        ingest_path="live",
        source_id="bbc-news",
        hour=t,
        article_id="art-123",
    )
    o2 = compute_outcome_key(
        outcome_kind="filtered",
        reason_code=FilteredReason.BLOCKED,
        stage="fetch",
        ingest_path="live",
        source_id="bbc-news",
        hour=t + timedelta(minutes=10),
        article_id="art-123",
    )
    assert o1 == o2


def test_emitted_log_idempotency_and_mark_sent() -> None:
    conn = _FakeConn()
    t0 = datetime(2026, 11, 29, 10, 15, tzinfo=UTC)

    with conn.cursor() as cur:
        record_emitted_in_tx(
            cur,  # type: ignore[arg-type]
            emitted_key="feed:1",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
            emitted_at=t0,
            raw_url="https://www.bbc.co.uk/news/1",
            bronze_pointer="s3://bronze/feed.gz",
        )
        # Replay before send: no duplicate, stays emitted
        record_emitted_in_tx(
            cur,  # type: ignore[arg-type]
            emitted_key="feed:1",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
            emitted_at=t0 + timedelta(minutes=5),
            raw_url="https://www.bbc.co.uk/news/1",
            bronze_pointer="s3://bronze/feed.gz",
        )

    assert len(conn.emitted_log) == 1
    assert conn.emitted_log["feed:1"]["state"] == "emitted"
    assert conn.emitted_log["feed:1"]["hour"] == datetime(2026, 11, 29, 10, 0, tzinfo=UTC)

    t_sent = datetime(2026, 11, 29, 10, 16, tzinfo=UTC)
    assert mark_emitted_sent(conn, "feed:1", sqs_message_id="sqs-msg-1", sent_at=t_sent) is True  # type: ignore[arg-type]
    assert conn.emitted_log["feed:1"]["state"] == "sent"
    assert conn.emitted_log["feed:1"]["sqs_message_id"] == "sqs-msg-1"
    assert conn.emitted_log["feed:1"]["sent_at"] == t_sent

    # Replay after send does not overwrite sent_at or sqs_message_id, nor revert to emitted
    assert (
        mark_emitted_sent(
            conn,  # type: ignore[arg-type]
            "feed:1",
            sqs_message_id="sqs-msg-2",
            sent_at=t_sent + timedelta(minutes=5),
        )
        is False
    )
    assert conn.emitted_log["feed:1"]["sqs_message_id"] == "sqs-msg-1"
    assert conn.emitted_log["feed:1"]["sent_at"] == t_sent

    with conn.cursor() as cur:
        record_emitted_in_tx(
            cur,  # type: ignore[arg-type]
            emitted_key="feed:1",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
            emitted_at=t0 + timedelta(minutes=10),
        )
    assert conn.emitted_log["feed:1"]["state"] == "sent"


def test_record_lake_applied_batch_idempotent() -> None:
    conn = _FakeConn()
    hour = datetime(2026, 11, 29, 10, 30, tzinfo=UTC)
    rows = [
        LakeAppliedRow(staging_key="k1", article_id="a1", version=1),
        LakeAppliedRow(staging_key="k2", article_id="a2", version=2),
    ]
    inserted1 = record_lake_applied_batch(
        conn,  # type: ignore[arg-type]
        table_name="articles",
        hour=hour,
        rows=rows,
        snapshot_id=42,
        applied_at=hour + timedelta(minutes=5),
    )
    inserted2 = record_lake_applied_batch(
        conn,  # type: ignore[arg-type]
        table_name="articles",
        hour=hour,
        rows=rows,
        snapshot_id=43,
        applied_at=hour + timedelta(minutes=10),
    )
    assert inserted1 == 2
    assert inserted2 == 0
    assert len(conn.lake_applied_log) == 2


def test_retention_cutoff_and_purge_preserves_recent_and_intended() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    cutoff = compute_retention_cutoff(now=now, retention_days=DEFAULT_RECONCILIATION_RETENTION_DAYS)
    assert cutoff == datetime(2026, 11, 23, 12, 0, tzinfo=UTC)

    old_ts = now - timedelta(days=7, seconds=1)
    keep_ts = now - timedelta(days=6, hours=23)

    conn = _FakeConn()
    conn.emitted_log = {
        "old": {"emitted_at": old_ts},
        "keep": {"emitted_at": keep_ts},
    }
    conn.outcome_log = {
        "old": {"occurred_at": old_ts},
        "keep": {"occurred_at": keep_ts},
    }
    conn.staged_log = {
        "old-written": {"state": "written", "created_at": old_ts, "written_at": old_ts},
        "old-intended": {"state": "intended", "created_at": old_ts, "written_at": None},
        "keep-written": {"state": "written", "created_at": keep_ts, "written_at": keep_ts},
    }
    conn.indexed_log = {
        "old": {"indexed_at": old_ts},
        "keep": {"indexed_at": keep_ts},
    }
    conn.lake_applied_log = {
        ("articles", "old"): {"applied_at": old_ts},
        ("articles", "keep"): {"applied_at": keep_ts},
    }

    report = purge_expired_reconciliation_logs(conn, now=now)  # type: ignore[arg-type]
    assert isinstance(report, ReconciliationPurgeReport)
    assert report.emitted_deleted == 1
    assert report.outcome_deleted == 1
    assert report.staged_deleted == 1
    assert report.indexed_deleted == 1
    assert report.lake_applied_deleted == 1
    assert report.total_deleted == 5

    assert set(conn.emitted_log.keys()) == {"keep"}
    assert set(conn.outcome_log.keys()) == {"keep"}
    assert set(conn.staged_log.keys()) == {"old-intended", "keep-written"}
    assert set(conn.indexed_log.keys()) == {"keep"}
    assert set(conn.lake_applied_log.keys()) == {("articles", "keep")}


def test_backfill_lake_applied_respects_watermark_boundaries() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    wm_hour = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    future_hour = datetime(2026, 11, 30, 11, 0, tzinfo=UTC)
    expired_hour = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)

    conn = _FakeConn()
    conn.staged_log = {
        "k-v1": {
            "staging_key": "k-v1",
            "article_id": "a1",
            "version": 1,
            "hour": wm_hour,
            "state": "written",
        },
        "k-v2": {
            "staging_key": "k-v2",
            "article_id": "a1",
            "version": 2,
            "hour": wm_hour,
            "state": "written",
        },
        "k-future": {
            "staging_key": "k-future",
            "article_id": "a2",
            "version": 1,
            "hour": future_hour,
            "state": "written",
        },
        "k-expired": {
            "staging_key": "k-expired",
            "article_id": "a3",
            "version": 1,
            "hour": expired_hour,
            "state": "written",
        },
    }
    conn.outcome_log = {
        "out-ok": {"outcome_key": "out-ok", "article_id": "a4", "hour": wm_hour},
        "out-future": {"outcome_key": "out-future", "article_id": "a5", "hour": future_hour},
    }

    class _FakeTable:
        def __init__(self, wm: datetime | None, snap_id: int | None) -> None:
            self._wm = wm
            self._snap_id = snap_id

        def refresh(self) -> None:
            return None

        def current_snapshot(self) -> Any:
            if self._wm is None or self._snap_id is None:
                return None
            return SimpleNamespace(
                snapshot_id=self._snap_id,
                summary=SimpleNamespace(
                    additional_properties={"nse.staging_watermark": self._wm.isoformat()}
                ),
            )

    class _FakeCatalog:
        def __init__(self) -> None:
            self.tables = {
                ("silver", "url_aliases"): _FakeTable(wm_hour, 101),
                ("silver", "article_bodies"): _FakeTable(None, None),
                ("silver", "articles"): _FakeTable(wm_hour, 103),
                ("silver", "rejections"): _FakeTable(wm_hour, 104),
            }

        def table_exists(self, ident: tuple[str, str]) -> bool:
            return ident in self.tables

        def load_table(self, ident: tuple[str, str]) -> Any:
            return self.tables[ident]

    counts = backfill_lake_applied_from_watermarks(
        conn,  # type: ignore[arg-type]
        _FakeCatalog(),  # type: ignore[arg-type]
        namespace="silver",
        now=now,
    )
    assert counts == {
        "url_aliases": 1,
        "article_bodies": 0,
        "articles": 1,
        "rejections": 1,
    }
    assert ("articles", "k-v2") in conn.lake_applied_log
    assert ("articles", "k-v1") not in conn.lake_applied_log
    assert ("articles", "k-future") not in conn.lake_applied_log
    assert ("articles", "k-expired") not in conn.lake_applied_log
    assert ("rejections", "out-ok") in conn.lake_applied_log
    assert conn.lake_applied_log[("articles", "k-v2")]["backfilled"] is True


def test_validation_errors() -> None:
    conn = _FakeConn()
    with conn.cursor() as cur, pytest.raises(ValueError, match="emitted_key"):
        record_emitted_in_tx(
            cur,  # type: ignore[arg-type]
            emitted_key="  ",
            emitter="feed_poller",
            ingest_path="live",
            source_id="bbc-news",
        )
    with pytest.raises(ValueError, match="retention_days"):
        compute_retention_cutoff(retention_days=0)
    with pytest.raises(ValueError, match="table_name"):
        record_lake_applied_batch(
            conn,  # type: ignore[arg-type]
            table_name="invalid_table",  # type: ignore[arg-type]
            hour=datetime(2026, 11, 30, 10, 0, tzinfo=UTC),
            rows=[LakeAppliedRow(staging_key="k1")],
        )
