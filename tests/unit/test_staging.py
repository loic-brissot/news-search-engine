"""Unit tests for staging keys, snapshot serialization, and Invariant 1 guards."""

from __future__ import annotations

import gzip
import io
from datetime import UTC, date, datetime, timedelta, timezone
from typing import Any, cast

import psycopg
import pytest
from botocore.exceptions import ClientError
from pydantic import ValidationError

from nse.contracts import (
    EMBEDDING_DIM,
    StagedArticleDelete,
    StagedArticleUpsert,
    UrlAliasInput,
)
from nse.staging import (
    DEFAULT_INTENT_STALE_AFTER,
    StagingInProgressError,
    allocate_staging_intent,
    build_staging_key,
    deserialize_snapshot,
    put_staged_snapshot,
    read_staged_snapshot,
    serialize_snapshot,
    stage_snapshot,
    sweep_stale_intents,
    utc_hour_floor,
)


def _sample_upsert(
    *,
    article_id: str = "9f2c41e41a",
    version: int = 1,
    staged_at: datetime | None = None,
) -> StagedArticleUpsert:
    ts = staged_at or datetime(2026, 11, 29, 18, 58, 3, tzinfo=UTC)
    return StagedArticleUpsert(
        article_id=article_id,
        version=version,
        published_day=date(2026, 11, 29),
        ingest_path="live",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
        canonical_url="https://www.bbc.com/news/articles/c4g7xk2v9q1o",
        url_host="www.bbc.co.uk",
        lang="en",
        lang_confidence=0.97,
        lang_source="detected",
        title="Global markets rally on energy news",
        summary="Short publisher summary.",
        summary_source="rss",
        published_at=ts,
        published_at_source="feed",
        first_seen_at=ts,
        staged_at=ts,
        content_quality=2,
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=www.bbc.co.uk/dt=2026-11-29/a.gz",
        embedding_model="multilingual-e5-small@rev1",
        embedding_input="title_summary",
        embedding=[0.01] * EMBEDDING_DIM,
        aliases=[
            UrlAliasInput(
                url="https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o",
                alias_hash="9f2c41e41a",
                kind="raw",
            )
        ],
        pipeline_version="0.1.0",
    )


def _sample_delete(
    *,
    article_id: str = "9f2c41e41a",
    version: int = 2,
    staged_at: datetime | None = None,
) -> StagedArticleDelete:
    ts = staged_at or datetime(2026, 11, 29, 19, 15, 0, tzinfo=UTC)
    return StagedArticleDelete(
        article_id=article_id,
        version=version,
        published_day=date(2026, 11, 29),
        staged_at=ts,
        superseded_by="1111aaaa2222bbbb",
        reason="identity_collision_merge",
        pipeline_version="0.1.0",
    )


@pytest.mark.parametrize(
    ("path", "staged_at", "article_id", "version", "expected"),
    [
        (
            "live",
            datetime(2026, 11, 29, 8, 5, 42, tzinfo=UTC),
            "abc123",
            1,
            "staging/v1/path=live/dt=2026-11-29/hour=08/abc123-1.json.gz",
        ),
        (
            "backfill",
            datetime(2026, 11, 30, 0, 0, 0, tzinfo=UTC),
            "def456",
            12,
            "staging/v1/path=backfill/dt=2026-11-30/hour=00/def456-12.json.gz",
        ),
        # Non-UTC timestamp crossing midnight forward into UTC next day.
        (
            "live",
            datetime(2026, 11, 29, 23, 30, 0, tzinfo=timezone(timedelta(hours=-2))),
            "art99",
            3,
            "staging/v1/path=live/dt=2026-11-30/hour=01/art99-3.json.gz",
        ),
        # Non-UTC timestamp crossing midnight backward into UTC previous day.
        (
            "backfill",
            datetime(2026, 11, 30, 1, 15, 0, tzinfo=timezone(timedelta(hours=5, minutes=30))),
            "art77",
            4,
            "staging/v1/path=backfill/dt=2026-11-29/hour=19/art77-4.json.gz",
        ),
    ],
)
def test_build_staging_key_utc_conversion_and_paths(
    path: Any,
    staged_at: datetime,
    article_id: str,
    version: int,
    expected: str,
) -> None:
    assert build_staging_key(path, staged_at, article_id, version) == expected


def test_build_staging_key_rejects_invalid_inputs() -> None:
    aware = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)
    naive = datetime(2026, 11, 29, 12, 0, 0)

    with pytest.raises(ValueError, match="timezone-aware"):
        build_staging_key("live", naive, "abc", 1)

    for bad_version in (0, -1, -100):
        with pytest.raises(ValueError, match="positive integer"):
            build_staging_key("live", aware, "abc", bad_version)

    with pytest.raises(ValueError, match="positive integer"):
        build_staging_key("live", aware, "abc", True)

    with pytest.raises(ValueError, match="Invalid ingest path"):
        build_staging_key(cast(Any, "other"), aware, "abc", 1)

    for bad_id in ("", "   ", "a/b"):
        with pytest.raises(ValueError, match="article_id"):
            build_staging_key("live", aware, bad_id, 1)


def test_utc_hour_floor() -> None:
    offset_dt = datetime(2026, 11, 29, 23, 45, 19, 987654, tzinfo=timezone(timedelta(hours=-2)))
    floored = utc_hour_floor(offset_dt)
    assert floored == datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    assert floored.tzinfo == UTC

    with pytest.raises(ValueError, match="timezone-aware"):
        utc_hour_floor(datetime(2026, 11, 29, 12, 34, 56))


def test_serialize_and_deserialize_upsert_and_delete_roundtrip() -> None:
    upsert = _sample_upsert()
    upsert_bytes = serialize_snapshot(upsert)
    assert upsert_bytes[:2] == b"\x1f\x8b"  # gzip magic header
    restored_upsert = deserialize_snapshot(upsert_bytes)
    assert isinstance(restored_upsert, StagedArticleUpsert)
    assert restored_upsert == upsert

    tombstone = _sample_delete()
    tombstone_bytes = serialize_snapshot(tombstone)
    assert tombstone_bytes[:2] == b"\x1f\x8b"
    restored_delete = deserialize_snapshot(tombstone_bytes)
    assert isinstance(restored_delete, StagedArticleDelete)
    assert restored_delete == tombstone


def test_deserialize_snapshot_rejects_corrupt_or_invalid_payload() -> None:
    with pytest.raises(gzip.BadGzipFile):
        deserialize_snapshot(b"not-gzip-bytes")

    invalid_contract = gzip.compress(b'{"op": "upsert", "article_id": "x"}')
    with pytest.raises(ValidationError):
        deserialize_snapshot(invalid_contract)


def test_read_staged_snapshot_and_put_staged_snapshot_unit() -> None:
    captured: dict[str, Any] = {}

    class FakeS3:
        def put_object(self, **kwargs: Any) -> dict[str, Any]:
            captured.update(kwargs)
            return {"ETag": '"etag-1"'}

        def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
            assert Bucket == captured["Bucket"]
            assert Key == captured["Key"]
            return {"Body": io.BytesIO(captured["Body"])}

    fake_s3 = FakeS3()
    snapshot = _sample_upsert(article_id="art-42", version=3)
    key = build_staging_key("live", snapshot.staged_at, "art-42", 3)

    put_staged_snapshot(fake_s3, bucket="nse-staging", staging_key=key, snapshot=snapshot)
    assert captured["Bucket"] == "nse-staging"
    assert captured["Key"] == key
    assert captured["ContentType"] == "application/json"
    assert captured["ContentEncoding"] == "gzip"
    assert captured["IfNoneMatch"] == "*"

    loaded = read_staged_snapshot(fake_s3, "nse-staging", key)
    assert loaded == snapshot


def test_put_staged_snapshot_rejects_key_mismatch() -> None:
    class NeverCalledS3:
        def put_object(self, **kwargs: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("put_object should not be called on mismatched key")

    snapshot = _sample_upsert(article_id="art-1", version=2)
    wrong_key = build_staging_key("live", snapshot.staged_at, "art-1", 1)
    with pytest.raises(ValueError, match="does not match snapshot"):
        put_staged_snapshot(
            NeverCalledS3(),
            bucket="nse-staging",
            staging_key=wrong_key,
            snapshot=snapshot,
        )


def test_stage_snapshot_rejects_already_open_transaction() -> None:
    class FakeInfo:
        transaction_status = psycopg.pq.TransactionStatus.INTRANS

    class FakeConn:
        info = FakeInfo()

        def transaction(self) -> Any:  # pragma: no cover - must not run
            raise AssertionError("transaction() must not be called when already INTRANS")

    class NeverCalledS3:
        def put_object(self, **kwargs: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("put_object must not be called when transaction is open")

        def head_object(self, **kwargs: Any) -> Any:  # pragma: no cover - must not run
            raise AssertionError("head_object must not be called when transaction is open")

    staged_at = datetime(2026, 11, 29, 18, 0, 0, tzinfo=UTC)
    fake_conn = cast(Any, FakeConn())

    with pytest.raises(RuntimeError, match="expected IDLE"):
        stage_snapshot(
            fake_conn,
            NeverCalledS3(),
            bucket="nse-staging",
            article_id="art-1",
            path="live",
            staged_at=staged_at,
            build_snapshot=lambda v: _sample_upsert(article_id="art-1", version=v),
        )

    with pytest.raises(RuntimeError, match="expected IDLE"):
        allocate_staging_intent(
            fake_conn,
            article_id="art-1",
            path="live",
            staged_at=staged_at,
        )

    with pytest.raises(RuntimeError, match="expected IDLE"):
        sweep_stale_intents(
            fake_conn,
            NeverCalledS3(),
            bucket="nse-staging",
            stale_after=DEFAULT_INTENT_STALE_AFTER,
        )


def test_staging_in_progress_error_attributes() -> None:
    inflight_key = "staging/v1/path=live/dt=2026-11-29/hour=18/art-1-1.json.gz"
    err = StagingInProgressError("art-1", inflight_key)
    assert err.code == "staging_in_progress"
    assert StagingInProgressError.code == "staging_in_progress"
    assert err.article_id == "art-1"
    assert err.inflight_staging_key == inflight_key


def test_sweeper_reraises_unexpected_s3_errors() -> None:
    class FakeCursor:
        def __enter__(self) -> FakeCursor:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def execute(self, query: str, params: Any = None) -> None:
            return None

        def fetchall(self) -> list[tuple[str, str]]:
            return [("staging/v1/path=live/dt=2026-11-29/hour=18/art-1-1.json.gz", "art-1")]

    class FakeTx:
        def __enter__(self) -> FakeTx:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    class FakeInfo:
        transaction_status = psycopg.pq.TransactionStatus.IDLE

    class FakeConn:
        info = FakeInfo()

        def transaction(self) -> FakeTx:
            return FakeTx()

        def cursor(self) -> FakeCursor:
            return FakeCursor()

    class FailingS3:
        def head_object(self, *, Bucket: str, Key: str) -> Any:
            raise ClientError(
                {
                    "Error": {"Code": "InternalError", "Message": "S3 500"},
                    "ResponseMetadata": {
                        "HTTPStatusCode": 500,
                        "HTTPHeaders": {},
                        "HostId": "host-1",
                        "RequestId": "req-1",
                        "RetryAttempts": 0,
                    },
                },
                "HeadObject",
            )

    with pytest.raises(ClientError):
        sweep_stale_intents(
            cast(Any, FakeConn()),
            FailingS3(),
            bucket="nse-staging",
            stale_after=timedelta(0),
        )
