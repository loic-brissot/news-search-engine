"""Integration tests verifying the local stack (Postgres, moto S3/SQS, Iceberg catalog)."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote_plus

import psycopg
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType

from nse.config import Settings
from nse.db.migrate import DEFAULT_MIGRATIONS_DIR, apply_migrations
from nse.lake.catalog import check_catalog_health, load_iceberg_catalog
from nse.local_stack import STAGING_BACKFILL_PREFIX, STAGING_LIVE_PREFIX

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


def _receive_s3_events(
    sqs: SQSClient,
    queue_url: str,
    *,
    timeout_s: float = 3.0,
) -> list[dict[str, Any]]:
    """Poll SQS briefly and return parsed S3 event notification records."""
    deadline = time.monotonic() + timeout_s
    events: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        messages = resp.get("Messages", [])
        if messages:
            for msg in messages:
                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
                payload = json.loads(msg["Body"])
                if payload.get("Event") == "s3:TestEvent":
                    continue
                events.extend(payload.get("Records", []))
            if events:
                return events
        time.sleep(0.1)
    return events


def test_postgres_extensions_and_schemas(pg_conn: psycopg.Connection[Any]) -> None:
    with pg_conn.cursor() as cur:
        cur.execute("SHOW server_version_num;")
        row = cur.fetchone()
        assert row is not None
        version_num = int(row[0])
        assert 160000 <= version_num < 170000

        cur.execute(
            """
            SELECT extname
            FROM pg_extension
            WHERE extname IN ('vector', 'unaccent')
            ORDER BY extname;
            """
        )
        assert [r[0] for r in cur.fetchall()] == ["unaccent", "vector"]

        cur.execute(
            """
            SELECT schema_name
            FROM information_schema.schemata
            WHERE schema_name IN ('ctl', 'serve', 'ops')
            ORDER BY schema_name;
            """
        )
        assert [r[0] for r in cur.fetchall()] == ["ctl", "ops", "serve"]

        # Verify both extensions work operationally.
        cur.execute("SELECT '[1,2,3]'::vector;")
        vec_row = cur.fetchone()
        assert vec_row is not None
        assert str(vec_row[0]) == "[1,2,3]"

        cur.execute("SELECT unaccent('Éléphant café');")
        unaccent_row = cur.fetchone()
        assert unaccent_row is not None
        assert unaccent_row[0] == "Elephant cafe"


def test_migrations_are_idempotent(
    pg_conn: psycopg.Connection[Any],
    tmp_path: Path,
) -> None:
    # Applying default migrations on an already-migrated database is a no-op.
    assert apply_migrations(pg_conn) == []
    assert apply_migrations(pg_conn) == []

    # Copy existing migrations and add a synthetic migration to test first-run + replay no-op.
    for existing in DEFAULT_MIGRATIONS_DIR.glob("*.sql"):
        (tmp_path / existing.name).write_text(
            existing.read_text(encoding="utf-8"),
            encoding="utf-8",
        )
    (tmp_path / "0099_test_idempotency.sql").write_text(
        "CREATE TABLE IF NOT EXISTS ops.test_idempotency_probe (id INT PRIMARY KEY);",
        encoding="utf-8",
    )

    try:
        first_run = apply_migrations(pg_conn, migrations_dir=tmp_path)
        second_run = apply_migrations(pg_conn, migrations_dir=tmp_path)
        assert first_run == ["0099_test_idempotency.sql"]
        assert second_run == []
    finally:
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS ops.test_idempotency_probe;")
            cur.execute("DELETE FROM ctl.schema_migrations WHERE version = '0099';")


def test_s3_staging_live_event_delivers_to_index_live_queue(
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    backfill_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_backfill)[
        "QueueUrl"
    ]

    key = f"{STAGING_LIVE_PREFIX}dt=2026-11-30/hour=00/article123-1.json.gz"
    s3_client.put_object(Bucket=local_settings.staging_bucket, Key=key, Body=b'{"ok":true}')

    live_events = _receive_s3_events(sqs_client, live_url)
    assert len(live_events) == 1
    record = live_events[0]
    assert record["eventName"].startswith("ObjectCreated:")
    assert record["s3"]["bucket"]["name"] == local_settings.staging_bucket
    assert unquote_plus(record["s3"]["object"]["key"]) == key

    # Confirm no cross-delivery to the backfill queue.
    backfill_events = _receive_s3_events(sqs_client, backfill_url, timeout_s=0.3)
    assert backfill_events == []


def test_s3_staging_backfill_event_delivers_to_index_backfill_queue(
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
) -> None:
    live_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_live)["QueueUrl"]
    backfill_url = sqs_client.get_queue_url(QueueName=local_settings.queue_index_backfill)[
        "QueueUrl"
    ]

    key = f"{STAGING_BACKFILL_PREFIX}dt=2026-11-30/hour=00/article456-1.json.gz"
    s3_client.put_object(Bucket=local_settings.staging_bucket, Key=key, Body=b'{"ok":true}')

    backfill_events = _receive_s3_events(sqs_client, backfill_url)
    assert len(backfill_events) == 1
    record = backfill_events[0]
    assert record["eventName"].startswith("ObjectCreated:")
    assert record["s3"]["bucket"]["name"] == local_settings.staging_bucket
    assert unquote_plus(record["s3"]["object"]["key"]) == key

    # Confirm no cross-delivery to the live queue.
    live_events = _receive_s3_events(sqs_client, live_url, timeout_s=0.3)
    assert live_events == []


def test_iceberg_catalog_healthy_and_supports_tables(
    local_settings: Settings,
    iceberg_catalog: Catalog,
) -> None:
    # Verify the local-stack catalog bootstrapped by `make up` is healthy.
    shared_catalog = load_iceberg_catalog(local_settings)
    assert (local_settings.iceberg_namespace,) in check_catalog_health(shared_catalog)

    # Verify the isolated per-test catalog can create, append, and scan a table.
    schema = Schema(
        NestedField(field_id=1, name="article_id", field_type=StringType(), required=True),
        NestedField(field_id=2, name="title", field_type=StringType(), required=False),
    )
    table = iceberg_catalog.create_table(
        f"{local_settings.iceberg_namespace}.smoke_articles",
        schema=schema,
    )

    arrow_schema = pa.schema(
        [
            pa.field("article_id", pa.string(), nullable=False),
            pa.field("title", pa.string(), nullable=True),
        ]
    )
    batch = pa.Table.from_pydict(
        {"article_id": ["art-1"], "title": ["Local Iceberg works"]},
        schema=arrow_schema,
    )
    table.append(batch)

    result = table.scan().to_arrow().to_pydict()
    assert result == {"article_id": ["art-1"], "title": ["Local Iceberg works"]}


def test_fixture_state_reset_write_phase(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    """Create state in all four local services; the next test verifies full isolation."""
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("CREATE TABLE ops.fixture_reset_leak_check (id INT);")
        cur.execute("INSERT INTO ops.fixture_reset_leak_check VALUES (42);")

    s3_client.put_object(
        Bucket=local_settings.bronze_bucket,
        Key="bronze/v1/leak-check.gz",
        Body=b"leak",
    )

    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    sqs_client.send_message(QueueUrl=process_url, MessageBody='{"leak": true}')

    schema = Schema(
        NestedField(field_id=1, name="id", field_type=StringType(), required=True),
    )
    iceberg_catalog.create_table(
        f"{local_settings.iceberg_namespace}.fixture_reset_leak_check",
        schema=schema,
    )


def test_fixture_state_reset_verify_clean(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    iceberg_catalog: Catalog,
    local_settings: Settings,
) -> None:
    """Verify state created by the previous test was completely reset by fixtures."""
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT count(*)
            FROM information_schema.tables
            WHERE table_schema = 'ops' AND table_name = 'fixture_reset_leak_check';
            """
        )
        row = cur.fetchone()
        assert row is not None
        assert row[0] == 0

    objects = s3_client.list_objects_v2(Bucket=local_settings.bronze_bucket).get("Contents", [])
    assert objects == []

    process_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    msgs = sqs_client.receive_message(
        QueueUrl=process_url, MaxNumberOfMessages=10, WaitTimeSeconds=0
    ).get("Messages", [])
    assert msgs == []

    tables = iceberg_catalog.list_tables(local_settings.iceberg_namespace)
    assert (local_settings.iceberg_namespace, "fixture_reset_leak_check") not in tables
