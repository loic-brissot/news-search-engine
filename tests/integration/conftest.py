"""Integration test fixtures for Postgres, moto (S3 + SQS), and local Iceberg catalog.

All fixtures reset state cleanly between tests so tests never leak side effects.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path
from typing import TYPE_CHECKING, Any

import psycopg
import pytest
from botocore.exceptions import ClientError
from psycopg import sql
from pyiceberg.catalog import Catalog

from nse.config import Settings, get_settings
from nse.lake.catalog import ensure_namespace, load_iceberg_catalog
from nse.local_stack import (
    REQUIRED_SCHEMAS,
    bootstrap_local_stack,
    configure_staging_notifications,
    create_s3_client,
    create_sqs_client,
    ensure_buckets,
    ensure_queues,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.type_defs import ObjectIdentifierTypeDef
    from mypy_boto3_sqs import SQSClient
    from mypy_boto3_sqs.type_defs import DeleteMessageBatchRequestEntryTypeDef


def _list_user_tables(
    conn: psycopg.Connection[Any],
    *,
    include_partitions: bool = True,
) -> set[tuple[str, str]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT n.nspname, c.relname
            FROM pg_class AS c
            JOIN pg_namespace AS n ON n.oid = c.relnamespace
            WHERE c.relkind IN ('r', 'p')
              AND n.nspname = ANY(%s)
              AND (%s OR NOT c.relispartition);
            """,
            (list(REQUIRED_SCHEMAS), include_partitions),
        )
        return {(str(row[0]), str(row[1])) for row in cur.fetchall()}


def _reset_postgres(
    database_url: str,
    baseline_tables: set[tuple[str, str]],
) -> None:
    """Drop ad-hoc tables/partitions and truncate migration-managed tables."""
    with psycopg.connect(database_url, autocommit=True) as conn:
        current_tables = _list_user_tables(conn, include_partitions=True)
        extra_tables = current_tables - baseline_tables
        with conn.cursor() as cur:
            for schema_name, table_name in sorted(extra_tables):
                cur.execute(
                    sql.SQL("DROP TABLE IF EXISTS {}.{} CASCADE;").format(
                        sql.Identifier(schema_name),
                        sql.Identifier(table_name),
                    )
                )

            tables_to_truncate = sorted(
                (schema_name, table_name)
                for schema_name, table_name in baseline_tables
                if (schema_name, table_name) != ("ctl", "schema_migrations")
            )
            if tables_to_truncate:
                identifiers = sql.SQL(", ").join(
                    sql.SQL("{}.{}").format(sql.Identifier(s), sql.Identifier(t))
                    for s, t in tables_to_truncate
                )
                cur.execute(
                    sql.SQL("TRUNCATE TABLE {} RESTART IDENTITY CASCADE;").format(identifiers)
                )


def _empty_bucket(s3: S3Client, bucket: str) -> None:
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        contents = page.get("Contents", [])
        if not contents:
            continue
        objects: list[ObjectIdentifierTypeDef] = [
            {"Key": obj["Key"]} for obj in contents if "Key" in obj
        ]
        if objects:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})


def _drain_queue(sqs: SQSClient, queue_url: str) -> None:
    with contextlib.suppress(ClientError):
        sqs.purge_queue(QueueUrl=queue_url)
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
            VisibilityTimeout=0,
        )
        messages = resp.get("Messages", [])
        if not messages:
            break
        entries: list[DeleteMessageBatchRequestEntryTypeDef] = [
            {"Id": str(idx), "ReceiptHandle": msg["ReceiptHandle"]}
            for idx, msg in enumerate(messages)
        ]
        sqs.delete_message_batch(QueueUrl=queue_url, Entries=entries)


@pytest.fixture(scope="session")
def local_settings() -> Settings:
    """Return Settings for the local stack and bootstrap required resources once per session."""
    settings = get_settings()
    bootstrap_local_stack(settings)
    return settings


@pytest.fixture(scope="session")
def _baseline_pg_tables(local_settings: Settings) -> set[tuple[str, str]]:
    with psycopg.connect(local_settings.database_url) as conn:
        return _list_user_tables(conn, include_partitions=False)


@pytest.fixture
def db_url(
    local_settings: Settings,
    _baseline_pg_tables: set[tuple[str, str]],
) -> Iterator[str]:
    """Provide the Postgres database URL with clean state before and after each test."""
    _reset_postgres(local_settings.database_url, _baseline_pg_tables)
    yield local_settings.database_url
    _reset_postgres(local_settings.database_url, _baseline_pg_tables)


@pytest.fixture
def pg_conn(db_url: str) -> Iterator[psycopg.Connection[Any]]:
    """Provide a Postgres connection with migrations applied and state reset between tests."""
    with psycopg.connect(db_url) as conn:
        yield conn


@pytest.fixture
def s3_client(local_settings: Settings) -> Iterator[S3Client]:
    """Provide a moto S3 client with all buckets emptied and notifications wired between tests."""
    s3 = create_s3_client(local_settings)
    sqs = create_sqs_client(local_settings)

    ensure_buckets(s3, local_settings)
    queues = ensure_queues(sqs, local_settings)
    for bucket in local_settings.all_buckets:
        _empty_bucket(s3, bucket)
    for queue_url in queues.values():
        _drain_queue(sqs, queue_url)
    configure_staging_notifications(s3, sqs, local_settings, queue_urls=queues)

    yield s3

    for bucket in local_settings.all_buckets:
        _empty_bucket(s3, bucket)
    for queue_url in queues.values():
        _drain_queue(sqs, queue_url)


@pytest.fixture
def sqs_client(local_settings: Settings) -> Iterator[SQSClient]:
    """Provide a moto SQS client with all queues and DLQs drained before and after each test."""
    sqs = create_sqs_client(local_settings)
    queues = ensure_queues(sqs, local_settings)
    for queue_url in queues.values():
        _drain_queue(sqs, queue_url)

    yield sqs

    for queue_url in queues.values():
        _drain_queue(sqs, queue_url)


@pytest.fixture
def iceberg_catalog(local_settings: Settings, tmp_path: Path) -> Catalog:
    """Provide a clean, isolated filesystem Iceberg SQL catalog for each test."""
    catalog_dir = tmp_path / "iceberg"
    isolated_settings = local_settings.model_copy(
        update={
            "iceberg_catalog_type": "sql",
            "iceberg_sql_uri": f"sqlite:///{catalog_dir / 'catalog.db'}",
            "iceberg_warehouse": str(catalog_dir / "warehouse"),
        }
    )
    catalog = load_iceberg_catalog(isolated_settings)
    ensure_namespace(catalog, isolated_settings.iceberg_namespace)
    return catalog
