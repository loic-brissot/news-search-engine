"""Local development stack bootstrap and health verification.

Provisions and verifies:
- Postgres 16 with pgvector and unaccent extensions + ctl, serve, ops schemas
- moto S3 buckets and S3 -> SQS staging event notifications
- moto SQS queues with paired DLQs (maxReceiveCount=5)
- Local filesystem PyIceberg SQL catalog with the silver namespace
"""

from __future__ import annotations

import contextlib
import json
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import boto3
import psycopg
from botocore.exceptions import ClientError

from nse.config import Settings, get_settings
from nse.db.migrate import apply_migrations
from nse.lake.catalog import check_catalog_health, ensure_namespace, load_iceberg_catalog

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient

REQUIRED_EXTENSIONS = ("vector", "unaccent")
REQUIRED_SCHEMAS = ("ctl", "serve", "ops")
STAGING_LIVE_PREFIX = "staging/v1/path=live/"
STAGING_BACKFILL_PREFIX = "staging/v1/path=backfill/"
DLQ_MAX_RECEIVE_COUNT = 5


@dataclass(frozen=True)
class LocalStackStatus:
    """Summary of bootstrapped local stack resources and health checks."""

    migrations_applied: list[str]
    extensions: list[str]
    schemas: list[str]
    buckets: list[str]
    queues: dict[str, str]
    iceberg_namespaces: list[tuple[str, ...]]


def _boto_client_kwargs(settings: Settings) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"region_name": settings.aws_region}
    if settings.aws_endpoint_url:
        kwargs["endpoint_url"] = settings.aws_endpoint_url
        kwargs["aws_access_key_id"] = settings.aws_access_key_id
        kwargs["aws_secret_access_key"] = settings.aws_secret_access_key
    return kwargs


def create_s3_client(settings: Settings | None = None) -> S3Client:
    """Create a boto3 S3 client targeting the configured endpoint."""
    cfg = settings or get_settings()
    return boto3.client("s3", **_boto_client_kwargs(cfg))


def create_sqs_client(settings: Settings | None = None) -> SQSClient:
    """Create a boto3 SQS client targeting the configured endpoint."""
    cfg = settings or get_settings()
    return boto3.client("sqs", **_boto_client_kwargs(cfg))


def verify_postgres(database_url: str) -> tuple[list[str], list[str], list[str]]:
    """Run migrations and verify required extensions and schemas exist."""
    with psycopg.connect(database_url) as conn:
        applied = apply_migrations(conn)

        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT extname
                FROM pg_extension
                WHERE extname = ANY(%s)
                ORDER BY extname;
                """,
                (list(REQUIRED_EXTENSIONS),),
            )
            extensions = [str(row[0]) for row in cur.fetchall()]

            cur.execute(
                """
                SELECT schema_name
                FROM information_schema.schemata
                WHERE schema_name = ANY(%s)
                ORDER BY schema_name;
                """,
                (list(REQUIRED_SCHEMAS),),
            )
            schemas = [str(row[0]) for row in cur.fetchall()]

    missing_ext = sorted(set(REQUIRED_EXTENSIONS) - set(extensions))
    if missing_ext:
        raise RuntimeError(f"Missing required Postgres extension(s): {', '.join(missing_ext)}")

    missing_schemas = sorted(set(REQUIRED_SCHEMAS) - set(schemas))
    if missing_schemas:
        raise RuntimeError(f"Missing required Postgres schema(s): {', '.join(missing_schemas)}")

    return applied, extensions, schemas


def ensure_buckets(s3: S3Client, settings: Settings) -> list[str]:
    """Create all configured S3 buckets if they do not exist."""
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", []) if "Name" in b}
    for bucket in settings.all_buckets:
        if bucket in existing:
            continue
        try:
            if settings.aws_region == "us-east-1":
                s3.create_bucket(Bucket=bucket)
            else:
                s3.create_bucket(
                    Bucket=bucket,
                    CreateBucketConfiguration={"LocationConstraint": settings.aws_region},  # type: ignore[typeddict-item]
                )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code not in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
                raise
    return list(settings.all_buckets)


def ensure_queues(sqs: SQSClient, settings: Settings) -> dict[str, str]:
    """Create all configured SQS queues and paired DLQs with redrive policy."""
    queue_urls: dict[str, str] = {}

    for queue_name in settings.all_queues:
        dlq_name = f"{queue_name}-dlq"
        dlq_resp = sqs.create_queue(QueueName=dlq_name)
        dlq_url = dlq_resp["QueueUrl"]
        dlq_attrs = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])
        dlq_arn = dlq_attrs["Attributes"]["QueueArn"]

        redrive_policy = json.dumps(
            {
                "deadLetterTargetArn": dlq_arn,
                "maxReceiveCount": str(DLQ_MAX_RECEIVE_COUNT),
            }
        )
        queue_resp = sqs.create_queue(
            QueueName=queue_name,
            Attributes={"RedrivePolicy": redrive_policy},
        )
        queue_urls[dlq_name] = dlq_url
        queue_urls[queue_name] = queue_resp["QueueUrl"]

    return queue_urls


def drain_s3_test_events(sqs: SQSClient, queue_url: str) -> None:
    """Remove any synthetic s3:TestEvent messages sent when configuring notifications."""
    while True:
        resp = sqs.receive_message(
            QueueUrl=queue_url,
            MaxNumberOfMessages=10,
            WaitTimeSeconds=0,
        )
        messages = resp.get("Messages", [])
        if not messages:
            break
        test_event_found = False
        for msg in messages:
            body_str = msg.get("Body", "")
            is_test_event = False
            try:
                body = json.loads(body_str)
                is_test_event = isinstance(body, dict) and body.get("Event") == "s3:TestEvent"
            except json.JSONDecodeError:
                is_test_event = False
            if is_test_event:
                sqs.delete_message(
                    QueueUrl=queue_url,
                    ReceiptHandle=msg["ReceiptHandle"],
                )
                test_event_found = True
            else:
                with contextlib.suppress(ClientError):
                    sqs.change_message_visibility(
                        QueueUrl=queue_url,
                        ReceiptHandle=msg["ReceiptHandle"],
                        VisibilityTimeout=0,
                    )
        if not test_event_found:
            break


def configure_staging_notifications(
    s3: S3Client,
    sqs: SQSClient,
    settings: Settings,
    queue_urls: dict[str, str] | None = None,
) -> None:
    """Configure S3 -> SQS ObjectCreated notifications for live and backfill staging prefixes."""
    urls = queue_urls or {
        settings.queue_index_live: sqs.get_queue_url(QueueName=settings.queue_index_live)[
            "QueueUrl"
        ],
        settings.queue_index_backfill: sqs.get_queue_url(QueueName=settings.queue_index_backfill)[
            "QueueUrl"
        ],
    }

    live_url = urls[settings.queue_index_live]
    backfill_url = urls[settings.queue_index_backfill]

    live_arn = sqs.get_queue_attributes(QueueUrl=live_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]
    backfill_arn = sqs.get_queue_attributes(QueueUrl=backfill_url, AttributeNames=["QueueArn"])[
        "Attributes"
    ]["QueueArn"]

    s3.put_bucket_notification_configuration(
        Bucket=settings.staging_bucket,
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "Id": "staging-live-to-index-live",
                    "QueueArn": live_arn,
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {
                        "Key": {
                            "FilterRules": [
                                {"Name": "prefix", "Value": STAGING_LIVE_PREFIX},
                            ]
                        }
                    },
                },
                {
                    "Id": "staging-backfill-to-index-backfill",
                    "QueueArn": backfill_arn,
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {
                        "Key": {
                            "FilterRules": [
                                {"Name": "prefix", "Value": STAGING_BACKFILL_PREFIX},
                            ]
                        }
                    },
                },
            ]
        },
    )

    drain_s3_test_events(sqs, live_url)
    drain_s3_test_events(sqs, backfill_url)


def bootstrap_local_stack(settings: Settings | None = None) -> LocalStackStatus:
    """Bootstrap and health-check Postgres, moto (S3 + SQS), and local Iceberg catalog."""
    cfg = settings or get_settings()

    applied, extensions, schemas = verify_postgres(cfg.database_url)

    s3 = create_s3_client(cfg)
    sqs = create_sqs_client(cfg)
    buckets = ensure_buckets(s3, cfg)
    queues = ensure_queues(sqs, cfg)
    configure_staging_notifications(s3, sqs, cfg, queue_urls=queues)

    catalog = load_iceberg_catalog(cfg)
    ensure_namespace(catalog, cfg.iceberg_namespace)
    namespaces = check_catalog_health(catalog)
    if (cfg.iceberg_namespace,) not in namespaces:
        raise RuntimeError(
            f"Iceberg catalog missing expected namespace {cfg.iceberg_namespace!r}: {namespaces}"
        )

    return LocalStackStatus(
        migrations_applied=applied,
        extensions=extensions,
        schemas=schemas,
        buckets=buckets,
        queues=queues,
        iceberg_namespaces=namespaces,
    )


def main() -> int:
    """CLI entrypoint for bootstrapping and verifying the local stack."""
    settings = get_settings()
    status = bootstrap_local_stack(settings)
    print(
        f"[OK] Postgres healthy: extensions={status.extensions}, schemas={status.schemas}, "
        f"new_migrations={status.migrations_applied}"
    )
    print(
        f"[OK] moto S3 healthy ({settings.aws_endpoint_url}): "
        f"buckets={status.buckets}, staging notifications configured"
    )
    print(
        f"[OK] moto SQS healthy ({settings.aws_endpoint_url}): "
        f"queues={sorted(status.queues.keys())}"
    )
    print(
        f"[OK] Iceberg catalog healthy ({settings.resolved_iceberg_sql_uri}): "
        f"warehouse={settings.resolved_iceberg_warehouse}, "
        f"namespaces={[ns[0] for ns in status.iceberg_namespaces]}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
