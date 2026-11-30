"""SQS DLQ redrive helper (`nse-admin dlq redrive`, D8, §6)."""

from __future__ import annotations

import contextlib
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from nse.config import Settings, get_settings
from nse.local_stack import create_sqs_client

type DlqTargetQueue = Literal["process", "article-fetch", "index-live", "index-backfill"]

DLQ_QUEUE_CHOICES: tuple[str, ...] = (
    "process",
    "article-fetch",
    "index-live",
    "index-backfill",
)


class SQSRedriveClient(Protocol):
    """Minimal SQS client interface required for DLQ redrive."""

    def get_queue_url(self, *, QueueName: str) -> Any: ...

    def get_queue_attributes(self, *, QueueUrl: str, AttributeNames: Sequence[Any]) -> Any: ...

    def receive_message(
        self,
        *,
        QueueUrl: str,
        MaxNumberOfMessages: int,
        WaitTimeSeconds: int,
        VisibilityTimeout: int = ...,
    ) -> Any: ...

    def send_message(self, *, QueueUrl: str, MessageBody: str) -> Any: ...

    def delete_message(self, *, QueueUrl: str, ReceiptHandle: str) -> Any: ...

    def change_message_visibility(
        self,
        *,
        QueueUrl: str,
        ReceiptHandle: str,
        VisibilityTimeout: int,
    ) -> Any: ...


@dataclass(frozen=True, slots=True)
class DlqRedriveResult:
    """Summary returned by `redrive_dlq`."""

    source_queue: str
    dlq_queue: str
    dry_run: bool
    inspected: int
    redriven: int
    would_redrive: int
    remaining_approximate: int
    message_ids: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_queue": self.source_queue,
            "dlq_queue": self.dlq_queue,
            "dry_run": self.dry_run,
            "inspected": self.inspected,
            "redriven": self.redriven,
            "would_redrive": self.would_redrive,
            "remaining_approximate": self.remaining_approximate,
            "message_ids": list(self.message_ids),
        }


def resolve_dlq_pair(settings: Settings, queue: str) -> tuple[str, str]:
    """Resolve `(source_queue_name, dlq_queue_name)` from a logical or configured queue name."""
    cleaned = queue.strip()
    mapping = {
        "process": settings.queue_process,
        settings.queue_process: settings.queue_process,
        "article-fetch": settings.queue_article_fetch,
        settings.queue_article_fetch: settings.queue_article_fetch,
        "index-live": settings.queue_index_live,
        settings.queue_index_live: settings.queue_index_live,
        "index-backfill": settings.queue_index_backfill,
        settings.queue_index_backfill: settings.queue_index_backfill,
    }
    if cleaned not in mapping:
        raise ValueError(
            f"Unsupported --queue {queue!r}; expected one of {', '.join(DLQ_QUEUE_CHOICES)}"
        )
    source_name = mapping[cleaned]
    return source_name, f"{source_name}-dlq"


def _read_approximate_visible(sqs_client: SQSRedriveClient, queue_url: str) -> int:
    attrs = sqs_client.get_queue_attributes(
        QueueUrl=queue_url,
        AttributeNames=["ApproximateNumberOfMessages"],
    ).get("Attributes", {})
    return int(attrs.get("ApproximateNumberOfMessages", 0))


def redrive_dlq(
    sqs_client: SQSRedriveClient,
    *,
    queue: str,
    settings: Settings | None = None,
    max_messages: int | None = None,
    dry_run: bool = False,
) -> DlqRedriveResult:
    """Move messages from `<queue>-dlq` back to `<queue>` (or inspect in `--dry-run`)."""
    if max_messages is not None and max_messages < 1:
        raise ValueError(f"--max-messages must be >= 1, got {max_messages!r}")

    cfg = settings or get_settings()
    source_name, dlq_name = resolve_dlq_pair(cfg, queue)
    source_url = str(sqs_client.get_queue_url(QueueName=source_name)["QueueUrl"])
    dlq_url = str(sqs_client.get_queue_url(QueueName=dlq_name)["QueueUrl"])

    inspected = 0
    redriven = 0
    would_redrive = 0
    message_ids: list[str] = []
    dry_run_handles: list[str] = []

    try:
        while True:
            if max_messages is not None and inspected >= max_messages:
                break
            batch_limit = 10 if max_messages is None else min(10, max_messages - inspected)
            receive_kwargs: dict[str, Any] = {
                "QueueUrl": dlq_url,
                "MaxNumberOfMessages": batch_limit,
                "WaitTimeSeconds": 0,
            }
            if dry_run:
                receive_kwargs["VisibilityTimeout"] = 30
            resp = sqs_client.receive_message(**receive_kwargs)
            messages = list(resp.get("Messages", []))
            if not messages:
                break

            for msg in messages:
                msg_id = str(msg.get("MessageId", ""))
                receipt_handle = str(msg["ReceiptHandle"])
                body = str(msg.get("Body", ""))
                inspected += 1
                would_redrive += 1
                if msg_id:
                    message_ids.append(msg_id)

                if dry_run:
                    dry_run_handles.append(receipt_handle)
                else:
                    sqs_client.send_message(QueueUrl=source_url, MessageBody=body)
                    sqs_client.delete_message(QueueUrl=dlq_url, ReceiptHandle=receipt_handle)
                    redriven += 1
    finally:
        for handle in dry_run_handles:
            with contextlib.suppress(Exception):
                sqs_client.change_message_visibility(
                    QueueUrl=dlq_url,
                    ReceiptHandle=handle,
                    VisibilityTimeout=0,
                )

    remaining_approximate = _read_approximate_visible(sqs_client, dlq_url)
    return DlqRedriveResult(
        source_queue=source_name,
        dlq_queue=dlq_name,
        dry_run=dry_run,
        inspected=inspected,
        redriven=redriven,
        would_redrive=would_redrive,
        remaining_approximate=remaining_approximate,
        message_ids=tuple(message_ids),
    )


def run_dlq_redrive(
    *,
    queue: str,
    max_messages: int | None = None,
    dry_run: bool = False,
) -> DlqRedriveResult:
    """Connect to SQS using runtime settings and redrive the target DLQ."""
    cfg = get_settings()
    sqs_client = create_sqs_client(cfg)
    return redrive_dlq(
        sqs_client,
        queue=queue,
        settings=cfg,
        max_messages=max_messages,
        dry_run=dry_run,
    )


__all__ = [
    "DLQ_QUEUE_CHOICES",
    "DlqRedriveResult",
    "DlqTargetQueue",
    "SQSRedriveClient",
    "redrive_dlq",
    "resolve_dlq_pair",
    "run_dlq_redrive",
]
