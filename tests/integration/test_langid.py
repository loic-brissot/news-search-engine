"""Integration tests for language identification, disagreement counters, and filtering (TASK-26)."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

import psycopg
import pytest

from nse.config import Settings
from nse.contracts import EMBEDDING_DIM, FilteredReason, ProcessMessage
from nse.langid import FastTextLangDetector
from nse.seeds import SeedConfig, load_seed_config
from nse.workers.processor import Phase1Processor, process_sqs_once

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_sqs import SQSClient


class _DeterministicEmbedder:
    @property
    def embedding_model(self) -> str:
        return "multilingual-e5-small@test"

    @property
    def dimensions(self) -> int:
        return EMBEDDING_DIM

    def embed_query(self, text: str) -> list[float]:
        return [0.01] * EMBEDDING_DIM

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        return [[0.01] * EMBEDDING_DIM for _ in texts]

    def embed_passage(self, text: str) -> list[float]:
        return [0.02] * EMBEDDING_DIM

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        return [[0.02] * EMBEDDING_DIM for _ in texts]


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


@pytest.fixture(scope="module")
def lid_detector(local_settings: Settings) -> FastTextLangDetector:
    return FastTextLangDetector(local_settings.lid_model_path)


def test_quality_counts_disagreement_and_unsupported_language_in_postgres(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    sqs_client: SQSClient,
    local_settings: Settings,
    seed_config: SeedConfig,
    lid_detector: FastTextLangDetector,
) -> None:
    """AC #4 & #5: Postgres persists lang_disagreement and unsupported_language counters."""
    process_queue_url = sqs_client.get_queue_url(QueueName=local_settings.queue_process)["QueueUrl"]
    now = datetime(2026, 11, 30, 10, 30, 0, tzinfo=UTC)
    expected_day = date(2026, 11, 30)

    # 1. Disagreement: BBC declares feed_lang="en", but title+summary is clearly French.
    disagreement_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/french-disagreement-test",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-30/1.gz",
        feed_url="https://feeds.bbci.co.uk/news/world/rss.xml",
        title="Le gouvernement français présente son plan énergétique pour les réseaux électriques",
        summary="Les ministres annoncent des investissements massifs dans les infrastructures.",
        published_at=now,
        feed_lang="en",
        discovered_at=now,
    )

    # 2. Unsupported language: Spanish article detected with high confidence -> filtered & counted.
    spanish_msg = ProcessMessage(
        kind="feed_item",
        source_id="bbc-news",
        raw_url="https://www.bbc.co.uk/news/articles/spanish-filtered-test",
        bronze_pointer="s3://nse-bronze/bronze/v1/kind=feed/host=feeds.bbci.co.uk/dt=2026-11-30/2.gz",
        feed_url="https://feeds.bbci.co.uk/news/world/rss.xml",
        title="El presidente anunció nuevas medidas económicas para impulsar la energía solar",
        summary="El ministerio confirmó inversiones importantes en la red eléctrica nacional.",
        published_at=now,
        feed_lang="es",
        discovered_at=now,
    )

    sqs_client.send_message(
        QueueUrl=process_queue_url,
        MessageBody=disagreement_msg.model_dump_json(),
    )
    sqs_client.send_message(
        QueueUrl=process_queue_url,
        MessageBody=spanish_msg.model_dump_json(),
    )

    processor = Phase1Processor(
        seed_config=seed_config,
        embedder=_DeterministicEmbedder(),
        staging_bucket=local_settings.staging_bucket,
        lang_detector=lid_detector,
    )
    batch = process_sqs_once(
        pg_conn,
        s3_client,
        sqs_client,
        processor=processor,
        queue_url=process_queue_url,
        max_messages=10,
        wait_time_seconds=0,
        now=now,
    )

    assert batch.received == 2
    assert batch.staged == 1
    assert batch.filtered == 1
    assert batch.invalid == 0
    assert batch.deferred == 0
    assert batch.failed == 0

    staged_result = batch.results[0]
    filtered_result = batch.results[1]
    assert staged_result.status == "staged"
    assert staged_result.snapshot is not None
    assert staged_result.snapshot.lang == "fr"
    assert staged_result.snapshot.lang_source == "detected"
    assert staged_result.snapshot.lang_confidence >= 0.80

    assert filtered_result.status == "filtered"
    assert filtered_result.reason == FilteredReason.UNSUPPORTED_LANGUAGE

    # Filtered SQS message was deleted (not retried).
    leftover = sqs_client.receive_message(
        QueueUrl=process_queue_url,
        MaxNumberOfMessages=10,
        WaitTimeSeconds=0,
    )
    assert leftover.get("Messages", []) == []

    # Verify Postgres ops.quality_counts and ops.reason_counts rows.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT lang, lang_disagreement, unsupported_language
            FROM ops.quality_counts
            WHERE day = %s AND source_id = %s
            ORDER BY lang;
            """,
            (expected_day, "bbc-news"),
        )
        quality_rows = cur.fetchall()

        cur.execute(
            """
            SELECT outcome_kind, reason_code, total_count
            FROM ops.reason_counts
            WHERE day = %s AND source_id = %s;
            """,
            (expected_day, "bbc-news"),
        )
        reason_rows = cur.fetchall()

        # Filtered Spanish item was NOT inserted into ctl.article_registry.
        cur.execute("SELECT COUNT(*) FROM ctl.article_registry;")
        registry_count = cur.fetchone()

    assert quality_rows == [
        ("es", 0, 1),
        ("fr", 1, 0),
    ]
    assert reason_rows == [("filtered", "unsupported_language", 1)]
    assert registry_count == (1,)
