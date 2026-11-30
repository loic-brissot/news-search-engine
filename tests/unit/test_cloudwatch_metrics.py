"""Unit tests for low-cardinality CloudWatch custom metrics publisher and wiring."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import pytest_socket
from botocore.exceptions import ClientError
from fastapi import HTTPException
from fastapi.testclient import TestClient

from nse.api.app import create_app
from nse.config import Settings
from nse.lake.committer import collect_and_record_lake_metrics
from nse.metrics import (
    CLOUDWATCH_NAMESPACE,
    MAX_CUSTOM_METRICS,
    REGISTERED_METRICS,
    CloudWatchMetricsPublisher,
)
from nse.seeds import load_seed_config
from nse.workers.indexer import ArticleIndexer, IndexResult, index_sqs_once


@pytest.fixture
def _allow_unix_self_pipe(pytestconfig: pytest.Config) -> Iterator[None]:
    """Allow AF_UNIX socketpair for asyncio's event loop while keeping IP sockets blocked."""
    if pytestconfig.getoption("--disable-socket"):
        pytest_socket.enable_socket()
        pytest_socket.disable_socket(allow_unix_socket=True)
    yield
    if pytestconfig.getoption("--disable-socket"):
        pytest_socket.disable_socket(allow_unix_socket=False)


def test_registered_metrics_invariant_and_names() -> None:
    assert MAX_CUSTOM_METRICS == 10
    assert len(REGISTERED_METRICS) == 8
    assert len(REGISTERED_METRICS) <= MAX_CUSTOM_METRICS
    assert set(REGISTERED_METRICS.keys()) == {
        "articles_indexed",
        "lake_watermark_lag_hours",
        "lake_gap",
        "recon_divergence",
        "api_requests",
        "api_5xx_errors",
        "pipeline_lag_p95_seconds",
        "feeds_stale_ratio",
    }
    assert CLOUDWATCH_NAMESPACE == "NewsSearchEngine"


def test_cardinality_and_registry_guardrails() -> None:
    pub = CloudWatchMetricsPublisher(enabled=False)

    # Unregistered metric rejected
    with pytest.raises(ValueError, match="Unregistered CloudWatch metric"):
        pub.increment("custom_unregistered_metric")

    # High-cardinality dimensions rejected
    for bad_dim in ("source_id", "host", "article_id", "url", "query"):
        with pytest.raises(ValueError, match="high-cardinality dimension"):
            pub.increment("articles_indexed", dimensions={"ingest_path": "live", bad_dim: "x"})
        with pytest.raises(ValueError, match="high-cardinality dimension"):
            pub.set_gauge("lake_gap", 0, dimensions={bad_dim: "x"})

    # Invalid ingest_path value or missing dimension rejected
    with pytest.raises(ValueError, match="Invalid value"):
        pub.increment("articles_indexed", dimensions={"ingest_path": "adhoc"})
    with pytest.raises(ValueError, match="Missing required dimension"):
        pub.increment("articles_indexed")

    # Wrong metric kind rejected
    with pytest.raises(ValueError, match="is a gauge"):
        pub.increment("lake_gap")
    with pytest.raises(ValueError, match="is a counter"):
        pub.set_gauge("api_requests", 5)

    # Non-finite or boolean values rejected
    with pytest.raises(ValueError, match="numeric"):
        pub.set_gauge("lake_gap", True)
    with pytest.raises(ValueError, match="finite"):
        pub.set_gauge("lake_watermark_lag_hours", float("nan"))


def test_settings_metrics_enabled_defaults(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("NSE_METRICS_ENABLED", raising=False)
    monkeypatch.delenv("NSE_AWS_ENDPOINT_URL", raising=False)

    # Local dev (moto endpoint) -> disabled by default
    monkeypatch.setenv("NSE_ICEBERG_CATALOG_TYPE", "sql")
    local_cfg = Settings()
    assert local_cfg.aws_endpoint_url is not None
    assert local_cfg.metrics_enabled is False

    # Real AWS (glue, no endpoint_url) -> enabled by default
    monkeypatch.setenv("NSE_ICEBERG_CATALOG_TYPE", "glue")
    aws_cfg = Settings()
    assert aws_cfg.aws_endpoint_url is None
    assert aws_cfg.metrics_enabled is True

    # Explicit override respected
    monkeypatch.setenv("NSE_METRICS_ENABLED", "false")
    override_cfg = Settings()
    assert override_cfg.metrics_enabled is False


def test_publisher_batching_thread_safety_and_periodic_flush() -> None:
    client = MagicMock()
    fixed_now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    pub = CloudWatchMetricsPublisher(
        client=client,
        enabled=True,
        publish_interval_seconds=1,
        now_fn=lambda: fixed_now,
    )

    def worker() -> None:
        for _ in range(50):
            pub.increment("api_requests")
            pub.increment("articles_indexed", 2, dimensions={"ingest_path": "live"})

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    pub.set_gauge("lake_watermark_lag_hours", 1.25)
    pub.set_gauge("lake_gap", 0.0)
    flushed = pub.flush()
    assert flushed == 4
    client.put_metric_data.assert_called_once()
    call_kwargs = client.put_metric_data.call_args.kwargs
    assert call_kwargs["Namespace"] == "NewsSearchEngine"

    by_name = {d["MetricName"]: d for d in call_kwargs["MetricData"]}
    assert by_name["api_requests"]["Value"] == 200.0
    assert by_name["api_requests"]["Unit"] == "Count"
    assert by_name["articles_indexed"]["Value"] == 400.0
    assert by_name["articles_indexed"]["Dimensions"] == [{"Name": "ingest_path", "Value": "live"}]
    assert by_name["lake_watermark_lag_hours"]["Value"] == 1.25
    assert by_name["lake_gap"]["Value"] == 0.0

    # Periodic background thread flushes on stop()
    client.reset_mock()
    with pub:
        pub.increment("api_5xx_errors", 3)
        time.sleep(0.05)
    client.put_metric_data.assert_called_once()


def test_publisher_handles_aws_errors_gracefully_and_disabled_noop(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Disabled publisher drains without calling client
    disabled_client = MagicMock()
    disabled_pub = CloudWatchMetricsPublisher(client=disabled_client, enabled=False)
    disabled_pub.increment("api_requests", 5)
    assert disabled_pub.flush() == 0
    disabled_client.put_metric_data.assert_not_called()

    # ClientError is caught and logged as warning
    failing_client = MagicMock()
    failing_client.put_metric_data.side_effect = ClientError(
        {"Error": {"Code": "Throttling", "Message": "Rate exceeded"}},
        "PutMetricData",
    )
    failing_pub = CloudWatchMetricsPublisher(client=failing_client, enabled=True)
    failing_pub.set_gauge("recon_divergence", 1.0)
    with caplog.at_level(logging.WARNING):
        published = failing_pub.flush()
    assert published == 0
    assert any("Failed to publish" in r.message for r in caplog.records)


@pytest.mark.usefixtures("_allow_unix_self_pipe")
def test_api_middleware_counts_requests_and_5xx_without_logging_queries(
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    cfg = Settings(
        database_url="postgresql://nse:nse@localhost:5432/nse",
        iceberg_sql_uri=f"sqlite:///{tmp_path / 'cat.db'}",
        iceberg_warehouse=str(tmp_path / "wh"),
        metrics_enabled=True,
    )
    cw_client = MagicMock()
    pub = CloudWatchMetricsPublisher(client=cw_client, enabled=True, publish_interval_seconds=60)
    app = create_app(
        cfg,
        seed_config=load_seed_config(cfg.seeds_dir),
        metrics_publisher=pub,
    )

    @app.get("/_test_boom")
    def _boom() -> dict[str, str]:
        raise HTTPException(status_code=503, detail="upstream unavailable")

    with caplog.at_level(logging.INFO, logger="nse.api"), TestClient(app) as client:
        r1 = client.get("/healthz?q=supersecretquery")
        assert r1.status_code == 200
        r2 = client.get("/_test_boom")
        assert r2.status_code == 503

    # Middleware never logs raw query strings
    nse_records = [rec for rec in caplog.records if rec.name.startswith("nse")]
    assert len(nse_records) == 2
    assert not any("supersecretquery" in rec.getMessage() for rec in nse_records)

    # Lifespan stop() flushed buffered metrics
    cw_client.put_metric_data.assert_called()
    all_datums = [
        d for call in cw_client.put_metric_data.call_args_list for d in call.kwargs["MetricData"]
    ]
    by_name = {d["MetricName"]: d["Value"] for d in all_datums}
    assert by_name["api_requests"] == 2.0
    assert by_name["api_5xx_errors"] == 1.0


def test_indexer_increments_articles_indexed_by_ingest_path() -> None:
    cw_client = MagicMock()
    pub = CloudWatchMetricsPublisher(client=cw_client, enabled=True)

    import json

    sqs = MagicMock()
    sqs.receive_message.return_value = {
        "Messages": [
            {
                "MessageId": "m1",
                "ReceiptHandle": "rh1",
                "Body": json.dumps(
                    {
                        "Records": [
                            {
                                "eventSource": "aws:s3",
                                "eventName": "ObjectCreated:Put",
                                "s3": {
                                    "bucket": {"name": "nse-staging"},
                                    "object": {
                                        "key": "staging/v1/path=live/dt=2026-11-30/h=10/a1.json"
                                    },
                                },
                            }
                        ]
                    }
                ),
            }
        ]
    }
    indexer = MagicMock(spec=ArticleIndexer)
    indexer.index_staging_key.return_value = IndexResult(
        status="applied",
        staging_key="staging/v1/path=live/dt=2026-11-30/h=10/a1.json",
        article_id="a1",
        version=1,
    )

    batch = index_sqs_once(
        MagicMock(),
        MagicMock(),
        sqs,
        indexer=indexer,
        live_queue_url="https://sqs/live",
        backfill_queue_url=None,
        metrics=pub,
    )
    assert batch.applied == 1
    assert pub.flush() == 1
    datum = cw_client.put_metric_data.call_args.kwargs["MetricData"][0]
    assert datum["MetricName"] == "articles_indexed"
    assert datum["Value"] == 1.0
    assert datum["Dimensions"] == [{"Name": "ingest_path", "Value": "live"}]


def test_lake_committer_records_lake_recon_freshness_and_feed_gauges() -> None:
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    committer = MagicMock()
    committer.get_watermarks.return_value = {
        "url_aliases": now - timedelta(hours=2),
        "article_bodies": now - timedelta(hours=2),
        "articles": now - timedelta(hours=2, minutes=30),
    }

    cur = MagicMock()
    cur.fetchone.side_effect = [
        (True,),  # recon_divergence
        (142.5,),  # pipeline_lag_p95_seconds
        (20, 3),  # feeds enabled=20, stale=3
    ]
    conn = MagicMock()
    conn.transaction.return_value.__enter__ = MagicMock(return_value=None)
    conn.transaction.return_value.__exit__ = MagicMock(return_value=False)
    conn.cursor.return_value.__enter__ = MagicMock(return_value=cur)
    conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

    cw_client = MagicMock()
    pub = CloudWatchMetricsPublisher(client=cw_client, enabled=True, now_fn=lambda: now)

    collect_and_record_lake_metrics(
        conn,
        committer,
        pub,
        now=now,
        lake_gap_detected=True,
    )
    assert pub.flush(now=now) == 5
    by_name = {
        d["MetricName"]: d["Value"]
        for d in cw_client.put_metric_data.call_args.kwargs["MetricData"]
    }
    assert by_name["lake_watermark_lag_hours"] == pytest.approx(2.5)
    assert by_name["lake_gap"] == 1.0
    assert by_name["recon_divergence"] == 1.0
    assert by_name["pipeline_lag_p95_seconds"] == pytest.approx(142.5)
    assert by_name["feeds_stale_ratio"] == pytest.approx(3 / 20)
