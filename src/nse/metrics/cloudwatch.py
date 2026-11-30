"""Low-cardinality CloudWatch custom metrics publisher (D18, §8)."""

from __future__ import annotations

import logging
import math
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import TracebackType
from typing import Any, Final, Literal, Protocol

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from nse.config import Settings, get_settings

logger = logging.getLogger(__name__)

CLOUDWATCH_NAMESPACE: Final[str] = "NewsSearchEngine"
MAX_CUSTOM_METRICS: Final[int] = 10
DEFAULT_PUBLISH_INTERVAL_SECONDS: Final[int] = 60
MAX_PUT_METRIC_DATA_BATCH: Final[int] = 20


class CloudWatchPutMetricClient(Protocol):
    """Minimal CloudWatch client interface required for `PutMetricData`."""

    def put_metric_data(self, *, Namespace: str, MetricData: list[dict[str, Any]]) -> Any: ...


@dataclass(frozen=True, slots=True)
class MetricSpec:
    """Definition and cardinality guardrails for a registered custom metric."""

    name: str
    unit: Literal["Count", "Seconds", "None"]
    kind: Literal["counter", "gauge"]
    allowed_dimensions: Mapping[str, frozenset[str]] = field(default_factory=dict)


REGISTERED_METRICS: Final[dict[str, MetricSpec]] = {
    "articles_indexed": MetricSpec(
        name="articles_indexed",
        unit="Count",
        kind="counter",
        allowed_dimensions={"ingest_path": frozenset({"live", "backfill"})},
    ),
    "lake_watermark_lag_hours": MetricSpec(
        name="lake_watermark_lag_hours",
        unit="None",
        kind="gauge",
    ),
    "lake_gap": MetricSpec(
        name="lake_gap",
        unit="Count",
        kind="gauge",
    ),
    "recon_divergence": MetricSpec(
        name="recon_divergence",
        unit="Count",
        kind="gauge",
    ),
    "api_requests": MetricSpec(
        name="api_requests",
        unit="Count",
        kind="counter",
    ),
    "api_5xx_errors": MetricSpec(
        name="api_5xx_errors",
        unit="Count",
        kind="counter",
    ),
    "pipeline_lag_p95_seconds": MetricSpec(
        name="pipeline_lag_p95_seconds",
        unit="Seconds",
        kind="gauge",
    ),
    "feeds_stale_ratio": MetricSpec(
        name="feeds_stale_ratio",
        unit="None",
        kind="gauge",
    ),
}

assert len(REGISTERED_METRICS) <= MAX_CUSTOM_METRICS, (
    f"Registered custom metrics ({len(REGISTERED_METRICS)}) "
    f"exceed Tier-1 cap ({MAX_CUSTOM_METRICS})"
)


def create_cloudwatch_client(settings: Settings | None = None) -> Any:
    """Create a boto3 CloudWatch client targeting the configured endpoint/region."""
    from nse.local_stack import _boto_client_kwargs

    cfg = settings or get_settings()
    return boto3.client("cloudwatch", **_boto_client_kwargs(cfg))


def _validate_metric_and_dimensions(
    name: str,
    *,
    expected_kind: Literal["counter", "gauge"],
    dimensions: Mapping[str, str] | None,
) -> tuple[MetricSpec, tuple[tuple[str, str], ...]]:
    spec = REGISTERED_METRICS.get(name)
    if spec is None:
        raise ValueError(
            f"Unregistered CloudWatch metric {name!r}; "
            f"allowed metrics ({len(REGISTERED_METRICS)}/{MAX_CUSTOM_METRICS}): "
            f"{sorted(REGISTERED_METRICS)}"
        )
    if spec.kind != expected_kind:
        raise ValueError(f"Metric {name!r} is a {spec.kind}, cannot record as {expected_kind}")

    dims = dict(dimensions or {})
    allowed_keys = set(spec.allowed_dimensions.keys())
    provided_keys = set(dims.keys())
    if provided_keys != allowed_keys:
        unexpected = sorted(provided_keys - allowed_keys)
        missing = sorted(allowed_keys - provided_keys)
        if unexpected:
            raise ValueError(
                f"Rejected disallowed/high-cardinality dimension(s) {unexpected} "
                f"for metric {name!r}"
            )
        raise ValueError(f"Missing required dimension(s) {missing} for metric {name!r}")

    normalized: list[tuple[str, str]] = []
    for key in sorted(dims.keys()):
        val = dims[key]
        allowed_values = spec.allowed_dimensions[key]
        if val not in allowed_values:
            raise ValueError(
                f"Invalid value {val!r} for dimension {key!r} on metric {name!r}; "
                f"allowed: {sorted(allowed_values)}"
            )
        normalized.append((key, val))
    return spec, tuple(normalized)


def _validate_numeric_value(name: str, value: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"Metric {name!r} value must be numeric, got {value!r}")
    numeric = float(value)
    if not math.isfinite(numeric):
        raise ValueError(f"Metric {name!r} value must be finite, got {value!r}")
    return numeric


class CloudWatchMetricsPublisher:
    """Thread-safe periodic CloudWatch `PutMetricData` publisher for Tier-1 metrics."""

    def __init__(
        self,
        *,
        client: CloudWatchPutMetricClient | None = None,
        enabled: bool = True,
        publish_interval_seconds: int = DEFAULT_PUBLISH_INTERVAL_SECONDS,
        namespace: str = CLOUDWATCH_NAMESPACE,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        if publish_interval_seconds < 1:
            raise ValueError(
                f"publish_interval_seconds must be >= 1, got {publish_interval_seconds!r}"
            )
        self.enabled = enabled
        self.publish_interval_seconds = publish_interval_seconds
        self.namespace = namespace
        self._client = client
        self._now_fn = now_fn or (lambda: datetime.now(UTC))

        self._lock = threading.Lock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}

        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None

    @classmethod
    def from_settings(
        cls,
        settings: Settings | None = None,
        *,
        client: CloudWatchPutMetricClient | None = None,
    ) -> CloudWatchMetricsPublisher:
        """Build a publisher configured from `Settings` (disabled by default on local moto)."""
        cfg = settings or get_settings()
        enabled = bool(cfg.metrics_enabled)
        resolved_client = client
        if enabled and resolved_client is None:
            resolved_client = create_cloudwatch_client(cfg)
        return cls(
            client=resolved_client,
            enabled=enabled,
            publish_interval_seconds=cfg.metrics_publish_interval_seconds,
        )

    def increment(
        self,
        name: str,
        value: float = 1.0,
        *,
        dimensions: Mapping[str, str] | None = None,
    ) -> None:
        """Accumulate a registered counter metric."""
        _spec, dim_key = _validate_metric_and_dimensions(
            name, expected_kind="counter", dimensions=dimensions
        )
        numeric = _validate_numeric_value(name, value)
        if numeric < 0:
            raise ValueError(f"Counter metric {name!r} increment must be >= 0, got {numeric!r}")
        series_key = (name, dim_key)
        with self._lock:
            self._counters[series_key] = self._counters.get(series_key, 0.0) + numeric

    def set_gauge(
        self,
        name: str,
        value: float,
        *,
        dimensions: Mapping[str, str] | None = None,
    ) -> None:
        """Record the latest value for a registered gauge metric."""
        _spec, dim_key = _validate_metric_and_dimensions(
            name, expected_kind="gauge", dimensions=dimensions
        )
        numeric = _validate_numeric_value(name, value)
        series_key = (name, dim_key)
        with self._lock:
            self._gauges[series_key] = numeric

    def flush(self, *, now: datetime | None = None) -> int:
        """Drain buffered metrics and publish them via `PutMetricData`.

        Returns the number of metric datums published (or `0` when disabled or empty).
        Never raises on AWS/network errors; logs a warning instead.
        """
        with self._lock:
            if not self._counters and not self._gauges:
                return 0
            counters = dict(self._counters)
            gauges = dict(self._gauges)
            self._counters.clear()
            self._gauges.clear()

        if not self.enabled or self._client is None:
            return 0

        timestamp = (now or self._now_fn()).astimezone(UTC)
        metric_data: list[dict[str, Any]] = []

        for (name, dim_key), val in sorted(counters.items()):
            datum: dict[str, Any] = {
                "MetricName": name,
                "Timestamp": timestamp,
                "Value": val,
                "Unit": REGISTERED_METRICS[name].unit,
            }
            if dim_key:
                datum["Dimensions"] = [{"Name": k, "Value": v} for k, v in dim_key]
            metric_data.append(datum)

        for (name, dim_key), val in sorted(gauges.items()):
            datum = {
                "MetricName": name,
                "Timestamp": timestamp,
                "Value": val,
                "Unit": REGISTERED_METRICS[name].unit,
            }
            if dim_key:
                datum["Dimensions"] = [{"Name": k, "Value": v} for k, v in dim_key]
            metric_data.append(datum)

        published = 0
        for idx in range(0, len(metric_data), MAX_PUT_METRIC_DATA_BATCH):
            batch = metric_data[idx : idx + MAX_PUT_METRIC_DATA_BATCH]
            try:
                self._client.put_metric_data(Namespace=self.namespace, MetricData=batch)
                published += len(batch)
            except (ClientError, BotoCoreError, Exception) as exc:
                logger.warning(
                    "Failed to publish %d CloudWatch metric datum(s) to namespace=%s: %s",
                    len(batch),
                    self.namespace,
                    exc,
                )
        return published

    def _run_loop(self) -> None:
        while not self._stop_event.wait(timeout=self.publish_interval_seconds):
            self.flush()

    def start(self) -> None:
        """Start the background periodic flush thread (idempotent)."""
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="nse-cloudwatch-metrics",
            daemon=True,
        )
        self._thread.start()

    def stop(self, *, flush_final: bool = True, timeout: float = 5.0) -> None:
        """Stop the background flush thread and optionally flush remaining metrics."""
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            self._thread = None
        if flush_final:
            self.flush()

    def __enter__(self) -> CloudWatchMetricsPublisher:
        self.start()
        return self

    def __exit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc: BaseException | None,
        _tb: TracebackType | None,
    ) -> None:
        self.stop()


__all__ = [
    "CLOUDWATCH_NAMESPACE",
    "DEFAULT_PUBLISH_INTERVAL_SECONDS",
    "MAX_CUSTOM_METRICS",
    "MAX_PUT_METRIC_DATA_BATCH",
    "REGISTERED_METRICS",
    "CloudWatchMetricsPublisher",
    "CloudWatchPutMetricClient",
    "MetricSpec",
    "create_cloudwatch_client",
]
