"""Low-cardinality CloudWatch custom metrics package."""

from nse.metrics.cloudwatch import (
    CLOUDWATCH_NAMESPACE,
    DEFAULT_PUBLISH_INTERVAL_SECONDS,
    MAX_CUSTOM_METRICS,
    REGISTERED_METRICS,
    CloudWatchMetricsPublisher,
    CloudWatchPutMetricClient,
    MetricSpec,
    create_cloudwatch_client,
)

__all__ = [
    "CLOUDWATCH_NAMESPACE",
    "DEFAULT_PUBLISH_INTERVAL_SECONDS",
    "MAX_CUSTOM_METRICS",
    "REGISTERED_METRICS",
    "CloudWatchMetricsPublisher",
    "CloudWatchPutMetricClient",
    "MetricSpec",
    "create_cloudwatch_client",
]
