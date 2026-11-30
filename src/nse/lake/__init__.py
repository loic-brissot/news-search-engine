"""Iceberg silver lakehouse catalog, table management, and hourly committer."""

from nse.lake.catalog import (
    build_catalog_properties,
    check_catalog_health,
    ensure_namespace,
    load_iceberg_catalog,
)
from nse.lake.committer import (
    COMMIT_TABLE_ORDER,
    HourCommitResult,
    LakeCommitter,
    LakeGapError,
    S3StagingClient,
    parse_utc_hour,
    run_lake_committer_loop,
)
from nse.lake.tables import (
    SILVER_TABLE_NAMES,
    SILVER_TABLE_PROPERTIES,
    WATERMARK_PROPERTY,
    build_silver_partition_spec,
    ensure_silver_tables,
    format_watermark,
    get_table_watermark,
    parse_watermark,
    record_watermark_snapshot,
)

__all__ = [
    "COMMIT_TABLE_ORDER",
    "SILVER_TABLE_NAMES",
    "SILVER_TABLE_PROPERTIES",
    "WATERMARK_PROPERTY",
    "HourCommitResult",
    "LakeCommitter",
    "LakeGapError",
    "S3StagingClient",
    "build_catalog_properties",
    "build_silver_partition_spec",
    "check_catalog_health",
    "ensure_namespace",
    "ensure_silver_tables",
    "format_watermark",
    "get_table_watermark",
    "load_iceberg_catalog",
    "parse_utc_hour",
    "parse_watermark",
    "record_watermark_snapshot",
    "run_lake_committer_loop",
]
