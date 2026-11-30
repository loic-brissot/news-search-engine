"""Silver Iceberg table creation from contracts and snapshot watermark helpers (§4.1, D10)."""

from __future__ import annotations

from datetime import datetime
from typing import Final

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.partitioning import UNPARTITIONED_PARTITION_SPEC, PartitionField, PartitionSpec
from pyiceberg.table import Table
from pyiceberg.transforms import IdentityTransform

from nse.contracts.tables import ICEBERG_TABLE_SCHEMAS
from nse.lake.catalog import ensure_namespace
from nse.staging.keys import utc_hour_floor

WATERMARK_PROPERTY: Final[str] = "nse.staging_watermark"

SILVER_TABLE_NAMES: Final[tuple[str, ...]] = tuple(ICEBERG_TABLE_SCHEMAS.keys())

SILVER_TABLE_PROPERTIES: Final[dict[str, str]] = {
    "write.format.default": "parquet",
    "history.expire.max-snapshot-age-ms": "86400000",
    "history.expire.min-snapshots-to-keep": "3",
}

_PARTITION_COLUMN_BY_TABLE: Final[dict[str, str | None]] = {
    "articles": "published_day",
    "article_bodies": "published_day",
    "url_aliases": None,
    "fetch_log": "fetch_day",
    "rejections": "rejected_day",
}


def build_silver_partition_spec(table_name: str) -> PartitionSpec:
    """Build the Iceberg PartitionSpec for a silver table from its contract schema."""
    if table_name not in ICEBERG_TABLE_SCHEMAS:
        raise KeyError(
            f"Unknown silver table {table_name!r}; expected one of {sorted(ICEBERG_TABLE_SCHEMAS)}"
        )

    partition_col = _PARTITION_COLUMN_BY_TABLE.get(table_name)
    if partition_col is None:
        return UNPARTITIONED_PARTITION_SPEC

    schema = ICEBERG_TABLE_SCHEMAS[table_name]
    source_field = schema.find_field(partition_col)
    return PartitionSpec(
        PartitionField(
            source_id=source_field.field_id,
            field_id=1000,
            transform=IdentityTransform(),
            name=partition_col,
        )
    )


def ensure_silver_tables(
    catalog: Catalog,
    namespace: str = "silver",
) -> dict[str, Table]:
    """Ensure all 5 silver Iceberg tables exist in `catalog` directly from contract schemas."""
    cleaned_namespace = namespace.strip()
    if not cleaned_namespace:
        raise ValueError("namespace must be a non-empty string")

    ensure_namespace(catalog, cleaned_namespace)

    tables: dict[str, Table] = {}
    for table_name, schema in ICEBERG_TABLE_SCHEMAS.items():
        partition_spec = build_silver_partition_spec(table_name)
        tables[table_name] = catalog.create_table_if_not_exists(
            identifier=(cleaned_namespace, table_name),
            schema=schema,
            partition_spec=partition_spec,
            properties=dict(SILVER_TABLE_PROPERTIES),
        )
    return tables


def format_watermark(hour: datetime) -> str:
    """Format a UTC hour watermark as a canonical ISO-8601 string."""
    return utc_hour_floor(hour).isoformat()


def parse_watermark(raw: str) -> datetime:
    """Parse a persisted `nse.staging_watermark` ISO-8601 string into a UTC hour datetime."""
    if not raw or not raw.strip():
        raise ValueError("Watermark string must be non-empty")
    parsed = datetime.fromisoformat(raw.strip())
    return utc_hour_floor(parsed)


def get_table_watermark(table: Table, *, refresh: bool = False) -> datetime | None:
    """Read `nse.staging_watermark` from a table's current Iceberg snapshot summary."""
    if refresh:
        table.refresh()
    snapshot = table.current_snapshot()
    if snapshot is None or snapshot.summary is None:
        return None
    raw = snapshot.summary.additional_properties.get(WATERMARK_PROPERTY)
    if raw is None:
        return None
    return parse_watermark(raw)


def record_watermark_snapshot(table: Table, hour: datetime) -> None:
    """Append an empty batch carrying `nse.staging_watermark` for an empty/no-op hour."""
    arrow_schema = schema_to_pyarrow(table.schema())
    empty_table = pa.Table.from_pylist([], schema=arrow_schema)
    table.append(
        empty_table,
        snapshot_properties={WATERMARK_PROPERTY: format_watermark(hour)},
    )


__all__ = [
    "SILVER_TABLE_NAMES",
    "SILVER_TABLE_PROPERTIES",
    "WATERMARK_PROPERTY",
    "build_silver_partition_spec",
    "ensure_silver_tables",
    "format_watermark",
    "get_table_watermark",
    "parse_watermark",
    "record_watermark_snapshot",
]
