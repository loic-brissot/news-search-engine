"""Iceberg silver lakehouse catalog and table management."""

from nse.lake.catalog import (
    build_catalog_properties,
    check_catalog_health,
    ensure_namespace,
    load_iceberg_catalog,
)

__all__ = [
    "build_catalog_properties",
    "check_catalog_health",
    "ensure_namespace",
    "load_iceberg_catalog",
]
