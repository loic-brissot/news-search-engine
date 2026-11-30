"""Iceberg catalog loading and health utilities (SQL locally, Glue on AWS)."""

from __future__ import annotations

from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.exceptions import NoSuchNamespaceError

from nse.config import Settings, get_settings


def build_catalog_properties(settings: Settings) -> dict[str, str]:
    """Build PyIceberg catalog configuration dictionary from settings."""
    warehouse = settings.resolved_iceberg_warehouse

    if settings.iceberg_catalog_type == "sql":
        properties: dict[str, str] = {
            "type": "sql",
            "uri": settings.resolved_iceberg_sql_uri,
            "warehouse": warehouse,
            "init_catalog_tables": "true",
        }
    else:
        properties = {
            "type": "glue",
            "glue.region": settings.aws_region,
            "client.region": settings.aws_region,
            "warehouse": warehouse,
        }
        if settings.aws_endpoint_url:
            properties["glue.endpoint"] = settings.aws_endpoint_url
            properties["client.access-key-id"] = settings.aws_access_key_id
            properties["client.secret-access-key"] = settings.aws_secret_access_key

    if warehouse.startswith(("s3://", "s3a://")):
        properties["s3.region"] = settings.aws_region
        if settings.aws_endpoint_url:
            properties["s3.endpoint"] = settings.aws_endpoint_url
            properties["s3.access-key-id"] = settings.aws_access_key_id
            properties["s3.secret-access-key"] = settings.aws_secret_access_key

    return properties


def load_iceberg_catalog(
    settings: Settings | None = None,
    *,
    catalog_name: str = "nse",
) -> Catalog:
    """Load the configured PyIceberg catalog, creating local directories when needed."""
    cfg = settings or get_settings()

    if cfg.iceberg_catalog_type == "sql":
        sqlite_path = cfg.iceberg_sqlite_path
        if sqlite_path is not None:
            sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        warehouse_path = cfg.iceberg_warehouse_local_path
        if warehouse_path is not None:
            warehouse_path.mkdir(parents=True, exist_ok=True)

    return load_catalog(catalog_name, **build_catalog_properties(cfg))


def ensure_namespace(catalog: Catalog, namespace: str) -> None:
    """Create the Iceberg namespace if it does not already exist."""
    try:
        catalog.load_namespace_properties(namespace)
    except NoSuchNamespaceError:
        catalog.create_namespace_if_not_exists(namespace)


def check_catalog_health(catalog: Catalog) -> list[tuple[str, ...]]:
    """Verify the catalog responds to metadata queries and return namespaces."""
    return list(catalog.list_namespaces())
