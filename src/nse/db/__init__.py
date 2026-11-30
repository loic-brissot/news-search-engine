"""Database utilities, weekly partition helpers, and SQL migration runner."""

from nse.db.migrate import apply_migrations, discover_migrations, migrate_database
from nse.db.partitions import (
    ensure_upcoming_partitions,
    ensure_week_partition,
    partition_name_for_day,
    week_bounds,
)

__all__ = [
    "apply_migrations",
    "discover_migrations",
    "ensure_upcoming_partitions",
    "ensure_week_partition",
    "migrate_database",
    "partition_name_for_day",
    "week_bounds",
]
