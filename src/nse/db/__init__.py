"""Database utilities, weekly partition helpers, and SQL migration runner."""

from nse.db.blocklist import (
    BlocklistKind,
    add_blocklist_entry,
    is_blocked,
    normalize_blocklist_value,
)
from nse.db.migrate import apply_migrations, discover_migrations, migrate_database
from nse.db.partitions import (
    ensure_upcoming_partitions,
    ensure_week_partition,
    partition_name_for_day,
    week_bounds,
)
from nse.db.quality import (
    compute_outcome_key,
    record_filtered_reason,
    record_invalid_reason,
    record_lang_check,
    record_lang_disagreement,
    record_outcome_event,
    record_page_extraction_outcome,
    record_page_fetch_quality,
    record_staged_quality_metrics,
)
from nse.db.retention import (
    PostgresRetentionReport,
    ServePartitionInfo,
    drop_expired_serve_partitions,
    is_partition_expired,
    list_serve_partitions,
    parse_range_partition_bounds,
    purge_expired_ctl_rows,
    run_postgres_retention,
)

__all__ = [
    "BlocklistKind",
    "PostgresRetentionReport",
    "ServePartitionInfo",
    "add_blocklist_entry",
    "apply_migrations",
    "compute_outcome_key",
    "discover_migrations",
    "drop_expired_serve_partitions",
    "ensure_upcoming_partitions",
    "ensure_week_partition",
    "is_blocked",
    "is_partition_expired",
    "list_serve_partitions",
    "migrate_database",
    "normalize_blocklist_value",
    "parse_range_partition_bounds",
    "partition_name_for_day",
    "purge_expired_ctl_rows",
    "record_filtered_reason",
    "record_invalid_reason",
    "record_lang_check",
    "record_lang_disagreement",
    "record_outcome_event",
    "record_page_extraction_outcome",
    "record_page_fetch_quality",
    "record_staged_quality_metrics",
    "run_postgres_retention",
    "week_bounds",
]
