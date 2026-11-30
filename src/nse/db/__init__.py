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
    record_lang_disagreement,
    record_outcome_event,
    record_page_extraction_outcome,
)

__all__ = [
    "BlocklistKind",
    "add_blocklist_entry",
    "apply_migrations",
    "compute_outcome_key",
    "discover_migrations",
    "ensure_upcoming_partitions",
    "ensure_week_partition",
    "is_blocked",
    "migrate_database",
    "normalize_blocklist_value",
    "partition_name_for_day",
    "record_filtered_reason",
    "record_invalid_reason",
    "record_lang_disagreement",
    "record_outcome_event",
    "record_page_extraction_outcome",
    "week_bounds",
]
