"""Staging commit point, intent state machine, and sweeper (Invariant 1, §4.1)."""

from __future__ import annotations

from nse.staging.commit import (
    StagedIntentRecord,
    StagedResult,
    StagingInProgressError,
    StagingIntent,
    StagingState,
    abandon_staging_intent,
    allocate_staging_intent,
    assert_no_open_transaction,
    confirm_staging_intent,
    get_staged_intent,
    put_staged_snapshot,
    stage_snapshot,
)
from nse.staging.keys import (
    STAGING_KEY_PREFIX,
    build_staging_key,
    deserialize_snapshot,
    read_staged_snapshot,
    serialize_snapshot,
    utc_hour_floor,
)
from nse.staging.sweeper import (
    DEFAULT_INTENT_STALE_AFTER,
    SweepResult,
    sweep_stale_intents,
)

__all__ = [
    "DEFAULT_INTENT_STALE_AFTER",
    "STAGING_KEY_PREFIX",
    "StagedIntentRecord",
    "StagedResult",
    "StagingInProgressError",
    "StagingIntent",
    "StagingState",
    "SweepResult",
    "abandon_staging_intent",
    "allocate_staging_intent",
    "assert_no_open_transaction",
    "build_staging_key",
    "confirm_staging_intent",
    "deserialize_snapshot",
    "get_staged_intent",
    "put_staged_snapshot",
    "read_staged_snapshot",
    "serialize_snapshot",
    "stage_snapshot",
    "sweep_stale_intents",
    "utc_hour_floor",
]
