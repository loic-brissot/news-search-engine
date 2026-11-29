"""Outcome kinds and rejection reason codes (architecture D8)."""

from __future__ import annotations

from enum import StrEnum


class OutcomeKind(StrEnum):
    """High-level routing outcome for an item or page in the pipeline."""

    FILTERED = "filtered"
    INVALID = "invalid"
    FAILED = "failed"


class FilteredReason(StrEnum):
    """Expected drop reasons counted in ops and recorded in silver.rejections."""

    UNSUPPORTED_LANGUAGE = "unsupported_language"
    ROBOTS_DISALLOWED = "robots_disallowed"
    TDM_OPT_OUT = "tdm_opt_out"
    BODY_TOO_SHORT = "body_too_short"
    STALE_IN_CRAWL = "stale_in_crawl"
    HOST_BUDGET_EXCEEDED = "host_budget_exceeded"
    BLOCKED = "blocked"


class InvalidReason(StrEnum):
    """Malformed input reasons routed to S3 quarantine and silver.rejections."""

    UNPARSABLE_XML = "unparsable_xml"
    MISSING_TITLE = "missing_title"
    INVALID_URL = "invalid_url"
    ABSURD_DATE = "absurd_date"
    ENCODING_ERROR = "encoding_error"
    EMPTY_EXTRACTION = "empty_extraction"
    SCHEMA_VALIDATION_FAILED = "schema_validation_failed"


type RejectionReason = FilteredReason | InvalidReason

ALL_FILTERED_REASONS: frozenset[FilteredReason] = frozenset(FilteredReason)
ALL_INVALID_REASONS: frozenset[InvalidReason] = frozenset(InvalidReason)
ALL_REJECTION_REASONS: frozenset[RejectionReason] = ALL_FILTERED_REASONS | ALL_INVALID_REASONS


def outcome_for_reason(reason: RejectionReason) -> OutcomeKind:
    """Return the pipeline OutcomeKind corresponding to a rejection reason."""
    if isinstance(reason, FilteredReason):
        return OutcomeKind.FILTERED
    return OutcomeKind.INVALID
