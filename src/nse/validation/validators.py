"""Phase-aware validation producing D8 filtered and invalid reason codes."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import urlsplit

import psycopg
from pydantic import ValidationError

from nse.contracts.reasons import FilteredReason, InvalidReason, OutcomeKind, RejectionReason
from nse.contracts.snapshots import StagedArticleUpsert
from nse.db.blocklist import is_blocked
from nse.extraction.extractor import ExtractionResult
from nse.extraction.metadata import parse_html_datetime
from nse.langid.detector import LangIdResult
from nse.seeds import PublisherConfig
from nse.staging.keys import coerce_utc_datetime
from nse.urls.normalize import InvalidUrlError, normalize_url

MIN_VALID_DATE: datetime = datetime(1990, 1, 1, 0, 0, 0, tzinfo=UTC)
ABSURD_FUTURE_HORIZON: timedelta = timedelta(days=365)
STALE_IN_CRAWL_AGE: timedelta = timedelta(days=30)


@dataclass(frozen=True, slots=True)
class ValidationOutcome:
    """Result of a phase-aware validation check."""

    valid: bool
    outcome_kind: OutcomeKind | None = None
    reason: RejectionReason | None = None
    stage: str = "validate"
    detail: str | None = None
    normalized_url: str | None = None
    title: str | None = None

    @classmethod
    def ok(
        cls,
        *,
        normalized_url: str | None = None,
        title: str | None = None,
    ) -> ValidationOutcome:
        return cls(
            valid=True,
            normalized_url=normalized_url,
            title=title,
        )

    @classmethod
    def filtered(
        cls,
        reason: FilteredReason,
        *,
        stage: str = "validate",
        detail: str | None = None,
        normalized_url: str | None = None,
        title: str | None = None,
    ) -> ValidationOutcome:
        return cls(
            valid=False,
            outcome_kind=OutcomeKind.FILTERED,
            reason=reason,
            stage=stage,
            detail=detail,
            normalized_url=normalized_url,
            title=title,
        )

    @classmethod
    def invalid(
        cls,
        reason: InvalidReason,
        *,
        stage: str = "validate",
        detail: str | None = None,
        normalized_url: str | None = None,
        title: str | None = None,
    ) -> ValidationOutcome:
        return cls(
            valid=False,
            outcome_kind=OutcomeKind.INVALID,
            reason=reason,
            stage=stage,
            detail=detail,
            normalized_url=normalized_url,
            title=title,
        )


def _clean_text(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = " ".join(value.split())
    return cleaned or None


def validate_date_not_absurd(
    value: datetime | str | None,
    *,
    reference_time: datetime,
    field_name: str = "published_at",
) -> ValidationOutcome:
    """Validate that a date is not unparseable, pre-1990, or > 365 days in the future.

    Normal > 1h future dates (up to `reference_time + 365d`) are NOT absurd: per §4.3,
    `resolve_published_at` rejects dates > `reference_time + 1h` and falls back to the
    next date source (`feed` -> `warc_date` -> `first_seen`).
    """
    if value is None:
        return ValidationOutcome.ok()

    ref_utc = coerce_utc_datetime(reference_time, field_name="reference_time")
    dt_utc: datetime | None
    if isinstance(value, str):
        dt_utc = parse_html_datetime(value)
        if dt_utc is None:
            return ValidationOutcome.invalid(
                InvalidReason.ABSURD_DATE,
                stage="validate",
                detail=f"Unparseable {field_name}: {value!r}",
            )
    elif isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return ValidationOutcome.invalid(
                InvalidReason.ABSURD_DATE,
                stage="validate",
                detail=f"Naive datetime for {field_name}: {value.isoformat()}",
            )
        dt_utc = value.astimezone(UTC)
    else:
        return ValidationOutcome.invalid(
            InvalidReason.ABSURD_DATE,
            stage="validate",
            detail=f"Unsupported type for {field_name}: {type(value).__name__}",
        )

    if dt_utc < MIN_VALID_DATE:
        return ValidationOutcome.invalid(
            InvalidReason.ABSURD_DATE,
            stage="validate",
            detail=(
                f"{field_name} {dt_utc.isoformat()} precedes minimum valid date "
                f"{MIN_VALID_DATE.isoformat()}"
            ),
        )

    max_absurd = ref_utc + ABSURD_FUTURE_HORIZON
    if dt_utc > max_absurd:
        return ValidationOutcome.invalid(
            InvalidReason.ABSURD_DATE,
            stage="validate",
            detail=(
                f"{field_name} {dt_utc.isoformat()} exceeds absurd future horizon "
                f"{max_absurd.isoformat()}"
            ),
        )

    return ValidationOutcome.ok()


def validate_stale_in_crawl(
    published_at: datetime | str | None,
    *,
    warc_date: datetime,
    stale_age: timedelta = STALE_IN_CRAWL_AGE,
) -> ValidationOutcome:
    """Validate CC-NEWS backfill record age against `warc_date` (D3, D8)."""
    if stale_age < timedelta(0):
        raise ValueError(f"stale_age must be non-negative, got {stale_age!r}")

    warc_utc = coerce_utc_datetime(warc_date, field_name="warc_date")
    date_check = validate_date_not_absurd(
        published_at,
        reference_time=warc_utc,
        field_name="published_at",
    )
    if not date_check.valid:
        return date_check
    if published_at is None:
        return ValidationOutcome.ok()

    pub_utc = (
        parse_html_datetime(published_at)
        if isinstance(published_at, str)
        else published_at.astimezone(UTC)
    )
    assert pub_utc is not None
    if pub_utc < warc_utc - stale_age:
        return ValidationOutcome.filtered(
            FilteredReason.STALE_IN_CRAWL,
            stage="validate",
            detail=(
                f"published_at {pub_utc.isoformat()} is older than "
                f"{stale_age.days}d before warc_date {warc_utc.isoformat()}"
            ),
        )

    return ValidationOutcome.ok()


def validate_phase1_feed_item(
    *,
    title: str | None,
    raw_url: str,
    published_at: datetime | str | None = None,
    updated_at: datetime | str | None = None,
    reference_time: datetime,
    publisher: PublisherConfig | None = None,
    conn: psycopg.Connection[Any] | None = None,
    lang_result: LangIdResult | None = None,
) -> ValidationOutcome:
    """Validate a Phase 1 (`feed_item`) payload without applying the 200-char body check (D8)."""
    clean_title = _clean_text(title)
    if clean_title is None:
        return ValidationOutcome.invalid(
            InvalidReason.MISSING_TITLE,
            stage="validate",
            detail="Feed item title is missing or blank",
        )

    try:
        normalized_url = normalize_url(raw_url)
    except InvalidUrlError as exc:
        return ValidationOutcome.invalid(
            InvalidReason.INVALID_URL,
            stage="validate",
            detail=f"Invalid raw_url {raw_url!r}: {exc}",
            title=clean_title,
        )

    pub_check = validate_date_not_absurd(
        published_at,
        reference_time=reference_time,
        field_name="published_at",
    )
    if not pub_check.valid:
        return ValidationOutcome(
            valid=False,
            outcome_kind=pub_check.outcome_kind,
            reason=pub_check.reason,
            stage=pub_check.stage,
            detail=pub_check.detail,
            normalized_url=normalized_url,
            title=clean_title,
        )

    upd_check = validate_date_not_absurd(
        updated_at,
        reference_time=reference_time,
        field_name="updated_at",
    )
    if not upd_check.valid:
        return ValidationOutcome(
            valid=False,
            outcome_kind=upd_check.outcome_kind,
            reason=upd_check.reason,
            stage=upd_check.stage,
            detail=upd_check.detail,
            normalized_url=normalized_url,
            title=clean_title,
        )

    if conn is not None:
        publisher_hosts = publisher.article_hosts if publisher is not None else None
        if is_blocked(conn, normalized_url, publisher_hosts=publisher_hosts):
            return ValidationOutcome.filtered(
                FilteredReason.BLOCKED,
                stage="validate",
                detail="Blocked by ctl.blocklist",
                normalized_url=normalized_url,
                title=clean_title,
            )

    if publisher is not None:
        url_path = urlsplit(normalized_url).path or "/"
        if not publisher.allows_path(url_path):
            return ValidationOutcome.filtered(
                FilteredReason.BLOCKED,
                stage="validate",
                detail=(
                    f"URL path {url_path!r} disallowed by article_path_allow "
                    f"for publisher {publisher.id}"
                ),
                normalized_url=normalized_url,
                title=clean_title,
            )

    if lang_result is not None and not lang_result.accepted:
        return ValidationOutcome.filtered(
            lang_result.filtered_reason or FilteredReason.UNSUPPORTED_LANGUAGE,
            stage="langid",
            detail=f"Unsupported language {lang_result.lang!r}",
            normalized_url=normalized_url,
            title=clean_title,
        )

    return ValidationOutcome.ok(normalized_url=normalized_url, title=clean_title)


def validate_phase2_extraction(
    extraction: ExtractionResult,
    *,
    reference_time: datetime,
    warc_date: datetime | None = None,
    lang_result: LangIdResult | None = None,
    tdm_reserved: bool = False,
    blocked: bool = False,
) -> ValidationOutcome:
    """Validate a Phase 2 (`article_page`) or backfill extracted page (D3, D4, D8).

    Note: `FilteredReason.BODY_TOO_SHORT` returns `outcome_kind=FILTERED` so the caller
    records it in `ops` / `silver.rejections`, keeps `content_quality <= 2`, and NEVER
    writes to S3 quarantine.
    """
    if blocked:
        return ValidationOutcome.filtered(
            FilteredReason.BLOCKED,
            stage="validate",
            detail="Blocked by ctl.blocklist",
        )

    if tdm_reserved:
        return ValidationOutcome.filtered(
            FilteredReason.TDM_OPT_OUT,
            stage="validate",
            detail="TDM opt-out reserved for host",
        )

    if extraction.status == "invalid":
        invalid_reason = extraction.invalid_reason or InvalidReason.EMPTY_EXTRACTION
        return ValidationOutcome.invalid(
            invalid_reason,
            stage="extract",
            detail=f"HTML extraction failed with {invalid_reason.value}",
        )

    date_ref = warc_date if warc_date is not None else reference_time
    pub_check = validate_date_not_absurd(
        extraction.published_at,
        reference_time=date_ref,
        field_name="published_at",
    )
    if not pub_check.valid:
        return pub_check

    upd_check = validate_date_not_absurd(
        extraction.updated_at,
        reference_time=date_ref,
        field_name="updated_at",
    )
    if not upd_check.valid:
        return upd_check

    if warc_date is not None:
        stale_check = validate_stale_in_crawl(
            extraction.published_at,
            warc_date=warc_date,
        )
        if not stale_check.valid:
            return stale_check

    if lang_result is not None and not lang_result.accepted:
        return ValidationOutcome.filtered(
            lang_result.filtered_reason or FilteredReason.UNSUPPORTED_LANGUAGE,
            stage="langid",
            detail=f"Unsupported language {lang_result.lang!r}",
        )

    if extraction.status == "filtered":
        short_reason = extraction.filtered_reason or FilteredReason.BODY_TOO_SHORT
        return ValidationOutcome.filtered(
            short_reason,
            stage="extract",
            detail=f"Extracted body length {extraction.body_length} below minimum 200 chars",
        )

    return ValidationOutcome.ok(title=extraction.title)


def validate_staged_snapshot_contract(
    payload: StagedArticleUpsert | Mapping[str, Any],
) -> tuple[StagedArticleUpsert | None, ValidationOutcome]:
    """Validate a staged snapshot payload against `StagedArticleUpsert`."""
    try:
        model = (
            StagedArticleUpsert.model_validate(payload.model_dump(mode="python"))
            if isinstance(payload, StagedArticleUpsert)
            else StagedArticleUpsert.model_validate(payload)
        )
        return model, ValidationOutcome.ok()
    except ValidationError as exc:
        return None, ValidationOutcome.invalid(
            InvalidReason.SCHEMA_VALIDATION_FAILED,
            stage="validate",
            detail=str(exc),
        )


def validate_feed_xml(raw_bytes: bytes, *, feed_url: str) -> tuple[Any, ValidationOutcome]:
    """Parse feed bytes and convert `FeedParseError` to `InvalidReason.UNPARSABLE_XML`."""
    from nse.workers.feed_poller import FeedParseError, parse_feed_bytes

    try:
        parsed = parse_feed_bytes(raw_bytes, feed_url=feed_url)
        return parsed, ValidationOutcome.ok()
    except FeedParseError as exc:
        return None, ValidationOutcome.invalid(
            InvalidReason.UNPARSABLE_XML,
            stage="feed_poll",
            detail=str(exc),
        )


def validate_fetch_politeness(
    *,
    blocked: bool = False,
    tdm_reserved: bool = False,
    robots_allowed: bool = True,
    host_budget_exceeded: bool = False,
    detail: str | None = None,
) -> ValidationOutcome:
    """Validate politeness gates for feed polling or page fetching (D5, D8)."""
    if blocked:
        return ValidationOutcome.filtered(
            FilteredReason.BLOCKED,
            stage="fetch",
            detail=detail or "Blocked by ctl.blocklist",
        )
    if tdm_reserved:
        return ValidationOutcome.filtered(
            FilteredReason.TDM_OPT_OUT,
            stage="fetch",
            detail=detail or "TDM opt-out reserved",
        )
    if not robots_allowed:
        return ValidationOutcome.filtered(
            FilteredReason.ROBOTS_DISALLOWED,
            stage="fetch",
            detail=detail or "Disallowed by robots.txt",
        )
    if host_budget_exceeded:
        return ValidationOutcome.filtered(
            FilteredReason.HOST_BUDGET_EXCEEDED,
            stage="fetch",
            detail=detail or "Host deferral budget exceeded",
        )
    return ValidationOutcome.ok()
