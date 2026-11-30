"""Observability aggregation and `/v1/stats` endpoint logic (D16, D18, §5.1, §5.2, §6)."""

from __future__ import annotations

import statistics
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from typing import Any

import psycopg
from pydantic import BaseModel, ConfigDict

from nse.config import Settings, get_settings
from nse.local_stack import create_sqs_client
from nse.staging.keys import coerce_utc_datetime

MIN_EXTRACTION_SUCCESS_RATE: float = 0.60
MAX_MEDIAN_DROP_POINTS: float = 0.20
DISCOVERY_SLO_TARGET_SECONDS: int = 900
PIPELINE_SLO_TARGET_SECONDS: int = 120


class FreshnessStats(BaseModel):
    """Discovery and pipeline lag percentiles over live articles indexed in the last 24h."""

    model_config = ConfigDict(extra="forbid")

    discovery_lag_p50_seconds: float | None
    discovery_lag_p95_seconds: float | None
    pipeline_lag_p50_seconds: float | None
    pipeline_lag_p95_seconds: float | None
    slo_target_seconds: int = DISCOVERY_SLO_TARGET_SECONDS
    pipeline_target_seconds: int = PIPELINE_SLO_TARGET_SECONDS
    sample_size: int


class PathLangVolume(BaseModel):
    """Article count for a single `(ingest_path, lang)` pair."""

    model_config = ConfigDict(extra="forbid")

    ingest_path: str
    lang: str
    count: int


class VolumeStats(BaseModel):
    """Serving index article volumes by ingest path and language."""

    model_config = ConfigDict(extra="forbid")

    total_articles: int
    by_path: dict[str, int]
    by_lang: dict[str, int]
    by_path_and_lang: list[PathLangVolume]


class ReasonCountItem(BaseModel):
    """Aggregated outcome reason counter over the last 24 hours."""

    model_config = ConfigDict(extra="forbid")

    outcome_kind: str
    reason_code: str
    total_count: int


class QueueDepthStats(BaseModel):
    """SQS queue depth snapshot (or per-queue error when unreachable)."""

    model_config = ConfigDict(extra="forbid")

    name: str
    is_dlq: bool
    visible: int
    not_visible: int
    delayed: int
    total: int
    error: str | None = None


class LakeTableHealth(BaseModel):
    """Per-table Iceberg lake health metrics from `ops.lake_health`."""

    model_config = ConfigDict(extra="forbid")

    table_name: str
    measured_at: datetime
    watermark: datetime | None
    watermark_lag_hours: float | None
    snapshot_count: int
    closed_partition_max_files: int
    closed_partition_file_counts: dict[str, int]
    last_compacted_day: date | None
    last_vacuumed_at: datetime | None
    last_ctl_dump_key: str | None
    last_ctl_dump_at: datetime | None


class LakeStats(BaseModel):
    """Lake health summary across all silver Iceberg tables."""

    model_config = ConfigDict(extra="forbid")

    articles_watermark_lag_hours: float | None
    tables: dict[str, LakeTableHealth]


class TieoutHourStats(BaseModel):
    """Hourly reconciliation tie-out result with in-flight counts (§5.1)."""

    model_config = ConfigDict(extra="forbid")

    hour: datetime
    tieout: str
    total_keys: int
    terminal_count: int
    in_flight_count: int
    divergent_count: int
    divergence_threshold: float
    recon_divergence: bool
    replayed_count: int


class ReconciliationStats(BaseModel):
    """Last 24 hours of hourly tie-outs T1-T4."""

    model_config = ConfigDict(extra="forbid")

    recon_divergence: bool
    hours: list[TieoutHourStats]


class SummaryCoverageStats(BaseModel):
    """Summary source breakdown and coverage rates for staged articles."""

    model_config = ConfigDict(extra="forbid")

    rss: int
    meta_description: int
    none: int
    rss_rate: float | None
    meta_description_rate: float | None
    none_rate: float | None


class DateSourceMixStats(BaseModel):
    """Publication date source breakdown and rates for staged articles."""

    model_config = ConfigDict(extra="forbid")

    jsonld: int
    html_meta: int
    feed: int
    warc_date: int
    first_seen: int
    jsonld_rate: float | None
    html_meta_rate: float | None
    feed_rate: float | None
    warc_date_rate: float | None
    first_seen_rate: float | None


class PublisherQualityStats(BaseModel):
    """Per-publisher extraction and language quality metrics (§5.2)."""

    model_config = ConfigDict(extra="forbid")

    source_id: str
    languages: list[str]
    pages_fetched: int
    bodies_stored: int
    extraction_success_rate: float | None
    extraction_success_7d_median: float | None
    body_too_short: int
    body_too_short_rate: float | None
    empty_extractions: int
    lang_disagreement: int
    lang_checks: int
    lang_disagreement_rate: float | None
    articles_staged: int
    summary_coverage: SummaryCoverageStats
    date_source_mix: DateSourceMixStats
    degraded: bool
    degraded_reasons: list[str]


class FeedHealthSummary(BaseModel):
    """Summary of `ctl.feed_poll_state` enabled, disabled, and stale feeds (§6)."""

    model_config = ConfigDict(extra="forbid")

    total: int
    enabled: int
    disabled: int
    stale: int
    stale_ratio: float


class StatsResponse(BaseModel):
    """Full `/v1/stats` observability payload (D18)."""

    model_config = ConfigDict(extra="forbid")

    generated_at: datetime
    freshness: FreshnessStats
    volumes: VolumeStats
    reasons: list[ReasonCountItem]
    queues: list[QueueDepthStats]
    lake: LakeStats
    reconciliation: ReconciliationStats
    publishers: list[PublisherQualityStats]
    feeds: FeedHealthSummary


def compute_rate(numerator: int, denominator: int) -> float | None:
    """Safely divide `numerator / denominator`, returning `None` when `denominator <= 0`."""
    if denominator <= 0:
        return None
    return numerator / denominator


def evaluate_publisher_degraded(
    extraction_success_24h: float | None,
    median_7d: float | None,
    *,
    pages_fetched_24h: int,
) -> tuple[bool, list[str]]:
    """Evaluate whether a publisher's extraction quality is degraded (§5.2, AC #3).

    A publisher is flagged degraded when `pages_fetched_24h > 0` and either:
    - `extraction_success_24h < 0.60` (`"extraction_success_below_60pct"`), or
    - `median_7d - extraction_success_24h > 0.20` (`"extraction_success_drop_over_20pp"`).

    Rounding the drop to 9 decimal places prevents IEEE-754 representation artifacts
    at the exact 20.0 percentage-point boundary (e.g. `0.80 - 0.60`).
    """
    if pages_fetched_24h <= 0 or extraction_success_24h is None:
        return False, []

    reasons: list[str] = []
    if extraction_success_24h < MIN_EXTRACTION_SUCCESS_RATE:
        reasons.append("extraction_success_below_60pct")
    if (
        median_7d is not None
        and round(median_7d - extraction_success_24h, 9) > MAX_MEDIAN_DROP_POINTS
    ):
        reasons.append("extraction_success_drop_over_20pp")
    return bool(reasons), reasons


def _collect_freshness(cur: psycopg.Cursor[Any], *, window_start: datetime) -> FreshnessStats:
    """Compute discovery_lag and pipeline_lag p50/p95 for live articles in the 24h window.

    Negative clock-skew deltas are clamped to `0.0` via `GREATEST(0.0, ...)`.
    """
    cur.execute(
        """
        SELECT
            COUNT(*)::bigint,
            percentile_cont(0.5) WITHIN GROUP (
                ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (first_seen_at - published_at)))
            ),
            percentile_cont(0.95) WITHIN GROUP (
                ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (first_seen_at - published_at)))
            ),
            percentile_cont(0.5) WITHIN GROUP (
                ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (indexed_at - first_seen_at)))
            ),
            percentile_cont(0.95) WITHIN GROUP (
                ORDER BY GREATEST(0.0, EXTRACT(EPOCH FROM (indexed_at - first_seen_at)))
            )
        FROM serve.articles
        WHERE ingest_path = 'live'
          AND indexed_at >= %s;
        """,
        (window_start,),
    )
    row = cur.fetchone()
    if row is None or int(row[0]) == 0:
        return FreshnessStats(
            discovery_lag_p50_seconds=None,
            discovery_lag_p95_seconds=None,
            pipeline_lag_p50_seconds=None,
            pipeline_lag_p95_seconds=None,
            sample_size=0,
        )
    return FreshnessStats(
        discovery_lag_p50_seconds=float(row[1]) if row[1] is not None else None,
        discovery_lag_p95_seconds=float(row[2]) if row[2] is not None else None,
        pipeline_lag_p50_seconds=float(row[3]) if row[3] is not None else None,
        pipeline_lag_p95_seconds=float(row[4]) if row[4] is not None else None,
        sample_size=int(row[0]),
    )


def _collect_volumes(cur: psycopg.Cursor[Any]) -> VolumeStats:
    cur.execute(
        """
        SELECT ingest_path, lang, COUNT(*)::bigint
        FROM serve.articles
        GROUP BY ingest_path, lang
        ORDER BY ingest_path ASC, lang ASC;
        """
    )
    by_path: dict[str, int] = {"live": 0, "backfill": 0}
    by_lang: dict[str, int] = {}
    by_path_and_lang: list[PathLangVolume] = []
    total = 0

    for row in cur.fetchall():
        ingest_path = str(row[0])
        lang = str(row[1])
        cnt = int(row[2])
        total += cnt
        by_path[ingest_path] = by_path.get(ingest_path, 0) + cnt
        by_lang[lang] = by_lang.get(lang, 0) + cnt
        by_path_and_lang.append(PathLangVolume(ingest_path=ingest_path, lang=lang, count=cnt))

    return VolumeStats(
        total_articles=total,
        by_path=by_path,
        by_lang=by_lang,
        by_path_and_lang=by_path_and_lang,
    )


def _collect_reasons(cur: psycopg.Cursor[Any], *, since_day: date) -> list[ReasonCountItem]:
    cur.execute(
        """
        SELECT outcome_kind, reason_code, SUM(total_count)::bigint
        FROM ops.reason_counts
        WHERE day >= %s
        GROUP BY outcome_kind, reason_code
        ORDER BY outcome_kind ASC, SUM(total_count) DESC, reason_code ASC;
        """,
        (since_day,),
    )
    return [
        ReasonCountItem(
            outcome_kind=str(row[0]),
            reason_code=str(row[1]),
            total_count=int(row[2]),
        )
        for row in cur.fetchall()
    ]


def _collect_lake(cur: psycopg.Cursor[Any]) -> LakeStats:
    cur.execute(
        """
        SELECT
            table_name,
            measured_at,
            watermark,
            watermark_lag_hours,
            snapshot_count,
            closed_partition_max_files,
            closed_partition_file_counts,
            last_compacted_day,
            last_vacuumed_at,
            last_ctl_dump_key,
            last_ctl_dump_at
        FROM ops.lake_health
        ORDER BY table_name ASC;
        """
    )
    tables: dict[str, LakeTableHealth] = {}
    for row in cur.fetchall():
        raw_counts = row[6] if isinstance(row[6], dict) else {}
        file_counts = {str(k): int(v) for k, v in raw_counts.items()}
        table_name = str(row[0])
        tables[table_name] = LakeTableHealth(
            table_name=table_name,
            measured_at=coerce_utc_datetime(row[1], field_name="measured_at"),
            watermark=(
                coerce_utc_datetime(row[2], field_name="watermark") if row[2] is not None else None
            ),
            watermark_lag_hours=float(row[3]) if row[3] is not None else None,
            snapshot_count=int(row[4]),
            closed_partition_max_files=int(row[5]),
            closed_partition_file_counts=file_counts,
            last_compacted_day=row[7],
            last_vacuumed_at=(
                coerce_utc_datetime(row[8], field_name="last_vacuumed_at")
                if row[8] is not None
                else None
            ),
            last_ctl_dump_key=str(row[9]) if row[9] is not None else None,
            last_ctl_dump_at=(
                coerce_utc_datetime(row[10], field_name="last_ctl_dump_at")
                if row[10] is not None
                else None
            ),
        )

    articles_health = tables.get("articles")
    return LakeStats(
        articles_watermark_lag_hours=(
            articles_health.watermark_lag_hours if articles_health is not None else None
        ),
        tables=tables,
    )


def _collect_reconciliation(
    cur: psycopg.Cursor[Any],
    *,
    window_start: datetime,
) -> ReconciliationStats:
    cur.execute(
        """
        SELECT
            hour,
            tieout,
            total_keys,
            terminal_count,
            in_flight_count,
            divergent_count,
            divergence_threshold,
            recon_divergence,
            replayed_count
        FROM ops.tieout_results
        WHERE hour >= %s
        ORDER BY hour DESC, tieout ASC;
        """,
        (window_start,),
    )
    hours = [
        TieoutHourStats(
            hour=coerce_utc_datetime(row[0], field_name="hour"),
            tieout=str(row[1]),
            total_keys=int(row[2]),
            terminal_count=int(row[3]),
            in_flight_count=int(row[4]),
            divergent_count=int(row[5]),
            divergence_threshold=float(row[6]),
            recon_divergence=bool(row[7]),
            replayed_count=int(row[8]),
        )
        for row in cur.fetchall()
    ]
    return ReconciliationStats(
        recon_divergence=any(item.recon_divergence for item in hours),
        hours=hours,
    )


def _collect_publishers(cur: psycopg.Cursor[Any], *, ref_day: date) -> list[PublisherQualityStats]:
    """Aggregate per-publisher quality for `ref_day` and compute 7-day baseline medians.

    The 7-day median is computed over `[ref_day - 7 days, ref_day - 1 day]` (the 7 prior
    days, excluding `ref_day`) across days where `pages_fetched > 0`.
    """
    prior_start = ref_day - timedelta(days=7)

    # 1. Today's (24h) aggregated counters per source_id
    cur.execute(
        """
        SELECT
            source_id,
            ARRAY_AGG(DISTINCT lang ORDER BY lang ASC) AS languages,
            COALESCE(SUM(pages_fetched), 0)::bigint,
            COALESCE(SUM(bodies_stored), 0)::bigint,
            COALESCE(SUM(body_too_short), 0)::bigint,
            COALESCE(SUM(empty_extractions), 0)::bigint,
            COALESCE(SUM(lang_disagreement), 0)::bigint,
            COALESCE(SUM(lang_checks), 0)::bigint,
            COALESCE(SUM(articles_staged), 0)::bigint,
            COALESCE(SUM(summary_rss), 0)::bigint,
            COALESCE(SUM(summary_meta_description), 0)::bigint,
            COALESCE(SUM(summary_none), 0)::bigint,
            COALESCE(SUM(date_jsonld), 0)::bigint,
            COALESCE(SUM(date_html_meta), 0)::bigint,
            COALESCE(SUM(date_feed), 0)::bigint,
            COALESCE(SUM(date_warc_date), 0)::bigint,
            COALESCE(SUM(date_first_seen), 0)::bigint
        FROM ops.quality_counts
        WHERE day = %s
        GROUP BY source_id
        ORDER BY source_id ASC;
        """,
        (ref_day,),
    )
    today_rows = cur.fetchall()

    # 2. Prior 7 days daily extraction rates per source_id
    cur.execute(
        """
        SELECT
            source_id,
            day,
            COALESCE(SUM(pages_fetched), 0)::bigint,
            COALESCE(SUM(bodies_stored), 0)::bigint
        FROM ops.quality_counts
        WHERE day >= %s
          AND day < %s
        GROUP BY source_id, day
        HAVING SUM(pages_fetched) > 0
        ORDER BY source_id ASC, day ASC;
        """,
        (prior_start, ref_day),
    )
    daily_rates_by_source: dict[str, list[float]] = defaultdict(list)
    for row in cur.fetchall():
        src = str(row[0])
        pages = int(row[2])
        bodies = int(row[3])
        if pages > 0:
            daily_rates_by_source[src].append(bodies / pages)

    publishers: list[PublisherQualityStats] = []
    for row in today_rows:
        source_id = str(row[0])
        languages = [str(lang) for lang in (row[1] or [])]
        pages_fetched = int(row[2])
        bodies_stored = int(row[3])
        body_too_short = int(row[4])
        empty_extractions = int(row[5])
        lang_disagreement = int(row[6])
        lang_checks = int(row[7])
        articles_staged = int(row[8])
        summary_rss = int(row[9])
        summary_meta = int(row[10])
        summary_none = int(row[11])
        date_jsonld = int(row[12])
        date_html_meta = int(row[13])
        date_feed = int(row[14])
        date_warc_date = int(row[15])
        date_first_seen = int(row[16])

        extraction_success_rate = compute_rate(bodies_stored, pages_fetched)
        prior_rates = daily_rates_by_source.get(source_id, [])
        median_7d = statistics.median(prior_rates) if prior_rates else None

        lang_denom = lang_checks if lang_checks > 0 else articles_staged
        lang_disagreement_rate = compute_rate(lang_disagreement, lang_denom)

        summary_total = summary_rss + summary_meta + summary_none
        summary_denom = articles_staged if articles_staged > 0 else summary_total

        date_total = date_jsonld + date_html_meta + date_feed + date_warc_date + date_first_seen
        date_denom = articles_staged if articles_staged > 0 else date_total

        degraded, degraded_reasons = evaluate_publisher_degraded(
            extraction_success_rate,
            median_7d,
            pages_fetched_24h=pages_fetched,
        )

        publishers.append(
            PublisherQualityStats(
                source_id=source_id,
                languages=languages,
                pages_fetched=pages_fetched,
                bodies_stored=bodies_stored,
                extraction_success_rate=extraction_success_rate,
                extraction_success_7d_median=median_7d,
                body_too_short=body_too_short,
                body_too_short_rate=compute_rate(body_too_short, pages_fetched),
                empty_extractions=empty_extractions,
                lang_disagreement=lang_disagreement,
                lang_checks=lang_checks,
                lang_disagreement_rate=lang_disagreement_rate,
                articles_staged=articles_staged,
                summary_coverage=SummaryCoverageStats(
                    rss=summary_rss,
                    meta_description=summary_meta,
                    none=summary_none,
                    rss_rate=compute_rate(summary_rss, summary_denom),
                    meta_description_rate=compute_rate(summary_meta, summary_denom),
                    none_rate=compute_rate(summary_none, summary_denom),
                ),
                date_source_mix=DateSourceMixStats(
                    jsonld=date_jsonld,
                    html_meta=date_html_meta,
                    feed=date_feed,
                    warc_date=date_warc_date,
                    first_seen=date_first_seen,
                    jsonld_rate=compute_rate(date_jsonld, date_denom),
                    html_meta_rate=compute_rate(date_html_meta, date_denom),
                    feed_rate=compute_rate(date_feed, date_denom),
                    warc_date_rate=compute_rate(date_warc_date, date_denom),
                    first_seen_rate=compute_rate(date_first_seen, date_denom),
                ),
                degraded=degraded,
                degraded_reasons=degraded_reasons,
            )
        )

    return publishers


def _collect_feeds(cur: psycopg.Cursor[Any]) -> FeedHealthSummary:
    cur.execute(
        """
        SELECT
            COUNT(*)::bigint AS total,
            COUNT(*) FILTER (WHERE NOT disabled)::bigint AS enabled,
            COUNT(*) FILTER (WHERE disabled)::bigint AS disabled,
            COUNT(*) FILTER (WHERE NOT disabled AND is_stale)::bigint AS stale
        FROM ctl.feed_poll_state;
        """
    )
    row = cur.fetchone()
    if row is None:
        return FeedHealthSummary(total=0, enabled=0, disabled=0, stale=0, stale_ratio=0.0)
    total = int(row[0])
    enabled = int(row[1])
    disabled = int(row[2])
    stale = int(row[3])
    stale_ratio = (stale / enabled) if enabled > 0 else 0.0
    return FeedHealthSummary(
        total=total,
        enabled=enabled,
        disabled=disabled,
        stale=stale,
        stale_ratio=stale_ratio,
    )


def _collect_queue_depths(
    settings: Settings,
    sqs_client: Any | None,
) -> list[QueueDepthStats]:
    queue_specs: list[tuple[str, bool]] = []
    for queue_name in settings.all_queues:
        queue_specs.append((queue_name, False))
        queue_specs.append((f"{queue_name}-dlq", True))

    client = sqs_client
    init_error: str | None = None
    if client is None:
        try:
            client = create_sqs_client(settings)
        except Exception as exc:  # pragma: no cover - defensive fallback
            init_error = str(exc)

    depths: list[QueueDepthStats] = []
    for queue_name, is_dlq in queue_specs:
        if client is None:
            depths.append(
                QueueDepthStats(
                    name=queue_name,
                    is_dlq=is_dlq,
                    visible=0,
                    not_visible=0,
                    delayed=0,
                    total=0,
                    error=init_error or "SQS client unavailable",
                )
            )
            continue

        try:
            url_resp = client.get_queue_url(QueueName=queue_name)
            queue_url = url_resp["QueueUrl"]
            attrs_resp = client.get_queue_attributes(
                QueueUrl=queue_url,
                AttributeNames=[
                    "ApproximateNumberOfMessages",
                    "ApproximateNumberOfMessagesNotVisible",
                    "ApproximateNumberOfMessagesDelayed",
                ],
            )
            attrs = attrs_resp.get("Attributes", {})
            visible = int(attrs.get("ApproximateNumberOfMessages", 0))
            not_visible = int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0))
            delayed = int(attrs.get("ApproximateNumberOfMessagesDelayed", 0))
            depths.append(
                QueueDepthStats(
                    name=queue_name,
                    is_dlq=is_dlq,
                    visible=visible,
                    not_visible=not_visible,
                    delayed=delayed,
                    total=visible + not_visible + delayed,
                )
            )
        except Exception as exc:
            depths.append(
                QueueDepthStats(
                    name=queue_name,
                    is_dlq=is_dlq,
                    visible=0,
                    not_visible=0,
                    delayed=0,
                    total=0,
                    error=str(exc),
                )
            )

    return depths


def collect_stats(
    conn: psycopg.Connection[Any],
    *,
    sqs_client: Any | None = None,
    settings: Settings | None = None,
    now: datetime | None = None,
    freshness_window_hours: int = 24,
) -> StatsResponse:
    """Collect all D18 observability metrics for `GET /v1/stats`."""
    if freshness_window_hours < 1 or freshness_window_hours > 24:
        raise ValueError("freshness_window_hours must be between 1 and 24")
    cfg = settings or get_settings()
    ref_now = coerce_utc_datetime(now, field_name="now") if now is not None else datetime.now(UTC)
    window_start_24h = ref_now - timedelta(hours=24)
    freshness_window_start = ref_now - timedelta(hours=freshness_window_hours)
    ref_day = ref_now.date()
    reasons_since_day = ref_day - timedelta(days=1)

    with conn.transaction(), conn.cursor() as cur:
        freshness = _collect_freshness(cur, window_start=freshness_window_start)
        volumes = _collect_volumes(cur)
        reasons = _collect_reasons(cur, since_day=reasons_since_day)
        lake = _collect_lake(cur)
        reconciliation = _collect_reconciliation(cur, window_start=window_start_24h)
        publishers = _collect_publishers(cur, ref_day=ref_day)
        feeds = _collect_feeds(cur)

    queues = _collect_queue_depths(cfg, sqs_client)

    return StatsResponse(
        generated_at=ref_now,
        freshness=freshness,
        volumes=volumes,
        reasons=reasons,
        queues=queues,
        lake=lake,
        reconciliation=reconciliation,
        publishers=publishers,
        feeds=feeds,
    )


__all__ = [
    "DISCOVERY_SLO_TARGET_SECONDS",
    "MAX_MEDIAN_DROP_POINTS",
    "MIN_EXTRACTION_SUCCESS_RATE",
    "PIPELINE_SLO_TARGET_SECONDS",
    "DateSourceMixStats",
    "FeedHealthSummary",
    "FreshnessStats",
    "LakeStats",
    "LakeTableHealth",
    "PathLangVolume",
    "PublisherQualityStats",
    "QueueDepthStats",
    "ReasonCountItem",
    "ReconciliationStats",
    "StatsResponse",
    "SummaryCoverageStats",
    "TieoutHourStats",
    "VolumeStats",
    "collect_stats",
    "compute_rate",
    "evaluate_publisher_degraded",
]
