"""Query week-to-date AWS spend via Cost Explorer and compare against the $20/week ceiling."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"
COST_EXPLORER_REGION = "us-east-1"
PROJECT_TAG_KEY = "project"
PROJECT_TAG_VALUE = "news-search-engine"
WEEKLY_CEILING_USD = 20.0


@dataclass(frozen=True, slots=True)
class CostSummary:
    """Aggregated week-to-date AWS cost summary."""

    week_start: date
    end_inclusive: date
    elapsed_days: int
    by_service: dict[str, float]
    total_wtd_usd: float
    projected_7d_usd: float
    weekly_ceiling_usd: float
    used_tag_filter: bool
    fallback_notice: str | None = None


def ensure_aws_profile(env: dict[str, str] | None = None) -> str:
    """Enforce `AWS_PROFILE=news-search-engine-mfa` and return it."""
    target_env = os.environ if env is None else env
    profile = target_env.get("AWS_PROFILE", "")
    if not profile:
        target_env["AWS_PROFILE"] = REQUIRED_PROFILE
        return REQUIRED_PROFILE
    if profile != REQUIRED_PROFILE:
        raise RuntimeError(f"AWS_PROFILE must be '{REQUIRED_PROFILE}' (got '{profile}').")
    return profile


def week_to_date_window(today: date | None = None) -> tuple[date, date, int]:
    """Return `(week_start_monday, end_exclusive_tomorrow, elapsed_days)` in UTC."""
    ref_day = today or datetime.now(UTC).date()
    week_start = ref_day - timedelta(days=ref_day.weekday())
    end_exclusive = ref_day + timedelta(days=1)
    elapsed_days = (ref_day - week_start).days + 1
    return week_start, end_exclusive, elapsed_days


def aggregate_service_costs(response: dict[str, Any]) -> dict[str, float]:
    """Sum `UnblendedCost` by AWS service across all days in a Cost Explorer response."""
    totals: dict[str, float] = {}
    for day_result in response.get("ResultsByTime", []):
        for group in day_result.get("Groups", []):
            keys = group.get("Keys") or ["Unknown"]
            service_name = str(keys[0])
            amount_str = group.get("Metrics", {}).get("UnblendedCost", {}).get("Amount", "0")
            amount = float(amount_str)
            if amount == 0.0 and service_name not in totals:
                continue
            totals[service_name] = totals.get(service_name, 0.0) + amount
    return dict(sorted(totals.items(), key=lambda kv: (-kv[1], kv[0])))


def query_week_to_date_cost(
    ce_client: Any,
    *,
    today: date | None = None,
    weekly_ceiling_usd: float = WEEKLY_CEILING_USD,
) -> CostSummary:
    """Query WTD spend filtered by `project=news-search-engine`, falling back gracefully."""
    week_start, end_exclusive, elapsed_days = week_to_date_window(today)
    end_inclusive = end_exclusive - timedelta(days=1)

    base_kwargs: dict[str, Any] = {
        "TimePeriod": {
            "Start": week_start.isoformat(),
            "End": end_exclusive.isoformat(),
        },
        "Granularity": "DAILY",
        "Metrics": ["UnblendedCost"],
        "GroupBy": [{"Type": "DIMENSION", "Key": "SERVICE"}],
    }

    tagged_kwargs = {
        **base_kwargs,
        "Filter": {
            "Tags": {
                "Key": PROJECT_TAG_KEY,
                "Values": [PROJECT_TAG_VALUE],
            }
        },
    }

    used_tag_filter = True
    fallback_notice: str | None = None
    by_service: dict[str, float] = {}

    try:
        tagged_resp = ce_client.get_cost_and_usage(**tagged_kwargs)
        by_service = aggregate_service_costs(tagged_resp)
        tagged_total = sum(by_service.values())
    except ClientError as exc:
        tagged_total = 0.0
        used_tag_filter = False
        err_code = exc.response.get("Error", {}).get("Code")
        fallback_notice = (
            f"Tag-filtered Cost Explorer query failed ({err_code}); "
            "showing account-level week-to-date spend instead. Activate cost allocation tag "
            f"'{PROJECT_TAG_KEY}' in AWS Billing & Cost Management."
        )

    if used_tag_filter and tagged_total == 0.0:
        untagged_resp = ce_client.get_cost_and_usage(**base_kwargs)
        untagged_by_service = aggregate_service_costs(untagged_resp)
        untagged_total = sum(untagged_by_service.values())
        if untagged_total > 0.0:
            used_tag_filter = False
            by_service = untagged_by_service
            fallback_notice = (
                f"Tag '{PROJECT_TAG_KEY}={PROJECT_TAG_VALUE}' returned $0.00 while account spend "
                f"is ${untagged_total:.2f} (the cost allocation tag may not be activated in AWS "
                "Billing yet). Showing account-level week-to-date spend."
            )
    elif not used_tag_filter:
        untagged_resp = ce_client.get_cost_and_usage(**base_kwargs)
        by_service = aggregate_service_costs(untagged_resp)

    total_wtd = sum(by_service.values())
    projected_7d = (total_wtd / elapsed_days) * 7.0

    return CostSummary(
        week_start=week_start,
        end_inclusive=end_inclusive,
        elapsed_days=elapsed_days,
        by_service=by_service,
        total_wtd_usd=total_wtd,
        projected_7d_usd=projected_7d,
        weekly_ceiling_usd=weekly_ceiling_usd,
        used_tag_filter=used_tag_filter,
        fallback_notice=fallback_notice,
    )


def format_cost_report(summary: CostSummary) -> str:
    """Format a human-readable WTD cost and $20/week ceiling comparison report."""
    lines: list[str] = []
    scope = (
        f"tag {PROJECT_TAG_KEY}={PROJECT_TAG_VALUE}"
        if summary.used_tag_filter
        else "account-level fallback"
    )
    lines.append(
        f"AWS Week-To-Date Spend ({summary.week_start.isoformat()} to "
        f"{summary.end_inclusive.isoformat()}, day {summary.elapsed_days}/7, {scope}):"
    )
    if summary.fallback_notice:
        lines.append(f"NOTE: {summary.fallback_notice}")

    if summary.by_service:
        lines.append("")
        for service, amount in summary.by_service.items():
            lines.append(f"  {service:<42} ${amount:>8.2f}")
    else:
        lines.append("  (No recorded spend in this period)")

    pct_wtd = (summary.total_wtd_usd / summary.weekly_ceiling_usd) * 100.0
    pct_proj = (summary.projected_7d_usd / summary.weekly_ceiling_usd) * 100.0
    status = (
        "WITHIN BUDGET" if summary.projected_7d_usd <= summary.weekly_ceiling_usd else "OVER BUDGET"
    )

    lines.append("")
    lines.append(
        f"Total WTD spend:    ${summary.total_wtd_usd:.2f} "
        f"({pct_wtd:.1f}% of ${summary.weekly_ceiling_usd:.2f}/week ceiling)"
    )
    lines.append(
        f"Projected 7d pace:  ${summary.projected_7d_usd:.2f} "
        f"({pct_proj:.1f}% of ${summary.weekly_ceiling_usd:.2f}/week ceiling) -> {status}"
    )
    return "\n".join(lines)


def run_cost(*, session: boto3.Session | None = None) -> int:
    """Verify MFA session, query Cost Explorer, and print the WTD cost report."""
    auth_proc = subprocess.run(["bash", str(SCRIPTS_DIR / "check_aws_auth.sh")], cwd=REPO_ROOT)
    if auth_proc.returncode != 0:
        return auth_proc.returncode

    try:
        profile = ensure_aws_profile()
        active_session = session or boto3.Session(profile_name=profile, region_name=AWS_REGION)
        ce_client = active_session.client("ce", region_name=COST_EXPLORER_REGION)
        summary = query_week_to_date_cost(ce_client)
    except (RuntimeError, ClientError, BotoCoreError) as exc:
        print(f"ERROR: Failed to query AWS Cost Explorer: {exc}", file=sys.stderr)
        return 1

    print(format_cost_report(summary))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Report week-to-date AWS spend against the $20/week ceiling."
    )
    parser.parse_args(argv)
    return run_cost()


if __name__ == "__main__":
    raise SystemExit(main())
