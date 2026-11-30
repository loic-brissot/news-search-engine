"""CLI script for validating `seeds/publishers.yaml` against live RSS/Atom feeds (TASK-20)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from nse.config import DEFAULT_USER_AGENT
from nse.seed_validation import MIN_HOST_SPACING_SECONDS, validate_seeds
from nse.seeds import load_seed_config


def build_parser() -> argparse.ArgumentParser:
    """Build argument parser for seed validation."""
    parser = argparse.ArgumentParser(
        prog="validate_seeds",
        description="Validate seed invariants and fetch/parse every configured feed politely.",
    )
    parser.add_argument(
        "--seeds-dir",
        type=Path,
        default=None,
        help="Path to the seeds directory (defaults to configured NSE_SEEDS_DIR).",
    )
    parser.add_argument(
        "--user-agent",
        default=DEFAULT_USER_AGENT,
        help="User-Agent header sent for feed requests (defaults to D5 user agent).",
    )
    parser.add_argument(
        "--min-spacing",
        type=float,
        default=MIN_HOST_SPACING_SECONDS,
        help="Minimum seconds between request starts to the same host (default: 5.0).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=20.0,
        help="Per-request HTTP timeout in seconds (default: 20.0).",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=16,
        help="Maximum concurrent worker threads across distinct hosts (default: 16).",
    )
    parser.add_argument(
        "--allow-bozo",
        action="store_true",
        help="Allow feeds with feedparser bozo=True as long as entries parse cleanly.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=None,
        help="Optional path to write full JSON validation results.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run seed invariant and live feed validation."""
    parser = build_parser()
    args = parser.parse_args(argv)

    seed_config = load_seed_config(args.seeds_dir)
    report = validate_seeds(
        seed_config,
        user_agent=args.user_agent,
        min_host_spacing_seconds=args.min_spacing,
        timeout_seconds=args.timeout,
        max_workers=args.max_workers,
        allow_bozo=args.allow_bozo,
    )

    print(report.format_text())
    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(
            json.dumps(report.to_dict(), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        print(f"Wrote JSON report to {args.json_out}")

    return 0 if report.all_passed else 1


if __name__ == "__main__":
    sys.exit(main())
