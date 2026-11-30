"""CLI entrypoint for `nse backfill` (D3, TASK-40, TASK-41)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable

import httpx
import psycopg

from nse.backfill.ledger import DEFAULT_BACKFILL_LEASE_SECONDS
from nse.backfill.prepare import prepare_backfill
from nse.backfill.runner import run_backfill
from nse.config import get_settings
from nse.local_stack import create_s3_client


def _resolve_database_url(database_url: str | None) -> str:
    if database_url is not None:
        normalized = database_url.strip()
        if not normalized:
            raise ValueError("--database-url must be a non-empty string.")
        return normalized
    return get_settings().database_url


def _handle_prepare(args: argparse.Namespace) -> int:
    if args.days < 1:
        raise ValueError(f"--days must be >= 1, got {args.days!r}")

    settings = get_settings()
    database_url = _resolve_database_url(getattr(args, "database_url", None))
    with psycopg.connect(database_url) as conn:
        result = prepare_backfill(
            conn,
            days=args.days,
            settings=settings,
        )

    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        print(
            f"Backfill prepare ({result.start_day.isoformat()}..{result.end_day.isoformat()}): "
            f"warcs_discovered={result.warcs_discovered} "
            f"warcs_inserted={result.warcs_inserted} "
            f"warcs_existing={result.warcs_existing} "
            f"hosts_resolved={result.hosts_resolved} "
            f"hosts_tdm_reserved={result.hosts_tdm_reserved}"
        )
    return 0


def _handle_run(args: argparse.Namespace) -> int:
    if args.max_warcs is not None and args.max_warcs < 1:
        raise ValueError(f"--max-warcs must be >= 1, got {args.max_warcs!r}")
    if args.lease_seconds < 1:
        raise ValueError(f"--lease-seconds must be >= 1, got {args.lease_seconds!r}")

    settings = get_settings()
    database_url = _resolve_database_url(getattr(args, "database_url", None))
    s3_client = create_s3_client(settings)
    with psycopg.connect(database_url) as conn:
        result = run_backfill(
            conn,
            s3_client,
            settings=settings,
            max_warcs=args.max_warcs,
            lease_seconds=args.lease_seconds,
        )

    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        print(
            f"Backfill run: warcs_processed={result.warcs_processed} "
            f"warcs_succeeded={result.warcs_succeeded} "
            f"warcs_failed={result.warcs_failed} "
            f"records_read={result.records_read} "
            f"records_matched={result.records_matched} "
            f"records_staged={result.records_staged} "
            f"records_filtered={result.records_filtered} "
            f"records_invalid={result.records_invalid}"
        )
    return 1 if result.warcs_failed > 0 and result.warcs_succeeded == 0 else 0


def build_parser() -> argparse.ArgumentParser:
    """Build the `nse backfill` CLI argument parser."""
    db_parent = argparse.ArgumentParser(add_help=False)
    db_parent.add_argument(
        "--database-url",
        default=argparse.SUPPRESS,
        help="Postgres connection URL (defaults to NSE_DATABASE_URL).",
    )

    parser = argparse.ArgumentParser(
        prog="nse backfill",
        description="CC-NEWS historical backfill commands (D3).",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Postgres connection URL (defaults to NSE_DATABASE_URL).",
    )
    subparsers = parser.add_subparsers(dest="backfill_command", required=True)

    prepare_parser = subparsers.add_parser(
        "prepare",
        parents=[db_parent],
        help="Populate ctl.backfill_ledger and pre-resolve seed host policies.",
    )
    prepare_parser.add_argument(
        "--days",
        type=int,
        required=True,
        help="Number of most recent complete UTC days of CC-NEWS to prepare.",
    )
    prepare_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    prepare_parser.set_defaults(handler=_handle_prepare)

    run_parser = subparsers.add_parser(
        "run",
        parents=[db_parent],
        help="Stream pending/expired WARCs from ctl.backfill_ledger and stage snapshots.",
    )
    run_parser.add_argument(
        "--max-warcs",
        type=int,
        default=None,
        help="Optional cap on the number of WARC files to process in this run.",
    )
    run_parser.add_argument(
        "--lease-seconds",
        type=int,
        default=DEFAULT_BACKFILL_LEASE_SECONDS,
        help=(
            "Lease duration in seconds when claiming a WARC from ctl.backfill_ledger "
            f"(default: {DEFAULT_BACKFILL_LEASE_SECONDS})."
        ),
    )
    run_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    run_parser.set_defaults(handler=_handle_run)

    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the `nse backfill` CLI."""
    parser = build_parser()
    args = parser.parse_args(argv)
    handler: Callable[[argparse.Namespace], int] = args.handler
    try:
        return handler(args)
    except (ValueError, httpx.HTTPError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
