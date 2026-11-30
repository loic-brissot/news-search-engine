"""Unified CLI entrypoint for the single NSE container image (D6)."""

from __future__ import annotations

import argparse
import logging
import sys

from nse.admin.cli import main as admin_main
from nse.api.app import main as api_main
from nse.backfill.cli import main as backfill_main
from nse.db.migrate import main as migrate_main
from nse.lake.committer import main as lake_committer_main
from nse.local_stack import main as local_stack_main
from nse.workers.article_fetcher import main as article_fetcher_main
from nse.workers.feed_poller import main as feed_poller_main
from nse.workers.indexer import main as indexer_main
from nse.workers.processor import main as processor_main

PLANNED_ROLES: tuple[str, ...] = ()


def main(argv: list[str] | None = None) -> int:
    """Dispatch container/CLI invocations by service role."""
    parser = argparse.ArgumentParser(
        prog="nse",
        description="News Search Engine service launcher.",
    )
    parser.add_argument(
        "role",
        choices=[
            "migrate",
            "bootstrap",
            "api",
            "feed-poller",
            "article-fetcher",
            "processor",
            "indexer",
            "lake-committer",
            "admin",
            "backfill",
            *PLANNED_ROLES,
        ],
        help="Service role to run.",
    )
    parser.add_argument(
        "role_args",
        nargs=argparse.REMAINDER,
        help="Additional arguments forwarded to the role.",
    )
    args = parser.parse_args(argv)

    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
            stream=sys.stderr,
        )

    if args.role == "migrate":
        return migrate_main(args.role_args)
    if args.role == "bootstrap":
        return local_stack_main()
    if args.role == "api":
        return api_main(args.role_args)
    if args.role == "feed-poller":
        return feed_poller_main(args.role_args)
    if args.role == "article-fetcher":
        return article_fetcher_main(args.role_args)
    if args.role == "processor":
        return processor_main(args.role_args)
    if args.role == "indexer":
        return indexer_main(args.role_args)
    if args.role == "lake-committer":
        return lake_committer_main(args.role_args)
    if args.role == "admin":
        return admin_main(args.role_args)
    if args.role == "backfill":
        return backfill_main(args.role_args)

    print(
        f"Service role {args.role!r} is registered in the unified image entrypoint "
        "but has not been implemented yet.",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    sys.exit(main())
