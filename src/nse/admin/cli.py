"""`nse-admin` CLI entrypoint for operational and administrative tasks (D16, TASK-11)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from typing import Any

import psycopg

from nse.admin.apikeys import ApiKeyRecord, create_api_key, list_api_keys, revoke_api_key
from nse.admin.dlq import DLQ_QUEUE_CHOICES, run_dlq_redrive
from nse.admin.lake import run_lake_replay
from nse.admin.quarantine import run_quarantine_replay
from nse.admin.rebuild import run_rebuild_serve, run_restore_ctl
from nse.admin.takedown import run_takedown
from nse.config import get_settings
from nse.db.blocklist import BlocklistKind
from nse.lake.committer import LakeGapError


def _resolve_database_url(database_url: str | None) -> str:
    if database_url is not None:
        normalized = database_url.strip()
        if not normalized:
            raise ValueError("--database-url must be a non-empty string.")
        return normalized
    return get_settings().database_url


def _format_timestamp(value: Any) -> str:
    if value is None:
        return "-"
    return str(value.isoformat())


def _format_records_table(records: list[ApiKeyRecord]) -> str:
    headers = ("KEY_ID", "OWNER", "PREFIX", "STATUS", "CREATED_AT", "LAST_USED_AT", "REVOKED_AT")
    rows = [
        (
            r.key_id,
            r.owner,
            r.key_prefix,
            "active" if r.is_active else "revoked",
            _format_timestamp(r.created_at),
            _format_timestamp(r.last_used_at),
            _format_timestamp(r.revoked_at),
        )
        for r in records
    ]
    widths = [
        max(len(header), *(len(row[idx]) for row in rows)) for idx, header in enumerate(headers)
    ]
    header_line = "  ".join(header.ljust(widths[idx]) for idx, header in enumerate(headers))
    separator_line = "  ".join("-" * widths[idx] for idx in range(len(headers)))
    body_lines = [
        "  ".join(row[idx].ljust(widths[idx]) for idx in range(len(headers))) for row in rows
    ]
    return "\n".join([header_line, separator_line, *body_lines])


def _handle_apikey_create(args: argparse.Namespace) -> int:
    owner = str(args.owner).strip()
    if not owner:
        print("Error: --owner must be a non-empty string.", file=sys.stderr)
        return 2

    database_url = _resolve_database_url(args.database_url)
    with psycopg.connect(database_url) as conn:
        created = create_api_key(conn, owner=owner)

    if args.as_json:
        print(json.dumps(created.to_dict(), indent=2))
    else:
        print("Created API key (store this secret now; it will not be shown again):")
        print(f"  api_key:    {created.raw_key}")
        print(f"  key_id:     {created.record.key_id}")
        print(f"  owner:      {created.record.owner}")
        print(f"  key_prefix: {created.record.key_prefix}")
        print(f"  created_at: {created.record.created_at.isoformat()}")
    return 0


def _handle_apikey_revoke(args: argparse.Namespace) -> int:
    owner: str | None = args.owner
    key_id: str | None = args.key_id
    prefix: str | None = args.prefix

    if owner is None and key_id is None and prefix is None:
        print(
            "Error: at least one selector (--owner, --key-id, or --prefix) is required.",
            file=sys.stderr,
        )
        return 2

    try:
        database_url = _resolve_database_url(args.database_url)
        with psycopg.connect(database_url) as conn:
            revoked = revoke_api_key(
                conn,
                owner=owner,
                key_id=key_id,
                key_prefix=prefix,
            )
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2

    if not revoked:
        print("Error: no active API key matched the given selector(s).", file=sys.stderr)
        return 1

    if args.as_json:
        print(json.dumps({"revoked": [record.to_dict() for record in revoked]}, indent=2))
    else:
        print(f"Revoked {len(revoked)} API key(s):")
        for record in revoked:
            print(
                f"  {record.key_id}  owner={record.owner}  prefix={record.key_prefix}  "
                f"revoked_at={_format_timestamp(record.revoked_at)}"
            )
    return 0


def _handle_apikey_list(args: argparse.Namespace) -> int:
    owner: str | None = args.owner
    if owner is not None and not owner.strip():
        print("Error: --owner must be a non-empty string when provided.", file=sys.stderr)
        return 2

    database_url = _resolve_database_url(args.database_url)
    with psycopg.connect(database_url) as conn:
        records = list_api_keys(
            conn,
            owner=owner,
            include_revoked=not args.active_only,
        )

    if args.as_json:
        print(json.dumps({"keys": [record.to_dict() for record in records]}, indent=2))
    elif not records:
        print("No API keys found.")
    else:
        print(_format_records_table(records))
    return 0


def _register_apikey_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    db_parent: argparse.ArgumentParser,
) -> None:
    apikey_parser = subparsers.add_parser(
        "apikey",
        parents=[db_parent],
        help="Create, revoke, and list Bearer API keys in ctl.api_keys.",
    )
    apikey_subparsers = apikey_parser.add_subparsers(
        dest="apikey_command",
        required=True,
    )

    create_parser = apikey_subparsers.add_parser(
        "create",
        parents=[db_parent],
        help="Create a new API key and print the plaintext secret once.",
    )
    create_parser.add_argument(
        "--owner",
        required=True,
        help="Owner identifier associated with the API key.",
    )
    create_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    create_parser.set_defaults(handler=_handle_apikey_create)

    revoke_parser = apikey_subparsers.add_parser(
        "revoke",
        parents=[db_parent],
        help="Revoke active API key(s) matching the given selector(s).",
    )
    revoke_parser.add_argument(
        "--owner",
        default=None,
        help="Revoke active API key(s) owned by this owner.",
    )
    revoke_parser.add_argument(
        "--key-id",
        default=None,
        help="Revoke the active API key with this UUID.",
    )
    revoke_parser.add_argument(
        "--prefix",
        default=None,
        help="Revoke active API key(s) matching this display prefix (e.g. nse_abcd1234).",
    )
    revoke_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    revoke_parser.set_defaults(handler=_handle_apikey_revoke)

    list_parser = apikey_subparsers.add_parser(
        "list",
        parents=[db_parent],
        help="List API key metadata (never prints secrets or hashes).",
    )
    list_parser.add_argument(
        "--owner",
        default=None,
        help="Filter API keys by owner.",
    )
    list_parser.add_argument(
        "--active-only",
        action="store_true",
        help="Show only active (non-revoked) API keys.",
    )
    list_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    list_parser.set_defaults(handler=_handle_apikey_list)


def _handle_quarantine_replay(args: argparse.Namespace) -> int:
    database_url: str | None = getattr(args, "database_url", None)
    result = run_quarantine_replay(
        database_url=database_url,
        prefix=args.prefix,
        key=args.key,
        host=args.host,
        dt=args.dt,
        queue=args.queue,
        limit=args.limit,
        dry_run=args.dry_run,
    )
    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        mode = "DRY RUN " if result.dry_run else ""
        print(
            f"{mode}Quarantine replay ({result.bucket} -> {result.target_queue}): "
            f"inspected={result.inspected} replayed={result.replayed} "
            f"would_replay={result.would_replay} "
            f"skipped_blocked={result.skipped_blocked} "
            f"skipped_unreplayable={result.skipped_unreplayable}"
        )
    return 0


def _handle_dlq_redrive(args: argparse.Namespace) -> int:
    result = run_dlq_redrive(
        queue=args.queue,
        max_messages=args.max_messages,
        dry_run=args.dry_run,
    )
    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        mode = "DRY RUN " if result.dry_run else ""
        print(
            f"{mode}DLQ redrive ({result.dlq_queue} -> {result.source_queue}): "
            f"inspected={result.inspected} redriven={result.redriven} "
            f"would_redrive={result.would_redrive} "
            f"remaining_approximate={result.remaining_approximate}"
        )
    return 0


def _handle_lake_replay(args: argparse.Namespace) -> int:
    database_url: str | None = getattr(args, "database_url", None)
    result = run_lake_replay(
        hour=args.hour,
        database_url=database_url,
        dry_run=args.dry_run,
    )
    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        mode = "DRY RUN " if result.dry_run else ""
        if result.dry_run:
            print(
                f"{mode}Lake replay hour={result.hour.isoformat()}: "
                f"staged_written={result.staged_written_count} "
                f"staged_intended={result.staged_intended_count} "
                f"outcomes={result.outcome_count} "
                f"watermarks={result.watermarks_before}"
            )
        elif result.skipped_unfinished_intents:
            print(
                f"Lake replay deferred for hour={result.hour.isoformat()}: "
                f"staged_intended={result.staged_intended_count} unresolved intent(s) remain"
            )
        else:
            print(
                f"Lake replay hour={result.hour.isoformat()}: "
                f"tables={','.join(result.tables_committed)} "
                f"upserted={result.articles_upserted} deleted={result.articles_deleted} "
                f"bodies={result.bodies_appended} aliases={result.aliases_appended} "
                f"rejections={result.rejections_appended}"
            )
    return 0


def _handle_rebuild_serve(args: argparse.Namespace) -> int:
    database_url: str | None = getattr(args, "database_url", None)
    result = run_rebuild_serve(
        days=args.days,
        dry_run=args.dry_run,
        database_url=database_url,
    )
    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        mode = "DRY RUN " if result.dry_run else ""
        print(
            f"{mode}Rebuild serve.articles (cutoff={result.cutoff_day.isoformat()}): "
            f"scanned={result.silver_articles_scanned} "
            f"deduped={result.deduplicated_articles} "
            f"skipped_blocked={result.skipped_blocked} "
            f"rebuilt={result.rows_rebuilt} "
            f"body_fts={result.rows_with_body_fts}"
        )
    return 0


def _handle_restore_ctl(args: argparse.Namespace) -> int:
    database_url: str | None = getattr(args, "database_url", None)
    result = run_restore_ctl(
        key=args.key,
        dry_run=args.dry_run,
        database_url=database_url,
    )
    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        mode = "DRY RUN " if result.dry_run else ""
        print(
            f"{mode}Restore ctl from s3://{result.bucket}/{result.key}: "
            f"compressed={result.compressed_bytes}B "
            f"uncompressed={result.uncompressed_bytes}B "
            f"restored={result.restored}"
        )
    return 0


def _handle_takedown(args: argparse.Namespace) -> int:
    database_url: str | None = getattr(args, "database_url", None)
    kind: BlocklistKind
    if args.url is not None:
        kind = "url"
        target = str(args.url)
    else:
        kind = "host"
        target = str(args.host)

    result = run_takedown(
        kind=kind,
        target=target,
        reason=args.reason,
        dry_run=args.dry_run,
        database_url=database_url,
    )
    if args.as_json:
        print(json.dumps(result.to_dict(), indent=2))
    else:
        mode = "DRY RUN " if result.dry_run else ""
        print(
            f"{mode}Takedown ({result.kind}={result.normalized_value}): "
            f"matched={len(result.matched_article_ids)} "
            f"tombstones={len(result.tombstones_staged)} "
            f"bronze_deleted={len(result.bronze_keys_deleted)} "
            f"quarantine_deleted={len(result.quarantine_keys_deleted)} "
            f"staging_deleted={len(result.staging_keys_deleted)} "
            f"tombstones_kept={len(result.staging_tombstones_kept)}"
        )
    return 0


def _register_quarantine_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    db_parent: argparse.ArgumentParser,
) -> None:
    quarantine_parser = subparsers.add_parser(
        "quarantine",
        parents=[db_parent],
        help="Inspect and replay invalid items from S3 quarantine.",
    )
    quarantine_subparsers = quarantine_parser.add_subparsers(
        dest="quarantine_command",
        required=True,
    )
    replay_parser = quarantine_subparsers.add_parser(
        "replay",
        parents=[db_parent],
        help="Replay quarantined envelopes to SQS after verifying ctl.blocklist.",
    )
    replay_parser.add_argument(
        "--prefix",
        default=None,
        help="Explicit S3 key prefix under the quarantine bucket.",
    )
    replay_parser.add_argument(
        "--key",
        default=None,
        help="Single quarantine S3 object key (or s3:// URI) to replay.",
    )
    replay_parser.add_argument(
        "--host",
        default=None,
        help="Filter quarantine objects by normalized host.",
    )
    replay_parser.add_argument(
        "--dt",
        default=None,
        help="Filter quarantine objects by UTC date (YYYY-MM-DD).",
    )
    replay_parser.add_argument(
        "--queue",
        default=None,
        help="Target SQS queue name or alias (default: nse-process).",
    )
    replay_parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of quarantine objects to inspect.",
    )
    replay_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect and evaluate blocklist/replayability without sending SQS messages.",
    )
    replay_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    replay_parser.set_defaults(handler=_handle_quarantine_replay)


def _register_dlq_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    dlq_parser = subparsers.add_parser(
        "dlq",
        help="Inspect and redrive SQS dead-letter queues.",
    )
    dlq_subparsers = dlq_parser.add_subparsers(
        dest="dlq_command",
        required=True,
    )
    redrive_parser = dlq_subparsers.add_parser(
        "redrive",
        help="Redrive messages from a DLQ back to its source queue.",
    )
    redrive_parser.add_argument(
        "--queue",
        required=True,
        choices=list(DLQ_QUEUE_CHOICES),
        help="Source queue whose -dlq should be redriven.",
    )
    redrive_parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Maximum number of DLQ messages to inspect/redrive.",
    )
    redrive_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect DLQ messages without moving or deleting them.",
    )
    redrive_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    redrive_parser.set_defaults(handler=_handle_dlq_redrive)


def _register_lake_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    db_parent: argparse.ArgumentParser,
) -> None:
    lake_parser = subparsers.add_parser(
        "lake",
        parents=[db_parent],
        help="Inspect and replay silver Iceberg lake commits.",
    )
    lake_subparsers = lake_parser.add_subparsers(
        dest="lake_command",
        required=True,
    )
    replay_parser = lake_subparsers.add_parser(
        "replay",
        parents=[db_parent],
        help="Idempotently replay a closed UTC staging hour into silver Iceberg tables.",
    )
    replay_parser.add_argument(
        "--hour",
        required=True,
        help=(
            "Closed UTC hour to replay in ISO-8601 format "
            "(e.g. '2026-11-30T10:00:00Z' or '2026-11-30T10')."
        ),
    )
    replay_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Report staging/outcome counts and watermarks without writing Iceberg.",
    )
    replay_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    replay_parser.set_defaults(handler=_handle_lake_replay)


def _register_rebuild_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    db_parent: argparse.ArgumentParser,
) -> None:
    rebuild_parser = subparsers.add_parser(
        "rebuild",
        parents=[db_parent],
        help="Rebuild disposable serving projections from the silver lake.",
    )
    rebuild_subparsers = rebuild_parser.add_subparsers(
        dest="rebuild_command",
        required=True,
    )
    serve_parser = rebuild_subparsers.add_parser(
        "serve",
        parents=[db_parent],
        help="Truncate and rebuild serve.articles from silver.articles + silver.article_bodies.",
    )
    serve_parser.add_argument(
        "--days",
        type=int,
        default=None,
        help="Serving retention window in days (defaults to NSE_SERVE_RETENTION_DAYS, 30).",
    )
    serve_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect silver tables and report counts without modifying serve.articles.",
    )
    serve_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    serve_parser.set_defaults(handler=_handle_rebuild_serve)


def _register_restore_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    db_parent: argparse.ArgumentParser,
) -> None:
    restore_parser = subparsers.add_parser(
        "restore",
        parents=[db_parent],
        help="Restore Postgres state from S3 backups.",
    )
    restore_subparsers = restore_parser.add_subparsers(
        dest="restore_command",
        required=True,
    )
    ctl_parser = restore_subparsers.add_parser(
        "ctl",
        parents=[db_parent],
        help="Restore the ctl Postgres schema from the latest (or specified) S3 ctl-dumps/ dump.",
    )
    ctl_parser.add_argument(
        "--key",
        default=None,
        help="Optional S3 key (or s3:// URI) under the lake bucket; defaults to latest dump.",
    )
    ctl_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Download and validate the dump without applying it to Postgres.",
    )
    ctl_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    ctl_parser.set_defaults(handler=_handle_restore_ctl)


def _register_takedown_commands(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
    db_parent: argparse.ArgumentParser,
) -> None:
    takedown_parser = subparsers.add_parser(
        "takedown",
        parents=[db_parent],
        help="Take down a URL or host across ctl.blocklist, serve, Iceberg, and S3.",
    )
    target_group = takedown_parser.add_mutually_exclusive_group(required=True)
    target_group.add_argument(
        "--url",
        default=None,
        help="Target article URL to take down.",
    )
    target_group.add_argument(
        "--host",
        default=None,
        help="Target hostname to take down.",
    )
    takedown_parser.add_argument(
        "--reason",
        default="takedown",
        help="Audit reason stored in ctl.blocklist and tombstone snapshots (default: takedown).",
    )
    takedown_parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Report matched article_ids and S3 keys without mutating Postgres or S3.",
    )
    takedown_parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Emit machine-readable JSON output.",
    )
    takedown_parser.set_defaults(handler=_handle_takedown)


def build_parser() -> argparse.ArgumentParser:
    """Build the extensible `nse-admin` CLI argument parser."""
    db_parent = argparse.ArgumentParser(add_help=False)
    db_parent.add_argument(
        "--database-url",
        default=argparse.SUPPRESS,
        help="Postgres connection URL (defaults to NSE_DATABASE_URL).",
    )

    parser = argparse.ArgumentParser(
        prog="nse-admin",
        description="Administrative CLI for News Search Engine.",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="Postgres connection URL (defaults to NSE_DATABASE_URL).",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    _register_apikey_commands(subparsers, db_parent)
    _register_quarantine_commands(subparsers, db_parent)
    _register_dlq_commands(subparsers)
    _register_lake_commands(subparsers, db_parent)
    _register_rebuild_commands(subparsers, db_parent)
    _register_restore_commands(subparsers, db_parent)
    _register_takedown_commands(subparsers, db_parent)
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the `nse-admin` CLI."""
    parser = build_parser()
    args = parser.parse_args(argv)
    handler: Callable[[argparse.Namespace], int] = args.handler
    try:
        return handler(args)
    except (ValueError, LakeGapError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
