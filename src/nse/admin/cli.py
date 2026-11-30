"""`nse-admin` CLI entrypoint for operational and administrative tasks (D16, TASK-11)."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from typing import Any

import psycopg

from nse.admin.apikeys import ApiKeyRecord, create_api_key, list_api_keys, revoke_api_key
from nse.config import get_settings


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
    return parser


def main(argv: list[str] | None = None) -> int:
    """Run the `nse-admin` CLI."""
    parser = build_parser()
    args = parser.parse_args(argv)
    handler: Callable[[argparse.Namespace], int] = args.handler
    try:
        return handler(args)
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
