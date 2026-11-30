"""Unified CLI entrypoint for the single NSE container image (D6)."""

from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import FrameType
from typing import Any

import psycopg

import nse
from nse.admin.cli import main as admin_main
from nse.config import get_settings
from nse.db.migrate import main as migrate_main
from nse.local_stack import main as local_stack_main
from nse.workers.feed_poller import main as feed_poller_main
from nse.workers.indexer import main as indexer_main
from nse.workers.processor import main as processor_main

PLANNED_ROLES = (
    "article-fetcher",
    "lake-committer",
    "backfill",
)


def _check_database(database_url: str) -> tuple[bool, str | None]:
    try:
        with psycopg.connect(database_url, connect_timeout=3) as conn, conn.cursor() as cur:
            cur.execute("SELECT 1;")
            cur.fetchone()
        return True, None
    except Exception as exc:
        return False, str(exc)


def _serve_api(host: str, port: int, database_url: str) -> int:
    """Run a minimal HTTP health endpoint until the FastAPI app is built."""

    class _HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if self.path != "/healthz":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not_found"})
                return
            db_ok, db_error = _check_database(database_url)
            status = HTTPStatus.OK if db_ok else HTTPStatus.SERVICE_UNAVAILABLE
            payload: dict[str, Any] = {
                "status": "ok" if db_ok else "degraded",
                "service": "api",
                "version": nse.__version__,
                "database": "ok" if db_ok else db_error,
            }
            self._send_json(status, payload)

        def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
            body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            sys.stderr.write(f"[api] {format % args}\n")

    server = ThreadingHTTPServer((host, port), _HealthHandler)

    def _handle_shutdown(_signum: int, _frame: FrameType | None) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_shutdown)
    signal.signal(signal.SIGINT, _handle_shutdown)

    print(f"NSE API service listening on http://{host}:{port} (version {nse.__version__})")
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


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
            "processor",
            "indexer",
            "admin",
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

    if args.role == "migrate":
        return migrate_main(args.role_args)
    if args.role == "bootstrap":
        return local_stack_main()
    if args.role == "api":
        settings = get_settings()
        return _serve_api(settings.api_host, settings.api_port, settings.database_url)
    if args.role == "feed-poller":
        return feed_poller_main(args.role_args)
    if args.role == "processor":
        return processor_main(args.role_args)
    if args.role == "indexer":
        return indexer_main(args.role_args)
    if args.role == "admin":
        return admin_main(args.role_args)

    print(
        f"Service role {args.role!r} is registered in the unified image entrypoint "
        "but has not been implemented yet.",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    sys.exit(main())
