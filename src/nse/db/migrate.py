"""Idempotent numbered SQL migration runner."""

from __future__ import annotations

import argparse
import hashlib
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from nse.config import get_settings

MIGRATION_FILENAME_RE = re.compile(r"^(\d{4})_([a-z0-9_]+)\.sql$")
DEFAULT_MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
ADVISORY_LOCK_KEY = 782_001_001  # stable 32-bit lock key for nse migrations


@dataclass(frozen=True)
class Migration:
    """A single numbered SQL migration file."""

    version: str
    name: str
    path: Path
    sql: str
    checksum: str

    @property
    def filename(self) -> str:
        return self.path.name


def discover_migrations(migrations_dir: Path | None = None) -> list[Migration]:
    """Discover and validate numbered SQL migration files sorted by version."""
    directory = migrations_dir or DEFAULT_MIGRATIONS_DIR
    if not directory.is_dir():
        raise FileNotFoundError(f"Migrations directory does not exist: {directory}")

    migrations: list[Migration] = []
    seen_versions: set[str] = set()

    for path in sorted(directory.glob("*.sql")):
        match = MIGRATION_FILENAME_RE.match(path.name)
        if not match:
            raise ValueError(
                f"Invalid migration filename {path.name!r}; expected NNNN_description.sql"
            )
        version, name = match.group(1), match.group(2)
        if version in seen_versions:
            raise ValueError(f"Duplicate migration version {version!r} in {directory}")
        seen_versions.add(version)

        sql_text = path.read_text(encoding="utf-8")
        checksum = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()
        migrations.append(
            Migration(
                version=version,
                name=name,
                path=path,
                sql=sql_text,
                checksum=checksum,
            )
        )

    migrations.sort(key=lambda m: int(m.version))
    return migrations


def _ensure_tracking_table(conn: psycopg.Connection[Any]) -> None:
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS ctl;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS ctl.schema_migrations (
                version TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                checksum TEXT NOT NULL,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            """
        )


def apply_migrations(
    conn: psycopg.Connection[Any],
    migrations_dir: Path | None = None,
) -> list[str]:
    """Apply pending numbered SQL migrations idempotently.

    Returns the ordered list of newly applied migration filenames.
    Running this function again when all migrations are already applied is a no-op
    and returns an empty list.
    """
    migrations = discover_migrations(migrations_dir)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s);", (ADVISORY_LOCK_KEY,))

    try:
        _ensure_tracking_table(conn)

        with conn.transaction(), conn.cursor() as cur:
            cur.execute("SELECT version, checksum FROM ctl.schema_migrations;")
            applied_checksums: dict[str, str] = {str(row[0]): str(row[1]) for row in cur.fetchall()}

        newly_applied: list[str] = []
        for migration in migrations:
            existing_checksum = applied_checksums.get(migration.version)
            if existing_checksum is not None:
                if existing_checksum != migration.checksum:
                    raise RuntimeError(
                        f"Checksum mismatch for already-applied migration {migration.filename}: "
                        f"expected {existing_checksum}, got {migration.checksum}"
                    )
                continue

            with conn.transaction(), conn.cursor() as cur:
                cur.execute(migration.sql.encode("utf-8"))
                cur.execute(
                    """
                    INSERT INTO ctl.schema_migrations (version, name, checksum)
                    VALUES (%s, %s, %s);
                    """,
                    (migration.version, migration.name, migration.checksum),
                )
            newly_applied.append(migration.filename)

        return newly_applied
    finally:
        if not conn.closed:
            with conn.transaction(), conn.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%s);", (ADVISORY_LOCK_KEY,))


def migrate_database(
    database_url: str | None = None,
    migrations_dir: Path | None = None,
) -> list[str]:
    """Connect to Postgres and apply all pending numbered SQL migrations."""
    url = database_url or get_settings().database_url
    with psycopg.connect(url) as conn:
        return apply_migrations(conn, migrations_dir=migrations_dir)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for applying SQL migrations."""
    parser = argparse.ArgumentParser(description="Apply numbered SQL migrations to Postgres.")
    parser.add_argument(
        "--database-url",
        default=None,
        help="Postgres connection URL (defaults to NSE_DATABASE_URL).",
    )
    parser.add_argument(
        "--migrations-dir",
        type=Path,
        default=None,
        help="Optional override directory containing NNNN_*.sql files.",
    )
    args = parser.parse_args(argv)

    applied = migrate_database(
        database_url=args.database_url,
        migrations_dir=args.migrations_dir,
    )
    if applied:
        print(f"Applied {len(applied)} migration(s): {', '.join(applied)}")
    else:
        print("Database schema is up to date (0 migrations applied).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
