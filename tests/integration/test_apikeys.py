"""Integration tests for `nse-admin` CLI and `ctl.api_keys` against Postgres 16 (TASK-11)."""

from __future__ import annotations

import hashlib
import hmac
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
import pytest

import nse.cli as root_cli
from nse.admin import (
    cli as admin_cli,
)
from nse.admin import (
    create_api_key,
    extract_key_prefix,
    hash_api_key,
    list_api_keys,
    revoke_api_key,
    verify_api_key,
)
from nse.db.migrate import DEFAULT_MIGRATIONS_DIR, apply_migrations


def test_api_keys_migration_schema_and_indexes(pg_conn: psycopg.Connection[Any]) -> None:
    assert apply_migrations(pg_conn) == []

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute("SELECT version, name FROM ctl.schema_migrations WHERE version = '0006';")
        assert cur.fetchone() == ("0006", "api_keys")

        cur.execute(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_name = 'api_keys';
            """
        )
        assert cur.fetchall() == [("ctl", "api_keys")]

        cur.execute(
            """
            SELECT column_name, is_nullable = 'YES' AS nullable
            FROM information_schema.columns
            WHERE table_schema = 'ctl'
              AND table_name = 'api_keys'
            ORDER BY ordinal_position;
            """
        )
        assert cur.fetchall() == [
            ("key_id", False),
            ("owner", False),
            ("key_prefix", False),
            ("key_hash", False),
            ("created_at", False),
            ("revoked_at", True),
            ("last_used_at", True),
        ]

        cur.execute(
            """
            SELECT indexname
            FROM pg_indexes
            WHERE schemaname = 'ctl'
              AND tablename = 'api_keys'
            ORDER BY indexname;
            """
        )
        indexes = {str(row[0]) for row in cur.fetchall()}
        assert "idx_api_keys_owner" in indexes
        assert "idx_api_keys_prefix" in indexes


def test_cli_create_prints_key_once_and_stores_only_sha256_hash(
    db_url: str,
    pg_conn: psycopg.Connection[Any],
    capsys: pytest.CaptureFixture[str],
) -> None:
    # AC #1: `nse-admin apikey create --owner agent-demo` prints key once and stores only SHA-256.
    exit_code = admin_cli.main(
        ["--database-url", db_url, "apikey", "create", "--owner", "agent-demo", "--json"]
    )
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    raw_key = payload["api_key"]
    key_id = payload["key_id"]
    assert raw_key.startswith("nse_")
    assert payload["owner"] == "agent-demo"
    assert payload["key_prefix"] == extract_key_prefix(raw_key)
    assert payload["revoked_at"] is None
    assert payload["last_used_at"] is None

    expected_hash = hashlib.sha256(raw_key.encode("utf-8")).hexdigest()

    # Inspect ctl.api_keys directly: raw key MUST NOT appear in any column!
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT key_id, owner, key_prefix, key_hash, created_at, revoked_at, last_used_at
            FROM ctl.api_keys;
            """
        )
        rows = cur.fetchall()

    assert len(rows) == 1
    row = rows[0]
    assert row[0] == key_id
    assert row[1] == "agent-demo"
    assert row[2] == extract_key_prefix(raw_key)
    assert row[3] == expected_hash
    assert row[4] is not None
    assert row[5] is None
    assert row[6] is None
    assert all(raw_key not in str(col) for col in row)

    # `nse-admin apikey list` never prints raw key or hash (table and JSON).
    assert admin_cli.main(["--database-url", db_url, "apikey", "list"]) == 0
    table_output = capsys.readouterr().out
    assert key_id in table_output
    assert "agent-demo" in table_output
    assert extract_key_prefix(raw_key) in table_output
    assert raw_key not in table_output
    assert expected_hash not in table_output

    assert admin_cli.main(["--database-url", db_url, "apikey", "list", "--json"]) == 0
    json_output = capsys.readouterr().out
    assert raw_key not in json_output
    assert expected_hash not in json_output
    assert len(json.loads(json_output)["keys"]) == 1


def test_verify_updates_last_used_at_and_rejects_invalid_or_tampered_keys(
    pg_conn: psycopg.Connection[Any],
) -> None:
    t_create = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    t_use_1 = t_create + timedelta(minutes=5)
    t_use_2 = t_create + timedelta(minutes=15)

    created = create_api_key(pg_conn, owner="agent-verify", now=t_create)
    assert created.record.last_used_at is None

    # First authentication sets last_used_at from None -> t_use_1.
    auth_1 = verify_api_key(pg_conn, created.raw_key, now=t_use_1)
    assert auth_1 is not None
    assert auth_1.key_id == created.record.key_id
    assert auth_1.owner == "agent-verify"
    assert auth_1.last_used_at == t_use_1

    # Subsequent authentication advances last_used_at -> t_use_2.
    auth_2 = verify_api_key(pg_conn, created.raw_key, now=t_use_2)
    assert auth_2 is not None
    assert auth_2.last_used_at == t_use_2

    # Invalid / tampered keys fail and do NOT change last_used_at.
    tampered_same_prefix = created.raw_key[:-1] + ("A" if created.raw_key[-1] != "A" else "B")
    assert extract_key_prefix(tampered_same_prefix) == created.record.key_prefix
    assert verify_api_key(pg_conn, tampered_same_prefix, now=t_use_2 + timedelta(hours=1)) is None
    assert verify_api_key(pg_conn, "nse_unknown_prefix_completely_invalid") is None
    assert verify_api_key(pg_conn, "") is None
    assert verify_api_key(pg_conn, "Bearer " + created.raw_key) is None

    # Verify DB last_used_at remained t_use_2.
    listed = list_api_keys(pg_conn, owner="agent-verify")
    assert len(listed) == 1
    assert listed[0].last_used_at == t_use_2


def test_verify_constant_time_across_colliding_prefix_rows(
    pg_conn: psycopg.Connection[Any],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Insert two active keys with the exact same key_prefix to confirm every candidate is compared.
    created = create_api_key(pg_conn, owner="owner-a")
    decoy_raw = created.record.key_prefix + "_decoy_suffix_for_prefix_collision_test"
    decoy_hash = hash_api_key(decoy_raw)

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.api_keys (key_id, owner, key_prefix, key_hash)
            VALUES (%s, %s, %s, %s);
            """,
            (
                "22222222-2222-2222-2222-222222222222",
                "owner-b",
                created.record.key_prefix,
                decoy_hash,
            ),
        )

    calls: list[tuple[bytes, bytes]] = []
    real_compare = hmac.compare_digest

    def spy_compare_digest(a: Any, b: Any) -> bool:
        calls.append((a, b))
        return real_compare(a, b)

    monkeypatch.setattr(hmac, "compare_digest", spy_compare_digest)

    verified = verify_api_key(pg_conn, created.raw_key)
    assert verified is not None
    assert verified.key_id == created.record.key_id
    assert len(calls) == 2


def test_revoke_by_owner_and_key_id_immediately_invalidates_key(
    db_url: str,
    pg_conn: psycopg.Connection[Any],
    capsys: pytest.CaptureFixture[str],
) -> None:
    t_create = datetime(2026, 11, 30, 12, 0, 0, tzinfo=UTC)
    t_use = t_create + timedelta(minutes=1)
    t_after_revoke = t_create + timedelta(minutes=10)

    # 1. Revoke by --owner via CLI (`nse-admin apikey revoke --owner agent-demo`).
    k_owner = create_api_key(pg_conn, owner="agent-demo", now=t_create)
    verified = verify_api_key(pg_conn, k_owner.raw_key, now=t_use)
    assert verified is not None
    assert verified.last_used_at == t_use

    exit_code = admin_cli.main(
        ["--database-url", db_url, "apikey", "revoke", "--owner", "agent-demo"]
    )
    assert exit_code == 0
    revoke_stdout = capsys.readouterr().out
    assert "Revoked 1 API key(s):" in revoke_stdout
    assert k_owner.record.key_id in revoke_stdout

    # Immediately fails authentication and does NOT update last_used_at.
    assert verify_api_key(pg_conn, k_owner.raw_key, now=t_after_revoke) is None
    stored = list_api_keys(pg_conn, owner="agent-demo")
    assert len(stored) == 1
    assert stored[0].revoked_at is not None
    assert stored[0].last_used_at == t_use
    assert list_api_keys(pg_conn, owner="agent-demo", include_revoked=False) == []

    # Revoking again returns non-zero because no active key matches.
    assert (
        admin_cli.main(["--database-url", db_url, "apikey", "revoke", "--owner", "agent-demo"]) == 1
    )
    capsys.readouterr()

    # 2. Revoke a single key by --key-id while leaving a sibling key for the same owner active.
    k_keep = create_api_key(pg_conn, owner="multi-owner", now=t_create)
    k_drop = create_api_key(pg_conn, owner="multi-owner", now=t_create + timedelta(seconds=1))

    assert (
        admin_cli.main(
            ["--database-url", db_url, "apikey", "revoke", "--key-id", k_drop.record.key_id]
        )
        == 0
    )
    capsys.readouterr()

    assert verify_api_key(pg_conn, k_drop.raw_key) is None
    still_valid = verify_api_key(pg_conn, k_keep.raw_key)
    assert still_valid is not None
    assert still_valid.key_id == k_keep.record.key_id

    # 3. Revoke by prefix via library helper.
    revoked_by_prefix = revoke_api_key(pg_conn, key_prefix=k_keep.record.key_prefix)
    assert [r.key_id for r in revoked_by_prefix] == [k_keep.record.key_id]
    assert verify_api_key(pg_conn, k_keep.raw_key) is None


def test_nse_admin_console_script_and_unified_cli_work_end_to_end(
    db_url: str,
    pg_conn: psycopg.Connection[Any],
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Invoke the installed `nse-admin` CLI via module execution as a subprocess.
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "nse.admin.cli",
            "--database-url",
            db_url,
            "apikey",
            "create",
            "--owner",
            "cli-e2e",
            "--json",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stderr
    created_payload = json.loads(proc.stdout)
    raw_key = created_payload["api_key"]
    assert verify_api_key(pg_conn, raw_key) is not None

    # Invoke via unified `nse admin ...` role entrypoint.
    assert (
        root_cli.main(["admin", "--database-url", db_url, "apikey", "list", "--active-only"]) == 0
    )
    out = capsys.readouterr().out
    assert "cli-e2e" in out
    assert raw_key not in out


def test_dropping_and_recreating_serve_schema_preserves_ctl_api_keys(
    pg_conn: psycopg.Connection[Any],
) -> None:
    """AC #5 (Invariant 5): rebuilding/dropping `serve` never touches `ctl.api_keys`."""
    created = create_api_key(pg_conn, owner="invariant-5-owner")
    t_after_drop = datetime(2026, 11, 30, 18, 0, 0, tzinfo=UTC)

    try:
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute("DROP SCHEMA serve CASCADE;")
            cur.execute("CREATE SCHEMA serve;")

        # Confirm serve.articles was indeed dropped.
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*)
                FROM information_schema.tables
                WHERE table_schema = 'serve'
                  AND table_name = 'articles';
                """
            )
            assert cur.fetchone() == (0,)

        # Confirm ctl.api_keys is completely intact and authentication still succeeds.
        keys = list_api_keys(pg_conn, owner="invariant-5-owner")
        assert len(keys) == 1
        assert keys[0].key_id == created.record.key_id

        verified = verify_api_key(pg_conn, created.raw_key, now=t_after_drop)
        assert verified is not None
        assert verified.key_id == created.record.key_id
        assert verified.owner == "invariant-5-owner"
        assert verified.last_used_at == t_after_drop
    finally:
        # Restore serve.articles DDL cleanly so subsequent integration tests remain green.
        serve_ddl = (DEFAULT_MIGRATIONS_DIR / "0005_serve_articles.sql").read_text(encoding="utf-8")
        with pg_conn.transaction(), pg_conn.cursor() as cur:
            cur.execute("CREATE SCHEMA IF NOT EXISTS serve;")
            cur.execute(serve_ddl.encode("utf-8"))

    # Confirm serve.articles is cleanly restored with its indexes.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT count(*)
            FROM information_schema.tables
            WHERE table_schema = 'serve'
              AND table_name = 'articles';
            """
        )
        assert cur.fetchone() == (1,)
