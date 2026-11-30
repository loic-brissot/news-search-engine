"""Offline unit tests for API key management library and `nse-admin` CLI (TASK-11)."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest

import nse.cli as root_cli
from nse.admin import (
    API_KEY_DISPLAY_PREFIX_LEN,
    API_KEY_PREFIX,
    ApiKeyRecord,
    CreatedApiKey,
    build_parser,
    constant_time_hash_equals,
    extract_key_prefix,
    generate_api_key,
    hash_api_key,
    verify_api_key,
)
from nse.admin import cli as admin_cli
from nse.db.migrate import discover_migrations


class _FakeCursor:
    def __init__(self, fetchall_results: list[list[tuple[Any, ...]]], fetchone_results: list[Any]):
        self._fetchall_results = list(fetchall_results)
        self._fetchone_results = list(fetchone_results)
        self.executed: list[tuple[str, Any]] = []

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def execute(self, query: str, params: Any = None) -> None:
        self.executed.append((query, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._fetchall_results.pop(0) if self._fetchall_results else []

    def fetchone(self) -> Any:
        return self._fetchone_results.pop(0) if self._fetchone_results else None


class _FakeConnection:
    def __init__(
        self,
        *,
        fetchall_results: list[list[tuple[Any, ...]]] | None = None,
        fetchone_results: list[Any] | None = None,
    ) -> None:
        self.cursor_obj = _FakeCursor(fetchall_results or [], fetchone_results or [])

    @contextmanager
    def transaction(self) -> Any:
        yield

    def cursor(self) -> _FakeCursor:
        return self.cursor_obj

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def test_generate_api_key_format_and_uniqueness() -> None:
    keys = [generate_api_key() for _ in range(50)]
    assert len(set(keys)) == 50

    for key in keys:
        assert key.startswith(API_KEY_PREFIX)
        # 32 bytes base64url is 43 chars without padding -> total >= 47 chars.
        assert len(key) >= len(API_KEY_PREFIX) + 40
        assert not any(ch.isspace() for ch in key)


def test_hash_api_key_is_lowercase_sha256_and_never_equals_raw_key() -> None:
    raw_key = generate_api_key()
    digest = hash_api_key(raw_key)

    assert len(digest) == 64
    assert re.fullmatch(r"[0-9a-f]{64}", digest) is not None
    assert digest == hashlib.sha256(raw_key.encode("utf-8")).hexdigest()
    assert digest != raw_key
    assert raw_key not in digest


def test_extract_key_prefix_returns_first_12_chars() -> None:
    raw_key = "nse_AbCdEfGh1234567890_secret_tail"
    prefix = extract_key_prefix(raw_key)
    assert prefix == "nse_AbCdEfGh"
    assert len(prefix) == API_KEY_DISPLAY_PREFIX_LEN == 12


def test_constant_time_hash_equals_calls_hmac_compare_digest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[bytes, bytes]] = []
    real_compare = hmac.compare_digest

    def spy_compare_digest(a: Any, b: Any) -> bool:
        assert isinstance(a, bytes)
        assert isinstance(b, bytes)
        calls.append((a, b))
        return real_compare(a, b)

    monkeypatch.setattr(hmac, "compare_digest", spy_compare_digest)

    h1 = hash_api_key("nse_sample_key_value_1")
    h2 = hash_api_key("nse_sample_key_value_2")

    assert constant_time_hash_equals(h1, h1) is True
    assert constant_time_hash_equals(h1, h2) is False
    assert calls == [
        (h1.encode("ascii"), h1.encode("ascii")),
        (h1.encode("ascii"), h2.encode("ascii")),
    ]


def test_verify_api_key_checks_all_candidates_and_runs_dummy_compare_on_miss(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[bytes, bytes]] = []
    real_compare = hmac.compare_digest

    def spy_compare_digest(a: Any, b: Any) -> bool:
        calls.append((a, b))
        return real_compare(a, b)

    monkeypatch.setattr(hmac, "compare_digest", spy_compare_digest)

    # 1. Empty / malformed key still invokes hmac.compare_digest (no early timing leak).
    conn_malformed = _FakeConnection()
    assert verify_api_key(conn_malformed, "") is None  # type: ignore[arg-type]
    assert verify_api_key(conn_malformed, "not-an-nse-key") is None  # type: ignore[arg-type]
    assert len(calls) == 2
    assert conn_malformed.cursor_obj.executed == []

    # 2. Unknown prefix (0 DB rows) still performs a dummy hmac.compare_digest.
    calls.clear()
    raw_unknown = generate_api_key()
    conn_miss = _FakeConnection(fetchall_results=[[]])
    assert verify_api_key(conn_miss, raw_unknown) is None  # type: ignore[arg-type]
    assert len(calls) == 1

    # 3. Multiple candidates sharing a prefix: every candidate is compared (no short-circuit).
    calls.clear()
    raw_match = generate_api_key()
    match_hash = hash_api_key(raw_match)
    other_hash = hash_api_key(generate_api_key())
    t0 = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 30, 1, 5, 0, tzinfo=UTC)
    conn_multi = _FakeConnection(
        fetchall_results=[[("key-1", match_hash), ("key-2", other_hash)]],
        fetchone_results=[("key-1", "agent-demo", extract_key_prefix(raw_match), t0, None, t1)],
    )
    record = verify_api_key(conn_multi, raw_match, now=t1)  # type: ignore[arg-type]
    assert record is not None
    assert record.key_id == "key-1"
    assert record.last_used_at == t1
    # Both rows compared even though the first row matched!
    assert len(calls) == 2
    assert calls[0][1] == match_hash.encode("ascii")
    assert calls[1][1] == other_hash.encode("ascii")


def test_api_key_record_never_exposes_secret_or_hash() -> None:
    t0 = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    record = ApiKeyRecord(
        key_id="00000000-0000-0000-0000-000000000001",
        owner="agent-demo",
        key_prefix="nse_12345678",
        created_at=t0,
        revoked_at=None,
        last_used_at=None,
    )
    payload = record.to_dict()
    assert not hasattr(record, "raw_key")
    assert not hasattr(record, "key_hash")
    assert "raw_key" not in payload
    assert "api_key" not in payload
    assert "key_hash" not in payload
    assert payload["status"] == "active"


def test_migration_0006_discovered_and_targets_ctl_schema() -> None:
    migrations = {m.version: m for m in discover_migrations()}
    assert "0006" in migrations
    m = migrations["0006"]
    assert m.filename == "0006_api_keys.sql"
    assert "CREATE TABLE IF NOT EXISTS ctl.api_keys" in m.sql
    assert "idx_api_keys_owner" in m.sql
    assert "idx_api_keys_prefix" in m.sql
    assert "serve.api_keys" not in m.sql


def test_cli_parser_accepts_database_url_before_or_after_subcommand() -> None:
    parser = build_parser()

    args_before = parser.parse_args(
        ["--database-url", "postgresql://u:p@h/db", "apikey", "create", "--owner", "agent-demo"]
    )
    assert args_before.database_url == "postgresql://u:p@h/db"
    assert args_before.owner == "agent-demo"

    args_after = parser.parse_args(
        ["apikey", "create", "--owner", "agent-demo", "--database-url", "postgresql://u:p@h/db"]
    )
    assert args_after.database_url == "postgresql://u:p@h/db"
    assert args_after.owner == "agent-demo"

    args_list = parser.parse_args(["apikey", "list", "--owner", "agent-demo", "--active-only"])
    assert args_list.database_url is None
    assert args_list.owner == "agent-demo"
    assert args_list.active_only is True


def test_cli_error_handling_validation(capsys: pytest.CaptureFixture[str]) -> None:
    # Empty owner on create -> exit code 2 without opening a DB connection.
    code = admin_cli.main(["apikey", "create", "--owner", "   "])
    assert code == 2
    assert "--owner must be a non-empty string" in capsys.readouterr().err

    # Revoke without any selector -> exit code 2.
    code = admin_cli.main(["apikey", "revoke"])
    assert code == 2
    assert "at least one selector" in capsys.readouterr().err

    # List with whitespace-only owner -> exit code 2.
    code = admin_cli.main(["apikey", "list", "--owner", "   "])
    assert code == 2
    assert "--owner must be a non-empty string" in capsys.readouterr().err


def test_cli_create_revoke_list_output_with_mocked_db(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    t0 = datetime(2026, 11, 30, 1, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 11, 30, 2, 0, 0, tzinfo=UTC)
    raw_key = generate_api_key()
    rec = ApiKeyRecord(
        key_id="11111111-1111-1111-1111-111111111111",
        owner="agent-demo",
        key_prefix=extract_key_prefix(raw_key),
        created_at=t0,
        revoked_at=None,
        last_used_at=None,
    )
    revoked_rec = ApiKeyRecord(
        key_id=rec.key_id,
        owner=rec.owner,
        key_prefix=rec.key_prefix,
        created_at=t0,
        revoked_at=t1,
        last_used_at=None,
    )

    monkeypatch.setattr(psycopg, "connect", lambda _url: _FakeConnection())
    monkeypatch.setattr(
        admin_cli,
        "create_api_key",
        lambda _conn, *, owner: CreatedApiKey(raw_key=raw_key, record=rec),
    )

    # Create JSON output contains plaintext key once.
    assert admin_cli.main(["apikey", "create", "--owner", "agent-demo", "--json"]) == 0
    created_payload = json.loads(capsys.readouterr().out)
    assert created_payload["api_key"] == raw_key
    assert created_payload["owner"] == "agent-demo"
    assert created_payload["key_prefix"] == rec.key_prefix

    # List JSON output never contains secret or hash.
    monkeypatch.setattr(
        admin_cli,
        "list_api_keys",
        lambda _conn, *, owner, include_revoked: [rec],
    )
    assert admin_cli.main(["apikey", "list", "--json"]) == 0
    list_out = capsys.readouterr().out
    assert raw_key not in list_out
    assert hash_api_key(raw_key) not in list_out
    assert json.loads(list_out)["keys"][0]["key_id"] == rec.key_id

    # Revoke with no matching key exits non-zero (1).
    monkeypatch.setattr(
        admin_cli,
        "revoke_api_key",
        lambda _conn, *, owner, key_id, key_prefix: [],
    )
    assert admin_cli.main(["apikey", "revoke", "--owner", "ghost"]) == 1
    assert "no active API key matched" in capsys.readouterr().err

    # Revoke with matching key exits 0.
    monkeypatch.setattr(
        admin_cli,
        "revoke_api_key",
        lambda _conn, *, owner, key_id, key_prefix: [revoked_rec],
    )
    assert admin_cli.main(["apikey", "revoke", "--owner", "agent-demo", "--json"]) == 0
    revoke_payload = json.loads(capsys.readouterr().out)
    assert len(revoke_payload["revoked"]) == 1
    assert revoke_payload["revoked"][0]["status"] == "revoked"


def test_root_nse_cli_wires_admin_role(monkeypatch: pytest.MonkeyPatch) -> None:
    assert "admin" not in root_cli.PLANNED_ROLES

    captured_argv: list[list[str] | None] = []

    def fake_admin_main(argv: list[str] | None = None) -> int:
        captured_argv.append(argv)
        return 0

    monkeypatch.setattr(root_cli, "admin_main", fake_admin_main)
    exit_code = root_cli.main(["admin", "apikey", "list", "--active-only"])
    assert exit_code == 0
    assert captured_argv == [["apikey", "list", "--active-only"]]
