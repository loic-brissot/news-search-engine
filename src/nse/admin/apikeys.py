"""API key generation, hashing, storage, revocation, and constant-time verification (D11, D16).

Keys live strictly in `ctl.api_keys` (Invariant 5) so dropping or rebuilding `serve.articles`
never destroys credentials. Plaintext keys are returned once at creation and are never stored
or logged; only the lowercase 64-character SHA-256 hex digest and a non-secret display prefix
(`nse_<8 chars>`) are persisted.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import psycopg

API_KEY_PREFIX = "nse_"
API_KEY_TOKEN_BYTES = 32
API_KEY_PREFIX_VISIBLE_CHARS = 8
API_KEY_DISPLAY_PREFIX_LEN = len(API_KEY_PREFIX) + API_KEY_PREFIX_VISIBLE_CHARS

# Constant-length dummy SHA-256 hex digest used when no active prefix matches or input is
# malformed so verification still performs constant-time comparison work.
_DUMMY_SHA256_HEX = "0" * 64


@dataclass(frozen=True, slots=True)
class ApiKeyRecord:
    """Non-secret metadata for an API key stored in `ctl.api_keys`."""

    key_id: str
    owner: str
    key_prefix: str
    created_at: datetime
    revoked_at: datetime | None
    last_used_at: datetime | None

    @property
    def is_active(self) -> bool:
        return self.revoked_at is None

    def to_dict(self) -> dict[str, Any]:
        return {
            "key_id": self.key_id,
            "owner": self.owner,
            "key_prefix": self.key_prefix,
            "status": "active" if self.is_active else "revoked",
            "created_at": self.created_at.isoformat(),
            "revoked_at": self.revoked_at.isoformat() if self.revoked_at is not None else None,
            "last_used_at": (
                self.last_used_at.isoformat() if self.last_used_at is not None else None
            ),
        }


@dataclass(frozen=True, slots=True)
class CreatedApiKey:
    """One-time creation result containing the plaintext Bearer key and persisted metadata."""

    raw_key: str
    record: ApiKeyRecord

    def to_dict(self) -> dict[str, Any]:
        return {
            "api_key": self.raw_key,
            **self.record.to_dict(),
        }


def generate_api_key() -> str:
    """Generate a high-entropy Bearer API key (`nse_<token_urlsafe(32)>`)."""
    return f"{API_KEY_PREFIX}{secrets.token_urlsafe(API_KEY_TOKEN_BYTES)}"


def hash_api_key(raw_key: str) -> str:
    """Return the lowercase 64-character SHA-256 hex digest of a plaintext API key."""
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def extract_key_prefix(raw_key: str) -> str:
    """Return the non-secret 12-character key prefix (`nse_` + first 8 token chars)."""
    return raw_key[:API_KEY_DISPLAY_PREFIX_LEN]


def constant_time_hash_equals(computed_hash: str, stored_hash: str) -> bool:
    """Compare two hex SHA-256 digests in constant time using `hmac.compare_digest`."""
    return hmac.compare_digest(computed_hash.encode("ascii"), stored_hash.encode("ascii"))


def _coerce_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC)


def _normalize_required_text(value: str, *, field_name: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field_name} must be a non-empty string.")
    return normalized


def _normalize_optional_selector(value: str | None, *, field_name: str) -> str | None:
    if value is None:
        return None
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field_name} must be a non-empty string when provided.")
    return normalized


def _row_to_record(row: tuple[Any, ...]) -> ApiKeyRecord:
    created_at = row[3]
    revoked_at = row[4]
    last_used_at = row[5]
    assert isinstance(created_at, datetime)
    assert revoked_at is None or isinstance(revoked_at, datetime)
    assert last_used_at is None or isinstance(last_used_at, datetime)
    return ApiKeyRecord(
        key_id=str(row[0]),
        owner=str(row[1]),
        key_prefix=str(row[2]),
        created_at=created_at.astimezone(UTC),
        revoked_at=revoked_at.astimezone(UTC) if revoked_at is not None else None,
        last_used_at=last_used_at.astimezone(UTC) if last_used_at is not None else None,
    )


def _is_well_formed_raw_key(raw_key: str) -> bool:
    if not raw_key or len(raw_key) < API_KEY_DISPLAY_PREFIX_LEN:
        return False
    if not raw_key.startswith(API_KEY_PREFIX):
        return False
    return not any(ch.isspace() for ch in raw_key)


def create_api_key(
    conn: psycopg.Connection[Any],
    *,
    owner: str,
    now: datetime | None = None,
) -> CreatedApiKey:
    """Create and persist a new Bearer API key, returning the plaintext key once."""
    normalized_owner = _normalize_required_text(owner, field_name="owner")
    created_at_param = _coerce_utc(now)

    key_id = str(uuid.uuid4())
    raw_key = generate_api_key()
    key_prefix = extract_key_prefix(raw_key)
    key_hash = hash_api_key(raw_key)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ctl.api_keys (
                key_id,
                owner,
                key_prefix,
                key_hash,
                created_at
            )
            VALUES (%s, %s, %s, %s, COALESCE(%s, now()))
            RETURNING
                key_id,
                owner,
                key_prefix,
                created_at,
                revoked_at,
                last_used_at;
            """,
            (key_id, normalized_owner, key_prefix, key_hash, created_at_param),
        )
        row = cur.fetchone()
        assert row is not None
        record = _row_to_record(row)

    return CreatedApiKey(raw_key=raw_key, record=record)


def revoke_api_key(
    conn: psycopg.Connection[Any],
    *,
    owner: str | None = None,
    key_id: str | None = None,
    key_prefix: str | None = None,
    now: datetime | None = None,
) -> list[ApiKeyRecord]:
    """Revoke matching active API key(s) and return the revoked metadata records."""
    normalized_owner = _normalize_optional_selector(owner, field_name="owner")
    normalized_key_id = _normalize_optional_selector(key_id, field_name="key_id")
    normalized_prefix = _normalize_optional_selector(key_prefix, field_name="key_prefix")

    if normalized_owner is None and normalized_key_id is None and normalized_prefix is None:
        raise ValueError("At least one selector (owner, key_id, or key_prefix) is required.")

    revoked_at_param = _coerce_utc(now)
    conditions = ["revoked_at IS NULL"]
    params: list[Any] = [revoked_at_param]

    if normalized_owner is not None:
        conditions.append("owner = %s")
        params.append(normalized_owner)
    if normalized_key_id is not None:
        conditions.append("key_id = %s")
        params.append(normalized_key_id)
    if normalized_prefix is not None:
        conditions.append("key_prefix = %s")
        params.append(normalized_prefix)

    where_sql = " AND ".join(conditions)
    query = f"""
        UPDATE ctl.api_keys
        SET revoked_at = COALESCE(%s, now())
        WHERE {where_sql}
        RETURNING
            key_id,
            owner,
            key_prefix,
            created_at,
            revoked_at,
            last_used_at;
    """

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(query, params)
        rows = cur.fetchall()

    records = [_row_to_record(row) for row in rows]
    records.sort(key=lambda record: (record.created_at, record.key_id))
    return records


def list_api_keys(
    conn: psycopg.Connection[Any],
    *,
    owner: str | None = None,
    include_revoked: bool = True,
) -> list[ApiKeyRecord]:
    """List API key metadata (never hashes or plaintext keys)."""
    normalized_owner = _normalize_optional_selector(owner, field_name="owner")

    conditions: list[str] = []
    params: list[Any] = []
    if normalized_owner is not None:
        conditions.append("owner = %s")
        params.append(normalized_owner)
    if not include_revoked:
        conditions.append("revoked_at IS NULL")

    where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    query = f"""
        SELECT
            key_id,
            owner,
            key_prefix,
            created_at,
            revoked_at,
            last_used_at
        FROM ctl.api_keys
        {where_clause}
        ORDER BY created_at ASC, key_id ASC;
    """

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(query, params)
        rows = cur.fetchall()

    return [_row_to_record(row) for row in rows]


def verify_api_key(
    conn: psycopg.Connection[Any],
    raw_key: str,
    *,
    now: datetime | None = None,
) -> ApiKeyRecord | None:
    """Verify a plaintext Bearer API key in constant time and update `last_used_at` on match.

    Returns the updated `ApiKeyRecord` on authentication success, or `None` if the key is
    malformed, unknown, or revoked.
    """
    if not isinstance(raw_key, str) or not _is_well_formed_raw_key(raw_key):
        # Perform the same hash + constant-time digest comparison work before rejecting.
        dummy_candidate = hash_api_key(raw_key if isinstance(raw_key, str) else "")
        constant_time_hash_equals(dummy_candidate, _DUMMY_SHA256_HEX)
        return None

    candidate_hash = hash_api_key(raw_key)
    prefix = extract_key_prefix(raw_key)
    used_at_param = _coerce_utc(now)

    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            SELECT key_id, key_hash
            FROM ctl.api_keys
            WHERE key_prefix = %s
              AND revoked_at IS NULL;
            """,
            (prefix,),
        )
        candidates = cur.fetchall()

        matched_key_id: str | None = None
        if not candidates:
            constant_time_hash_equals(candidate_hash, _DUMMY_SHA256_HEX)
        else:
            # Always evaluate every candidate row without short-circuiting.
            for row_key_id, stored_hash in candidates:
                if constant_time_hash_equals(candidate_hash, str(stored_hash)):
                    matched_key_id = str(row_key_id)

        if matched_key_id is None:
            return None

        cur.execute(
            """
            UPDATE ctl.api_keys
            SET last_used_at = COALESCE(%s, now())
            WHERE key_id = %s
              AND revoked_at IS NULL
            RETURNING
                key_id,
                owner,
                key_prefix,
                created_at,
                revoked_at,
                last_used_at;
            """,
            (used_at_param, matched_key_id),
        )
        updated_row = cur.fetchone()
        if updated_row is None:
            return None
        return _row_to_record(updated_row)


__all__ = [
    "API_KEY_DISPLAY_PREFIX_LEN",
    "API_KEY_PREFIX",
    "API_KEY_PREFIX_VISIBLE_CHARS",
    "API_KEY_TOKEN_BYTES",
    "ApiKeyRecord",
    "CreatedApiKey",
    "constant_time_hash_equals",
    "create_api_key",
    "extract_key_prefix",
    "generate_api_key",
    "hash_api_key",
    "list_api_keys",
    "revoke_api_key",
    "verify_api_key",
]
