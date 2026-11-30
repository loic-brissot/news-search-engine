"""W3C TDM Reservation Protocol (`/.well-known/tdmrep.json` and `tdm-reservation` header) (D4)."""

from __future__ import annotations

import json
import logging
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import lru_cache
from typing import Any
from urllib.parse import urlsplit

import httpx
import psycopg

from nse.config import DEFAULT_USER_AGENT
from nse.politeness.state import (
    HOST_STATE_SELECT_COLUMNS,
    TDM_CACHE_TTL,
    TDM_ERROR_RETRY_TTL,
    HostState,
    TdmSource,
    ensure_connection_idle,
    ensure_host_state_row,
    load_host_state,
    normalize_host,
    resolve_host_and_path,
    resolve_utc_now,
    row_to_host_state,
)

logger = logging.getLogger(__name__)

_DEFAULT_HTTP_TIMEOUT_S = 15.0
TDM_HEADER_NAME = "tdm-reservation"

type HeaderInput = Mapping[str, str] | httpx.Headers | Sequence[tuple[str, str]]


@dataclass(frozen=True, slots=True)
class TdmRule:
    """Single parsed rule from `/.well-known/tdmrep.json`."""

    location: str
    reserved: bool
    policy: str | None = None


@dataclass(frozen=True, slots=True)
class TdmCheckResult:
    """Result of checking TDM reservation status for a host or URL."""

    host: str
    reserved: bool
    source: TdmSource
    from_cache: bool
    http_status: int | None = None
    error: str | None = None


def _is_reserved_value(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value == 1
    if isinstance(value, str):
        return value.strip() == "1"
    return False


def has_tdm_reservation_header(headers: HeaderInput) -> bool:
    """Return True if HTTP response headers include `tdm-reservation: 1` (case-insensitive)."""
    if isinstance(headers, httpx.Headers):
        values = headers.get_list(TDM_HEADER_NAME, split_commas=True)
        return any(val.strip() == "1" for val in values)

    if isinstance(headers, Mapping):
        for key, value in headers.items():
            if key.lower() == TDM_HEADER_NAME and any(
                part.strip() == "1" for part in str(value).split(",")
            ):
                return True
        return False

    for key, value in headers:
        if key.lower() == TDM_HEADER_NAME and any(
            part.strip() == "1" for part in str(value).split(",")
        ):
            return True
    return False


def parse_tdmrep_json(raw_json: str) -> list[TdmRule]:
    """Parse W3C `tdmrep.json` payload (standard rule array or simple object form)."""
    if not raw_json or not raw_json.strip():
        return []

    try:
        data = json.loads(raw_json)
    except json.JSONDecodeError as exc:
        logger.warning("Invalid tdmrep.json payload: %s", exc)
        return []

    raw_items: list[Any]
    if isinstance(data, list):
        raw_items = data
    elif isinstance(data, dict):
        if "tdm-reservation" in data or "location" in data:
            raw_items = [data]
        else:
            return []
    else:
        return []

    rules: list[TdmRule] = []
    for item in raw_items:
        if not isinstance(item, dict):
            continue
        if "tdm-reservation" not in item:
            continue
        raw_location = item.get("location", "/")
        location = (
            raw_location.strip() if isinstance(raw_location, str) and raw_location.strip() else "/"
        )
        raw_policy = item.get("tdm-policy")
        policy = (
            str(raw_policy).strip() if isinstance(raw_policy, str) and raw_policy.strip() else None
        )
        rules.append(
            TdmRule(
                location=location,
                reserved=_is_reserved_value(item.get("tdm-reservation")),
                policy=policy,
            )
        )
    return rules


@lru_cache(maxsize=512)
def _compile_location_pattern(pattern: str) -> re.Pattern[str]:
    """Compile a W3C TDMRep `location` pattern (`*` wildcard and optional trailing `$`)."""
    anchored_end = pattern.endswith("$")
    body = pattern[:-1] if anchored_end else pattern
    parts = [re.escape(chunk) for chunk in body.split("*")]
    regex_body = ".*".join(parts)
    suffix = "$" if anchored_end else ""
    return re.compile(f"^{regex_body}{suffix}")


def _rule_matches_path(
    rule_location: str,
    path: str,
    *,
    host: str | None = None,
) -> tuple[bool, int]:
    """Return `(matched, specificity)` for a TDMRep rule location against `path`."""
    pattern = rule_location
    if "://" in pattern:
        parsed = urlsplit(pattern)
        if parsed.hostname and host is not None and normalize_host(parsed.hostname) != host:
            return False, 0
        pattern = parsed.path or "/"

    if not pattern.startswith("/"):
        pattern = f"/{pattern}"

    compiled = _compile_location_pattern(pattern)
    matched = compiled.match(path) is not None
    return matched, len(pattern)


def match_tdmrep_rules(
    rules: Sequence[TdmRule],
    path: str = "/",
    *,
    host: str | None = None,
) -> bool:
    """Evaluate parsed TDMRep rules against a URL path using longest-location specificity."""
    normalized_path = path if path.startswith("/") else f"/{path}"
    normalized_host = normalize_host(host) if host is not None else None

    best_specificity = -1
    best_reserved = False
    for rule in rules:
        matched, specificity = _rule_matches_path(
            rule.location,
            normalized_path,
            host=normalized_host,
        )
        if not matched:
            continue
        if specificity > best_specificity or (specificity == best_specificity and rule.reserved):
            best_specificity = specificity
            best_reserved = rule.reserved
    return best_reserved


def evaluate_tdmrep_json(
    raw_json: str,
    path: str = "/",
    *,
    host: str | None = None,
) -> bool:
    """Return True if `raw_json` reserves TDM rights for `path`."""
    rules = parse_tdmrep_json(raw_json)
    if not rules:
        return False
    return match_tdmrep_rules(rules, path, host=host)


def _save_tdm_well_known_state(
    conn: psycopg.Connection[Any],
    *,
    host: str,
    tdm_reserved: bool,
    tdm_source: TdmSource,
    tdmrep_json: str | None,
    checked_at: datetime,
    expires_at: datetime,
) -> HostState:
    with conn.transaction(), conn.cursor() as cur:
        ensure_host_state_row(cur, host, now=checked_at)
        cur.execute(
            f"""
            UPDATE ctl.host_state
            SET    tdm_reserved = ctl.host_state.tdm_reserved OR %(tdm_reserved)s,
                   tdm_checked_at = %(checked_at)s,
                   tdm_expires_at = %(expires_at)s,
                   tdm_source = CASE
                       WHEN ctl.host_state.tdm_reserved AND NOT %(tdm_reserved)s
                           THEN COALESCE(ctl.host_state.tdm_source, 'header')
                       WHEN ctl.host_state.tdm_source = 'header' AND %(tdm_source)s = 'none'
                           THEN 'header'
                       ELSE %(tdm_source)s
                   END,
                   tdmrep_json = COALESCE(%(tdmrep_json)s, ctl.host_state.tdmrep_json),
                   updated_at = %(checked_at)s
            WHERE  host = %(host)s
            RETURNING {HOST_STATE_SELECT_COLUMNS};
            """,
            {
                "host": host,
                "tdm_reserved": tdm_reserved,
                "checked_at": checked_at,
                "expires_at": expires_at,
                "tdm_source": tdm_source,
                "tdmrep_json": tdmrep_json,
            },
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Failed to update TDM state for host {host!r}")
    return row_to_host_state(row)


def _fetch_tdmrep_http(
    host: str,
    *,
    scheme: str,
    user_agent: str,
    http_client: httpx.Client | None,
) -> tuple[int | None, str | None, bool, str | None]:
    """Fetch `/.well-known/tdmrep.json`. Returns `(status, body, header_reserved, error)`."""
    tdm_url = f"{scheme}://{host}/.well-known/tdmrep.json"
    headers = {"User-Agent": user_agent}
    owns_client = http_client is None
    client = (
        http_client
        if http_client is not None
        else httpx.Client(timeout=_DEFAULT_HTTP_TIMEOUT_S, follow_redirects=True)
    )
    try:
        response = client.get(tdm_url, headers=headers)
        header_reserved = has_tdm_reservation_header(response.headers)
        text = response.content.decode("utf-8", errors="replace")
        return response.status_code, text, header_reserved, None
    except httpx.HTTPError as exc:
        logger.warning("Failed to fetch %s: %s", tdm_url, exc)
        return None, None, False, f"HTTP request failed: {exc}"
    finally:
        if owns_client:
            client.close()


def fetch_and_cache_tdmrep(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    scheme: str = "https",
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
    cache_ttl: timedelta = TDM_CACHE_TTL,
    error_retry_ttl: timedelta = TDM_ERROR_RETRY_TTL,
) -> tuple[HostState, int | None, str | None]:
    """Fetch `/.well-known/tdmrep.json` and cache TDM status in `ctl.host_state`."""
    ensure_connection_idle(conn)
    host, resolved_scheme, _ = resolve_host_and_path(host_or_url, default_scheme=scheme)
    ref_now = resolve_utc_now(now)

    status_code, body_text, header_reserved, fetch_error = _fetch_tdmrep_http(
        host,
        scheme=resolved_scheme,
        user_agent=user_agent,
        http_client=http_client,
    )

    if header_reserved:
        valid_json = body_text if (status_code == 200 and body_text is not None) else None
        state = _save_tdm_well_known_state(
            conn,
            host=host,
            tdm_reserved=True,
            tdm_source="header",
            tdmrep_json=valid_json,
            checked_at=ref_now,
            expires_at=ref_now + cache_ttl,
        )
        return state, status_code, None

    if fetch_error is None and status_code == 200 and body_text is not None:
        root_reserved = evaluate_tdmrep_json(body_text, "/", host=host)
        source: TdmSource = "well_known" if root_reserved else "none"
        state = _save_tdm_well_known_state(
            conn,
            host=host,
            tdm_reserved=root_reserved,
            tdm_source=source,
            tdmrep_json=body_text,
            checked_at=ref_now,
            expires_at=ref_now + cache_ttl,
        )
        return state, status_code, None

    if (
        fetch_error is None
        and status_code is not None
        and 400 <= status_code < 500
        and status_code != 429
    ):
        state = _save_tdm_well_known_state(
            conn,
            host=host,
            tdm_reserved=False,
            tdm_source="none",
            tdmrep_json="",
            checked_at=ref_now,
            expires_at=ref_now + cache_ttl,
        )
        return state, status_code, None

    err_msg = fetch_error or f"Unexpected tdmrep.json HTTP status {status_code}"
    state = _save_tdm_well_known_state(
        conn,
        host=host,
        tdm_reserved=False,
        tdm_source="none",
        tdmrep_json=None,
        checked_at=ref_now,
        expires_at=ref_now + error_retry_ttl,
    )
    return state, status_code, err_msg


def mark_tdm_reserved(
    conn: psycopg.Connection[Any],
    hosts: str | Iterable[str],
    *,
    source: TdmSource = "header",
    now: datetime | None = None,
) -> None:
    """Mark one or more hosts (for example publisher `article_hosts`) as `tdm_reserved = TRUE`."""
    host_list = [hosts] if isinstance(hosts, str) else list(hosts)
    normalized_hosts = sorted({resolve_host_and_path(item)[0] for item in host_list})
    if not normalized_hosts:
        return

    ref_now = resolve_utc_now(now)
    with conn.transaction(), conn.cursor() as cur:
        for host in normalized_hosts:
            ensure_host_state_row(cur, host, now=ref_now)
            cur.execute(
                """
                UPDATE ctl.host_state
                SET    tdm_reserved = TRUE,
                       tdm_checked_at = %(checked_at)s,
                       tdm_source = %(source)s,
                       updated_at = %(checked_at)s
                WHERE  host = %(host)s;
                """,
                {
                    "host": host,
                    "checked_at": ref_now,
                    "source": source,
                },
            )


def record_response_headers(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    headers: HeaderInput,
    *,
    publisher_hosts: Iterable[str] | None = None,
    now: datetime | None = None,
) -> bool:
    """Inspect HTTP response headers for `tdm-reservation: 1` and persist opt-out if present.

    Returns True when the response headers signal `tdm-reservation: 1`. Existing opt-outs
    in `ctl.host_state` are never cleared when a response omits the header.
    """
    if not has_tdm_reservation_header(headers):
        return False

    targets = [host_or_url]
    if publisher_hosts is not None:
        targets.extend(publisher_hosts)
    mark_tdm_reserved(conn, targets, source="header", now=now)
    return True


def check_tdm_reservation(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
    fetch_if_missing: bool | None = None,
    force_refresh: bool = False,
) -> TdmCheckResult:
    """Check whether `host_or_url` is reserved from TDM via DB or `/.well-known/tdmrep.json`."""
    ensure_connection_idle(conn)
    host, scheme, path = resolve_host_and_path(host_or_url)
    ref_now = resolve_utc_now(now)
    should_fetch = (http_client is not None) if fetch_if_missing is None else fetch_if_missing

    state = None if force_refresh else load_host_state(conn, host)
    if state is not None and state.tdm_reserved:
        return TdmCheckResult(
            host=host,
            reserved=True,
            source=state.tdm_source or "well_known",
            from_cache=True,
        )

    if state is not None and state.tdm_expires_at is not None and state.tdm_expires_at > ref_now:
        if state.tdmrep_json:
            path_reserved = evaluate_tdmrep_json(state.tdmrep_json, path, host=host)
            return TdmCheckResult(
                host=host,
                reserved=path_reserved,
                source="well_known" if path_reserved else "none",
                from_cache=True,
            )
        return TdmCheckResult(
            host=host,
            reserved=False,
            source="none",
            from_cache=True,
        )

    if not should_fetch:
        return TdmCheckResult(
            host=host,
            reserved=False,
            source="none",
            from_cache=state is not None,
        )

    updated_state, status_code, err = fetch_and_cache_tdmrep(
        conn,
        host,
        scheme=scheme,
        user_agent=user_agent,
        http_client=http_client,
        now=ref_now,
    )
    if updated_state.tdm_reserved:
        return TdmCheckResult(
            host=host,
            reserved=True,
            source=updated_state.tdm_source or "well_known",
            from_cache=False,
            http_status=status_code,
        )
    if updated_state.tdmrep_json:
        path_reserved = evaluate_tdmrep_json(updated_state.tdmrep_json, path, host=host)
        if path_reserved:
            return TdmCheckResult(
                host=host,
                reserved=True,
                source="well_known",
                from_cache=False,
                http_status=status_code,
            )
    return TdmCheckResult(
        host=host,
        reserved=False,
        source="none",
        from_cache=False,
        http_status=status_code,
        error=err,
    )


def is_tdm_reserved(
    conn: psycopg.Connection[Any],
    host_or_url: str,
    *,
    publisher_hosts: Iterable[str] | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
    fetch_if_missing: bool | None = None,
) -> bool:
    """Return True if the host, URL path, or any associated publisher host has opted out of TDM."""
    primary = check_tdm_reservation(
        conn,
        host_or_url,
        user_agent=user_agent,
        http_client=http_client,
        now=now,
        fetch_if_missing=fetch_if_missing,
    )
    if primary.reserved:
        return True

    if publisher_hosts is not None:
        primary_host = primary.host
        for sibling in publisher_hosts:
            sibling_host = resolve_host_and_path(sibling)[0]
            if sibling_host == primary_host:
                continue
            sibling_state = load_host_state(conn, sibling_host)
            if sibling_state is not None and sibling_state.tdm_reserved:
                return True
    return False


def can_fetch_body(
    conn: psycopg.Connection[Any],
    url: str,
    *,
    publisher_hosts: Iterable[str] | None = None,
    user_agent: str = DEFAULT_USER_AGENT,
    http_client: httpx.Client | None = None,
    now: datetime | None = None,
    fetch_if_missing: bool | None = None,
) -> bool:
    """Return True if fetching and storing the article body for `url` is permitted by TDM policy."""
    return not is_tdm_reserved(
        conn,
        url,
        publisher_hosts=publisher_hosts,
        user_agent=user_agent,
        http_client=http_client,
        now=now,
        fetch_if_missing=fetch_if_missing,
    )
