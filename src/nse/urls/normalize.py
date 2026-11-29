"""URL normalization and deterministic SHA-256 hashing for article identity (D7)."""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

DEFAULT_TRACKING_PARAM_PREFIXES: frozenset[str] = frozenset({"utm_", "ns_"})
DEFAULT_TRACKING_PARAMS: frozenset[str] = frozenset(
    {
        "xtor",
        "at_medium",
        "fbclid",
        "gclid",
        "ocid",
    }
)

_ALLOWED_SCHEMES: frozenset[str] = frozenset({"http", "https"})
_DEFAULT_PORTS: dict[str, int] = {"http": 80, "https": 443}


class InvalidUrlError(ValueError):
    """Raised when a URL is malformed, missing a host, or uses a non-HTTP(S) scheme."""


def _is_tracking_param(
    param_name: str,
    exact_params: frozenset[str],
    prefixes: tuple[str, ...],
) -> bool:
    lowered = param_name.lower()
    if lowered in exact_params:
        return True
    return any(lowered.startswith(prefix) for prefix in prefixes)


def normalize_url(
    raw_url: str,
    *,
    tracking_params: Iterable[str] = DEFAULT_TRACKING_PARAMS,
    tracking_prefixes: Iterable[str] = DEFAULT_TRACKING_PARAM_PREFIXES,
) -> str:
    """Normalize an HTTP(S) URL according to D7 identity rules.

    Rules applied:
    - Validates `http` or `https` scheme, non-empty host, and valid port (1..65535).
    - Lowercases scheme and hostname.
    - Drops fragment (`#...`).
    - Drops default ports (`:80` for `http`, `:443` for `https`); retains non-default ports.
    - Strips configured tracking query parameters (case-insensitive exact & prefix match).
    - Sorts remaining query parameters deterministically (preserving multi-valued keys).
    - Normalizes an empty path to `/` while preserving non-empty paths without mangling encoding.
    """
    if not isinstance(raw_url, str):
        raise InvalidUrlError(f"URL must be a string, got {type(raw_url).__name__}")

    cleaned = raw_url.strip()
    if not cleaned:
        raise InvalidUrlError("URL must not be empty")

    try:
        parsed = urlsplit(cleaned)
    except ValueError as exc:
        raise InvalidUrlError(f"Malformed URL {raw_url!r}: {exc}") from exc

    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise InvalidUrlError(
            f"Unsupported URL scheme {parsed.scheme!r} in {raw_url!r}; expected http or https"
        )

    hostname = parsed.hostname
    if not hostname:
        raise InvalidUrlError(f"URL is missing a hostname: {raw_url!r}")

    hostname = hostname.lower()
    if any(ch.isspace() or ord(ch) < 32 for ch in hostname):
        raise InvalidUrlError(f"URL contains invalid characters in hostname: {raw_url!r}")

    try:
        port = parsed.port
    except ValueError as exc:
        raise InvalidUrlError(f"Invalid port in URL {raw_url!r}: {exc}") from exc

    if port is not None and not (1 <= port <= 65535):
        raise InvalidUrlError(f"Port out of range in URL {raw_url!r}: {port}")

    host_part = f"[{hostname}]" if ":" in hostname else hostname
    default_port = _DEFAULT_PORTS[scheme]
    netloc = host_part if port is None or port == default_port else f"{host_part}:{port}"

    if parsed.username is not None:
        userinfo = parsed.username
        if parsed.password is not None:
            userinfo = f"{userinfo}:{parsed.password}"
        netloc = f"{userinfo}@{netloc}"

    path = parsed.path or "/"

    exact_set = frozenset(param.lower() for param in tracking_params)
    prefix_tuple = tuple(prefix.lower() for prefix in tracking_prefixes)

    normalized_query = ""
    if parsed.query:
        pairs = parse_qsl(parsed.query, keep_blank_values=True)
        kept = [
            (key, value)
            for key, value in pairs
            if not _is_tracking_param(key, exact_set, prefix_tuple)
        ]
        kept.sort(key=lambda item: (item[0], item[1]))
        normalized_query = urlencode(kept, doseq=False)

    return urlunsplit((scheme, netloc, path, normalized_query, ""))


def url_sha256(normalized_url: str) -> str:
    """Return the lowercase 64-character hex SHA-256 digest of a normalized URL."""
    return hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()


def compute_article_id(
    raw_url: str,
    *,
    tracking_params: Iterable[str] = DEFAULT_TRACKING_PARAMS,
    tracking_prefixes: Iterable[str] = DEFAULT_TRACKING_PARAM_PREFIXES,
) -> str:
    """Compute the deterministic `article_id` (`sha256(normalize_url(raw_url))`)."""
    normalized = normalize_url(
        raw_url,
        tracking_params=tracking_params,
        tracking_prefixes=tracking_prefixes,
    )
    return url_sha256(normalized)


def extract_url_host(raw_url: str) -> str:
    """Validate an HTTP(S) URL and return its normalized lowercased hostname."""
    normalized = normalize_url(raw_url)
    host = urlsplit(normalized).hostname
    if not host:
        raise InvalidUrlError(f"URL is missing a hostname: {raw_url!r}")
    return host
