"""Server-rendered Jinja2 + HTMX search UI behind HTTP Basic auth (D4, D17)."""

from __future__ import annotations

import base64
import binascii
import hmac
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from fastapi import HTTPException, Request, status
from fastapi.templating import Jinja2Templates

from nse.api.search import SearchResponse
from nse.seeds import SeedConfig

TEMPLATES_DIR = Path(__file__).resolve().parent / "templates"
BASIC_AUTH_HEADERS = {"WWW-Authenticate": 'Basic realm="News Search Engine"'}


def create_ui_templates() -> Jinja2Templates:
    """Create the Jinja2Templates instance with custom formatting filters."""
    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
    templates.env.filters["format_utc"] = format_published_at
    return templates


def format_published_at(value: datetime) -> str:
    """Format a UTC datetime for display in the search UI."""
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def verify_basic_auth(
    authorization: str | None,
    *,
    expected_username: str,
    expected_password: str,
) -> bool:
    """Verify an HTTP Basic `Authorization` header using constant-time comparison."""
    if not authorization:
        return False
    scheme, sep, token = authorization.strip().partition(" ")
    if not sep or scheme.lower() != "basic":
        return False
    encoded = token.strip()
    if not encoded:
        return False
    try:
        decoded_bytes = base64.b64decode(encoded.encode("ascii"), validate=True)
        decoded = decoded_bytes.decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError, binascii.Error, ValueError):
        return False

    username, colon, password = decoded.partition(":")
    if not colon:
        return False

    user_matches = hmac.compare_digest(
        username.encode("utf-8"),
        expected_username.encode("utf-8"),
    )
    pass_matches = hmac.compare_digest(
        password.encode("utf-8"),
        expected_password.encode("utf-8"),
    )
    return user_matches and pass_matches


def require_basic_auth(
    authorization: str | None,
    *,
    expected_username: str,
    expected_password: str,
) -> None:
    """Raise 401 Unauthorized with `WWW-Authenticate: Basic` if credentials are invalid."""
    if not verify_basic_auth(
        authorization,
        expected_username=expected_username,
        expected_password=expected_password,
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Authentication required.",
            headers=BASIC_AUTH_HEADERS,
        )


def is_htmx_request(request: Request) -> bool:
    """Return True when the request was initiated by HTMX (`HX-Request: true`)."""
    return request.headers.get("HX-Request", "").strip().lower() == "true"


def normalize_optional_param(value: str | None) -> str | None:
    """Strip whitespace and convert empty strings (common in HTML forms) to `None`."""
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned if cleaned else None


def parse_ui_date_bound(raw_value: str | None, *, end_of_day: bool = False) -> datetime | None:
    """Parse an HTML `<input type="date">` (`YYYY-MM-DD`) or ISO-8601 datetime string."""
    cleaned = normalize_optional_param(raw_value)
    if cleaned is None:
        return None
    if len(cleaned) == 10:
        parsed_date = date.fromisoformat(cleaned)
        if end_of_day:
            return datetime(
                parsed_date.year,
                parsed_date.month,
                parsed_date.day,
                23,
                59,
                59,
                999999,
                tzinfo=UTC,
            )
        return datetime(parsed_date.year, parsed_date.month, parsed_date.day, 0, 0, 0, tzinfo=UTC)

    parsed_dt = datetime.fromisoformat(cleaned)
    if parsed_dt.tzinfo is None:
        return parsed_dt.replace(tzinfo=UTC)
    return parsed_dt.astimezone(UTC)


def build_next_page_url(
    *,
    q: str,
    lang: str | None,
    source: str | None,
    from_value: str | None,
    to_value: str | None,
    sort: str,
    cursor: str,
) -> str:
    """Build a relative query URL for the next page of UI search results."""
    params: dict[str, str] = {"q": q, "sort": sort, "cursor": cursor}
    if lang:
        params["lang"] = lang
    if source:
        params["source"] = source
    if from_value:
        params["from"] = from_value
    if to_value:
        params["to"] = to_value
    return f"/?{urlencode(params)}"


def build_ui_context(
    request: Request,
    *,
    seed_config: SeedConfig,
    q: str = "",
    lang: str = "",
    source: str = "",
    from_value: str = "",
    to_value: str = "",
    sort: str = "relevance",
    search_response: SearchResponse | None = None,
    error_message: str | None = None,
    version: str = "",
) -> dict[str, Any]:
    """Assemble the Jinja2 template context for the search UI."""
    languages = sorted(
        ({"code": code, "name": cfg.base.title()} for code, cfg in seed_config.languages.items()),
        key=lambda item: item["code"],
    )
    publishers = sorted(
        ({"id": pub.id, "name": pub.name, "lang": pub.lang} for pub in seed_config.publishers),
        key=lambda item: item["name"].lower(),
    )
    publisher_names = {pub.id: pub.name for pub in seed_config.publishers}

    next_page_url: str | None = None
    if search_response is not None and search_response.next_cursor and q.strip():
        next_page_url = build_next_page_url(
            q=q.strip(),
            lang=lang or None,
            source=source or None,
            from_value=from_value or None,
            to_value=to_value or None,
            sort=sort,
            cursor=search_response.next_cursor,
        )

    return {
        "request": request,
        "version": version,
        "q": q,
        "selected_lang": lang,
        "selected_source": source,
        "from_value": from_value,
        "to_value": to_value,
        "selected_sort": sort,
        "languages": languages,
        "publishers": publishers,
        "publisher_names": publisher_names,
        "search_response": search_response,
        "error_message": error_message,
        "next_page_url": next_page_url,
    }


__all__ = [
    "BASIC_AUTH_HEADERS",
    "TEMPLATES_DIR",
    "build_next_page_url",
    "build_ui_context",
    "create_ui_templates",
    "format_published_at",
    "is_htmx_request",
    "normalize_optional_param",
    "parse_ui_date_bound",
    "require_basic_auth",
    "verify_basic_auth",
]
