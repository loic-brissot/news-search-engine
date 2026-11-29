"""URL normalization and immutable article identity."""

from nse.urls.identity import (
    ArticleIdentity,
    UrlAliasRecord,
    register_url_alias,
    resolve_or_create_article_identity,
)
from nse.urls.normalize import (
    DEFAULT_TRACKING_PARAM_PREFIXES,
    DEFAULT_TRACKING_PARAMS,
    InvalidUrlError,
    compute_article_id,
    extract_url_host,
    normalize_url,
    url_sha256,
)

__all__ = [
    "DEFAULT_TRACKING_PARAMS",
    "DEFAULT_TRACKING_PARAM_PREFIXES",
    "ArticleIdentity",
    "InvalidUrlError",
    "UrlAliasRecord",
    "compute_article_id",
    "extract_url_host",
    "normalize_url",
    "register_url_alias",
    "resolve_or_create_article_identity",
    "url_sha256",
]
