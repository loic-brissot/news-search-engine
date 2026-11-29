"""Seed configuration schema and loader for languages and publishers (D2, D11, D12)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    ValidationError,
    field_validator,
    model_validator,
)

from nse.config import get_settings

DEFAULT_LANGUAGES_FILENAME = "languages.yaml"
DEFAULT_PUBLISHERS_FILENAME = "publishers.yaml"

TIER_SOURCE_PRIOR: dict[int, float] = {
    1: 1.2,
    2: 1.0,
    3: 0.8,
}

_LANG_CODE_RE = re.compile(r"^[a-z]{2,8}(?:-[a-z0-9]{2,8})?$")
_PG_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_PUBLISHER_ID_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_HOSTNAME_RE = re.compile(
    r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$"
)


class SeedValidationError(ValueError):
    """Raised when seed configuration files are missing, malformed, or invalid."""


def _validate_pg_identifier(value: str, field_name: str) -> str:
    normalized = value.strip().lower()
    if not _PG_IDENT_RE.fullmatch(normalized):
        raise ValueError(
            f"{field_name} must be a lowercase Postgres identifier matching "
            f"{_PG_IDENT_RE.pattern!r}, got {value!r}"
        )
    return normalized


def _validate_lang_code(value: str) -> str:
    normalized = value.strip().lower()
    if not _LANG_CODE_RE.fullmatch(normalized):
        raise ValueError(
            f"Invalid language code {value!r}: expected lowercase BCP-47-like code "
            "(for example 'en', 'fr', 'de')"
        )
    return normalized


def _validate_feed_url(value: str) -> str:
    url = value.strip()
    if not url or any(ch.isspace() for ch in url):
        raise ValueError(f"Invalid feed URL {value!r}: URL must be non-empty without whitespace")
    parsed = urlsplit(url)
    if parsed.scheme.lower() not in {"http", "https"}:
        raise ValueError(
            f"Invalid feed URL {value!r}: scheme must be 'http' or 'https', got {parsed.scheme!r}"
        )
    try:
        _ = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid feed URL {value!r}: {exc}") from exc
    if not parsed.netloc or not parsed.hostname:
        raise ValueError(f"Invalid feed URL {value!r}: missing hostname")
    return url


def _validate_article_host(value: str) -> str:
    raw = value.strip()
    if not raw:
        raise ValueError("article_hosts entries must be non-empty hostnames")
    if (
        "://" in raw
        or "/" in raw
        or "?" in raw
        or "#" in raw
        or ":" in raw
        or any(ch.isspace() for ch in raw)
    ):
        raise ValueError(
            f"Invalid article_hosts entry {value!r}: expected a bare hostname without "
            "scheme, path, query, port, or whitespace"
        )
    normalized = raw.lower()
    if len(normalized) > 253 or not _HOSTNAME_RE.fullmatch(normalized):
        raise ValueError(f"Invalid article_hosts hostname {value!r}")
    return normalized


class LanguageAnalyzerConfig(BaseModel):
    """Postgres full-text search analyzer configuration for one language (D11)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    base: str = Field(..., min_length=1)
    unaccent: bool = True
    ts_config: str = ""

    @model_validator(mode="before")
    @classmethod
    def _default_ts_config(cls, data: Any) -> Any:
        if isinstance(data, dict):
            unaccent = data.get("unaccent", True)
            if not isinstance(unaccent, bool):
                raise ValueError(f"unaccent must be a boolean, got {unaccent!r}")
            if not data.get("ts_config"):
                base = data.get("base")
                if isinstance(base, str) and base.strip():
                    normalized_base = base.strip().lower()
                    suffix = "_unaccent" if unaccent else ""
                    return {**data, "ts_config": f"{normalized_base}{suffix}"}
        return data

    @field_validator("base")
    @classmethod
    def _check_base(cls, value: str) -> str:
        return _validate_pg_identifier(value, "base")

    @field_validator("ts_config")
    @classmethod
    def _check_ts_config(cls, value: str) -> str:
        return _validate_pg_identifier(value, "ts_config")


class LanguagesConfig(BaseModel):
    """Configuration-driven mapping of language codes to Postgres FTS analyzers (§1, D11)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    languages: dict[str, LanguageAnalyzerConfig]

    @field_validator("languages", mode="before")
    @classmethod
    def _normalize_languages(cls, value: Any) -> Any:
        if not isinstance(value, dict) or not value:
            raise ValueError("languages must be a non-empty mapping of language codes to configs")
        normalized: dict[str, Any] = {}
        for raw_key, cfg in value.items():
            if not isinstance(raw_key, str):
                raise ValueError(f"Language code must be a string, got {raw_key!r}")
            code = _validate_lang_code(raw_key)
            if code in normalized:
                raise ValueError(f"Duplicate language code {code!r} in languages configuration")
            normalized[code] = cfg
        return normalized

    @property
    def supported_languages(self) -> frozenset[str]:
        """Return all configured language codes."""
        return frozenset(self.languages.keys())

    def get_language_config(self, lang: str) -> LanguageAnalyzerConfig:
        """Return the analyzer configuration for a language code."""
        key = lang.strip().lower()
        try:
            return self.languages[key]
        except KeyError as exc:
            raise KeyError(
                f"Unknown language {lang!r} (supported: {', '.join(sorted(self.languages))})"
            ) from exc


class PublisherConfig(BaseModel):
    """Single publisher entry in `seeds/publishers.yaml` (D2)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    lang: str = Field(..., min_length=2)
    tier: int
    feeds: list[str]
    article_hosts: list[str]
    article_path_allow: list[str] = Field(default_factory=list)

    _compiled_path_allow: tuple[re.Pattern[str], ...] = PrivateAttr(default=())

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        slug = value.strip()
        if not _PUBLISHER_ID_RE.fullmatch(slug):
            raise ValueError(
                f"Invalid publisher id {value!r}: expected lowercase slug matching "
                f"{_PUBLISHER_ID_RE.pattern!r}"
            )
        return slug

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Publisher name must be non-empty")
        return cleaned

    @field_validator("lang")
    @classmethod
    def _check_lang(cls, value: str) -> str:
        return _validate_lang_code(value)

    @field_validator("tier", mode="before")
    @classmethod
    def _check_tier(cls, value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value not in TIER_SOURCE_PRIOR:
            raise ValueError(f"tier must be an integer in {{1, 2, 3}}, got {value!r}")
        return value

    @field_validator("feeds")
    @classmethod
    def _check_feeds(cls, value: list[str]) -> list[str]:
        if not value:
            raise ValueError("feeds must be a non-empty list of http/https URLs")
        validated: list[str] = []
        seen: set[str] = set()
        for raw_url in value:
            url = _validate_feed_url(raw_url)
            if url in seen:
                raise ValueError(f"Duplicate feed URL {url!r}")
            seen.add(url)
            validated.append(url)
        return validated

    @field_validator("article_hosts")
    @classmethod
    def _check_article_hosts(cls, value: list[str]) -> list[str]:
        if not value:
            raise ValueError("article_hosts must be a non-empty list of hostnames")
        validated: list[str] = []
        seen: set[str] = set()
        for raw_host in value:
            host = _validate_article_host(raw_host)
            if host in seen:
                raise ValueError(f"Duplicate article_hosts entry {host!r}")
            seen.add(host)
            validated.append(host)
        return validated

    @field_validator("article_path_allow", mode="before")
    @classmethod
    def _normalize_article_path_allow(cls, value: Any) -> Any:
        if value is None:
            return []
        return value

    @field_validator("article_path_allow")
    @classmethod
    def _check_article_path_allow(cls, value: list[str]) -> list[str]:
        for pattern in value:
            if not pattern:
                raise ValueError("article_path_allow patterns must be non-empty regex strings")
        return value

    @model_validator(mode="after")
    def _compile_path_allow(self) -> PublisherConfig:
        compiled: list[re.Pattern[str]] = []
        for pattern in self.article_path_allow:
            try:
                compiled.append(re.compile(pattern))
            except re.error as exc:
                raise ValueError(
                    f"Invalid regex in article_path_allow {pattern!r} "
                    f"for publisher {self.id!r}: {exc}"
                ) from exc
        self._compiled_path_allow = tuple(compiled)
        return self

    @property
    def compiled_path_allow(self) -> tuple[re.Pattern[str], ...]:
        """Return pre-compiled `article_path_allow` regexes."""
        return self._compiled_path_allow

    @property
    def source_prior(self) -> float:
        """Return ranking `source_prior` in [0.8, 1.2] derived from `tier` (D12)."""
        return TIER_SOURCE_PRIOR[self.tier]

    def allows_path(self, path: str) -> bool:
        """Return whether an article URL path is permitted by `article_path_allow`."""
        if not self._compiled_path_allow:
            return True
        return any(pattern.search(path) is not None for pattern in self._compiled_path_allow)


class PublishersConfig(BaseModel):
    """Top-level structure of `seeds/publishers.yaml`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    publishers: list[PublisherConfig]

    @model_validator(mode="after")
    def _check_publishers(self) -> PublishersConfig:
        if not self.publishers:
            raise ValueError("publishers must contain at least one publisher entry")
        seen_ids: set[str] = set()
        for publisher in self.publishers:
            if publisher.id in seen_ids:
                raise ValueError(f"Duplicate publisher id {publisher.id!r}")
            seen_ids.add(publisher.id)
        return self


class SeedConfig(BaseModel):
    """Validated combined seed configuration (languages + publishers)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    languages: dict[str, LanguageAnalyzerConfig]
    publishers: list[PublisherConfig]

    _publishers_by_id: dict[str, PublisherConfig] = PrivateAttr(default_factory=dict)
    _publishers_by_host: dict[str, PublisherConfig] = PrivateAttr(default_factory=dict)

    @model_validator(mode="after")
    def _validate_and_index(self) -> SeedConfig:
        if not self.languages:
            raise ValueError("languages must contain at least one supported language")
        if not self.publishers:
            raise ValueError("publishers must contain at least one publisher entry")

        by_id: dict[str, PublisherConfig] = {}
        by_host: dict[str, PublisherConfig] = {}
        supported_list = ", ".join(sorted(self.languages))

        for publisher in self.publishers:
            if publisher.id in by_id:
                raise ValueError(f"Duplicate publisher id {publisher.id!r}")
            if publisher.lang not in self.languages:
                raise ValueError(
                    f"Publisher {publisher.id!r} references unknown language "
                    f"{publisher.lang!r} (supported: {supported_list})"
                )
            by_id[publisher.id] = publisher
            for host in publisher.article_hosts:
                by_host.setdefault(host, publisher)

        self._publishers_by_id = by_id
        self._publishers_by_host = by_host
        return self

    @property
    def supported_languages(self) -> frozenset[str]:
        """Return all configured language codes."""
        return frozenset(self.languages.keys())

    @property
    def all_article_hosts(self) -> frozenset[str]:
        """Return all lowercased article hosts across all configured publishers."""
        return frozenset(self._publishers_by_host.keys())

    def get_publisher(self, source_id: str) -> PublisherConfig:
        """Look up a publisher by its slug `id`."""
        try:
            return self._publishers_by_id[source_id]
        except KeyError as exc:
            raise KeyError(f"Unknown publisher id: {source_id!r}") from exc

    def get_language_config(self, lang: str) -> LanguageAnalyzerConfig:
        """Look up the Postgres text-search analyzer config for a language code."""
        key = lang.strip().lower()
        try:
            return self.languages[key]
        except KeyError as exc:
            raise KeyError(
                f"Unknown language {lang!r} (supported: {', '.join(sorted(self.languages))})"
            ) from exc

    def publisher_for_article_host(self, host: str) -> PublisherConfig | None:
        """Return the publisher matching an article hostname, or `None` if unknown."""
        normalized = host.strip().lower().rstrip(".")
        if not normalized:
            return None
        return self._publishers_by_host.get(normalized)


def _load_yaml_mapping(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise SeedValidationError(f"Seed configuration file not found: {path}")
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        raise SeedValidationError(f"Failed to parse YAML in {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise SeedValidationError(f"Expected a YAML mapping at top level in {path}")
    return raw


def _format_validation_error(context: str, exc: ValidationError) -> str:
    details: list[str] = []
    for err in exc.errors():
        loc = ".".join(str(part) for part in err.get("loc", ()))
        msg = err.get("msg", "validation error")
        details.append(f"{loc}: {msg}" if loc else msg)
    return f"Invalid seed configuration ({context}): {'; '.join(details)}"


def load_languages_config(path: Path | None = None) -> LanguagesConfig:
    """Load and validate the language analyzer mapping YAML file."""
    target = (
        get_settings().seeds_dir / DEFAULT_LANGUAGES_FILENAME
        if path is None
        else (path / DEFAULT_LANGUAGES_FILENAME if path.is_dir() else path)
    )
    data = _load_yaml_mapping(target)
    try:
        return LanguagesConfig.model_validate(data)
    except ValidationError as exc:
        raise SeedValidationError(_format_validation_error(str(target), exc)) from exc


def load_publishers_config(path: Path | None = None) -> PublishersConfig:
    """Load and validate the publishers seed YAML file."""
    target = (
        get_settings().seeds_dir / DEFAULT_PUBLISHERS_FILENAME
        if path is None
        else (path / DEFAULT_PUBLISHERS_FILENAME if path.is_dir() else path)
    )
    data = _load_yaml_mapping(target)
    try:
        return PublishersConfig.model_validate(data)
    except ValidationError as exc:
        raise SeedValidationError(_format_validation_error(str(target), exc)) from exc


def load_seed_config(seeds_dir: Path | None = None) -> SeedConfig:
    """Load and cross-validate `languages.yaml` and `publishers.yaml` from `seeds_dir`."""
    resolved_dir = seeds_dir if seeds_dir is not None else get_settings().seeds_dir
    languages_cfg = load_languages_config(resolved_dir / DEFAULT_LANGUAGES_FILENAME)
    publishers_cfg = load_publishers_config(resolved_dir / DEFAULT_PUBLISHERS_FILENAME)
    try:
        return SeedConfig(
            languages=languages_cfg.languages,
            publishers=publishers_cfg.publishers,
        )
    except ValidationError as exc:
        raise SeedValidationError(_format_validation_error(str(resolved_dir), exc)) from exc
