"""Centralized runtime configuration loaded from environment variables."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_USER_AGENT = (
    "NewsSearchEngineBot/0.1 "
    "(+https://github.com/loic-brissot/news-search-engine; contact@news-search-engine.local)"
)


def _default_seeds_dir() -> Path:
    """Locate the default seeds directory for both source checkouts and container images."""
    repo_candidate = Path(__file__).resolve().parents[2] / "seeds"
    if repo_candidate.is_dir():
        return repo_candidate
    cwd_candidate = Path.cwd() / "seeds"
    if cwd_candidate.is_dir():
        return cwd_candidate
    return Path("seeds")


def _default_embedding_model_dir() -> Path:
    """Locate the default local ONNX embedding model directory."""
    repo_root = Path(__file__).resolve().parents[2]
    if (repo_root / "pyproject.toml").is_file():
        return repo_root / "models" / "multilingual-e5-small"
    cwd_candidate = Path.cwd() / "models" / "multilingual-e5-small"
    if cwd_candidate.is_dir():
        return cwd_candidate
    return Path("models") / "multilingual-e5-small"


def _default_lid_model_path() -> Path:
    """Locate the default fastText `lid.176.ftz` language identification model path."""
    repo_root = Path(__file__).resolve().parents[2]
    if (repo_root / "pyproject.toml").is_file():
        return repo_root / "models" / "lid.176.ftz"
    cwd_candidate = Path.cwd() / "models" / "lid.176.ftz"
    if cwd_candidate.is_file():
        return cwd_candidate
    return Path("models") / "lid.176.ftz"


def validate_retention_config(
    body_retention_days: int,
    serve_retention_days: int,
) -> None:
    """Enforce body retention >= serving window (§4.4, §6)."""
    if isinstance(body_retention_days, bool) or body_retention_days < 1:
        raise ValueError(f"lake_bodies_retention_days must be >= 1, got {body_retention_days!r}")
    if isinstance(serve_retention_days, bool) or serve_retention_days < 1:
        raise ValueError(f"serve_retention_days must be >= 1, got {serve_retention_days!r}")
    if body_retention_days < serve_retention_days:
        raise ValueError(
            f"Invalid retention configuration: lake_bodies_retention_days "
            f"({body_retention_days}) must be >= serve_retention_days "
            f"({serve_retention_days}) so serve.articles can be rebuilt with full fidelity."
        )


class Settings(BaseSettings):
    """Application settings with defaults matching the local development stack."""

    model_config = SettingsConfigDict(
        env_prefix="NSE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Local port overrides (used when full URLs are not explicitly set)
    pg_port: int = Field(default=5432)
    moto_port: int = Field(default=5055)

    # Postgres
    database_url: str = Field(default="")

    # AWS / moto
    aws_endpoint_url: str | None = Field(default="__UNSET__")
    aws_region: str = Field(default="eu-west-1")
    aws_access_key_id: str = Field(default="testing")
    aws_secret_access_key: str = Field(default="testing")

    # S3 buckets
    bronze_bucket: str = Field(default="nse-bronze")
    staging_bucket: str = Field(default="nse-staging")
    quarantine_bucket: str = Field(default="nse-quarantine")
    lake_bucket: str = Field(default="nse-lake")

    # SQS queues
    queue_process: str = Field(default="nse-process")
    queue_article_fetch: str = Field(default="nse-article-fetch")
    queue_index_live: str = Field(default="nse-index-live")
    queue_index_backfill: str = Field(default="nse-index-backfill")

    # Iceberg catalog & lake committer (D10, §4.4, §6)
    iceberg_catalog_type: Literal["sql", "glue"] = Field(default="sql")
    iceberg_sql_uri: str = Field(default="sqlite:///.local-stack/iceberg/catalog.db")
    iceberg_warehouse: str = Field(default=".local-stack/iceberg/warehouse")
    iceberg_namespace: str = Field(default="silver")
    athena_workgroup: str = Field(default="nse")
    staging_retention_days: int = Field(default=7, ge=1)
    sweeper_interval_seconds: int = Field(default=60, ge=1)
    lake_commit_interval_seconds: int = Field(default=300, ge=1)
    lake_articles_retention_days: int = Field(default=90, ge=1)
    lake_aliases_retention_days: int = Field(default=90, ge=1)
    lake_bodies_retention_days: int = Field(default=30, ge=1)
    lake_fetch_log_retention_days: int = Field(default=30, ge=1)
    lake_rejections_retention_days: int = Field(default=30, ge=1)

    # Postgres retention windows (§4.4, §6)
    serve_retention_days: int = Field(default=30, ge=1)
    ctl_retention_days: int = Field(default=90, ge=1)
    ops_retention_days: int = Field(default=7, ge=1)

    # Seed configuration
    seeds_dir: Path = Field(default_factory=_default_seeds_dir)

    # Local ONNX embedding model directory (D14)
    embedding_model_dir: Path = Field(default_factory=_default_embedding_model_dir)

    # fastText language identification model path (D8, §5.2)
    lid_model_path: Path = Field(default_factory=_default_lid_model_path)

    # HTTP polling and fetching (D5)
    user_agent: str = Field(default=DEFAULT_USER_AGENT, min_length=1)
    feed_poll_interval_seconds: int = Field(default=300, ge=1)
    http_timeout_seconds: float = Field(default=15.0, gt=0.0)
    cc_news_base_url: str = Field(default="https://data.commoncrawl.org", min_length=1)

    # CloudWatch custom metrics (D18, §8)
    metrics_enabled: bool | None = Field(default=None)
    metrics_publish_interval_seconds: int = Field(default=60, ge=1)

    # API server & in-process caching (D15)
    api_host: str = Field(default="0.0.0.0")
    api_port: int = Field(default=8000)
    origin_verify_secret: str = Field(default="")
    ui_basic_auth_username: str = Field(default="nse", min_length=1)
    ui_basic_auth_password: str = Field(default="nse-local-dev", min_length=1)
    rate_limit_enabled: bool = Field(default=True)
    rate_limit_api_per_minute: float = Field(default=120.0, ge=0.0)
    rate_limit_api_burst: int = Field(default=30, ge=1)
    rate_limit_ip_per_minute: float = Field(default=120.0, ge=0.0)
    rate_limit_ip_burst: int = Field(default=30, ge=1)
    search_result_cache_ttl_seconds: int = Field(default=120, ge=0)
    search_result_cache_maxsize: int = Field(default=1024, ge=0)
    query_embedding_cache_ttl_seconds: int = Field(default=86400, ge=0)
    query_embedding_cache_maxsize: int = Field(default=4096, ge=0)

    @field_validator("aws_endpoint_url", mode="before")
    @classmethod
    def _normalize_endpoint_url(cls, value: object) -> object:
        if isinstance(value, str) and value.strip().lower() in {"", "none", "null"}:
            return None
        return value

    @field_validator("cc_news_base_url", mode="after")
    @classmethod
    def _validate_cc_news_base_url(cls, value: str) -> str:
        normalized = value.strip().rstrip("/")
        if not normalized.startswith("https://"):
            raise ValueError(f"cc_news_base_url must use https://, got {value!r}")
        return normalized

    @model_validator(mode="after")
    def _apply_port_defaults(self) -> Settings:
        if not self.database_url:
            self.database_url = f"postgresql://nse:nse@localhost:{self.pg_port}/nse"
        if self.aws_endpoint_url == "__UNSET__":
            if self.iceberg_catalog_type == "glue":
                self.aws_endpoint_url = None
            else:
                self.aws_endpoint_url = f"http://localhost:{self.moto_port}"
        if self.metrics_enabled is None:
            self.metrics_enabled = self.aws_endpoint_url is None
        validate_retention_config(
            self.lake_bodies_retention_days,
            self.serve_retention_days,
        )
        return self

    @property
    def all_buckets(self) -> tuple[str, ...]:
        return (
            self.bronze_bucket,
            self.staging_bucket,
            self.quarantine_bucket,
            self.lake_bucket,
        )

    @property
    def all_queues(self) -> tuple[str, ...]:
        return (
            self.queue_process,
            self.queue_article_fetch,
            self.queue_index_live,
            self.queue_index_backfill,
        )

    @property
    def iceberg_sqlite_path(self) -> Path | None:
        """Return local filesystem path for a SQLite catalog URI, if applicable."""
        prefix = "sqlite:///"
        if not self.iceberg_sql_uri.startswith(prefix):
            return None
        raw_path = self.iceberg_sql_uri[len(prefix) :]
        if not raw_path or raw_path == ":memory:":
            return None
        return Path(raw_path).resolve()

    @property
    def resolved_iceberg_sql_uri(self) -> str:
        """Return an absolute SQLite URI when backed by a local file."""
        sqlite_path = self.iceberg_sqlite_path
        if sqlite_path is None:
            return self.iceberg_sql_uri
        return f"sqlite:///{sqlite_path}"

    @property
    def iceberg_warehouse_local_path(self) -> Path | None:
        """Return local filesystem path for the Iceberg warehouse, if not remote."""
        if self.iceberg_warehouse.startswith(("s3://", "s3a://")):
            return None
        if self.iceberg_warehouse.startswith("file://"):
            return Path(self.iceberg_warehouse.removeprefix("file://")).resolve()
        return Path(self.iceberg_warehouse).resolve()

    @property
    def resolved_iceberg_warehouse(self) -> str:
        """Return a warehouse URI (`file:///...` locally or `s3://...` remotely)."""
        local_path = self.iceberg_warehouse_local_path
        if local_path is None:
            return self.iceberg_warehouse
        return f"file://{local_path}"


def get_settings() -> Settings:
    """Load settings from the current environment."""
    return Settings()
