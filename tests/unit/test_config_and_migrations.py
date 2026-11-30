from pathlib import Path

import pytest

from nse.config import Settings
from nse.db.migrate import discover_migrations


def test_settings_defaults(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    for key in (
        "NSE_PG_PORT",
        "NSE_MOTO_PORT",
        "NSE_DATABASE_URL",
        "NSE_AWS_ENDPOINT_URL",
        "NSE_AWS_REGION",
        "NSE_ICEBERG_CATALOG_TYPE",
        "NSE_ICEBERG_SQL_URI",
        "NSE_ICEBERG_WAREHOUSE",
        "NSE_STAGING_RETENTION_DAYS",
        "NSE_SWEEPER_INTERVAL_SECONDS",
        "NSE_LAKE_COMMIT_INTERVAL_SECONDS",
        "NSE_SEEDS_DIR",
        "NSE_EMBEDDING_MODEL_DIR",
        "NSE_LID_MODEL_PATH",
        "NSE_USER_AGENT",
        "NSE_FEED_POLL_INTERVAL_SECONDS",
        "NSE_HTTP_TIMEOUT_SECONDS",
    ):
        monkeypatch.delenv(key, raising=False)

    settings = Settings()
    assert settings.database_url == "postgresql://nse:nse@localhost:5432/nse"
    assert settings.aws_endpoint_url == "http://localhost:5055"
    assert settings.aws_region == "eu-west-1"
    assert settings.all_buckets == ("nse-bronze", "nse-staging", "nse-quarantine", "nse-lake")
    assert settings.all_queues == (
        "nse-process",
        "nse-article-fetch",
        "nse-index-live",
        "nse-index-backfill",
    )
    assert settings.iceberg_catalog_type == "sql"
    assert settings.resolved_iceberg_sql_uri.startswith("sqlite:////")
    assert settings.resolved_iceberg_warehouse.startswith("file:///")
    assert settings.seeds_dir.is_dir()
    assert (settings.seeds_dir / "publishers.yaml").is_file()
    assert (settings.seeds_dir / "languages.yaml").is_file()
    assert settings.embedding_model_dir.name == "multilingual-e5-small"
    assert settings.lid_model_path.name == "lid.176.ftz"
    assert settings.user_agent.startswith("NewsSearchEngineBot/0.1 (+")
    assert "; " in settings.user_agent
    assert settings.feed_poll_interval_seconds == 300
    assert settings.http_timeout_seconds == 15.0
    assert settings.staging_retention_days == 7
    assert settings.sweeper_interval_seconds == 60
    assert settings.lake_commit_interval_seconds == 300


def test_settings_port_overrides_and_aws_mode(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("NSE_PG_PORT", "55432")
    monkeypatch.setenv("NSE_MOTO_PORT", "5099")
    monkeypatch.delenv("NSE_DATABASE_URL", raising=False)
    monkeypatch.delenv("NSE_AWS_ENDPOINT_URL", raising=False)

    local = Settings()
    assert local.database_url == "postgresql://nse:nse@localhost:55432/nse"
    assert local.aws_endpoint_url == "http://localhost:5099"

    monkeypatch.setenv("NSE_AWS_ENDPOINT_URL", "")
    monkeypatch.setenv("NSE_ICEBERG_CATALOG_TYPE", "glue")
    monkeypatch.setenv("NSE_ICEBERG_WAREHOUSE", "s3://nse-lake/silver")

    aws = Settings()
    assert aws.aws_endpoint_url is None
    assert aws.iceberg_catalog_type == "glue"
    assert aws.iceberg_warehouse_local_path is None
    assert aws.resolved_iceberg_warehouse == "s3://nse-lake/silver"


def test_discover_migrations_default() -> None:
    migrations = discover_migrations()
    assert len(migrations) >= 1
    assert migrations[0].version == "0001"
    assert migrations[0].filename == "0001_init_schemas.sql"
    assert "CREATE EXTENSION IF NOT EXISTS vector" in migrations[0].sql
    assert "CREATE EXTENSION IF NOT EXISTS unaccent" in migrations[0].sql


def test_discover_migrations_validation(tmp_path: Path) -> None:
    (tmp_path / "0002_second.sql").write_text("SELECT 2;", encoding="utf-8")
    (tmp_path / "0001_first.sql").write_text("SELECT 1;", encoding="utf-8")
    ordered = discover_migrations(tmp_path)
    assert [m.filename for m in ordered] == ["0001_first.sql", "0002_second.sql"]

    (tmp_path / "bad_name.sql").write_text("SELECT 0;", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid migration filename"):
        discover_migrations(tmp_path)


def test_discover_migrations_duplicate_version(tmp_path: Path) -> None:
    (tmp_path / "0001_a.sql").write_text("SELECT 1;", encoding="utf-8")
    (tmp_path / "0001_b.sql").write_text("SELECT 2;", encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate migration version"):
        discover_migrations(tmp_path)
