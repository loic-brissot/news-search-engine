from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from nse.seeds import (
    LanguageAnalyzerConfig,
    PublisherConfig,
    SeedConfig,
    SeedValidationError,
    load_languages_config,
    load_publishers_config,
    load_seed_config,
)


def _write_yaml(path: Path, payload: Any) -> Path:
    path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
    return path


def _write_seed_pair(
    seeds_dir: Path,
    *,
    languages: dict[str, Any] | None = None,
    publishers: list[dict[str, Any]] | None = None,
) -> Path:
    default_languages: dict[str, Any] = {
        "en": {"base": "english", "unaccent": True, "ts_config": "english_unaccent"},
        "fr": {"base": "french", "unaccent": True, "ts_config": "french_unaccent"},
        "de": {"base": "german", "unaccent": True, "ts_config": "german_unaccent"},
    }
    default_publishers: list[dict[str, Any]] = [
        {
            "id": "example-news",
            "name": "Example News",
            "lang": "en",
            "tier": 2,
            "feeds": ["https://feeds.example.com/rss.xml"],
            "article_hosts": ["www.example.com"],
            "article_path_allow": ["^/news/"],
        }
    ]
    _write_yaml(
        seeds_dir / "languages.yaml",
        {"languages": default_languages if languages is None else languages},
    )
    _write_yaml(
        seeds_dir / "publishers.yaml",
        {"publishers": default_publishers if publishers is None else publishers},
    )
    return seeds_dir


def test_load_real_seed_config() -> None:
    seed = load_seed_config()

    assert seed.supported_languages == frozenset({"en", "fr", "de"})

    en = seed.get_language_config("en")
    assert en == LanguageAnalyzerConfig(base="english", unaccent=True, ts_config="english_unaccent")
    fr = seed.get_language_config("fr")
    assert fr == LanguageAnalyzerConfig(base="french", unaccent=True, ts_config="french_unaccent")
    de = seed.get_language_config("de")
    assert de == LanguageAnalyzerConfig(base="german", unaccent=True, ts_config="german_unaccent")

    bbc = seed.get_publisher("bbc-news")
    assert bbc.name == "BBC News"
    assert bbc.lang == "en"
    assert bbc.tier == 1
    assert bbc.source_prior == pytest.approx(1.2)
    assert bbc.feeds == [
        "https://feeds.bbci.co.uk/news/rss.xml",
        "https://feeds.bbci.co.uk/news/world/rss.xml",
    ]
    assert bbc.article_hosts == ["www.bbc.co.uk", "www.bbc.com"]
    assert bbc.article_path_allow == ["^/news/"]
    assert len(bbc.compiled_path_allow) == 1
    assert isinstance(bbc.compiled_path_allow[0], re.Pattern)

    assert seed.publisher_for_article_host("www.bbc.co.uk") == bbc
    assert seed.publisher_for_article_host("WWW.BBC.COM.") == bbc
    assert seed.publisher_for_article_host("unknown.example.org") is None


def test_individual_loaders_work_with_default_paths() -> None:
    languages_cfg = load_languages_config()
    publishers_cfg = load_publishers_config()

    assert languages_cfg.supported_languages == frozenset({"en", "fr", "de"})
    assert any(p.id == "bbc-news" for p in publishers_cfg.publishers)


def test_real_seed_meets_task20_invariants() -> None:
    seed = load_seed_config()

    publishers = seed.publishers
    assert len(publishers) >= 55

    all_feeds = [feed_url for pub in publishers for feed_url in pub.feeds]
    assert len(all_feeds) >= 140

    publisher_ids = [pub.id for pub in publishers]
    assert len(publisher_ids) == len(set(publisher_ids))
    assert len(all_feeds) == len(set(all_feeds))

    by_lang: dict[str, int] = {"en": 0, "fr": 0, "de": 0}
    seen_article_hosts: set[str] = set()
    for pub in publishers:
        assert pub.lang in {"en", "fr", "de"}
        assert pub.tier in {1, 2, 3}
        assert len(pub.article_hosts) >= 1
        assert len(pub.feeds) >= 1
        by_lang[pub.lang] += 1
        for host in pub.article_hosts:
            assert host not in seen_article_hosts, f"Duplicate article_host {host!r}"
            seen_article_hosts.add(host)

    assert by_lang["en"] >= 12
    assert by_lang["fr"] >= 12
    assert by_lang["de"] >= 12
    assert by_lang["fr"] > by_lang["en"]
    assert by_lang["fr"] > by_lang["de"]


def test_adding_new_language_purely_via_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _write_seed_pair(
        tmp_path,
        languages={
            "en": {"base": "english", "unaccent": True, "ts_config": "english_unaccent"},
            "es": {"base": "spanish", "unaccent": True},
        },
        publishers=[
            {
                "id": "el-pais",
                "name": "El Pais",
                "lang": "es",
                "tier": 1,
                "feeds": ["https://feeds.elpais.com/mrss-s/pages/ep/site/elpais.com/portada"],
                "article_hosts": ["elpais.com"],
            }
        ],
    )
    monkeypatch.setenv("NSE_SEEDS_DIR", str(tmp_path))

    seed = load_seed_config()
    assert seed.supported_languages == frozenset({"en", "es"})
    es = seed.get_language_config("ES")
    assert es.base == "spanish"
    assert es.unaccent is True
    assert es.ts_config == "spanish_unaccent"

    pub = seed.get_publisher("el-pais")
    assert pub.lang == "es"
    assert pub.allows_path("/internacional/2026-11-30/story.html") is True


def test_language_ts_config_defaults_without_unaccent() -> None:
    cfg = LanguageAnalyzerConfig(base="spanish", unaccent=False)
    assert cfg.ts_config == "spanish"


def test_unknown_language_fails_with_clear_message(tmp_path: Path) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "el-mundo",
                "name": "El Mundo",
                "lang": "es",
                "tier": 2,
                "feeds": ["https://e00-elmundo.uecdn.es/elmundo/rss/portada.xml"],
                "article_hosts": ["www.elmundo.es"],
            }
        ],
    )

    with pytest.raises(SeedValidationError) as exc_info:
        load_seed_config(tmp_path)

    message = str(exc_info.value)
    assert "el-mundo" in message
    assert "es" in message
    assert "unknown language" in message.lower()


def test_duplicate_publisher_id_fails_with_clear_message(tmp_path: Path) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "bbc-news",
                "name": "BBC News",
                "lang": "en",
                "tier": 1,
                "feeds": ["https://feeds.bbci.co.uk/news/rss.xml"],
                "article_hosts": ["www.bbc.co.uk"],
            },
            {
                "id": "bbc-news",
                "name": "BBC Duplicate",
                "lang": "en",
                "tier": 2,
                "feeds": ["https://feeds.bbci.co.uk/news/world/rss.xml"],
                "article_hosts": ["www.bbc.com"],
            },
        ],
    )

    with pytest.raises(SeedValidationError, match=r"Duplicate publisher id 'bbc-news'"):
        load_seed_config(tmp_path)


def test_missing_article_hosts_fails(tmp_path: Path) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "no-hosts",
                "name": "No Hosts",
                "lang": "en",
                "tier": 2,
                "feeds": ["https://example.com/rss.xml"],
            }
        ],
    )

    with pytest.raises(SeedValidationError, match="article_hosts"):
        load_seed_config(tmp_path)


def test_empty_article_hosts_fails(tmp_path: Path) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "empty-hosts",
                "name": "Empty Hosts",
                "lang": "en",
                "tier": 2,
                "feeds": ["https://example.com/rss.xml"],
                "article_hosts": [],
            }
        ],
    )

    with pytest.raises(SeedValidationError, match="article_hosts"):
        load_seed_config(tmp_path)


@pytest.mark.parametrize(
    "bad_host",
    [
        "https://www.bbc.co.uk",
        "www.bbc.co.uk/news",
        "www.bbc.co.uk:443",
        "not a host",
        "localhost",
        "",
    ],
)
def test_invalid_article_host_format_fails(tmp_path: Path, bad_host: str) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "bad-host",
                "name": "Bad Host",
                "lang": "en",
                "tier": 2,
                "feeds": ["https://example.com/rss.xml"],
                "article_hosts": [bad_host],
            }
        ],
    )

    with pytest.raises(SeedValidationError, match="article_hosts"):
        load_seed_config(tmp_path)


def test_missing_or_empty_feeds_fails(tmp_path: Path) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "empty-feeds",
                "name": "Empty Feeds",
                "lang": "en",
                "tier": 2,
                "feeds": [],
                "article_hosts": ["www.example.com"],
            }
        ],
    )
    with pytest.raises(SeedValidationError, match="feeds"):
        load_seed_config(tmp_path)

    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "missing-feeds",
                "name": "Missing Feeds",
                "lang": "en",
                "tier": 2,
                "article_hosts": ["www.example.com"],
            }
        ],
    )
    with pytest.raises(SeedValidationError, match="feeds"):
        load_seed_config(tmp_path)


@pytest.mark.parametrize(
    "bad_url",
    [
        "ftp://feeds.example.com/rss.xml",
        "feeds.example.com/rss.xml",
        "https:///no-host",
        "https://feeds.example.com/has space.xml",
        "",
    ],
)
def test_invalid_feed_url_fails(tmp_path: Path, bad_url: str) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "bad-feed",
                "name": "Bad Feed",
                "lang": "en",
                "tier": 2,
                "feeds": [bad_url],
                "article_hosts": ["www.example.com"],
            }
        ],
    )

    with pytest.raises(SeedValidationError, match="Invalid feed URL"):
        load_seed_config(tmp_path)


def test_invalid_article_path_allow_regex_fails_with_pattern_and_error(tmp_path: Path) -> None:
    bad_pattern = "^/news/[unclosed"
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "bad-regex",
                "name": "Bad Regex",
                "lang": "en",
                "tier": 2,
                "feeds": ["https://feeds.example.com/rss.xml"],
                "article_hosts": ["www.example.com"],
                "article_path_allow": [bad_pattern],
            }
        ],
    )

    with pytest.raises(SeedValidationError) as exc_info:
        load_seed_config(tmp_path)

    message = str(exc_info.value)
    assert bad_pattern in message
    assert "bad-regex" in message
    assert "unterminated character set" in message.lower()


@pytest.mark.parametrize("bad_tier", [0, 4, -1, True, 1.5, "1"])
def test_invalid_tier_fails(tmp_path: Path, bad_tier: Any) -> None:
    _write_seed_pair(
        tmp_path,
        publishers=[
            {
                "id": "bad-tier",
                "name": "Bad Tier",
                "lang": "en",
                "tier": bad_tier,
                "feeds": ["https://feeds.example.com/rss.xml"],
                "article_hosts": ["www.example.com"],
            }
        ],
    )

    with pytest.raises(SeedValidationError, match="tier"):
        load_seed_config(tmp_path)


def test_allows_path_behavior() -> None:
    restricted = PublisherConfig(
        id="bbc-news",
        name="BBC News",
        lang="en",
        tier=1,
        feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
        article_hosts=["www.bbc.co.uk"],
        article_path_allow=["^/news/", "^/world/"],
    )
    assert restricted.allows_path("/news/articles/c4g7xk2v9q1o") is True
    assert restricted.allows_path("/world/europe-123") is True
    assert restricted.allows_path("/sport/football/123") is False
    assert restricted.allows_path("/iplayer/episode/abc") is False

    unrestricted = PublisherConfig(
        id="open-news",
        name="Open News",
        lang="fr",
        tier=2,
        feeds=["https://example.fr/rss.xml"],
        article_hosts=["www.example.fr"],
    )
    assert unrestricted.article_path_allow == []
    assert unrestricted.allows_path("/anything/at/all") is True
    assert unrestricted.allows_path("/") is True


@pytest.mark.parametrize(
    ("tier", "expected_prior"),
    [
        (1, 1.2),
        (2, 1.0),
        (3, 0.8),
    ],
)
def test_source_prior_from_tier(tier: int, expected_prior: float) -> None:
    pub = PublisherConfig(
        id=f"tier-{tier}-pub",
        name=f"Tier {tier}",
        lang="de",
        tier=tier,
        feeds=["https://example.de/rss.xml"],
        article_hosts=["www.example.de"],
    )
    assert 0.8 <= pub.source_prior <= 1.2
    assert pub.source_prior == pytest.approx(expected_prior)


def test_publisher_for_article_host_and_lookups() -> None:
    seed = SeedConfig(
        languages={
            "en": LanguageAnalyzerConfig(base="english", unaccent=True),
            "fr": LanguageAnalyzerConfig(base="french", unaccent=True),
        },
        publishers=[
            PublisherConfig(
                id="bbc-news",
                name="BBC News",
                lang="en",
                tier=1,
                feeds=["https://feeds.bbci.co.uk/news/rss.xml"],
                article_hosts=["WWW.BBC.CO.UK", "www.bbc.com"],
            ),
            PublisherConfig(
                id="le-monde",
                name="Le Monde",
                lang="fr",
                tier=1,
                feeds=["https://www.lemonde.fr/rss/une.xml"],
                article_hosts=["www.lemonde.fr"],
            ),
        ],
    )

    assert seed.get_publisher("bbc-news").article_hosts == ["www.bbc.co.uk", "www.bbc.com"]
    assert seed.publisher_for_article_host("www.bbc.co.uk") == seed.get_publisher("bbc-news")
    assert seed.publisher_for_article_host("  WWW.LEMONDE.FR. ") == seed.get_publisher("le-monde")
    assert seed.publisher_for_article_host("") is None
    assert seed.publisher_for_article_host("other.example.com") is None
    assert seed.all_article_hosts == frozenset({"www.bbc.co.uk", "www.bbc.com", "www.lemonde.fr"})

    with pytest.raises(KeyError, match="Unknown publisher id"):
        seed.get_publisher("does-not-exist")
    with pytest.raises(KeyError, match="Unknown language"):
        seed.get_language_config("it")


def test_missing_or_malformed_yaml_files_fail(tmp_path: Path) -> None:
    with pytest.raises(SeedValidationError, match="not found"):
        load_seed_config(tmp_path)

    (tmp_path / "languages.yaml").write_text(":\n  - [invalid\n", encoding="utf-8")
    with pytest.raises(SeedValidationError, match="Failed to parse YAML"):
        load_languages_config(tmp_path / "languages.yaml")

    (tmp_path / "languages.yaml").write_text("- not-a-mapping\n", encoding="utf-8")
    with pytest.raises(SeedValidationError, match="Expected a YAML mapping"):
        load_languages_config(tmp_path / "languages.yaml")
