"""Table-driven unit tests for URL normalization and deterministic article IDs (D7)."""

from __future__ import annotations

import hashlib

import pytest

from nse.urls import (
    DEFAULT_TRACKING_PARAM_PREFIXES,
    DEFAULT_TRACKING_PARAMS,
    InvalidUrlError,
    compute_article_id,
    extract_url_host,
    normalize_url,
    url_sha256,
)


@pytest.mark.parametrize(
    ("raw_url", "expected"),
    [
        # Scheme & host lowercasing
        ("HTTPS://WWW.BBC.CO.UK/news/1", "https://www.bbc.co.uk/news/1"),
        ("HTTP://LeMonde.FR/economie/article.html", "http://lemonde.fr/economie/article.html"),
        # Leading/trailing whitespace trimmed
        ("  https://www.bbc.co.uk/news/1 \n", "https://www.bbc.co.uk/news/1"),
        # Empty path normalized to /
        ("https://example.com", "https://example.com/"),
        ("https://example.com?b=2&a=1", "https://example.com/?a=1&b=2"),
        # Non-empty path and percent-encoding preserved cleanly
        (
            "https://example.com/news/caf%C3%A9/2026%2F11",
            "https://example.com/news/caf%C3%A9/2026%2F11",
        ),
        # Fragment dropped
        ("https://example.com/article#section-2", "https://example.com/article"),
        ("https://example.com/article?id=5#top", "https://example.com/article?id=5"),
        # Default ports dropped
        ("http://example.com:80/a", "http://example.com/a"),
        ("https://example.com:443/a", "https://example.com/a"),
        ("http://example.com:/a", "http://example.com/a"),
        # Non-default ports preserved (including swapped 443 on http / 80 on https)
        ("http://example.com:8080/a", "http://example.com:8080/a"),
        ("https://example.com:8443/a", "https://example.com:8443/a"),
        ("http://example.com:443/a", "http://example.com:443/a"),
        ("https://example.com:80/a", "https://example.com:80/a"),
        # IPv6 hosts
        ("http://[2001:DB8::1]:80/a", "http://[2001:db8::1]/a"),
        ("https://[2001:DB8::1]:8443/a", "https://[2001:db8::1]:8443/a"),
        # Tracking params stripped (utm_*, ns_*, xtor, at_medium, fbclid, gclid, ocid)
        (
            "https://example.com/story?utm_source=rss&utm_medium=feed&utm_campaign=daily",
            "https://example.com/story",
        ),
        (
            "https://example.com/story?UTM_TERM=breaking&Utm_Content=card&id=10",
            "https://example.com/story?id=10",
        ),
        (
            "https://www.lemonde.fr/story?xtor=RSS-3208&at_medium=email",
            "https://www.lemonde.fr/story",
        ),
        (
            "https://example.com/story?fbclid=IwAR123&gclid=Cj0KCQ&ocid=socialflow",
            "https://example.com/story",
        ),
        (
            "https://www.bbc.co.uk/news/1?ns_mchannel=social&ns_campaign=bbc_breaking&NS_SOURCE=x",
            "https://www.bbc.co.uk/news/1",
        ),
        (
            "https://example.com/story?XTOR=RSS-1&FBCLID=abc&GCLID=def&OCID=ghi&AT_MEDIUM=push&keep=yes",
            "https://example.com/story?keep=yes",
        ),
        # Non-tracking query params preserved and deterministically sorted
        (
            "https://example.com/search?z=9&a=1&m=5",
            "https://example.com/search?a=1&m=5&z=9",
        ),
        # Repeated multi-valued query parameters preserved in sorted order
        (
            "https://example.com/search?tag=world&tag=ai&tag=economy&utm_source=feed",
            "https://example.com/search?tag=ai&tag=economy&tag=world",
        ),
        # Blank query parameter values preserved
        (
            "https://example.com/view?flag=&a=1",
            "https://example.com/view?a=1&flag=",
        ),
        # Combined rules
        (
            "HTTPS://WWW.BBC.CO.UK:443/news/articles/c1?b=2&utm_source=rss&a=1&fbclid=xyz#comments",
            "https://www.bbc.co.uk/news/articles/c1?a=1&b=2",
        ),
    ],
)
def test_normalize_url_rules(raw_url: str, expected: str) -> None:
    assert normalize_url(raw_url) == expected


def test_normalize_url_custom_tracking_config() -> None:
    url = "https://example.com/a?utm_source=rss&custom_ref=1&trk_id=99&page=2"

    # Override defaults with custom exact and prefix rules.
    assert (
        normalize_url(
            url,
            tracking_params=("custom_ref",),
            tracking_prefixes=("trk_",),
        )
        == "https://example.com/a?page=2&utm_source=rss"
    )

    # Disabling tracking stripping keeps all parameters sorted.
    assert (
        normalize_url(url, tracking_params=(), tracking_prefixes=())
        == "https://example.com/a?custom_ref=1&page=2&trk_id=99&utm_source=rss"
    )

    # Sanity-check default constants cover architecture D7 rules.
    assert {"xtor", "at_medium", "fbclid", "gclid", "ocid"} <= DEFAULT_TRACKING_PARAMS
    assert {"utm_", "ns_"} <= DEFAULT_TRACKING_PARAM_PREFIXES


@pytest.mark.parametrize(
    "bad_url",
    [
        "",
        "   ",
        "not-a-url",
        "/relative/path",
        "//example.com/protocol-relative",
        "ftp://example.com/file.txt",
        "mailto:news@example.com",
        "javascript:alert(1)",
        "http:///missing-host",
        "https://:443/missing-host",
        "http://example.com:abc/bad-port",
        "http://example.com:99999/port-overflow",
        "http://example.com:0/port-zero",
        "http://example.com:-5/negative-port",
        "http://exa mple.com/space-in-host",
        "http://[::1/unclosed-ipv6",
    ],
)
def test_normalize_url_rejects_invalid_urls(bad_url: str) -> None:
    with pytest.raises(InvalidUrlError) as exc_info:
        normalize_url(bad_url)
    assert isinstance(exc_info.value, ValueError)


@pytest.mark.parametrize(
    ("url_a", "url_b"),
    [
        (
            "https://www.bbc.co.uk/news/world-123",
            "https://www.bbc.co.uk/news/world-123?utm_source=rss&utm_medium=feed",
        ),
        (
            "https://www.lemonde.fr/politique/article.html?xtor=RSS-3208#xtor=RSS-3208",
            "HTTPS://WWW.LEMONDE.FR:443/politique/article.html?fbclid=abc&gclid=def",
        ),
        (
            "http://example.com:80/news?b=2&a=1&ocid=1&at_medium=email&ns_mchannel=rss",
            "http://EXAMPLE.COM/news?a=1&b=2#section-1",
        ),
        (
            "https://example.com/news?tag=b&tag=a&utm_campaign=x",
            "https://example.com/news?tag=a&tag=b&ns_campaign=y",
        ),
    ],
)
def test_equivalent_urls_produce_identical_article_id(url_a: str, url_b: str) -> None:
    id_a = compute_article_id(url_a)
    id_b = compute_article_id(url_b)
    assert id_a == id_b
    assert len(id_a) == 64
    assert id_a == id_a.lower()


def test_distinct_urls_produce_distinct_article_ids() -> None:
    id_a = compute_article_id("https://example.com/news/1")
    id_b = compute_article_id("https://example.com/news/2")
    id_port = compute_article_id("https://example.com:8443/news/1")
    id_query = compute_article_id("https://example.com/news/1?page=2")
    assert len({id_a, id_b, id_port, id_query}) == 4


def test_url_sha256_matches_stdlib_sha256() -> None:
    normalized = "https://www.bbc.co.uk/news/articles/c4g7xk2v9q1o"
    expected = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    assert url_sha256(normalized) == expected
    assert (
        compute_article_id("HTTPS://WWW.BBC.CO.UK:443/news/articles/c4g7xk2v9q1o?utm_source=x")
        == expected
    )


@pytest.mark.parametrize(
    ("raw_url", "expected_host"),
    [
        ("HTTPS://WWW.BBC.CO.UK:443/news/1", "www.bbc.co.uk"),
        ("http://Example.COM:8080/a?x=1", "example.com"),
        ("https://[2001:DB8::1]:8443/a", "2001:db8::1"),
    ],
)
def test_extract_url_host(raw_url: str, expected_host: str) -> None:
    assert extract_url_host(raw_url) == expected_host


def test_extract_url_host_rejects_invalid_url() -> None:
    with pytest.raises(InvalidUrlError):
        extract_url_host("ftp://example.com/a")
