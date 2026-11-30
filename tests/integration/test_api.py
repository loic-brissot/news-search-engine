"""Integration tests for FastAPI hybrid search API and `/healthz` (TASK-12)."""

from __future__ import annotations

import logging
import math
from collections import Counter
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql

import nse
from nse.admin.apikeys import create_api_key, revoke_api_key
from nse.api import create_app
from nse.config import Settings
from nse.contracts import EMBEDDING_DIM, StagedArticleUpsert, SummarySource, UrlAliasInput
from nse.embeddings import E5Embedder, build_passage_text, get_embedder
from nse.seeds import SeedConfig, load_seed_config
from nse.staging import stage_snapshot
from nse.urls import resolve_or_create_article_identity
from nse.workers.indexer import ArticleIndexer

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client


@pytest.fixture(scope="module")
def e5_embedder() -> E5Embedder:
    return get_embedder()


@pytest.fixture(scope="module")
def seed_config() -> SeedConfig:
    return load_seed_config()


def _index_article(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    *,
    indexer: ArticleIndexer,
    embedder: E5Embedder,
    staging_bucket: str,
    raw_url: str,
    source_id: str,
    lang: str,
    title: str,
    summary: str | None,
    published_at: datetime,
    canonical_url: str | None = None,
    body_text: str | None = None,
    content_hash: str | None = None,
    embedding_override: list[float] | None = None,
) -> str:
    identity = resolve_or_create_article_identity(
        pg_conn,
        raw_url,
        source_id=source_id,
        first_seen_at=published_at,
    )
    summary_source: SummarySource = "rss" if summary is not None else "none"
    passage = build_passage_text(
        title,
        summary=summary,
        body=body_text,
        summary_source=summary_source,
    )
    embedding = (
        embedding_override
        if embedding_override is not None
        else embedder.embed_passage(passage.text)
    )
    staged = stage_snapshot(
        pg_conn,
        s3_client,
        bucket=staging_bucket,
        article_id=identity.article_id,
        path="live",
        staged_at=published_at,
        build_snapshot=lambda v: StagedArticleUpsert(
            article_id=identity.article_id,
            version=v,
            published_day=identity.published_day,
            ingest_path="live",
            source_id=source_id,
            raw_url=identity.normalized_url,
            canonical_url=canonical_url,
            url_host="www.example.com",
            categories=["News"],
            lang=lang,
            lang_confidence=0.98,
            lang_source="detected",
            title=title,
            summary=summary,
            summary_source=summary_source,
            published_at=published_at,
            published_at_source="feed",
            first_seen_at=published_at,
            staged_at=published_at,
            content_quality=3 if body_text else (2 if summary else 1),
            content_hash=content_hash,
            body_text=body_text,
            bronze_pointer=(
                "s3://nse-bronze/bronze/v1/kind=feed/host=www.example.com/dt=2026-11-29/1.gz"
            ),
            embedding_model=embedder.embedding_model,
            embedding_input=passage.embedding_input,
            embedding=embedding,
            aliases=[
                UrlAliasInput(
                    url=identity.normalized_url,
                    alias_hash=identity.alias_hash,
                    kind="raw",
                )
            ],
            pipeline_version=nse.__version__,
        ),
    )
    res = indexer.index_staging_key(pg_conn, s3_client, staged.staging_key)
    assert res.status == "applied"
    return identity.article_id


def test_healthz_and_bearer_auth_against_real_postgres(
    pg_conn: psycopg.Connection[Any],
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)
    client = TestClient(app)

    # 1. /healthz works without auth and exposes exact nse.__version__.
    health_resp = client.get("/healthz")
    assert health_resp.status_code == 200
    assert health_resp.json() == {"status": "ok", "version": nse.__version__}

    # 2. /v1/search without Authorization -> 401.
    unauth = client.get("/v1/search", params={"q": "energy"})
    assert unauth.status_code == 401
    assert unauth.headers.get("www-authenticate") == "Bearer"

    # 3. Create API key -> valid request succeeds and updates ctl.api_keys.last_used_at.
    created = create_api_key(pg_conn, owner="integration-search-agent")
    assert created.record.last_used_at is None

    authed = client.get(
        "/v1/search",
        params={"q": "energy"},
        headers={"Authorization": f"Bearer {created.raw_key}"},
    )
    assert authed.status_code == 200
    assert authed.json() == {"results": [], "total_candidates": 0, "limit": 10, "next_cursor": None}

    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            "SELECT last_used_at FROM ctl.api_keys WHERE key_id = %s;",
            (created.record.key_id,),
        )
        row = cur.fetchone()
    assert row is not None
    assert row[0] is not None

    # 4. Revoke API key -> subsequent request gets 401.
    revoked = revoke_api_key(pg_conn, key_id=created.record.key_id)
    assert len(revoked) == 1
    after_revoke = client.get(
        "/v1/search",
        params={"q": "energy"},
        headers={"Authorization": f"Bearer {created.raw_key}"},
    )
    assert after_revoke.status_code == 401
    assert after_revoke.headers.get("www-authenticate") == "Bearer"


def test_hybrid_search_fields_truncation_cross_lingual_and_lang_filter(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    t0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)

    long_rss_summary = (
        "European electricity grid operators announced a major expansion of cross-border "
        "renewable transmission corridors linking offshore wind farms and solar arrays "
        "across northern and southern regions to stabilize wholesale power prices and "
        "accelerate decarbonization milestones over the coming decade with unprecedented "
        "public and private infrastructure financing commitments from member states."
    )
    assert len(long_rss_summary) > 350

    body_secret = "INTERNAL_BODY_ONLY_SECRET"
    en_article_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.bbc.co.uk/news/articles/energy-grid-en",
        canonical_url="https://www.bbc.com/news/articles/energy-grid-en",
        source_id="bbc-news",
        lang="en",
        title="European renewable electricity grid expansion",
        summary=long_rss_summary,
        body_text=(
            f"Detailed reporting on offshore wind transmission lines. {body_secret} "
            "Engineers expect gigawatts of new interconnectors by 2030 across the North Sea."
        ),
        published_at=t0,
    )

    fr_article_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.lemonde.fr/planete/article/2026/11/29/energie-solaire-eolienne",
        source_id="le-monde",
        lang="fr",
        title="La production d'électricité solaire et éolienne atteint un record en France",
        summary="Les parcs photovoltaïques et éoliens couvrent une part croissante de la demande.",
        published_at=t0 + timedelta(minutes=10),
    )

    _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.spiegel.de/sport/fussball-bundesliga-ergebnisse",
        source_id="der-spiegel",
        lang="de",
        title="Bundesliga Fußball Spieltag Ergebnisse in München",
        summary="Spannendes Derby im Stadion vor ausverkauften Rängen.",
        published_at=t0 + timedelta(minutes=20),
    )

    api_key = create_api_key(pg_conn, owner="hybrid-tester")
    headers = {"Authorization": f"Bearer {api_key.raw_key}"}

    app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)
    client = TestClient(app)

    # 1. Search in English without lang filter: finds EN article (and FR via cross-lingual dense).
    resp = client.get(
        "/v1/search",
        params={"q": "renewable solar wind electricity grid", "limit": 10},
        headers=headers,
    )
    assert resp.status_code == 200
    assert body_secret not in resp.text

    payload = resp.json()
    assert payload["limit"] == 10
    assert payload["total_candidates"] >= 2
    results = payload["results"]
    assert len(results) >= 2

    expected_keys = {
        "id",
        "url",
        "title",
        "summary",
        "summary_source",
        "source",
        "lang",
        "published_at",
        "duplicates",
        "score",
    }
    for item in results:
        assert set(item.keys()) == expected_keys
        assert "body" not in item
        assert "body_text" not in item
        if item["summary"] is not None:
            assert len(item["summary"]) <= 200

    by_id = {item["id"]: item for item in results}
    assert en_article_id in by_id
    assert fr_article_id in by_id

    en_item = by_id[en_article_id]
    assert en_item["url"] == "https://www.bbc.com/news/articles/energy-grid-en"
    assert en_item["summary_source"] == "rss"
    assert en_item["source"] == "bbc-news"
    assert en_item["lang"] == "en"
    assert en_item["summary"] is not None
    assert len(en_item["summary"]) <= 200
    assert en_item["summary"].endswith("…")

    # 2. Cross-lingual dense retrieval WITH lang=fr pushed down: English query finds French article!
    fr_resp = client.get(
        "/v1/search",
        params={"q": "solar and wind electricity production in France", "lang": "fr", "limit": 5},
        headers=headers,
    )
    assert fr_resp.status_code == 200
    fr_results = fr_resp.json()["results"]
    assert len(fr_results) == 1
    assert fr_results[0]["id"] == fr_article_id
    assert fr_results[0]["lang"] == "fr"
    assert fr_results[0]["source"] == "le-monde"
    assert fr_results[0]["url"] == (
        "https://www.lemonde.fr/planete/article/2026/11/29/energie-solaire-eolienne"
    )

    # 3. lang=en restricts strictly to English articles.
    en_resp = client.get(
        "/v1/search",
        params={"q": "electricity grid", "lang": "en"},
        headers=headers,
    )
    assert en_resp.status_code == 200
    en_results = en_resp.json()["results"]
    assert len(en_results) == 1
    assert all(r["lang"] == "en" for r in en_results)
    assert en_results[0]["id"] == en_article_id

    # 4. Unsupported lang returns 422.
    bad_lang = client.get(
        "/v1/search",
        params={"q": "electricity", "lang": "es"},
        headers=headers,
    )
    assert bad_lang.status_code == 422


def test_hybrid_rrf_boosts_dual_branch_match_above_single_branch_matches(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    t0 = datetime(2026, 11, 29, 15, 0, 0, tzinfo=UTC)

    query_text = "quantum cryptography breakthrough"
    query_vec = e5_embedder.embed_query(query_text)

    # Build a vector orthogonal to query_vec so a lexical-only article ranks last in dense.
    ortho_vec = [0.0] * EMBEDDING_DIM
    min_idx = min(range(EMBEDDING_DIM), key=lambda idx: abs(query_vec[idx]))
    ortho_vec[min_idx] = 1.0
    # Subtract projection onto query_vec and renormalize.
    dot = sum(a * b for a, b in zip(ortho_vec, query_vec, strict=True))
    ortho_vec = [a - dot * b for a, b in zip(ortho_vec, query_vec, strict=True)]
    norm = math.sqrt(sum(v * v for v in ortho_vec))
    ortho_vec = [v / norm for v in ortho_vec]

    # Blend slightly away from query_vec for dense-rank-2 vs exact match for dense-rank-1.
    def _blend(weight_q: float) -> list[float]:
        w_o = math.sqrt(max(0.0, 1.0 - weight_q * weight_q))
        raw = [weight_q * q + w_o * o for q, o in zip(query_vec, ortho_vec, strict=True)]
        n = math.sqrt(sum(v * v for v in raw))
        return [v / n for v in raw]

    # Article A: matches BOTH lexical (rank 1: weight A + B) AND dense (rank 2).
    dual_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.bbc.co.uk/news/articles/rrf-dual",
        source_id="bbc-news",
        lang="en",
        title="Quantum cryptography breakthrough announced by researchers",
        summary="Quantum cryptography breakthrough achieves new security milestone.",
        published_at=t0,
        embedding_override=_blend(0.95),
    )

    # Article B: dense rank 1 (identical vector to query), but NO lexical overlap at all.
    dense_only_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.bbc.co.uk/news/articles/rrf-dense-only",
        source_id="bbc-news",
        lang="en",
        title="Municipal horticulture festival opens downtown",
        summary="Local gardeners showcase autumn flower arrangements.",
        published_at=t0 + timedelta(minutes=5),
        embedding_override=query_vec,
    )

    # Article C: weaker lexical match (summary weight B only -> lexical rank 2) + orthogonal vector
    # (dense rank 3).
    lex_only_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.bbc.co.uk/news/articles/rrf-lex-only",
        source_id="bbc-news",
        lang="en",
        title="Weekly laboratory digest",
        summary="Brief note on a quantum cryptography breakthrough.",
        published_at=t0 + timedelta(minutes=10),
        embedding_override=ortho_vec,
    )

    api_key = create_api_key(pg_conn, owner="rrf-tester")
    app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)
    client = TestClient(app)

    resp = client.get(
        "/v1/search",
        params={"q": query_text, "lang": "en", "limit": 10, "debug": "true"},
        headers={"Authorization": f"Bearer {api_key.raw_key}"},
    )
    assert resp.status_code == 200
    results = resp.json()["results"]
    assert len(results) == 3

    # Exact RRF (k = 60) components:
    # 1. dual_id:       lex rank 1 + dense rank 2 -> 1/61 + 1/62
    # 2. lex_only_id:   lex rank 2 + dense rank 3 -> 1/62 + 1/63
    # 3. dense_only_id: dense rank 1 only        -> 1/61
    assert [r["id"] for r in results] == [dual_id, lex_only_id, dense_only_id]
    assert results[0]["debug"]["rrf"] == pytest.approx(1.0 / 61.0 + 1.0 / 62.0)
    assert results[1]["debug"]["rrf"] == pytest.approx(1.0 / 62.0 + 1.0 / 63.0)
    assert results[2]["debug"]["rrf"] == pytest.approx(1.0 / 61.0)
    for item in results:
        dbg = item["debug"]
        assert dbg["source_prior"] == pytest.approx(1.2)
        assert item["score"] == pytest.approx(dbg["rrf"] * dbg["recency"] * dbg["source_prior"])


def test_raw_query_is_never_logged_or_stored_in_any_postgres_table(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    sentinel = "SECRET_RAW_QUERY_SENTINEL_INT_987654"

    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.bbc.co.uk/news/articles/privacy-check",
        source_id="bbc-news",
        lang="en",
        title="European central bank holds interest rates steady",
        summary="Policymakers cite moderating inflation figures.",
        published_at=datetime(2026, 11, 29, 16, 0, 0, tzinfo=UTC),
    )

    api_key = create_api_key(pg_conn, owner="privacy-tester")
    app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)
    client = TestClient(app)

    caplog.set_level(logging.DEBUG)
    for logger_name in ("nse", "nse.api", "fastapi", "uvicorn"):
        caplog.set_level(logging.DEBUG, logger=logger_name)

    client_loggers = [logging.getLogger(name) for name in ("httpx", "httpx2", "httpcore")]
    prev_disabled = [lg.disabled for lg in client_loggers]
    for lg in client_loggers:
        lg.disabled = True
    try:
        resp = client.get(
            "/v1/search",
            params={"q": sentinel},
            headers={"Authorization": f"Bearer {api_key.raw_key}"},
        )
        assert resp.status_code == 200
        assert sentinel not in resp.text
    finally:
        for lg, prev in zip(client_loggers, prev_disabled, strict=True):
            lg.disabled = prev

    # 1. Never logged in any captured server log record.
    for record in caplog.records:
        assert sentinel not in record.getMessage()
        assert sentinel not in repr(record.args)
        assert sentinel not in repr(record.__dict__)

    # 2. Never stored in ANY table across ctl, serve, or ops schemas in Postgres.
    with pg_conn.transaction(), pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT n.nspname, c.relname
            FROM pg_class AS c
            JOIN pg_namespace AS n ON n.oid = c.relnamespace
            WHERE c.relkind = 'r'
              AND n.nspname IN ('ctl', 'serve', 'ops')
            ORDER BY n.nspname, c.relname;
            """
        )
        tables = [(str(row[0]), str(row[1])) for row in cur.fetchall()]
        assert tables

        for schema_name, table_name in tables:
            cur.execute(
                sql.SQL("SELECT t::text FROM {}.{} AS t;").format(
                    sql.Identifier(schema_name),
                    sql.Identifier(table_name),
                )
            )
            for (row_text,) in cur.fetchall():
                assert sentinel not in str(row_text), (
                    f"Raw query sentinel leaked into {schema_name}.{table_name}!"
                )


def test_search_collapses_exact_duplicates_into_duplicates_array(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """D13 / D16 / TASK-42 AC #4: one result per group with others in duplicates[]."""
    from nse.contracts import StagedArticleDelete

    settings = local_settings

    t0 = datetime(2026, 11, 29, 12, 0, tzinfo=UTC)
    indexer = ArticleIndexer(seed_config=seed_config, staging_bucket=settings.staging_bucket)
    shared_hash = "sha256-reuters-wire-42"
    wire_body = (
        "European central bank governors met in Frankfurt to review inflation forecasts "
        "and liquidity measures across eurozone banking institutions. " * 6
    )

    wire_bbc_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=settings.staging_bucket,
        raw_url="https://www.bbc.co.uk/news/ecb-frankfurt-wire",
        source_id="bbc-news",
        lang="en",
        title="ECB governors review eurozone inflation",
        summary="Central bank officials meet in Frankfurt.",
        published_at=t0 + timedelta(minutes=10),
        body_text=wire_body,
        content_hash=shared_hash,
    )
    wire_guardian_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=settings.staging_bucket,
        raw_url="https://www.theguardian.com/business/ecb-frankfurt-wire",
        source_id="the-guardian",
        lang="en",
        title="ECB governors review eurozone inflation",
        summary="Central bank officials meet in Frankfurt.",
        published_at=t0,
        body_text=wire_body,
        content_hash=shared_hash,
    )
    distinct_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=settings.staging_bucket,
        raw_url="https://www.ft.com/content/ecb-rates-analysis",
        source_id="reuters",
        lang="en",
        title="Eurozone interest rate outlook after Frankfurt summit",
        summary="Analysts weigh rate path following ECB meeting.",
        published_at=t0 - timedelta(minutes=10),
        body_text="Independent analysis of eurozone monetary policy and bond yields. " * 6,
        content_hash="sha256-distinct-42",
    )

    api_key = create_api_key(pg_conn, owner="dup-test").raw_key
    app = create_app(settings, seed_config=seed_config, embedder=e5_embedder)
    headers = {"Authorization": f"Bearer {api_key}"}

    with TestClient(app) as client:
        resp = client.get(
            "/v1/search",
            params={"q": "ECB Frankfurt eurozone inflation", "limit": 10},
            headers=headers,
        )
        assert resp.status_code == 200
        results = resp.json()["results"]
        assert len(results) == 2

        returned_ids = {item["id"] for item in results}
        assert distinct_id in returned_ids
        # Exactly one of the two wire copies appears at top level.
        assert len(returned_ids & {wire_bbc_id, wire_guardian_id}) == 1

        winner = next(item for item in results if item["id"] in {wire_bbc_id, wire_guardian_id})
        other_id = wire_guardian_id if winner["id"] == wire_bbc_id else wire_bbc_id
        assert len(winner["duplicates"]) == 1
        assert winner["duplicates"][0]["id"] == other_id
        assert set(winner["duplicates"][0].keys()) == {
            "id",
            "url",
            "title",
            "source",
            "lang",
            "published_at",
        }

        distinct_item = next(item for item in results if item["id"] == distinct_id)
        assert distinct_item["duplicates"] == []

        # Tombstone the duplicate member and verify duplicates[] updates to [].
        staged_del = stage_snapshot(
            pg_conn,
            s3_client,
            bucket=settings.staging_bucket,
            article_id=other_id,
            path="live",
            staged_at=t0 + timedelta(minutes=20),
            build_snapshot=lambda v: StagedArticleDelete(
                article_id=other_id,
                version=v,
                published_day=t0.date(),
                staged_at=t0 + timedelta(minutes=20),
                superseded_by=winner["id"],
                reason="identity_collision",
                pipeline_version=nse.__version__,
            ),
        )
        assert (
            indexer.index_staging_key(pg_conn, s3_client, staged_del.staging_key).status
            == "deleted"
        )

        # Clear the 2-minute result cache (D15) so the post-tombstone query hits Postgres.
        app.state.search_cache.results.clear()

        resp_after = client.get(
            "/v1/search",
            params={"q": "ECB Frankfurt eurozone inflation", "limit": 10},
            headers=headers,
        )
        assert resp_after.status_code == 200
        results_after = resp_after.json()["results"]
        winner_after = next(item for item in results_after if item["id"] == winner["id"])
        assert winner_after["duplicates"] == []


def test_pushed_down_filters_return_docs_outside_unfiltered_top_100(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """TASK-43 AC #2: filters (lang, source, from, to) pushed before LIMIT 100."""
    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    query_text = "maritime logistics corridor"
    query_vec = e5_embedder.embed_query(query_text)
    t_recent = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    t_old = datetime(2026, 11, 20, 10, 0, 0, tzinfo=UTC)

    # Index 105 recent high-relevance English bbc-news articles so they fill the top 100.
    for idx in range(105):
        _index_article(
            pg_conn,
            s3_client,
            indexer=indexer,
            embedder=e5_embedder,
            staging_bucket=local_settings.staging_bucket,
            raw_url=f"https://www.bbc.co.uk/news/corridor-{idx:03d}",
            source_id="bbc-news",
            lang="en",
            title=f"Maritime logistics corridor expansion report {idx}",
            summary="Maritime logistics corridor capacity grows across ports.",
            published_at=t_recent + timedelta(seconds=idx),
            embedding_override=query_vec,
        )

    # Target article: French le-monde article published 10 days earlier, orthogonal vector,
    # and weaker lexical match -> guaranteed outside unfiltered top 100 in both branches.
    ortho_vec = [0.0] * EMBEDDING_DIM
    min_idx = min(range(EMBEDDING_DIM), key=lambda i: abs(query_vec[i]))
    ortho_vec[min_idx] = 1.0
    dot = sum(a * b for a, b in zip(ortho_vec, query_vec, strict=True))
    ortho_vec = [a - dot * b for a, b in zip(ortho_vec, query_vec, strict=True)]
    norm = math.sqrt(sum(v * v for v in ortho_vec))
    ortho_vec = [v / norm for v in ortho_vec]

    target_id = _index_article(
        pg_conn,
        s3_client,
        indexer=indexer,
        embedder=e5_embedder,
        staging_bucket=local_settings.staging_bucket,
        raw_url="https://www.lemonde.fr/economie/maritime-logistics-corridor-old",
        source_id="le-monde",
        lang="fr",
        title="Maritime logistics corridor",
        summary=None,
        published_at=t_old,
        embedding_override=ortho_vec,
    )

    api_key = create_api_key(pg_conn, owner="filter-pushdown-tester")
    headers = {"Authorization": f"Bearer {api_key.raw_key}"}
    app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)

    with TestClient(app) as client:
        # Unfiltered search with limit=50 returns top 50, none of which is target_id.
        unfiltered = client.get(
            "/v1/search",
            params={"q": query_text, "limit": 50},
            headers=headers,
        )
        assert unfiltered.status_code == 200
        assert target_id not in {r["id"] for r in unfiltered.json()["results"]}

        # Filtered by lang=fr, source=le-monde, from/to around t_old -> finds target_id!
        filtered = client.get(
            "/v1/search",
            params={
                "q": query_text,
                "lang": "fr",
                "source": "le-monde",
                "from": (t_old - timedelta(hours=1)).isoformat(),
                "to": (t_old + timedelta(hours=1)).isoformat(),
                "limit": 10,
            },
            headers=headers,
        )
        assert filtered.status_code == 200
        results = filtered.json()["results"]
        assert [r["id"] for r in results] == [target_id]


def test_host_cap_cursor_pagination_sort_and_article_by_id(
    pg_conn: psycopg.Connection[Any],
    s3_client: S3Client,
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """TASK-43 AC #1, #4, #5, #6: host cap <= 3 in top 10, cursor, sort, /v1/articles/{id}."""
    from nse.contracts import StagedArticleDelete

    indexer = ArticleIndexer(
        seed_config=seed_config,
        staging_bucket=local_settings.staging_bucket,
    )
    query_text = "semiconductor fabrication investment"
    t0 = datetime(2026, 11, 29, 12, 0, 0, tzinfo=UTC)

    # Index 14 matching articles across 4 hosts: 5 on bbc.co.uk, 3 each on the others.
    host_specs = [
        ("www.bbc.co.uk", "bbc-news", "en", 5),
        ("www.lemonde.fr", "le-monde", "fr", 3),
        ("www.spiegel.de", "der-spiegel", "de", 3),
        ("www.theguardian.com", "the-guardian", "en", 3),
    ]
    all_ids: list[str] = []
    idx = 0
    for host, source_id, lang, count in host_specs:
        for _ in range(count):
            art_id = _index_article(
                pg_conn,
                s3_client,
                indexer=indexer,
                embedder=e5_embedder,
                staging_bucket=local_settings.staging_bucket,
                raw_url=f"https://{host}/news/semi-{idx}",
                source_id=source_id,
                lang=lang,
                title=f"Semiconductor fabrication investment plan {idx}",
                summary="Major semiconductor fabrication investment announced.",
                published_at=t0 + timedelta(minutes=idx * 5),
            )
            all_ids.append(art_id)
            idx += 1

    api_key = create_api_key(pg_conn, owner="host-cap-cursor-tester")
    headers = {"Authorization": f"Bearer {api_key.raw_key}"}
    app = create_app(local_settings, seed_config=seed_config, embedder=e5_embedder)

    with TestClient(app) as client:
        # 1. Top 10 never holds more than 3 results from one host.
        top10_resp = client.get(
            "/v1/search",
            params={"q": query_text, "limit": 10},
            headers=headers,
        )
        assert top10_resp.status_code == 200
        top10 = top10_resp.json()["results"]
        assert len(top10) == 10
        host_counts = Counter(urlsplit(item["url"]).hostname for item in top10)
        assert max(host_counts.values()) <= 3

        # 2. Cursor pagination returns all 14 with no duplicates and no gaps.
        paginated_ids: list[str] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {"q": query_text, "limit": 4}
            if cursor is not None:
                params["cursor"] = cursor
            page_resp = client.get("/v1/search", params=params, headers=headers)
            assert page_resp.status_code == 200
            payload = page_resp.json()
            paginated_ids.extend(item["id"] for item in payload["results"])
            cursor = payload["next_cursor"]
            if cursor is None:
                break

        assert len(paginated_ids) == 14
        assert len(set(paginated_ids)) == 14
        assert set(paginated_ids) == set(all_ids)

        # 3. sort=date orders strictly newest first.
        date_resp = client.get(
            "/v1/search",
            params={"q": query_text, "sort": "date", "limit": 10},
            headers=headers,
        )
        assert date_resp.status_code == 200
        dates = [datetime.fromisoformat(r["published_at"]) for r in date_resp.json()["results"]]
        assert dates == sorted(dates, reverse=True)

        # 4. GET /v1/articles/{id} returns article, 404 for unknown, 404 after tombstone.
        target_id = all_ids[0]
        art_resp = client.get(f"/v1/articles/{target_id}", headers=headers)
        assert art_resp.status_code == 200
        art_body = art_resp.json()
        assert art_body["id"] == target_id
        assert "body" not in art_body
        assert "body_text" not in art_body

        assert client.get("/v1/articles/nonexistent-article-id", headers=headers).status_code == 404

        staged_del = stage_snapshot(
            pg_conn,
            s3_client,
            bucket=local_settings.staging_bucket,
            article_id=target_id,
            path="live",
            staged_at=t0 + timedelta(hours=2),
            build_snapshot=lambda v: StagedArticleDelete(
                article_id=target_id,
                version=v,
                published_day=t0.date(),
                staged_at=t0 + timedelta(hours=2),
                superseded_by=all_ids[1],
                reason="identity_collision",
                pipeline_version=nse.__version__,
            ),
        )
        assert (
            indexer.index_staging_key(pg_conn, s3_client, staged_del.staging_key).status
            == "deleted"
        )
        assert client.get(f"/v1/articles/{target_id}", headers=headers).status_code == 404


def test_origin_verify_rate_limit_and_credential_boundary_integration(
    pg_conn: psycopg.Connection[Any],
    local_settings: Settings,
    seed_config: SeedConfig,
    e5_embedder: E5Embedder,
) -> None:
    """TASK-50: origin verify (403), per-key rate limit (429), and auth boundaries."""
    import base64

    from nse.api import TokenBucketRateLimiter

    origin_secret = "integration-origin-secret-xyz"
    settings = local_settings.model_copy(
        update={
            "origin_verify_secret": origin_secret,
            "ui_basic_auth_username": "nse",
            "ui_basic_auth_password": "ui-password-int",
        }
    )
    api_limiter = TokenBucketRateLimiter(rate_per_minute=60.0, burst=2)
    ip_limiter = TokenBucketRateLimiter(rate_per_minute=60.0, burst=5)
    app = create_app(
        settings,
        seed_config=seed_config,
        embedder=e5_embedder,
        api_rate_limiter=api_limiter,
        ip_rate_limiter=ip_limiter,
    )

    key_a = create_api_key(pg_conn, owner="rate-limit-a")
    key_b = create_api_key(pg_conn, owner="rate-limit-b")
    cf_headers = {"X-Origin-Verify": origin_secret}
    basic_token = base64.b64encode(b"nse:ui-password-int").decode("ascii")

    with TestClient(app) as client:
        # 1. Missing or bad X-Origin-Verify -> 403
        assert client.get("/healthz").status_code == 403
        assert client.get("/v1/search", params={"q": "news"}).status_code == 403
        assert client.get("/healthz", headers={"X-Origin-Verify": "wrong"}).status_code == 403

        # 2. Valid X-Origin-Verify + auth boundaries
        assert client.get("/healthz", headers=cf_headers).status_code == 200
        assert client.get("/v1/stats", headers=cf_headers).status_code == 401
        assert client.get("/", headers=cf_headers).status_code == 401
        assert (
            client.get(
                "/",
                headers={**cf_headers, "Authorization": f"Basic {basic_token}"},
            ).status_code
            == 200
        )

        # 3. No HTTP credential management routes
        resp_apikeys = client.post("/v1/apikeys", headers=cf_headers, json={"owner": "x"})
        assert resp_apikeys.status_code == 404

        # 4. Per-API-key rate limit burst -> 429 with Retry-After on key A; key B still 200
        for _ in range(2):
            assert (
                client.get(
                    "/v1/search",
                    params={"q": "news"},
                    headers={**cf_headers, "Authorization": f"Bearer {key_a.raw_key}"},
                ).status_code
                == 200
            )
        r_429 = client.get(
            "/v1/search",
            params={"q": "news"},
            headers={**cf_headers, "Authorization": f"Bearer {key_a.raw_key}"},
        )
        assert r_429.status_code == 429
        assert int(r_429.headers["Retry-After"]) >= 1

        assert (
            client.get(
                "/v1/search",
                params={"q": "news"},
                headers={**cf_headers, "Authorization": f"Bearer {key_b.raw_key}"},
            ).status_code
            == 200
        )
