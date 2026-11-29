"""Staged snapshot contracts — the single commit point in S3 staging (§4.1)."""

from __future__ import annotations

import math
from datetime import date
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, Field, TypeAdapter, field_validator

SCHEMA_VERSION: int = 2
EMBEDDING_DIM: int = 384

type IngestPath = Literal["live", "backfill"]
type LangSource = Literal["detected", "declared", "seed"]
type SummarySource = Literal["rss", "meta_description", "none"]
type PublishedAtSource = Literal["jsonld", "html_meta", "feed", "warc_date", "first_seen"]
type ContentQuality = Literal[1, 2, 3]
type EmbeddingInput = Literal["title_summary", "title_body", "title_description", "title"]
type UrlAliasKind = Literal["raw", "redirect", "canonical"]


def _validate_embedding_vector(value: list[float]) -> list[float]:
    """Ensure embedding has exact dimensionality and contains only finite floats."""
    if len(value) != EMBEDDING_DIM:
        raise ValueError(f"embedding must contain exactly {EMBEDDING_DIM} floats, got {len(value)}")
    for idx, element in enumerate(value):
        if not math.isfinite(element):
            raise ValueError(f"embedding[{idx}] must be a finite float, got {element!r}")
    return value


class UrlAliasInput(BaseModel):
    """Normalized URL alias discovered for an article (raw, redirect, or canonical)."""

    url: str = Field(..., min_length=1)
    alias_hash: str = Field(..., min_length=1)
    kind: UrlAliasKind


class StagedArticleUpsert(BaseModel):
    """Full write-once staged article snapshot written to S3 staging (§4.1)."""

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    op: Literal["upsert"] = "upsert"
    article_id: str = Field(..., min_length=1)
    version: int = Field(..., gt=0)
    published_day: date
    ingest_path: IngestPath
    source_id: str = Field(..., min_length=1)
    raw_url: str = Field(..., min_length=1)
    canonical_url: str | None = None
    url_host: str | None = None
    feed_guid: str | None = None
    categories: list[str] = Field(default_factory=list)
    lang: str = Field(..., min_length=2, max_length=16)
    lang_confidence: float = Field(..., ge=0.0, le=1.0, allow_inf_nan=False)
    lang_source: LangSource
    title: str = Field(..., min_length=1)
    summary: str | None = None
    summary_source: SummarySource
    published_at: AwareDatetime
    published_at_source: PublishedAtSource
    updated_at: AwareDatetime | None = None
    first_seen_at: AwareDatetime
    fetched_at: AwareDatetime | None = None
    staged_at: AwareDatetime
    content_quality: ContentQuality
    content_hash: str | None = None
    body_text: str | None = None
    tdm_reserved: bool = False
    bronze_pointer: str = Field(..., min_length=1)
    feed_bronze_pointer: str | None = None
    embedding_model: str = Field(..., min_length=1)
    embedding_input: EmbeddingInput
    embedding: list[float] = Field(..., min_length=EMBEDDING_DIM, max_length=EMBEDDING_DIM)
    aliases: list[UrlAliasInput] = Field(default_factory=list)
    pipeline_version: str = Field(..., min_length=1)

    @field_validator("embedding")
    @classmethod
    def _check_embedding(cls, value: list[float]) -> list[float]:
        return _validate_embedding_vector(value)


class StagedArticleDelete(BaseModel):
    """Tombstone snapshot for identity collision merge (D7) or takedown (§4.4)."""

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    op: Literal["delete"] = "delete"
    article_id: str = Field(..., min_length=1)
    version: int = Field(..., gt=0)
    published_day: date
    staged_at: AwareDatetime
    superseded_by: str | None = None
    reason: str | None = None
    pipeline_version: str = Field(..., min_length=1)


type StagedSnapshot = Annotated[
    StagedArticleUpsert | StagedArticleDelete,
    Field(discriminator="op"),
]

STAGED_SNAPSHOT_ADAPTER: TypeAdapter[StagedSnapshot] = TypeAdapter(StagedSnapshot)
