"""Silver Iceberg table contracts and Postgres serve.articles column contracts (§4.1)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from types import NoneType, UnionType
from typing import Annotated, Any, Literal, Union, get_args, get_origin

from pydantic import AwareDatetime, BaseModel, Field, field_validator
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType,
    DateType,
    DoubleType,
    FloatType,
    IcebergType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)

from nse.contracts.reasons import OutcomeKind, RejectionReason
from nse.contracts.snapshots import (
    EMBEDDING_DIM,
    SCHEMA_VERSION,
    ContentQuality,
    EmbeddingInput,
    IngestPath,
    LangSource,
    PublishedAtSource,
    SummarySource,
    UrlAliasKind,
    _validate_embedding_vector,
)

type FetchKind = Literal["feed", "article"]
type RejectionOutcome = Literal[OutcomeKind.FILTERED, OutcomeKind.INVALID]


@dataclass(frozen=True, slots=True)
class IcebergFieldSpec:
    """Stable Iceberg column metadata attached to a Pydantic table contract field."""

    field_id: int
    field_type: IcebergType


@dataclass(frozen=True, slots=True)
class PostgresColumnSpec:
    """Expected Postgres column type metadata attached to a serving contract field."""

    pg_type: str


def _annotation_allows_none(annotation: Any) -> bool:
    """Return True if a resolved field type annotation permits None."""
    if annotation is None or annotation is NoneType:
        return True
    origin = get_origin(annotation)
    if origin is Annotated:
        args = get_args(annotation)
        return _annotation_allows_none(args[0]) if args else False
    if origin in (Union, UnionType):
        return any(_annotation_allows_none(arg) for arg in get_args(annotation))
    return False


class SilverArticle(BaseModel):
    """Contract for Iceberg table `silver.articles` (§4.1)."""

    article_id: Annotated[str, IcebergFieldSpec(1, StringType())] = Field(..., min_length=1)
    published_day: Annotated[date, IcebergFieldSpec(2, DateType())]
    version: Annotated[int, IcebergFieldSpec(3, LongType())] = Field(..., gt=0)
    schema_version: Annotated[int, IcebergFieldSpec(4, IntegerType())] = Field(
        default=SCHEMA_VERSION, ge=1
    )
    raw_url: Annotated[str, IcebergFieldSpec(5, StringType())] = Field(..., min_length=1)
    canonical_url: Annotated[str | None, IcebergFieldSpec(6, StringType())] = None
    url_host: Annotated[str | None, IcebergFieldSpec(7, StringType())] = None
    source_id: Annotated[str, IcebergFieldSpec(8, StringType())] = Field(..., min_length=1)
    feed_guid: Annotated[str | None, IcebergFieldSpec(9, StringType())] = None
    categories: Annotated[
        list[str],
        IcebergFieldSpec(
            10,
            ListType(element_id=101, element_type=StringType(), element_required=True),
        ),
    ] = Field(default_factory=list)
    lang: Annotated[str, IcebergFieldSpec(11, StringType())] = Field(..., min_length=2)
    lang_confidence: Annotated[float, IcebergFieldSpec(12, DoubleType())] = Field(
        ..., ge=0.0, le=1.0, allow_inf_nan=False
    )
    lang_source: Annotated[LangSource, IcebergFieldSpec(13, StringType())]
    title: Annotated[str, IcebergFieldSpec(14, StringType())] = Field(..., min_length=1)
    summary: Annotated[str | None, IcebergFieldSpec(15, StringType())] = None
    summary_source: Annotated[SummarySource, IcebergFieldSpec(16, StringType())]
    published_at: Annotated[AwareDatetime, IcebergFieldSpec(17, TimestamptzType())]
    published_at_source: Annotated[PublishedAtSource, IcebergFieldSpec(18, StringType())]
    updated_at: Annotated[AwareDatetime | None, IcebergFieldSpec(19, TimestamptzType())] = None
    first_seen_at: Annotated[AwareDatetime, IcebergFieldSpec(20, TimestamptzType())]
    fetched_at: Annotated[AwareDatetime | None, IcebergFieldSpec(21, TimestamptzType())] = None
    staged_at: Annotated[AwareDatetime, IcebergFieldSpec(22, TimestamptzType())]
    content_hash: Annotated[str | None, IcebergFieldSpec(23, StringType())] = None
    content_quality: Annotated[ContentQuality, IcebergFieldSpec(24, IntegerType())]
    tdm_reserved: Annotated[bool, IcebergFieldSpec(25, BooleanType())] = False
    ingest_path: Annotated[IngestPath, IcebergFieldSpec(26, StringType())]
    bronze_pointer: Annotated[str, IcebergFieldSpec(27, StringType())] = Field(..., min_length=1)
    feed_bronze_pointer: Annotated[str | None, IcebergFieldSpec(28, StringType())] = None
    embedding: Annotated[
        list[float],
        IcebergFieldSpec(
            29,
            ListType(element_id=102, element_type=FloatType(), element_required=True),
        ),
    ] = Field(..., min_length=EMBEDDING_DIM, max_length=EMBEDDING_DIM)
    embedding_model: Annotated[str, IcebergFieldSpec(30, StringType())] = Field(..., min_length=1)
    embedding_input: Annotated[EmbeddingInput, IcebergFieldSpec(31, StringType())]
    pipeline_version: Annotated[str, IcebergFieldSpec(32, StringType())] = Field(..., min_length=1)

    @field_validator("embedding")
    @classmethod
    def _check_embedding(cls, value: list[float]) -> list[float]:
        return _validate_embedding_vector(value)


class SilverArticleBody(BaseModel):
    """Contract for Iceberg table `silver.article_bodies` (§4.1, 30-day retention)."""

    article_id: Annotated[str, IcebergFieldSpec(1, StringType())] = Field(..., min_length=1)
    published_day: Annotated[date, IcebergFieldSpec(2, DateType())]
    content_hash: Annotated[str, IcebergFieldSpec(3, StringType())] = Field(..., min_length=1)
    body_text: Annotated[str, IcebergFieldSpec(4, StringType())] = Field(..., min_length=1)
    staged_at: Annotated[AwareDatetime, IcebergFieldSpec(5, TimestamptzType())]
    schema_version: Annotated[int, IcebergFieldSpec(6, IntegerType())] = Field(
        default=SCHEMA_VERSION, ge=1
    )


class SilverUrlAlias(BaseModel):
    """Contract for Iceberg table `silver.url_aliases` (§4.1, 90-day retention)."""

    alias_hash: Annotated[str, IcebergFieldSpec(1, StringType())] = Field(..., min_length=1)
    url: Annotated[str, IcebergFieldSpec(2, StringType())] = Field(..., min_length=1)
    kind: Annotated[UrlAliasKind, IcebergFieldSpec(3, StringType())]
    article_id: Annotated[str, IcebergFieldSpec(4, StringType())] = Field(..., min_length=1)
    created_at: Annotated[AwareDatetime, IcebergFieldSpec(5, TimestamptzType())]
    schema_version: Annotated[int, IcebergFieldSpec(6, IntegerType())] = Field(
        default=SCHEMA_VERSION, ge=1
    )


class SilverFetchLog(BaseModel):
    """Contract for Iceberg table `silver.fetch_log` (§4.1, 30-day retention)."""

    fetch_id: Annotated[str, IcebergFieldSpec(1, StringType())] = Field(..., min_length=1)
    fetch_day: Annotated[date, IcebergFieldSpec(2, DateType())]
    fetched_at: Annotated[AwareDatetime, IcebergFieldSpec(3, TimestamptzType())]
    kind: Annotated[FetchKind, IcebergFieldSpec(4, StringType())]
    source_id: Annotated[str, IcebergFieldSpec(5, StringType())] = Field(..., min_length=1)
    host: Annotated[str, IcebergFieldSpec(6, StringType())] = Field(..., min_length=1)
    url: Annotated[str, IcebergFieldSpec(7, StringType())] = Field(..., min_length=1)
    article_id: Annotated[str | None, IcebergFieldSpec(8, StringType())] = None
    final_url: Annotated[str | None, IcebergFieldSpec(9, StringType())] = None
    http_status: Annotated[int | None, IcebergFieldSpec(10, IntegerType())] = Field(
        default=None, ge=100, le=599
    )
    content_type: Annotated[str | None, IcebergFieldSpec(11, StringType())] = None
    bytes_received: Annotated[int | None, IcebergFieldSpec(12, LongType())] = Field(
        default=None, ge=0
    )
    duration_ms: Annotated[int | None, IcebergFieldSpec(13, IntegerType())] = Field(
        default=None, ge=0
    )
    outcome: Annotated[str, IcebergFieldSpec(14, StringType())] = Field(..., min_length=1)
    error_message: Annotated[str | None, IcebergFieldSpec(15, StringType())] = None
    bronze_pointer: Annotated[str | None, IcebergFieldSpec(16, StringType())] = None
    schema_version: Annotated[int, IcebergFieldSpec(17, IntegerType())] = Field(
        default=SCHEMA_VERSION, ge=1
    )


class SilverRejection(BaseModel):
    """Contract for Iceberg table `silver.rejections` (D8 / §4.1, 30-day retention)."""

    rejection_id: Annotated[str, IcebergFieldSpec(1, StringType())] = Field(..., min_length=1)
    rejected_day: Annotated[date, IcebergFieldSpec(2, DateType())]
    rejected_at: Annotated[AwareDatetime, IcebergFieldSpec(3, TimestamptzType())]
    outcome: Annotated[RejectionOutcome, IcebergFieldSpec(4, StringType())]
    reason: Annotated[RejectionReason, IcebergFieldSpec(5, StringType())]
    stage: Annotated[str, IcebergFieldSpec(6, StringType())] = Field(..., min_length=1)
    ingest_path: Annotated[IngestPath, IcebergFieldSpec(7, StringType())]
    source_id: Annotated[str | None, IcebergFieldSpec(8, StringType())] = None
    host: Annotated[str | None, IcebergFieldSpec(9, StringType())] = None
    raw_url: Annotated[str | None, IcebergFieldSpec(10, StringType())] = None
    article_id: Annotated[str | None, IcebergFieldSpec(11, StringType())] = None
    emitted_key: Annotated[str | None, IcebergFieldSpec(12, StringType())] = None
    bronze_pointer: Annotated[str | None, IcebergFieldSpec(13, StringType())] = None
    quarantine_pointer: Annotated[str | None, IcebergFieldSpec(14, StringType())] = None
    detail: Annotated[str | None, IcebergFieldSpec(15, StringType())] = None
    pipeline_version: Annotated[str, IcebergFieldSpec(16, StringType())] = Field(..., min_length=1)
    schema_version: Annotated[int, IcebergFieldSpec(17, IntegerType())] = Field(
        default=SCHEMA_VERSION, ge=1
    )


class ServeArticleColumns(BaseModel):
    """Expected Postgres `serve.articles` column contract (D11, D12, D13)."""

    article_id: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)
    published_day: Annotated[date, PostgresColumnSpec("date")]
    version: Annotated[int, PostgresColumnSpec("bigint")] = Field(..., gt=0)
    schema_version: Annotated[int, PostgresColumnSpec("integer")] = Field(
        default=SCHEMA_VERSION, ge=1
    )
    raw_url: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)
    canonical_url: Annotated[str | None, PostgresColumnSpec("text")] = None
    url_host: Annotated[str | None, PostgresColumnSpec("text")] = None
    source_id: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)
    feed_guid: Annotated[str | None, PostgresColumnSpec("text")] = None
    categories: Annotated[list[str], PostgresColumnSpec("text[]")] = Field(default_factory=list)
    lang: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=2)
    lang_confidence: Annotated[float, PostgresColumnSpec("double precision")] = Field(
        ..., ge=0.0, le=1.0, allow_inf_nan=False
    )
    lang_source: Annotated[LangSource, PostgresColumnSpec("text")]
    title: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)
    summary: Annotated[str | None, PostgresColumnSpec("text")] = None
    summary_source: Annotated[SummarySource, PostgresColumnSpec("text")]
    published_at: Annotated[AwareDatetime, PostgresColumnSpec("timestamptz")]
    published_at_source: Annotated[PublishedAtSource, PostgresColumnSpec("text")]
    updated_at: Annotated[AwareDatetime | None, PostgresColumnSpec("timestamptz")] = None
    first_seen_at: Annotated[AwareDatetime, PostgresColumnSpec("timestamptz")]
    fetched_at: Annotated[AwareDatetime | None, PostgresColumnSpec("timestamptz")] = None
    staged_at: Annotated[AwareDatetime, PostgresColumnSpec("timestamptz")]
    indexed_at: Annotated[AwareDatetime, PostgresColumnSpec("timestamptz")]
    content_hash: Annotated[str | None, PostgresColumnSpec("text")] = None
    content_quality: Annotated[ContentQuality, PostgresColumnSpec("integer")]
    tdm_reserved: Annotated[bool, PostgresColumnSpec("boolean")] = False
    ingest_path: Annotated[IngestPath, PostgresColumnSpec("text")]
    bronze_pointer: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)
    feed_bronze_pointer: Annotated[str | None, PostgresColumnSpec("text")] = None
    embedding: Annotated[list[float], PostgresColumnSpec(f"halfvec({EMBEDDING_DIM})")] = Field(
        ..., min_length=EMBEDDING_DIM, max_length=EMBEDDING_DIM
    )
    embedding_model: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)
    embedding_input: Annotated[EmbeddingInput, PostgresColumnSpec("text")]
    search_tsv: Annotated[str, PostgresColumnSpec("tsvector")]
    duplicate_group_id: Annotated[str | None, PostgresColumnSpec("text")] = None
    pipeline_version: Annotated[str, PostgresColumnSpec("text")] = Field(..., min_length=1)

    @field_validator("embedding")
    @classmethod
    def _check_embedding(cls, value: list[float]) -> list[float]:
        return _validate_embedding_vector(value)


def _collect_nested_ids(field_type: IcebergType) -> list[int]:
    if isinstance(field_type, ListType):
        return [field_type.element_id, *_collect_nested_ids(field_type.element_type)]
    return []


def build_iceberg_schema(model: type[BaseModel]) -> Schema:
    """Build a deterministic PyIceberg Schema directly from a Pydantic table contract."""
    fields: list[NestedField] = []
    seen_ids: set[int] = set()

    for field_name, field_info in model.model_fields.items():
        spec: IcebergFieldSpec | None = None
        for meta in field_info.metadata:
            if isinstance(meta, IcebergFieldSpec):
                spec = meta
                break
        if spec is None:
            raise ValueError(f"{model.__name__}.{field_name} is missing IcebergFieldSpec metadata")

        ids_for_field = [spec.field_id, *_collect_nested_ids(spec.field_type)]
        for fid in ids_for_field:
            if fid <= 0:
                raise ValueError(f"{model.__name__}.{field_name} has non-positive field_id {fid}")
            if fid in seen_ids:
                raise ValueError(f"{model.__name__} has duplicate Iceberg field_id {fid}")
            seen_ids.add(fid)

        required = not _annotation_allows_none(field_info.annotation)
        fields.append(
            NestedField(
                field_id=spec.field_id,
                name=field_name,
                field_type=spec.field_type,
                required=required,
            )
        )

    return Schema(*fields)


SILVER_TABLE_MODELS: dict[str, type[BaseModel]] = {
    "articles": SilverArticle,
    "article_bodies": SilverArticleBody,
    "url_aliases": SilverUrlAlias,
    "fetch_log": SilverFetchLog,
    "rejections": SilverRejection,
}

ICEBERG_TABLE_SCHEMAS: dict[str, Schema] = {
    table_name: build_iceberg_schema(model) for table_name, model in SILVER_TABLE_MODELS.items()
}


class PostgresColumnDefinition(BaseModel):
    """Single expected column definition for a Postgres table."""

    name: str = Field(..., min_length=1)
    pg_type: str = Field(..., min_length=1)
    nullable: bool


class PostgresPartitionSpec(BaseModel):
    """Expected partitioning specification for a Postgres table."""

    strategy: Literal["range"]
    column: str = Field(..., min_length=1)
    interval: str = Field(..., min_length=1)


class PostgresTableSpec(BaseModel):
    """Expected Postgres table specification generated from contract models."""

    schema_name: str = Field(..., alias="schema", min_length=1)
    table: str = Field(..., min_length=1)
    primary_key: list[str]
    partition_by: PostgresPartitionSpec
    columns: list[PostgresColumnDefinition]


def build_postgres_serve_articles_spec(
    model: type[BaseModel] = ServeArticleColumns,
) -> dict[str, Any]:
    """Build the expected Postgres `serve.articles` column specification from the contract."""
    columns: list[PostgresColumnDefinition] = []
    for field_name, field_info in model.model_fields.items():
        spec: PostgresColumnSpec | None = None
        for meta in field_info.metadata:
            if isinstance(meta, PostgresColumnSpec):
                spec = meta
                break
        if spec is None:
            raise ValueError(
                f"{model.__name__}.{field_name} is missing PostgresColumnSpec metadata"
            )
        columns.append(
            PostgresColumnDefinition(
                name=field_name,
                pg_type=spec.pg_type,
                nullable=_annotation_allows_none(field_info.annotation),
            )
        )

    table_spec = PostgresTableSpec(
        schema="serve",
        table="articles",
        primary_key=["article_id", "published_day"],
        partition_by=PostgresPartitionSpec(
            strategy="range",
            column="published_day",
            interval="weekly",
        ),
        columns=columns,
    )
    return table_spec.model_dump(mode="json", by_alias=True)
