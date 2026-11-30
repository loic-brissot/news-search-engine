"""Local ONNX int8 inference for `intfloat/multilingual-e5-small` (D14)."""

from __future__ import annotations

import os
from collections.abc import Sequence
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple, Protocol, runtime_checkable

import numpy as np
import onnxruntime as ort
from numpy.typing import NDArray
from tokenizers import Tokenizer

from nse.config import get_settings
from nse.contracts.snapshots import EMBEDDING_DIM, EmbeddingInput, SummarySource
from nse.embeddings.metadata import (
    METADATA_FILENAME,
    MODEL_FILENAME,
    TOKENIZER_FILENAME,
    ExportMetadata,
    load_export_metadata,
)

PASSAGE_PREFIX: str = "passage: "
QUERY_PREFIX: str = "query: "
MAX_SEQUENCE_LENGTH: int = 512
DEFAULT_MAX_BODY_TOKENS: int = 300


class PassageText(NamedTuple):
    """Prepared article passage text and its contract `embedding_input` label (D14)."""

    text: str
    embedding_input: EmbeddingInput


@runtime_checkable
class Embedder(Protocol):
    """Protocol implemented by `E5Embedder` and lightweight test stubs."""

    @property
    def embedding_model(self) -> str: ...

    @property
    def dimensions(self) -> int: ...

    def embed_query(self, text: str) -> list[float]: ...

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]: ...

    def embed_passage(self, text: str) -> list[float]: ...

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]: ...


def build_passage_text(
    title: str,
    summary: str | None = None,
    body: str | None = None,
    max_body_tokens: int = DEFAULT_MAX_BODY_TOKENS,
    *,
    summary_source: SummarySource = "rss",
) -> PassageText:
    """Build the e5 passage input text and `embedding_input` label per D14 / §4.3.

    Precedence:
    1. Non-empty `body`: `title` + first `max_body_tokens` whitespace tokens of `body`
       (`embedding_input = "title_body"`).
    2. Non-empty `summary`: `title` + `summary`
       (`embedding_input = "title_description"` if `summary_source == "meta_description"`,
       otherwise `"title_summary"`).
    3. Otherwise: `title` only (`embedding_input = "title"`).
    """
    if max_body_tokens <= 0:
        raise ValueError(f"max_body_tokens must be positive, got {max_body_tokens}")

    clean_title = " ".join(title.split())
    clean_body = body.strip() if body is not None else ""
    if clean_body:
        body_tokens = clean_body.split()
        truncated_body = " ".join(body_tokens[:max_body_tokens])
        combined = f"{clean_title}\n{truncated_body}" if clean_title else truncated_body
        return PassageText(text=combined, embedding_input="title_body")

    clean_summary = " ".join(summary.split()) if summary is not None else ""
    if clean_summary:
        combined = f"{clean_title}\n{clean_summary}" if clean_title else clean_summary
        kind: EmbeddingInput = (
            "title_description" if summary_source == "meta_description" else "title_summary"
        )
        return PassageText(text=combined, embedding_input=kind)

    return PassageText(text=clean_title, embedding_input="title")


def _default_intra_op_threads() -> int:
    cpu_count = os.cpu_count() or 1
    return min(4, cpu_count)


def _resolve_pad_token(tokenizer: Tokenizer) -> tuple[int, str]:
    """Determine the tokenizer's pad token ID and string from local `tokenizer.json`."""
    if tokenizer.padding is not None:
        return int(tokenizer.padding["pad_id"]), str(tokenizer.padding["pad_token"])
    for candidate in ("<pad>", "[PAD]"):
        token_id = tokenizer.token_to_id(candidate)
        if token_id is not None:
            return int(token_id), candidate
    return 1, "<pad>"


def _mean_pool_and_normalize(
    last_hidden_state: NDArray[np.float32],
    attention_mask: NDArray[np.int64],
) -> NDArray[np.float32]:
    """Attention-mask-weighted mean pooling followed by L2 normalization."""
    mask = attention_mask.astype(np.float32)[..., np.newaxis]
    summed = np.sum(last_hidden_state * mask, axis=1)
    counts = np.clip(np.sum(mask, axis=1), a_min=np.float32(1e-9), a_max=None)
    pooled = summed / counts
    norms = np.linalg.norm(pooled, axis=1, keepdims=True)
    return np.asarray(pooled / np.maximum(norms, np.float32(1e-12)), dtype=np.float32)


class E5Embedder:
    """Offline `intfloat/multilingual-e5-small` ONNX int8 embedder (384-d, L2-normalized)."""

    def __init__(
        self,
        model_dir: Path | str | None = None,
        *,
        intra_op_num_threads: int | None = None,
        inter_op_num_threads: int = 1,
        max_length: int = MAX_SEQUENCE_LENGTH,
    ) -> None:
        resolved_dir = (
            Path(model_dir).expanduser().resolve()
            if model_dir is not None
            else get_settings().embedding_model_dir.expanduser().resolve()
        )
        model_path = resolved_dir / MODEL_FILENAME
        tokenizer_path = resolved_dir / TOKENIZER_FILENAME
        metadata_path = resolved_dir / METADATA_FILENAME

        missing = [p for p in (model_path, tokenizer_path, metadata_path) if not p.is_file()]
        if missing:
            missing_names = ", ".join(p.name for p in missing)
            raise FileNotFoundError(
                f"Missing exported embedding artefacts ({missing_names}) in {resolved_dir}. "
                "Run `make setup` or `uv run python -m nse.embeddings.export` first."
            )

        metadata = load_export_metadata(resolved_dir)
        if metadata.dimensions != EMBEDDING_DIM:
            raise ValueError(
                f"Expected {EMBEDDING_DIM}-d embedding model, got {metadata.dimensions} "
                f"in {metadata_path}"
            )

        tokenizer = Tokenizer.from_file(str(tokenizer_path))
        pad_id, pad_token = _resolve_pad_token(tokenizer)
        tokenizer.enable_truncation(max_length=max_length)
        tokenizer.enable_padding(pad_id=pad_id, pad_token=pad_token)

        sess_options = ort.SessionOptions()
        sess_options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        sess_options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
        sess_options.intra_op_num_threads = (
            intra_op_num_threads
            if intra_op_num_threads is not None
            else _default_intra_op_threads()
        )
        sess_options.inter_op_num_threads = inter_op_num_threads

        session = ort.InferenceSession(
            str(model_path),
            sess_options=sess_options,
            providers=["CPUExecutionProvider"],
        )

        self._model_dir: Path = resolved_dir
        self._metadata: ExportMetadata = metadata
        self._tokenizer: Tokenizer = tokenizer
        self._session: ort.InferenceSession = session
        self._input_names: frozenset[str] = frozenset(inp.name for inp in session.get_inputs())
        self._output_name: str = session.get_outputs()[0].name

    @property
    def model_dir(self) -> Path:
        return self._model_dir

    @property
    def metadata(self) -> ExportMetadata:
        return self._metadata

    @property
    def model_repo(self) -> str:
        return self._metadata.model_repo

    @property
    def model_name(self) -> str:
        return self._metadata.model_name

    @property
    def revision(self) -> str:
        return self._metadata.revision

    @property
    def embedding_model(self) -> str:
        return self._metadata.embedding_model

    @property
    def dimensions(self) -> int:
        return self._metadata.dimensions

    def embed_passage(self, text: str) -> list[float]:
        """Embed a single document passage using the e5 `passage: ` prefix."""
        return self.embed_passages([text])[0]

    def embed_passages(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed a batch of document passages using the e5 `passage: ` prefix."""
        if not texts:
            return []
        prefixed = [f"{PASSAGE_PREFIX}{text}" for text in texts]
        return self._encode_prefixed(prefixed)

    def embed_query(self, text: str) -> list[float]:
        """Embed a single search query using the e5 `query: ` prefix."""
        return self.embed_queries([text])[0]

    def embed_queries(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed a batch of search queries using the e5 `query: ` prefix."""
        if not texts:
            return []
        prefixed = [f"{QUERY_PREFIX}{text}" for text in texts]
        return self._encode_prefixed(prefixed)

    def _encode_prefixed(self, prefixed_texts: list[str]) -> list[list[float]]:
        encodings = self._tokenizer.encode_batch(prefixed_texts)
        input_ids = np.asarray([enc.ids for enc in encodings], dtype=np.int64)
        attention_mask = np.asarray([enc.attention_mask for enc in encodings], dtype=np.int64)

        feeds: dict[str, NDArray[np.int64]] = {
            "input_ids": input_ids,
            "attention_mask": attention_mask,
        }
        if "token_type_ids" in self._input_names:
            feeds["token_type_ids"] = np.asarray(
                [enc.type_ids for enc in encodings], dtype=np.int64
            )

        outputs = self._session.run([self._output_name], feeds)
        last_hidden_state = np.asarray(outputs[0], dtype=np.float32)
        normalized = _mean_pool_and_normalize(last_hidden_state, attention_mask)
        result: list[list[float]] = normalized.tolist()
        return result


@lru_cache(maxsize=4)
def _load_cached_embedder(resolved_dir: Path) -> E5Embedder:
    return E5Embedder(model_dir=resolved_dir)


def get_embedder(model_dir: Path | str | None = None) -> E5Embedder:
    """Return a cached `E5Embedder` instance for `model_dir` (or configured default)."""
    resolved_dir = (
        Path(model_dir).expanduser().resolve()
        if model_dir is not None
        else get_settings().embedding_model_dir.expanduser().resolve()
    )
    return _load_cached_embedder(resolved_dir)


def clear_embedder_cache() -> None:
    """Clear the cached `E5Embedder` instances (useful in tests)."""
    _load_cached_embedder.cache_clear()
