"""Shared constants and metadata schema for local ONNX embedding artefacts (D14)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from nse.contracts.snapshots import EMBEDDING_DIM

DEFAULT_MODEL_REPO: str = "intfloat/multilingual-e5-small"
DEFAULT_MODEL_NAME: str = "multilingual-e5-small"
DEFAULT_MODEL_REVISION: str = "614241f622f53c4eeff9890bdc4f31cfecc418b3"
DEFAULT_QUANTIZATION: str = "int8"

MODEL_FILENAME: str = "model_int8.onnx"
TOKENIZER_FILENAME: str = "tokenizer.json"
METADATA_FILENAME: str = "metadata.json"


@dataclass(frozen=True, slots=True)
class ExportMetadata:
    """Metadata stored alongside the exported local ONNX embedding artefacts."""

    model_repo: str
    model_name: str
    revision: str
    embedding_model: str
    dimensions: int
    quantization: str

    def to_dict(self) -> dict[str, str | int]:
        return {
            "model_repo": self.model_repo,
            "model_name": self.model_name,
            "revision": self.revision,
            "embedding_model": self.embedding_model,
            "dimensions": self.dimensions,
            "quantization": self.quantization,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExportMetadata:
        return cls(
            model_repo=str(data["model_repo"]),
            model_name=str(data["model_name"]),
            revision=str(data["revision"]),
            embedding_model=str(data["embedding_model"]),
            dimensions=int(data["dimensions"]),
            quantization=str(data["quantization"]),
        )


def format_embedding_model(model_name: str, revision: str) -> str:
    """Return the canonical `embedding_model` identifier (`<name>@<revision>`)."""
    return f"{model_name}@{revision}"


def expected_metadata(
    *,
    model_repo: str = DEFAULT_MODEL_REPO,
    model_name: str = DEFAULT_MODEL_NAME,
    revision: str = DEFAULT_MODEL_REVISION,
    quantization: str = DEFAULT_QUANTIZATION,
) -> ExportMetadata:
    """Build the expected `ExportMetadata` for a given model revision and quantization."""
    return ExportMetadata(
        model_repo=model_repo,
        model_name=model_name,
        revision=revision,
        embedding_model=format_embedding_model(model_name, revision),
        dimensions=EMBEDDING_DIM,
        quantization=quantization,
    )


def load_export_metadata(model_dir: Path) -> ExportMetadata:
    """Load and validate `metadata.json` from a local exported model directory."""
    metadata_path = model_dir / METADATA_FILENAME
    raw = json.loads(metadata_path.read_text(encoding="utf-8"))
    if not isinstance(raw, Mapping):
        raise ValueError(f"Expected JSON object in {metadata_path}")
    return ExportMetadata.from_dict(raw)
