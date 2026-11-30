"""Download and dynamically quantize `intfloat/multilingual-e5-small` to int8 ONNX (D14)."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from nse.config import get_settings
from nse.embeddings.metadata import (
    DEFAULT_MODEL_NAME,
    DEFAULT_MODEL_REPO,
    DEFAULT_MODEL_REVISION,
    DEFAULT_QUANTIZATION,
    METADATA_FILENAME,
    MODEL_FILENAME,
    TOKENIZER_FILENAME,
    ExportMetadata,
    expected_metadata,
    load_export_metadata,
)

HF_ONNX_MODEL_PATH: str = "onnx/model.onnx"
HF_TOKENIZER_PATH: str = "onnx/tokenizer.json"
QUANTIZED_OP_TYPES: tuple[str, ...] = ("MatMul", "Gemm", "Gather")


@dataclass(frozen=True, slots=True)
class ExportResult:
    """Outcome of a model export call."""

    output_dir: Path
    model_path: Path
    tokenizer_path: Path
    metadata_path: Path
    metadata: ExportMetadata
    exported: bool


def _has_matching_export(output_dir: Path, expected: ExportMetadata) -> bool:
    """Return True iff all exported artefacts exist and match `expected` metadata."""
    model_path = output_dir / MODEL_FILENAME
    tokenizer_path = output_dir / TOKENIZER_FILENAME
    metadata_path = output_dir / METADATA_FILENAME
    for artefact in (model_path, tokenizer_path, metadata_path):
        if not artefact.is_file() or artefact.stat().st_size == 0:
            return False
    try:
        current = load_export_metadata(output_dir)
    except (OSError, ValueError, KeyError, TypeError):
        return False
    return current == expected


def _atomic_copy_file(src: Path, dst: Path) -> None:
    """Copy `src` to `dst` via a sibling temp file and atomic rename."""
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dst.name}.", suffix=".tmp", dir=dst.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        shutil.copyfile(src, tmp_path)
        os.replace(tmp_path, dst)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _atomic_write_json(payload: Mapping[str, Any], dst: Path) -> None:
    """Write formatted JSON to `dst` via a sibling temp file and atomic rename."""
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dst.name}.", suffix=".tmp", dir=dst.parent)
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        tmp_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(tmp_path, dst)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def export_model(
    output_dir: Path | str | None = None,
    *,
    model_repo: str = DEFAULT_MODEL_REPO,
    model_name: str = DEFAULT_MODEL_NAME,
    revision: str = DEFAULT_MODEL_REVISION,
    force: bool = False,
) -> ExportResult:
    """Download the pinned ONNX model and dynamically quantize it to int8.

    If `model_int8.onnx`, `tokenizer.json`, and `metadata.json` already exist in
    `output_dir` and match the requested model revision and quantization, this
    function returns immediately with `exported=False` and makes zero network calls.
    """
    target_dir = (
        Path(output_dir).expanduser().resolve()
        if output_dir is not None
        else get_settings().embedding_model_dir.expanduser().resolve()
    )
    expected = expected_metadata(
        model_repo=model_repo,
        model_name=model_name,
        revision=revision,
        quantization=DEFAULT_QUANTIZATION,
    )
    model_path = target_dir / MODEL_FILENAME
    tokenizer_path = target_dir / TOKENIZER_FILENAME
    metadata_path = target_dir / METADATA_FILENAME

    if not force and _has_matching_export(target_dir, expected):
        return ExportResult(
            output_dir=target_dir,
            model_path=model_path,
            tokenizer_path=tokenizer_path,
            metadata_path=metadata_path,
            metadata=expected,
            exported=False,
        )

    # Defer network / quantization imports until an actual export is required.
    from huggingface_hub import hf_hub_download
    from onnxruntime.quantization import QuantType, quantize_dynamic

    target_dir.mkdir(parents=True, exist_ok=True)

    fp32_cached_path = Path(
        hf_hub_download(
            repo_id=model_repo,
            filename=HF_ONNX_MODEL_PATH,
            revision=revision,
        )
    )
    downloaded_tokenizer_path = Path(
        hf_hub_download(
            repo_id=model_repo,
            filename=HF_TOKENIZER_PATH,
            revision=revision,
        )
    )

    with tempfile.TemporaryDirectory(prefix=".export-work-", dir=target_dir) as work_dir_str:
        work_dir = Path(work_dir_str)
        work_fp32_path = work_dir / "model.onnx"
        work_int8_path = work_dir / MODEL_FILENAME
        shutil.copyfile(fp32_cached_path, work_fp32_path)

        quantize_dynamic(
            model_input=str(work_fp32_path),
            model_output=str(work_int8_path),
            weight_type=QuantType.QUInt8,
            op_types_to_quantize=list(QUANTIZED_OP_TYPES),
        )
        _atomic_copy_file(downloaded_tokenizer_path, tokenizer_path)
        os.replace(work_int8_path, model_path)
        # Write metadata last so an interrupted export never looks complete.
        _atomic_write_json(expected.to_dict(), metadata_path)

    return ExportResult(
        output_dir=target_dir,
        model_path=model_path,
        tokenizer_path=tokenizer_path,
        metadata_path=metadata_path,
        metadata=expected,
        exported=True,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m nse.embeddings.export",
        description="Download and export multilingual-e5-small as int8 ONNX.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Destination directory (defaults to NSE_EMBEDDING_MODEL_DIR).",
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_MODEL_REPO,
        help=f"Hugging Face repository ID (default: {DEFAULT_MODEL_REPO}).",
    )
    parser.add_argument(
        "--revision",
        default=DEFAULT_MODEL_REVISION,
        help=f"Pinned Hugging Face commit SHA (default: {DEFAULT_MODEL_REVISION}).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download and re-quantize even if matching artefacts already exist.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    result = export_model(
        output_dir=args.output_dir,
        model_repo=args.repo,
        revision=args.revision,
        force=args.force,
    )
    if result.exported:
        size_mb = result.model_path.stat().st_size / (1024 * 1024)
        print(
            f"Exported {result.metadata.embedding_model} ({result.metadata.quantization}, "
            f"{size_mb:.1f} MiB) to {result.output_dir}"
        )
    else:
        print(
            f"Embedding model {result.metadata.embedding_model} ({result.metadata.quantization}) "
            f"already present at {result.output_dir} (no-op)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
