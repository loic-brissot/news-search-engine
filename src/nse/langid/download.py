"""Idempotent download and SHA-256 verification for fastText `lid.176.ftz` (D8, §5.2)."""

from __future__ import annotations

import argparse
import hashlib
import os
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import httpx

from nse.config import get_settings

DEFAULT_LID_MODEL_URL: str = "https://dl.fbaipublicfiles.com/fasttext/supervised-models/lid.176.ftz"
DEFAULT_LID_MODEL_SHA256: str = "8f3472cfe8738a7b6099e8e999c3cbfae0dcd15696aac7d7738a8039db603e83"
DEFAULT_LID_MODEL_FILENAME: str = "lid.176.ftz"


@dataclass(frozen=True, slots=True)
class DownloadResult:
    """Outcome of a `download_lid_model` call."""

    output_path: Path
    sha256: str
    downloaded: bool


def compute_file_sha256(path: Path) -> str:
    """Compute the lowercase hex SHA-256 digest of a file."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65_536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _has_matching_model(path: Path, expected_sha256: str) -> bool:
    if not path.is_file() or path.stat().st_size == 0:
        return False
    return compute_file_sha256(path) == expected_sha256.lower()


def download_lid_model(
    output_path: Path | str | None = None,
    *,
    url: str = DEFAULT_LID_MODEL_URL,
    expected_sha256: str = DEFAULT_LID_MODEL_SHA256,
    force: bool = False,
    timeout_seconds: float = 60.0,
) -> DownloadResult:
    """Download and SHA-256-verify `lid.176.ftz` to `output_path` (idempotent).

    When `output_path` already exists with matching SHA-256 and `force=False`,
    returns immediately with `downloaded=False` and makes zero network calls.
    """
    normalized_sha = expected_sha256.strip().lower()
    if not normalized_sha:
        raise ValueError("expected_sha256 must be non-empty")

    target_path = (
        Path(output_path).expanduser().resolve()
        if output_path is not None
        else get_settings().lid_model_path.expanduser().resolve()
    )

    if not force and _has_matching_model(target_path, normalized_sha):
        return DownloadResult(
            output_path=target_path,
            sha256=normalized_sha,
            downloaded=False,
        )

    target_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target_path.name}.",
        suffix=".tmp",
        dir=target_path.parent,
    )
    os.close(fd)
    tmp_path = Path(tmp_name)

    try:
        digest = hashlib.sha256()
        with (
            httpx.stream(
                "GET",
                url,
                follow_redirects=True,
                timeout=timeout_seconds,
            ) as response,
            tmp_path.open("wb") as out_fh,
        ):
            response.raise_for_status()
            for chunk in response.iter_bytes(chunk_size=65_536):
                if chunk:
                    digest.update(chunk)
                    out_fh.write(chunk)

        actual_sha = digest.hexdigest()
        if actual_sha != normalized_sha:
            raise ValueError(
                f"SHA-256 mismatch downloading {url}: expected {normalized_sha}, got {actual_sha}"
            )

        os.replace(tmp_path, target_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise

    return DownloadResult(
        output_path=target_path,
        sha256=actual_sha,
        downloaded=True,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m nse.langid.download",
        description="Download and verify fastText lid.176.ftz language identification model.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Destination file path (defaults to NSE_LID_MODEL_PATH).",
    )
    parser.add_argument(
        "--url",
        default=DEFAULT_LID_MODEL_URL,
        help=f"Source URL for lid.176.ftz (default: {DEFAULT_LID_MODEL_URL}).",
    )
    parser.add_argument(
        "--sha256",
        default=DEFAULT_LID_MODEL_SHA256,
        help=f"Expected SHA-256 checksum (default: {DEFAULT_LID_MODEL_SHA256}).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-download even if a matching checksum file already exists.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    result = download_lid_model(
        output_path=args.output,
        url=args.url,
        expected_sha256=args.sha256,
        force=args.force,
    )
    size_kb = result.output_path.stat().st_size / 1024
    if result.downloaded:
        print(
            f"Downloaded lid.176.ftz ({size_kb:.1f} KiB, sha256={result.sha256[:12]}...) "
            f"to {result.output_path}"
        )
    else:
        print(
            f"fastText model lid.176.ftz ({size_kb:.1f} KiB, sha256={result.sha256[:12]}...) "
            f"already present at {result.output_path} (no-op)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
