"""CLI entry point for regenerating or drift-checking committed contract schemas."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from nse.contracts.schemas import (
    DEFAULT_SCHEMAS_DIR,
    RELEASED_SUBDIR,
    build_all_schemas,
    find_schema_drift,
    render_all_schemas,
    serialize_schema,
    write_schemas,
)

__all__ = [
    "DEFAULT_SCHEMAS_DIR",
    "RELEASED_SUBDIR",
    "build_all_schemas",
    "find_schema_drift",
    "main",
    "render_all_schemas",
    "serialize_schema",
    "write_schemas",
]


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for regenerating or drift-checking contract schemas."""
    parser = argparse.ArgumentParser(
        description="Generate or verify committed data contract schemas."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_SCHEMAS_DIR,
        help="Target schemas directory (default: repo schemas/)",
    )
    parser.add_argument(
        "--update-released",
        action="store_true",
        help="Also overwrite the released baseline snapshot under schemas/released/.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Exit non-zero if committed artefacts differ from generated schemas.",
    )
    args = parser.parse_args(argv)

    if args.check:
        drift = find_schema_drift(args.output_dir)
        if drift:
            for msg in drift:
                print(msg, file=sys.stderr)
            return 1
        print(f"All schemas in {args.output_dir} are up to date.")
        return 0

    written = write_schemas(args.output_dir, update_released=args.update_released)
    print(f"Wrote {len(written)} schema artefact(s) to {args.output_dir}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
