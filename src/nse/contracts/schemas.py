"""Deterministic schema artefact builders, writers, and drift detection."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from nse.contracts.messages import QueueMessageContracts
from nse.contracts.snapshots import STAGED_SNAPSHOT_ADAPTER
from nse.contracts.tables import (
    ICEBERG_TABLE_SCHEMAS,
    build_postgres_serve_articles_spec,
)

DEFAULT_SCHEMAS_DIR: Path = Path(__file__).resolve().parents[3] / "schemas"
RELEASED_SUBDIR: str = "released"


def build_all_schemas() -> dict[str, dict[str, Any]]:
    """Build all contract schema artefacts keyed by relative path under `schemas/`."""
    artefacts: dict[str, dict[str, Any]] = {
        "staged_snapshot.schema.json": STAGED_SNAPSHOT_ADAPTER.json_schema(mode="validation"),
        "messages.schema.json": QueueMessageContracts.model_json_schema(mode="validation"),
        "postgres/serve_articles.json": build_postgres_serve_articles_spec(),
    }
    for table_name, iceberg_schema in ICEBERG_TABLE_SCHEMAS.items():
        artefacts[f"iceberg/{table_name}.json"] = iceberg_schema.model_dump(mode="json")
    return dict(sorted(artefacts.items()))


def serialize_schema(data: Mapping[str, Any]) -> str:
    """Render a schema dictionary deterministically as formatted JSON."""
    return json.dumps(data, indent=2, sort_keys=True) + "\n"


def render_all_schemas(
    schemas: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, str]:
    """Render all contract schema artefacts to deterministic JSON strings."""
    source = build_all_schemas() if schemas is None else schemas
    return {rel_path: serialize_schema(data) for rel_path, data in sorted(source.items())}


def write_schemas(
    output_dir: Path = DEFAULT_SCHEMAS_DIR,
    *,
    update_released: bool = False,
) -> list[Path]:
    """Write generated schema artefacts to `output_dir` (and optionally `released/`)."""
    rendered = render_all_schemas()
    written: list[Path] = []
    targets: list[Path] = [output_dir]
    if update_released:
        targets.append(output_dir / RELEASED_SUBDIR)

    for target_root in targets:
        for rel_path, content in rendered.items():
            dest = target_root / rel_path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_text(content, encoding="utf-8")
            written.append(dest)

    return written


def find_schema_drift(
    schemas_dir: Path = DEFAULT_SCHEMAS_DIR,
    expected: Mapping[str, str] | None = None,
) -> list[str]:
    """Compare committed schema files under `schemas_dir` against generated artefacts."""
    expected_map = render_all_schemas() if expected is None else expected
    errors: list[str] = []

    for rel_path, expected_content in sorted(expected_map.items()):
        committed_path = schemas_dir / rel_path
        if not committed_path.exists():
            errors.append(f"Missing generated schema artefact: {rel_path}")
            continue
        actual_content = committed_path.read_text(encoding="utf-8")
        if actual_content != expected_content:
            errors.append(
                f"Schema drift detected in {rel_path} "
                "(run `make generate-schemas` to regenerate committed artefacts)"
            )

    if schemas_dir.exists():
        released_root = (schemas_dir / RELEASED_SUBDIR).resolve()
        for existing in sorted(schemas_dir.rglob("*.json")):
            if existing.resolve().is_relative_to(released_root):
                continue
            rel = existing.relative_to(schemas_dir).as_posix()
            if rel not in expected_map:
                errors.append(f"Unexpected schema artefact not backed by a contract: {rel}")

    return errors
