"""Additive-only backward-compatibility checker for generated contract schemas (§4.5)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from nse.contracts.schemas import DEFAULT_SCHEMAS_DIR, RELEASED_SUBDIR


@dataclass(frozen=True, slots=True)
class CompatibilityError:
    """Describes a single breaking (non-additive) schema change."""

    artefact: str
    location: str
    message: str

    def format(self) -> str:
        return f"{self.artefact} [{self.location}]: {self.message}"


def _json_schema_allows_null(prop_schema: Mapping[str, Any]) -> bool:
    """Return True if a JSON Schema property accepts `null`."""
    prop_type = prop_schema.get("type")
    if prop_type == "null":
        return True
    if isinstance(prop_type, list) and "null" in prop_type:
        return True
    for union_key in ("anyOf", "oneOf"):
        branches = prop_schema.get(union_key)
        if isinstance(branches, list):
            for branch in branches:
                if isinstance(branch, Mapping) and _json_schema_allows_null(branch):
                    return True
    return False


def _strip_null_branches(prop_schema: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize a JSON Schema property by stripping nullability wrappers and metadata."""
    ignored_keys = {"title", "description", "default"}
    for union_key in ("anyOf", "oneOf"):
        branches = prop_schema.get(union_key)
        if isinstance(branches, list):
            non_null = [
                _strip_null_branches(branch)
                for branch in branches
                if isinstance(branch, Mapping) and branch.get("type") != "null"
            ]
            if len(non_null) == 1:
                merged = {
                    k: v for k, v in prop_schema.items() if k not in ignored_keys and k != union_key
                }
                merged.update(non_null[0])
                return merged
            return {
                **{
                    k: v for k, v in prop_schema.items() if k not in ignored_keys and k != union_key
                },
                union_key: non_null,
            }

    normalized: dict[str, Any] = {}
    for key, value in prop_schema.items():
        if key in ignored_keys:
            continue
        if key == "type" and isinstance(value, list):
            non_null_types = [t for t in value if t != "null"]
            normalized[key] = non_null_types[0] if len(non_null_types) == 1 else non_null_types
        elif key == "items" and isinstance(value, Mapping):
            normalized[key] = _strip_null_branches(value)
        else:
            normalized[key] = value
    return normalized


def _compare_json_property_schema(
    artefact: str,
    location: str,
    released_prop: Mapping[str, Any],
    current_prop: Mapping[str, Any],
) -> list[CompatibilityError]:
    """Check that an existing JSON Schema property's type and nullability did not break."""
    errors: list[CompatibilityError] = []

    if _json_schema_allows_null(released_prop) and not _json_schema_allows_null(current_prop):
        errors.append(
            CompatibilityError(
                artefact=artefact,
                location=location,
                message="nullable field made non-nullable",
            )
        )

    rel_norm = _strip_null_branches(released_prop)
    cur_norm = _strip_null_branches(current_prop)

    # Check enum widening separately (removing values is breaking; adding values is additive).
    rel_enum = rel_norm.get("enum")
    cur_enum = cur_norm.get("enum")
    if isinstance(rel_enum, list):
        if not isinstance(cur_enum, list):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=location,
                    message=f"enum constraint changed from {rel_enum!r} to non-enum",
                )
            )
        else:
            removed_vals = [val for val in rel_enum if val not in cur_enum]
            if removed_vals:
                errors.append(
                    CompatibilityError(
                        artefact=artefact,
                        location=location,
                        message=f"enum values removed: {removed_vals!r}",
                    )
                )

    rel_cmp = {k: v for k, v in rel_norm.items() if k != "enum"}
    cur_cmp = {k: v for k, v in cur_norm.items() if k != "enum"}
    if rel_cmp != cur_cmp:
        errors.append(
            CompatibilityError(
                artefact=artefact,
                location=location,
                message=(
                    f"field type/constraints changed: released={rel_cmp!r}, current={cur_cmp!r}"
                ),
            )
        )

    return errors


def _compare_json_object(
    artefact: str,
    scope: str,
    released_obj: Mapping[str, Any],
    current_obj: Mapping[str, Any],
) -> list[CompatibilityError]:
    errors: list[CompatibilityError] = []

    rel_props_raw = released_obj.get("properties")
    cur_props_raw = current_obj.get("properties")
    rel_props: Mapping[str, Any] = rel_props_raw if isinstance(rel_props_raw, Mapping) else {}
    cur_props: Mapping[str, Any] = cur_props_raw if isinstance(cur_props_raw, Mapping) else {}

    rel_req_raw = released_obj.get("required")
    cur_req_raw = current_obj.get("required")
    rel_req: set[str] = set(rel_req_raw) if isinstance(rel_req_raw, list) else set()
    cur_req: set[str] = set(cur_req_raw) if isinstance(cur_req_raw, list) else set()

    for prop_name, rel_prop in rel_props.items():
        location = f"{scope}.{prop_name}" if scope else prop_name
        if prop_name not in cur_props:
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=location,
                    message="field removed or renamed",
                )
            )
            continue

        if prop_name not in rel_req and prop_name in cur_req:
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=location,
                    message="optional field made required",
                )
            )

        cur_prop = cur_props[prop_name]
        if isinstance(rel_prop, Mapping) and isinstance(cur_prop, Mapping):
            errors.extend(_compare_json_property_schema(artefact, location, rel_prop, cur_prop))

    for prop_name in cur_props:
        if prop_name in rel_props:
            continue
        location = f"{scope}.{prop_name}" if scope else prop_name
        if prop_name in cur_req:
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=location,
                    message="new field must be optional/nullable, not required",
                )
            )

    return errors


def check_json_schema_compatibility(
    artefact: str,
    released: Mapping[str, Any],
    current: Mapping[str, Any],
) -> list[CompatibilityError]:
    """Verify that `current` JSON Schema is an additive evolution of `released`."""
    errors: list[CompatibilityError] = []

    if "properties" in released or "properties" in current:
        errors.extend(_compare_json_object(artefact, "$", released, current))

    for union_key in ("oneOf", "anyOf"):
        rel_variants = released.get(union_key)
        cur_variants = current.get(union_key)
        if isinstance(rel_variants, list):
            if not isinstance(cur_variants, list):
                errors.append(
                    CompatibilityError(
                        artefact=artefact,
                        location=f"$.{union_key}",
                        message=f"top-level {union_key} union removed",
                    )
                )
            else:
                for variant in rel_variants:
                    if variant not in cur_variants:
                        errors.append(
                            CompatibilityError(
                                artefact=artefact,
                                location=f"$.{union_key}",
                                message=f"union variant removed: {variant!r}",
                            )
                        )

    rel_defs_raw = released.get("$defs")
    cur_defs_raw = current.get("$defs")
    rel_defs: Mapping[str, Any] = rel_defs_raw if isinstance(rel_defs_raw, Mapping) else {}
    cur_defs: Mapping[str, Any] = cur_defs_raw if isinstance(cur_defs_raw, Mapping) else {}

    for def_name, rel_def in rel_defs.items():
        if def_name not in cur_defs:
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=f"$defs.{def_name}",
                    message="definition removed or renamed",
                )
            )
            continue
        cur_def = cur_defs[def_name]
        if isinstance(rel_def, Mapping) and isinstance(cur_def, Mapping):
            if "properties" in rel_def or "properties" in cur_def:
                errors.extend(_compare_json_object(artefact, f"$defs.{def_name}", rel_def, cur_def))
            else:
                errors.extend(
                    _compare_json_property_schema(artefact, f"$defs.{def_name}", rel_def, cur_def)
                )

    return errors


def check_iceberg_schema_compatibility(
    artefact: str,
    released: Mapping[str, Any],
    current: Mapping[str, Any],
) -> list[CompatibilityError]:
    """Verify that `current` Iceberg schema JSON is an additive evolution of `released`."""
    errors: list[CompatibilityError] = []

    rel_fields_raw = released.get("fields", [])
    cur_fields_raw = current.get("fields", [])
    if not isinstance(rel_fields_raw, list) or not isinstance(cur_fields_raw, list):
        return [
            CompatibilityError(
                artefact=artefact,
                location="fields",
                message="invalid Iceberg schema: 'fields' must be a list",
            )
        ]

    rel_by_name: dict[str, Mapping[str, Any]] = {
        str(f["name"]): f for f in rel_fields_raw if isinstance(f, Mapping)
    }
    rel_by_id: dict[int, Mapping[str, Any]] = {
        int(f["id"]): f for f in rel_fields_raw if isinstance(f, Mapping)
    }
    cur_by_name: dict[str, Mapping[str, Any]] = {
        str(f["name"]): f for f in cur_fields_raw if isinstance(f, Mapping)
    }
    cur_by_id: dict[int, Mapping[str, Any]] = {
        int(f["id"]): f for f in cur_fields_raw if isinstance(f, Mapping)
    }

    for name, rf in rel_by_name.items():
        rf_id = int(rf["id"])
        if name not in cur_by_name:
            if rf_id in cur_by_id:
                new_name = cur_by_id[rf_id]["name"]
                errors.append(
                    CompatibilityError(
                        artefact=artefact,
                        location=name,
                        message=f"field renamed from {name!r} to {new_name!r} (id={rf_id})",
                    )
                )
            else:
                errors.append(
                    CompatibilityError(
                        artefact=artefact,
                        location=name,
                        message=f"field removed (id={rf_id})",
                    )
                )
            continue

        cf = cur_by_name[name]
        cf_id = int(cf["id"])
        if cf_id != rf_id:
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message=f"field id changed from {rf_id} to {cf_id}",
                )
            )
        if cf.get("type") != rf.get("type"):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message=f"field type changed from {rf.get('type')!r} to {cf.get('type')!r}",
                )
            )
        if not bool(rf.get("required")) and bool(cf.get("required")):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message="nullable field made required",
                )
            )

    for name, cf in cur_by_name.items():
        if name in rel_by_name:
            continue
        cf_id = int(cf["id"])
        if cf_id in rel_by_id:
            old_name = rel_by_id[cf_id]["name"]
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message=f"new field reuses released field id {cf_id} (was {old_name!r})",
                )
            )
        if bool(cf.get("required")):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message="new field must be nullable (required=false)",
                )
            )

    return errors


def check_postgres_spec_compatibility(
    artefact: str,
    released: Mapping[str, Any],
    current: Mapping[str, Any],
) -> list[CompatibilityError]:
    """Verify that `current` Postgres table spec is an additive evolution of `released`."""
    errors: list[CompatibilityError] = []

    for meta_key in ("schema", "table", "primary_key", "partition_by"):
        if released.get(meta_key) != current.get(meta_key):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=meta_key,
                    message=(
                        f"table {meta_key} changed from {released.get(meta_key)!r} "
                        f"to {current.get(meta_key)!r}"
                    ),
                )
            )

    rel_cols_raw = released.get("columns", [])
    cur_cols_raw = current.get("columns", [])
    if not isinstance(rel_cols_raw, list) or not isinstance(cur_cols_raw, list):
        return [
            CompatibilityError(
                artefact=artefact,
                location="columns",
                message="invalid Postgres spec: 'columns' must be a list",
            )
        ]

    rel_by_name: dict[str, Mapping[str, Any]] = {
        str(c["name"]): c for c in rel_cols_raw if isinstance(c, Mapping)
    }
    cur_by_name: dict[str, Mapping[str, Any]] = {
        str(c["name"]): c for c in cur_cols_raw if isinstance(c, Mapping)
    }

    for name, rc in rel_by_name.items():
        if name not in cur_by_name:
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message="column removed or renamed",
                )
            )
            continue

        cc = cur_by_name[name]
        if cc.get("pg_type") != rc.get("pg_type"):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message=(
                        f"column type changed from {rc.get('pg_type')!r} to {cc.get('pg_type')!r}"
                    ),
                )
            )
        if bool(rc.get("nullable")) and not bool(cc.get("nullable")):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message="nullable column made NOT NULL",
                )
            )

    for name, cc in cur_by_name.items():
        if name in rel_by_name:
            continue
        if not bool(cc.get("nullable")):
            errors.append(
                CompatibilityError(
                    artefact=artefact,
                    location=name,
                    message="new column must be nullable",
                )
            )

    return errors


def check_schemas_compatibility(
    released_schemas: Mapping[str, Mapping[str, Any]],
    current_schemas: Mapping[str, Mapping[str, Any]],
) -> list[CompatibilityError]:
    """Compare a mapping of released schema dicts against current schema dicts."""
    errors: list[CompatibilityError] = []

    for rel_path, rel_data in sorted(released_schemas.items()):
        if rel_path not in current_schemas:
            errors.append(
                CompatibilityError(
                    artefact=rel_path,
                    location="$",
                    message="schema artefact removed",
                )
            )
            continue

        cur_data = current_schemas[rel_path]
        if rel_path.startswith("iceberg/"):
            errors.extend(check_iceberg_schema_compatibility(rel_path, rel_data, cur_data))
        elif rel_path.startswith("postgres/"):
            errors.extend(check_postgres_spec_compatibility(rel_path, rel_data, cur_data))
        elif rel_path.endswith(".schema.json"):
            errors.extend(check_json_schema_compatibility(rel_path, rel_data, cur_data))
        else:
            errors.append(
                CompatibilityError(
                    artefact=rel_path,
                    location="$",
                    message="unknown schema artefact kind",
                )
            )

    return errors


def load_schemas_from_dir(
    root: Path,
    *,
    exclude_subdir: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Load all `.json` schema files beneath `root` keyed by POSIX relative path."""
    loaded: dict[str, dict[str, Any]] = {}
    if not root.exists():
        return loaded

    excluded_path = (root / exclude_subdir).resolve() if exclude_subdir else None
    for path in sorted(root.rglob("*.json")):
        if excluded_path is not None and path.resolve().is_relative_to(excluded_path):
            continue
        rel = path.relative_to(root).as_posix()
        raw: Any = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Expected JSON object in {path}")
        loaded[rel] = raw
    return loaded


def check_directory_compatibility(
    schemas_dir: Path = DEFAULT_SCHEMAS_DIR,
    released_dir: Path | None = None,
) -> list[CompatibilityError]:
    """Check backward compatibility of `schemas_dir` against `released_dir`."""
    resolved_released = (schemas_dir / RELEASED_SUBDIR) if released_dir is None else released_dir
    released_schemas = load_schemas_from_dir(resolved_released)
    if not released_schemas:
        return [
            CompatibilityError(
                artefact=str(resolved_released),
                location="$",
                message="no released baseline schemas found",
            )
        ]

    current_schemas = load_schemas_from_dir(schemas_dir, exclude_subdir=RELEASED_SUBDIR)
    return check_schemas_compatibility(released_schemas, current_schemas)
