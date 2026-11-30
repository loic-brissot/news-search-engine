"""Verify that Terraform HCL configs and plan JSON enforce project tagging."""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

REQUIRED_TAG_KEY = "project"
REQUIRED_TAG_VALUE = "news-search-engine"

# AWS Terraform resource types that do not support resource tags in AWS/Terraform schemas.
NON_TAGGABLE_AWS_RESOURCES: frozenset[str] = frozenset(
    {
        "aws_budgets_budget_action",
        "aws_cloudwatch_log_subscription_filter",
        "aws_dynamodb_table_item",
        "aws_ebs_volume_attachment",
        "aws_ec2_instance_state",
        "aws_ecr_lifecycle_policy",
        "aws_eip_association",
        "aws_glue_catalog_database",
        "aws_glue_catalog_table",
        "aws_iam_group_membership",
        "aws_iam_group_policy",
        "aws_iam_group_policy_attachment",
        "aws_iam_instance_profile_attachment",
        "aws_iam_policy_attachment",
        "aws_iam_role_policy",
        "aws_iam_role_policy_attachment",
        "aws_iam_user_group_membership",
        "aws_iam_user_policy",
        "aws_iam_user_policy_attachment",
        "aws_route",
        "aws_route_table_association",
        "aws_s3_bucket_accelerate_configuration",
        "aws_s3_bucket_acl",
        "aws_s3_bucket_analytics_configuration",
        "aws_s3_bucket_cors_configuration",
        "aws_s3_bucket_intelligent_tiering_configuration",
        "aws_s3_bucket_inventory",
        "aws_s3_bucket_lifecycle_configuration",
        "aws_s3_bucket_logging",
        "aws_s3_bucket_metric",
        "aws_s3_bucket_notification",
        "aws_s3_bucket_object_lock_configuration",
        "aws_s3_bucket_ownership_controls",
        "aws_s3_bucket_policy",
        "aws_s3_bucket_public_access_block",
        "aws_s3_bucket_replication_configuration",
        "aws_s3_bucket_request_payment_configuration",
        "aws_s3_bucket_server_side_encryption_configuration",
        "aws_s3_bucket_versioning",
        "aws_s3_bucket_website_configuration",
        "aws_security_group_rule",
        "aws_sns_topic_policy",
        "aws_sns_topic_subscription",
        "aws_sqs_queue_policy",
        "aws_sqs_queue_redrive_allow_policy",
        "aws_sqs_queue_redrive_policy",
        "aws_ssm_association",
        "aws_volume_attachment",
    }
)


@dataclass(frozen=True)
class HclBlock:
    kind: str
    labels: tuple[str, ...]
    body: str


def _strip_hcl_comments(text: str) -> str:
    """Remove HCL comments (#, //, /* ... */) while preserving strings and heredocs."""
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        # Double-quoted string
        if ch == '"':
            out.append(ch)
            i += 1
            while i < n:
                c = text[i]
                out.append(c)
                if c == "\\" and i + 1 < n:
                    i += 1
                    out.append(text[i])
                    i += 1
                    continue
                i += 1
                if c == '"':
                    break
            continue

        # Heredoc (<<EOF or <<-EOF)
        if text.startswith("<<", i):
            match = re.match(r"<<-?\s*([A-Za-z_][A-Za-z0-9_-]*)", text[i:])
            if match:
                marker = match.group(1)
                line_end = text.find("\n", i)
                if line_end == -1:
                    out.append(text[i:])
                    break
                out.append(text[i : line_end + 1])
                i = line_end + 1
                while i < n:
                    next_end = text.find("\n", i)
                    if next_end == -1:
                        line = text[i:]
                        out.append(line)
                        i = n
                        break
                    line = text[i : next_end + 1]
                    out.append(line)
                    i = next_end + 1
                    if line.strip() == marker:
                        break
                continue

        # Line comments: # or //
        if ch == "#" or text.startswith("//", i):
            line_end = text.find("\n", i)
            if line_end == -1:
                break
            out.append("\n")
            i = line_end + 1
            continue

        # Block comment: /* ... */
        if text.startswith("/*", i):
            end = text.find("*/", i + 2)
            if end == -1:
                break
            newlines = text[i : end + 2].count("\n")
            out.append("\n" * newlines)
            i = end + 2
            continue

        out.append(ch)
        i += 1

    return "".join(out)


def _find_matching_brace(text: str, open_idx: int) -> int:
    """Return index of matching '}' for '{' at open_idx, ignoring strings."""
    depth = 0
    i = open_idx
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == '"':
            i += 1
            while i < n:
                if text[i] == "\\" and i + 1 < n:
                    i += 2
                    continue
                if text[i] == '"':
                    i += 1
                    break
                i += 1
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise ValueError("Unclosed '{' in HCL block")


def _extract_top_level_blocks(text: str) -> list[HclBlock]:
    """Extract top-level HCL blocks (provider, resource, variable, etc.)."""
    cleaned = _strip_hcl_comments(text)
    blocks: list[HclBlock] = []
    i = 0
    n = len(cleaned)
    header_re = re.compile(
        r'\s*([A-Za-z_][A-Za-z0-9_-]*)((?:\s+"[^"]*"|\s+[A-Za-z_][A-Za-z0-9_-]*)*)\s*\{'
    )

    while i < n:
        # Skip whitespace
        while i < n and cleaned[i].isspace():
            i += 1
        if i >= n:
            break

        match = header_re.match(cleaned, i)
        if not match:
            # Skip to next line or brace
            nl = cleaned.find("\n", i)
            i = n if nl == -1 else nl + 1
            continue

        kind = match.group(1)
        raw_labels = match.group(2)
        labels = tuple(re.findall(r'"([^"]*)"|([A-Za-z_][A-Za-z0-9_-]*)', raw_labels))
        flat_labels = tuple(a or b for a, b in labels)

        open_brace = match.end() - 1
        close_brace = _find_matching_brace(cleaned, open_brace)
        body = cleaned[open_brace + 1 : close_brace]
        blocks.append(HclBlock(kind=kind, labels=flat_labels, body=body))
        i = close_brace + 1

    return blocks


def _extract_named_nested_blocks(body: str, block_name: str) -> list[str]:
    """Return bodies of direct/nested blocks named `block_name` inside `body`."""
    bodies: list[str] = []
    pattern = re.compile(rf"(?<![A-Za-z0-9_-]){re.escape(block_name)}\s*\{{")
    pos = 0
    while True:
        match = pattern.search(body, pos)
        if not match:
            break
        open_brace = match.end() - 1
        close_brace = _find_matching_brace(body, open_brace)
        bodies.append(body[open_brace + 1 : close_brace])
        pos = close_brace + 1
    return bodies


def _extract_tags_maps(body: str) -> list[dict[str, str]]:
    """Extract literal/variable key-value pairs from `tags = { ... }` in an HCL body."""
    maps: list[dict[str, str]] = []
    tags_assign = re.compile(r"(?<![A-Za-z0-9_.-])tags\s*=")
    pos = 0
    while True:
        match = tags_assign.search(body, pos)
        if not match:
            break
        expr_start = match.end()
        # Scan until end of expression (newline at brace/paren depth 0)
        i = expr_start
        n = len(body)
        brace_depth = 0
        paren_depth = 0
        while i < n:
            ch = body[i]
            if ch == '"':
                i += 1
                while i < n:
                    if body[i] == "\\" and i + 1 < n:
                        i += 2
                        continue
                    if body[i] == '"':
                        i += 1
                        break
                    i += 1
                continue
            if ch == "{":
                brace_depth += 1
            elif ch == "}":
                if brace_depth == 0:
                    break
                brace_depth -= 1
            elif ch == "(":
                paren_depth += 1
            elif ch == ")":
                paren_depth = max(0, paren_depth - 1)
            elif (
                ch == "\n" and brace_depth == 0 and paren_depth == 0 and body[expr_start:i].strip()
            ):
                break
            i += 1

        expr = body[expr_start:i]
        # Extract any map literal `{ ... }` inside the tags expression (supports merge()).
        j = 0
        while j < len(expr):
            if expr[j] == "{":
                end_j = _find_matching_brace(expr, j)
                map_body = expr[j + 1 : end_j]
                parsed = _parse_map_entries(map_body)
                maps.append(parsed)
                j = end_j + 1
            else:
                j += 1
        pos = i + 1
    return maps


def _parse_map_entries(map_body: str) -> dict[str, str]:
    """Parse `key = "val"` or `key = var.x` entries from an HCL map literal body."""
    entries: dict[str, str] = {}
    entry_re = re.compile(
        r'(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_-]*))\s*=\s*(?:"([^"]*)"|(var\.[A-Za-z_][A-Za-z0-9_-]*))'
    )
    for match in entry_re.finditer(map_body):
        key = match.group(1) or match.group(2)
        val = match.group(3) if match.group(3) is not None else match.group(4)
        if key and val is not None:
            entries[key] = val
    return entries


def _resolve_value(raw_val: str | None, var_defaults: dict[str, str]) -> str | None:
    if raw_val is None:
        return None
    if raw_val.startswith("var."):
        return var_defaults.get(raw_val.removeprefix("var."))
    return raw_val


def _extract_var_defaults(blocks: list[HclBlock]) -> dict[str, str]:
    defaults: dict[str, str] = {}
    for block in blocks:
        if block.kind == "variable" and block.labels:
            var_name = block.labels[0]
            match = re.search(r'(?<![A-Za-z0-9_-])default\s*=\s*"([^"]*)"', block.body)
            if match:
                defaults[var_name] = match.group(1)
    return defaults


def _has_required_project_tag(
    tags_maps: list[dict[str, str]],
    var_defaults: dict[str, str],
) -> tuple[bool, str | None]:
    """Return (has_valid_tag, conflicting_value_if_any)."""
    found_valid = False
    for tag_map in tags_maps:
        if REQUIRED_TAG_KEY in tag_map:
            resolved = _resolve_value(tag_map[REQUIRED_TAG_KEY], var_defaults)
            if resolved != REQUIRED_TAG_VALUE:
                return False, resolved or tag_map[REQUIRED_TAG_KEY]
            found_valid = True
    return found_valid, None


def check_infra_dir(infra_path: Path) -> list[str]:
    """Statically validate HCL files under `infra_path` for project tagging."""
    if not infra_path.exists():
        return [f"Path does not exist: {infra_path}"]

    if infra_path.is_file():
        tf_files_by_dir: dict[Path, list[Path]] = {infra_path.parent: [infra_path]}
    else:
        tf_files_by_dir = {}
        for tf_file in sorted(infra_path.rglob("*.tf")):
            if ".terraform" in tf_file.parts:
                continue
            tf_files_by_dir.setdefault(tf_file.parent, []).append(tf_file)

    if not tf_files_by_dir:
        return [f"No .tf files found under {infra_path}"]

    errors: list[str] = []

    for _dir_path, files in sorted(tf_files_by_dir.items()):
        dir_blocks: list[tuple[Path, HclBlock]] = []
        all_blocks: list[HclBlock] = []
        for tf_file in files:
            content = tf_file.read_text(encoding="utf-8")
            try:
                blocks = _extract_top_level_blocks(content)
            except ValueError as exc:
                errors.append(f"{tf_file}: failed to parse HCL: {exc}")
                continue
            for blk in blocks:
                dir_blocks.append((tf_file, blk))
                all_blocks.append(blk)

        var_defaults = _extract_var_defaults(all_blocks)

        aws_providers = [
            (tf_file, blk)
            for tf_file, blk in dir_blocks
            if blk.kind == "provider" and blk.labels and blk.labels[0] == "aws"
        ]

        dir_has_default_tags = False
        if aws_providers:
            for tf_file, prov in aws_providers:
                default_tag_blocks = _extract_named_nested_blocks(prov.body, "default_tags")
                if not default_tag_blocks:
                    errors.append(
                        f'{tf_file}: provider "aws" must define default_tags with '
                        f'{REQUIRED_TAG_KEY} = "{REQUIRED_TAG_VALUE}"'
                    )
                    continue
                prov_maps: list[dict[str, str]] = []
                for dt_body in default_tag_blocks:
                    prov_maps.extend(_extract_tags_maps(dt_body))
                valid, conflict = _has_required_project_tag(prov_maps, var_defaults)
                if not valid:
                    detail = (
                        f'found "{conflict}"'
                        if conflict is not None
                        else f'missing "{REQUIRED_TAG_KEY}"'
                    )
                    errors.append(
                        f'{tf_file}: provider "aws" default_tags must set '
                        f'{REQUIRED_TAG_KEY} = "{REQUIRED_TAG_VALUE}" ({detail})'
                    )
                else:
                    dir_has_default_tags = True

        for tf_file, blk in dir_blocks:
            if blk.kind != "resource" or len(blk.labels) < 2:
                continue
            res_type, res_name = blk.labels[0], blk.labels[1]
            if not res_type.startswith("aws_"):
                continue

            tags_maps = _extract_tags_maps(blk.body)
            valid_in_resource, conflict = _has_required_project_tag(tags_maps, var_defaults)

            if conflict is not None:
                errors.append(
                    f'{tf_file}: resource "{res_type}" "{res_name}" overrides '
                    f'tags.{REQUIRED_TAG_KEY} to "{conflict}" '
                    f'(expected "{REQUIRED_TAG_VALUE}")'
                )
                continue

            if res_type in NON_TAGGABLE_AWS_RESOURCES:
                continue

            if not dir_has_default_tags and not valid_in_resource:
                errors.append(
                    f'{tf_file}: taggable resource "{res_type}" "{res_name}" is missing '
                    f'tag {REQUIRED_TAG_KEY} = "{REQUIRED_TAG_VALUE}" '
                    '(and no provider "aws" default_tags found)'
                )

    return errors


def check_plan_json(plan_path: Path) -> list[str]:
    """Validate a Terraform `show -json` plan file for required project tags."""
    if not plan_path.is_file():
        return [f"Plan JSON file not found: {plan_path}"]

    try:
        plan: dict[str, Any] = json.loads(plan_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        return [f"Invalid plan JSON in {plan_path}: {exc}"]

    errors: list[str] = []
    for change_entry in plan.get("resource_changes", []):
        if change_entry.get("mode") != "managed":
            continue
        res_type = str(change_entry.get("type", ""))
        if not res_type.startswith("aws_"):
            continue

        change = change_entry.get("change") or {}
        actions = change.get("actions") or []
        if "create" not in actions and "update" not in actions:
            continue

        address = str(change_entry.get("address") or f"{res_type}.{change_entry.get('name', '')}")
        after = change.get("after")
        after_dict: dict[str, Any] = after if isinstance(after, dict) else {}
        after_unknown = change.get("after_unknown")
        unknown_dict: dict[str, Any] = after_unknown if isinstance(after_unknown, dict) else {}

        has_tag_schema = (
            "tags" in after_dict
            or "tags_all" in after_dict
            or "tags" in unknown_dict
            or "tags_all" in unknown_dict
        )
        if not has_tag_schema and res_type in NON_TAGGABLE_AWS_RESOURCES:
            continue

        tags_raw = after_dict.get("tags")
        tags: dict[str, Any] = tags_raw if isinstance(tags_raw, dict) else {}
        tags_all_raw = after_dict.get("tags_all")
        tags_all: dict[str, Any] = tags_all_raw if isinstance(tags_all_raw, dict) else {}

        if REQUIRED_TAG_KEY in tags and tags[REQUIRED_TAG_KEY] != REQUIRED_TAG_VALUE:
            errors.append(
                f"{address}: tags.{REQUIRED_TAG_KEY} is {tags[REQUIRED_TAG_KEY]!r}, "
                f"expected {REQUIRED_TAG_VALUE!r}"
            )
            continue

        if (
            tags_all.get(REQUIRED_TAG_KEY) != REQUIRED_TAG_VALUE
            and tags.get(REQUIRED_TAG_KEY) != REQUIRED_TAG_VALUE
        ):
            errors.append(
                f"{address}: missing tag {REQUIRED_TAG_KEY} = {REQUIRED_TAG_VALUE!r} "
                f"(tags_all={tags_all!r})"
            )

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify Terraform resources carry project = news-search-engine."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--plan-json",
        type=Path,
        help="Path to `terraform show -json` output to check.",
    )
    group.add_argument(
        "--infra-dir",
        type=Path,
        help="Path to Terraform HCL directory or file (default: infra).",
    )
    args = parser.parse_args(argv)

    if args.plan_json is not None:
        errors = check_plan_json(args.plan_json)
        target_label = f"plan JSON {args.plan_json}"
    else:
        infra_dir = args.infra_dir if args.infra_dir is not None else Path("infra")
        errors = check_infra_dir(infra_dir)
        target_label = f"Terraform config {infra_dir}"

    if errors:
        for err in errors:
            print(f"ERROR: {err}", file=sys.stderr)
        return 1

    print(
        f"Tag check passed ({target_label}): "
        f"all taggable resources carry {REQUIRED_TAG_KEY}={REQUIRED_TAG_VALUE}."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
