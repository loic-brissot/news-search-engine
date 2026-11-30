"""Verify that all internal Markdown links and heading anchors resolve."""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LINK_RE = re.compile(r"\[([^\]]*)\]\(([^)]+)\)")
HEADING_RE = re.compile(r"^#{1,6}\s+(.+)$", re.MULTILINE)
FENCED_CODE_RE = re.compile(r"```.*?```", re.DOTALL)


def _slugify(heading: str) -> str:
    slug = heading.strip().lower()
    slug = re.sub(r"[`*_\[\]()]", "", slug)
    slug = re.sub(r"[^\w\s-]", "", slug)
    slug = re.sub(r"\s+", "-", slug)
    return slug


def _heading_anchors(path: Path) -> set[str]:
    text = path.read_text(encoding="utf-8")
    anchors: set[str] = set()
    counts: dict[str, int] = {}
    for match in HEADING_RE.finditer(text):
        slug = _slugify(match.group(1))
        if slug in counts:
            counts[slug] += 1
            anchors.add(f"{slug}-{counts[slug]}")
        else:
            counts[slug] = 0
            anchors.add(slug)
    return anchors


def test_internal_markdown_links_resolve() -> None:
    doc_files = [
        ROOT / "README.md",
        ROOT / "CONTRIBUTING.md",
        *sorted((ROOT / "docs").rglob("*.md")),
    ]
    broken: list[str] = []

    for doc_file in doc_files:
        text = FENCED_CODE_RE.sub("", doc_file.read_text(encoding="utf-8"))
        for match in LINK_RE.finditer(text):
            target = match.group(2).strip()
            if target.startswith(("http://", "https://", "mailto:")):
                continue

            if "#" in target:
                rel_path, anchor = target.split("#", 1)
            else:
                rel_path, anchor = target, None

            dest = doc_file if rel_path == "" else (doc_file.parent / rel_path).resolve()
            if not dest.exists():
                broken.append(f"{doc_file.relative_to(ROOT)}: missing target {target!r}")
                continue

            if anchor and dest.is_file() and anchor not in _heading_anchors(dest):
                broken.append(
                    f"{doc_file.relative_to(ROOT)}: missing anchor #{anchor} in {dest.name}"
                )

    assert not broken, "Broken internal markdown links:\n" + "\n".join(broken)
