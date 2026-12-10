"""Built-in Feishu Markdown, card table, and glossary fallback checks for Layer 1."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
import importlib.util
import json
from pathlib import Path
import re
from typing import Any, Literal

FindingSeverity = Literal["error", "warn"]

DEFAULT_FORBIDDEN_TERMS: tuple[str, ...] = ("门禁", "夹具", "代币", "兜底", "闭环", "抓手")
_FENCE_RE = re.compile(r"^[ \t]*(`{3,}|~{3,})(.*)$")
_TABLE_SEP_RE = re.compile(r":?-{3,}:?")
_BOLD_LINE_CLEANER = re.compile(r"`[^`]*`")


@dataclass(frozen=True)
class DeterministicFinding:
    """Single deterministic Layer 1 failure or warning."""

    rule_id: str
    severity: FindingSeverity
    message: str
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def load_feishu_markdown_module() -> Any | None:
    """Load feishu-bridge/feishu_markdown.py dynamically if present in the repo."""
    candidate = Path(__file__).resolve().parents[1] / "feishu-bridge" / "feishu_markdown.py"
    if not candidate.is_file():
        return None
    spec = importlib.util.spec_from_file_location("_pika_feishu_markdown", candidate)
    if spec is None or spec.loader is None:
        return None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def find_extra_forbidden_terms(content: str, extra_terms: Sequence[str]) -> list[DeterministicFinding]:
    """Check project-specific forbidden terms using feishu_markdown's prose parser when available."""
    cleaned = tuple(dict.fromkeys(term.strip() for term in extra_terms if term.strip()))
    if not cleaned:
        return []
    feishu_md = load_feishu_markdown_module()
    if feishu_md is not None and hasattr(feishu_md, "find_forbidden_terms"):
        hits = feishu_md.find_forbidden_terms(content, terms=cleaned)
    else:
        hits = [term for term in cleaned if term in content]
    return [
        DeterministicFinding(
            rule_id="L1_PROJECT_FORBIDDEN_TERM",
            severity="error",
            message=f"Project forbidden term found: {term!r}.",
            detail=term,
        )
        for term in hits
    ]


def check_glossary_variants_json(content: str, glossary_path: Path | None) -> list[DeterministicFinding]:
    """Check forbidden_variants declared in a doc-quality-gate compatible glossary JSON file."""
    if glossary_path is None or not glossary_path.is_file():
        return []
    try:
        data = json.loads(glossary_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    entries = data.get("entries") if isinstance(data, Mapping) else None
    if not isinstance(entries, list):
        return []
    findings: list[DeterministicFinding] = []
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        status = str(entry.get("status") or "active").strip().lower()
        if status != "active":
            continue
        canonical = str(entry.get("canonical") or entry.get("term") or "").strip()
        variants = entry.get("forbidden_variants")
        if not isinstance(variants, list):
            continue
        for variant in variants:
            token = str(variant).strip()
            if token and token != canonical and token in content:
                findings.append(
                    DeterministicFinding(
                        rule_id="TERM_FORBIDDEN_VARIANT",
                        severity="error",
                        message=f"Disallowed term variant {token!r}; use {canonical!r}.",
                        detail=token,
                    )
                )
    return findings


def run_builtin_feishu_checks(
    content: str,
    *,
    surface: str,
    glossary_path: Path | None,
    extra_forbidden_terms: Sequence[str],
) -> list[DeterministicFinding]:
    """Run built-in forbidden term, Markdown fence/bold, card table, and glossary checks."""
    findings: list[DeterministicFinding] = []
    feishu_md = load_feishu_markdown_module()
    base_terms = tuple(getattr(feishu_md, "FORBIDDEN_TERMS", DEFAULT_FORBIDDEN_TERMS))
    terms = tuple(dict.fromkeys((*base_terms, *(t.strip() for t in extra_forbidden_terms if t.strip()))))

    if feishu_md is not None and hasattr(feishu_md, "find_forbidden_terms"):
        hits = feishu_md.find_forbidden_terms(content, terms=terms)
    else:
        hits = [term for term in terms if term in content]
    for term in hits:
        findings.append(
            DeterministicFinding(
                rule_id="L1_FORBIDDEN_TERM",
                severity="error",
                message=f"Forbidden literal translation / jargon term found: {term!r}.",
                detail=term,
            )
        )

    fence_marker = ""
    lines = content.splitlines()
    for idx, line in enumerate(lines):
        m = _FENCE_RE.fullmatch(line)
        if m:
            if not fence_marker:
                fence_marker = m[1]
            elif m[1].startswith(fence_marker) and not m[2].strip():
                fence_marker = ""
            continue
        if fence_marker:
            continue
        stripped = _BOLD_LINE_CLEANER.sub(" ", line)
        if stripped.count("**") % 2 != 0:
            findings.append(
                DeterministicFinding(
                    rule_id="L1_UNCLOSED_BOLD",
                    severity="error",
                    message=f"Unclosed Markdown bold marker '**' on line {idx + 1}.",
                    detail="",
                )
            )
    if fence_marker:
        findings.append(
            DeterministicFinding(
                rule_id="L1_UNCLOSED_CODE_FENCE",
                severity="error",
                message="Unclosed Markdown fenced code block.",
            )
        )

    if surface == "card":
        split_cells = getattr(feishu_md, "table_cells", None)
        table_fence = ""
        idx = 0
        while idx < len(lines):
            fence_match = _FENCE_RE.fullmatch(lines[idx])
            if fence_match:
                if not table_fence:
                    table_fence = fence_match[1]
                elif fence_match[1].startswith(table_fence) and not fence_match[2].strip():
                    table_fence = ""
                idx += 1
                continue
            if table_fence:
                idx += 1
                continue
            if (
                idx + 1 < len(lines)
                and "|" in lines[idx]
                and "|" in lines[idx + 1]
                and not _FENCE_RE.fullmatch(lines[idx + 1])
            ):
                sep_cells = (
                    split_cells(lines[idx + 1])
                    if split_cells
                    else [c.strip() for c in lines[idx + 1].strip("|").split("|")]
                )
                if sep_cells and all(_TABLE_SEP_RE.fullmatch(cell) for cell in sep_cells):
                    header = (
                        split_cells(lines[idx])
                        if split_cells
                        else [c.strip() for c in lines[idx].strip("|").split("|")]
                    )
                    rows: list[list[str]] = []
                    j = idx + 2
                    while j < len(lines) and "|" in lines[j] and not _FENCE_RE.fullmatch(lines[j]):
                        row = (
                            split_cells(lines[j])
                            if split_cells
                            else [c.strip() for c in lines[j].strip("|").split("|")]
                        )
                        rows.append(row)
                        j += 1
                    all_rows = [header, *rows]
                    if (
                        len(header) > 3
                        or len(rows) > 8
                        or any(
                            sum(map(len, r)) > 64 or any(len(c) > 24 or "<br" in c.lower() for c in r) for r in all_rows
                        )
                    ):
                        findings.append(
                            DeterministicFinding(
                                rule_id="L1_CARD_TABLE_OVERFLOW",
                                severity="error",
                                message="Feishu card table exceeds limits (<=3 cols, <=8 rows, <=24 chars/cell, <=64 chars/row).",
                            )
                        )
                    idx = j
                    continue
            idx += 1

    findings.extend(check_glossary_variants_json(content, glossary_path))
    return findings
