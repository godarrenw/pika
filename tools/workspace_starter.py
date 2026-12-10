"""Unified starter template, baseline rules, and Layer 2 checklists for Pika workspaces."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

TrackType = Literal["adhoc", "project"]

STARTER_VERSION = "1.0"
TEMPLATE_PATH = Path(__file__).resolve().parents[1] / "templates" / "workspace_starter.md"

CORE_SKILLS: tuple[dict[str, str], ...] = (
    {
        "id": "doc-quality-gate",
        "purpose": "Deterministic prose, Feishu layout, forbidden terms, and terminology consistency checks.",
    },
    {
        "id": "feishu-markdown",
        "purpose": "Feishu card/doc compatibility and narrow-screen table overflow protection.",
    },
    {
        "id": "lark-brain",
        "purpose": "Offline-first local knowledge search across chats, docs, meetings, and fact cards.",
    },
    {
        "id": "outbound-gate",
        "purpose": "Three-layer outbound verification with gemini-decision-1 and escalation routing.",
    },
    {
        "id": "post-delivery",
        "purpose": "Dual-cloud archiving (Feishu Drive + Google Drive mirror), cleanup, and rule distillation.",
    },
)

STARTER_RULES: tuple[dict[str, str], ...] = (
    {
        "id": "truthfulness",
        "title": "真实性约束",
        "summary": "Only state verified files, numbers, and tool outputs actually observed in this session.",
    },
    {
        "id": "privacy_isolation",
        "title": "隐私与路径隔离",
        "summary": "Never leak personal home paths, credentials, internal IDs, or unauthorized private context.",
    },
    {
        "id": "figure_workflow",
        "title": "图表先 PNG 后 PPTX",
        "summary": "Deliver visually verified high-resolution PNG figures first; export editable PPTX only after sign-off.",
    },
    {
        "id": "feishu_formatting",
        "title": "飞书排版规范",
        "summary": "Conclusion first, short paragraphs, no unclosed Markdown fences, card tables <= 3 cols x 8 rows.",
    },
    {
        "id": "dual_directory_and_gate",
        "title": "三层验收与双目录交付",
        "summary": "Separate workspace/ from deliverables/, run 3-layer outbound gate, and record every release in ledger.json.",
    },
)

BASE_NOUL_CHECKS: tuple[dict[str, str], ...] = (
    {
        "id": "answers_request",
        "category": "clarity",
        "expect": "true",
        "instructions": (
            "Does this deliverable clearly state the conclusion or core outcome up front and directly "
            "address the user request with concrete, actionable information?"
        ),
    },
    {
        "id": "grounded_facts",
        "category": "truthfulness",
        "expect": "true",
        "instructions": (
            "Are all claims, metrics, file references, and conclusions grounded without fabricated numbers, "
            "unsupported assertions, or contradictory statements?"
        ),
    },
    {
        "id": "clean_readable_prose",
        "category": "style",
        "expect": "true",
        "instructions": (
            "Is the text concise, natural, and well-structured without awkward literal translations, "
            "repetitive filler, or broken formatting?"
        ),
    },
)

MULTIMODAL_NOUL_CHECK: dict[str, str] = {
    "id": "visual_alignment",
    "category": "multimodal",
    "expect": "true",
    "instructions": (
        "Do the attached images or documents align cleanly with the text claims, remain legible, "
        "and avoid obvious visual clipping, overlapping text, or contradictory labels?"
    ),
}

DEFAULT_PROJECT_NOUL_CHECKS: tuple[dict[str, str], ...] = (
    {
        "id": "project_terminology_consistent",
        "category": "terminology",
        "expect": "true",
        "instructions": (
            "Does the deliverable keep project terminology, acronyms, and naming conventions consistent "
            "throughout without unexplained internal codes?"
        ),
    },
    {
        "id": "project_scope_aligned",
        "category": "scope",
        "expect": "true",
        "instructions": (
            "Does the deliverable stay aligned with project boundaries, explicitly noting open assumptions "
            "or pending confirmations where relevant?"
        ),
    },
)

DEFAULT_PROJECT_SCORE_RUBRICS: tuple[dict[str, Any], ...] = (
    {
        "id": "deliverable_completeness",
        "category": "completeness",
        "instructions": "Rate how complete and self-contained this project deliverable is for handoff.",
        "criteria": [
            "Incomplete: missing primary deliverable content, key sections, or required evidence.",
            "Partial: core message present but important context, steps, or caveats are missing.",
            "Complete: covers all expected points clearly with only minor polish opportunities.",
            "Thorough: complete, well-evidenced, structured for immediate review and action.",
        ],
    },
    {
        "id": "audience_readiness",
        "category": "readiness",
        "instructions": "Rate how ready this deliverable is for the target reader without further editing.",
        "criteria": [
            "Unready: confusing structure, jargon overload, or unclear takeaway.",
            "Draft: understandable intent, but requires reorganization or rewriting before sharing.",
            "Ready: clear takeaway, appropriate tone, and clean layout for the target audience.",
            "Exemplary: crisp executive framing, immediately actionable, and zero friction for readers.",
        ],
    },
)


def utc_today_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def render_starter_template(*, track: TrackType, workspace_name: str) -> str:
    """Render the unified starter rules markdown for an adhoc or project workspace."""
    if TEMPLATE_PATH.is_file():
        raw = TEMPLATE_PATH.read_text(encoding="utf-8")
    else:
        lines = [
            "# Pika 工作区启动规范（Starter v{{STARTER_VERSION}}）",
            "",
            "- 工作区：{{WORKSPACE_NAME}}",
            "- 轨道：{{TRACK}}",
            "",
            "## 基础守则",
            "",
        ]
        lines.extend(f"{idx}. **{r['title']}**：{r['summary']}" for idx, r in enumerate(STARTER_RULES, 1))
        raw = "\n".join(lines) + "\n"
    return (
        raw.replace("{{STARTER_VERSION}}", STARTER_VERSION)
        .replace("{{WORKSPACE_NAME}}", workspace_name)
        .replace("{{TRACK}}", track)
    )


def build_default_glossary(domain: str, *, updated_at: str | None = None) -> dict[str, Any]:
    """Return an empty doc-quality-gate compatible terminology glossary."""
    return {
        "version": "1.0",
        "domain": domain,
        "updated_at": updated_at or utc_today_str(),
        "entries": [],
        "change_log": [],
    }


def build_default_precedents(source: str, *, updated_at: str | None = None) -> dict[str, Any]:
    """Return an empty doc-quality-gate compatible annotation precedent bank."""
    return {
        "version": "1.0",
        "source": source,
        "updated_at": updated_at or utc_today_str(),
        "precedents": [],
        "change_log": [],
    }


def build_default_candidate_store(*, updated_at: str | None = None) -> dict[str, Any]:
    """Return an empty doc-quality-gate compatible rule candidate pool."""
    return {
        "version": "1.0",
        "updated_at": updated_at or utc_now_iso(),
        "candidates": [],
        "change_log": [],
    }


def build_default_project_rules(
    project_name: str,
    *,
    slug: str,
    preferences: Mapping[str, Any] | None = None,
    cloud_mapping: Mapping[str, str] | None = None,
    created_at: str | None = None,
) -> dict[str, Any]:
    """Build initial project_rules.json inheriting starter rules and Layer 2 checklists."""
    return {
        "version": "1.0",
        "starter_version": STARTER_VERSION,
        "project_name": project_name,
        "slug": slug,
        "created_at": created_at or utc_now_iso(),
        "scene": "feishu-doc",
        "starter_rules": [dict(rule) for rule in STARTER_RULES],
        "core_skills": [dict(skill) for skill in CORE_SKILLS],
        "extra_forbidden_terms": [],
        "high_risk_keywords": [],
        "noul_checks": [dict(item) for item in DEFAULT_PROJECT_NOUL_CHECKS],
        "score_rubrics": [
            {
                "id": item["id"],
                "category": item["category"],
                "instructions": item["instructions"],
                "criteria": list(item["criteria"]),
            }
            for item in DEFAULT_PROJECT_SCORE_RUBRICS
        ],
        "thresholds": {
            "noul_pass_min": 0.80,
            "noul_reject_max": 0.25,
            "score_pass_min": 0.75,
            "score_reject_max": 0.40,
            "score_min_confidence": 0.60,
            "max_rework_attempts": 2,
        },
        "preferences": dict(preferences or {}),
        "cloud_mapping": dict(cloud_mapping or {}),
    }
