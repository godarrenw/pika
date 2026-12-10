"""Deterministic Layer 1 checks and Layer 3 high-risk signals for outbound deliverables."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from typing import Any

if __package__:
    from . import feishu_lint_fallback as fallback
else:
    import feishu_lint_fallback as fallback

DeterministicFinding = fallback.DeterministicFinding
FindingSeverity = fallback.FindingSeverity

_HOME_PATH_RE = re.compile(r"/" + "Users/" + r"[A-Za-z0-9_.-]+(?:/[^\s`\"'<>)]*)?")
_PRIVATE_STATE_RE = re.compile(r"(?:\.pika-feishu|" + r"local\.[^/\s]+\.plist)")
_FEISHU_ID_RE = re.compile(r"\b(?:ou|oc|on)" + r"_[0-9a-fA-F]{16,}\b")
_FEISHU_APP_RE = re.compile(r"\bcli" + r"_[0-9a-fA-F]{16,}\b")
_SECRET_TOKEN_RE = re.compile(
    r"(?:-----\s*BEGIN[^\r\n]*PRIVATE\s+KEY"
    r"|\bsk"
    + r"-[A-Za-z0-9_-]{16,}"
    + r"|\bgh"
    + r"[op]_[A-Za-z0-9_-]{16,}"
    + r"|\bxox"
    + r"[bpa]-[A-Za-z0-9-]{16,}"
    + r"|\bya29"
    + r"\.[A-Za-z0-9._-]{12,}"
    + r"|\bAIza"
    + r"[0-9A-Za-z_-]{20,})"
)

_HIGH_RISK_PATTERNS: tuple[tuple[str, re.Pattern[str], str], ...] = (
    (
        "budget_figure",
        re.compile(r"(?:经费|预算|报价|付款|合同金额|报销|资助额度|budget|invoice|payment)", re.I),
        "Contains budget, funding, or financial commitment wording requiring budget confirmation.",
    ),
    (
        "external_send",
        re.compile(r"(?:对外发送|正式发信|群发通知|发给客户|致全体|external\s+email|broadcast\s+to)", re.I),
        "Indicates external or broad-audience transmission requiring sign-off.",
    ),
    (
        "prod_change",
        re.compile(r"(?:重启\s*LaunchAgent|现网变更|生产环境|force[\s-]push|drop\s+table|production\s+deploy)", re.I),
        "Mentions live service restart, production change, or destructive deployment.",
    ),
)

_ACTION_TAG_DESCRIPTIONS: dict[str, str] = {
    "external_send": "Explicit action tag: external communication to outside recipients or broad group.",
    "budget_figure": "Explicit action tag: funding, budget, or contract numbers.",
    "prod_change": "Explicit action tag: live production or LaunchAgent change.",
    "permission_change": "Explicit action tag: file, group, or repository permission change.",
}


@dataclass(frozen=True)
class Layer1Report:
    """Summary of all millisecond-level Layer 1 deterministic checks."""

    ok: bool
    dqg_backend: str
    findings: tuple[DeterministicFinding, ...]
    checked_files: int
    elapsed_ms: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "dqg_backend": self.dqg_backend,
            "findings": [item.to_dict() for item in self.findings],
            "checked_files": self.checked_files,
            "elapsed_ms": self.elapsed_ms,
        }


@dataclass(frozen=True)
class RiskSignal:
    """High-risk outbound signal triggering Layer 3 human/heavy-model review."""

    category: str
    trigger: str
    description: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _redact(value: str) -> str:
    return "***" if len(value) <= 6 else f"{value[:4]}***"


def _sanitize_detail(text: str) -> str:
    if not text:
        return ""
    cleaned = text
    for regex in (_HOME_PATH_RE, _PRIVATE_STATE_RE, _FEISHU_ID_RE, _FEISHU_APP_RE, _SECRET_TOKEN_RE):
        cleaned = regex.sub(lambda m: _redact(m.group(0)), cleaned)
    return cleaned


def check_files_exist(paths: Sequence[Path]) -> list[DeterministicFinding]:
    """Verify every referenced deliverable or attachment exists as a non-empty regular file."""
    findings: list[DeterministicFinding] = []
    for raw_path in paths:
        path = Path(raw_path).expanduser()
        if not path.exists():
            findings.append(
                DeterministicFinding(
                    rule_id="L1_MISSING_FILE",
                    severity="error",
                    message=f"Referenced file does not exist: {path.name}",
                    detail=str(path),
                )
            )
            continue
        if not path.is_file():
            findings.append(
                DeterministicFinding(
                    rule_id="L1_NOT_A_FILE",
                    severity="error",
                    message=f"Referenced path is not a regular file: {path.name}",
                    detail=str(path),
                )
            )
            continue
        if path.stat().st_size <= 0:
            findings.append(
                DeterministicFinding(
                    rule_id="L1_EMPTY_FILE",
                    severity="error",
                    message=f"Referenced file is empty (0 bytes): {path.name}",
                    detail=str(path),
                )
            )
    return findings


def scan_privacy_and_secrets(text: str, *, allow_local_paths: bool = False) -> list[DeterministicFinding]:
    """Scan outbound content for personal paths, Feishu IDs, and API credentials."""
    findings: list[DeterministicFinding] = []
    if not allow_local_paths:
        if match := _HOME_PATH_RE.search(text):
            findings.append(
                DeterministicFinding(
                    rule_id="L1_PERSONAL_PATH",
                    severity="error",
                    message="Personal home directory path leaked in outbound text.",
                    detail=_redact(match.group(0)),
                )
            )
        if match := _PRIVATE_STATE_RE.search(text):
            findings.append(
                DeterministicFinding(
                    rule_id="L1_PRIVATE_STATE_REF",
                    severity="error",
                    message="Private runtime state path leaked in outbound text.",
                    detail=_redact(match.group(0)),
                )
            )
    for regex, rule_id, message in (
        (_FEISHU_ID_RE, "L1_FEISHU_ID_LEAK", "Raw Feishu open/chat ID leaked in outbound text."),
        (_FEISHU_APP_RE, "L1_APP_ID_LEAK", "Feishu app ID leaked in outbound text."),
        (_SECRET_TOKEN_RE, "L1_SECRET_LEAK", "Potential secret or API credential leaked in outbound text."),
    ):
        if match := regex.search(text):
            findings.append(
                DeterministicFinding(
                    rule_id=rule_id,
                    severity="error",
                    message=message,
                    detail=_redact(match.group(0)),
                )
            )
    return findings


def run_dqg_or_builtin_lint(
    content: str,
    *,
    surface: str = "doc",
    scene: str = "feishu-doc",
    glossary_path: Path | None = None,
    precedents_path: Path | None = None,
    extra_forbidden_terms: Sequence[str] = (),
    dqg_bin: str | None = None,
    prefer_python_api: bool = True,
    command_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> tuple[str, list[DeterministicFinding]]:
    """Run doc-quality-gate Layer 1 checks or fall back to built-in feishu_markdown checks."""
    dqg_surface = "card" if surface == "card" else "doc"
    findings: list[DeterministicFinding] = []
    backend = ""

    if prefer_python_api:
        try:
            from doc_quality_gate.engine import run_check
            from doc_quality_gate.knowledge import (
                AnnotationPrecedentStore,
                TerminologyGlossary,
                load_default_glossary,
                load_default_precedents,
            )
            from doc_quality_gate.models import DocumentInput

            glossary = (
                TerminologyGlossary.from_file(glossary_path)
                if glossary_path and glossary_path.is_file()
                else load_default_glossary()
            )
            precedents = (
                AnnotationPrecedentStore.from_file(precedents_path)
                if precedents_path and precedents_path.is_file()
                else load_default_precedents()
            )
            report = run_check(
                DocumentInput(content=content, source_path="<outbound>"),
                scene_name=scene,
                mode="lint",
                scene_options={"surface": dqg_surface},
                fetch_context=False,
                glossary=glossary,
                precedents=precedents,
            )
            backend = "python_api"
            for issue in report.blocking_issues:
                findings.append(
                    DeterministicFinding(
                        rule_id=issue.rule_id,
                        severity="error",
                        message=issue.message,
                        detail=issue.quote,
                    )
                )
        except ImportError:
            backend = ""

    if backend == "":
        candidate = os.environ.get("PIKA_DQG_BIN", "").strip() or "dqg" if dqg_bin is None else dqg_bin
        exe: str | None = (
            (candidate or None) if command_runner is not None else (shutil.which(candidate) if candidate else None)
        )
        if exe:
            cmd = [
                exe,
                "check",
                "-",
                "--mode",
                "lint",
                "--no-context",
                "--scene",
                scene,
                "--surface",
                dqg_surface,
                "--json",
            ]
            if glossary_path and glossary_path.is_file():
                cmd.extend(["--glossary", str(glossary_path)])
            if precedents_path and precedents_path.is_file():
                cmd.extend(["--precedents", str(precedents_path)])
            runner = command_runner or subprocess.run
            try:
                proc = runner(cmd, input=content, capture_output=True, text=True, timeout=10.0, check=False)
            except (FileNotFoundError, subprocess.TimeoutExpired):
                proc = None
            if proc is not None and proc.stdout.strip():
                try:
                    parsed = json.loads(proc.stdout)
                except ValueError:
                    parsed = None
                if isinstance(parsed, dict) and isinstance(parsed.get("blocking_issues"), list):
                    backend = "cli"
                    for item in parsed["blocking_issues"]:
                        if isinstance(item, Mapping):
                            findings.append(
                                DeterministicFinding(
                                    rule_id=str(item.get("rule_id") or "DQG_BLOCK"),
                                    severity="error",
                                    message=str(item.get("message") or "doc-quality-gate blocking issue"),
                                    detail=str(item.get("quote") or ""),
                                )
                            )

    if backend == "":
        backend = "builtin_feishu_markdown"
        findings.extend(
            fallback.run_builtin_feishu_checks(
                content,
                surface=surface,
                glossary_path=glossary_path,
                extra_forbidden_terms=extra_forbidden_terms,
            )
        )
    else:
        findings.extend(fallback.find_extra_forbidden_terms(content, extra_forbidden_terms))
    return backend, findings


def run_layer1(
    artifact_content: str,
    *,
    file_paths: Sequence[Path] = (),
    media_paths: Sequence[Path] = (),
    surface: str = "doc",
    scene: str = "feishu-doc",
    glossary_path: Path | None = None,
    precedents_path: Path | None = None,
    extra_forbidden_terms: Sequence[str] = (),
    allow_local_paths: bool = False,
    **dqg_kwargs: Any,
) -> Layer1Report:
    """Execute all deterministic Layer 1 checks and return an immutable report."""
    started = time.perf_counter()
    all_files = tuple(dict.fromkeys([*(Path(p) for p in file_paths), *(Path(p) for p in media_paths)]))
    findings: list[DeterministicFinding] = []
    findings.extend(check_files_exist(all_files))
    findings.extend(scan_privacy_and_secrets(artifact_content, allow_local_paths=allow_local_paths))
    backend, lint_findings = run_dqg_or_builtin_lint(
        artifact_content,
        surface=surface,
        scene=scene,
        glossary_path=glossary_path,
        precedents_path=precedents_path,
        extra_forbidden_terms=extra_forbidden_terms,
        **dqg_kwargs,
    )
    findings.extend(
        DeterministicFinding(
            rule_id=item.rule_id,
            severity=item.severity,
            message=item.message,
            detail=_sanitize_detail(item.detail),
        )
        for item in lint_findings
    )
    elapsed_ms = round((time.perf_counter() - started) * 1000.0, 2)
    ok = not any(item.severity == "error" for item in findings)
    return Layer1Report(
        ok=ok,
        dqg_backend=backend,
        findings=tuple(findings),
        checked_files=len(all_files),
        elapsed_ms=elapsed_ms,
    )


def detect_high_risk_signals(
    content: str,
    *,
    action_tags: Sequence[str] = (),
    extra_keywords: Sequence[str] = (),
) -> tuple[RiskSignal, ...]:
    """Identify explicit action tags or sensitive content needing Layer 3 escalation."""
    signals: list[RiskSignal] = []
    seen: set[tuple[str, str]] = set()

    for raw_tag in action_tags:
        tag = raw_tag.strip().lower()
        if not tag:
            continue
        desc = _ACTION_TAG_DESCRIPTIONS.get(tag, f"Explicit high-risk action tag: {tag}")
        key = (tag, tag)
        if key not in seen:
            seen.add(key)
            signals.append(RiskSignal(category=tag, trigger=tag, description=desc))

    for category, pattern, desc in _HIGH_RISK_PATTERNS:
        if match := pattern.search(content):
            trig = match.group(0)
            key = (category, trig.lower())
            if key not in seen:
                seen.add(key)
                signals.append(RiskSignal(category=category, trigger=trig, description=desc))

    for kw in extra_keywords:
        cleaned = kw.strip()
        if cleaned and cleaned in content:
            key = ("project_high_risk", cleaned.lower())
            if key not in seen:
                seen.add(key)
                signals.append(
                    RiskSignal(
                        category="project_high_risk",
                        trigger=cleaned,
                        description=f"Matched project high-risk keyword: {cleaned}",
                    )
                )
    return tuple(signals)
