"""Four-step async post-delivery pipeline: dual-cloud archive, ledger, hygiene, rules."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import threading
from typing import Any, Literal

if __package__:
    from . import (
        candidate_rule_queue as cand_queue,
        cloud_archive,
        delivery_ledger as ledger_mod,
        outbound_gate_checks as gate_checks,
        workspace_starter as starter,
        workspace_tracks as tracks,
    )
else:
    import candidate_rule_queue as cand_queue
    import cloud_archive
    import delivery_ledger as ledger_mod
    import outbound_gate_checks as gate_checks
    import workspace_starter as starter
    import workspace_tracks as tracks

CorrectionRecord = cand_queue.CorrectionRecord
StepResult = cloud_archive.StepResult
StepStatus = cloud_archive.StepStatus
resolve_gdrive_root = cloud_archive.resolve_gdrive_root
sync_feishu_drive = cloud_archive.sync_feishu_drive
sync_gdrive_mirror = cloud_archive.sync_gdrive_mirror

NotifyStatus = Literal["silent", "alert"]

_HYGIENE_RE = re.compile(r"#\s*(?:TODO|FIXME|XXX)\b|\bprint\s*\(")
_EXECUTOR_LOCK = threading.Lock()
_EXECUTOR: ThreadPoolExecutor | None = None
_PROTECTED_WORKSPACE_PATHS = ("deliverables", "rules", "workspace", "ledger.json", "workspace_manifest.json")


def _get_executor() -> ThreadPoolExecutor:
    global _EXECUTOR
    with _EXECUTOR_LOCK:
        if _EXECUTOR is None:
            _EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="pika-post-delivery")
        return _EXECUTOR


def _is_safe_extra_temp_path(resolved: Path, workspace_root: Path) -> bool:
    if not resolved.is_relative_to(workspace_root) or resolved == workspace_root:
        return False
    for name in _PROTECTED_WORKSPACE_PATHS:
        protected = (workspace_root / name).resolve()
        if resolved == protected or protected.is_relative_to(resolved) or resolved.is_relative_to(protected):
            return False
    return True


def _run_step(name: str, fn: Callable[[], StepResult]) -> StepResult:
    try:
        return fn()
    except (subprocess.TimeoutExpired, subprocess.SubprocessError, OSError, ValueError, RuntimeError) as exc:
        return StepResult(name, False, "failed", f"{type(exc).__name__}: {exc}", {})


@dataclass(frozen=True)
class PostDeliveryReport:
    """Complete post-delivery result with silent-vs-alert notification routing."""

    status: NotifyStatus
    delivery_id: str
    workspace_dir: str
    completed_at: str
    steps: dict[str, StepResult]
    digest_line: str
    alert_summary: str
    issues: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "delivery_id": self.delivery_id,
            "workspace_dir": self.workspace_dir,
            "completed_at": self.completed_at,
            "steps": {key: val.to_dict() for key, val in self.steps.items()},
            "digest_line": self.digest_line,
            "alert_summary": self.alert_summary,
            "issues": list(self.issues),
        }


def cleanup_and_static_check(
    workspace_root: Path,
    delivery: dict[str, Any],
    *,
    temp_paths: Sequence[Path] = (),
    dry_run: bool = False,
    strict_hygiene: bool = False,
    dqg_kwargs: dict[str, Any] | None = None,
    ruff_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> StepResult:
    """Step 3: Clean workspace tmp files, scan comment/debug hygiene, and run ruff + dqg lint."""
    cleaned: list[str] = []
    rejected: list[str] = []
    tmp_dir = workspace_root / "tmp"
    candidates = [p for p in tmp_dir.iterdir()] if tmp_dir.is_dir() else []

    for p in candidates:
        if p.resolve().is_relative_to(workspace_root):
            cleaned.append(str(p.relative_to(workspace_root)))
            if not dry_run:
                shutil.rmtree(p) if p.is_dir() and not p.is_symlink() else p.unlink(missing_ok=True)

    for extra in temp_paths:
        resolved = Path(extra).resolve()
        if not _is_safe_extra_temp_path(resolved, workspace_root):
            rejected.append(str(extra))
            continue
        cleaned.append(str(resolved.relative_to(workspace_root)))
        if not dry_run and resolved.exists():
            shutil.rmtree(resolved) if resolved.is_dir() else resolved.unlink(missing_ok=True)

    hygiene_notes: list[str] = []
    py_dir = workspace_root / "workspace"
    py_files = sorted(py_dir.rglob("*.py")) if py_dir.is_dir() else []
    for py_file in py_files:
        for lineno, line in enumerate(py_file.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            if _HYGIENE_RE.search(line):
                hygiene_notes.append(f"{py_file.relative_to(workspace_root)}:{lineno}: {line.strip()[:60]}")

    ruff_errors: list[str] = []
    if py_files:
        ruff_exe = shutil.which("ruff") if ruff_runner is None else "ruff"
        if ruff_exe:
            runner = ruff_runner or subprocess.run
            proc = runner(
                [ruff_exe, "check", "--", *(str(p) for p in py_files)],
                cwd=workspace_root,
                capture_output=True,
                text=True,
                timeout=30.0,
                check=False,
            )
            if proc.returncode != 0:
                ruff_errors.append((proc.stdout or proc.stderr or "ruff check failed").strip())

    doc_errors: list[str] = []
    glossary_path = workspace_root / "rules" / "glossary.json"
    precedents_path = workspace_root / "rules" / "precedents.json"
    for src_path, rel_path, _ in cloud_archive.staged_files(workspace_root, delivery):
        if src_path.suffix.lower() not in (".md", ".markdown", ".xml", ".txt") or not src_path.is_file():
            continue
        content = src_path.read_text(encoding="utf-8", errors="replace")
        l1 = gate_checks.run_layer1(
            content,
            glossary_path=glossary_path if glossary_path.is_file() else None,
            precedents_path=precedents_path if precedents_path.is_file() else None,
            **dict(dqg_kwargs or {}),
        )
        if not l1.ok:
            doc_errors.extend(f"{rel_path}: [{f.rule_id}] {f.message}" for f in l1.findings if f.severity == "error")

    failures = [*ruff_errors, *doc_errors]
    if strict_hygiene and hygiene_notes:
        failures.extend(f"hygiene: {item}" for item in hygiene_notes)

    data = {
        "cleaned_temp_files": cleaned,
        "rejected_temp_paths": rejected,
        "hygiene_notes": hygiene_notes,
        "ruff_errors": ruff_errors,
        "doc_errors": doc_errors,
    }
    if failures:
        return StepResult("cleanup_and_checks", False, "failed", "; ".join(failures[:3]), data)
    status: StepStatus = "dry_run" if dry_run else "ok"
    return StepResult(
        "cleanup_and_checks",
        True,
        status,
        f"Cleaned {len(cleaned)} temp item(s); static checks passed",
        data,
    )


def run_post_delivery(
    workspace_dir: Path,
    delivery_id: str,
    *,
    gdrive_root: Path | None = None,
    create_gdrive_root: bool = False,
    feishu_folder_token: str | None = None,
    feishu_profile: str | None = None,
    lark_cli_bin: str | None = None,
    require_feishu: bool = False,
    temp_paths: Sequence[Path] = (),
    corrections: Sequence[CorrectionRecord] = (),
    candidates_path: Path | None = None,
    dry_run: bool = False,
    strict_hygiene: bool = False,
    allow_unapproved: bool = False,
    command_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    ruff_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    dqg_kwargs: dict[str, Any] | None = None,
) -> PostDeliveryReport:
    """Execute the 4-step post-delivery pipeline and emit silent vs alert notification output."""
    root = Path(workspace_dir).resolve()
    manifest = tracks.load_workspace_manifest(root)
    delivery = ledger_mod.get_delivery(root, delivery_id)
    gate_decision = str(delivery.get("gate_decision") or "").strip().upper()
    if gate_decision and gate_decision != "PASS" and not allow_unapproved:
        raise ValueError(f"Refusing post-delivery archive for unapproved gate_decision={gate_decision!r}")

    feishu_res = _run_step(
        "feishu_drive",
        lambda: sync_feishu_drive(
            root,
            manifest,
            delivery,
            feishu_folder_token=feishu_folder_token,
            feishu_profile=feishu_profile,
            lark_cli_bin=lark_cli_bin,
            dry_run=dry_run,
            require_feishu=require_feishu,
            command_runner=command_runner,
        ),
    )
    gdrive_res = _run_step(
        "gdrive_mirror",
        lambda: sync_gdrive_mirror(
            root,
            manifest,
            delivery,
            gdrive_root=gdrive_root,
            create_gdrive_root=create_gdrive_root,
            dry_run=dry_run,
        ),
    )
    checks_res = _run_step(
        "cleanup_and_checks",
        lambda: cleanup_and_static_check(
            root,
            delivery,
            temp_paths=temp_paths,
            dry_run=dry_run,
            strict_hygiene=strict_hygiene,
            dqg_kwargs=dqg_kwargs,
            ruff_runner=ruff_runner,
        ),
    )

    resolved_cand_path = (
        Path(candidates_path).expanduser().resolve()
        if candidates_path is not None
        else (
            Path(env_cand).expanduser().resolve()
            if (env_cand := os.environ.get("PIKA_DQG_CANDIDATES_FILE", "").strip())
            else root / "rules" / "candidate_rules.json"
        )
    )
    if corrections:

        def _distill() -> StepResult:
            distill_data = cand_queue.upsert_candidate_rules(corrections, resolved_cand_path, dry_run=dry_run)
            return StepResult(
                name="candidate_rules",
                ok=True,
                status="dry_run" if dry_run else "ok",
                detail=f"Added {distill_data['added']}, merged {distill_data['merged']} candidate rule(s)",
                data=distill_data,
            )

        distill_res = _run_step("candidate_rules", _distill)
    else:
        distill_res = StepResult("candidate_rules", True, "skipped", "No post-delivery corrections provided", {})

    completed_at = starter.utc_now_iso()
    prelim_steps = {
        "feishu_drive": feishu_res,
        "gdrive_mirror": gdrive_res,
        "cleanup_and_checks": checks_res,
        "candidate_rules": distill_res,
    }
    if dry_run:
        ledger_res = StepResult("ledger_update", True, "dry_run", "Skipped ledger write in dry-run mode", {})
    else:

        def _update_ledger() -> StepResult:
            ledger_mod.update_delivery_post_status(
                root,
                delivery_id,
                {
                    "completed_at": completed_at,
                    "feishu_drive": feishu_res.to_dict(),
                    "gdrive_mirror": gdrive_res.to_dict(),
                    "cleanup_and_checks": checks_res.to_dict(),
                    "candidate_rules": distill_res.to_dict(),
                },
            )
            return StepResult("ledger_update", True, "ok", "Updated ledger.json with archive status", {})

        ledger_res = _run_step("ledger_update", _update_ledger)

    steps = {**prelim_steps, "ledger_update": ledger_res}
    issues = tuple(f"[{step.name}] {step.detail}" for step in steps.values() if not step.ok)
    if issues:
        return PostDeliveryReport(
            status="alert",
            delivery_id=delivery_id,
            workspace_dir=str(root),
            completed_at=completed_at,
            steps=steps,
            digest_line="",
            alert_summary=f"Post-delivery alert for {delivery_id}: " + " | ".join(issues),
            issues=issues,
        )
    return PostDeliveryReport(
        status="silent",
        delivery_id=delivery_id,
        workspace_dir=str(root),
        completed_at=completed_at,
        steps=steps,
        digest_line=f"[silent] {delivery_id}: feishu={feishu_res.status}, gdrive={gdrive_res.status}, checks={checks_res.status}",
        alert_summary="",
    )


def launch_post_delivery_background(workspace_dir: Path, delivery_id: str, **kwargs: Any) -> Future[PostDeliveryReport]:
    """Run post-delivery archiving and cleanup asynchronously on a background worker pool."""
    return _get_executor().submit(run_post_delivery, workspace_dir, delivery_id, **kwargs)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p_run = sub.add_parser("run", help="Run the 4-step post-delivery pipeline")
    p_run.add_argument("--workspace", type=Path, required=True)
    p_run.add_argument("--delivery-id", required=True)
    p_run.add_argument("--gdrive-root", type=Path, default=None)
    p_run.add_argument("--create-gdrive-root", action="store_true")
    p_run.add_argument("--feishu-folder-token", default=None)
    p_run.add_argument("--feishu-profile", default=None)
    p_run.add_argument("--require-feishu", action="store_true")
    p_run.add_argument("--corrections-file", type=Path, default=None)
    p_run.add_argument("--candidates-file", type=Path, default=None)
    p_run.add_argument("--dry-run", action="store_true")
    p_run.add_argument("--json", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    corrections = cand_queue.load_corrections_file(args.corrections_file) if args.corrections_file else ()
    report = run_post_delivery(
        args.workspace,
        args.delivery_id,
        gdrive_root=args.gdrive_root,
        create_gdrive_root=args.create_gdrive_root,
        feishu_folder_token=args.feishu_folder_token,
        feishu_profile=args.feishu_profile,
        require_feishu=args.require_feishu,
        corrections=corrections,
        candidates_path=args.candidates_file,
        dry_run=args.dry_run,
    )
    print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2 if args.json else None))
    return 0 if report.status == "silent" else 1


if __name__ == "__main__":
    sys.exit(main())
