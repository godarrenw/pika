"""Dual-cloud archive helpers: Feishu Drive upload (bot identity) and Google Drive mirror."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import asdict, dataclass
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
from typing import Any, Literal

if __package__:
    from . import workspace_tracks as tracks
else:
    import workspace_tracks as tracks

StepStatus = Literal["ok", "dry_run", "skipped", "failed"]


@dataclass(frozen=True)
class StepResult:
    """Result for a single step in the post-delivery pipeline."""

    name: str
    ok: bool
    status: StepStatus
    detail: str
    data: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def resolve_gdrive_root(override: Path | None = None) -> Path:
    """Resolve Google Drive local mirror root from override, env var, or generic home path."""
    if override is not None:
        return Path(override).expanduser().resolve()
    env_val = os.environ.get("PIKA_GDRIVE_ROOT", "").strip()
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (Path.home() / "GoogleDrive").resolve()


def staged_files(workspace_root: Path, delivery: dict[str, Any]) -> list[tuple[Path, str, str]]:
    """Return (absolute_path, relative_path, expected_sha256) tuples for staged files."""
    staged_dir = workspace_root / str(delivery["staged_dir"])
    files: list[tuple[Path, str, str]] = []
    for item in delivery.get("files", []):
        if isinstance(item, dict) and item.get("rel_path"):
            rel = str(item["rel_path"])
            sha = str(item.get("sha256") or "")
            files.append((staged_dir / rel, rel, sha))
    return files


def sync_feishu_drive(
    workspace_root: Path,
    manifest: tracks.WorkspaceManifest,
    delivery: dict[str, Any],
    *,
    feishu_folder_token: str | None = None,
    feishu_profile: str | None = None,
    lark_cli_bin: str | None = None,
    dry_run: bool = False,
    require_feishu: bool = False,
    command_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> StepResult:
    """Upload staged deliverables to Feishu Drive via lark-cli bot identity."""
    folder_token = (
        (feishu_folder_token or "").strip()
        or manifest.cloud_mapping.feishu_folder_token
        or os.environ.get("PIKA_FEISHU_ARCHIVE_FOLDER_TOKEN", "").strip()
    )
    if not folder_token:
        if require_feishu:
            return StepResult("feishu_drive", False, "failed", "Missing Feishu archive folder token", {})
        return StepResult("feishu_drive", True, "skipped", "No feishu_folder_token configured", {})

    staged = staged_files(workspace_root, delivery)
    if not staged:
        return StepResult("feishu_drive", True, "skipped", "No staged files to upload", {})

    profile = (feishu_profile or os.environ.get("PIKA_FEISHU_PROFILE") or "pika").strip() or "pika"
    candidate = (lark_cli_bin or os.environ.get("PIKA_LARK_CLI_BIN") or "lark-cli").strip()
    exe = candidate if command_runner is not None else shutil.which(candidate)
    if not exe:
        return StepResult("feishu_drive", False, "failed", f"lark-cli binary not found: {candidate}", {})

    runner = command_runner or subprocess.run
    uploaded: list[dict[str, str]] = []
    for src_path, rel_path, expected_sha in staged:
        if not src_path.is_file():
            return StepResult("feishu_drive", False, "failed", f"Missing staged file: {src_path}", {})
        if expected_sha and _sha256_file(src_path) != expected_sha:
            return StepResult("feishu_drive", False, "failed", f"Staged file modified since ledger: {rel_path}", {})
        cmd = [
            exe,
            "drive",
            "+upload",
            "--profile",
            profile,
            "--as",
            "bot",
            "--folder-token",
            folder_token,
            "--file",
            src_path.name,
            "--name",
            f"{delivery['delivery_id']}_{Path(rel_path).name}",
            "--json",
        ]
        if dry_run:
            cmd.append("--dry-run")
        proc = runner(cmd, capture_output=True, text=True, timeout=60.0, check=False, cwd=str(src_path.parent))
        if proc.returncode != 0:
            err = (proc.stderr or proc.stdout or f"exit {proc.returncode}").strip()
            return StepResult("feishu_drive", False, "failed", f"lark-cli drive +upload failed: {err}", {})
        token = ""
        url = ""
        if proc.stdout.strip():
            try:
                parsed = json.loads(proc.stdout)
                if isinstance(parsed, dict):
                    token = str(parsed.get("file_token") or parsed.get("token") or "")
                    url = str(parsed.get("url") or "")
            except ValueError:
                token = ""
        uploaded.append({"file": rel_path, "file_token": token, "url": url})

    return StepResult(
        name="feishu_drive",
        ok=True,
        status="dry_run" if dry_run else "ok",
        detail=f"{'Planned' if dry_run else 'Uploaded'} {len(uploaded)} file(s) to Feishu Drive",
        data={"folder_token": folder_token, "profile": profile, "files": uploaded},
    )


def sync_gdrive_mirror(
    workspace_root: Path,
    manifest: tracks.WorkspaceManifest,
    delivery: dict[str, Any],
    *,
    gdrive_root: Path | None = None,
    create_gdrive_root: bool = False,
    dry_run: bool = False,
) -> StepResult:
    """Mirror staged deliverables to local Google Drive folder with SHA-256 verification."""
    root = resolve_gdrive_root(gdrive_root)
    rel_base = manifest.cloud_mapping.gdrive_rel_path or f"PikaArchive/{manifest.track}/{manifest.slug}"
    target_dir = (root / rel_base / str(delivery["delivery_id"])).resolve()
    if not target_dir.is_relative_to(root) or target_dir == root:
        return StepResult("gdrive_mirror", False, "failed", f"Unsafe Google Drive archive path: {rel_base}", {})
    staged = staged_files(workspace_root, delivery)

    if dry_run:
        planned = [str(target_dir / rel) for _, rel, _ in staged]
        return StepResult(
            "gdrive_mirror", True, "dry_run", f"Planned {len(planned)} mirror file(s)", {"files": planned}
        )

    if not root.is_dir():
        if create_gdrive_root:
            root.mkdir(parents=True, exist_ok=True)
        else:
            return StepResult("gdrive_mirror", False, "failed", f"Google Drive root missing: {root}", {})

    mirrored: list[dict[str, str]] = []
    for src_path, rel_path, expected_sha in staged:
        if not src_path.is_file():
            return StepResult("gdrive_mirror", False, "failed", f"Missing staged file: {src_path}", {})
        src_sha = _sha256_file(src_path)
        if expected_sha and src_sha != expected_sha:
            return StepResult("gdrive_mirror", False, "failed", f"Staged file modified since ledger: {rel_path}", {})
        dst_path = (target_dir / rel_path).resolve()
        if not dst_path.is_relative_to(target_dir):
            return StepResult("gdrive_mirror", False, "failed", f"Unsafe deliverable relative path: {rel_path}", {})
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src_path, dst_path)
        dst_sha = _sha256_file(dst_path)
        if src_sha != dst_sha:
            return StepResult("gdrive_mirror", False, "failed", f"Checksum mismatch mirroring {rel_path}", {})
        mirrored.append({"file": rel_path, "dest": str(dst_path), "sha256": dst_sha})

    return StepResult(
        name="gdrive_mirror",
        ok=True,
        status="ok",
        detail=f"Mirrored {len(mirrored)} file(s) to {target_dir}",
        data={"target_dir": str(target_dir), "files": mirrored},
    )
