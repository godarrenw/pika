"""Lossless promotion from an adhoc workspace into a formal project workspace."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass, replace
import hashlib
from pathlib import Path
import re
import shutil
from typing import Any

if __package__:
    from . import delivery_ledger, state_files, workspace_starter as starter, workspace_tracks as tracks
else:
    import delivery_ledger
    import state_files
    import workspace_starter as starter
    import workspace_tracks as tracks

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


@dataclass(frozen=True)
class PromotionReport:
    """Summary of an adhoc-to-project workspace promotion."""

    source_dir: str
    target_dir: str
    project_name: str
    slug: str
    deliverables_copied: tuple[str, ...]
    workspace_files_copied: tuple[str, ...]
    ledger_entries_migrated: int
    preferences_migrated: bool
    cloud_mapping: tracks.CloudMapping
    manifest: tracks.WorkspaceManifest

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["cloud_mapping"] = self.cloud_mapping.to_dict()
        payload["manifest"] = self.manifest.to_dict()
        return payload


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _copy_verified(src: Path, dst: Path) -> str:
    if src.is_symlink():
        raise ValueError(f"Refusing to copy symlink during workspace migration: {src}")
    dst.parent.mkdir(parents=True, exist_ok=True)
    src_hash = _sha256_file(src)
    shutil.copy2(src, dst)
    dst_hash = _sha256_file(dst)
    if src_hash != dst_hash:
        raise RuntimeError(f"Checksum mismatch copying {src} -> {dst}")
    return src_hash


def _merge_cloud_mapping(
    source: tracks.CloudMapping, override: tracks.CloudMapping | None, slug: str
) -> tracks.CloudMapping:
    if override is None:
        return tracks.CloudMapping(
            feishu_folder_token=source.feishu_folder_token,
            feishu_path=source.feishu_path or f"Projects/{slug}",
            gdrive_rel_path=source.gdrive_rel_path or f"PikaArchive/project/{slug}",
        )
    return tracks.CloudMapping(
        feishu_folder_token=override.feishu_folder_token or source.feishu_folder_token,
        feishu_path=override.feishu_path or source.feishu_path or f"Projects/{slug}",
        gdrive_rel_path=override.gdrive_rel_path or source.gdrive_rel_path or f"PikaArchive/project/{slug}",
    )


def _collect_promotion_sources(
    source_root: Path,
    task_date: str | None,
) -> tuple[list[tuple[Path, Path]], list[tuple[Path, Path]]]:
    deliverables_root = source_root / "deliverables"
    deliverables_src = deliverables_root / task_date if task_date else deliverables_root
    deliv_pairs: list[tuple[Path, Path]] = []
    if deliverables_src.is_dir():
        for src_file in sorted(p for p in deliverables_src.rglob("*") if p.is_file() or p.is_symlink()):
            if src_file.is_symlink():
                raise ValueError(f"Refusing to copy symlink during workspace migration: {src_file}")
            deliv_pairs.append((src_file, src_file.relative_to(deliverables_root)))

    ws_pairs: list[tuple[Path, Path]] = []
    for item in sorted(source_root.iterdir()):
        if item.name in tracks.CONTROL_NAMES:
            continue
        if item.is_symlink():
            raise ValueError(f"Refusing to copy symlink during workspace migration: {item}")
        if item.is_file():
            ws_pairs.append((item, item.relative_to(source_root)))
        elif item.is_dir():
            for src_file in sorted(p for p in item.rglob("*") if p.is_file() or p.is_symlink()):
                if src_file.is_symlink():
                    raise ValueError(f"Refusing to copy symlink during workspace migration: {src_file}")
                ws_pairs.append((src_file, src_file.relative_to(source_root)))
    return deliv_pairs, ws_pairs


def promote_adhoc_to_project(
    adhoc_dir: Path,
    project_dir: Path,
    *,
    project_name: str | None = None,
    task_date: str | None = None,
    cloud_mapping: tracks.CloudMapping | None = None,
    preferences: Mapping[str, Any] | None = None,
    init_git: bool = True,
) -> PromotionReport:
    """Losslessly migrate an adhoc task workspace into a formal project workspace."""
    source_root = Path(adhoc_dir).resolve()
    target_root = Path(project_dir).resolve()
    if source_root == target_root or target_root.is_relative_to(source_root) or source_root.is_relative_to(target_root):
        raise ValueError("Source and target directories must be disjoint")
    if task_date is not None and not _DATE_RE.fullmatch(task_date):
        raise ValueError(f"task_date must be YYYY-MM-DD, got {task_date!r}")

    source_manifest = tracks.load_workspace_manifest(source_root)
    if source_manifest.track != "adhoc":
        raise ValueError(f"Expected an adhoc workspace at {source_root}, got {source_manifest.track!r}")
    if (target_root / tracks.MANIFEST_FILENAME).exists() or (target_root / tracks.LEDGER_FILENAME).exists():
        raise ValueError(f"Target project directory is already initialized: {target_root}")
    if target_root.exists() and any(target_root.iterdir()):
        raise ValueError(f"Target project directory is non-empty: {target_root}")

    resolved_name = (project_name or source_manifest.name).strip() or source_manifest.slug
    resolved_slug = tracks.slugify(resolved_name)
    merged_mapping = _merge_cloud_mapping(source_manifest.cloud_mapping, cloud_mapping, resolved_slug)

    with delivery_ledger.ledger_lock(source_root):
        deliv_pairs, ws_pairs = _collect_promotion_sources(source_root, task_date)
        pref_data = tracks.read_json_dict(source_root / tracks.PREFERENCES_FILENAME) or {}
        merged_prefs = {**pref_data, **dict(preferences or {})}

        target_manifest = tracks.init_project_workspace(
            target_root,
            name=resolved_name,
            slug=resolved_slug,
            cloud_mapping=merged_mapping,
            preferences=merged_prefs,
            init_git=init_git,
            promoted_from=str(source_root),
        )

        copied_deliverables: list[str] = []
        for src_file, rel in deliv_pairs:
            _copy_verified(src_file, target_root / "deliverables" / rel)
            copied_deliverables.append(str(rel))

        copied_workspace: list[str] = []
        for src_file, rel in ws_pairs:
            _copy_verified(src_file, target_root / "workspace" / "imported_from_adhoc" / rel)
            copied_workspace.append(str(rel))

        source_ledger = tracks.read_json_dict(source_root / tracks.LEDGER_FILENAME) or {"deliveries": []}
        raw_deliveries = source_ledger.get("deliveries")
        deliveries = (
            [dict(entry) for entry in raw_deliveries if isinstance(entry, dict)]
            if isinstance(raw_deliveries, list)
            else []
        )
        if task_date is not None:
            deliveries = [
                entry
                for entry in deliveries
                if str(entry.get("staged_dir") or "") == f"deliverables/{task_date}"
                or str(entry.get("staged_dir") or "").startswith(f"deliverables/{task_date}/")
            ]

        now_iso = starter.utc_now_iso()
        target_ledger = tracks.read_json_dict(target_root / tracks.LEDGER_FILENAME) or tracks.initial_ledger(
            track="project",
            name=resolved_name,
            slug=resolved_slug,
            cloud_mapping=merged_mapping,
        )
        target_ledger["deliveries"] = [
            {**entry, "migrated_from_adhoc": str(source_root), "migrated_at": now_iso} for entry in deliveries
        ]
        target_ledger["promotions"] = [
            {
                "source_dir": str(source_root),
                "promoted_at": now_iso,
                "task_date": task_date or "",
                "deliverables_copied": copied_deliverables,
                "workspace_files_copied": copied_workspace,
                "cloud_mapping": merged_mapping.to_dict(),
            }
        ]
        target_ledger["updated_at"] = now_iso
        state_files.atomic_write_json(target_root / tracks.LEDGER_FILENAME, target_ledger)

        updated_source_manifest = replace(
            source_manifest,
            promoted_to=str(target_root),
            promoted_at=now_iso,
        )
        state_files.atomic_write_json(source_root / tracks.MANIFEST_FILENAME, updated_source_manifest.to_dict())
        source_ledger["promoted_to"] = str(target_root)
        source_ledger["promoted_at"] = now_iso
        source_ledger["updated_at"] = now_iso
        state_files.atomic_write_json(source_root / tracks.LEDGER_FILENAME, source_ledger)

    return PromotionReport(
        source_dir=str(source_root),
        target_dir=str(target_root),
        project_name=resolved_name,
        slug=resolved_slug,
        deliverables_copied=tuple(copied_deliverables),
        workspace_files_copied=tuple(copied_workspace),
        ledger_entries_migrated=len(deliveries),
        preferences_migrated=bool(pref_data),
        cloud_mapping=merged_mapping,
        manifest=target_manifest,
    )
