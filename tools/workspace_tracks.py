"""Two-track workspace scaffolder (adhoc vs project) and CLI entrypoint."""

from __future__ import annotations

import argparse
from collections.abc import Mapping
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Literal

if __package__:
    from . import state_files, workspace_starter as starter
else:
    import state_files
    import workspace_starter as starter

TrackType = Literal["adhoc", "project"]

MANIFEST_FILENAME = "workspace_manifest.json"
LEDGER_FILENAME = "ledger.json"
STARTER_FILENAME = "STARTER_RULES.md"
PREFERENCES_FILENAME = "preferences.json"
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_GIT_REPO_ENV_VARS = frozenset(
    {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_COMMON_DIR",
        "GIT_PREFIX",
        "GIT_SUPER_PREFIX",
    }
)
CONTROL_NAMES = frozenset(
    {
        MANIFEST_FILENAME,
        LEDGER_FILENAME,
        "ledger.lock",
        STARTER_FILENAME,
        PREFERENCES_FILENAME,
        "tmp",
        "deliverables",
        ".git",
    }
)


@dataclass(frozen=True)
class CloudMapping:
    """Dual-cloud archive coordinates for a workspace."""

    feishu_folder_token: str = ""
    feishu_path: str = ""
    gdrive_rel_path: str = ""

    def to_dict(self) -> dict[str, str]:
        return {
            "feishu_folder_token": self.feishu_folder_token,
            "feishu_path": self.feishu_path,
            "gdrive_rel_path": self.gdrive_rel_path,
        }

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any] | None) -> CloudMapping:
        if not isinstance(data, Mapping):
            return cls()
        return cls(
            feishu_folder_token=str(data.get("feishu_folder_token") or "").strip(),
            feishu_path=str(data.get("feishu_path") or "").strip(),
            gdrive_rel_path=str(data.get("gdrive_rel_path") or "").strip(),
        )


@dataclass(frozen=True)
class WorkspaceManifest:
    """Metadata describing a two-track Pika workspace."""

    version: str
    track: TrackType
    name: str
    slug: str
    root_dir: str
    created_at: str
    starter_version: str
    cloud_mapping: CloudMapping
    git_initialized: bool = False
    promoted_from: str = ""
    promoted_to: str = ""
    promoted_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["cloud_mapping"] = self.cloud_mapping.to_dict()
        return payload

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WorkspaceManifest:
        track_raw = str(data.get("track") or "").strip()
        if track_raw not in ("adhoc", "project"):
            raise ValueError(f"Invalid workspace track: {track_raw!r}")
        track: TrackType = "adhoc" if track_raw == "adhoc" else "project"
        return cls(
            version=str(data.get("version") or "1.0"),
            track=track,
            name=str(data.get("name") or ""),
            slug=str(data.get("slug") or ""),
            root_dir=str(data.get("root_dir") or ""),
            created_at=str(data.get("created_at") or ""),
            starter_version=str(data.get("starter_version") or starter.STARTER_VERSION),
            cloud_mapping=CloudMapping.from_mapping(data.get("cloud_mapping")),
            git_initialized=bool(data.get("git_initialized")),
            promoted_from=str(data.get("promoted_from") or ""),
            promoted_to=str(data.get("promoted_to") or ""),
            promoted_at=str(data.get("promoted_at") or ""),
        )


def slugify(name: str) -> str:
    """Turn a workspace or deliverable title into a filesystem-safe slug."""
    cleaned = re.sub(r"[^\w\u4e00-\u9fff-]+", "-", name.strip(), flags=re.UNICODE)
    cleaned = re.sub(r"-{2,}", "-", cleaned).strip("-_")
    if not cleaned or cleaned in (".", ".."):
        return "workspace"
    return cleaned[:64]


def initial_ledger(*, track: TrackType, name: str, slug: str, cloud_mapping: CloudMapping) -> dict[str, Any]:
    return {
        "version": "1.0",
        "track": track,
        "workspace_name": name,
        "slug": slug,
        "created_at": starter.utc_now_iso(),
        "updated_at": starter.utc_now_iso(),
        "cloud_mapping": cloud_mapping.to_dict(),
        "deliveries": [],
        "promotions": [],
    }


def read_json_dict(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return raw


def load_workspace_manifest(workspace_dir: Path) -> WorkspaceManifest:
    """Load and validate workspace_manifest.json from a workspace root."""
    manifest_path = Path(workspace_dir) / MANIFEST_FILENAME
    data = read_json_dict(manifest_path)
    if data is None:
        raise FileNotFoundError(f"Workspace manifest not found: {manifest_path}")
    return WorkspaceManifest.from_dict(data)


def init_adhoc_workspace(
    root_dir: Path,
    *,
    name: str = "adhoc-tasks",
    date_str: str | None = None,
    cloud_mapping: CloudMapping | None = None,
) -> WorkspaceManifest:
    """Initialize a lightweight adhoc workspace with global starter rules and dated deliverables."""
    root = Path(root_dir).resolve()
    target_date = date_str or starter.utc_today_str()
    if not _DATE_RE.fullmatch(target_date):
        raise ValueError(f"date_str must be YYYY-MM-DD, got {target_date!r}")
    if (root / MANIFEST_FILENAME).exists():
        existing = load_workspace_manifest(root)
        if existing.track != "adhoc":
            raise FileExistsError(f"Workspace is already initialized as {existing.track!r}: {root}")
        (root / "deliverables" / target_date).mkdir(parents=True, exist_ok=True)
        (root / "tmp").mkdir(parents=True, exist_ok=True)
        return existing

    slug = slugify(name)
    mapping = cloud_mapping or CloudMapping(
        feishu_path=f"Adhoc/{target_date}/{slug}",
        gdrive_rel_path=f"PikaArchive/adhoc/{slug}",
    )

    root.mkdir(parents=True, exist_ok=True)
    (root / "deliverables" / target_date).mkdir(parents=True, exist_ok=True)
    (root / "tmp").mkdir(parents=True, exist_ok=True)
    (root / STARTER_FILENAME).write_text(
        starter.render_starter_template(track="adhoc", workspace_name=name),
        encoding="utf-8",
    )

    manifest = WorkspaceManifest(
        version="1.0",
        track="adhoc",
        name=name,
        slug=slug,
        root_dir=str(root),
        created_at=starter.utc_now_iso(),
        starter_version=starter.STARTER_VERSION,
        cloud_mapping=mapping,
        git_initialized=False,
    )
    state_files.atomic_write_json(root / MANIFEST_FILENAME, manifest.to_dict())
    ledger_path = root / LEDGER_FILENAME
    if not ledger_path.exists():
        state_files.atomic_write_json(
            ledger_path,
            initial_ledger(track="adhoc", name=name, slug=slug, cloud_mapping=mapping),
        )
    return manifest


def _clean_git_env() -> dict[str, str]:
    return {key: val for key, val in os.environ.items() if key not in _GIT_REPO_ENV_VARS}


def _init_git_repo(root: Path, *, initial_commit: bool) -> bool:
    git_env = _clean_git_env()
    if not (root / ".git").exists():
        proc = subprocess.run(
            ["git", "init", "-q"],
            cwd=root,
            env=git_env,
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"git init failed: {proc.stderr.strip()}")
    if initial_commit:
        add_proc = subprocess.run(
            ["git", "add", "."],
            cwd=root,
            env=git_env,
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        if add_proc.returncode != 0:
            raise RuntimeError(f"git add failed: {add_proc.stderr.strip()}")
        commit_proc = subprocess.run(
            [
                "git",
                "-c",
                "user.name=Pika",
                "-c",
                "user.email=pika@example.invalid",
                "-c",
                "commit.gpgsign=false",
                "commit",
                "-qm",
                "chore: initialize project workspace",
            ],
            cwd=root,
            env=git_env,
            capture_output=True,
            text=True,
            timeout=15.0,
        )
        if commit_proc.returncode != 0:
            raise RuntimeError(f"git commit failed: {commit_proc.stderr.strip()}")
    return True


def init_project_workspace(
    root_dir: Path,
    *,
    name: str,
    slug: str | None = None,
    cloud_mapping: CloudMapping | None = None,
    preferences: Mapping[str, Any] | None = None,
    init_git: bool = True,
    initial_commit: bool = False,
    promoted_from: str = "",
) -> WorkspaceManifest:
    """Initialize a structured long-lived project workspace with rules, glossary, dual dirs, and Git."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Project name must be non-empty")
    root = Path(root_dir).resolve()
    if (
        (root / MANIFEST_FILENAME).exists()
        or (root / LEDGER_FILENAME).exists()
        or (root / "rules" / "project_rules.json").exists()
    ):
        raise FileExistsError(f"Project workspace is already initialized: {root}")
    resolved_slug = slugify(slug or name)
    mapping = cloud_mapping or CloudMapping(
        feishu_path=f"Projects/{resolved_slug}",
        gdrive_rel_path=f"PikaArchive/project/{resolved_slug}",
    )

    for sub in ("workspace", "deliverables", "rules", "tmp"):
        (root / sub).mkdir(parents=True, exist_ok=True)
    (root / STARTER_FILENAME).write_text(
        starter.render_starter_template(track="project", workspace_name=name),
        encoding="utf-8",
    )
    (root / ".gitignore").write_text("tmp/\n*.tmp\nledger.lock\n__pycache__/\n.DS_Store\n", encoding="utf-8")

    rules_dir = root / "rules"
    state_files.atomic_write_json(
        rules_dir / "project_rules.json",
        starter.build_default_project_rules(
            name,
            slug=resolved_slug,
            preferences=preferences,
            cloud_mapping=mapping.to_dict(),
        ),
    )
    state_files.atomic_write_json(rules_dir / "glossary.json", starter.build_default_glossary(resolved_slug))
    state_files.atomic_write_json(rules_dir / "precedents.json", starter.build_default_precedents(resolved_slug))
    state_files.atomic_write_json(rules_dir / "candidate_rules.json", starter.build_default_candidate_store())

    git_ready = _init_git_repo(root, initial_commit=initial_commit) if init_git else False
    manifest = WorkspaceManifest(
        version="1.0",
        track="project",
        name=name,
        slug=resolved_slug,
        root_dir=str(root),
        created_at=starter.utc_now_iso(),
        starter_version=starter.STARTER_VERSION,
        cloud_mapping=mapping,
        git_initialized=git_ready,
        promoted_from=promoted_from,
    )
    state_files.atomic_write_json(root / MANIFEST_FILENAME, manifest.to_dict())
    state_files.atomic_write_json(
        root / LEDGER_FILENAME,
        initial_ledger(track="project", name=name, slug=resolved_slug, cloud_mapping=mapping),
    )
    return manifest


def promote_adhoc_to_project(*args: Any, **kwargs: Any) -> Any:
    """Delegate lossless promotion to workspace_promotion."""
    if __package__:
        from . import workspace_promotion
    else:
        import workspace_promotion
    return workspace_promotion.promote_adhoc_to_project(*args, **kwargs)


def inspect_workspace(workspace_dir: Path) -> dict[str, Any]:
    """Return a concise status snapshot of a two-track workspace."""
    root = Path(workspace_dir).resolve()
    manifest = load_workspace_manifest(root)
    ledger = read_json_dict(root / LEDGER_FILENAME) or {}
    raw_deliveries = ledger.get("deliveries")
    deliveries = raw_deliveries if isinstance(raw_deliveries, list) else []
    return {
        "manifest": manifest.to_dict(),
        "delivery_count": len(deliveries),
        "has_project_rules": (root / "rules" / "project_rules.json").is_file(),
        "has_glossary": (root / "rules" / "glossary.json").is_file(),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize an adhoc or project workspace")
    p_init.add_argument("--track", choices=("adhoc", "project"), required=True)
    p_init.add_argument("--path", type=Path, required=True)
    p_init.add_argument("--name", required=True)
    p_init.add_argument("--date", dest="date_str", default=None)
    p_init.add_argument("--no-git", action="store_true")
    p_init.add_argument("--feishu-folder-token", default="")
    p_init.add_argument("--gdrive-rel-path", default="")
    p_init.add_argument("--json", action="store_true")

    p_promote = sub.add_parser("promote", help="Promote an adhoc workspace into a project workspace")
    p_promote.add_argument("--source", type=Path, required=True)
    p_promote.add_argument("--target", type=Path, required=True)
    p_promote.add_argument("--name", default=None)
    p_promote.add_argument("--task-date", default=None)
    p_promote.add_argument("--no-git", action="store_true")
    p_promote.add_argument("--feishu-folder-token", default="")
    p_promote.add_argument("--gdrive-rel-path", default="")
    p_promote.add_argument("--json", action="store_true")

    p_inspect = sub.add_parser("inspect", help="Inspect workspace manifest and ledger summary")
    p_inspect.add_argument("--path", type=Path, required=True)
    p_inspect.add_argument("--json", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "init":
        mapping = (
            CloudMapping(
                feishu_folder_token=args.feishu_folder_token,
                gdrive_rel_path=args.gdrive_rel_path,
            )
            if (args.feishu_folder_token or args.gdrive_rel_path)
            else None
        )
        if args.track == "adhoc":
            manifest = init_adhoc_workspace(args.path, name=args.name, date_str=args.date_str, cloud_mapping=mapping)
        else:
            manifest = init_project_workspace(
                args.path,
                name=args.name,
                cloud_mapping=mapping,
                init_git=not args.no_git,
            )
        payload = manifest.to_dict()
    elif args.command == "promote":
        mapping = (
            CloudMapping(
                feishu_folder_token=args.feishu_folder_token,
                gdrive_rel_path=args.gdrive_rel_path,
            )
            if (args.feishu_folder_token or args.gdrive_rel_path)
            else None
        )
        payload = promote_adhoc_to_project(
            args.source,
            args.target,
            project_name=args.name,
            task_date=args.task_date,
            cloud_mapping=mapping,
            init_git=not args.no_git,
        ).to_dict()
    else:
        payload = inspect_workspace(args.path)

    print(json.dumps(payload, ensure_ascii=False, indent=2 if args.json else None))
    return 0


if __name__ == "__main__":
    sys.exit(main())
