"""Deliverable staging into deliverables/ and atomic ledger.json accounting."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import sys
from typing import Any, Iterator

if __package__:
    from . import state_files, workspace_starter as starter, workspace_tracks as tracks
else:
    import state_files
    import workspace_starter as starter
    import workspace_tracks as tracks

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_VERSION_RE = re.compile(r"^v(\d+)$")


@dataclass(frozen=True)
class StagedFile:
    """Metadata and checksum for a file placed in deliverables/."""

    rel_path: str
    sha256: str
    size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class DeliveryRecord:
    """Structured delivery record persisted in workspace ledger.json."""

    delivery_id: str
    title: str
    slug: str
    version: str
    track: str
    summary: str
    staged_dir: str
    created_at: str
    files: tuple[StagedFile, ...]
    tags: tuple[str, ...] = ()
    gate_decision: str = ""
    gate_stopped_at: str = ""
    post_delivery: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["files"] = [item.to_dict() for item in self.files]
        return payload


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def _ledger_lock(workspace_dir: Path) -> Iterator[None]:
    lock_path = workspace_dir / "ledger.lock"
    fd = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "wb") as lock_stream:
        if not stat.S_ISREG(os.fstat(lock_stream.fileno()).st_mode):
            raise ValueError(f"Expected regular lock file at {lock_path}")
        fcntl.flock(lock_stream, fcntl.LOCK_EX)
        yield


def load_ledger(workspace_dir: Path) -> dict[str, Any]:
    """Load ledger.json from a workspace, validating basic structure."""
    root = Path(workspace_dir).resolve()
    ledger_path = root / tracks.LEDGER_FILENAME
    if not ledger_path.is_file():
        raise FileNotFoundError(f"Ledger not found: {ledger_path}")
    data = json.loads(ledger_path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {ledger_path}")
    if not isinstance(data.get("deliveries"), list):
        data["deliveries"] = []
    return data


def list_deliveries(workspace_dir: Path) -> list[dict[str, Any]]:
    """Return all recorded delivery entries from ledger.json."""
    ledger = load_ledger(workspace_dir)
    return [dict(item) for item in ledger["deliveries"] if isinstance(item, dict)]


def get_delivery(workspace_dir: Path, delivery_id: str) -> dict[str, Any]:
    """Fetch a single delivery entry by ID."""
    for entry in list_deliveries(workspace_dir):
        if entry.get("delivery_id") == delivery_id:
            return entry
    raise KeyError(f"Delivery ID not found in ledger: {delivery_id}")


def _next_version(deliveries: Sequence[Mapping[str, Any]], slug: str) -> str:
    max_num = 0
    for entry in deliveries:
        if entry.get("slug") != slug:
            continue
        ver = str(entry.get("version") or "").strip()
        if m := _VERSION_RE.fullmatch(ver):
            max_num = max(max_num, int(m.group(1)))
    return f"v{max_num + 1}"


def _unique_delivery_id(deliveries: Sequence[Mapping[str, Any]], base_id: str) -> str:
    existing = {str(entry.get("delivery_id") or "") for entry in deliveries}
    if base_id not in existing:
        return base_id
    idx = 2
    while f"{base_id}-{idx}" in existing:
        idx += 1
    return f"{base_id}-{idx}"


def stage_deliverable(
    workspace_dir: Path,
    *,
    title: str,
    summary: str,
    content: str | None = None,
    content_filename: str | None = None,
    source_files: Sequence[Path] = (),
    version: str | None = None,
    deliverable_date: str | None = None,
    gate_result: Mapping[str, Any] | None = None,
    tags: Sequence[str] = (),
) -> DeliveryRecord:
    """Stage finished deliverables under deliverables/ and record metadata in ledger.json."""
    if not title.strip():
        raise ValueError("Deliverable title must be non-empty")
    if content is None and not source_files:
        raise ValueError("Provide either content or source_files to stage a deliverable")

    root = Path(workspace_dir).resolve()
    manifest = tracks.load_workspace_manifest(root)
    slug = tracks.slugify(title)
    target_date = deliverable_date or starter.utc_today_str()
    if not _DATE_RE.fullmatch(target_date):
        raise ValueError(f"deliverable_date must be YYYY-MM-DD, got {target_date!r}")

    with _ledger_lock(root):
        ledger_path = root / tracks.LEDGER_FILENAME
        ledger = (
            load_ledger(root)
            if ledger_path.is_file()
            else tracks.initial_ledger(
                track=manifest.track,
                name=manifest.name,
                slug=manifest.slug,
                cloud_mapping=manifest.cloud_mapping,
            )
        )
        deliveries: list[dict[str, Any]] = [d for d in ledger.get("deliveries", []) if isinstance(d, dict)]
        resolved_version = (
            version.strip() if isinstance(version, str) and version.strip() else _next_version(deliveries, slug)
        )
        folder_name = f"{resolved_version}_{slug}"

        if manifest.track == "adhoc":
            rel_staged_dir = Path("deliverables") / target_date / folder_name
        else:
            rel_staged_dir = Path("deliverables") / folder_name

        dest_dir = root / rel_staged_dir
        dest_dir.mkdir(parents=True, exist_ok=True)
        staged_files: list[StagedFile] = []

        if content is not None:
            raw_name = (content_filename or f"{slug}.md").strip()
            safe_name = Path(raw_name).name
            if not safe_name or safe_name in (".", ".."):
                raise ValueError(f"Invalid content_filename: {content_filename!r}")
            out_path = dest_dir / safe_name
            state_files.atomic_write_bytes(out_path, content.encode("utf-8"), mode=0o644)
            staged_files.append(
                StagedFile(
                    rel_path=safe_name,
                    sha256=_sha256_file(out_path),
                    size_bytes=out_path.stat().st_size,
                )
            )

        seen_names: set[str] = {item.rel_path for item in staged_files}
        for src_item in source_files:
            src_path = Path(src_item).expanduser()
            if src_path.is_symlink():
                raise ValueError(f"Refusing to stage symlink deliverable: {src_path}")
            if not src_path.is_file():
                raise FileNotFoundError(f"Source deliverable file not found: {src_path}")
            dst_name = src_path.name
            if dst_name in seen_names:
                raise ValueError(f"Duplicate filename in delivery batch: {dst_name}")
            seen_names.add(dst_name)
            dst_path = dest_dir / dst_name
            if src_path.resolve() != dst_path.resolve():
                shutil.copy2(src_path, dst_path)
            staged_files.append(
                StagedFile(
                    rel_path=dst_name,
                    sha256=_sha256_file(dst_path),
                    size_bytes=dst_path.stat().st_size,
                )
            )

        base_id = f"{target_date}-{folder_name}" if manifest.track == "adhoc" else folder_name
        delivery_id = _unique_delivery_id(deliveries, base_id)
        now_iso = starter.utc_now_iso()
        record = DeliveryRecord(
            delivery_id=delivery_id,
            title=title.strip(),
            slug=slug,
            version=resolved_version,
            track=manifest.track,
            summary=summary.strip(),
            staged_dir=str(rel_staged_dir),
            created_at=now_iso,
            files=tuple(staged_files),
            tags=tuple(t.strip() for t in tags if t.strip()),
            gate_decision=str(gate_result.get("decision") or "") if gate_result else "",
            gate_stopped_at=str(gate_result.get("stopped_at") or "") if gate_result else "",
        )
        deliveries.append(record.to_dict())
        ledger["deliveries"] = deliveries
        ledger["updated_at"] = now_iso
        state_files.atomic_write_json(ledger_path, ledger)
    return record


def update_delivery_post_status(
    workspace_dir: Path,
    delivery_id: str,
    post_summary: Mapping[str, Any],
) -> dict[str, Any]:
    """Attach post-delivery archive and check status onto a delivery ledger record."""
    root = Path(workspace_dir).resolve()
    with _ledger_lock(root):
        ledger = load_ledger(root)
        deliveries = [dict(d) for d in ledger.get("deliveries", []) if isinstance(d, dict)]
        matched: dict[str, Any] | None = None
        for entry in deliveries:
            if entry.get("delivery_id") == delivery_id:
                entry["post_delivery"] = dict(post_summary)
                matched = entry
                break
        if matched is None:
            raise KeyError(f"Delivery ID not found in ledger: {delivery_id}")
        ledger["deliveries"] = deliveries
        ledger["updated_at"] = starter.utc_now_iso()
        state_files.atomic_write_json(root / tracks.LEDGER_FILENAME, ledger)
        return matched


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_stage = sub.add_parser("stage", help="Stage a deliverable into deliverables/ and record in ledger.json")
    p_stage.add_argument("--workspace", type=Path, required=True)
    p_stage.add_argument("--title", required=True)
    p_stage.add_argument("--summary", required=True)
    p_stage.add_argument("--content-file", type=Path, default=None)
    p_stage.add_argument("--file", type=Path, action="append", default=[])
    p_stage.add_argument("--version", default=None)
    p_stage.add_argument("--date", default=None)
    p_stage.add_argument("--json", action="store_true")

    p_list = sub.add_parser("list", help="List deliveries in workspace ledger.json")
    p_list.add_argument("--workspace", type=Path, required=True)
    p_list.add_argument("--json", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "stage":
        content = args.content_file.read_text(encoding="utf-8") if args.content_file is not None else None
        name = args.content_file.name if args.content_file is not None else None
        payload: Any = stage_deliverable(
            args.workspace,
            title=args.title,
            summary=args.summary,
            content=content,
            content_filename=name,
            source_files=tuple(args.file),
            version=args.version,
            deliverable_date=args.date,
        ).to_dict()
    else:
        payload = {"deliveries": list_deliveries(args.workspace)}

    print(json.dumps(payload, ensure_ascii=False, indent=2 if args.json else None))
    return 0


if __name__ == "__main__":
    sys.exit(main())
