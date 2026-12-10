"""Candidate rule queue compatible with doc-quality-gate's RuleCandidateStore."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat
from typing import Any

if __package__:
    from . import state_files, workspace_starter as starter
else:
    import state_files
    import workspace_starter as starter


@dataclass(frozen=True)
class CorrectionRecord:
    """Single post-delivery correction or review feedback item for rule distillation."""

    source_doc: str
    feedback_text: str
    bad_example: str = ""
    good_example: str = ""
    scope: str = "global"
    pattern_type: str = "style"
    severity: str = "warn"
    language: str = "zh"
    keywords: tuple[str, ...] = ()
    regex_hint: str = ""
    target_bank: str = "precedent"
    source_msg: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class _CandidateEntry:
    id: str
    scope: str
    target_bank: str
    pattern_type: str
    rule_summary: str
    bad_example: str = ""
    good_example: str = ""
    keywords: list[str] = field(default_factory=list)
    regex_hint: str = ""
    severity: str = "warn"
    language: str = "zh"
    source_doc: str = ""
    source_msg: str = ""
    sources: list[dict[str, str]] = field(default_factory=list)
    occurrences: int = 1
    status: str = "candidate"
    scope_reason: str = ""
    reviewer: str = "owner"
    audit_history: list[dict[str, Any]] = field(default_factory=list)


def _normalize_scope(raw_scope: str) -> str:
    cleaned = (raw_scope or "global").strip().lower()
    if cleaned in ("single_doc", "single", "doc_only", "local"):
        return "single_doc"
    if cleaned in ("global", "*", "all", ""):
        return "global"
    if cleaned.startswith("scene:"):
        return cleaned
    return f"scene:{cleaned}"


def _make_candidate_id(summary: str, scope: str) -> str:
    digest = hashlib.sha1(f"{scope}:{summary}".encode()).hexdigest()[:10].upper()
    return f"C_{digest}"


@contextmanager
def _candidates_lock(path: Path) -> Iterator[None]:
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.parent / f".{path.name}.lock"
    fd = os.open(lock_path, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "wb") as lock_stream:
        if not stat.S_ISREG(os.fstat(lock_stream.fileno()).st_mode):
            raise ValueError(f"Expected regular lock file at {lock_path}")
        fcntl.flock(lock_stream, fcntl.LOCK_EX)
        yield


def _merge_candidate_records(
    corrections: Sequence[CorrectionRecord],
    path: Path,
    *,
    dry_run: bool,
) -> dict[str, Any]:
    if path.is_file():
        raw = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Candidate rules store must be a JSON object: {path}")
        store = dict(raw)
        existing_list = [dict(item) for item in store.get("candidates", []) if isinstance(item, dict)]
    else:
        store = starter.build_default_candidate_store()
        existing_list = []

    by_id: dict[str, dict[str, Any]] = {
        str(item["id"]): item for item in existing_list if isinstance(item.get("id"), str) and item["id"]
    }
    added = 0
    merged = 0
    for rec in corrections:
        summary = rec.feedback_text.strip()
        if not summary:
            continue
        scope = _normalize_scope(rec.scope)
        target_bank = "none" if scope == "single_doc" else rec.target_bank
        status = "rejected_single_doc" if scope == "single_doc" else "candidate"
        cid = _make_candidate_id(summary, scope)
        src_entry = {"source_doc": rec.source_doc, "source_msg": rec.source_msg or summary}
        if cid in by_id:
            existing = by_id[cid]
            sources = [dict(s) for s in existing.get("sources", []) if isinstance(s, dict)]
            if src_entry not in sources:
                sources.append(src_entry)
            existing["sources"] = sources
            existing["occurrences"] = max(int(existing.get("occurrences") or 1) + 1, len(sources))
            merged += 1
        else:
            entry = asdict(
                _CandidateEntry(
                    id=cid,
                    scope=scope,
                    target_bank=target_bank,
                    pattern_type=rec.pattern_type,
                    rule_summary=summary,
                    bad_example=rec.bad_example,
                    good_example=rec.good_example,
                    keywords=list(rec.keywords),
                    regex_hint=rec.regex_hint,
                    severity=rec.severity if rec.severity in ("error", "warn", "info") else "warn",
                    language=rec.language,
                    source_doc=rec.source_doc,
                    source_msg=rec.source_msg or summary,
                    sources=[src_entry],
                    occurrences=1,
                    status=status,
                )
            )
            by_id[cid] = entry
            existing_list.append(entry)
            added += 1

    store["version"] = str(store.get("version") or "1.0")
    store["updated_at"] = starter.utc_now_iso()
    store["candidates"] = existing_list
    if "change_log" not in store:
        store["change_log"] = []

    if not dry_run:
        path.parent.mkdir(parents=True, exist_ok=True)
        state_files.atomic_write_json(path, store)
    return {"candidates_path": str(path), "added": added, "merged": merged, "total": len(existing_list)}


def upsert_candidate_rules(
    corrections: Sequence[CorrectionRecord],
    candidates_path: Path,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """Upsert corrections into a doc-quality-gate compatible candidate_rules.json pool."""
    if not corrections:
        return {"candidates_path": str(candidates_path), "added": 0, "merged": 0, "total": 0}

    path = Path(candidates_path).resolve()
    if dry_run:
        return _merge_candidate_records(corrections, path, dry_run=True)
    with _candidates_lock(path):
        return _merge_candidate_records(corrections, path, dry_run=False)


def load_corrections_file(path: Path) -> list[CorrectionRecord]:
    """Load correction records from JSON list or JSONL file."""
    raw_text = Path(path).read_text(encoding="utf-8").strip()
    if not raw_text:
        return []
    items: list[dict[str, Any]] = []
    if raw_text.startswith("["):
        loaded = json.loads(raw_text)
        if isinstance(loaded, list):
            items = [x for x in loaded if isinstance(x, dict)]
    else:
        for line in raw_text.splitlines():
            if line.strip():
                obj = json.loads(line)
                if isinstance(obj, dict):
                    items.append(obj)
    return [
        CorrectionRecord(
            source_doc=str(item.get("source_doc") or ""),
            feedback_text=str(item.get("feedback_text") or item.get("rule_summary") or ""),
            bad_example=str(item.get("bad_example") or ""),
            good_example=str(item.get("good_example") or ""),
            scope=str(item.get("scope") or "global"),
            pattern_type=str(item.get("pattern_type") or "style"),
            severity=str(item.get("severity") or "warn"),
            language=str(item.get("language") or "zh"),
            keywords=tuple(str(k) for k in item.get("keywords", []) if str(k).strip()),
            regex_hint=str(item.get("regex_hint") or ""),
            target_bank=str(item.get("target_bank") or "precedent"),
            source_msg=str(item.get("source_msg") or ""),
        )
        for item in items
        if str(item.get("feedback_text") or item.get("rule_summary") or "").strip()
    ]
