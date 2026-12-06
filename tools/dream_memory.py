"""Consolidate local, day-scoped evidence into reviewable Markdown."""

import fcntl
import hashlib
import json
import os
import re
import stat
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime
from functools import lru_cache
from pathlib import Path
from zoneinfo import ZoneInfo

if __package__:
    from . import state_files
else:
    import state_files


TZ = ZoneInfo("Asia/Shanghai")
BEGIN = "<!-- pika-dream begin -->"
END = "<!-- pika-dream end -->"


def _line(value):
    return " ".join(str(value).split()).replace("<", "&lt;").replace(">", "&gt;")


def _version(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _read_jsonl(path):
    with path.open(encoding="utf8") as stream:
        for line in stream:
            if line.strip():
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if isinstance(record, dict):
                    yield record


def _window_records(records, target, since, until):
    for record in records:
        stamp = next(
            (record[key] for key in ("updated_at", "timestamp", "created_at", "date") if record.get(key) is not None),
            None,
        )
        if since is not None:
            if stamp is None:
                continue
            if not isinstance(stamp, (int, float)):
                parsed = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
                stamp = (parsed if parsed.tzinfo else parsed.replace(tzinfo=TZ)).timestamp()
            if stamp < since or (until is not None and stamp >= until):
                continue
        elif stamp is not None and _date(stamp) != target:
            continue
        yield record


@lru_cache(maxsize=64)
def _file_window(path, version, target, since, until):
    # Stream the history once. Only evidence in this window stays in memory.
    return tuple(_window_records(_read_jsonl(path), target, since, until))


def _records(source, target, since, until):
    if isinstance(source, (str, Path)):
        path = Path(source).resolve()
        return _file_window(path, _version(path), target, since, until)
    return _window_records([source] if isinstance(source, dict) else source, target, since, until)


def _date(value):
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, TZ).date()
    stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return (stamp.replace(tzinfo=TZ) if stamp.tzinfo is None else stamp.astimezone(TZ)).date()


def _filename(topic):
    safe = re.sub(r"[^\w.-]+", "-", topic).strip(".-")[:48] or "topic"
    if safe != topic or safe.casefold() == "memory" or safe != safe.casefold():
        safe += "-" + hashlib.sha256(topic.encode()).hexdigest()[:12]
    return safe + ".md"


@contextmanager
def _directory_lock(directory, write):
    if not write:
        yield
        return
    directory.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(directory / ".dream.lock", os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise ValueError("Invalid wiki lock")
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)


def _merge(page, topic, entries, day):
    if BEGIN in page or END in page:
        if page.count(BEGIN) != 1 or page.count(END) != 1:
            raise ValueError("Malformed managed wiki section")
        prefix, section = page.split(BEGIN)
        section, suffix = section.split(END)
        for line in section.splitlines():
            if line.startswith("最后更新 "):
                day = max(day, line.removeprefix("最后更新 "))
            if line.startswith("- "):
                text, provenance = line[2:].rsplit("　来源 ", 1)
                entries[text].update(json.loads(provenance))
    else:
        prefix, suffix = (page.rstrip() or "# " + topic) + "\n\n", "\n"
    lines = [
        "- " + text + "　来源 " + json.dumps(sorted(anchors), ensure_ascii=False)
        for text, anchors in sorted(entries.items())
    ]
    return prefix + BEGIN + "\n## 已核实记录\n\n最后更新 " + day + "\n\n" + "\n".join(lines) + "\n" + END + suffix


@lru_cache(maxsize=64)
def _read_text(path, version):
    return path.read_text(encoding="utf8")


@lru_cache(maxsize=64)
def _last_merge(path):
    # Store only digests so the cache stays small when a wiki page grows.
    return {}


def run_dream_consolidation(
    *, sources, wiki_dir, memory_md_path=None, llm_fn=None, dry_run=True, day=None, since=None, until=None
):
    target = _date(day) if day else datetime.now(TZ).date()
    directory = Path(wiki_dir)
    memory = Path(memory_md_path).resolve() if memory_md_path else None
    memory_lines = _read_text(memory, _version(memory)).splitlines() if memory and memory.exists() else []
    topics = defaultdict(lambda: defaultdict(set))
    stale = []
    for source, records in sources.items():
        for record in _records(records, target, since, until):
            if source == "open_loops" and record.get("status") not in ("closed", "replied", "expired"):
                continue
            topic = _line(
                record.get("topic")
                or record.get("project")
                or record.get("person")
                or record.get("chat_name")
                or ("回复风格" if source == "style_examples" else source)
            )
            text = record.get("text") or record.get("summary") or record.get("fact") or record.get("topic_summary")
            if source == "style_examples" and record.get("after_text"):
                text = "给{}的回复改为「{}」".format(record.get("recipient_role", "peer"), record["after_text"])
            elif source == "open_loops" and text:
                text = {"closed": "已结项", "replied": "已回复", "expired": "已过期"}[record["status"]] + " · " + text
            if not text:
                continue
            text = _line(text)
            identity = (
                record.get("anchor")
                or record.get("source_message_id")
                or record.get("loop_id")
                or record.get("id")
                or hashlib.sha256(json.dumps(record, sort_keys=True).encode()).hexdigest()[:16]
            )
            anchor = _line(source) + "#" + _line(identity)
            old = record.get("supersedes")
            if not old:
                revision = re.search(
                    r"(?:原定|原计划|原先)(.+?)[，,；;]\s*(?:现已|现在|现)?(?:改为|改成|取消|推迟)", text
                )
                if revision:
                    old = revision[1]
            if old or record.get("status") in ("stale", "superseded", "expired"):
                old = _line(old or text)
                stale.append(
                    dict(
                        candidate=old,
                        evidence=anchor,
                        memory_matches=[idx for idx, line in enumerate(memory_lines, 1) if old in line],
                    )
                )
                if record.get("status") in ("stale", "superseded"):
                    continue
            topics[topic][text].add(anchor)
    if llm_fn:
        suggestions = llm_fn(
            dict(memory=memory_lines, facts={topic: list(entries) for topic, entries in topics.items()})
        )
        stale.extend(
            dict(candidate=_line(value), evidence="llm_review", memory_matches=[])
            for value in suggestions
            if isinstance(value, str) and value.strip()
        )
    pages, changed = {}, []
    with _directory_lock(directory, not dry_run and bool(topics)):
        for topic, entries in sorted(topics.items()):
            path = directory / _filename(topic)
            if path.is_symlink() or path.resolve() == memory:
                raise ValueError("Protected wiki destination")
            before = _read_text(path, _version(path)) if path.exists() else ""
            pages[topic] = str(path)
            evidence = [(text, sorted(anchors)) for text, anchors in sorted(entries.items())]
            inputs = hashlib.sha256(json.dumps([target.isoformat(), topic, evidence]).encode()).digest()
            cached = _last_merge(path.resolve())
            if cached.get("result") == (inputs, hashlib.sha256(before.encode()).digest()):
                continue
            after = _merge(before, topic, entries, target.isoformat())
            if after != before:
                changed.append(str(path))
                if dry_run:
                    continue
                state_files.atomic_write_bytes(path, after.encode("utf8"))
            cached["result"] = (inputs, hashlib.sha256(after.encode()).digest())

    return dict(day=target.isoformat(), dry_run=dry_run, pages=pages, changed=changed, stale_candidates=stale)
