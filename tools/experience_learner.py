#!/usr/bin/env python3
"""Distill, recall and promote Pika's reusable working experience."""

import argparse
from copy import deepcopy
from datetime import date
from difflib import SequenceMatcher
from functools import lru_cache
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import unicodedata

if __package__:
    from . import playbooks, project_state as storage, state_files
else:
    import playbooks
    import project_state as storage
    import state_files


ROOT = playbooks.ROOT
TOKEN = re.compile(r"[a-z0-9]+|[\u3400-\u9fff]+")
NUMBER = r"\d+(?:[.:-]\d+)*"
NUMBERS = re.compile(NUMBER)
CANONICAL_TOKEN = re.compile(r"[a-z][a-z0-9]*|" + NUMBER + r"|[\u3400-\u9fff]")
CONTENT_FIELDS = ("domain", "trigger", "lesson", "tags", "verified_steps", "pitfalls")
RECORD_FIELDS = {*CONTENT_FIELDS, "id", "evidence_count", "confidence", "created_at", "updated_at", "promoted_to"}
CRITICAL_TOKEN = re.compile(
    r"(?<![a-z0-9_-])(?:--[a-z0-9][a-z0-9_-]*|-[a-z]+(?![a-z0-9_-]))|"
    r"(?<![a-z0-9_-])(?:[a-z][a-z0-9_.-]*\s*[:=]\s*)?(?:true|false)(?![a-z0-9_-])",
    re.I | re.ASCII,
)
NEGATED_CLAUSE = re.compile(
    r"(?<![a-z0-9_-])(?:no-[a-z0-9_-]+|(?:not|never|without|avoid|disable|deny|cannot|don['’]t)"
    r"(?![a-z0-9_-])[^,.;!?，。；！？\n]*)|"
    r"(?:绝不|不要|禁止|避免|别|无需|不)[^,.;!?，。；！？\n]*"
)


def lessons_path(root, *, create=False):
    return storage.checked_directory(root, "memory", "learnings", create=create) / "lessons.jsonl"


def clean_fields(domain, trigger, lesson, tags, verified_steps, pitfalls):
    domain, trigger, lesson = map(storage.clean_text, (domain, trigger, lesson))
    domain = playbooks.normalize(domain)
    groups = {
        key: storage.text_list([] if values is None else values)
        for key, values in (("tags", tags), ("verified_steps", verified_steps), ("pitfalls", pitfalls))
    }
    values = [domain, trigger, lesson, *groups["tags"], *groups["verified_steps"], *groups["pitfalls"]]
    if sum(map(len, values)) > playbooks.MAX_DRAFT:
        raise ValueError("经验内容过长，请只提交可复用的步骤与注意事项")
    if storage.contains_credentials("\n".join(values)):
        raise ValueError("经验内容含疑似凭证，请去除后再提交")
    return dict(domain=domain, trigger=trigger, lesson=lesson, **groups)


def clean_evidence_id(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("验证标识应为非空文本")
    return value.strip()


def _validate_lesson(record):
    if not isinstance(record, dict) or set(record) - {"evidence_ids"} != RECORD_FIELDS:
        raise ValueError("经验记录字段不完整")
    storage.safe_id(record["id"])
    clean_fields(**{key: record[key] for key in CONTENT_FIELDS})
    if (
        type(record["evidence_count"]) is not int
        or record["evidence_count"] < 1
        or type(record["confidence"]) not in (float, int)
        or not 0 <= record["confidence"] <= 1
    ):
        raise ValueError("经验记录的验证次数或置信度无效")
    evidence = record.setdefault("evidence_ids", [])
    if (
        not isinstance(evidence, list)
        or len(evidence) > record["evidence_count"]
        or any(clean_evidence_id(value) != value for value in evidence)
        or len(set(evidence)) != len(evidence)
    ):
        raise ValueError("经验记录的验证标识无效")
    storage.valid_timestamp(record["created_at"])
    storage.valid_timestamp(record["updated_at"])
    target = record["promoted_to"]
    if target is not None and (
        not isinstance(target, str)
        or not re.fullmatch(r"memory/(?:playbooks/[a-z0-9-]+\.md|learnings/skill-drafts/[a-z0-9-]+/SKILL\.md)", target)
    ):
        raise ValueError("经验的晋升目标无效")
    return record


def _apply_update(records, event):
    # Revisions store changed fields and at most one new evidence ID. Full
    # records from the original lessons.jsonl format remain valid first entries.
    if set(event) - {"update", "set", "evidence_id"} or not isinstance(event.get("set"), dict):
        raise ValueError("经验修订字段无效")
    lesson_id = storage.safe_id(event["update"])
    allowed = {"evidence_count", "confidence", "tags", "verified_steps", "pitfalls", "promoted_to", "updated_at"}
    if lesson_id not in records or set(event["set"]) - allowed:
        raise ValueError("经验修订引用或字段无效")
    record = records[lesson_id]
    record.update(event["set"])
    if "evidence_id" in event:
        record["evidence_ids"].append(event["evidence_id"])
    _validate_lesson(record)


@lru_cache(maxsize=8)
def _lesson_cache(path):
    return {}


def _version(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _read_lessons(path):
    cache = _lesson_cache(path.absolute())
    try:
        info = path.lstat()
    except FileNotFoundError:
        return {}
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("经验库必须是普通文件")
    cached = cache.get("snapshot")
    if cached and cached[0] == _version(info):
        return cached[1]
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    records = {}
    with os.fdopen(os.open(path, flags), encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_SH)
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("经验库必须是普通文件")
        for line in stream:
            if not line.strip():
                continue
            row = json.loads(line)
            if isinstance(row, dict) and "update" in row:
                _apply_update(records, row)
                continue
            record = _validate_lesson(row)
            if record["id"] in records:
                raise ValueError("经验库包含重复 ID")
            records[record["id"]] = record
        cache["snapshot"] = (_version(info), records)
    return records


def load_lessons(path):
    return deepcopy(list(_read_lessons(path).values()))


def list_lessons(root=ROOT):
    return load_lessons(lessons_path(root))


def save_lessons(path, lessons):
    """Explicitly replace the journal with a complete materialized snapshot."""
    content = "".join(json.dumps(record, ensure_ascii=False) + "\n" for record in lessons)
    with storage.record_lock(path):
        state_files.atomic_write_bytes(path, content.encode("utf-8"))


def _append_lesson(path, records, previous, record, evidence_id=None):
    if previous is None:
        event = record
    else:
        changed = {key: value for key, value in record.items() if key != "evidence_ids" and value != previous[key]}
        event = {"update": record["id"], "set": changed}
        if evidence_id is not None:
            event["evidence_id"] = evidence_id
    info = state_files.locked_append_jsonl(path, event, return_stat=True)
    updated = {**records, record["id"]: deepcopy(record)}
    _lesson_cache(path.absolute())["snapshot"] = (_version(info), updated)


def words(text):
    return TOKEN.findall(playbooks.normalize(text))


def canonical(text):
    return " ".join(CANONICAL_TOKEN.findall(playbooks.normalize(text)))


def fingerprint(fields, *, critical=None):
    key = [fields["domain"], canonical(fields["trigger"]), canonical(fields["lesson"])]
    if critical is not None:
        key.append(critical)
    return "lesson-" + hashlib.sha256(json.dumps(key, ensure_ascii=False).encode()).hexdigest()[:16]


def terms(text):
    tokens = set()
    for word in words(text):
        if word.isascii():
            tokens.add(word)
        else:
            tokens.update(word)
            tokens.update(word[i : i + 2] for i in range(len(word) - 1))
    return tokens


def critical_tokens(text):
    normalized = unicodedata.normalize("NFKC", text)
    literals = [
        re.sub(r"\s*([:=])\s*", r"\1", token if token.startswith("-") else token.casefold())
        for token in CRITICAL_TOKEN.findall(normalized)
    ]
    negations = [playbooks.normalize(clause) for clause in NEGATED_CLAUSE.findall(normalized.casefold())]
    return tuple(literals + negations)


def critical_fields(fields):
    return (
        critical_tokens(fields["trigger"]),
        critical_tokens(fields["lesson"]),
        *(
            sorted({tokens for value in fields[key] if (tokens := critical_tokens(value))})
            for key in ("tags", "verified_steps", "pitfalls")
        ),
    )


def similarity(before, after):
    left, right = canonical(before), canonical(after)
    if left == right and left:
        return 1.0
    if NUMBERS.findall(playbooks.normalize(before)) != NUMBERS.findall(playbooks.normalize(after)):
        return 0.0
    left_terms, right_terms = terms(before), terms(after)
    overlap = 2 * len(left_terms & right_terms) / max(len(left_terms) + len(right_terms), 1)
    matcher = SequenceMatcher(None, left, right, autojunk=False)
    if 0.65 * matcher.quick_ratio() + 0.35 * overlap < 0.65:
        return 0.0
    return 0.65 * matcher.ratio() + 0.35 * overlap


def similar_lesson(records, fields, lesson_id, critical):
    matches = []
    for record in records:
        if record["domain"] != fields["domain"] or critical_fields(record) != critical:
            continue
        if record["id"] == lesson_id:
            return record
        lesson_score = similarity(record["lesson"], fields["lesson"])
        trigger_score = similarity(record["trigger"], fields["trigger"])
        if lesson_score >= 0.82 and trigger_score >= 0.65:
            matches.append((lesson_score + trigger_score, record))
    return max(matches, key=lambda hit: hit[0])[1] if matches else None


def merged_values(existing, added):
    merged = {}
    for value in [*existing, *added]:
        key = (canonical(value) or playbooks.normalize(value), critical_tokens(value))
        merged.setdefault(key, value)
    return list(merged.values())


def confidence_for(evidence_count):
    return round(1 - 0.4 * 0.7 ** (evidence_count - 1), 3)


def distill(domain, trigger, lesson, *, tags=None, verified_steps=None, pitfalls=None, evidence_id=None, root=ROOT):
    """Record one observation and draft a skill when independent observations reach two."""
    if evidence_id is not None:
        evidence_id = clean_evidence_id(evidence_id)
    fields = clean_fields(domain, trigger, lesson, tags, verified_steps, pitfalls)
    lesson_id = fingerprint(fields)
    critical = critical_fields(fields)
    path = lessons_path(root, create=True)
    with storage.record_lock(path):
        state_files.repair_jsonl_tail(path)
        records = _read_lessons(path)
        if evidence_id is not None:
            for record in records.values():
                if evidence_id in record["evidence_ids"]:
                    return deepcopy(record)
        now = storage.timestamp()
        previous = similar_lesson(records.values(), fields, lesson_id, critical)
        if previous is None:
            if lesson_id in records:
                lesson_id = fingerprint(fields, critical=critical)
            record = dict(
                id=lesson_id,
                **fields,
                evidence_count=1,
                confidence=confidence_for(1),
                created_at=now,
                updated_at=now,
                promoted_to=None,
                evidence_ids=[],
            )
        else:
            record = deepcopy(previous)
            for key in ("tags", "verified_steps", "pitfalls"):
                record[key] = merged_values(record[key], fields[key])
            record["evidence_count"] += 1
            record["confidence"] = max(record["confidence"], confidence_for(record["evidence_count"]))
            record["updated_at"] = now
            clean_fields(**{key: record[key] for key in fields})
        if evidence_id is not None:
            record["evidence_ids"].append(evidence_id)
        if record["evidence_count"] >= 2 and not record["promoted_to"]:
            record["promoted_to"] = write_skill_draft(record, root)
        _append_lesson(path, records, previous, record, evidence_id)
    return record


def recall(query, *, domain=None, top_k=5, root=ROOT):
    """Rank the matching terms in trigger, lesson and tags before weighting evidence."""
    explicit_words = set(words(query))
    # Shared individual Chinese characters are weak evidence in a multi-character query.
    query_terms = {term for term in terms(query) if len(term) > 1 or term in explicit_words}
    if not query_terms or top_k <= 0:
        return []
    domain = playbooks.normalize(domain) if domain is not None else None
    hits = []
    for record in list_lessons(root):
        if domain is not None and record["domain"] != domain:
            continue
        relevance = 0
        for weight, value in (
            (5, " ".join(record["tags"])),
            (3, record["trigger"]),
            (2, record["lesson"]),
            (1, " ".join([record["domain"], *record["verified_steps"], *record["pitfalls"]])),
        ):
            relevance += weight * sum(len(term) for term in query_terms & terms(value))
        if relevance:
            score = relevance * (1 + 0.15 * record["confidence"])
            score += 0.05 * min(record["evidence_count"], 10)
            hits.append((score, record))
    hits.sort(key=lambda hit: (-hit[0], -hit[1]["evidence_count"], hit[1]["id"]))
    return [record for _, record in hits[:top_k]]


def lesson_lines(record):
    fields = clean_fields(**{key: record[key] for key in CONTENT_FIELDS})
    trigger = storage.one_line(fields["trigger"])
    lesson = storage.one_line(fields["lesson"])
    lines = [f"- {trigger} — {lesson}"]
    for key, label in (("verified_steps", "核对步骤"), ("pitfalls", "注意")):
        if fields[key]:
            lines.append(f"  - {label} {'；'.join(map(storage.one_line, fields[key]))}")
    return lines


def format_prompt(records):
    if not records:
        return ""
    lines = ["## 相关历史经验", "请按本次任务的约束核对这些历史做法。"]
    for record in records:
        lines.extend(lesson_lines(record))
    return "\n".join(lines)


def lesson_marker(record):
    return f"<!-- lesson:{storage.safe_id(record['id'])} -->"


def write_skill_draft(record, root):
    directory = storage.checked_directory(
        root, "memory", "learnings", "skill-drafts", storage.safe_id(record["id"]), create=True
    )
    path = directory / "SKILL.md"
    marker = lesson_marker(record)
    try:
        existing, _ = storage.read_record(path)
    except FileNotFoundError:
        description = json.dumps(storage.one_line(record["trigger"]), ensure_ascii=False)
        content = (
            f"---\nname: {record['id']}\ndescription: {description}\n---\n\n"
            f"# 技能草稿\n\n{format_prompt([record])}\n\n{marker}\n"
        )
        state_files.atomic_write_bytes(path, content.encode("utf-8"))
    else:
        if marker not in existing:
            raise FileExistsError("技能草稿已存在")
    return f"memory/learnings/skill-drafts/{record['id']}/SKILL.md"


def append_playbook(record, target, root):
    target = storage.safe_id(target)
    path = storage.checked_directory(root, "memory", "playbooks") / f"{target}.md"
    marker = lesson_marker(record)
    # Build the whole entry before locking or modifying the destination.
    entry = lesson_lines(record)
    today = date.today().isoformat()
    entry[0] = f"- {today} · {entry[0][2:]} {marker}"
    revision = "\n".join(entry)
    with storage.record_lock(path):
        text, _ = storage.read_record(path)
        playbooks.parse(path, text)
        if marker not in text:
            front = playbooks.FRONTMATTER.match(text)
            head = re.sub(r"(?m)^updated[ \t]*:[^\n]*$", f"updated: {today}", front[0])
            body = text[front.end() :]
            section = playbooks.REVISION_SECTION.search(body)
            if section is None:
                body = f"{body.rstrip()}\n\n{playbooks.SECTION}\n"
                section = playbooks.REVISION_SECTION.search(body)
            following = playbooks.NEXT_SECTION.search(body, section.end())
            end = following.start() if following else len(body)
            leading = body[:end].rstrip()
            separator = "\n\n" if leading == body[: section.end()].rstrip() else "\n"
            updated = f"{head}{leading}{separator}{revision}\n"
            if following:
                updated += f"\n{body[end:]}"
            state_files.atomic_write_bytes(path, updated.encode("utf-8"))
    return f"memory/playbooks/{target}.md"


def promote(lesson_id, *, target_playbook=None, force=False, root=ROOT):
    """Promote a mature lesson to a named Playbook or a local skill draft."""
    lesson_id = storage.safe_id(lesson_id)
    if target_playbook is not None:
        storage.safe_id(target_playbook)
    path = lessons_path(root)
    with storage.record_lock(path):
        state_files.repair_jsonl_tail(path)
        records = _read_lessons(path)
        previous = records.get(lesson_id)
        if previous is None:
            raise FileNotFoundError("找不到经验")
        record = deepcopy(previous)
        if not force and record["evidence_count"] < 2:
            raise ValueError("经验至少需要两次验证才能晋升")
        if target_playbook is None and record["promoted_to"]:
            return record
        target = (
            write_skill_draft(record, root)
            if target_playbook is None
            else append_playbook(record, target_playbook, root)
        )
        if record["promoted_to"] != target:
            record["promoted_to"] = target
            record["updated_at"] = storage.timestamp()
            _append_lesson(path, records, previous, record)
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    learn = commands.add_parser("distill")
    learn.add_argument("--domain", required=True)
    learn.add_argument("--trigger", required=True)
    learn.add_argument("--lesson", required=True)
    learn.add_argument("--tag", "--tags", action="append", default=[])
    learn.add_argument("--verified-step", "--verified-steps", action="append", default=[])
    learn.add_argument("--pitfall", "--pitfalls", action="append", default=[])
    learn.add_argument("--evidence-id")
    find = commands.add_parser("recall")
    find.add_argument("query")
    find.add_argument("--domain")
    find.add_argument("--top-k", type=int, default=5)
    find.add_argument("--format", choices=("prompt", "json", "text"), default="text")
    commands.add_parser("list")
    publish = commands.add_parser("promote")
    publish.add_argument("id")
    publish.add_argument("--target-playbook")
    publish.add_argument("--force", action="store_true")
    args = parser.parse_args()
    try:
        if args.command == "distill":
            result = distill(
                args.domain,
                args.trigger,
                args.lesson,
                tags=args.tag,
                verified_steps=args.verified_step,
                pitfalls=args.pitfall,
                evidence_id=args.evidence_id,
                root=args.root,
            )
        elif args.command == "recall":
            result = recall(args.query, domain=args.domain, top_k=args.top_k, root=args.root)
            if args.format == "prompt":
                if result:
                    print(format_prompt(result))
                return
            if args.format == "text":
                for record in result:
                    lesson = storage.one_line(record["lesson"])
                    print(f"{record['id']}\t{record['domain']}\t{lesson}")
                return
        elif args.command == "promote":
            result = promote(args.id, target_playbook=args.target_playbook, force=args.force, root=args.root)
        else:
            result = list_lessons(args.root)
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except (OSError, ValueError) as exc:
        message = str(exc) if isinstance(exc, ValueError) else "无法读取或写入经验记录"
        parser.exit(2, f"{message}\n")


if __name__ == "__main__":
    main()
