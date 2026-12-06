#!/usr/bin/env python3
"""Find Pika playbooks and capture reusable wording changes from owner edits."""

import argparse
import csv
from datetime import date
import difflib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import unicodedata


if __package__:
    from . import private_config
    from .state_files import atomic_write_bytes
else:
    import private_config
    from state_files import atomic_write_bytes


ROOT = private_config.HOME
SECTION = "## 修订沉淀"
TOPIC_ID = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
FRONTMATTER = re.compile(r"\A---\n(?P<fields>.*?)\n---(?:\n|\Z)", re.S)
REVISION_SECTION = re.compile(r"(?m)^## 修订沉淀[ \t]*$")
NEXT_SECTION = re.compile(r"(?m)^#{1,2}[ \t]+")
MAX_DRAFT = 12000
# Catch marked credentials, common credential formats, and opaque key-like strings.
CREDENTIAL = re.compile(
    r"""-----BEGIN [A-Z ]*PRIVATE KEY-----|\b(?:bearer|basic)\s+[A-Za-z0-9._+/=-]+
    |\b(?:[\w-]*(?:token|secret|passw(?:or)?d|api[_ -]?key|access[_ -]?key|cookie))
      ["']?\s*[:=：]\s*\S+
    |(?:密钥|令牌|密码|访问凭证)\s*[:=：]\s*\S+
    |\b(?:sk[-_]|gh[pousr]_|github_pat_|xox[baprs]-|AKIA|AIza|eyJ)[A-Za-z0-9._-]{8,}
    |[a-z][a-z0-9+.-]*://[^\s/@]+:[^\s/@]+@
    |(?<![\w-])[A-Za-z0-9+/=_-]{24,}(?![\w-])""",
    re.I | re.X,
)
CUES = {
    "称呼": re.compile(r"(?m)^(?:[\w\u3400-\u9fff]{1,10}(?:老师|同学|教授|主任)|各位|您好|你好)[，,:：\s]"),
    "客套": re.compile(r"感谢|麻烦|抱歉|辛苦|拜托|不胜感激"),
    "商量语气": re.compile(r"请问|方便|可以吗|是否|能否|要不|可否"),
    "行动或时间": re.compile(r"我先|下一步|请在|今天|明天|本周|截止|之前|\d{1,2}[:：]\d{2}"),
}


def directory(root):
    return Path(root) / "memory" / "playbooks"


def parse(path, text):
    match = FRONTMATTER.match(text)
    if not match:
        raise ValueError(f"{path.name} 缺少 frontmatter")
    fields = {}
    for line in match["fields"].splitlines():
        key, sep, value = line.partition(":")
        if sep and key.strip():
            fields[key.strip()] = value.strip()
    required = ("id", "title", "keywords", "audience", "updated")
    if any(not fields.get(key) for key in required) or fields["id"] != path.stem:
        raise ValueError(f"{path.name} 的 frontmatter 字段不完整或 id 与文件名不一致")
    date.fromisoformat(fields["updated"])
    raw = fields["keywords"].strip()
    raw = raw[1:-1] if raw.startswith("[") and raw.endswith("]") else raw
    fields["keywords"] = [
        word.strip().strip("\"'")
        for word in next(csv.reader([raw.replace("，", ",").replace("、", ",")], skipinitialspace=True))
        if word.strip().strip("\"'")
    ]
    fields["content"] = text[match.end() :].strip()
    return fields


def list_playbooks(root=ROOT):
    return [
        parse(path, path.read_text(encoding="utf-8"))
        for path in sorted(directory(root).glob("*.md"))
        if TOPIC_ID.fullmatch(path.stem) and not path.is_symlink()
    ]


def normalize(text):
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def contains(query, term):
    left = r"(?<![a-z0-9])" if re.match(r"[a-z0-9]", term) else ""
    right = r"(?![a-z0-9])" if re.search(r"[a-z0-9]$", term) else ""
    return bool(re.search(left + re.escape(term) + right, query))


def match_playbooks(query, root=ROOT, top_k=3):
    query = normalize(query)
    hits = []
    for book in list_playbooks(root):
        terms = {normalize(word) for word in [book["id"], book["title"], *book["keywords"]]}
        matched = [term for term in terms if term and contains(query, term)]
        if matched:
            score = sum(min(len(term), 16) for term in matched)
            hits.append((score, book))
    hits.sort(key=lambda hit: (-hit[0], hit[1]["id"]))
    return [book for _, book in hits[: max(top_k, 0)]]


def has_credentials(text):
    # Normalizing first also catches credentials pasted with full-width delimiters.
    return bool(CREDENTIAL.search(unicodedata.normalize("NFKC", text)))


def phrase(text):
    text = " ".join(text.split())
    text = text if len(text) <= 52 else text[:51] + "…"
    # Keep feedback on one Markdown line even if an edit contains markup.
    return re.sub(r"([\\`*_\[\]<>|])", r"\\\1", text)


def wording_changes(before, after):
    tokens = re.compile(r"[a-zA-Z0-9_]+|[^\s]")
    old, new = list(tokens.finditer(before)), list(tokens.finditer(after))
    matcher = difflib.SequenceMatcher(None, [word[0] for word in old], [word[0] for word in new])

    def excerpt(text, words, start, end):
        return text[words[start].start() : words[end - 1].end()] if start < end else ""

    changes = []
    for group in matcher.get_grouped_opcodes(3):
        # A small amount of context makes Chinese character changes understandable.
        _, i, _, j, _ = group[0]
        _, _, end_i, _, end_j = group[-1]
        changes.append((excerpt(before, old, i, end_i), excerpt(after, new, j, end_j)))
    edits = [
        (kind, " ".join(excerpt(before, old, i, end_i).split()), " ".join(excerpt(after, new, j, end_j).split()))
        for kind, i, end_i, j, end_j in matcher.get_opcodes()
        if kind != "equal"
    ]
    return changes, edits


def structure(text):
    lines = [line for line in text.splitlines() if line.strip()]
    headings = sum(bool(re.match(r"^\s*#{1,6}\s", line)) for line in lines)
    bullets = sum(bool(re.match(r"^\s*(?:[-*+]\s|\d+[.)、]\s*)", line)) for line in lines)
    return len(lines), headings, bullets


def summarize(before, after):
    changes, edits = wording_changes(before, after)
    lengths = [len(re.sub(r"\s+", "", text)) for text in (before, after)]
    details = [f"长度 {lengths[0]}→{lengths[1]} 字符"]
    for old, new in changes[:3]:
        if old and new:
            details.append(f"将「{phrase(old)}」改为「{phrase(new)}」")
        elif old:
            details.append(f"删去「{phrase(old)}」")
        elif new:
            details.append(f"补入「{phrase(new)}」")
    for name, pattern in CUES.items():
        old, new = len(pattern.findall(before)), len(pattern.findall(after))
        if old != new:
            details.append(f"{'增加' if new > old else '减少'}{name}用语")
    before_structure, after_structure = structure(before), structure(after)
    for name, old, new in zip(("正文行", "标题", "列表项"), before_structure, after_structure):
        if old != new:
            details.append(f"{name} {old}→{new}")
    return edits, [new - old for old, new in zip(before_structure, after_structure)], details


def write_atomic(path, text, mode):
    atomic_write_bytes(path, text.encode("utf-8"), mode=mode)


def record_edit_feedback(topic_id, draft_text, final_text, *, note="", root=ROOT):
    """Append a reusable edit summary, returning the entry or None for a duplicate."""
    if not TOPIC_ID.fullmatch(topic_id):
        raise ValueError("无效的 Playbook id")
    if any(len(value) > MAX_DRAFT for value in (draft_text, final_text, note)):
        raise ValueError("稿件或备注过长，请只提交与修改有关的片段")
    if any(has_credentials(value) for value in (draft_text, final_text, note)):
        raise ValueError("稿件或备注含疑似凭证，请去除后再提交")
    path = directory(root) / f"{topic_id}.md"
    if path.is_symlink() or not path.is_file():
        raise FileNotFoundError("找不到对应的 Playbook")
    if draft_text.strip() == final_text.strip():
        return None
    edits, structure_delta, details = summarize(draft_text, final_text)
    if not edits and not any(structure_delta):
        return None
    fingerprint = [edits, structure_delta]
    digest = hashlib.sha256(json.dumps(fingerprint, ensure_ascii=False).encode()).hexdigest()
    marker = f"<!-- edit:{digest} -->"
    today = date.today().isoformat()
    if note.strip():
        details.append(f"备注「{phrase(note)}」")
    entry = f"- {today} · " + "。".join(details) + "。"
    if has_credentials(entry):
        raise ValueError("提炼结果含疑似凭证，未记录")

    # Lock a separate inode so concurrent writers cannot bypass the lock after replace.
    flags = os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path.with_suffix(".lock"), flags, 0o600), "wb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "r", encoding="utf-8") as book:
            mode = stat.S_IMODE(os.fstat(book.fileno()).st_mode)
            text = book.read()
        parse(path, text)
        if marker in text:
            return None
        front = FRONTMATTER.match(text)
        head = re.sub(r"(?m)^updated\s*:[^\n]*$", f"updated: {today}", front[0])
        body = text[front.end() :]
        section = REVISION_SECTION.search(body)
        if not section:
            body = f"{body.rstrip()}\n\n{SECTION}\n"
            section = REVISION_SECTION.search(body)
        next_section = NEXT_SECTION.search(body, section.end())
        end = next_section.start() if next_section else len(body)
        leading = body[:end].rstrip()
        separator = "\n\n" if leading.endswith(SECTION) else "\n"
        updated = f"{head}{leading}{separator}{entry} {marker}\n"
        if next_section:
            updated += f"\n{body[end:]}"
        write_atomic(path, updated, mode)
    return entry


def argument_text(value):
    return Path(value[1:]).read_text(encoding="utf-8") if value.startswith("@") else value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list")
    match = commands.add_parser("match")
    match.add_argument("query")
    match.add_argument("--top-k", type=int, default=3)
    learn = commands.add_parser("learn")
    learn.add_argument("--topic", required=True)
    learn.add_argument("--draft", required=True, help="草稿文本或 @文件路径")
    learn.add_argument("--final", required=True, help="最终文本或 @文件路径")
    learn.add_argument("--note", default="")
    args = parser.parse_args()
    try:
        if args.command == "list":
            for book in list_playbooks(args.root):
                print(f"{book['id']}\t{book['title']}\t{book['audience']}\t{book['updated']}")
        elif args.command == "match":
            for book in match_playbooks(args.query, args.root, args.top_k):
                print(book["content"], end="\n\n")
        else:
            entry = record_edit_feedback(
                args.topic, argument_text(args.draft), argument_text(args.final), note=args.note, root=args.root
            )
            print(entry or "没有新增修订。")
    except (OSError, ValueError) as exc:
        parser.exit(2, f"{exc if isinstance(exc, ValueError) else '无法读取或写入 Playbook 文件'}\n")


if __name__ == "__main__":
    main()
