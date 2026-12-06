"""Store shared topic context in the bridge database."""

import argparse
from contextlib import closing
import json
from pathlib import Path
import re
import sqlite3
import sys
import time
from urllib.parse import unquote, unquote_plus, urlsplit

from bridge_settings import PRIVATE

DEFAULT_DB = PRIVATE / "bridge.sqlite"
KINDS = ("artifact", "workspace", "worker", "decision")
_ID = re.compile(r"[^/\s\\\x00-\x1f]+")
_WEB_LINK = re.compile(r"https?://[^\s<>()`'\"\\]+", re.I)
_LOCAL_PATH = re.compile(
    r"file:|(?<![\w./-])~[^/\s]*/|(?<![a-zA-Z0-9_./-])/"
    r"(?=[^\s<>()`'\"\\/])|(?<![a-zA-Z0-9_])[a-z]:[/\\]|\\\\|//",
    re.I,
)
_LOCAL_ROOT = re.compile(
    r"/(?:Users|Volumes|home|private|tmp|var|opt|etc|mnt|srv)(?=/|[\s?#&<>()`'\"]|$)",
    re.I,
)
_SECRET = re.compile(
    r"(?<![a-z0-9])(?:api[-_ ]?key|(?:access|refresh|tenant_access|user_access|auth)[-_ ]?token|token|"
    r"(?:client|app)[-_ ]?secret|secret(?:[-_ ]?key)?|password|passwd|authorization|cookie|"
    r"signature|sig|x-amz-credential)\s*[\"']?\s*(?:[:=]\s*|/)\S"
    r"|\bBearer\s+[a-z0-9._~+/-]+|-----BEGIN [A-Z ]*PRIVATE KEY-----"
    r"|\b(?:sk-[a-z0-9_-]{12,}|gh[pousr]_[a-z0-9_]{12,}|github_pat_[a-z0-9_]{12,}|"
    r"xox[baprs]-[a-z0-9-]{12,}|(?:AKIA|ASIA)[a-z0-9]{16})\b"
    r"|/open-apis/bot/v2/hook/[a-z0-9-]+",
    re.I,
)
_HIDDEN = "[敏感内容已省略]"


def schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS topic_ledger(
        topic_key TEXT NOT NULL, kind TEXT NOT NULL, label TEXT NOT NULL,
        value TEXT NOT NULL, updated_at INTEGER NOT NULL,
        PRIMARY KEY(topic_key,kind,label))""")


def topic_key(chat_type, chat_id, root_id=""):
    if not isinstance(chat_id, str) or not _ID.fullmatch(chat_id):
        raise ValueError("无效的 chat_id")
    if chat_type == "p2p":
        return f"p2p/{chat_id}"
    if chat_type == "group" and isinstance(root_id, str) and _ID.fullmatch(root_id):
        return f"group/{chat_id}/{root_id}"
    raise ValueError("话题必须是 p2p 私聊或带 root_id 的 group 群话题")


def _check_key(key):
    parts = key.split("/") if isinstance(key, str) else ()
    if len(parts) in (2, 3) and key == topic_key(*parts):
        return
    raise ValueError("无效话题键，应为 p2p/<chat_id> 或 group/<chat_id>/<root_id>")


def record(db, key, kind, label, value):
    """Upsert an entry. The caller controls the transaction."""
    _check_key(key)
    if kind not in KINDS:
        raise ValueError("无效账本条目类型")
    if not all(isinstance(field, str) and field.strip() for field in (label, value)):
        raise ValueError("条目名称和值不能为空")
    db.execute(
        """INSERT INTO topic_ledger(topic_key,kind,label,value,updated_at)
        VALUES (?,?,?,?,?) ON CONFLICT(topic_key,kind,label) DO UPDATE
        SET value=excluded.value, updated_at=excluded.updated_at""",
        (key, kind, label, value, int(time.time())),
    )


def get_entries(db, key, limit=12):
    _check_key(key)
    if not isinstance(limit, int) or limit < 0:
        raise ValueError("limit 必须是非负整数")
    return [
        dict(kind=kind, label=label, value=value, updated_at=updated)
        for kind, label, value, updated in db.execute(
            """
                SELECT kind,label,value,updated_at FROM topic_ledger WHERE topic_key=?
                ORDER BY updated_at DESC,rowid DESC LIMIT ?""",
            (key, limit),
        )
    ]


def _public_field(field):
    # Hide the entire field when a local path appears: paths can contain spaces,
    # so retaining trailing words can expose a private directory or filename.
    if _SECRET.search(field) or _SECRET.search(unquote(field)):
        return _HIDDEN
    outside_links = unquote(_WEB_LINK.sub(" ", field))
    if _LOCAL_PATH.search(outside_links) or _LOCAL_ROOT.search(outside_links):
        return _HIDDEN
    for match in _WEB_LINK.finditer(field):
        try:
            url = urlsplit(match[0])
        except ValueError:
            return _HIDDEN
        path, query, fragment = unquote(url.path), unquote_plus(url.query), unquote(url.fragment)
        if (
            url.username is not None
            or _LOCAL_ROOT.search(path)
            or _LOCAL_PATH.search(path.removeprefix("/"))
            or any(_LOCAL_ROOT.search(part) or _LOCAL_PATH.search(part) for part in (query, fragment))
            or any(_SECRET.search(part) for part in (path, query, fragment))
        ):
            return _HIDDEN
    return field


def format_prompt_block(db, key, *, public=False):
    entries = get_entries(db, key)
    if not entries:
        return ""
    lines = ["话题账本"]
    for entry in entries:
        label, value = entry["label"], entry["value"]
        if public:
            label, value = _public_field(label), _public_field(value)
        lines.append(f"- [{entry['kind']}] {label}：{value}")
    return "\n".join(lines)


def clear_old(db, max_age_days=30):
    if max_age_days < 0:
        raise ValueError("max_age_days 必须非负")
    cutoff = int(time.time()) - max_age_days * 86400
    return db.execute("DELETE FROM topic_ledger WHERE updated_at<?", (cutoff,)).rowcount


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("record", "show"):
        command = commands.add_parser(name)
        command.add_argument("--db", type=Path, default=argparse.SUPPRESS)
        command.add_argument("--topic", required=True)
    write = commands.choices["record"]
    write.add_argument("--kind", choices=KINDS, required=True)
    write.add_argument("--label", required=True)
    write.add_argument("--value", required=True)
    commands.choices["show"].add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    try:
        _check_key(args.topic)
        if args.command == "record":
            args.db.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with closing(sqlite3.connect(args.db, timeout=5.0)) as db, db:
                schema(db)
                record(db, args.topic, args.kind, args.label, args.value)
        else:
            uri = args.db.resolve().as_uri() + "?mode=ro"
            with closing(sqlite3.connect(uri, uri=True, timeout=5.0)) as db:
                exists = db.execute("SELECT 1 FROM sqlite_master WHERE name='topic_ledger' AND type='table'").fetchone()
                if args.json:
                    print(json.dumps(get_entries(db, args.topic) if exists else [], ensure_ascii=False))
                elif exists:
                    block = format_prompt_block(db, args.topic)
                    if block:
                        print(block)
    except (OSError, sqlite3.Error, ValueError) as exc:
        print(f"话题账本：{exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
