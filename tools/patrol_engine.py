#!/usr/bin/env python3
"""Collect local evidence and queue drafts for owner approval."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import date, timedelta
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
import urllib.request
import uuid

if __package__:
    from . import private_config
    from .sqlite_utils import connect
    from .worker_delivery import is_worker_delivered_in_feishu
else:
    import private_config
    from sqlite_utils import connect
    from worker_delivery import is_worker_delivered_in_feishu


DEFAULT_DB = private_config.HOME / ".pika-feishu/patrol_state.sqlite"
OWNER_ID = private_config.OWNER_ID
INBOX_CHAT_ID = os.environ.get("PIKA_INBOX_CHAT_ID", "").strip()
COMMAND_CENTER_CHAT_ID = os.environ.get("PIKA_COMMAND_CHAT_ID", "").strip()
PIKA_DM_CHAT_ID = os.environ.get("PIKA_OWNER_DM_CHAT_ID", "").strip()
AI_FEED_CHAT_ID = os.environ.get("PIKA_AI_FEED_CHAT_ID", "").strip()
EXCLUDED_CHAT_IDS = frozenset(filter(None, (AI_FEED_CHAT_ID, INBOX_CHAT_ID, COMMAND_CENTER_CHAT_ID, PIKA_DM_CHAT_ID)))
EXCLUDED_CHAT_NAMES = frozenset(private_config.values("PIKA_EXCLUDED_CHAT_NAMES"))
BRAIN_ARCHIVE_MESSAGES = private_config.BRAIN_ROOT / "archive/messages"
_BOT_P2P_CACHE: dict[str, object] = {"dir": None, "expires": 0.0, "ids": frozenset(), "names": frozenset()}
BRAIN_URL = "http://127.0.0.1:8460"
IDEASHELL_ROOT = private_config.IDEASHELL_ROOT
BRAIN_OVERLAP = 6 * 3600  # Late archive sync can expose an older message on the next run.
STATUSES = {
    "pending",
    "executing",
    "executed",
    "execution_uncertain",
    "revising",
    "snoozed",
    "dismissed",
}
EXTRA_COLUMNS = {
    "nonce": "TEXT",
    "snooze_until": "INTEGER",
    "note": "TEXT",
    "card_reserved_at": "INTEGER",
    "card_chat_id": "TEXT",
}


def configure_sqlite(db, *, readonly=False, busy_timeout_ms=5000):
    db.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
    if not readonly:
        mode = (db.execute("PRAGMA journal_mode").fetchone() or ("",))[0]
        if str(mode).lower() != "wal":
            for attempt in range(5):
                try:
                    db.execute("PRAGMA journal_mode=WAL")
                    break
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc).lower() or attempt == 4 or busy_timeout_ms < 100:
                        raise
                    time.sleep(0.05 * (attempt + 1))
        db.execute("PRAGMA synchronous=NORMAL")
    return db


@contextmanager
def write_transaction(db):
    with db:
        db.execute("BEGIN IMMEDIATE")
        yield


def schema(db):
    with write_transaction(db):
        db.execute("""CREATE TABLE IF NOT EXISTS patrol_watermarks(
            source TEXT PRIMARY KEY, last_seen TEXT, updated_at INTEGER)""")
        db.execute("""CREATE TABLE IF NOT EXISTS proposals(
            proposal_id TEXT PRIMARY KEY, fingerprint TEXT UNIQUE, source TEXT,
            title TEXT, summary TEXT, draft_text TEXT, target_kind TEXT, target_id TEXT,
            urgency TEXT, status TEXT, card_message_id TEXT, created_at INTEGER,
            updated_at INTEGER)""")
        columns = {row[1] for row in db.execute("PRAGMA table_info(proposals)")}
        for name, kind in EXTRA_COLUMNS.items():
            if name not in columns:
                db.execute(f"ALTER TABLE proposals ADD COLUMN {name} {kind}")
        db.execute("""CREATE INDEX IF NOT EXISTS proposals_snoozed_due
            ON proposals(snooze_until, proposal_id) WHERE status='snoozed'""")
        db.execute("""CREATE INDEX IF NOT EXISTS proposals_pending_digest
            ON proposals(CASE urgency WHEN 'high' THEN 0 ELSE 1 END, created_at, proposal_id)
            WHERE status='pending'""")


def open_db(path=DEFAULT_DB, *, busy_timeout=5):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.close(os.open(path, os.O_CREAT | os.O_RDWR, 0o600))
    db = connect(path, timeout=busy_timeout)
    try:
        configure_sqlite(db, readonly=False, busy_timeout_ms=round(busy_timeout * 1000))
        schema(db)
    except BaseException:
        db.close()
        raise
    return db


@contextmanager
def sqlite_snapshot(source):
    """Copy an existing database without creating or migrating the source."""
    with closing(connect(":memory:")) as snapshot:
        if isinstance(source, sqlite3.Connection):
            # SQLite backup waits for source write transactions to finish.
            if source.in_transaction:
                snapshot.executescript("\n".join(source.iterdump()))
            else:
                source.backup(snapshot)
        else:
            path = Path(source)
            if path.is_symlink():
                raise OSError("state database must not be a symlink")
            try:
                reader = connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=2.0)
            except sqlite3.OperationalError:
                if path.exists():
                    raise
            else:
                with closing(reader):
                    reader.backup(snapshot)
        yield snapshot


def _rows(db, sql, params=()):
    cursor = db.execute(sql, params)
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row)) for row in cursor]


def get_proposal(db, proposal_id):
    return next(iter(_rows(db, "SELECT * FROM proposals WHERE proposal_id=?", (proposal_id,))), None)


def list_proposals(db, status=None):
    query = "SELECT * FROM proposals"
    return (
        _rows(db, query + " ORDER BY created_at, proposal_id")
        if status is None
        else _rows(db, query + " WHERE status=? ORDER BY created_at, proposal_id", (status,))
    )


def _digest(payload):
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


def _register(
    db,
    *,
    title,
    draft_text,
    target_kind,
    target_id,
    source="manual",
    summary="",
    urgency="normal",
    item_id=None,
    core_content=None,
    change_key=None,
):
    if not all(
        isinstance(value, str) and value.strip() for value in (title, draft_text, target_kind, target_id, source)
    ):
        raise ValueError("标题、草稿、来源和目标不能为空")
    if change_key is not None and (
        not isinstance(change_key, str)
        or not change_key.strip()
        or item_id is None
        or (isinstance(item_id, str) and not item_id.strip())
    ):
        raise ValueError("change_key 与非空 item_id 必须一起提供")
    fingerprint = (
        _digest(["proposal-change", item_id, change_key])
        if change_key is not None
        else _digest(
            [
                source,
                item_id or " ".join(title.split()),
                target_kind,
                target_id,
                # Keep exact line breaks and spacing when the caller supplies a draft.
                core_content if core_content is not None else draft_text,
            ]
        )
    )
    # Import lazily: approval_cards also uses this module to access proposals.
    if __package__:
        from . import approval_cards
    else:
        import approval_cards
    proposal_id = uuid.uuid4().hex
    nonce = uuid.uuid4().hex
    approval_cards._card_payload(
        {
            "proposal_id": proposal_id,
            "nonce": nonce,
            "title": title,
            "summary": summary,
            "draft_text": draft_text,
            "target_kind": target_kind,
            "target_id": target_id,
        }
    )
    now = int(time.time())
    inserted = db.execute(
        """INSERT INTO proposals(
        proposal_id, fingerprint, source, title, summary, draft_text, target_kind,
        target_id, urgency, status, created_at, updated_at, nonce)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?)
        ON CONFLICT(fingerprint) DO NOTHING""",
        (
            proposal_id,
            fingerprint,
            source,
            title,
            summary,
            draft_text,
            target_kind,
            target_id,
            urgency,
            now,
            now,
            nonce,
        ),
    ).rowcount
    (row,) = _rows(db, "SELECT * FROM proposals WHERE fingerprint=?", (fingerprint,))
    return row, bool(inserted)


def register_proposal(db, **proposal):
    """Return the stored proposal, including the original ID on duplicate inserts."""
    with write_transaction(db):
        return _register(db, **proposal)[0]


def mark_proposal_status(db, proposal_id, status, note=None):
    """Record a local status update. Card callbacks guard their own transitions."""
    if status not in STATUSES:
        raise ValueError(f"未知提案状态 {status}")
    with write_transaction(db):
        return bool(
            db.execute(
                """UPDATE proposals SET status=?, note=?, updated_at=?
            WHERE proposal_id=?""",
                (status, note, int(time.time()), proposal_id),
            ).rowcount
        )


def _command(argv, *, timeout, cwd=None):
    raw = subprocess.check_output(argv, cwd=cwd, timeout=timeout, stderr=subprocess.PIPE)
    return json.loads(raw)


def _brain_request(path, timeout, payload=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    data = None if payload is None else json.dumps(payload).encode()
    request = urllib.request.Request(
        BRAIN_URL + path, data=data, headers={"Content-Type": "application/json"} if data else {}
    )
    with opener.open(request, timeout=timeout) as response:
        return json.load(response)


def _brain_freshness(timeout):
    payload = _brain_request("/freshness", timeout)
    if not isinstance(payload, dict):
        raise ValueError("unexpected freshness response")
    return payload, str(payload.get("newest") or "")


def _brain_catch_up(watermark, timeout):
    window = {"since": str(max(0, int(watermark) - BRAIN_OVERLAP))} if watermark else {"since_hours": 6}
    payload = _brain_request("/catch-up", timeout, window)
    window = payload.get("window") if isinstance(payload, dict) else None
    end = window.get("end") if isinstance(window, dict) else None
    if type(end) is not int or end <= 0 or not isinstance(payload.get("needs_attention"), list):
        raise ValueError("catch-up unavailable or unexpected response")
    return payload, str(end)


def _ideashell(watermark, timeout):
    python = IDEASHELL_ROOT / ".venv/bin/python"
    if not python.is_file():
        raise FileNotFoundError(python)
    today = date.today()
    # The recall API filters on recording date, so reread recent dates for late transcription.
    since = date.fromisoformat(watermark) if watermark else today
    since = min(since, today) - timedelta(days=2)
    payload = _command(
        [
            str(python),
            "-m",
            "src.pipeline",
            "recall",
            "--kind",
            "todo",
            "--kind",
            "decision",
            "--since",
            since.isoformat(),
            "--scope",
            "facts",
            "--limit",
            "1000",
            "--format",
            "json",
        ],
        timeout=timeout,
        cwd=IDEASHELL_ROOT,
    )
    rows = payload.get("facts") if isinstance(payload, dict) else None
    if not isinstance(rows, list):
        raise ValueError("unexpected recall response")
    return rows, today.isoformat()


def _orca_list(kind, timeout):
    base = ["orca", "bot", kind, "list", "--bot", "pika", "--environment", "local", "--json"]
    deadline = time.monotonic() + timeout
    rows = []
    seen_cursors = set()
    cursor = None
    while True:
        argv = base + (["--cursor", cursor] if cursor else [])
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Orca list deadline exceeded")
        response = _command(argv, timeout=remaining)
        result = response.get("result") if isinstance(response, dict) and response.get("ok") is True else None
        if not isinstance(result, dict) or not isinstance(result.get("items"), list):
            raise ValueError("unexpected Orca response")
        rows.extend(result["items"])
        cursor = result.get("nextCursor") if kind == "item" else None
        if not cursor:
            break
        if not isinstance(cursor, str) or cursor in seen_cursors:
            raise ValueError("invalid Orca paging cursor")
        seen_cursors.add(cursor)
    if kind == "work":
        rows = [row for row in rows if row.get("state") in {"working", "failed", "unverifiable", "stopped"}]
    return rows, _digest(rows)


def _draft(source, item, title, evidence, draft, *, urgency="normal", core=None):
    return dict(
        source=source,
        item_id=item,
        title=title,
        summary=evidence,
        draft_text=draft,
        target_kind="feishu_dm",
        target_id=OWNER_ID,
        urgency=urgency,
        core_content=core,
    )


def _bot_p2p_chats(ttl=60.0):
    """Return (chat_ids, chat_names) for all p2p bot chats from lark-brain archive metadata."""
    archive_dir = BRAIN_ARCHIVE_MESSAGES
    now = time.monotonic()
    if _BOT_P2P_CACHE["dir"] == archive_dir and now < _BOT_P2P_CACHE["expires"]:
        return _BOT_P2P_CACHE["ids"], _BOT_P2P_CACHE["names"]
    bot_ids: set[str] = set()
    bot_names: set[str] = set()
    if archive_dir.is_dir():
        try:
            entries = list(archive_dir.iterdir())
        except OSError:
            entries = []
        for chat_dir in entries:
            meta_path = chat_dir / "chat.meta.json"
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(meta, dict) or meta.get("chat_mode") != "p2p":
                continue
            target_type = str(meta.get("p2p_target_type") or "").strip().lower()
            target_id = str(meta.get("p2p_target_id") or "").strip()
            if target_type == "bot" or target_id.startswith(("cli_", "ou_bot")):
                cid = str(meta.get("chat_id") or chat_dir.name).strip()
                if cid:
                    bot_ids.add(cid)
                cname = str(meta.get("name") or "").strip()
                if cname:
                    bot_names.add(cname)
    ids_frozen = frozenset(bot_ids)
    names_frozen = frozenset(bot_names)
    _BOT_P2P_CACHE.update(dir=archive_dir, expires=now + ttl, ids=ids_frozen, names=names_frozen)
    return ids_frozen, names_frozen


def is_excluded_chat(
    chat_id=None,
    chat_name=None,
    *,
    chat_type=None,
    chat_mode=None,
    p2p_target_type=None,
    p2p_target_id=None,
    sender_id=None,
    sender_type=None,
    is_bot=None,
    reason=None,
):
    """Return True if a chat should be excluded from tracking and inbox card creation.

    Excludes configured non-tracked groups/channels, Pika DM, and any p2p DM with a bot,
    while preserving p2p DMs between humans.
    """
    normalized_id = ""
    if isinstance(chat_id, str):
        normalized_id = chat_id.strip().removeprefix("chat:").strip()
        if normalized_id in EXCLUDED_CHAT_IDS:
            return True
    normalized_name = chat_name.strip() if isinstance(chat_name, str) else ""
    if normalized_name in EXCLUDED_CHAT_NAMES:
        return True

    if isinstance(p2p_target_type, str) and p2p_target_type.strip().lower() == "bot":
        return True
    if isinstance(p2p_target_id, str) and p2p_target_id.strip().startswith(("cli_", "ou_bot")):
        return True

    is_p2p = (
        (isinstance(chat_type, str) and chat_type.strip().lower() == "p2p")
        or (isinstance(chat_mode, str) and chat_mode.strip().lower() == "p2p")
        or (isinstance(reason, str) and reason.strip().lower() == "p2p")
    )
    if is_p2p:
        if is_bot is True:
            return True
        if isinstance(sender_type, str) and sender_type.strip().lower() in {"bot", "app"}:
            return True
        if isinstance(sender_id, str) and sender_id.strip().startswith(("cli_", "ou_bot")):
            return True

    bot_p2p_ids, bot_p2p_names = _bot_p2p_chats()
    if normalized_id and normalized_id in bot_p2p_ids:
        return True
    if (is_p2p or not normalized_id) and normalized_name and normalized_name in bot_p2p_names:
        return True
    return False


def _clean(value):
    return value.strip() if isinstance(value, str) else ""


def _candidates(source, data):
    if source == "lark_brain_catch_up":
        for row in data["needs_attention"]:
            if is_excluded_chat(
                row.get("chat_id"),
                row.get("chat_name"),
                chat_type=row.get("chat_type"),
                chat_mode=row.get("chat_mode"),
                p2p_target_type=row.get("p2p_target_type"),
                p2p_target_id=row.get("p2p_target_id"),
                sender_id=row.get("sender_id"),
                sender_type=row.get("sender_type"),
                is_bot=row.get("is_bot"),
                reason=row.get("reason"),
            ):
                continue
            body = _clean(row.get("text"))
            if not body:
                continue
            sender = row.get("sender") or row.get("chat_name") or "飞书联系人"
            url = row.get("url") or ""
            evidence = f"{sender}在飞书私聊或提及了你。" + (f" 原消息 {url}" if url else "")
            yield _draft(
                source,
                url or [row.get("ts"), sender],
                f"待跟进 · {sender}",
                evidence,
                f"有一条来自{sender}的消息待查看。\n\n{body}",
                core=body,
            )

    elif source == "ideashell_recall":
        for row in data:
            kind = {"todo": "会后待办", "decision": "会议决定"}.get(row.get("kind"))
            body = _clean(row.get("text"))
            if not kind or not body or row.get("status", "active") != "active":
                continue
            project = row.get("project_id") or "未标注项目"
            origin = " · ".join(str(row[key]) for key in ("occurred_on", "sha") if row.get(key))
            detail = _clean(row.get("detail"))
            who = _clean(row.get("who"))
            context = "\n".join(part for part in (f"涉及人员 {who}" if who else "", detail) if part)
            yield _draft(
                source,
                row.get("id") or [row.get("sha"), kind, project],
                f"{kind} · {project}",
                f"闪念贝壳在{project}的录音中提取了这条{kind}。 {origin}".strip(),
                f"{project}｜{kind}\n{body}" + (f"\n{context}" if context else ""),
                core=[row["kind"], project, body, context],
            )

    elif source == "orca_items":
        for row in data:
            until = row.get("snoozedUntil")
            if row.get("status") != "needs_you" or (isinstance(until, (int, float)) and until > time.time() * 1000):
                continue
            title = row.get("title") or "未命名事项"
            item = row.get("id") or row.get("number")
            if item is not None:
                detail = row.get("description") or row.get("doneMeans") or ""
                yield _draft(
                    source,
                    item,
                    f"Orca 待拍板 · {title}",
                    "Orca 将此事项标记为需要你处理。",
                    f"请查看 Orca 事项 #{row.get('number', item)}「{title}」。" + (f"\n{detail}" if detail else ""),
                    core=[title, detail],
                )

    elif source == "orca_work":
        for row in data:
            state = {"failed": "失败", "unverifiable": "失联", "stopped": "已停止"}.get(row.get("state"))
            item = row.get("dispatchId") or row.get("id")
            if not state or not item:
                continue
            title = row.get("title") or "未命名 worker"
            yield _draft(
                source,
                item,
                f"Orca worker {state} · {title}",
                f"Orca 报告这个 worker {state}。",
                f"「{title}」{state}。请检查 Orca 派工 {item} 的输出，再决定是否继续。",
                urgency="high",
                core=[title, state],
            )


def _collect_one(source, fetch, watermark):
    try:
        data, next_watermark = fetch()
        if source == "orca_work":
            data = [
                row
                for row in data
                if not (
                    row.get("state") in {"failed", "unverifiable"}
                    and is_worker_delivered_in_feishu(row.get("dispatchId") or row.get("id"))
                )
            ]
            next_watermark = _digest(data)
        drafts = list(_candidates(source, data))
        return {
            "status": "ok",
            "data": data,
            "last_seen": next_watermark,
            "changed": next_watermark != watermark,
        }, drafts
    except (OSError, ValueError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
        return {"status": "degraded", "error": type(exc).__name__, "last_seen": watermark, "changed": False}, []


def collect_signals(db, *, timeout=5, catch_up_timeout=None):
    """Fetch sources concurrently, then commit watermarks and drafts together.

    The catch-up query spans a 6h overlap window and legitimately takes 20-30s,
    so it gets its own budget instead of the 5s used by the cheap sources.
    """
    catch_up_timeout = catch_up_timeout or max(timeout, 60)
    watermarks = dict(db.execute("SELECT source, last_seen FROM patrol_watermarks"))
    sources = {
        "lark_brain_freshness": lambda: _brain_freshness(timeout),
        "lark_brain_catch_up": lambda: _brain_catch_up(watermarks.get("lark_brain_catch_up"), catch_up_timeout),
        "ideashell_recall": lambda: _ideashell(watermarks.get("ideashell_recall"), timeout),
        "orca_items": lambda: _orca_list("item", timeout),
        "orca_work": lambda: _orca_list("work", timeout),
    }
    with ThreadPoolExecutor(max_workers=len(sources)) as pool:
        jobs = {name: pool.submit(_collect_one, name, fetch, watermarks.get(name)) for name, fetch in sources.items()}
        batches = {name: job.result() for name, job in jobs.items()}

    created = []
    with write_transaction(db):
        current = dict(db.execute("SELECT source, last_seen FROM patrol_watermarks"))
        for source, (result, drafts) in batches.items():
            if result["status"] != "ok":
                continue
            # Ignore a stale snapshot if a parallel run already advanced this source.
            if current.get(source) != watermarks.get(source):
                continue
            # Overlapping windows and expired Orca snoozes may surface useful drafts.
            for draft in drafts:
                try:
                    proposal, inserted = _register(db, **draft)
                except ValueError as exc:
                    result.update(
                        status="degraded", error=type(exc).__name__, last_seen=watermarks.get(source), changed=False
                    )
                else:
                    if inserted:
                        created.append(proposal["proposal_id"])
            if result["status"] != "ok":
                continue
            db.execute(
                """INSERT INTO patrol_watermarks VALUES (?, ?, ?)
                ON CONFLICT(source) DO UPDATE SET last_seen=excluded.last_seen,
                updated_at=excluded.updated_at""",
                (source, result["last_seen"], int(time.time())),
            )
    results = {source: result for source, (result, _) in batches.items()}
    return {
        "status": "degraded" if any(r["status"] == "degraded" for r in results.values()) else "ok",
        "sources": results,
        "new_proposal_ids": created,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    commands = parser.add_subparsers(dest="command", required=True)
    collect = commands.add_parser("collect")
    collect.add_argument("--json", action="store_true")
    propose = commands.add_parser("propose")
    propose.add_argument("--title", required=True)
    propose.add_argument("--draft", dest="draft_text", required=True)
    propose.add_argument("--summary", default="")
    propose.add_argument("--target-kind", required=True)
    propose.add_argument("--target-id", required=True)
    propose.add_argument("--item-id")
    propose.add_argument("--change-key")
    listing = commands.add_parser("list")
    listing.add_argument("--status", choices=sorted(STATUSES))
    args = parser.parse_args(argv)

    with closing(open_db(args.db)) as db:
        if args.command == "collect":
            result = collect_signals(db)
            if not args.json:
                for source, state in result["sources"].items():
                    print(f"{source}\t{state['status']}")
                print(f"新草稿 {len(result['new_proposal_ids'])} 条")
                return
        elif args.command == "propose":
            try:
                result = register_proposal(
                    db,
                    title=args.title,
                    draft_text=args.draft_text,
                    summary=args.summary,
                    target_kind=args.target_kind,
                    target_id=args.target_id,
                    item_id=args.item_id,
                    change_key=args.change_key,
                )
            except ValueError as exc:
                parser.error(str(exc))
            result.pop("nonce")
        else:
            result = list_proposals(db, args.status)
            for row in result:
                row.pop("nonce")
        print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
