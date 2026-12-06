"""Release settled Orca terminals and close idle Pika chats."""

import argparse
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time

if __package__:
    from . import private_config
else:
    import private_config


HOME = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HOME / "feishu-bridge"))
try:
    import hotpool
    import orca_runtime
    import windows
finally:
    sys.path.pop(0)

PRIVATE = private_config.HOME / ".pika-feishu"
CHAT_PROBE_LIMIT = 20
CHAT_PROBE_BUDGET = 8.0
CHAT_RPC_TIMEOUT = 2.0
SETTLED = {"succeeded", "failed", "canceled", "abandoned"}
AUTOMATION = re.compile(r"每小时主动推进项目|automation|\[nerve\]|自动修复|只读调研|巡检", re.I)


def _cli(*args):
    command = os.environ.get("ORCA_CLI_COMMAND") or "/Applications/Orca.app/Contents/Resources/bin/orca"
    proc = subprocess.run(
        [command, *args, "--environment", "local", "--json"], check=True, capture_output=True, text=True, timeout=30
    )
    reply = json.loads(proc.stdout)
    if reply["ok"] is not True:
        raise RuntimeError(f"Orca command failed: {args[:2]}")
    return reply["result"]


def _stamp(value):
    if value is None:
        return 0
    if isinstance(value, str) and not value.isdecimal():
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    value = float(value)
    return value / 1000 if value >= 1e11 else value


def _day(seconds):
    # UTC+8 midnight shifted forward to 04:00 local.
    return int((seconds + 4 * 3600) // 86400)


def _readonly(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)


@contextmanager
def _state(private, dry_run):
    path = Path(private) / "reaper.sqlite"
    if not dry_run:
        path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(":memory:" if dry_run else path, timeout=2)) as db:
        if dry_run and path.exists():
            with closing(_readonly(path)) as source:
                source.backup(db)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS reaper_seen_workers(
                dispatch_id TEXT PRIMARY KEY, first_seen REAL);
            CREATE TABLE IF NOT EXISTS closed_orca_chats(
                session_id TEXT PRIMARY KEY, last_activity_at REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS reaper_chat_cursor(
                slot INTEGER PRIMARY KEY CHECK(slot=1), session_id TEXT NOT NULL);
        """)
        yield db


class Bridge:
    def __init__(self, private, now):
        self.blocked_sessions = set()
        self.blocked_workers = set()
        self.owned_workers = set()
        self.room_sessions = set()
        self.stale_claims = set()
        self.done = {}
        self.warm = {}
        self.docs = {}
        path = Path(private) / "bridge.sqlite"
        if not path.exists():
            return
        with closing(_readonly(path)) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}

            def rows(table, columns):
                if table not in tables:
                    return []
                return db.execute(f"SELECT {columns} FROM {table}")

            rooms = {}
            for marker, session, room, started in rows("rooms", "marker,session,room,started"):
                rooms[marker] = session
                self.room_sessions.add(session)
                if re.search(r"doc|wiki", room or "", re.I):
                    self.docs[session] = _stamp(started)
            sessions = defaultdict(set)
            for ticket, marker in rows("routes", "ticket,marker"):
                sessions[ticket].add(rooms.get(marker))
            for pin in rows("resume_pins", "*"):
                if "expires_at" not in pin.keys() or not pin["expires_at"] or _stamp(pin["expires_at"]) > now:
                    if "chat" in pin.keys() and pin["chat"]:
                        self.blocked_sessions.add(pin["chat"])
                    self.blocked_sessions.add(rooms.get(pin["marker"]))
            blocked = set()
            if "inbox" in tables:
                blocked.update(
                    row[0]
                    for row in db.execute(
                        "SELECT ticket FROM inbox WHERE state NOT IN ('done','linked','dead_letter') OR state IS NULL"
                    )
                )
            blocked.update(r[0] for r in rows("choices", "ticket,selected") if r[1] is None)
            workers = []
            work = ()
            if "work" in tables:
                state = "i.state" if "inbox" in tables else "NULL"
                reserved = "f.reserved" if "final_intents" in tables else "NULL"
                inbox = "LEFT JOIN inbox AS i ON i.ticket=w.ticket" if "inbox" in tables else ""
                final = (
                    "LEFT JOIN final_intents AS f ON f.ticket=w.ticket AND " + state + "='done'"
                    if "final_intents" in tables
                    else ""
                )
                work = db.execute(f"""SELECT w.ticket,w.worker,w.owner_chat,{state},{reserved}
                                      FROM work AS w {inbox} {final}""")
            for ticket, worker, owner, state, reserved in work:
                sessions[ticket].add(owner)
                if isinstance(worker, str) and worker.startswith("dispatch:") and worker[9:]:
                    key = worker.removeprefix("dispatch:")
                    self.owned_workers.add(key)
                    workers.append((ticket, key))
                    if state == "done":
                        self.done[key] = max(self.done.get(key, 0), _stamp(reserved))
            for ticket in blocked:
                self.blocked_sessions.update(sessions[ticket])
            self.blocked_sessions.discard(None)
            self.blocked_sessions.discard("")
            for ticket, worker in workers:
                if ticket in blocked or sessions[ticket] & self.blocked_sessions:
                    self.blocked_workers.add(worker)
            self.warm = dict(rows("warm_windows", "session,state"))
            claimed_at = dict(rows("warm_window_claims", "session,claimed_at"))
            if any(state == "claimed" for state in self.warm.values()):
                columns = {row[1] for row in db.execute("PRAGMA table_info(warm_windows)")}
                if "created" in columns:
                    for session, created in rows("warm_windows", "session,created"):
                        stamp = _stamp(claimed_at.get(session, created))
                        if self.warm[session] == "claimed" and stamp and now - stamp >= hotpool.MAX_AGE_SEC:
                            self.stale_claims.add(session)
            self.blocked_sessions.update(r[0] for r in rows("warm_launch", "session"))


def _workers():
    args = ["orchestration", "worker-list"]
    cursors = set()
    while True:
        page = _cli(*args)
        yield from page["workers"]
        cursor = page.get("nextCursor")
        if not cursor:
            return
        if cursor in cursors:
            raise RuntimeError("Repeated worker inventory cursor")
        cursors.add(cursor)
        args = ["orchestration", "worker-list", "--cursor", cursor]


def reap_workers(private_dir=PRIVATE, dry_run=True, max_workers=20, now=None):
    now = time.time() if now is None else now
    return _reap_workers(private_dir, dry_run, max_workers, now, Bridge(private_dir, now))


_OWNER_FIELDS = {
    "bot",
    "botName",
    "bot_name",
    "botId",
    "bot_id",
    "owner",
    "ownerId",
    "owner_id",
    "ownerName",
    "owner_name",
    "ownerBot",
    "owner_bot",
    "ownerBotName",
    "owner_bot_name",
    "ownerBotId",
    "owner_bot_id",
    "slug",
    "name",
    "botSlug",
    "bot_slug",
    "ownerSlug",
    "owner_slug",
}
_OWNER_OBJECTS = {"bot", "owner", "ownerBot", "owner_bot"}


def _pika_row(row):
    def matches(field, value):
        if field in _OWNER_OBJECTS and isinstance(value, dict):
            fields = value.keys() & (_OWNER_FIELDS | {"id"})
            return bool(fields) and all(matches(key, value[key]) for key in fields)
        return isinstance(value, str) and value.lower() in ("pika", windows.PIKA_ID)

    # A top-level `id` identifies the chat or worker, while `owner.id` identifies its owner.
    return all(matches(field, row[field]) for field in row.keys() & _OWNER_FIELDS)


def _reap_workers(private_dir, dry_run, max_workers, now, bridge):
    work = _cli("bot", "work", "list", "--bot", "pika")["items"]
    scoped = {row["dispatchId"]: row for row in work if row.get("dispatchId")}
    owned = bridge.owned_workers | {key for key, row in scoped.items() if _pika_row(row)}
    prs = {key for key, row in scoped.items() if row.get("pr") or not _pika_row(row)}
    report = {"scanned": 0, "candidates": [], "released": [], "errors": {}}
    with _state(private_dir, dry_run) as db:
        for worker in _workers():
            report["scanned"] += 1
            key = worker.get("dispatchId")
            if not key or key not in owned or key in prs or not _pika_row(worker):
                continue
            if worker.get("state") not in SETTLED:
                # A long-running worker we saw live must get a fresh settlement grace period.
                with db:
                    db.execute("INSERT OR REPLACE INTO reaper_seen_workers VALUES (?,NULL)", (key,))
                continue
            if worker.get("terminalState") != "retained":
                continue
            if key in bridge.blocked_workers:
                continue
            started = _stamp(worker.get("startedAt") or scoped.get(key, {}).get("startedAt"))
            ended = _stamp(worker.get("finishedAt") or worker.get("settledAt"))
            first = now
            if key not in bridge.done and started and now - started >= 1800:
                first = started
            with db:
                db.execute("INSERT OR IGNORE INTO reaper_seen_workers VALUES (?,?)", (key, first))
                db.execute(
                    "UPDATE reaper_seen_workers SET first_seen=? WHERE dispatch_id=? AND first_seen IS NULL", (now, key)
                )
                (seen,) = db.execute(
                    "SELECT first_seen FROM reaper_seen_workers WHERE dispatch_id=?", (key,)
                ).fetchone()
            if key in bridge.done:
                since, grace = bridge.done[key] or seen, 1800
            else:
                since, grace = seen, 900
            if now - max(since, ended) < grace or len(report["candidates"]) >= max_workers:
                continue
            report["candidates"].append(key)
            if not dry_run:
                try:
                    _cli("orchestration", "worker-release", "--dispatch", key)
                    report["released"].append(key)
                except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
                    report["errors"][key] = type(exc).__name__
    return report


def reap_chats(private_dir=PRIVATE, dry_run=True, max_chats=30, now=None):
    now = time.time() if now is None else now
    return _reap_chats(private_dir, dry_run, max_chats, now, Bridge(private_dir, now))


def _reap_chats(private_dir, dry_run, max_chats, now, bridge):
    chats = _cli("bot", "chats", "--bot", "pika")["chats"]
    deadline = time.monotonic() + CHAT_PROBE_BUDGET
    report = {"scanned": len(chats), "probed": 0, "cursor": None, "candidates": [], "closed": [], "errors": {}}
    with _state(private_dir, dry_run) as db:
        closed = dict(db.execute("SELECT session_id,last_activity_at FROM closed_orca_chats"))
        saved = db.execute("SELECT session_id FROM reaper_chat_cursor WHERE slot=1").fetchone()
        start = next((i + 1 for i, chat in enumerate(chats) if (chat["id"],) == saved), 0)
        last_seen = saved[0] if saved else None
        for chat in chats[start:] + chats[:start]:
            if (
                len(report["candidates"]) >= max_chats
                or report["probed"] >= CHAT_PROBE_LIMIT
                or time.monotonic() >= deadline
            ):
                report["cursor"] = last_seen
                break
            previous = last_seen
            key = last_seen = chat["id"]
            last = _stamp(chat.get("lastActivityAt"))
            warm = bridge.warm.get(key)
            if (
                not _pika_row(chat)
                or chat.get("home")
                or chat.get("closed")
                or not last
                or closed.get(key, 0) >= last
                or key in bridge.blocked_sessions
                or warm == "ready"
            ):
                continue
            if warm == "claimed" and (key not in bridge.stale_claims or key in bridge.room_sessions):
                continue
            same_day = _day(last) == _day(now)
            if key in bridge.docs and (same_day or _day(bridge.docs[key]) == _day(now)):
                continue
            grace = 7200 if same_day else 1800
            if warm in ("retired", "claimed"):
                grace = 300
            elif AUTOMATION.search(chat.get("title") or ""):
                grace = 900
            if now - last < grace:
                continue
            try:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    report["cursor"] = previous
                    break
                report["probed"] += 1
                page = orca_runtime.call(
                    "agentSession.history",
                    {"sessionId": key, "direction": "tail", "limit": 1},
                    timeout=min(CHAT_RPC_TIMEOUT, remaining),
                )["page"]
                if page.get("working") is not False or page.get("queuedMessages") or page.get("actionablePromptIds"):
                    continue
                remaining = deadline - time.monotonic()
                if not dry_run and remaining <= 0:
                    report["cursor"] = previous
                    break
                report["candidates"].append(key)
                if not dry_run:
                    result = orca_runtime.call(
                        "agentSession.close", {"sessionId": key}, timeout=min(CHAT_RPC_TIMEOUT, remaining)
                    )
                    if result is False or isinstance(result, dict) and result.get("ok") is False:
                        raise RuntimeError("Chat close rejected")
                    with db:
                        db.execute("INSERT OR REPLACE INTO closed_orca_chats VALUES (?,?)", (key, last))
                    report["closed"].append(key)
            except (OSError, KeyError, RuntimeError, ValueError) as exc:
                report["errors"][key] = type(exc).__name__
        if not dry_run:
            with db:
                if report["cursor"] is None:
                    db.execute("DELETE FROM reaper_chat_cursor WHERE slot=1")
                else:
                    db.execute("INSERT OR REPLACE INTO reaper_chat_cursor VALUES (1,?)", (report["cursor"],))
    return report


def reap(private_dir=PRIVATE, dry_run=True, max_workers=20, max_chats=30):
    report = {"dry_run": dry_run, "errors": {}}
    now = time.time()
    try:
        bridge = Bridge(private_dir, now)
    except (OSError, ValueError, sqlite3.Error) as exc:
        report["errors"]["bridge"] = type(exc).__name__
        return report
    for name, fn, limit in (("workers", _reap_workers, max_workers), ("chats", _reap_chats, max_chats)):
        try:
            report[name] = fn(private_dir, dry_run, limit, now, bridge)
        except Exception as exc:
            report["errors"][name] = type(exc).__name__
            report[name] = {"scanned": 0, "candidates": [], "errors": {name: type(exc).__name__}}
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--apply", action="store_true")
    parser.add_argument("--max-workers", type=int, default=20)
    parser.add_argument("--max-chats", type=int, default=30)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    print(
        json.dumps(
            reap(dry_run=not args.apply, max_workers=args.max_workers, max_chats=args.max_chats),
            ensure_ascii=False,
            indent=None if args.json else 2,
        )
    )
