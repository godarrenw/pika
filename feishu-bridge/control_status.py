"""Bounded, read-only sources for the owner's Feishu status card."""

from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
from functools import partial
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import threading
import time

import fastpath
import orca_runtime
from tools import health_watchdog


_pool = ThreadPoolExecutor(max_workers=10, thread_name_prefix="control-status")
_guard = threading.Lock()
_jobs = {}
_STATUS_BUDGET = 0.28
_ITEM_STATES = {"needs_you": "待你确认", "in_progress": "进行中", "waiting": "等待中", "planned": "已计划"}
_QUOTA_NAMES = {"codex": "Codex", "deepseek": "DeepSeek", "opencode-go": "OpenCode"}
_QUOTA_WINDOWS = {"5 hours": "5小时", "7 days": "7天", "Month": "月度"}
_AGY_CACHE_TTL = 180.0
_AGY_STALE_TTL = 900.0
_AGY_RETRY_COOLDOWN = 30.0
_AGY_TIMEOUT = 6.0
_AGY_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
_AGY_LINE_RE = re.compile(
    r"^\s*(?P<group>[A-Za-z0-9 &/+_-]+?)(?:\t|\s{2,})"
    r"(?P<window>Five Hour Limit Remaining|Weekly Limit Remaining)(?:\t|\s+)"
    r"(?P<pct>\d{1,3})%(?=\s|$)",
    re.IGNORECASE,
)
_agy_guard = threading.Lock()
_agy_cache = {"lines": None, "fetched_at": 0.0, "last_attempt": float("-inf")}
_agy_inflight = None


def display_text(text, limit):
    if not isinstance(text, str):
        return ""
    return fastpath._display_text(text, limit)


def _orca(executable, *args):
    def load():
        reply = subprocess.run(
            [executable, "bot", *args, "--bot", "pika", "--environment", "local", "--json"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=max(0, deadline - time.monotonic()),
            check=True,
        )
        payload = json.loads(reply.stdout)
        if payload.get("ok") is not True or not isinstance(payload["result"]["items"], list):
            raise ValueError("invalid Orca snapshot")
        return payload["result"]["items"]

    deadline = time.monotonic() + 1.5
    return orca_runtime.snapshots.read(("pika", "local", executable, "control", *args), deadline, load)


def _items(executable):
    items = []
    for row in _orca(executable, "item", "list", "--limit", "5"):
        state = _ITEM_STATES.get(row.get("status"))
        if state:
            due = str(row.get("dueAt") or row.get("due_at") or "")
            if re.fullmatch(r"\d{4}-\d\d-\d\d(?:T\S+)?", due):
                state += " · " + due[5:10] + " 截止"
            items.append((display_text(row.get("title"), 24) or "事项", state))
    return items[:5]


def _tasks(executable):
    return sum(row.get("state") == "working" for row in _orca(executable, "work", "list"))


def _reader(path):
    conn = sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=0.04)
    deadline = time.monotonic() + 0.07
    conn.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
    return closing(conn)


def group_names(path, chat_ids):
    keys = tuple(key for chat in chat_ids for key in (chat, "chat:" + chat))
    if not keys:
        return {}
    placeholders = ",".join("?" for _ in keys)
    try:
        with _reader(path) as db:
            rows = db.execute(
                f"""SELECT id,name FROM entity WHERE type='chat'
                AND id IN ({placeholders}) AND name IS NOT NULL""",
                keys,
            ).fetchall()
    except (OSError, sqlite3.Error):
        return {}
    return {key.removeprefix("chat:"): name for key, raw in rows if (name := display_text(raw, 16))}


def _has_table(db, table):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def _loops(path):
    if not path.exists():
        return {"summaries": []}
    with _reader(path) as db:
        if not _has_table(db, "open_loops"):
            return {"summaries": []}
        counts = dict(
            db.execute("""SELECT kind,count(*) FROM open_loops
            WHERE status IN ('open','nudged') GROUP BY kind""")
        )
        people = db.execute("""SELECT count(DISTINCT nullif(trim(target_person),''))
            FROM open_loops WHERE status IN ('open','nudged') AND kind='waiting_reply'""").fetchone()[0]
        summaries = [
            display_text(row[0], 24) or "跟进事项"
            for row in db.execute(
                """SELECT topic_summary FROM open_loops WHERE status IN ('open','nudged')
            ORDER BY CASE urgency WHEN 'p0' THEN 0 WHEN 'p1' THEN 1 WHEN 'high' THEN 1 ELSE 2 END,
            remind_at ASC, updated_at DESC LIMIT 1"""
            )
        ]
    return {**counts, "people": people, "summaries": summaries}


def _focus(path):
    if not path.exists():
        return 0
    with _reader(path) as db:
        if not _has_table(db, "focus_shield"):
            return 0
        row = db.execute(
            "SELECT until_ts FROM focus_shield WHERE scope='owner' AND until_ts>?", (time.time(),)
        ).fetchone()
    return row[0] if row else 0


def _inbox(path):
    if not path.exists():
        return {"count": 0, "titles": []}
    with _reader(path) as db:
        if not _has_table(db, "inbox_cards"):
            return {"count": 0, "titles": []}
        count = db.execute("SELECT count(*) FROM inbox_cards WHERE status='active'").fetchone()[0]
        titles = [
            display_text(row[0], 36) or "待办"
            for row in db.execute(
                "SELECT title FROM inbox_cards WHERE status='active' ORDER BY updated_at DESC LIMIT 3"
            )
        ]
    return {"count": count, "titles": titles}


def _json_file(path):
    with path.open(encoding="utf-8") as file:
        payload = json.loads(file.read(512 * 1024 + 1))
    if not isinstance(payload, dict):
        raise ValueError("invalid status file")
    return payload


def _heartbeat(path, stamp_key, stale_after, ready):
    payload = _json_file(path)
    stamp = health_watchdog.timestamp(payload.get(stamp_key))
    if stamp is None or time.time() - stamp >= stale_after:
        return "心跳过期"
    return "正常" if ready(payload) else "需检查"


def _bridge_ready(payload):
    return all(
        key in payload.get("ready_keys", ()) and key not in payload.get("warnings", ())
        for key in health_watchdog.SUBSCRIPTIONS
    )


def _bridge_health(path):
    payload = _json_file(path)
    stamp = health_watchdog.timestamp(payload.get("pump_heartbeat_ts"))
    if stamp is None or time.time() - stamp >= health_watchdog.BRIDGE_PUMP_STALE:
        return "心跳过期", ""
    transport = {"native": "原生WS", "cli": "CLI"}.get(payload.get("event_transport"), "")
    return ("正常" if _bridge_ready(payload) else "需检查"), transport


def _agy_executable():
    found = shutil.which("agy")
    if found:
        return found
    candidate = Path.home() / ".local" / "bin" / "agy"
    if candidate.is_file() and os.access(candidate, os.X_OK):
        return str(candidate)
    return None


def _normalize_agy_group(raw_group):
    lowered = raw_group.strip().lower()
    if "gemini" in lowered:
        return "Gemini"
    if "claude" in lowered or "gpt" in lowered:
        return "Claude/GPT"
    return display_text(raw_group, 16) or "Models"


def parse_agy_usage(text):
    """Parse `agy usage` CLI output into compact display lines."""
    if not isinstance(text, str) or not text.strip():
        return []
    cleaned = _AGY_ANSI_RE.sub("", text)
    groups = {}
    for line in cleaned.splitlines():
        match = _AGY_LINE_RE.match(line)
        if not match:
            continue
        pct = int(match.group("pct"))
        if not 0 <= pct <= 100:
            continue
        group = _normalize_agy_group(match.group("group"))
        window_key = "5h" if match.group("window").lower().startswith("five hour") else "7d"
        groups.setdefault(group, {})[window_key] = pct
    lines = []
    for group, windows in groups.items():
        parts = []
        if "5h" in windows:
            parts.append(f"5小时 {windows['5h']}%")
        if "7d" in windows:
            parts.append(f"7天 {windows['7d']}%")
        if parts:
            lines.append(f"Antigravity · {group} {' / '.join(parts)}")
    return lines


def _run_agy_usage(executable):
    reply = subprocess.run(
        [executable, "usage"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=_AGY_TIMEOUT,
        check=True,
    )
    return parse_agy_usage(reply.stdout)


def _refresh_agy_cache(executable):
    global _agy_inflight
    try:
        lines = _run_agy_usage(executable)
        now = time.monotonic()
        with _agy_guard:
            _agy_cache["lines"] = lines
            _agy_cache["fetched_at"] = now
            _agy_cache["last_attempt"] = now
    except (OSError, subprocess.SubprocessError, ValueError):
        now = time.monotonic()
        with _agy_guard:
            _agy_cache["last_attempt"] = now
    finally:
        with _agy_guard:
            _agy_inflight = None


def _antigravity_quotas(*, wait_budget=0.0):
    global _agy_inflight
    now = time.monotonic()
    executable = _agy_executable()
    with _agy_guard:
        cached = _agy_cache["lines"]
        fetched_at = _agy_cache["fetched_at"]
        last_attempt = _agy_cache["last_attempt"]
        if cached is not None and (now - fetched_at) < _AGY_CACHE_TTL:
            return list(cached)
        stale = list(cached) if (cached is not None and (now - fetched_at) < _AGY_STALE_TTL) else []
        fut = _agy_inflight
        if fut is None and executable and (now - last_attempt) >= _AGY_RETRY_COOLDOWN:
            _agy_cache["last_attempt"] = now
            fut = _pool.submit(_refresh_agy_cache, executable)
            _agy_inflight = fut
    if wait_budget > 0 and fut is not None:
        done, _ = wait((fut,), timeout=wait_budget)
        if fut in done:
            with _agy_guard:
                refreshed = _agy_cache["lines"]
                if refreshed is not None:
                    return list(refreshed)
    return stale


def _file_quotas(path):
    if not path.exists():
        return []
    overview = {}
    for entry in _json_file(path).values():
        if not isinstance(entry, dict) or not isinstance(entry.get("quota"), dict):
            continue
        quota = entry["quota"]
        provider = quota.get("provider")
        if not isinstance(provider, str) or provider not in _QUOTA_NAMES:
            continue
        balance = quota.get("balance")
        if provider == "deepseek":
            if isinstance(balance, str) and re.fullmatch(r"[$¥￥]?\d{1,9}(?:\.\d{1,6})?(?: [A-Z]{3})?", balance):
                overview.setdefault(provider, []).append(balance)
            continue
        windows = []
        for window in quota.get("windows") or ():
            if not isinstance(window, dict):
                continue
            name, used = window.get("name"), window.get("used")
            if isinstance(name, str) and name in _QUOTA_WINDOWS and type(used) in (int, float) and 0 <= used <= 100:
                windows.append(f"{_QUOTA_WINDOWS[name]} {100 - used:.0f}%")
        if windows:
            overview.setdefault(provider, []).append(" / ".join(windows))
    return [
        f"{label} · {'、'.join(dict.fromkeys(overview[provider]))}"
        for provider, label in _QUOTA_NAMES.items()
        if provider in overview
    ]


def _quotas(path):
    lines = []
    try:
        lines.extend(_file_quotas(path))
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        pass
    lines.extend(_antigravity_quotas(wait_budget=0.18))
    return lines


def collect(*, bridge_path, private, loops_path, inbox_path, quota_path, orca):
    sources = {
        "items": partial(_items, orca),
        "running": partial(_tasks, orca),
        "loops": partial(_loops, loops_path),
        "focus": partial(_focus, loops_path),
        "inbox": partial(_inbox, inbox_path),
        "bridge": partial(_bridge_health, private / "bridge_health.json"),
        "sentinel": partial(
            _heartbeat,
            private / "sentinel.heartbeat",
            "ts",
            health_watchdog.SENTINEL_HEARTBEAT_STALE,
            lambda payload: payload.get("last_scan_ok") is True,
        ),
        "quotas": partial(_quotas, quota_path),
    }
    if bridge_path:

        def local_running():
            with _reader(bridge_path) as db:
                return db.execute("SELECT count(*) FROM inbox WHERE state='claimed'").fetchone()[0]

        sources["bridge_running"] = local_running

    jobs = {}
    keys = {}
    with _guard:
        for name, read in sources.items():
            key = (private, name, orca) if name in ("items", "running") else (private, name)
            keys[name] = key
            if key not in _jobs:
                _jobs[key] = _pool.submit(read)
            jobs[name] = _jobs[key]
    done, _ = wait(jobs.values(), timeout=_STATUS_BUDGET)
    snapshot = {"pending": set()}
    for name, job in jobs.items():
        if job not in done:
            snapshot["pending"].add(name)
            continue
        try:
            snapshot[name] = job.result()
            if name == "bridge":
                snapshot[name], snapshot["bridge_transport"] = snapshot[name]
        except (OSError, ValueError, TypeError, KeyError, AttributeError, sqlite3.Error, subprocess.SubprocessError):
            snapshot[name] = None
        finally:
            with _guard:
                key = keys[name]
                if _jobs.get(key) is job:
                    del _jobs[key]
    return snapshot
