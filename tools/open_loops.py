"""Owner-scoped follow-ups. Time values are Unix seconds, in Asia/Shanghai."""

import hashlib
import json
import math
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

if __package__:
    from . import patrol_engine
    from .sqlite_utils import connect
else:
    import patrol_engine
    from sqlite_utils import connect


TZ = ZoneInfo("Asia/Shanghai")
SCHEMA = """
CREATE TABLE IF NOT EXISTS open_loops (
 loop_id TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('waiting_reply','my_promise')),
 chat_id TEXT NOT NULL, chat_name TEXT NOT NULL, target_person TEXT NOT NULL,
 topic_summary TEXT NOT NULL, source_message_id TEXT NOT NULL, created_at REAL NOT NULL,
 remind_at REAL NOT NULL, urgency TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('open','replied','nudged','closed','expired')),
 context_json TEXT NOT NULL, updated_at REAL NOT NULL,
 next_check_at REAL GENERATED ALWAYS AS (remind_at) VIRTUAL);
CREATE TABLE IF NOT EXISTS focus_shield (
 scope TEXT PRIMARY KEY, until_ts REAL NOT NULL, reason TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS focus_shield_events (
 sequence INTEGER PRIMARY KEY, scope TEXT NOT NULL, event_id BLOB, payload TEXT NOT NULL, UNIQUE(scope, event_id));
CREATE TABLE IF NOT EXISTS loop_outbox (event_id TEXT PRIMARY KEY, payload TEXT NOT NULL);
"""


def _focus_event_id(notice):
    key = notice.get("event_id")
    if not key:
        return None  # SQLite permits multiple anonymous notices in the unique index.
    if isinstance(key, (list, dict)) or (isinstance(key, int) and not -(2**63) <= key < 2**63):
        return json.dumps(key, sort_keys=True).encode()
    return key


def _ensure_schema(conn):
    if conn.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name='open_loops_due'").fetchone():
        return
    # Competing first opens can make the journal-mode switch return BUSY immediately.
    deadline = time.monotonic() + 5
    while True:
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            break
        except sqlite3.OperationalError as exc:
            if str(exc) != "database is locked" or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)
    # Install the schema and move any existing queue in one writer transaction.
    conn.executescript("BEGIN IMMEDIATE;" + SCHEMA)
    with conn:
        if "next_check_at" not in {row["name"] for row in conn.execute("PRAGMA table_xinfo(open_loops)")}:
            conn.execute("ALTER TABLE open_loops ADD COLUMN next_check_at REAL GENERATED ALWAYS AS (remind_at) VIRTUAL")
        if "held_events_json" in {row["name"] for row in conn.execute("PRAGMA table_info(focus_shield)")}:
            for scope, held in conn.execute("SELECT scope,held_events_json FROM focus_shield"):
                conn.executemany(
                    "INSERT INTO focus_shield_events(scope,event_id,payload) VALUES (?,?,?)",
                    ((scope, _focus_event_id(event), json.dumps(event)) for event in json.loads(held)),
                )
            conn.execute("ALTER TABLE focus_shield DROP COLUMN held_events_json")
        conn.execute("DROP INDEX IF EXISTS open_loops_status")
        conn.execute("""CREATE INDEX IF NOT EXISTS open_loops_history ON open_loops(updated_at,loop_id)
                        WHERE status IN ('closed','replied','expired')""")
        conn.execute("""CREATE INDEX IF NOT EXISTS open_loops_due ON open_loops(next_check_at,loop_id)
                        WHERE status IN ('open','nudged')""")


@contextmanager
def _connection(db):
    if db != ":memory:":
        Path(db).parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with closing(connect(db, isolation_level=None, timeout=5)) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA synchronous=NORMAL")
        _ensure_schema(conn)
        yield conn


def all_nudged(db, loop_ids):
    with _connection(db) as conn:
        return bool(
            conn.execute(
                """SELECT NOT EXISTS (
            SELECT 1 FROM json_each(?) AS requested LEFT JOIN open_loops ON loop_id=requested.value
            WHERE status IS NOT 'nudged')""",
                (json.dumps(list(loop_ids)),),
            ).fetchone()[0]
        )


@contextmanager
def _write(conn):
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _now(now):
    return time.time() if now is None else float(now)


def _quiet_end(ts):
    local = datetime.fromtimestamp(ts, TZ)
    minutes = local.hour * 60 + local.minute
    if minutes >= 1410:
        local += timedelta(days=1)
    elif minutes >= 510:
        return ts
    return local.replace(hour=8, minute=45, second=0, microsecond=0).timestamp()


def estimate_remind_at(summary, *, target_person="", deadline_ts=None, urgency=None, now=None, llm_fn=None):
    start = _now(now)
    urgent = urgency in ("p0", "p1", "high") or re.search("会前|今天|明早|马上|尽快|紧急", summary)
    senior = re.search("导师|老师|领导|合作方|企业|总监|advisor|partner", target_person)
    if urgent:
        low, high, hours = 2, 4, 2 if re.search("马上|会前", summary) else 3
    elif senior:
        low, high, hours = 24, 48, 48 if re.search("评审|方案|合同", summary) else 24
    elif re.search("学生|助教|student", target_person):
        low, high, hours = 8, 24, 20 if re.search("报告|实验|作业", summary) else 8
    else:
        low, high, hours = 4, 36, 16
    if llm_fn:
        try:
            estimate = float(
                llm_fn(
                    dict(
                        summary=summary,
                        target_person=target_person,
                        deadline_ts=deadline_ts,
                        urgency=urgency,
                        now=start,
                    )
                )
            )
            if math.isfinite(estimate):
                hours = min(high, max(low, estimate))
        except Exception:
            pass
    candidate = start + hours * 3600
    if senior and not urgent:
        day = datetime.fromtimestamp(start, TZ)
        remaining = hours
        while remaining >= 24:
            day += timedelta(days=1)
            while day.weekday() >= 5:
                day += timedelta(days=1)
            remaining -= 24
        day += timedelta(hours=remaining)
        while day.weekday() >= 5:
            day += timedelta(days=1)
        candidate = day.timestamp()
    if deadline_ts is not None:
        span = float(deadline_ts) - start
        buffer = max(4 * 3600, span * 0.30)
        latest = start + max(0, span - buffer)
        candidate = min(candidate, latest)
        if _quiet_end(candidate) > deadline_ts and _quiet_end(start) == start:
            return start
    return _quiet_end(candidate)


def detect_owner_promise(text, *, now=None):
    for clause in re.split(r"[。！!\n]", text):
        if re.search(r"[?？]|[吗么]|能不能|可不可以|要不要|是不是|是否|我(?:没|不)|不用我|你能|你帮", clause):
            continue
        match = re.search(
            r"(?:我(?:来|会|先|负责|帮你|给你)?|(?:今天|明天|周[一二三四五六日天]|晚点|稍后))"
            r"[^，；：:]{0,16}?(?:发给|发你|发|改好|改完|交付|提交|问一下|问问|联系|整理|反馈)",
            clause,
        )
        if match and not re.search(
            r"已经|昨天|发过|发了|过了|他说|她说|你说|[「“]|你(?:明天|今天|晚点)|能否|可否|行不行", clause
        ):
            deadline = None
            local = datetime.fromtimestamp(_now(now), TZ)
            weekday = re.search("周([一二三四五六日天])", clause)
            if weekday or re.search("明天|明早|今天", clause):
                days = int(bool(re.search("明天|明早", clause)))
                if weekday:
                    weekday_index = "一二三四五六日".index(weekday[1].replace("天", "日"))
                    days = (weekday_index - local.weekday()) % 7
                deadline = (
                    (local + timedelta(days=days))
                    .replace(hour=12 if re.search("上午|明早", clause) else 18, minute=0, second=0, microsecond=0)
                    .timestamp()
                )
            return dict(kind="my_promise", topic_summary=clause.strip(), deadline_ts=deadline)
    return None


def add_loop(
    db,
    *,
    kind,
    chat_id,
    source_message_id,
    topic_summary,
    target_person="",
    chat_name="",
    urgency="normal",
    context=None,
    deadline_ts=None,
    remind_at=None,
    now=None,
    allow_excluded=False,
):
    if not all((chat_id, source_message_id, topic_summary.strip())):
        raise ValueError("chat_id, source_message_id and topic_summary required")
    ctx = context if isinstance(context, dict) else {}
    if not allow_excluded and patrol_engine.is_excluded_chat(
        chat_id,
        chat_name,
        chat_type=ctx.get("chat_type"),
        chat_mode=ctx.get("chat_mode"),
        p2p_target_type=ctx.get("p2p_target_type"),
        p2p_target_id=ctx.get("p2p_target_id"),
        sender_id=ctx.get("sender_id"),
        sender_type=ctx.get("sender_type"),
        is_bot=ctx.get("is_bot"),
        reason=ctx.get("reason"),
    ):
        return None
    stamp = _now(now)
    identity = json.dumps([kind, chat_id, source_message_id, target_person, topic_summary.strip()], ensure_ascii=False)
    loop_id = hashlib.sha256(identity.encode()).hexdigest()
    if remind_at is None:
        remind_at = estimate_remind_at(
            topic_summary, target_person=target_person, deadline_ts=deadline_ts, now=stamp, urgency=urgency
        )
    with _connection(db) as conn:
        conn.execute(
            "INSERT INTO open_loops VALUES (?,?,?,?,?,?,?,?,?,?, 'open',?,?) ON CONFLICT(loop_id) DO NOTHING",
            (
                loop_id,
                kind,
                chat_id,
                chat_name,
                target_person,
                topic_summary,
                source_message_id,
                stamp,
                remind_at,
                urgency,
                json.dumps(context or {}, ensure_ascii=False),
                stamp,
            ),
        )
    return loop_id


def evaluate_loops(db, *, brain_query_fn, now=None, loop_ids=None):
    stamp = _now(now)
    actions = []
    with _connection(db) as conn:
        selection = "SELECT * FROM open_loops WHERE status IN ('open','nudged')"
        params = ()
        if loop_ids is not None:
            selection += " AND loop_id IN (SELECT value FROM json_each(?))"
            params = (json.dumps(list(loop_ids)),)
        rows = conn.execute(selection + " ORDER BY created_at, loop_id", params).fetchall()
        for row in rows:
            loop = dict(row)
            try:
                ctx = json.loads(loop.get("context_json") or "{}")
            except (TypeError, ValueError):
                ctx = {}
            if not (isinstance(ctx, dict) and ctx.get("explicit_watch") is True) and patrol_engine.is_excluded_chat(
                loop.get("chat_id"), loop.get("chat_name")
            ):
                continue
            try:
                evidence = brain_query_fn(loop)
            except (OSError, TimeoutError):
                continue
            if not isinstance(evidence, dict) or evidence.get("available", True) is not True:
                continue
            promise = loop["kind"] == "my_promise"
            resolved = evidence.get("fulfilled" if promise else "replied")
            if not isinstance(resolved, bool):
                continue
            if resolved:
                status = "closed" if promise else "replied"
                action = None if promise else "light_notify"
            elif row["status"] == "open" and stamp >= row["remind_at"]:
                status = "nudged"
                action = "promise_nudge" if promise else "overdue_draft_card"
            else:
                continue
            event_id = row["loop_id"] + ":" + status
            payload = dict(
                event_id=event_id,
                loop_id=row["loop_id"],
                action=action,
                topic_summary=row["topic_summary"],
                chat_id=row["chat_id"],
                source_message_id=row["source_message_id"],
                target_person=row["target_person"],
                summary=evidence.get("summary", ""),
                destination="owner_dm",
                format="text",
            )
            if action == "overdue_draft_card":
                payload.update(
                    destination="inbox", format="draft_card", buttons=["📤 直接发出", "✏️ 原地改字", "📋 复制纯文本"]
                )
            with _write(conn):
                if resolved:
                    changed = conn.execute(
                        """UPDATE open_loops SET status=?,updated_at=MAX(updated_at,?)
                        WHERE loop_id=? AND status IN ('open','nudged')""",
                        (status, stamp, row["loop_id"]),
                    ).rowcount
                else:
                    changed = conn.execute(
                        """UPDATE open_loops SET status=?,updated_at=?
                        WHERE loop_id=? AND status='open'""",
                        (status, stamp, row["loop_id"]),
                    ).rowcount
                if changed and resolved:
                    conn.execute("DELETE FROM loop_outbox WHERE event_id=?", (row["loop_id"] + ":nudged",))
                if changed and action:
                    conn.execute("INSERT INTO loop_outbox VALUES (?,?)", (event_id, json.dumps(payload)))
                    actions.append(payload)
    return actions


def pending_actions(db):
    with _connection(db) as conn:
        return [json.loads(row[0]) for row in conn.execute("SELECT payload FROM loop_outbox ORDER BY rowid")]


def acknowledge_action(db, event_id):
    with _connection(db) as conn:
        conn.execute("DELETE FROM loop_outbox WHERE event_id=?", (event_id,))


def set_focus_shield(db, *, scope="owner", until_ts, reason=""):
    with _connection(db) as conn:
        conn.execute(
            "INSERT INTO focus_shield(scope,until_ts,reason) VALUES (?,?,?) ON CONFLICT(scope) DO UPDATE SET "
            "until_ts=excluded.until_ts,reason=excluded.reason",
            (scope, until_ts, reason),
        )


def handle_focus_command(db, text, *, scope="owner", now=None):
    match = re.fullmatch(r"/focus(?:\s+([1-9]\d{0,3})(m|min|分钟|h|小时)?(?:\s+(.+))?)?", text.strip())
    if not match:
        raise ValueError("用法：/focus 45m 写论文")
    minutes = int(match[1] or 60) * (60 if match[2] in ("h", "小时") else 1)
    until = _now(now) + minutes * 60
    set_focus_shield(db, scope=scope, until_ts=until, reason=match[3] or "")
    return dict(scope=scope, until_ts=until, reason=match[3] or "")


def is_focus_active(db, *, scope="owner", now=None):
    with _connection(db) as conn:
        return bool(
            conn.execute("SELECT 1 FROM focus_shield WHERE scope=? AND until_ts>?", (scope, _now(now))).fetchone()
        )


def enqueue_held_notice(db, notice, *, scope="owner", now=None, urgent_whitelist=()):
    if notice.get("priority") == "p0" or notice.get("event_type") in urgent_whitelist:
        return False
    with _connection(db) as conn, _write(conn):
        row = conn.execute("SELECT 1 FROM focus_shield WHERE scope=? AND until_ts>?", (scope, _now(now))).fetchone()
        if not row:
            return False
        conn.execute(
            """INSERT INTO focus_shield_events(scope,event_id,payload) VALUES (?,?,?)
                        ON CONFLICT(scope,event_id) DO NOTHING""",
            (scope, _focus_event_id(notice), json.dumps(notice)),
        )
        return True


def flush_expired_focus(db, *, now=None):
    digests = []
    with _connection(db) as conn, _write(conn):
        stamp = _now(now)
        for row in conn.execute("SELECT * FROM focus_shield WHERE until_ts<=? ORDER BY scope", (stamp,)):
            events = [
                json.loads(data[0])
                for data in conn.execute(
                    "SELECT payload FROM focus_shield_events WHERE scope=? ORDER BY sequence", (row["scope"],)
                )
            ]
            if events:
                identity = json.dumps([row["scope"], row["until_ts"], events], sort_keys=True)
                digest = dict(
                    event_id="focus:" + hashlib.sha256(identity.encode()).hexdigest(),
                    action="focus_digest",
                    scope=row["scope"],
                    events=events,
                    summary="\n".join(
                        str(event.get("summary") or event.get("title") or event.get("action", "提醒"))
                        for event in events
                    ),
                )
                conn.execute("INSERT OR IGNORE INTO loop_outbox VALUES (?,?)", (digest["event_id"], json.dumps(digest)))
                conn.execute("DELETE FROM focus_shield_events WHERE scope=?", (row["scope"],))
                digests.append(digest)
        conn.execute("DELETE FROM focus_shield WHERE until_ts<=?", (stamp,))
    return digests
