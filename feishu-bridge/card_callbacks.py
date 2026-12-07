"""Validate Feishu card actions and route their updates and follow-up work."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import contextlib
import hashlib
import json
from functools import partial
import re
import secrets
import sqlite3
import subprocess
import sys
import threading
import time

from tools import pika_observability, sqlite_utils


_ACK_SECONDS = 0.045
_CARD_BUSY = {"toast": {"type": "warning", "content": "暂时无法处理，请稍后重试"}}
_PROGRESS_BUSY = {"toast": {"type": "info", "content": "本任务正在处理上一次操作，请稍后再试"}}
_PROGRESS_STOP_ACK = {"toast": {"type": "info", "content": "正在停止本任务"}}
_OPERATION_LEASE_SECONDS = 300
_SQLITE_BUSY_CODES = (
    getattr(sqlite3, "SQLITE_BUSY", 5),
    getattr(sqlite3, "SQLITE_LOCKED", 6),
    getattr(sqlite3, "SQLITE_INTERRUPT", 9),
)
_connections = threading.local()
_ack_logs = ThreadPoolExecutor(max_workers=1, thread_name_prefix="card-ack-log")
_ack_log_slots = threading.BoundedSemaphore(64)


class CardAckExpired(TimeoutError):
    pass


class ProgressBusy(RuntimeError):
    pass


def _connect_existing(path, timeout):
    db = sqlite_utils.connect(path.absolute().as_uri() + "?mode=rw", uri=True, timeout=timeout, check_same_thread=False)
    try:
        db.execute("PRAGMA synchronous=FULL")
    except BaseException:
        db.close()
        raise
    return db


class _ThreadConnection:
    def __init__(self, key, db):
        self.key = key
        self.db = db

    def __del__(self):
        # Thread-local teardown can run on the thread collecting the worker.
        self.db.close()


def _cached_db(kind, path, open_db):
    # Keep at most one connection per use on each caller/worker thread.
    identity = path.stat()
    key = (path, identity.st_dev, identity.st_ino)
    cached = getattr(_connections, kind, None)
    if cached is None or key != cached.key:
        cached = _ThreadConnection(key, open_db())
        setattr(_connections, kind, cached)
    return cached.db


@contextlib.contextmanager
def _ack_budget(db, deadline):
    timeout = db.execute("PRAGMA busy_timeout").fetchone()[0]
    db.execute("PRAGMA busy_timeout=0")
    db.set_progress_handler(lambda: time.monotonic() >= deadline, 256)
    try:
        _check_ack_deadline(deadline)
        if not db.in_transaction:
            db.execute("PRAGMA synchronous=FULL")
        yield db
    finally:
        db.set_progress_handler(None, 0)
        db.execute(f"PRAGMA busy_timeout={timeout}")


def _check_ack_deadline(deadline):
    if time.monotonic() >= deadline:
        raise CardAckExpired("card ACK deadline expired")


def is_ack_busy(exc):
    reason = getattr(exc, "sqlite_errorcode", 0) & 0xFF
    return reason in _SQLITE_BUSY_CODES or any(word in str(exc).lower() for word in ("locked", "busy", "interrupted"))


def flush_ack_logs(timeout=5.0):
    """Wait for the single log worker to finish previously queued writes."""
    _ack_logs.submit(lambda: None).result(timeout=timeout)


def _log_ack(bridge, event, trace_id, elapsed_ms, outcome, error_type):
    # Structured logging can wait on a file lock, so keep it off the ACK thread.
    if not _ack_log_slots.acquire(blocking=False):
        return
    private = bridge.PRIVATE

    def record():
        try:
            if not private.exists():
                return
            log = pika_observability.Observability("card-callbacks", private_dir=private)
            event_fields = event if isinstance(event, dict) else {}
            log.emit(
                "card.ack",
                outcome=outcome,
                trace_id=trace_id,
                event_id=event_fields.get("event_id"),
                message_id=event_fields.get("message_id"),
                duration_ms=elapsed_ms,
                inputs={"error_type": error_type},
            )
        except OSError:
            return

    try:
        _ack_logs.submit(record).add_done_callback(lambda _: _ack_log_slots.release())
    except RuntimeError:
        _ack_log_slots.release()


def collect_live_status(bridge, db):
    db_file = db.execute("PRAGMA database_list").fetchone()[2]
    return bridge.control_status.collect(
        bridge_path=Path(db_file) if db_file else None,
        private=bridge.PRIVATE,
        loops_path=bridge.inbox_cards.LOOPS_DB,
        inbox_path=bridge.inbox_cards.DEFAULT_DB,
        quota_path=Path.home() / ".config/magpie/quotas.json",
        orca=bridge.windows.ORCA,
    )


def recent_control_memories(bridge, path, limit):
    dated = re.compile(r"^\s*-\s*(\d{4}-\d{2}-\d{2})\s+(.+)")
    try:
        with path.open(encoding="utf-8") as file:
            entries = [match.groups() for line in file if (match := dated.match(line))]
    except (OSError, ValueError):
        return []
    memories = []
    for _, entry in sorted(entries, key=lambda item: item[0], reverse=True):
        entry = entry.split(" · from:", 1)[0]
        text = bridge.control_status.display_text(bridge.strip_markdown_for_plain_text(entry), 37)
        lead = re.split(r"[。；]", text, maxsplit=1)[0]
        if 12 <= len(lead) <= 36:
            text = lead
        if text:
            memories.append(text if len(text) <= 36 else text[:35].rstrip() + "…")
        if len(memories) == limit:
            break
    return memories


def control_tasks(bridge, db, event, *, ticket=None):
    bridge.conversation.schema(db)
    placeholders = ",".join("?" for _ in bridge.CONTROL_ACTIVE_STATES)
    params = [*bridge.CONTROL_ACTIVE_STATES, event.get("message_id", "")]
    query = f"""SELECT i.ticket,i.event,w.question FROM inbox i LEFT JOIN work w USING(ticket)
        WHERE i.state IN ({placeholders}) AND i.mid!=? AND json_extract(i.event,'$._control_mid') IS NULL"""
    if event["chat_type"] == "group":
        bridge.windows.schema(db)
        with contextlib.nullcontext() if db.in_transaction else db:
            scope, base, root = bridge.conversation.location(db, event, bridge.OWNER_SCOPE)
        query += """ AND json_extract(i.event,'$.chat_id')=?
            AND NOT EXISTS(SELECT 1 FROM private_tickets p WHERE p.ticket=i.ticket)
            AND (w.scope=? OR (w.scope=? AND i.mid=?) OR
                (w.scope IS NULL AND COALESCE(NULLIF(json_extract(i.event,'$.root_id'), ''),
                NULLIF(json_extract(i.event,'$.thread_id'), ''),'')=?))"""
        params.extend((event["chat_id"], scope, base, root, root))
    elif event["chat_id"] != bridge.OWNER_DM_CHAT:
        return []
    if ticket:
        query += " AND i.ticket=?"
        params.append(ticket)
    rows = [
        (target, json.loads(raw), question)
        for target, raw, question in db.execute(query + " ORDER BY i.rowid DESC", params)
    ]
    unknown = {
        source.get("chat_id")
        for _, source, _ in rows
        if source.get("chat_type") == "group"
        and isinstance(source.get("chat_id"), str)
        and not source.get("chat_name")
        and source["chat_id"] not in bridge.CONTROL_GROUP_LABELS
    }
    names = bridge.control_status.group_names(bridge.inbox_cards.BRAIN_META, unknown)
    tasks = []
    for target, source, question in rows:
        if source.get("chat_type") == "p2p":
            where = "私聊"
        else:
            chat = source.get("chat_id")
            where = (
                bridge.control_status.display_text(source.get("chat_name"), 16)
                or bridge.CONTROL_GROUP_LABELS.get(chat)
                or names.get(chat)
                or "群聊"
            )
        title = bridge.fastpath.short_task_title(question or source.get("content") or "", limit=16) or "任务"
        tasks.append(dict(ticket=target, where=where, title=title))
    return tasks


def control_model_context(bridge, db, event):
    bridge.windows.schema(db)
    bridge.conversation.schema(db)
    group = event["chat_type"] == "group"
    room = event["chat_type"] + "/" + event["chat_id"]
    with contextlib.nullcontext() if db.in_transaction else db:
        loc = bridge.conversation.location(db, event, bridge.OWNER_SCOPE)
    marker = bridge.windows._anchor(db, room, event, group=group)
    if group and not marker:
        row = db.execute(
            """SELECT r.marker FROM work w JOIN routes r USING(ticket) JOIN rooms USING(marker)
            WHERE rooms.room=? AND (w.scope=? OR (w.scope=? AND w.mid=?))
            AND NULLIF(rooms.session,'') IS NOT NULL
            AND NOT EXISTS(SELECT 1 FROM private_sessions p WHERE p.session=rooms.session)
            ORDER BY r.created DESC LIMIT 1""",
            (room, *loc),
        ).fetchone()
        marker = row[0] if row else None
    if not group and not marker:
        latest = bridge.windows.list_room_windows(db, room, limit=1)
        marker = latest[0]["marker"] if latest else None
    row = db.execute("SELECT session,title FROM rooms WHERE marker=?", (marker,)).fetchone() if marker else None
    session, raw_title = row if row else (None, "")
    scope = "本群当前话题" if group else "当前私聊话题"
    title = bridge.control_status.display_text((raw_title or "").removeprefix("飞书私聊 · "), 14)
    if title and title != "飞书私聊":
        scope += f"（{title}）"
    current = {}
    if session:
        try:
            current = bridge.telemetry._current_options(session, time.monotonic() + 0.12)
        except bridge.telemetry._READ_ERRORS:
            pass
    preferred = bridge.saved_model_preference(db, event, loc, marker)
    if not current:
        current = preferred or {}
    if not current and not session:
        current = {"model": bridge.windows.QUICK_MODEL, "effort": bridge.windows.QUICK_EFFORT}
    model = current.get("model") or ""
    effort = current.get("effort") or ""
    label = bridge.telemetry.MODEL_LABELS.get(model) or bridge.telemetry._safe_fallback_model_id(model)
    if label:
        label = label.removeprefix("Gemini 4 ")
        effort_label = bridge.CONTROL_EFFORT_LABELS.get(effort) or bridge.telemetry.EFFORT_LABELS.get(effort)
        if effort_label:
            label += " · " + effort_label
        if not session and not preferred:
            label += "（默认）"
    return scope, marker, model, effort, label or "待核对"


def control_view_card(bridge, db, event, intent, view=None):
    owner_private = (
        event["chat_type"] == "p2p" and event["chat_id"] == bridge.OWNER_DM_CHAT and event["sender_id"] == bridge.OWNER
    )
    if intent.command == "status" and not intent.needs_picker and owner_private:
        return bridge.control_cards.build_live_status_card(bridge.collect_live_status(db))
    if intent.command == "memory" and view and owner_private:
        count = 10 if view == "recent10" else 5
        memories = bridge.recent_control_memories(bridge.HOME / "MEMORY.md", count) if view != "skills" else []
        return bridge.control_cards.build_memory_skills_card(
            memories, bridge.MEMORY_SKILL_TIPS, view=view, memory_count=count
        )
    if intent.card_type == "panel":
        enabled = bridge.slash_router.FooterPreferences(bridge.PRIVATE / "footer.sqlite").enabled(
            "chat:" + event["chat_id"]
        )
        scope, _, _, _, label = bridge.control_model_context(db, event)
        quotas = bridge.control_status._quotas(Path.home() / ".config/magpie/quotas.json") if owner_private else None
        return bridge.control_cards.build_control_panel_card(
            footer_on=enabled,
            scope=scope + " · 其他群保持原设置",
            model=label,
            tasks=bridge.control_tasks(db, event),
            quotas=quotas,
            owner_private=owner_private,
        )
    if intent.card_type == "model_picker" and intent.command == "model":
        scope, marker, model, effort, _ = bridge.control_model_context(db, event)
        return bridge.control_cards.build_model_picker_card(model, scope=scope, marker=marker, effort=effort)
    if intent.card_type == "topics":
        bridge.windows.schema(db)
        rows = bridge.windows.list_chat_windows(db, event["chat_type"], event["chat_id"], limit=5)
        topics = []
        for item in rows:
            raw_title = (item.get("title") or "").removeprefix("飞书私聊 · ")
            label = bridge.control_status.display_text(raw_title, 28) or item["marker"][:8]
            if label and label not in topics:
                topics.append(label)
        return bridge.control_cards.build_command_picker_card(intent, topics=topics)
    return bridge.control_cards.build_command_picker_card(intent)


def replace_control_card(bridge, mid, card):
    return bridge.progress.replace_card(mid, json.dumps(card, ensure_ascii=False), bridge.lark, bridge.environment())


def remember_control_origin(bridge, db, mid, event):
    if not bridge.delivery.MESSAGE_ID.fullmatch(mid or ""):
        raise ValueError("缺少控制卡消息回执")
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS control_origins(mid TEXT PRIMARY KEY,event TEXT)")
        db.execute("INSERT OR REPLACE INTO control_origins VALUES (?,?)", (mid, json.dumps(event)))


def send_control_view(bridge, db, ticket, event, card):
    if event.get("_control_mid"):
        bridge.replace_control_card(event["_control_mid"], card)
        return
    mid, _ = bridge.post_card(event, card, bridge.progress.digest(ticket + "/picker"))
    bridge.remember_control_origin(db, mid, event)


def record_shortcut_history(bridge, db, event, command, summary, *, ticket=None):
    mid = event.get("message_id") or (f"shortcut:{ticket}" if ticket else "")
    if not mid:
        return
    bridge.conversation.schema(db)
    loc = bridge.conversation.location(db, dict(event, message_id=mid), bridge.OWNER_SCOPE)
    created = int(event.get("create_time") or (time.time_ns() // 1_000_000))
    question = (event.get("content") or f"/{command}").strip()[:3000]
    answer = f"[快路径 /{command}] {' '.join(str(summary or '').split())}"[:3000]
    db.execute("INSERT OR REPLACE INTO history VALUES (?,?,?,?,?)", (loc[0], mid, created, question, answer))


def complete_shortcut(bridge, db, ticket, *, event=None, command=None, summary=None):
    with db:
        db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (ticket,))
        if event is not None and command:
            bridge.record_shortcut_history(db, event, command, summary, ticket=ticket)
    bridge.schedule_typing_cleanup(db, ticket)


def refresh_control_atlas(bridge, mid):
    from tools import workspace_atlas

    started = time.monotonic()
    pending = False
    try:
        result = workspace_atlas.refresh_atlas(wait=12)
        updated, errors = len(result["updated"]), len(result["errors"])
        pending = result["pending"]
        text = f"索引已更新 {updated} 个来源" if updated else "暂未更新索引"
        if pending:
            text = "索引仍在后台刷新"
        elif errors:
            text += f"，{errors} 个来源读取失败"
        success = updated > 0 and not errors
    except Exception as exc:
        print("Feishu workspace index refresh:", type(exc).__name__, file=sys.stderr, flush=True)
        text, success = "工作区索引刷新失败", False
    elapsed = time.monotonic() - started
    try:
        bridge.replace_control_card(
            mid,
            bridge.control_cards.build_control_result_card(
                f"{text} · {elapsed:.1f} 秒", success=success, pending=pending
            ),
        )
    except Exception as exc:
        print("Feishu workspace index result:", type(exc).__name__, file=sys.stderr, flush=True)


def fresh_card_event(bridge, event, start):
    now = time.time_ns() // 1_000_000
    if not bridge.OWNER or not isinstance(event, dict):
        return None
    stamp = bridge.feishu_direct.card_timestamp_ms(event.get("timestamp"))
    if (
        event.get("type") != bridge.CARD_EVENT
        or event.get("host") != "im_message"
        or event.get("action_tag") != "button"
        or stamp is None
        or not max(start - bridge.CARD_REPLAY_MS, now - 300000) <= int(stamp) <= now + 30000
    ):
        return None
    return dict(event, timestamp=stamp)


def progress_target(bridge, db, event, value, *, source_card=None):
    action, ticket = value.get("action"), value.get("ticket")
    mid = source_card or event.get("message_id")
    if (
        event.get("operator_id") != bridge.OWNER
        or not isinstance(ticket, str)
        or not re.fullmatch(r"[a-f0-9]{48}", ticket)
        or not isinstance(mid, str)
        or not bridge.delivery.MESSAGE_ID.fullmatch(mid)
    ):
        return None
    row = db.execute(
        """SELECT i.state,i.event,c.task_origin,c.stage,c.finish_color,c.finish_pending,
            l.live_detail,l.plan_text,l.milestone,c.live_translation,
            EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=i.ticket)
        FROM inbox i JOIN progress_cards c USING(ticket) JOIN progress_posts p USING(ticket)
        LEFT JOIN progress_live l USING(ticket) WHERE i.ticket=? AND c.mode='card'
        AND c.card=? AND p.kind='card' AND p.mid=c.card""",
        (ticket, mid),
    ).fetchone()
    if not row:
        return None
    state, raw, saved, stage, color, pending, detail, plan, milestone, translated, finalizing = row
    finished = action in bridge._COMPLETED_PROGRESS_ACTIONS
    origin = json.loads((saved if finished else raw) or "{}")
    scope = bridge.progress_scope(origin)
    if not scope or event.get("chat_id") != origin.get("chat_id"):
        return None
    if finished:
        network_interrupted = (
            state == "claimed"
            and not finalizing
            and (stage == bridge.NETWORK_INTERRUPTED or stage in bridge.progress_monitor.UPSTREAM_ORANGE_STAGES)
        )
        if (state != "done" and not network_interrupted) or not color or pending:
            return None
        if (action == "progress_new" and scope != "dm") or (action == "progress_panel" and scope != "group"):
            return None
    elif state not in ("claimed", "await_choice") or finalizing or color:
        return None
    return origin, stage, detail, plan, milestone, translated, state


def _remember_card_event(db, event, received):
    event_id = event.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        return True
    db.execute("CREATE TABLE IF NOT EXISTS card_events(event_id TEXT PRIMARY KEY, received INTEGER)")
    db.execute("CREATE INDEX IF NOT EXISTS card_events_received ON card_events(received)")
    db.execute("DELETE FROM card_events WHERE received<?", (received - 300_000,))
    return db.execute("INSERT OR IGNORE INTO card_events VALUES (?,?)", (event_id, received)).rowcount != 0


def handle_card(bridge, db, event, start):
    """Return True only when a choice has put an agent request back in the queue."""
    event = bridge.fresh_card_event(event, start)
    if not event:
        return False
    now = time.time_ns() // 1_000_000
    value = event.get("action_value")
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return False
    if not isinstance(value, dict):
        return False
    action = value.get("action")
    is_progress = isinstance(action, str) and action in bridge._PROGRESS_ACTIONS
    if is_progress and not bridge.progress_action_target(db, event, value):
        return False
    if not is_progress and value.get("type") == "inbox_card":
        return bridge.handle_inbox_card(db, event, value)
    event = dict(event, action_value=json.dumps(value))
    event_id = event.get("event_id")
    if isinstance(event_id, str) and event_id:
        with db:
            if not _remember_card_event(db, event, now):
                return False
    return bridge.dispatch_card(db, event, value, start - bridge.CARD_REPLAY_MS)


def dispatch_card(bridge, db, event, value, start):
    action = value.get("action")
    if isinstance(action, str) and action in bridge._PROGRESS_ACTIONS:
        return bridge.progress_callback(db, event, value, bridge._runtime_wake)
    if "choice" in value:
        queued = bridge.choices.click(db, event, bridge.OWNER, start)
        if queued and bridge._runtime_wake:
            bridge._runtime_wake.set()
        card = bridge.choices.resolved_card_for_click(db, event, bridge.OWNER) if queued else None
        if card:
            bridge.progress.replace_card(
                event["message_id"], json.dumps(card, ensure_ascii=False), bridge.lark, bridge.environment()
            )
            print("Feishu card handled: choice", file=sys.stderr, flush=True)
        return queued
    if not isinstance(action, str):
        return False
    if action in bridge.approval_cards.BUTTONS:
        if event.get("operator_id") == bridge.OWNER and event.get("chat_id") == bridge.OWNER_DM_CHAT:
            with contextlib.closing(
                bridge.approval_cards.patrol.open_db(bridge.PRIVATE / "patrol_state.sqlite")
            ) as patrol_db:
                card = bridge.approval_cards.handle_approval_callback(patrol_db, event, owner_id=bridge.OWNER)
            if card:
                bridge.progress.replace_card(
                    event["message_id"], json.dumps(card, ensure_ascii=False), bridge.lark, bridge.environment()
                )
                print("Feishu card handled: approval", action, file=sys.stderr, flush=True)
        return False
    return False


def progress_picker_target(bridge, db, event, value):
    mid, ticket = event.get("message_id"), value.get("ticket")
    if (
        event.get("operator_id") != bridge.OWNER
        or not isinstance(mid, str)
        or not isinstance(ticket, str)
        or value.get("argument") not in tuple(option for option, _ in bridge.control_cards.MODEL_PICKER_OPTIONS)
    ):
        return None
    picker = db.execute(
        """SELECT source_card FROM progress_retry_pickers
        WHERE mid=? AND ticket=? AND selected IS NULL""",
        (mid, ticket),
    ).fetchone()
    return bridge.progress_target(db, event, value, source_card=picker[0]) if picker else None


def progress_action_target(bridge, db, event, value):
    target = bridge.progress_picker_target if value["action"] == "progress_retry_model" else bridge.progress_target
    return target(db, event, value)


def queue_progress_retry(bridge, db, event, value, origin, *, version=None):
    model = bridge.model_switch.parse_switch_request(
        "切换到 " + value["argument"], sender_id=bridge.OWNER, allow_llm=False
    )
    if not model:
        return False
    picker = event["message_id"]
    ticket = secrets.token_hex(24)
    mid = "om_" + bridge.progress.digest("progress-retry:" + picker)
    original_mid = origin.get("_original_message_id", origin["message_id"])
    incoming = dict(
        origin,
        message_id=mid,
        create_time=str(time.time_ns() // 1_000_000),
        _progress_reply_to=bridge.progress.reply_message_id(origin),
        _original_message_id=original_mid,
        _progress_retry_model={key: model[key] for key in ("agent", "model", "effort")},
    )
    if origin["chat_type"] == "group":
        incoming["root_id"] = origin.get("root_id") or origin.get("_verified_topic") or original_mid
    parent = value["ticket"]
    with bridge.ticket_guard(db, parent):
        if not db.execute(
            "SELECT 1 FROM progress_retry_pickers WHERE mid=? AND selected IS NULL", (picker,)
        ).fetchone():
            return False
        stopped = bridge.stop_before_retry(db, parent)
        if stopped:
            with db:
                db.execute("BEGIN IMMEDIATE")
                if version is not None and not (
                    _operation_current(db, parent, version) and bridge.progress_picker_target(db, event, value)
                ):
                    return False
                if not db.execute(
                    "UPDATE progress_retry_pickers SET selected=? WHERE mid=? AND selected IS NULL", (ticket, picker)
                ).rowcount:
                    return False
                bridge.progress_monitor.invalidate_recovery(bridge, db, parent)
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                    (ticket, mid, json.dumps(incoming, ensure_ascii=False)),
                )
                bridge.conversation.register(db, ticket, incoming, bridge.OWNER_SCOPE)
    if not stopped:
        bridge.notice(
            dict(origin, message_id=picker, _progress_reply_to=picker),
            bridge.RETRY_STOP_UNCONFIRMED,
            "progress-retry-unconfirmed",
        )
        return False
    bridge.replace_control_card(
        picker, bridge.control_cards.build_control_result_card("已提交重试 · " + model["label"], back=False)
    )
    return True


def _operation_current(db, ticket, version):
    return (
        db.execute(
            """SELECT 1 FROM progress_card_operations
        WHERE ticket=? AND version=? AND expires_at>?""",
            (ticket, version, time.time()),
        ).fetchone()
        is not None
    )


def progress_operation_active(db, ticket):
    return (
        db.execute("SELECT 1 FROM sqlite_master WHERE name='progress_card_operations'").fetchone()
        and db.execute(
            "SELECT 1 FROM progress_card_operations WHERE ticket=? AND expires_at>?",
            (ticket, time.time()),
        ).fetchone()
    )


def progress_operation_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS progress_card_operations(
        ticket TEXT PRIMARY KEY, version INTEGER NOT NULL, expires_at REAL NOT NULL)""")


def _reserve_progress(bridge, db, event, value, *, deadline=None, deduplicate=False, persist=None):
    if not bridge.progress_action_target(db, event, value):
        return None
    ticket = value["ticket"]
    if progress_operation_active(db, ticket):
        raise ProgressBusy
    with bridge.ticket_guard(db, ticket, blocking=False) as acquired, db:
        if not acquired:
            raise ProgressBusy
        if deadline is not None:
            _check_ack_deadline(deadline)
        db.execute("BEGIN IMMEDIATE")
        if not bridge.progress_action_target(db, event, value):
            return None
        progress_operation_schema(db)
        now = time.time()
        expires = float("inf") if persist else now + _OPERATION_LEASE_SECONDS
        reservation = db.execute(
            """INSERT INTO progress_card_operations VALUES (?,1,?)
            ON CONFLICT(ticket) DO UPDATE SET version=version+1, expires_at=excluded.expires_at
            WHERE expires_at<=? RETURNING version""",
            (ticket, expires, now),
        ).fetchone()
        if not reservation:
            raise ProgressBusy
        if deduplicate and not _remember_card_event(db, event, int(now * 1000)):
            db.rollback()
            return None
        if persist:
            persist(db, event, value, reservation[0])
        if deadline is not None:
            _check_ack_deadline(deadline)
        return reservation[0]


def _stop_progress(bridge, db, event, value, version, *, frame_key=None):
    ticket = value["ticket"]
    text = "主人已要求停止本项任务。"
    with db:
        db.execute("BEGIN IMMEDIATE")
        if not _operation_current(db, ticket, version):
            return
        frame = None
        if frame_key is not None:
            frame = json.loads(
                db.execute(
                    "SELECT action FROM intake_frames WHERE kind=? AND id=?", (bridge.CARD_EVENT, frame_key)
                ).fetchone()[0]
            )
        plan = frame.get("stop_plan") if frame is not None else None
        if plan is None:
            if not bridge.progress_target(db, event, value):
                return
            fallback = db.execute(
                "SELECT fallback_session FROM upstream_recoveries WHERE ticket=?", (ticket,)
            ).fetchone()
            owner, worker = db.execute("SELECT owner_chat,worker FROM work WHERE ticket=?", (ticket,)).fetchone() or (
                None,
                None,
            )
            fallback_session = fallback[0] if fallback else None
            plan = dict(
                worker=worker,
                fallback=fallback_session,
                sessions=list(dict.fromkeys(filter(None, (owner, fallback_session)))),
            )
            db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (ticket,))
            bridge.progress_monitor.stage_finish(db, ticket, text, "grey")
            if frame is not None:
                frame["stop_plan"] = plan
                db.execute(
                    "UPDATE intake_frames SET action=? WHERE kind=? AND id=?",
                    (json.dumps(frame), bridge.CARD_EVENT, frame_key),
                )

    def save_plan():
        if frame is not None:
            with db:
                db.execute(
                    "UPDATE intake_frames SET action=? WHERE kind=? AND id=?",
                    (json.dumps(frame), bridge.CARD_EVENT, frame_key),
                )

    bridge.flush_finish(db, ticket)
    with contextlib.suppress(bridge.IntakeBusy):
        bridge.schedule_typing_cleanup(db, ticket)
    bridge.release_task_totem(db, ticket)
    errors = []
    worker = plan["worker"]
    if worker and worker.startswith("dispatch:"):
        try:
            bridge.windows.cli("orchestration", "worker-stop", "--dispatch", worker[9:])
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            errors.append(exc)
        else:
            plan["worker"] = None
            save_plan()
    for session in list(plan["sessions"]):
        try:
            if not (plan["fallback"] and bridge.progress_monitor.stop_recovery_window(bridge, session, ticket)):
                bridge.windows.send(session, text + " 请停止处理票据 " + ticket + "。", now=True)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            errors.append(exc)
        else:
            plan["sessions"].remove(session)
            save_plan()
    if errors:
        raise errors[0]


def _run_progress(bridge, db, event, value, wake, version, *, span=None):
    action, ticket = value["action"], value["ticket"]
    try:
        with span or contextlib.nullcontext():
            return _apply_progress(bridge, db, event, value, version)
    except BaseException:
        db.rollback()
        raise
    finally:
        with db:
            db.execute(
                "UPDATE progress_card_operations SET expires_at=0 WHERE ticket=? AND version=?", (ticket, version)
            )
        if action == "progress_retry_model" and wake:
            wake.set()


def _apply_progress(bridge, db, event, value, version):
    action, ticket = value["action"], value["ticket"]
    if not _operation_current(db, ticket, version):
        return False
    target = bridge.progress_action_target(db, event, value)
    if not target:
        return False
    origin, stage, detail, plan, milestone, translated, state = target
    mid = event["message_id"]
    reply = dict(origin, message_id=mid, _progress_reply_to=mid)
    if action == "progress_stop":
        _stop_progress(bridge, db, event, value, version)
    elif action == "progress_retry_model":
        return queue_progress_retry(bridge, db, event, value, origin, version=version)
    elif action == "progress_retry":
        picker = bridge.control_cards.build_model_picker_card(command="retry", retry_ticket=ticket)
        picker_mid, _ = bridge.post_card(reply, picker, bridge.progress.digest("progress-picker:" + mid))
        with db:
            db.execute("BEGIN IMMEDIATE")
            if _operation_current(db, ticket, version) and bridge.progress_target(db, event, value):
                db.execute(
                    "INSERT OR IGNORE INTO progress_retry_pickers(mid,ticket,source_card) VALUES (?,?,?)",
                    (picker_mid, ticket, mid),
                )
    elif action == "progress_new":
        bridge.windows.open_window_for_target(
            db,
            room="p2p/" + origin["chat_id"],
            title="新话题",
            stamp=int(event["timestamp"]),
            marker=bridge.progress.digest("progress-new:" + mid)[:24],
        )
        if _operation_current(db, ticket, version):
            bridge.notice(reply, "已打开新话题，可以直接发送下一条消息。", "progress-new")
    elif action == "progress_panel":
        intent = bridge.slash_router.parse_slash_command("/panel", sender_is_owner=True)
        card = bridge.control_view_card(db, origin, intent)
        if not (_operation_current(db, ticket, version) and bridge.progress_target(db, event, value)):
            return False
        panel_mid, _ = bridge.post_card(reply, card, bridge.progress.digest("progress-panel:" + mid))
        with db:
            db.execute("BEGIN IMMEDIATE")
            if _operation_current(db, ticket, version):
                bridge.remember_control_origin(db, panel_mid, origin)
    else:
        if action != "refresh":
            detail = bridge.fastpath.handle_instant_action(db, dict(event, action_value=value)) or detail
        live_events = bridge.progress_monitor.progress_events
        saved_actions = None if action == "refresh" else live_events.saved_live_meta(translated).get("actions_text")
        displayed = bridge.progress_live_display(
            detail,
            plan,
            milestone,
            translated if action == "refresh" else None,
            actions_text=saved_actions,
        )
        context = bridge.progress_context(db, ticket, origin)
        if not (_operation_current(db, ticket, version) and bridge.progress_target(db, event, value) == target):
            return False
        patched = False
        try:
            bridge.progress.patch_card(
                mid,
                live_events.display_stage(bridge, stage, translated),
                bridge.lark,
                bridge.environment(),
                ticket=ticket,
                state="needs_confirm" if state == "await_choice" else None,
                **displayed,
                **context,
            )
            patched = True
        finally:
            with db:
                db.execute("BEGIN IMMEDIATE")
                if _operation_current(db, ticket, version) and bridge.progress_target(db, event, value) == target:
                    if patched and action == "refresh":
                        live_kw = live_events.saved_live_kwargs(translated)
                        bridge.save_progress_live(db, ticket, detail, plan, milestone, displayed, **live_kw)
                # A stale PATCH can arrive after a concurrent final update, even on a lost receipt.
                elif db.execute(
                    """UPDATE progress_cards SET finish_pending=1,version=version+1
                        WHERE ticket=? AND card=? AND mode='card' AND finish_color IS NOT NULL""",
                    (ticket, mid),
                ).rowcount:
                    bridge._progress_wake.set()
    return False


def progress_callback(bridge, db, event, value, wake):
    try:
        version = _reserve_progress(bridge, db, event, value)
    except ProgressBusy:
        return False
    return _run_progress(bridge, db, event, value, wake, version) if version is not None else False


def queue_inbox_takeover(bridge, db, ndb, request_id, context, *, comment_event=None):
    if request_id.startswith("comment:"):
        mid = request_id.removeprefix("comment:")
        with db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT ticket,event,state FROM inbox WHERE mid=?", (mid,)).fetchone()
            added = False
            if row and row[2] in ("intake", "queued"):
                ticket, raw, _ = row
                event = json.loads(raw)
                if not event.get("_inbox_handoff"):
                    evidence = bridge.inbox_context_text(context)
                    switch = context.get("switch")
                    if switch:
                        switch = dict(
                            switch,
                            pure_switch=False,
                            remainder="\n\n".join(filter(None, (switch["remainder"], evidence))),
                        )
                    event.update(
                        content=context["trigger_comment"] + "\n\n" + evidence,
                        _inbox_handoff=True,
                        _inbox_switch=switch,
                        _progress_reply_to=context["message_id"],
                    )
                    db.execute("UPDATE inbox SET event=? WHERE ticket=?", (json.dumps(event), ticket))
                    db.execute("UPDATE work SET question=? WHERE ticket=?", (event["content"], ticket))
                    added = True
                if comment_event is not None:
                    comment_event.update(event)
        bridge.inbox_cards.finish_takeover(ndb, request_id)
        bridge._progress_wake.set()
        return added
    root = context["message_id"]
    mid = "om_" + hashlib.sha256(request_id.encode()).hexdigest()[:32]
    instruction = context["trigger_comment"] or "主人点击了「接手开干」。按卡片建议核对现状并推进。"
    event = dict(
        type=bridge.EVENT,
        chat_type="group",
        chat_id=bridge.inbox_cards.INBOX_CHAT_ID,
        message_id=mid,
        root_id=root,
        reply_to=root,
        sender_id=bridge.OWNER,
        sender_type="user",
        message_type="text",
        create_time=str(time.time_ns() // 1_000_000),
        content=instruction + "\n\n" + bridge.inbox_context_text(context),
        _active_topic=True,
        _verified_topic=root,
        _inbox_handoff=True,
        _inbox_button=True,
    )
    with db:
        ticket = secrets.token_hex(24)
        added = db.execute(
            "INSERT OR IGNORE INTO inbox(ticket,mid,event,state) VALUES (?, ?, ?, 'queued')",
            (ticket, mid, json.dumps(event)),
        ).rowcount
        if added:
            bridge.conversation.register(db, ticket, event, bridge.OWNER_SCOPE)
            bridge.conversation.activate(db, event)
    bridge._progress_wake.set()
    bridge.inbox_cards.finish_takeover(ndb, request_id)
    return bool(added)


def recover_inbox_takeovers(bridge, db):
    if bridge.inbox_cards.DEFAULT_DB.is_file():
        with contextlib.closing(bridge.inbox_cards.open_db()) as ndb:
            for request_id, context in bridge.inbox_cards.pending_takeovers(ndb):
                bridge.queue_inbox_takeover(db, ndb, request_id, context)


def inbox_draft(bridge, card, pdb):
    events = [entry for entry in json.loads(card["events_json"]) if entry.get("card_kind") == "send_draft"]
    proposals = {
        entry["proposal_id"] for entry in events if isinstance(entry.get("proposal_id"), str) and entry["proposal_id"]
    }
    if len(proposals) > 1:
        return None, None
    if proposals:
        draft = bridge.approval_cards.patrol.get_proposal(pdb, next(iter(proposals)))
        if not draft or draft["status"] != "pending":
            return None, None
    else:
        payloads = {
            tuple(
                entry.get(key) if isinstance(entry.get(key), str) else ""
                for key in ("target_kind", "target_id", "draft_text")
            )
            for entry in events
        }
        if len(payloads) != 1:
            return None, None
        kind, target, text = next(iter(payloads))
        draft = dict(proposal_id="inbox:" + card["card_id"], target_kind=kind, target_id=target, draft_text=text)
    if (
        draft.get("target_kind") not in ("feishu_dm", "feishu_group")
        or not isinstance(draft.get("target_id"), str)
        or draft["target_id"] == bridge.inbox_cards.INBOX_CHAT_ID
        or not isinstance(draft.get("draft_text"), str)
        or not draft["draft_text"].strip()
    ):
        return None, None
    try:
        return draft, bridge.approval_cards._action_command(draft)
    except ValueError:
        return None, None


def send_inbox_draft(bridge, ndb, card, reserved=None, edited_text=None):
    with contextlib.closing(bridge.approval_cards.patrol.open_db(bridge.PRIVATE / "patrol_state.sqlite")) as pdb:
        draft, command = bridge.inbox_draft(card, pdb)
        if not draft and edited_text:
            events = json.loads(card["events_json"])
            for entry in events:
                if entry.get("card_kind") == "send_draft" and not entry.get("proposal_id"):
                    entry["draft_text"] = edited_text
            draft, command = bridge.inbox_draft(dict(card, events_json=json.dumps(events)), pdb)
        loops = {event["loop_id"] for event in json.loads(card["events_json"]) if event.get("loop_id")}

        def mark_resolved():
            bridge.inbox_cards.mark_card_status(
                ndb,
                card["card_id"],
                "self_resolved",
                expected_nonce=(reserved or card)["nonce"],
                lark_runner=bridge.inbox_lark,
            )

        if loops and not bridge.open_loops.all_nudged(bridge.inbox_cards.LOOPS_DB, loops):
            mark_resolved()
            return True
        if not draft:
            return False
        reserved = reserved or bridge.inbox_cards.mark_card_status(
            ndb, card["card_id"], "sending", expected_nonce=card["nonce"], lark_runner=bridge.inbox_lark
        )
        if not reserved:
            return True
        resolved_before_send = False

        def execute(row):
            nonlocal resolved_before_send
            if loops:
                from tools.event_watcher import refresh_open_loop_replies

                refresh_open_loop_replies(bridge.inbox_cards.LOOPS_DB, loops)
                if not bridge.open_loops.all_nudged(bridge.inbox_cards.LOOPS_DB, loops):
                    resolved_before_send = True
                    raise bridge.approval_cards.ExplicitRejectionError("对方已回复")
            approved = dict(row, draft_text=edited_text) if edited_text is not None else row
            try:
                return bridge.approval_cards._execute(approved, command, lark_runner=bridge.inbox_lark)
            except bridge.progress.Rejected as exc:
                raise bridge.approval_cards.ExplicitRejectionError(str(exc)) from exc

        if "status" in draft:
            with bridge.approval_cards.patrol.write_transaction(pdb):
                current = bridge.approval_cards.patrol.get_proposal(pdb, draft["proposal_id"])
                if current == draft:
                    pdb.execute(
                        "UPDATE proposals SET status='executing', updated_at=? WHERE proposal_id=?",
                        (int(time.time()), draft["proposal_id"]),
                    )
            result = (
                bridge.approval_cards.finish_approval_async(pdb, draft, executor=execute)["status"]
                if current == draft
                else (current or {}).get("status")
            )
        else:
            try:
                execute(draft)
                result = "executed"
            except (bridge.approval_cards.ExplicitRejectionError, ValueError) as exc:
                if resolved_before_send:
                    mark_resolved()
                else:
                    bridge.inbox_cards.rollback_send_draft(
                        ndb, card["card_id"], str(exc), expected_nonce=reserved["nonce"], lark_runner=bridge.inbox_lark
                    )
                return True
            except (OSError, RuntimeError, subprocess.SubprocessError):
                result = "execution_uncertain"
        if resolved_before_send:
            mark_resolved()
            return True
        if result == "pending":
            bridge.inbox_cards.rollback_send_draft(
                ndb, card["card_id"], "飞书拒绝发送", expected_nonce=reserved["nonce"], lark_runner=bridge.inbox_lark
            )
            return True
        bridge.inbox_cards.finish_send_draft(
            ndb,
            card["card_id"],
            sent=result == "executed",
            expected_nonce=reserved["nonce"],
            lark_runner=bridge.inbox_lark,
        )
        return True


def handle_inbox_card(bridge, db, event, value):
    card_id, action, nonce = (value.get(key) for key in ("card_id", "action", "nonce"))
    mid = event.get("message_id")
    if (
        event.get("operator_id") != bridge.OWNER
        or event.get("chat_id") != bridge.inbox_cards.INBOX_CHAT_ID
        or not all(isinstance(item, str) and item for item in (card_id, action, nonce, mid))
        or not re.fullmatch(r"om_[A-Za-z0-9]+", mid)
    ):
        return False
    with contextlib.closing(bridge.inbox_cards.open_db()) as ndb:
        card = bridge.inbox_cards.get_card_by_message(ndb, card_id)
        if (
            not card
            or card["card_id"] != card_id
            or card["message_id"] != mid
            or card["status"] != "active"
            or card["nonce"] != nonce
            or ("revision" in value and (type(value["revision"]) is not int or value["revision"] != card["revision"]))
        ):
            return False
        if action in ("dismiss", "snooze"):
            status = "dismissed" if action == "dismiss" else "snoozed"
            until = int(time.time()) + bridge.inbox_cards.SNOOZE_SECONDS if action == "snooze" else None
            bridge.inbox_cards.mark_card_status(
                ndb,
                card_id,
                status,
                snooze_until=until,
                expected_nonce=nonce,
                expected_revision=card["revision"],
                lark_runner=bridge.inbox_lark,
            )
            return False
        trigger = ""
        if action == "send_draft" and card["card_kind"] == "send_draft":
            if bridge.send_inbox_draft(ndb, card):
                return False
            trigger = bridge.INBOX_SEND_HANDOFF
        elif action != "takeover" or card["card_kind"] != "takeover":
            return False
        request_id = "button:" + card_id
        context = bridge.inbox_cards.build_takeover_context(
            ndb,
            card_id,
            trigger_comment=trigger,
            expected_nonce=nonce,
            request_id=request_id,
            lark_runner=bridge.inbox_lark,
            delivery_note=bridge.INBOX_SEND_HANDOFF_NOTE if trigger else None,
        )
        return bool(context and bridge.queue_inbox_takeover(db, ndb, request_id, context))


def post_card(bridge, event, payload, key, *, direct_client=None):
    client = bridge._live_direct_client(direct_client)
    mid = bridge.progress.reply_message_id(event)
    in_thread = event["chat_type"] == "group"
    data = None
    if client is not None:
        try:
            data = client.reply_message(
                mid, msg_type="interactive", content_json=payload, reply_in_thread=in_thread, uuid=key, timeout=12.0
            )
        except bridge.feishu_direct.DirectRejected as exc:
            raise bridge.progress.Rejected(exc.diagnostic) from None
        except (bridge.feishu_direct.DirectUnavailable, bridge.feishu_direct.DirectFeishuError):
            pass
    if data is None:
        args = bridge.lark(
            "im",
            "+messages-reply",
            "--message-id",
            mid,
            "--idempotency-key",
            key,
            "--msg-type",
            "interactive",
            "--content",
            payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False),
        )
        if in_thread:
            args.append("--reply-in-thread")
        data = bridge.progress.request(args, bridge.environment(), timeout=15)
    if not bridge.delivery.MESSAGE_ID.fullmatch(data.get("message_id") or ""):
        raise ValueError("缺少卡片消息回执")
    return data["message_id"], data.get("thread_id")


def notice(bridge, event, text, purpose):
    mid = bridge.progress.reply_message_id(event)
    args = bridge.lark(
        "im",
        "+messages-reply",
        "--message-id",
        mid,
        "--text=" + text,
        "--idempotency-key",
        bridge.progress.digest(event["message_id"] + ":" + purpose),
    )
    if event["chat_type"] == "group":
        args.append("--reply-in-thread")
    return bridge.progress.request(args, bridge.environment())


def control_callback(bridge, db, event, value, wake):
    if event.get("operator_id") != bridge.OWNER or not bridge.windows._has_table(db, "control_origins"):
        return
    mid = event.get("message_id")
    row = db.execute("SELECT event FROM control_origins WHERE mid=?", (mid,)).fetchone()
    if not row:
        return
    origin = json.loads(row[0])
    if origin["chat_id"] != event["chat_id"] or origin["sender_id"] != bridge.OWNER:
        return
    view = None
    target = None
    if value.get("action") == "control_view":
        view = value.get("view")
        if origin["chat_id"] != bridge.OWNER_DM_CHAT or view not in ("recent", "recent10", "skills", "atlas"):
            return
        command, arg = "memory", ""
    elif value.get("action") == "control_stop":
        target = value.get("ticket")
        if not isinstance(target, str) or not re.fullmatch(r"[a-f0-9]{48}", target):
            return
        command, arg = "stop", ""
    else:
        command, arg = value.get("command"), value.get("argument", "")
    if not isinstance(command, str) or command not in bridge.slash_router.COMMAND_REGISTRY or not isinstance(arg, str):
        return
    event_id = event.get("event_id") or event.get("token")
    if not isinstance(event_id, str) or not event_id:
        return
    incoming = dict(
        origin,
        message_id="om_" + bridge.progress.digest(event_id),
        message_type="text",
        content=("/" + command + " " + arg).rstrip(),
        create_time=event["timestamp"],
        _inbox_button=True,
        root_id=origin.get("root_id") or (origin["message_id"] if origin["chat_type"] == "group" else mid),
        _control_mid=mid,
    )
    if view:
        incoming["_control_view"] = view
    if target:
        incoming["_control_stop_ticket"] = target
    page = value.get("page")
    if command == "stop" and type(page) is int and 0 <= page <= 10000:
        incoming["_control_stop_page"] = page
    marker = value.get("marker")
    if command == "model" and arg and isinstance(marker, str):
        _, verified, _, _, _ = bridge.control_model_context(db, origin)
        if verified != marker and origin["chat_type"] == "group":
            return
        if not db.execute(
            "SELECT 1 FROM rooms WHERE marker=? AND room=?", (marker, origin["chat_type"] + "/" + origin["chat_id"])
        ).fetchone():
            return
        incoming["_control_model_marker"] = marker
    cfg = bridge.config()
    if not bridge.accepts(incoming, cfg.get("group"), cfg.get("owner_dm"), origin.get("_active_topic")):
        return
    with db:
        ticket = secrets.token_hex(24)
        if db.execute(
            "INSERT OR IGNORE INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'intake')",
            (ticket, incoming["message_id"], json.dumps(incoming)),
        ).rowcount:
            bridge.conversation.register(db, ticket, incoming, bridge.OWNER_SCOPE)
    wake.set()


def receive_native_card(bridge, event, start, wake, after_response=None):
    """Native listener entry point. Start the ACK clock before opening any database."""
    return receive_card(bridge, None, event, start, wake, native=True, after_response=after_response)


def receive_card(bridge, db, event, start, wake, native=False, after_response=None, busy_timeout=None):
    started = time.monotonic()
    deadline = started + min(_ACK_SECONDS, busy_timeout if busy_timeout else _ACK_SECONDS)
    frame_deadline = getattr(bridge, "ack_deadline", None)
    if frame_deadline is not None:
        deadline = min(deadline, frame_deadline)
    trace_id = secrets.token_hex(16)
    outcome, error_type = "error", None
    open_options = {} if busy_timeout is None else {"busy_timeout": 0}

    @contextlib.contextmanager
    def open_ack(kind, path=None, opener=None):
        with contextlib.ExitStack() as stack:
            _check_ack_deadline(deadline)
            if kind == "bridge" and db is not None:
                conn = db
            elif db is not None:
                conn = stack.enter_context(contextlib.closing(opener(**open_options)))
            else:
                path = path or bridge.PRIVATE / "bridge.sqlite"
                conn = _cached_db(kind, path, lambda: _connect_existing(path, 0))
            yield stack.enter_context(_ack_budget(conn, deadline))

    try:
        response = _receive_card(bridge, event, start, wake, native, after_response, open_ack, trace_id, deadline)
        outcome = "deferred" if response is _PROGRESS_BUSY else "accepted" if response else "ignored"
        return response
    except (CardAckExpired, FileNotFoundError) as exc:
        outcome, error_type = "busy", type(exc).__name__
        if native:
            raise
        return _CARD_BUSY
    except sqlite3.OperationalError as exc:
        error_type = type(exc).__name__
        if not is_ack_busy(exc):
            raise
        outcome = "busy"
        if native:
            raise
        return _CARD_BUSY
    finally:
        if outcome != "ignored":
            _log_ack(bridge, event, trace_id, (time.monotonic() - started) * 1000, outcome, error_type)


def _receive_card(bridge, event, start, wake, native, after_response, open_ack, trace_id, deadline):
    event = bridge.fresh_card_event(event, start)
    if not event:
        return None
    form = event.get("form_value")
    name = event.get("action_name")
    owner = event.get("operator_id") == bridge.OWNER
    value = event.get("action_value")
    if isinstance(value, str) and value:
        try:
            value = json.loads(value)
        except ValueError:
            if not isinstance(name, str) or not name.startswith(("slash_", "send_")):
                return None
            value = None
    if not isinstance(name, str) or not name:
        name = value.get("form", "") if isinstance(value, dict) else ""
    if not isinstance(name, str):
        return None
    if name.startswith(("slash_", "send_")):
        if not owner:
            return None
        if isinstance(form, str):
            try:
                form = json.loads(form)
            except ValueError:
                return None
        if not isinstance(form, dict):
            return None
    edited_text = None
    if name.startswith("slash_"):
        argument = form.get("argument")
        if (
            name[6:] not in bridge.slash_router.COMMAND_REGISTRY
            or not isinstance(argument, str)
            or len(argument) > 1000
            or not argument.strip()
        ):
            return None
        value = dict(action="slash", command=name[6:], argument=argument.strip())
    elif name.startswith("send_"):
        if event.get("chat_id") != bridge.inbox_cards.INBOX_CHAT_ID:
            return None
        edited_text = form.get("draft_text")
        if not isinstance(edited_text, str) or len(edited_text) > 1000 or not edited_text.strip():
            return None
        value = dict(action="draft_send")
    if not isinstance(value, dict):
        return None
    action = value.get("action", "")
    if not isinstance(action, str):
        return None
    if not owner and (
        "choice" in value
        or action in bridge.slash_router.COMMAND_REGISTRY
        or action in bridge._PROGRESS_ACTIONS
        or action
        in (
            *bridge.approval_cards.BUTTONS,
            "slash",
            "confirm_slash",
            "control_view",
            "control_stop",
            "approve_once",
            "deny",
            "takeover",
            "send_draft",
        )
        or action.startswith("draft_")
    ):
        return None
    mid = event.get("message_id")
    card = None
    finish = None
    patched = None
    inbox_revision = None
    toast = "已收到"

    def enqueue(func, *args):
        if after_response is None:
            bridge._callbacks.submit(func, *args)
        else:
            after_response(lambda: bridge._callbacks.submit(func, *args))

    def open_patrol():
        path = bridge.PRIVATE / "patrol_state.sqlite"
        return open_ack("patrol", path, partial(bridge.approval_cards.patrol.open_db, path))

    if action in bridge._PROGRESS_ACTIONS:
        ticket = value.get("ticket")
        with open_ack("bridge") as db:
            db_path = db.execute("PRAGMA database_list").fetchone()[2]
            persist = getattr(bridge, "persist_progress_stop", None) if action == "progress_stop" else None
            try:
                version = _reserve_progress(
                    bridge, db, event, value, deadline=deadline, deduplicate=True, persist=persist
                )
            except ProgressBusy:
                return _PROGRESS_BUSY
        if version is None:
            return None
        if persist is not None:
            return _PROGRESS_STOP_ACK

        def apply_progress_action():
            log = pika_observability.Observability("card-callbacks", private_dir=bridge.PRIVATE)
            try:
                path = Path(db_path) if db_path else None
                conn = _cached_db("worker", path, lambda: _connect_existing(path, 1)) if path else db
                span = log.span(
                    "card.progress", trace_id=trace_id, ticket=ticket, event_id=event.get("event_id"), message_id=mid
                )
                if _run_progress(bridge, conn, event, value, wake, version, span=span) and wake:
                    wake.set()
            except Exception as exc:
                log.emit(
                    "card.progress.error",
                    level="ERROR",
                    outcome="error",
                    trace_id=trace_id,
                    ticket=ticket,
                    event_id=event.get("event_id"),
                    inputs={"error_type": type(exc).__name__},
                )

        enqueue(apply_progress_action)
        toast = {
            "progress_retry": "正在打开重试选项",
            "progress_retry_model": "正在提交重试",
            "progress_new": "正在打开新话题",
            "progress_panel": "正在打开控制台",
        }.get(action, "正在刷新进度")
        return _PROGRESS_STOP_ACK if action == "progress_stop" else {"toast": {"type": "info", "content": toast}}

    def persist_feedback(card_id, revision):
        with contextlib.closing(bridge.inbox_cards.open_db()) as conn:
            if native:
                bridge.inbox_cards.patch_card(conn, card_id, bridge.inbox_lark, expected_revision=revision)
            else:
                bridge.inbox_cards.confirm_patch(conn, card_id, revision)

    if "choice" in value:
        click = dict(event, action_value=json.dumps(value))
        with open_ack("bridge") as db:
            chosen = bridge.choices.click(db, click, bridge.OWNER, start - bridge.CARD_REPLAY_MS)
            card = bridge.choices.resolved_card_for_click(db, click, bridge.OWNER)
        if chosen:
            if native:
                enqueue(wake.set)
            else:
                wake.set()
        if not card:
            return None
    elif (
        owner
        and event.get("chat_id") == bridge.OWNER_DM_CHAT
        and action in (*bridge.approval_cards.BUTTONS, "approve_once", "deny")
    ):
        if action in ("approve_once", "deny"):
            value = dict(
                value, proposal_id=value.get("approval_id"), action="approve" if action == "approve_once" else "dismiss"
            )
        with open_patrol() as pdb:
            begun = bridge.approval_cards.begin_approval_optimistic(
                pdb, dict(event, action_value=json.dumps(value)), owner_id=bridge.OWNER
            )
        if not begun:
            return None
        card = begun["card"]
        if begun["pending_execution"]:

            def finish():
                with contextlib.closing(
                    bridge.approval_cards.patrol.open_db(bridge.PRIVATE / "patrol_state.sqlite")
                ) as pdb:
                    result = bridge.approval_cards.finish_approval_async(
                        pdb, begun["pending_execution"], lark_runner=bridge.approval_lark
                    )
                    bridge.progress.replace_card(
                        mid, json.dumps(result["card"], ensure_ascii=False), bridge.lark, bridge.environment()
                    )
    elif event.get("chat_id") == bridge.inbox_cards.INBOX_CHAT_ID and action in (
        "send_draft",
        "draft_send",
        "takeover",
        "draft_copy",
        "draft_edit",
        "draft_cancel_edit",
        "draft_rewrite",
        "dismiss",
        "snooze",
        "draft_ignore",
    ):
        if not owner or not isinstance(mid, str) or not bridge.delivery.MESSAGE_ID.fullmatch(mid):
            return None
        path = bridge.PRIVATE / bridge.inbox_cards.DEFAULT_DB.name
        with open_ack("inbox", path, bridge.inbox_cards.open_db) as ndb:
            row = bridge.inbox_cards.get_card_by_message(ndb, mid)
            if not row or row["message_id"] != mid:
                return None
            if edited_text is not None:
                if name != bridge.control_cards.draft_submit_name(
                    row["card_id"], row["nonce"], row["revision"]
                ) or not row.get("draft_edit_payload"):
                    return None
            elif (
                row["card_id"] != value.get("card_id")
                or row["nonce"] != value.get("nonce")
                or type(value.get("revision")) is not int
                or value["revision"] != row["revision"]
            ):
                return None
            card_id = row["card_id"]
            if action in ("dismiss", "snooze", "draft_ignore"):
                status = "snoozed" if action == "snooze" else "dismissed"
                updated = bridge.inbox_cards.mark_card_status(
                    ndb, card_id, status, expected_nonce=row["nonce"], expected_revision=row["revision"], patch=False
                )
                if not updated:
                    return None
                card = bridge.inbox_cards.build_card(updated)
                inbox_revision = updated["revision"]
                if native:
                    finish = partial(persist_feedback, card_id, inbox_revision)
                else:
                    patched = partial(persist_feedback, card_id, inbox_revision)
            elif action != "takeover" and row["card_kind"] != "send_draft":
                return None
            elif action in ("draft_copy", "draft_edit", "draft_cancel_edit"):
                if row["status"] != "active":
                    return None
                with open_patrol() as pdb:
                    draft, _ = bridge.inbox_draft(row, pdb)
                if not draft and action == "draft_copy":
                    return None
                if action == "draft_copy":
                    toast = "正在把草稿原文发到本话题"
                    if native:
                        enqueue(
                            bridge.notice, dict(event, chat_type="group"), draft["draft_text"], "copy/" + row["nonce"]
                        )
                        return {"toast": {"type": "info", "content": toast}}

                    def finish():
                        bridge.notice(dict(event, chat_type="group"), draft["draft_text"], "copy/" + row["nonce"])

                audience = bridge.approval_cards._friendly_audience(draft) if draft else "发送目标待确认"
                draft_text = draft["draft_text"] if draft else ""
                if action in ("draft_edit", "draft_cancel_edit"):

                    def render(nonce, revision):
                        return bridge.control_cards.build_editable_draft_card(
                            card_id, audience, row["summary"], draft_text, nonce=nonce, revision=revision, editing=True
                        )

                    updated = bridge.inbox_cards.set_draft_editing(
                        ndb,
                        card_id,
                        render if action == "draft_edit" else None,
                        expected_nonce=row["nonce"],
                        expected_revision=row["revision"],
                    )
                    if not updated:
                        return None
                    inbox_revision = updated["revision"]
                    card = bridge.inbox_cards.build_card(updated)
                    if native:
                        finish = partial(persist_feedback, card_id, inbox_revision)
                    else:
                        patched = partial(persist_feedback, card_id, inbox_revision)
                else:
                    inbox_revision = row["revision"]
                    card = bridge.control_cards.build_editable_draft_card(
                        card_id, audience, row["summary"], draft_text, nonce=row["nonce"], revision=inbox_revision
                    )
                    card["body"]["elements"].insert(0, bridge.notation(toast))
            else:
                if action == "takeover" and row["card_kind"] != "takeover" and row["status"] != "send_uncertain":
                    return None
                takeover = action in ("takeover", "draft_rewrite")
                begin = (
                    bridge.inbox_cards.begin_takeover_optimistic
                    if takeover
                    else bridge.inbox_cards.begin_send_draft_optimistic
                )
                options = {"require_editing": True} if edited_text is not None else {}
                begun = begin(
                    ndb, card_id, expected_nonce=row["nonce"], expected_revision=row["revision"], patch=False, **options
                )
                if not begun:
                    return None
                card = begun["card_payload"]
                inbox_revision = begun["revision"]

                def finish():
                    with contextlib.closing(bridge.inbox_cards.open_db()) as conn:
                        if takeover:
                            request_id = "button:" + card_id
                            try:
                                done = bridge.inbox_cards.finish_takeover(
                                    conn,
                                    card_id,
                                    expected_nonce=begun["nonce"],
                                    trigger_comment="请换一种口吻重写草稿。" if action == "draft_rewrite" else "",
                                    request_id=request_id,
                                    patch=False,
                                )
                                if done:
                                    with contextlib.closing(bridge.open_bridge()) as bridge_db:
                                        bridge.queue_inbox_takeover(bridge_db, conn, request_id, done["context"])
                                    wake.set()
                                    persist_feedback(card_id, done["card"]["revision"])
                            except Exception as exc:
                                bridge.inbox_cards.rollback_takeover(
                                    conn,
                                    card_id,
                                    type(exc).__name__,
                                    expected_nonce=begun["nonce"],
                                    lark_runner=bridge.inbox_lark,
                                )
                                raise
                        else:
                            if bridge.send_inbox_draft(conn, row, reserved=begun["card"], edited_text=edited_text):
                                return
                            request_id = "button:" + card_id
                            done = bridge.inbox_cards.finish_takeover(
                                conn,
                                card_id,
                                expected_nonce=begun["nonce"],
                                request_id=request_id,
                                trigger_comment=bridge.INBOX_SEND_HANDOFF,
                                unsent_draft=True,
                                delivery_note=bridge.INBOX_SEND_HANDOFF_NOTE,
                                patch=False,
                                approved_draft_text=edited_text,
                            )
                            if done:
                                try:
                                    with contextlib.closing(bridge.open_bridge()) as bridge_db:
                                        bridge.queue_inbox_takeover(bridge_db, conn, request_id, done["context"])
                                    wake.set()
                                finally:
                                    bridge.inbox_cards.patch_card(
                                        conn, card_id, bridge.inbox_lark, expected_revision=done["card"]["revision"]
                                    )
    else:

        def dispatch():
            log = pika_observability.Observability("card-callbacks", private_dir=bridge.PRIVATE)
            try:
                with (
                    log.span("card.dispatch", trace_id=trace_id, event_id=event.get("event_id"), message_id=mid),
                    contextlib.closing(bridge.open_bridge()) as conn,
                ):
                    if action in ("slash", "confirm_slash", "control_view", "control_stop"):
                        bridge.control_callback(conn, event, value, wake)
                    elif bridge.handle_card(conn, event, start):
                        wake.set()
            except Exception as exc:
                log.emit(
                    "card.dispatch.error",
                    level="ERROR",
                    outcome="error",
                    trace_id=trace_id,
                    event_id=event.get("event_id"),
                    inputs={"error_type": type(exc).__name__},
                )

        enqueue(dispatch)
        return {"toast": {"type": "info", "content": "已收到"}}

    def apply():
        log = pika_observability.Observability("card-callbacks", private_dir=bridge.PRIVATE)
        try:
            if not native:
                if inbox_revision is not None:
                    with contextlib.closing(bridge.inbox_cards.open_db()) as conn:
                        latest = bridge.inbox_cards.get_card_by_message(conn, mid)
                    if not latest or latest["revision"] != inbox_revision:
                        return
                bridge.progress.replace_card(
                    mid, json.dumps(card, ensure_ascii=False), bridge.lark, bridge.environment()
                )
                if patched:
                    patched()
        except Exception as exc:
            log.emit(
                "card.feedback",
                level="ERROR",
                outcome="error",
                trace_id=trace_id,
                message_id=mid,
                inputs={"error_type": type(exc).__name__},
            )
        finally:
            if finish:
                try:
                    finish()
                except Exception as exc:
                    log.emit(
                        "card.followup",
                        level="ERROR",
                        outcome="error",
                        trace_id=trace_id,
                        message_id=mid,
                        inputs={"error_type": type(exc).__name__},
                    )

    if finish or not native:
        enqueue(apply)
    return {"toast": {"type": "info", "content": toast}, "card": {"type": "raw", "data": card}}
