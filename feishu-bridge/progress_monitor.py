"""Refresh Feishu progress cards and track ticket execution."""

import contextlib
import gc
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import time
import uuid

from tools import pika_observability, state_files


_HEALTH_INTERVAL = 15.0
_HEARTBEAT_FIELDS = {"last_event_ts", "progress_heartbeat_ts", "pump_heartbeat_ts"}


def write_bridge_health(bridge, *, ready=None, warning=None, **fields):
    """Keep the latest heartbeats in memory and flush when due or readiness changes."""
    ready = {ready} if isinstance(ready, str) else set(ready or ())
    warning = {warning} if isinstance(warning, str) else set(warning or ())
    path = bridge.PRIVATE / "bridge_health.json"
    with bridge._health_lock:
        health = bridge._health
        health.update(fields, pid=os.getpid())
        health["ready_keys"] = sorted((set(health["ready_keys"]) | ready) - warning)
        health["warnings"] = sorted((set(health["warnings"]) - ready) | warning)
        stable = {key: value for key, value in health.items() if key not in _HEARTBEAT_FIELDS}
        now = time.monotonic()
        last_path, last_write, last_stable = getattr(bridge, "_health_persisted", (None, 0, None))
        if last_path == path and stable == last_stable and now - last_write < _HEALTH_INTERVAL:
            return
        state_files.atomic_write_json(path, health)
        bridge._health_persisted = (path, now, stable)


UPSTREAM_RETRY_BACKOFF_SECONDS = 10.0
SILENT_STALL_RETRY_BACKOFF_SECONDS = 5.0
SILENT_STALL_COMPACT_TIMEOUT_SECONDS = 25.0
SILENT_STALL_COMPACT_RECONCILE_SECONDS = 60.0
UPSTREAM_RETRY_WAITING = "上游出现临时网络波动，将在 10 秒后自动续跑重试（1/2）"
UPSTREAM_RETRIED = "已自动续跑原窗口，正在继续处理"
UPSTREAM_FALLBACK = "上游持续波动，已自动切换 Codex / Magpie 兜底链路继续处理"
UPSTREAM_FUSED = "自动续跑与 Codex / Magpie 兜底已停止，网络仍未恢复，可点击换模型重试或回复继续。"
UPSTREAM_FUSED_REPLY = "自动续跑与 Codex / Magpie 兜底已停止，网络仍未恢复，可回复继续。"
UPSTREAM_UNCERTAIN = "自动恢复的投递结果待确认，请先核对原窗口再换模型重试。"
UPSTREAM_UNCERTAIN_REPLY = "自动恢复的投递结果待确认，可回复继续。"
SILENT_STALL_RETRY_WAITING = "窗口未产生有效回复，将在 5 秒后自动压缩上下文并续跑重试（1/2）"
SILENT_STALL_RETRIED = "已自动压缩上下文并续跑原窗口，正在继续处理"
SILENT_STALL_RETRIED_NO_COMPACT = "已自动续跑原窗口（未确认上下文压缩），正在继续处理"
SILENT_STALL_MANUAL_COMPACT_QUEUED = "原窗口已手动续跑，自动重试已撤销，压缩仍在 Orca 队列。"
SILENT_STALL_FALLBACK = "原窗口重试仍无输出，已自动切换新窗口继续处理"
SILENT_STALL_FUSED = "自动压缩续跑与新窗口重投均未产生有效回复，已停止自动重试，可点击换模型重试或回复继续。"
SILENT_STALL_FUSED_REPLY = "自动压缩续跑与新窗口重投均未产生有效回复，已停止自动重试，可回复继续。"
SILENT_STALL_INTERRUPTED_REPLY = "处理未产生有效回复，请回复继续。"
UPSTREAM_BLUE_STAGES = frozenset(
    {
        UPSTREAM_RETRY_WAITING,
        UPSTREAM_RETRIED,
        UPSTREAM_FALLBACK,
        SILENT_STALL_RETRY_WAITING,
        SILENT_STALL_RETRIED,
        SILENT_STALL_RETRIED_NO_COMPACT,
        SILENT_STALL_FALLBACK,
    }
)
UPSTREAM_ORANGE_STAGES = frozenset(
    {
        UPSTREAM_FUSED,
        UPSTREAM_FUSED_REPLY,
        UPSTREAM_UNCERTAIN,
        UPSTREAM_UNCERTAIN_REPLY,
        SILENT_STALL_FUSED,
        SILENT_STALL_FUSED_REPLY,
    }
)
_RECOVERY_PENDING = (
    "retry_scheduled",
    "retry_dispatching",
    "fallback_opening",
    "fallback_dispatching",
    "fallback_reconciling",
)
_MANUAL_COMPACTION_PENDING = "manual_compaction_pending"
_RECOVERY_POLLED = (*_RECOVERY_PENDING, _MANUAL_COMPACTION_PENDING)
_RECOVERY_ERRORS = (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError)


class RecoveryHistoryUnavailable(RuntimeError):
    pass


def recovery_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS upstream_recoveries(
        ticket TEXT PRIMARY KEY, stage TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
        next_retry_at REAL NOT NULL DEFAULT 0, fallback_session TEXT, updated_at REAL NOT NULL,
        failed_turn TEXT, request_id TEXT, prompt TEXT, delivery_generation INTEGER, owner_turn TEXT,
        reason TEXT NOT NULL DEFAULT 'network_error', compacted INTEGER NOT NULL DEFAULT 0,
        retry_worker TEXT, compact_operation_id TEXT)""")
    columns = {column[1] for column in db.execute("PRAGMA table_info(upstream_recoveries)")}
    if "owner_turn" not in columns:
        db.execute("ALTER TABLE upstream_recoveries ADD COLUMN owner_turn TEXT")
    if "reason" not in columns:
        db.execute("ALTER TABLE upstream_recoveries ADD COLUMN reason TEXT NOT NULL DEFAULT 'network_error'")
    if "compacted" not in columns:
        db.execute("ALTER TABLE upstream_recoveries ADD COLUMN compacted INTEGER NOT NULL DEFAULT 0")
    if "retry_worker" not in columns:
        db.execute("ALTER TABLE upstream_recoveries ADD COLUMN retry_worker TEXT")
    if "compact_operation_id" not in columns:
        db.execute("ALTER TABLE upstream_recoveries ADD COLUMN compact_operation_id TEXT")
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='clear_terminal_upstream_recovery'").fetchone():
        db.execute("DROP TRIGGER clear_terminal_upstream_recovery")
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_closed_upstream_recovery
        AFTER UPDATE OF state ON inbox WHEN NEW.state IN ('done','linked','dead_letter')
        BEGIN DELETE FROM upstream_recoveries WHERE ticket=NEW.ticket; END""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS suspend_private_upstream_recovery
        AFTER UPDATE OF state ON inbox WHEN NEW.state='owner_only'
        BEGIN UPDATE upstream_recoveries SET stage='superseded',next_retry_at=0,request_id=NULL,prompt=NULL
              WHERE ticket=NEW.ticket; END""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_deleted_upstream_recovery
        AFTER DELETE ON inbox
        BEGIN DELETE FROM upstream_recoveries WHERE ticket=OLD.ticket; END""")


def invalidate_recovery(bridge, db, ticket):
    recovery_schema(db)
    if not db.execute(
        """SELECT 1 FROM inbox WHERE ticket=? AND state IN
            ('claimed','await_choice','owner_only')""",
        (ticket,),
    ).fetchone():
        return
    generation = bridge.model_switch.bump_work_generation(db, ticket)
    db.execute(
        """INSERT INTO upstream_recoveries(ticket,stage,updated_at,delivery_generation)
        VALUES (?,'superseded',?,?)
        ON CONFLICT(ticket) DO UPDATE SET stage='superseded',next_retry_at=0,
            request_id=NULL,prompt=NULL,updated_at=excluded.updated_at,delivery_generation=excluded.delivery_generation""",
        (ticket, time.time(), generation),
    )
    _clear_manual_compaction_notice(db, ticket)


def _set_recovery_card_stage(db, ticket, text):
    db.execute(
        """UPDATE progress_cards SET stage=?,ping_at=0,version=version+1
        WHERE ticket=? AND mode='card' AND finish_color IS NULL""",
        (text, ticket),
    )


def _clear_manual_compaction_notice(db, ticket):
    db.execute(
        """UPDATE progress_cards SET stage='正在继续处理',ping_at=0,version=version+1
        WHERE ticket=? AND stage=? AND mode='card' AND finish_color IS NULL""",
        (ticket, SILENT_STALL_MANUAL_COMPACT_QUEUED),
    )


def _write_recovery_stage(db, ticket, stage):
    db.execute(
        """UPDATE upstream_recoveries SET stage=?,next_retry_at=0,
        request_id=NULL,prompt=NULL,updated_at=? WHERE ticket=?""",
        (stage, time.time(), ticket),
    )


def _defer_fallback_check(db, ticket):
    now = time.time()
    with db:
        db.execute(
            """UPDATE upstream_recoveries SET stage='fallback_reconciling',next_retry_at=?,updated_at=?
            WHERE ticket=? AND stage IN ('fallback_dispatching','fallback_reconciling')""",
            (now + UPSTREAM_RETRY_BACKOFF_SECONDS, now, ticket),
        )


def _fused_card_text(bridge, event, uncertain, *, reason="network_error"):
    controls = bridge.progress_scope(event)
    if uncertain:
        return UPSTREAM_UNCERTAIN if controls else UPSTREAM_UNCERTAIN_REPLY
    if reason == "silent_stall":
        return SILENT_STALL_FUSED if controls else SILENT_STALL_FUSED_REPLY
    return UPSTREAM_FUSED if controls else UPSTREAM_FUSED_REPLY


def _fuse_recovery(bridge, db, ticket, event, *, uncertain=False, reason=None):
    if _recovery_source(db, ticket):
        row = db.execute(
            "SELECT reason FROM upstream_recoveries WHERE ticket=? AND stage!='superseded'",
            (ticket,),
        ).fetchone()
        if row:
            resolved_reason = reason or row[0] or "network_error"
            bridge.finish_progress(
                db, ticket, _fused_card_text(bridge, event, uncertain, reason=resolved_reason), color="orange"
            )


def _recovery_source(db, ticket):
    return db.execute(
        """SELECT i.event,w.owner_chat FROM inbox i JOIN work w USING(ticket)
        WHERE ticket=? AND i.state='claimed' AND NULLIF(w.owner_chat,'') IS NOT NULL
        AND NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=i.ticket)""",
        (ticket,),
    ).fetchone()


def _authorized_recovery(bridge, event):
    if event.get("sender_id") != bridge.OWNER:
        return False
    cfg = bridge.config()
    return bridge.accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True)


def _read_owner_history(bridge, session):
    history = bridge.telemetry._read_history(session, time.monotonic() + 4, 100)
    if not history or not isinstance(history.get("working"), bool):
        raise RecoveryHistoryUnavailable("Orca session history unavailable")
    return history


def stop_recovery_window(bridge, session, ticket, *, confirm=False):
    try:
        history = _read_owner_history(bridge, session)
        if confirm and _compaction_in_flight(bridge, history):
            return False
        queued = [
            item["messageId"]
            for item in history.get("queuedMessages") or ()
            if bridge.telemetry._user_matches_ticket(item.get("body") or {}, ticket)
        ]
        deleted = []
        for message in queued:
            result = bridge.windows.orca_runtime.mutate_session(
                "agentSession.queuedMessageDelete", session, history["fence"], {"messageId": message}, timeout=4
            )
            deleted.append(result.get("deleted") is True or result.get("disposition") == "withdrawn")
        if queued:
            history = _read_owner_history(bridge, session)
        turn = (history.get("latestTurn") or {}).get("turn") or {}
        if history["working"] and bridge.telemetry._in_ticket(history.get("items", []), turn, ticket):
            result = bridge.windows.orca_runtime.mutate_session(
                "agentSession.cancel", session, history["fence"], {"turnId": turn["turnId"]}, timeout=4
            )
            if confirm:
                for _ in range(4):
                    time.sleep(0.1)
                    latest = _read_owner_history(bridge, session)
                    if not _ticket_live(bridge, latest, ticket) and not _compaction_in_flight(bridge, latest):
                        return True
                return False
            return result.get("cancelled") is True
        if confirm:
            return (
                all(deleted)
                and not _ticket_live(bridge, history, ticket)
                and not _compaction_in_flight(bridge, history)
            )
        return bool(deleted) and all(deleted)
    except _RECOVERY_ERRORS:
        return False


def _ticket_live(bridge, history, ticket):
    if any(
        bridge.telemetry._user_matches_ticket(item.get("body") or {}, ticket)
        for item in history.get("queuedMessages") or ()
    ):
        return True
    if not history["working"]:
        return False
    turn = (history.get("latestTurn") or {}).get("turn") or {}
    user_id = turn.get("userItemId")
    user = next((item for item in history.get("items", []) if user_id and item.get("itemId") == user_id), None)
    return user is None or bridge.telemetry._user_matches_ticket(user.get("body") or {}, ticket)


def _owner_cursor_matches(bridge, history, expected, failure_key, owner):
    current = bridge.telemetry.history_turn_identity(history)
    if expected is not None:
        return current == expected
    failed_session, _, item_id = (failure_key or "").partition("/")
    return failed_session == owner and item_id and item_id in current


def _idle_history(history):
    return (
        history["working"] is False
        and not history.get("queuedMessages")
        and ((history.get("latestTurn") or {}).get("turn") or {}).get("state") != "running"
    )


def recovery_compaction_is_idle(bridge, db, ticket):
    with db:
        recovery_schema(db)
        row = db.execute(
            """SELECT w.owner_chat,r.compacted,r.stage FROM work w
            LEFT JOIN upstream_recoveries r USING(ticket) WHERE w.ticket=?""",
            (ticket,),
        ).fetchone()
    if not row:
        return True
    owner, compacted, stage = row
    pending = compacted in (2, 4, 5)
    if not owner:
        return not pending
    try:
        history = _read_owner_history(bridge, owner)
    except _RECOVERY_ERRORS:
        return not pending
    if stage == _MANUAL_COMPACTION_PENDING:
        return _manual_compaction_settled(bridge, history)
    if _compaction_in_flight(bridge, history):
        return False
    # A compaction may have no readable receipt. Require a quiescent owner window before replacing the work.
    return not pending or (_idle_history(history) and not history.get("actionablePromptIds"))


def _owner_session_ready(
    bridge,
    db,
    ticket,
    owner,
    expected,
    failure_key,
    stage,
    prompt,
    *,
    reason="network_error",
    compacted=0,
    request_id=None,
):
    """Return the idle owner history when recovery still owns the turn."""
    history = _read_owner_history(bridge, owner)
    latest = history.get("latestTurn") or {}
    if _idle_history(history) and _owner_cursor_matches(bridge, history, expected, failure_key, owner):
        return history
    user_item = (latest.get("turn") or {}).get("userItemId")
    delivered_item = next(
        (item for item in history.get("items", []) if user_item and item.get("itemId") == user_item), {}
    )
    accepted_retry = stage == "retry_dispatching" and any(
        bridge.telemetry._visible_message_text(item.get("body") or {}) == prompt
        for item in (delivered_item, *(history.get("queuedMessages") or ()))
    )
    with db:
        if accepted_retry:
            _record_retry_delivered(db, ticket, request_id, reason=reason, compacted=(compacted == 1))
        else:
            _clear_recovery(db, ticket, request_id=request_id)
    return False


def _only_compact_queue(bridge, history):
    return not history.get("actionablePromptIds") and all(
        _queued_compact(bridge, item) for item in history.get("queuedMessages") or () if item.get("state") != "returned"
    )


def _queued_compact(bridge, item):
    if item.get("state") == "returned":
        return False
    text = bridge.windows._item_visible_text(item.get("body") or {}).strip().lower()
    return text == "/compact" or text.startswith("/compact ")


def _compaction_in_flight(bridge, history):
    turn = (history.get("latestTurn") or {}).get("turn") or {}
    return ((history["working"] or turn.get("state") == "running") and bridge.windows.is_compact_turn(history)) or any(
        _queued_compact(bridge, item) for item in history.get("queuedMessages") or ()
    )


def _manual_compaction_settled(bridge, history):
    if _compaction_in_flight(bridge, history):
        return False
    if not history["working"]:
        return True
    turn = (history.get("latestTurn") or {}).get("turn") or {}
    user_item = turn.get("userItemId")
    return bool(
        user_item and any(item.get("itemId") == user_item and item.get("body") for item in history.get("items", ()))
    )


def _only_compact_activity(bridge, history):
    return bridge.windows.is_compact_turn(history) and _only_compact_queue(bridge, history)


def _compact_turn_matches_operation(history, operation_id):
    turn = (history.get("latestTurn") or {}).get("turn") or {}
    user_item = turn.get("userItemId")
    if not operation_id or not user_item:
        return False
    if user_item == "orca:" + operation_id:
        return True
    return any(
        isinstance(entry, dict)
        and operation_id in (entry.get("clientMessageId"), entry.get("queuedMessageId"))
        and user_item == (entry.get("providerItemId") or "orca:" + (entry.get("clientMessageId") or ""))
        for entry in history.get("submissions") or ()
    )


def _queued_message_matches_operation(item, operation_id):
    return bool(
        operation_id
        and (
            operation_id in (item.get("messageId"), item.get("clientMessageId"))
            or item.get("itemId") == "orca:" + operation_id
        )
    )


def _waiting_for_queued_compact(bridge, history, expected, failure_key, owner, operation_id):
    same_turn = _owner_cursor_matches(bridge, history, expected, failure_key, owner)
    if not same_turn and not bridge.windows.is_compact_turn(history):
        return False
    same_idle_turn = (
        same_turn
        and history.get("working") is False
        and ((history.get("latestTurn") or {}).get("turn") or {}).get("state") != "running"
        and not history.get("actionablePromptIds")
    )
    for item in history.get("queuedMessages") or ():
        if not _queued_compact(bridge, item):
            continue
        if same_idle_turn or _queued_message_matches_operation(item, operation_id):
            return True
    return False


def _owner_ready_for_fallback(bridge, owner_history, expected, failure_key, owner):
    return _idle_history(owner_history) and _owner_cursor_matches(bridge, owner_history, expected, failure_key, owner)


def _clear_recovery(db, ticket, *, request_id=None):
    deleted = db.execute(
        "DELETE FROM upstream_recoveries WHERE ticket=? AND (? IS NULL OR request_id=?)",
        (ticket, request_id, request_id),
    ).rowcount
    if not deleted:
        return
    placeholders = ",".join("?" for _ in UPSTREAM_BLUE_STAGES)
    db.execute(
        f"""UPDATE progress_cards SET stage=?,ping_at=?,version=version+1
        WHERE ticket=? AND stage IN ({placeholders}) AND finish_color IS NULL""",
        ("正在继续处理", time.time() + 60, ticket, *UPSTREAM_BLUE_STAGES),
    )


def _revoke_compact_recovery(bridge, db, ticket, history, operation_id):
    owned_queued = any(
        _queued_compact(bridge, item) and _queued_message_matches_operation(item, operation_id)
        for item in history.get("queuedMessages") or ()
    )
    with db:
        if owned_queued:
            _write_recovery_stage(db, ticket, _MANUAL_COMPACTION_PENDING)
            _set_recovery_card_stage(db, ticket, SILENT_STALL_MANUAL_COMPACT_QUEUED)
        else:
            _clear_recovery(db, ticket)


def _fallback_prompt(bridge, db, ticket, event):
    snapshot = (
        db.execute("SELECT payload FROM preclaim_dispatch WHERE ticket=?", (ticket,)).fetchone()
        if bridge.windows._has_table(db, "preclaim_dispatch")
        else None
    )
    payload = (
        json.loads(snapshot[0])
        if snapshot
        else {
            "ticket": ticket,
            "content": event["content"],
            "text": event["content"],
            "chat_type": event["chat_type"],
            "chat_id": event["chat_id"],
            "room": event["chat_id"],
            "message_id": event["message_id"],
            "sender": event["sender_id"],
            "quoted_message": event.get("_quoted_message"),
            "media": event.get("_media"),
            **bridge.resolve_sender_identity(event["sender_id"], event),
        }
    )
    payload["supplements"] = bridge.conversation.additions(db, ticket)
    return bridge.fastpath.build_preclaimed_prompt(payload, bridge.BASE / "automation-prompt.txt")


def _reserve_recovery_send(
    bridge, db, ticket, stage, prompt, *, fallback=None, reason="network_error", retry_worker=None
):
    request_id = str(uuid.uuid4())
    with db:
        generation = None
        if fallback is not None:
            generation = bridge.model_switch.bump_work_generation(db, ticket)
            if reason == "silent_stall":
                prompt = (
                    f"飞书收件 {ticket}/静默恢复2。原窗口重试后仍未产生有效输出，已切换新窗口接续原任务。"
                    "先核对已有产物和已完成的外部操作，读取 updates 合并最新补充。"
                    f"执行 bridge.py 写操作时设置 PIKA_WORK_GENERATION={generation}。"
                    f"完成后用 bridge.py reply {ticket} 回复飞书。\n" + prompt
                )
            else:
                prompt = (
                    f"飞书收件 {ticket}/网络恢复2。原窗口因网络中断，请接续原任务。"
                    "先核对已有产物和已完成的外部操作，读取 updates 合并最新补充。"
                    f"执行 bridge.py 写操作时设置 PIKA_WORK_GENERATION={generation}。"
                    f"完成后用 bridge.py reply {ticket} 回复飞书。\n" + prompt
                )
        db.execute(
            """UPDATE upstream_recoveries SET stage=?,request_id=?,prompt=?,
            fallback_session=?,delivery_generation=?,retry_worker=?,next_retry_at=0,updated_at=? WHERE ticket=?""",
            (stage, request_id, prompt, fallback, generation, retry_worker, time.time(), ticket),
        )
    return request_id, prompt, generation


def _start_fallback(db, ticket, failure_key, cursor, *, reason="network_error"):
    _write_recovery_stage(db, ticket, "fallback_opening")
    db.execute(
        "UPDATE upstream_recoveries SET attempts=2,failed_turn=?,owner_turn=?,reason=? WHERE ticket=?",
        (failure_key, cursor, reason, ticket),
    )


def _record_retry_delivered(db, ticket, request_id, *, reason="network_error", compacted=False):
    changed = db.execute(
        """UPDATE upstream_recoveries SET stage='retried',next_retry_at=0,request_id=NULL,prompt=NULL,updated_at=?
        WHERE ticket=? AND stage='retry_dispatching' AND request_id=?""",
        (time.time(), ticket, request_id),
    ).rowcount
    if not changed:
        return
    db.execute(
        """UPDATE work SET worker=NULL WHERE ticket=? AND COALESCE(worker,'') = (
        SELECT retry_worker FROM upstream_recoveries WHERE ticket=work.ticket)""",
        (ticket,),
    )
    if reason == "silent_stall":
        stage_text = SILENT_STALL_RETRIED if compacted else SILENT_STALL_RETRIED_NO_COMPACT
    else:
        stage_text = UPSTREAM_RETRIED
    _set_recovery_card_stage(db, ticket, stage_text)


def _send_recovery(bridge, session, prompt, request_id, before_send):
    try:
        return bridge.windows.send_recovery(session, prompt, request_id, before_send=before_send)
    except bridge.windows.RecoverySendUncertain as exc:
        try:
            return bridge.windows.send_recovery(session, prompt, request_id, before_send=before_send)
        except bridge.windows.RecoverySendUncertain:
            raise
        except (OSError, ValueError, KeyError, TypeError) as replay_error:
            raise exc from replay_error


def _record_fallback_delivered(
    bridge, db, ticket, event, owner, session, generation, request_id, *, reason="network_error"
):
    with db:
        bridge.windows.schema(db)
        changed = db.execute(
            """UPDATE work SET owner_chat=?,worker=NULL
            WHERE ticket=? AND owner_chat=? AND generation=?
            AND EXISTS(SELECT 1 FROM rooms WHERE session=?)
            AND EXISTS(SELECT 1 FROM upstream_recoveries r JOIN inbox i USING(ticket)
                WHERE r.ticket=work.ticket AND r.stage IN ('fallback_dispatching','fallback_reconciling') AND r.request_id=?
                AND i.state='claimed')""",
            (session, ticket, owner, generation, session, request_id),
        ).rowcount
        if changed:
            db.execute(
                """INSERT INTO routes(ticket,marker,method,created,brief)
                SELECT ?,marker,'upstream-fallback',?,? FROM rooms WHERE session=?
                ON CONFLICT(ticket) DO UPDATE SET marker=excluded.marker,method=excluded.method""",
                (ticket, int(event["create_time"]), event["content"][:240], session),
            )
            db.execute(
                """UPDATE routes SET marker=(SELECT marker FROM rooms WHERE session=?)
                WHERE method='follow' AND ticket IN (SELECT ticket FROM work WHERE parent=?)""",
                (session, ticket),
            )
            if bridge.windows._has_table(db, "preclaim_dispatch"):
                db.execute("UPDATE preclaim_dispatch SET delivered=1 WHERE ticket=?", (ticket,))
            db.execute(
                """INSERT OR IGNORE INTO private_sessions SELECT ?
                WHERE EXISTS(SELECT 1 FROM private_sessions WHERE session=?)""",
                (session, owner),
            )
            db.execute(
                """UPDATE upstream_recoveries SET stage='fallback_dispatched',next_retry_at=0,
                prompt=NULL,updated_at=? WHERE ticket=?""",
                (time.time(), ticket),
            )
            fallback_stage = SILENT_STALL_FALLBACK if reason == "silent_stall" else UPSTREAM_FALLBACK
            _set_recovery_card_stage(db, ticket, fallback_stage)
    if not changed:
        _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)


def _fallback_delivery(bridge, session, history, prompt):
    page = history
    deadline = time.monotonic() + 4
    unresolved = False
    for _ in range(3):
        queue = [item for item in page.get("queuedMessages") or () if item.get("state") != "returned"]
        submissions = {
            item.get("providerItemId") or "orca:" + item.get("clientMessageId", ""): item.get("dispatchState")
            for item in page.get("submissions", [])
        }
        for item in (*page.get("items", []), *queue):
            body = item.get("body") or {}
            if body.get("role") != "user" or bridge.telemetry._visible_message_text(body) != prompt:
                continue
            state = submissions.get(item.get("itemId"))
            if state in ("pending", "unknown"):
                unresolved = True
            elif state != "rejected":
                return "delivered"
        if page.get("hasOlder") is False:
            return "unknown" if unresolved else "absent"
        cursor = (page.get("window") or {}).get("oldest")
        if not cursor:
            break
        try:
            reply = bridge.telemetry._read(
                "agentSession.history", session, deadline, direction="before", cursor=cursor, limit=200
            )
        except _RECOVERY_ERRORS:
            break
        if reply.get("ok") is not True or not reply.get("page"):
            break
        page = reply["page"]
    return "unknown"


def _wait_for_compaction(db, ticket, cursor, *, queued=False):
    with db:
        # Keep updated_at at the attempt reservation so polling cannot extend the deadline.
        db.execute(
            """UPDATE upstream_recoveries SET owner_turn=?,compacted=?,next_retry_at=? WHERE ticket=?""",
            (cursor, 5 if queued else 2, time.time() + UPSTREAM_RETRY_BACKOFF_SECONDS, ticket),
        )


def _recovery_worker_status(bridge, db, ticket, owner):
    """Return the worker binding and True (busy), False (idle), or None (unknown)."""
    row = db.execute("SELECT worker FROM work WHERE ticket=?", (ticket,)).fetchone()
    if not row:
        return None, None
    (worker,) = row
    try:
        live = bridge.telemetry.inspect_live(owner, ticket, worker=worker, max_steps=0)
    except _RECOVERY_ERRORS:
        return worker, None
    if live["worker_active"]:
        return worker, True
    return worker, None if live["worker_activity_unknown"] else False


def dispatch_recovery(bridge, db, ticket):
    source = _recovery_source(db, ticket)
    if not source:
        return
    raw, owner = source
    event = json.loads(raw)
    row = db.execute(
        """SELECT stage,fallback_session,request_id,prompt,delivery_generation,
        failed_turn,owner_turn,reason,compacted,updated_at,retry_worker,compact_operation_id
        FROM upstream_recoveries WHERE ticket=?""",
        (ticket,),
    ).fetchone()
    if not row or row[0] not in _RECOVERY_PENDING:
        return
    (
        stage,
        session,
        request_id,
        prompt,
        generation,
        failure_key,
        cursor,
        reason,
        compacted,
        updated_at,
        retry_worker,
        compact_operation_id,
    ) = row
    reason = reason or "network_error"
    compacted = compacted or 0
    did_compact = compacted == 1
    if not _authorized_recovery(bridge, event):
        with db:
            if generation is None:
                _clear_recovery(db, ticket)
            else:
                _write_recovery_stage(db, ticket, "superseded")
        return
    reconciling_compaction = stage == "retry_scheduled" and reason == "silent_stall" and compacted in (2, 4, 5)
    expired = reconciling_compaction and time.time() >= updated_at + SILENT_STALL_COMPACT_RECONCILE_SECONDS
    expected = json.loads(cursor) if cursor is not None else None
    if stage == "retry_scheduled":
        worker, worker_active = _recovery_worker_status(bridge, db, ticket, owner)
        if worker_active is not False:
            # Real worker activity takes precedence. A persisted queue marker may be stale.
            if reconciling_compaction:
                try:
                    history = _read_owner_history(bridge, owner)
                except RecoveryHistoryUnavailable:
                    return
                if (
                    history.get("latestTurn")
                    and not _owner_cursor_matches(bridge, history, expected, failure_key, owner)
                    and not bridge.windows.is_compact_turn(history)
                ):
                    _revoke_compact_recovery(bridge, db, ticket, history, compact_operation_id)
                elif (
                    expired
                    and worker_active is None
                    and _waiting_for_queued_compact(bridge, history, expected, failure_key, owner, compact_operation_id)
                ):
                    _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
            return
        retry_worker = worker or ""
    replaying_retry = stage == "retry_dispatching"
    replaying_fallback = stage == "fallback_dispatching"
    # State 4 reserves the attempt before sending. State 5 waits for the queued command to start.
    if reconciling_compaction:
        try:
            owner_history = _read_owner_history(bridge, owner)
        except RecoveryHistoryUnavailable:
            return
        if _idle_history(owner_history):
            if bridge.windows.is_compact_turn(owner_history):
                if not _compact_turn_matches_operation(owner_history, compact_operation_id):
                    if expired:
                        _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
                    else:
                        _wait_for_compaction(db, ticket, cursor)
                    return
                expected = bridge.telemetry.history_turn_identity(owner_history)
                cursor = json.dumps(expected)
                did_compact = bridge.windows.compact_turn_succeeded(owner_history)
                compacted = 1 if did_compact else 3
                with db:
                    db.execute(
                        "UPDATE upstream_recoveries SET owner_turn=?,compacted=?,updated_at=? WHERE ticket=?",
                        (cursor, compacted, time.time(), ticket),
                    )
            elif _owner_cursor_matches(bridge, owner_history, expected, failure_key, owner):
                compacted = 3
                did_compact = False
                with db:
                    db.execute(
                        "UPDATE upstream_recoveries SET compacted=3,updated_at=? WHERE ticket=?", (time.time(), ticket)
                    )
            else:
                with db:
                    _clear_recovery(db, ticket)
                return
        elif _waiting_for_queued_compact(bridge, owner_history, expected, failure_key, owner, compact_operation_id):
            if expired:
                _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
            else:
                _wait_for_compaction(db, ticket, cursor, queued=True)
            return
        elif _only_compact_activity(bridge, owner_history):
            if expired:
                _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
                return
            if not _compact_turn_matches_operation(owner_history, compact_operation_id):
                _wait_for_compaction(db, ticket, cursor)
                return
            if compacted in (4, 5) or not _owner_cursor_matches(bridge, owner_history, expected, failure_key, owner):
                compact_cursor = json.dumps(bridge.telemetry.history_turn_identity(owner_history))
                _wait_for_compaction(db, ticket, compact_cursor)
                return
            turn = (owner_history.get("latestTurn") or {}).get("turn") or {}
            try:
                if (
                    owner_history.get("working") is True
                    and turn.get("turnId")
                    and owner_history.get("fence") is not None
                ):
                    bridge.windows.orca_runtime.mutate_session(
                        "agentSession.cancel", owner, owner_history["fence"], {"turnId": turn["turnId"]}, timeout=4
                    )
                owner_history = _read_owner_history(bridge, owner)
            except _RECOVERY_ERRORS:
                _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
                return
            if not _owner_ready_for_fallback(bridge, owner_history, expected, failure_key, owner):
                _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
                return
            with db:
                _start_fallback(db, ticket, failure_key, cursor, reason=reason)
            stage = "fallback_opening"
        else:
            _revoke_compact_recovery(bridge, db, ticket, owner_history, compact_operation_id)
            return

    def check_retry_owner():
        return _owner_session_ready(
            bridge,
            db,
            ticket,
            owner,
            expected,
            failure_key,
            stage,
            prompt,
            reason=reason,
            compacted=compacted,
            request_id=request_id,
        )

    if stage in ("retry_scheduled", "retry_dispatching"):
        owner_history = check_retry_owner()
        if not owner_history:
            return
    if stage == "retry_scheduled":
        if reason == "silent_stall" and compacted == 0:
            failed_session, _, _ = (failure_key or "").partition("/")
            if failed_session == owner:
                expected = bridge.telemetry.history_turn_identity(owner_history)
                cursor = json.dumps(expected)
                with db:
                    db.execute(
                        """UPDATE upstream_recoveries SET compacted=4,owner_turn=?,updated_at=?,compact_operation_id=NULL
                        WHERE ticket=?""",
                        (cursor, time.time(), ticket),
                    )
                compact_operation_id = None

                def send_compact(session, text):
                    nonlocal compact_operation_id
                    receipt = bridge.windows.send(session, text)
                    queued = isinstance(receipt, dict) and receipt.get("delivery") == "admitted_queued"
                    chat = receipt.get("chat") if isinstance(receipt, dict) else None
                    operation_id = chat.get("operationId") if isinstance(chat, dict) else None
                    operation_id = operation_id if isinstance(operation_id, str) and operation_id else None
                    if operation_id or queued:
                        with db:
                            changed = db.execute(
                                """UPDATE upstream_recoveries SET compact_operation_id=?,compacted=?
                                WHERE ticket=? AND stage='retry_scheduled' AND compacted=4""",
                                (operation_id, 5 if queued else 4, ticket),
                            ).rowcount
                        if changed:
                            compact_operation_id = operation_id
                    return receipt

                compact_res = bridge.windows.compact_session(
                    owner,
                    db=db,
                    wait_timeout=SILENT_STALL_COMPACT_TIMEOUT_SECONDS,
                    force=True,
                    expected_turn=expected,
                    send_fn=send_compact,
                )
                if (compact_res or {}).get("reason") in ("turn_changed", "busy", "already_compacted_turn"):
                    with db:
                        _clear_recovery(db, ticket)
                    return
                try:
                    after_history = _read_owner_history(bridge, owner)
                except RecoveryHistoryUnavailable:
                    return
                after_identity = bridge.telemetry.history_turn_identity(after_history)
                owned_compact = _compact_turn_matches_operation(after_history, compact_operation_id)
                if _idle_history(after_history):
                    compact_turn = bridge.windows.is_compact_turn(after_history)
                    if compact_turn and not owned_compact:
                        _wait_for_compaction(db, ticket, cursor)
                        return
                    if compact_turn or after_identity == expected:
                        expected = after_identity
                        cursor = json.dumps(expected)
                        did_compact = (
                            bridge.windows.compact_turn_succeeded(after_history)
                            if compact_turn
                            else (compact_res or {}).get("action") == "compacted"
                        )
                        compacted = 1 if did_compact else 3
                        with db:
                            db.execute(
                                """UPDATE upstream_recoveries SET owner_turn=?,compacted=?,updated_at=?
                                WHERE ticket=?""",
                                (cursor, compacted, time.time(), ticket),
                            )
                    else:
                        with db:
                            _clear_recovery(db, ticket)
                        return
                elif _waiting_for_queued_compact(
                    bridge, after_history, expected, failure_key, owner, compact_operation_id
                ):
                    _wait_for_compaction(db, ticket, cursor, queued=True)
                    return
                elif _only_compact_activity(bridge, after_history):
                    _wait_for_compaction(db, ticket, json.dumps(after_identity) if owned_compact else cursor)
                    return
                else:
                    _revoke_compact_recovery(bridge, db, ticket, after_history, compact_operation_id)
                    return
            else:
                compacted = 3
                did_compact = False
                with db:
                    db.execute(
                        "UPDATE upstream_recoveries SET compacted=3,updated_at=? WHERE ticket=?", (time.time(), ticket)
                    )
        current_generation = bridge.model_switch.get_work_generation(db, ticket)
        if reason == "silent_stall":
            compact_note = "已先执行 /compact 压缩上下文，" if did_compact else ""
            prompt = (
                f"飞书收件 {ticket}/静默恢复1。上次窗口未产生有效回复（outputTokens=0），"
                f"{compact_note}请自动续跑原任务。"
                f"先核对已完成的动作并读取 updates 合并补充。执行 bridge.py 写操作时"
                f"设置 PIKA_WORK_GENERATION={current_generation}，完成后用 bridge.py reply {ticket} 回复飞书。"
            )
        else:
            prompt = (
                f"飞书收件 {ticket}/网络恢复1。上次因网络中断，请自动续跑原任务。"
                f"先核对已完成的动作并读取 updates 合并补充。执行 bridge.py 写操作时"
                f"设置 PIKA_WORK_GENERATION={current_generation}，完成后用 bridge.py reply {ticket} 回复飞书。"
            )
        request_id, prompt, _ = _reserve_recovery_send(
            bridge, db, ticket, "retry_dispatching", prompt, reason=reason, retry_worker=retry_worker
        )
        stage = "retry_dispatching"
    if stage == "retry_dispatching":

        def can_send_retry():
            worker, worker_active = _recovery_worker_status(bridge, db, ticket, owner)
            if not check_retry_owner():
                return False
            # Older reservations have no worker snapshot. Replay their existing request without clearing a binding.
            if retry_worker is not None and (worker or "") != retry_worker:
                with db:
                    _clear_recovery(db, ticket, request_id=request_id)
                return False
            return worker_active is False and bool(
                db.execute(
                    """SELECT 1 FROM upstream_recoveries r JOIN work w USING(ticket)
                    WHERE r.ticket=? AND r.stage='retry_dispatching' AND r.request_id=? AND w.worker IS ?""",
                    (ticket, request_id, worker),
                ).fetchone()
            )

        try:
            _send_recovery(bridge, owner, prompt, request_id, can_send_retry)
        except (bridge.windows.RecoverySendCancelled, RecoveryHistoryUnavailable):
            return
        except bridge.windows.RecoverySendUncertain:
            _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
            return
        except _RECOVERY_ERRORS as exc:
            if replaying_retry and not isinstance(exc, bridge.windows.CliFailure):
                _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
                return
            with db:
                _start_fallback(db, ticket, failure_key, cursor, reason=reason)
            stage = "fallback_opening"
        else:
            with db:
                _record_retry_delivered(db, ticket, request_id, reason=reason, compacted=did_compact)
            return
    if stage == "fallback_opening":
        _, worker_active = _recovery_worker_status(bridge, db, ticket, owner)
        if worker_active is not False:
            return
        try:
            owner_history = _read_owner_history(bridge, owner)
        except RecoveryHistoryUnavailable:
            return
        if not _owner_ready_for_fallback(bridge, owner_history, expected, failure_key, owner):
            with db:
                _clear_recovery(db, ticket)
            return
        if not session:
            try:
                open_kwargs = {
                    "room": f"{event['chat_type']}/{event['chat_id']}/recovery/{ticket}",
                    "title": "静默恢复" if reason == "silent_stall" else "网络恢复",
                    "stamp": int(time.time() * 1000),
                    "marker": bridge.progress.digest("upstream-recovery:" + ticket)[:24],
                }
                if reason != "silent_stall":
                    open_kwargs.update(
                        agent=bridge.windows.FALLBACK_AGENT, model=bridge.windows.FALLBACK_MODEL, effort="medium"
                    )
                session = bridge.windows.open_window_for_target(db, **open_kwargs)["session"]
            except _RECOVERY_ERRORS:
                _fuse_recovery(bridge, db, ticket, event, reason=reason)
                return
            with db:
                db.execute(
                    """UPDATE upstream_recoveries SET fallback_session=?,updated_at=?
                    WHERE ticket=? AND stage='fallback_opening'""",
                    (session, time.time(), ticket),
                )
        try:
            prompt = _fallback_prompt(bridge, db, ticket, event)
        except _RECOVERY_ERRORS:
            _fuse_recovery(bridge, db, ticket, event, reason=reason)
            return
        try:
            owner_history = _read_owner_history(bridge, owner)
        except RecoveryHistoryUnavailable:
            return
        if not _owner_ready_for_fallback(bridge, owner_history, expected, failure_key, owner):
            with db:
                _clear_recovery(db, ticket)
            return
        request_id, prompt, generation = _reserve_recovery_send(
            bridge, db, ticket, "fallback_dispatching", prompt, fallback=session, reason=reason
        )
        stage = "fallback_dispatching"
    if stage in ("fallback_dispatching", "fallback_reconciling"):
        if not bridge.model_switch.check_work_generation(db, ticket, generation):
            _fuse_recovery(bridge, db, ticket, event, uncertain=True, reason=reason)
            return
    if stage == "fallback_reconciling":
        try:
            history = _read_owner_history(bridge, session)
            delivery = _fallback_delivery(bridge, session, history, prompt)
        except RecoveryHistoryUnavailable:
            delivery = "unknown"
        if delivery == "delivered":
            _record_fallback_delivered(bridge, db, ticket, event, owner, session, generation, request_id, reason=reason)
        else:
            _defer_fallback_check(db, ticket)
        return
    if stage == "fallback_dispatching":

        def can_send_fallback():
            fallback_history = _read_owner_history(bridge, session)
            delivery = _fallback_delivery(bridge, session, fallback_history, prompt)
            if delivery == "delivered":
                _record_fallback_delivered(
                    bridge, db, ticket, event, owner, session, generation, request_id, reason=reason
                )
                return False
            _, worker_active = _recovery_worker_status(bridge, db, ticket, owner)
            owner_history = _read_owner_history(bridge, owner)
            owner_unchanged = _owner_ready_for_fallback(bridge, owner_history, expected, failure_key, owner)
            if not owner_unchanged and _idle_history(fallback_history) and delivery == "absent":
                with db:
                    db.execute(
                        "UPDATE work SET generation=generation-1 WHERE ticket=? AND generation=?", (ticket, generation)
                    )
                    _clear_recovery(db, ticket)
                return False
            if not owner_unchanged or not _idle_history(fallback_history):
                raise RecoveryHistoryUnavailable("Orca fallback delivery could not be reconciled")
            if worker_active is False:
                return True
            if delivery == "absent":
                now = time.time()
                with db:
                    released = db.execute(
                        """UPDATE upstream_recoveries SET stage='fallback_opening',request_id=NULL,prompt=NULL,
                        delivery_generation=NULL,next_retry_at=?,updated_at=?
                        WHERE ticket=? AND stage='fallback_dispatching' AND request_id=?""",
                        (now + UPSTREAM_RETRY_BACKOFF_SECONDS, now, ticket, request_id),
                    ).rowcount
                    if released:
                        db.execute(
                            "UPDATE work SET generation=generation-1 WHERE ticket=? AND generation=?",
                            (ticket, generation),
                        )
            return False

        try:
            if not can_send_fallback():
                return
        except RecoveryHistoryUnavailable:
            return
        try:
            bridge.windows.send_recovery(session, prompt, request_id, before_send=can_send_fallback)
        except (bridge.windows.RecoverySendCancelled, RecoveryHistoryUnavailable):
            return
        except bridge.windows.RecoverySendUncertain:
            _defer_fallback_check(db, ticket)
            return
        except _RECOVERY_ERRORS as exc:
            if replaying_fallback and not isinstance(exc, bridge.windows.CliFailure):
                _defer_fallback_check(db, ticket)
            else:
                _fuse_recovery(bridge, db, ticket, event, reason=reason)
            return
        _record_fallback_delivered(bridge, db, ticket, event, owner, session, generation, request_id, reason=reason)


def observe_upstream_failure(bridge, db, ticket, event, live):
    if live.get("worker_activity_unknown") or live.get("worker_active") or not _authorized_recovery(bridge, event):
        return False
    row = db.execute("SELECT stage,failed_turn,reason FROM upstream_recoveries WHERE ticket=?", (ticket,)).fetchone()
    stage, previous, previous_reason = row or ("", None, None)
    if stage in _RECOVERY_POLLED or stage in ("superseded", "fused", "fused_uncertain"):
        return True
    failed_turn = live.get("upstream_failure_key")
    is_network = bool(live.get("upstream_network_error"))
    is_silent = bool(live.get("silent_stall"))
    if (not is_network and not is_silent) or not failed_turn:
        return False
    reason = live.get("recovery_reason") or ("network_error" if is_network else "silent_stall")
    if previous == failed_turn:
        return True
    source = _recovery_source(db, ticket)
    if not source:
        return False
    owner = source[1]
    history = _read_owner_history(bridge, owner)
    expected = live.get("owner_turn_identity")
    if (
        history["working"]
        or history.get("queuedMessages")
        or not _owner_cursor_matches(bridge, history, expected, failed_turn, owner)
    ):
        return True
    if stage == "fallback_dispatched":
        _fuse_recovery(bridge, db, ticket, event, reason=reason or previous_reason or "network_error")
        return True
    cursor = json.dumps(bridge.telemetry.history_turn_identity(history))
    with db:
        if stage == "retried":
            _start_fallback(db, ticket, failed_turn, cursor, reason=reason)
        else:
            now = time.time()
            backoff = SILENT_STALL_RETRY_BACKOFF_SECONDS if reason == "silent_stall" else UPSTREAM_RETRY_BACKOFF_SECONDS
            waiting_stage = SILENT_STALL_RETRY_WAITING if reason == "silent_stall" else UPSTREAM_RETRY_WAITING
            db.execute(
                """INSERT INTO upstream_recoveries(
                ticket,stage,attempts,next_retry_at,updated_at,failed_turn,owner_turn,reason,compacted)
                VALUES (?,'retry_scheduled',1,?,?,?,?,?,0)""",
                (ticket, now + backoff, now, failed_turn, cursor, reason),
            )
            _set_recovery_card_stage(db, ticket, waiting_stage)
    if stage == "retried":
        dispatch_recovery(bridge, db, ticket)
    return True


def _reconcile_manual_compaction(bridge, db, ticket, owner):
    try:
        settled = _manual_compaction_settled(bridge, _read_owner_history(bridge, owner))
    except _RECOVERY_ERRORS:
        settled = False
    with db:
        if settled:
            removed = db.execute(
                "DELETE FROM upstream_recoveries WHERE ticket=? AND stage=?", (ticket, _MANUAL_COMPACTION_PENDING)
            ).rowcount
            if removed:
                _clear_manual_compaction_notice(db, ticket)
        else:
            db.execute(
                "UPDATE upstream_recoveries SET next_retry_at=? WHERE ticket=? AND stage=?",
                (time.time() + UPSTREAM_RETRY_BACKOFF_SECONDS, ticket, _MANUAL_COMPACTION_PENDING),
            )


def run_due_recoveries(bridge, db, cycle):
    pending = db.execute(
        """SELECT r.ticket,r.next_retry_at FROM upstream_recoveries r JOIN inbox i USING(ticket)
        WHERE r.stage IN (?,?,?,?,?,?) AND i.state='claimed'
        AND NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=i.ticket)
        ORDER BY r.next_retry_at,r.updated_at""",
        _RECOVERY_POLLED,
    ).fetchall()
    now = time.time()
    for ticket, retry_at in cycle.rows("upstream", pending):
        if retry_at > now:
            continue
        with cycle.ticket(db, "upstream", ticket) as acquired:
            if not acquired:
                continue
            current = db.execute(
                """SELECT r.stage,w.owner_chat FROM upstream_recoveries r JOIN work w USING(ticket)
                WHERE r.ticket=? AND r.stage IN (?,?,?,?,?,?) AND r.next_retry_at<=?""",
                (ticket, *_RECOVERY_POLLED, now),
            ).fetchone()
            if current and current[0] == _MANUAL_COMPACTION_PENDING:
                _reconcile_manual_compaction(bridge, db, ticket, current[1])
            elif current:
                dispatch_recovery(bridge, db, ticket)
    return bool(pending)


_DISPATCH_REF = re.compile(r"dispatch:[A-Za-z0-9_-]+")


def _auto_bind_worker(bridge, db, ticket, live):
    if not isinstance(live, dict):
        return False
    discovered = live.get("discovered_worker")
    if not isinstance(discovered, str) or not _DISPATCH_REF.fullmatch(discovered):
        return False
    if not bridge.windows._has_table(db, "work") or not bridge.windows._has_table(db, "inbox"):
        return False
    row = db.execute(
        "SELECT w.worker, i.state FROM work w JOIN inbox i USING(ticket) WHERE w.ticket=?",
        (ticket,),
    ).fetchone()
    if not row:
        return False
    current_worker, inbox_state = row
    if inbox_state not in ("claimed", "await_choice", "owner_only"):
        return False
    if current_worker == discovered:
        return False
    if current_worker and current_worker != live.get("terminal_worker"):
        return False
    if db.in_transaction:
        updated = db.execute(
            "UPDATE work SET worker=? WHERE ticket=? AND COALESCE(worker,'')=?",
            (discovered, ticket, current_worker or ""),
        ).rowcount
    else:
        with db:
            updated = db.execute(
                "UPDATE work SET worker=? WHERE ticket=? AND COALESCE(worker,'')=?",
                (discovered, ticket, current_worker or ""),
            ).rowcount
    return bool(updated)


def observe_uncarded_recoveries(bridge, db, activity, cycle):
    if not activity:
        return False
    cutoff = (time.time() - bridge.progress.FIRST_CARD_SECONDS) * 1000
    candidates = db.execute(
        """SELECT i.ticket FROM inbox i JOIN work w USING(ticket)
        LEFT JOIN progress_cards c USING(ticket)
        LEFT JOIN upstream_recoveries r USING(ticket)
        WHERE i.state='claimed' AND NULLIF(w.owner_chat,'') IS NOT NULL AND w.created<=?
        AND (c.mode IS NULL OR c.mode IN ('new','text'))
        AND (r.stage IS NULL OR r.stage IN ('retried','fallback_dispatched'))
        AND NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=i.ticket)""",
        (cutoff,),
    ).fetchall()
    for (ticket,) in cycle.rows("upstream-without-card", candidates):
        with cycle.ticket(db, "upstream-without-card", ticket) as acquired:
            source = _recovery_source(db, ticket) if acquired else None
            if not source:
                continue
            event = json.loads(source[0])
            if _authorized_recovery(bridge, event):
                live = activity(ticket)
                _auto_bind_worker(bridge, db, ticket, live)
                observe_upstream_failure(bridge, db, ticket, event, live)
    return bool(candidates)


def _restore_recovery_card_stage(bridge, db, ticket, event):
    if event.get("sender_id") != bridge.OWNER:
        return
    row = db.execute("SELECT stage,reason,compacted FROM upstream_recoveries WHERE ticket=?", (ticket,)).fetchone()
    if row is None:
        return
    stage, reason, compacted = row
    reason = reason or "network_error"
    if stage in ("fused", "fused_uncertain"):
        text = _fused_card_text(bridge, event, stage == "fused_uncertain", reason=reason)
        db.execute(
            """UPDATE progress_cards SET stage=?,ping_at=NULL,finish_pending=1,
            finish_color='orange',version=version+1 WHERE ticket=?""",
            (text, ticket),
        )
    elif stage in _RECOVERY_PENDING:
        _set_recovery_card_stage(
            db, ticket, SILENT_STALL_RETRY_WAITING if reason == "silent_stall" else UPSTREAM_RETRY_WAITING
        )
    elif stage == _MANUAL_COMPACTION_PENDING:
        _set_recovery_card_stage(db, ticket, SILENT_STALL_MANUAL_COMPACT_QUEUED)
    elif stage == "retried":
        text = (
            UPSTREAM_RETRIED
            if reason != "silent_stall"
            else (SILENT_STALL_RETRIED if compacted == 1 else SILENT_STALL_RETRIED_NO_COMPACT)
        )
        _set_recovery_card_stage(db, ticket, text)
    elif stage == "fallback_dispatched":
        _set_recovery_card_stage(db, ticket, SILENT_STALL_FALLBACK if reason == "silent_stall" else UPSTREAM_FALLBACK)


def summarize_task_goal(bridge, db, ticket, event):
    bridge.progress_columns(db)
    query = "SELECT task_title,task_summary FROM progress_cards WHERE ticket=?"
    saved = db.execute(query, (ticket,)).fetchone()
    if (
        saved
        and bridge.task_goal.has_valid_summary(saved[1])
        and (not saved[0] or bridge.task_goal.has_valid_summary(saved[0]))
    ):
        return saved[0] or "", saved[1].strip()
    row = (
        db.execute("SELECT mid,question FROM work WHERE ticket=?", (ticket,)).fetchone()
        if bridge.windows._has_table(db, "work")
        else None
    )
    if row and event.get("message_id") and event["message_id"] != row[0]:
        original = (
            db.execute("SELECT event FROM inbox WHERE ticket=? AND mid=?", (ticket, row[0])).fetchone()
            if bridge.windows._has_table(db, "inbox")
            else None
        )
        event = json.loads(original[0] or "{}") if original else {}
    question = bridge.routing_event(event, "")["content"] if event.get("message_type") not in (None, "text") else None
    text = bridge.task_goal.clean(question or (row[1] if row else None) or event.get("content", ""))
    fallback = bridge.task_goal.fallback(text)
    with db:
        reserved = db.execute(
            """INSERT INTO progress_cards(ticket,mode,task_title,task_summary)
            VALUES (?,'new',?,?) ON CONFLICT(ticket) DO UPDATE
            SET task_title=excluded.task_title,task_summary=excluded.task_summary
            WHERE progress_cards.task_summary IS NULL
               OR TRIM(progress_cards.task_summary) = ''
               OR progress_cards.task_summary = ?""",
            (ticket, *fallback, saved[1] if saved else None),
        ).rowcount
    if not reserved:
        locked = db.execute(query, (ticket,)).fetchone()
        return (locked[0] or "", (locked[1] or "").strip()) if locked else fallback
    title, summary = bridge.task_goal.ask_magpie(text, fallback)
    if (title, summary) != fallback:
        with db:
            updated = db.execute(
                "UPDATE progress_cards SET task_title=?,task_summary=? WHERE ticket=? AND task_title IS ? AND task_summary=?",
                (title, summary, ticket, fallback[0], fallback[1]),
            ).rowcount
        if not updated:
            locked = db.execute(query, (ticket,)).fetchone()
            return (locked[0] or "", (locked[1] or "").strip()) if locked else (title, summary)
    return title, summary


def progress_scope(bridge, event):
    if event.get("sender_id") == bridge.OWNER:
        if event.get("chat_type") == "p2p" and event.get("chat_id") == bridge.OWNER_DM_CHAT:
            return "dm"
        if event.get("chat_type") == "group" and event.get("chat_id") in bridge.AUTO_TOPIC_GROUPS:
            return "group"
    return None


def remember_progress_origin(bridge, db, ticket, event):
    scope = bridge.progress_scope(event)
    if scope:
        db.execute(
            "UPDATE progress_cards SET task_origin=? WHERE ticket=? AND task_origin IS NULL",
            (json.dumps(event, ensure_ascii=False), ticket),
        )
    return scope


def _totems_path(bridge, db=None, *, must_exist=False):
    path = bridge.PRIVATE / "totems.sqlite"
    if db is not None and bridge.PRIVATE == bridge._DEFAULT_PRIVATE:
        row = db.execute("PRAGMA database_list").fetchone()
        db_file = row[2] if row else ""
        if not db_file or Path(db_file).resolve() != (bridge.PRIVATE / "bridge.sqlite").resolve():
            return None
    if must_exist and not path.is_file():
        return None
    return path


def _ticket_is_owner(bridge, db, ticket, event=None, *, store=None):
    if isinstance(event, dict) and event.get("sender_id") == bridge.OWNER:
        return True
    if db is not None and bridge.windows._has_table(db, "fastpath_origins"):
        row = db.execute("SELECT sender FROM fastpath_origins WHERE ticket=?", (ticket,)).fetchone()
        if row:
            return row[0] == bridge.OWNER
    if store is not None and store.topic_for_ticket(ticket):
        return True
    return False


def ticket_totem_label(bridge, db, ticket, event=None, *, include_released=False, ensure=False):
    path = bridge._totems_path(db)
    if not path:
        return None
    marker = bridge.windows.ticket_marker(db, ticket)
    if not marker:
        return None
    if not (path.is_file() or ensure):
        return None
    store = bridge.emoji_totems.TotemStore(path)
    if not bridge._ticket_is_owner(db, ticket, event, store=store):
        return None
    bound = store.topic_for_ticket(ticket)
    key = bound or marker
    label = store.label(key, include_released=include_released)
    if label or not ensure or bound:
        return label
    if not isinstance(event, dict) or event.get("sender_id") != bridge.OWNER:
        return None
    if bridge.windows._has_table(db, "inbox"):
        row = db.execute("SELECT state FROM inbox WHERE ticket=?", (ticket,)).fetchone()
        if row and row[0] in ("done", "linked", "dead_letter"):
            return None
    emoji = bridge.assign_totem(event, marker, ticket=ticket, db=db)
    return bridge.emoji_totems.TOTEM_LABELS.get(emoji) if emoji else None


def progress_context(bridge, db, ticket, event, *, finished=False):
    title, summary = bridge.summarize_task_goal(db, ticket, event)
    with db:
        scope = bridge.remember_progress_origin(db, ticket, event)
    label = bridge.ticket_totem_label(db, ticket, event, include_released=finished, ensure=not finished)
    if label and event.get("chat_type") == "p2p":
        path = bridge._totems_path(db, must_exist=True)
        if path:
            store = bridge.emoji_totems.TotemStore(path)
            key = store.topic_for_ticket(ticket) or bridge.windows.ticket_marker(db, ticket)
            if not any(source.get("chat") != bridge.OWNER_DM_CHAT for source in store.sources(key)):
                label = None
        else:
            label = None
    return dict(title=title, task_summary=summary, totem_label=label, controls=scope)


def progress_detail_parts(bridge, detail):
    return (detail or "").split(" · ")


def progress_plan_parts(bridge, plan):
    summary = "**子任务进度**\n"
    parts = (plan or "").split("\n\n")
    if parts[0].startswith(summary):
        return "\n\n".join(part for part in parts if part.startswith(summary)), "\n\n".join(
            part for part in parts if not part.startswith(summary)
        )
    return "", plan


def progress_live_display(bridge, detail, plan, milestone, saved=None, *, actions_text=None):
    translate = bridge._progress_translations.display
    localized = (
        " · ".join(
            part if bridge.telemetry._valid_model_text(part) else translate(part)
            for part in bridge.progress_detail_parts(detail)
        )
        if detail
        else detail
    )
    original = dict(live_detail=detail, plan_text=plan, milestone=milestone)
    subworkers, plan_prose = bridge.progress_plan_parts(plan)
    localized_plan = translate(plan_prose)
    if subworkers:
        localized_plan = "\n\n".join(filter(None, (subworkers, localized_plan)))
    displayed = dict(live_detail=localized, plan_text=localized_plan, milestone=translate(milestone))
    resolved_actions = actions_text
    if saved:
        previous = json.loads(saved)
        if resolved_actions is None:
            resolved_actions = previous.get("actions_text")
        sources = previous.get("_sources")
        if isinstance(sources, dict):
            for key, text in original.items():
                prev_text = previous.get(key)
                if displayed[key] == text and prev_text and text and sources.get(key) == bridge.progress.digest(text):
                    displayed[key] = prev_text
    if resolved_actions:
        displayed["actions_text"] = resolved_actions
    return displayed


def progress_live_pending(bridge, detail, plan, milestone):
    prose = [part for part in bridge.progress_detail_parts(detail) if not bridge.telemetry._valid_model_text(part)]
    _, plan_prose = bridge.progress_plan_parts(plan)
    return any(bridge._progress_translations.waiting(text) for text in (*prose, plan_prose, milestone))


def save_progress_live(
    bridge, db, ticket, detail, plan, milestone, displayed, *, actions_text=None, pending_translation=None, worker=None
):
    if bridge.windows._has_table(db, "progress_cards"):
        bridge.progress_columns(db)
    db.execute("INSERT OR REPLACE INTO progress_live VALUES (?,?,?,?)", (ticket, detail, plan, milestone))
    sources = {
        key: bridge.progress.digest(text)
        for key, text in (("live_detail", detail), ("plan_text", plan), ("milestone", milestone))
        if text
    }
    stored_actions = actions_text if actions_text is not None else displayed.get("actions_text")
    payload = {**displayed, "_sources": sources}
    if stored_actions:
        payload["actions_text"] = stored_actions
    if worker:
        payload["_worker"] = worker
    pending = (
        int(bridge.progress_live_pending(detail, plan, milestone))
        if pending_translation is None
        else int(bool(pending_translation))
    )
    db.execute(
        "UPDATE progress_cards SET live_translation=?,actions_text=?,translation_pending=? WHERE ticket=?",
        (json.dumps(payload, ensure_ascii=False), stored_actions or None, pending, ticket),
    )


def refresh_switched_card(bridge, db, parent, result):
    if not parent or result["status"] not in ("handed_off", "switched"):
        return
    with bridge.ticket_guard(db, parent), db:
        bridge.progress_columns(db)
        card = db.execute(
            """SELECT card,event,state,live_detail,plan_text,milestone,live_translation,actions_text
            FROM progress_cards JOIN inbox USING(ticket) LEFT JOIN progress_live USING(ticket)
            WHERE ticket=? AND mode='card' AND state IN ('claimed','await_choice') AND NOT EXISTS
            (SELECT 1 FROM final_intents WHERE ticket=?)""",
            (parent, parent),
        ).fetchone()
        if not card:
            return
        mid, raw, state, *live, actions_text = card
        waiting = state == "await_choice"
        stage = "请确认下方选项。" if waiting else f"已切换至 {result['label']}，正在继续处理。"
        db.execute("UPDATE progress_cards SET stage=? WHERE ticket=?", (stage, parent))
        db.commit()
        try:
            bridge.progress.patch_card(
                mid,
                stage,
                bridge.lark,
                bridge.environment(),
                ticket=parent,
                state="needs_confirm" if waiting else None,
                **bridge.progress_live_display(*live, actions_text=actions_text),
                **bridge.progress_context(db, parent, json.loads(raw)),
            )
        except (OSError, RuntimeError, subprocess.SubprocessError):
            db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (parent,))
        else:
            db.execute(
                "UPDATE progress_cards SET ping_at=? WHERE ticket=?",
                (time.time() + bridge.progress.QUIET_SECONDS, parent),
            )


def remember_progress_thread(bridge, db, event, loc, receipt):
    if not receipt or event["chat_type"] != "group":
        return
    for alias in filter(None, receipt):
        bridge.conversation.activate(db, dict(chat_id=event["chat_id"], message_id=alias))
        db.execute(
            "INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)",
            (event["chat_id"], alias, loc[2] or event["message_id"]),
        )
    if not (receipt[1] or event.get("thread_id")):
        bridge.remember_thread(
            db, event["chat_id"], bridge.progress.reply_message_id(event), loc[2] or event["message_id"]
        )


class ProgressPass:
    def __init__(self, bridge):
        self.bridge = bridge
        self.failures = {}
        self.cursors = {}
        self.deadline = 0

    def rows(self, phase, rows):
        self.deadline = time.monotonic() + self.bridge.PROGRESS_PHASE_SECONDS
        previous = self.cursors.get(phase)
        start = next((index + 1 for index, row in enumerate(rows) if row[0] == previous), 0)
        for row in (*rows[start:], *rows[:start]):
            now = time.monotonic()
            if now >= self.deadline:
                break
            self.cursors[phase] = row[0]
            if now >= self.failures.get((phase, row[0]), (0, 0))[1]:
                yield row

    @contextlib.contextmanager
    def ticket(self, db, phase, ticket):
        key = (phase, ticket)
        entered = False
        try:
            with self.bridge.ticket_guard(db, ticket, blocking=False) as acquired:
                if acquired and phase in {"upstream", "upstream-without-card", "update", "translate"}:
                    acquired = not self.bridge.card_callbacks.progress_operation_active(db, ticket)
                with self.bridge.feishu_direct.request_deadline(self.deadline):
                    entered = True
                    yield acquired
            if acquired:
                self.failures.pop(key, None)
        except Exception as exc:
            self.failed(db, key, exc)
            if not entered:
                yield False

    def failed(self, db, key, exc):
        with contextlib.suppress(sqlite3.Error):
            db.rollback()
        attempts = min(7, 1 + self.failures.pop(key, (0, 0))[0])
        self.failures[key] = (attempts, time.monotonic() + min(300, 5 * 2 ** (attempts - 1)))
        if len(self.failures) > self.bridge._MEMORY_CACHE_LIMIT:
            del self.failures[next(iter(self.failures))]
        diagnostic = (
            "timeout"
            if isinstance(exc, subprocess.TimeoutExpired)
            else exc.diagnostic
            if isinstance(exc, self.bridge.progress.RequestError)
            else type(exc).__name__
        )
        print(f"Feishu {key[0]} card retry:", diagnostic, file=sys.stderr, flush=True)


def automatic_first_cards(bridge, db, activity=None, *, cycle=None):
    cycle = cycle or bridge.ProgressPass()
    eligible = """state='claimed'
        AND NOT EXISTS(SELECT 1 FROM progress_cards c WHERE c.ticket=i.ticket AND c.mode!='new')
        AND NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=i.ticket)
        AND (p.ticket IS NULL OR (p.body=:body AND (p.mid IS NOT NULL OR p.reserved>:expires)))"""
    source = """FROM inbox i LEFT JOIN work w USING(ticket)
        LEFT JOIN progress_posts p ON p.ticket=i.ticket AND p.kind='card'"""
    receipt_query = f"SELECT p.mid,p.thread {source} WHERE i.ticket=:ticket AND {eligible}"
    age = "COALESCE(NULLIF(w.created,0),CAST(json_extract(i.event,'$.create_time') AS INTEGER))"
    params = dict(body=bridge.progress.FIRST_CARD_TEXT, expires=time.time() - bridge.progress.RETRY_WINDOW)
    cutoff = (time.time() - bridge.progress.FIRST_CARD_SECONDS) * 1000
    candidates = db.execute(f"SELECT i.ticket,{age} {source} WHERE {eligible} ORDER BY i.rowid", params).fetchall()
    for ticket, created in cycle.rows("first", candidates):
        with cycle.ticket(db, "first", ticket) as acquired:
            if not acquired or not created or created > cutoff:
                continue
            ticket_params = dict(params, ticket=ticket, cutoff=cutoff)
            with db:
                row = db.execute(
                    f"""SELECT i.event {source}
                    WHERE i.ticket=:ticket AND {eligible} AND {age}<=:cutoff""",
                    ticket_params,
                ).fetchone()
                if not row:
                    continue
                event = json.loads(row[0])
                cfg = bridge.config()
                if not bridge.accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True):
                    continue
                bridge.progress.prepare(db, ticket, [("card", bridge.progress.FIRST_CARD_TEXT)])
            try:
                if db.execute(receipt_query, ticket_params).fetchone() is None:
                    continue
                bridge.verify_identity()
                live = activity(ticket) if activity else {}
                _auto_bind_worker(bridge, db, ticket, live)
                # The context can persist task_origin. Commit it before sending.
                with db:
                    context = bridge.progress_context(db, ticket, event)
                receipt = db.execute(receipt_query, ticket_params).fetchone()
                if receipt is None:
                    continue
                if live:
                    detail = bridge.telemetry.format_live_detail(
                        live.get("model", ""),
                        [live.get("action", "")],
                        checked_str=time.strftime("%H:%M:%S"),
                        quiet_text=bridge.progress.QUIET_TEXT,
                        detailed=bool(bridge.progress_scope(event)),
                    )
                    if not bridge.footer_enabled(event):
                        detail = None
                    plan, milestone = live.get("plan"), live.get("milestone")
                    actions_text = live.get("actions_text") or ""
                    displayed = bridge.progress_live_display(detail, plan, milestone, actions_text=actions_text)
                    if not receipt[0]:
                        payload = bridge.progress.card(
                            bridge.progress.FIRST_CARD_TEXT, ticket=ticket, **displayed, **context
                        )
                        receipt = bridge.post_card(event, payload, bridge.progress.digest(ticket + ":card"))
                elif not receipt[0]:
                    # progress.post only starts a write transaction once it has a receipt.
                    with db:
                        receipt = bridge.progress.post(
                            db,
                            ticket,
                            event,
                            "card",
                            bridge.lark,
                            bridge.environment(),
                            direct_client=bridge._live_direct_client() or False,
                            **context,
                        )
            except bridge.progress.Rejected:
                with db:
                    if not db.execute(
                        "SELECT 1 FROM progress_uncertain WHERE ticket=? AND operation='card'", (ticket,)
                    ).fetchone():
                        db.execute(
                            """INSERT INTO progress_cards(ticket,mode) VALUES (?,'text')
                            ON CONFLICT(ticket) DO UPDATE SET mode='text'""",
                            (ticket,),
                        )
                continue
            except Exception:
                with db:
                    db.execute("INSERT OR IGNORE INTO progress_uncertain VALUES (?,'card')", (ticket,))
                raise
            with db:
                db.execute(
                    "UPDATE progress_posts SET mid=?,thread=? WHERE ticket=? AND kind='card'", (*receipt, ticket)
                )
                db.execute(
                    """UPDATE progress_cards SET mode='card',card=?,stage=?,ping_at=? WHERE ticket=?""",
                    (receipt[0], bridge.progress.FIRST_CARD_TEXT, time.time() + bridge.progress.QUIET_SECONDS, ticket),
                )
                if bridge.windows._has_table(db, "upstream_recoveries"):
                    _restore_recovery_card_stage(bridge, db, ticket, event)
                if live:
                    bridge.save_progress_live(
                        db,
                        ticket,
                        detail,
                        plan,
                        milestone,
                        displayed,
                        actions_text=actions_text,
                        worker=live.get("discovered_worker") or live.get("observed_worker"),
                    )
                loc = bridge.conversation.location(db, event, bridge.OWNER_SCOPE)
                bridge.remember_progress_thread(db, event, loc, receipt)
    return bool(candidates)


def refresh_progress_translation(bridge, db, ticket, *, locked=False):
    bridge.progress_columns(db)
    query = """SELECT card,stage,event,live_detail,plan_text,milestone,live_translation,
                finish_color,finish_pending,task_origin,state,actions_text,translation_pending
            FROM progress_cards JOIN inbox USING(ticket) JOIN progress_live USING(ticket)
            WHERE ticket=? AND mode='card' AND (finish_color IS NOT NULL OR
            (state IN ('claimed','await_choice') AND
            NOT EXISTS(SELECT 1 FROM final_intents WHERE ticket=?)))"""
    params = (ticket, ticket)
    row = db.execute(query, params).fetchone()
    if not row:
        return
    (mid, stage, raw, detail, plan, milestone, previous, color, pending, origin, state, actions_text, pending_trans) = (
        row
    )
    if pending:
        return
    original = dict(live_detail=detail, plan_text=plan, milestone=milestone)
    waiting = bool(color and bridge.progress_live_pending(detail, plan, milestone))
    displayed = bridge.progress_live_display(detail, plan, milestone, previous, actions_text=actions_text)
    if previous:
        prev_obj = json.loads(previous)
        prev_display = {key: prev_obj.get(key) for key in original}
        if "actions_text" in displayed or prev_obj.get("actions_text"):
            prev_display["actions_text"] = prev_obj.get("actions_text")
    else:
        prev_display = dict(original)
        if actions_text:
            prev_display["actions_text"] = actions_text
    changed = displayed != prev_display
    mark_settled = bool(color and not waiting and (pending_trans or previous is None))
    if not changed and not mark_settled:
        return
    with contextlib.nullcontext() if locked else bridge.ticket_guard(db, ticket):
        if db.execute(query, params).fetchone() != row:
            return
        if changed:
            try:
                context = bridge.progress_context(db, ticket, json.loads(origin or raw or "{}"), finished=bool(color))
                if color and not _finished_controls(bridge, state, stage):
                    context["controls"] = None
                bridge.verify_identity()
                bridge.progress.patch_card(
                    mid,
                    stage,
                    bridge.lark,
                    bridge.environment(),
                    ticket=ticket,
                    finished=bool(color),
                    header_template=color,
                    state="needs_confirm" if state == "await_choice" else None,
                    **displayed,
                    **context,
                )
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
                if locked:
                    raise
                return
        with db:
            if changed:
                bridge.save_progress_live(
                    db,
                    ticket,
                    detail,
                    plan,
                    milestone,
                    displayed,
                    actions_text=actions_text,
                    pending_translation=waiting,
                    worker=prev_obj.get("_worker") if previous else None,
                )
            elif mark_settled:
                db.execute("UPDATE progress_cards SET translation_pending=0 WHERE ticket=?", (ticket,))


def quiet_updates(bridge, db, activity=None, *, cycle=None):
    cycle = cycle or bridge.ProgressPass()
    bridge.progress.schema(db)
    bridge.progress_columns(db)
    bridge.conversation.schema(db)
    recovery_schema(db)
    recovering = run_due_recoveries(bridge, db, cycle)
    pending = bridge.automatic_first_cards(db, activity, cycle=cycle)
    uncarded = observe_uncarded_recoveries(bridge, db, activity, cycle)
    text_finishes = db.execute("""SELECT r.ticket FROM upstream_recoveries r
        JOIN progress_cards c USING(ticket) JOIN inbox i USING(ticket)
        LEFT JOIN progress_posts p ON p.ticket=r.ticket AND p.kind='upstream-finish'
        WHERE r.stage IN ('fused','fused_uncertain') AND c.mode='text' AND i.state='claimed'
        AND p.mid IS NULL AND NOT EXISTS(SELECT 1 FROM progress_uncertain u
            WHERE u.ticket=r.ticket AND u.operation='upstream-finish')""").fetchall()
    for (ticket,) in cycle.rows("upstream-text", text_finishes):
        with cycle.ticket(db, "upstream-text", ticket) as acquired:
            if acquired:
                _flush_recovery_text(bridge, db, ticket)
    finishes = db.execute("SELECT ticket FROM progress_cards WHERE finish_pending=1 ORDER BY rowid").fetchall()
    for (ticket,) in cycle.rows("finish", finishes):
        with cycle.ticket(db, "finish", ticket) as acquired:
            if acquired and bridge.flush_finish(db, ticket) is False:
                raise bridge.progress.RequestError("finish_unconfirmed")
    eligible = """mode='card' AND card IS NOT NULL AND stage IS NOT NULL AND state='claimed'
        AND finish_color IS NULL AND NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=progress_cards.ticket)"""
    due = db.execute(f"""SELECT progress_cards.ticket,ping_at,stage FROM progress_cards JOIN inbox USING(ticket)
        WHERE {eligible} ORDER BY ping_at""").fetchall()
    if activity:
        active = {ticket for ticket, _, _ in due}
        for ticket in activity.cache.keys() - active:
            del activity.cache[ticket]
    for ticket, deadline, stage in cycle.rows("update", due):
        with cycle.ticket(db, "update", ticket) as acquired:
            if acquired:
                bridge.quiet_update(db, activity, ticket, deadline, stage, eligible)
    translations = db.execute("""SELECT ticket FROM progress_cards JOIN inbox USING(ticket)
        JOIN progress_live USING(ticket) WHERE mode='card' AND finish_pending=0
        AND (state='await_choice' OR (finish_color IS NOT NULL AND translation_pending=1))
        ORDER BY progress_cards.rowid""").fetchall()
    for (ticket,) in cycle.rows("translate", translations):
        with cycle.ticket(db, "translate", ticket) as acquired:
            if acquired:
                bridge.refresh_progress_translation(db, ticket, locked=True)
    return bool(due or finishes or translations or text_finishes) or pending or recovering or uncarded


def quiet_update(bridge, db, activity, ticket, deadline, stage, eligible):
    live = activity(ticket) if activity else {}
    rebound = _auto_bind_worker(bridge, db, ticket, live)
    legacy_failure = "upstream_network_error" not in live and live.get("network_interrupted")
    silent_legacy_failure = False
    recovering = False
    if live.get("upstream_network_error") or live.get("silent_stall"):
        source = _recovery_source(db, ticket)
        if source:
            event = json.loads(source[0])
            cfg = bridge.config()
            if not bridge.accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True):
                return
            if event.get("sender_id") == bridge.OWNER:
                recovering = observe_upstream_failure(bridge, db, ticket, event, live)
            else:
                if live.get("upstream_network_error"):
                    legacy_failure = True
                else:
                    silent_legacy_failure = True
            row = db.execute(
                """SELECT ping_at,stage FROM progress_cards JOIN inbox USING(ticket)
                WHERE ticket=? AND """
                + eligible,
                (ticket,),
            ).fetchone()
            if not row:
                return
            deadline, stage = row
    model, tool, plan, milestone, call_id = (
        live.get(key, "") for key in ("model", "action", "plan", "milestone", "call_id")
    )
    actions_text = live.get("actions_text", "")
    worker = live.get("discovered_worker") or live.get("observed_worker")
    terminal_state = str(live.get("worker_terminal_state") or "").strip().lower()
    preserve_snapshot = False
    if (
        worker
        and worker == live.get("terminal_worker")
        and terminal_state in bridge.NORMAL_WORKER_TERMINAL_STATES
        and not any((tool, plan, milestone, actions_text))
    ):
        previous = db.execute("SELECT live_translation FROM progress_cards WHERE ticket=?", (ticket,)).fetchone()
        preserve_snapshot = bool(previous and previous[0] and json.loads(previous[0]).get("_worker") == worker)
    fp_fields = [stage, model, tool, plan, milestone, call_id]
    if actions_text:
        fp_fields.append(actions_text)
    fingerprint = bridge.progress.digest(json.dumps(fp_fields))
    now = time.time()
    if (
        not rebound
        and not legacy_failure
        and not silent_legacy_failure
        and deadline is not None
        and deadline > now
        and (
            not activity
            or activity.cache.get(ticket) == fingerprint
            or now < deadline - bridge.progress.QUIET_SECONDS + bridge.progress.LIVE_SECONDS
        )
    ):
        bridge.refresh_progress_translation(db, ticket, locked=True)
        return
    with db:
        row = db.execute(
            f"""SELECT event,card FROM progress_cards JOIN inbox USING(ticket)
            WHERE ticket=? AND stage=? AND ping_at IS ? AND {eligible}""",
            (ticket, stage, deadline),
        ).fetchone()
        if not row:
            return
        raw, card = row
        event = json.loads(raw)
        cfg = bridge.config()
        if not bridge.accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True):
            return
        if legacy_failure or silent_legacy_failure:
            if silent_legacy_failure:
                text = SILENT_STALL_INTERRUPTED_REPLY
            else:
                text = bridge.NETWORK_INTERRUPTED if bridge.progress_scope(event) else bridge.NETWORK_INTERRUPTED_REPLY
            bridge.finish_progress(db, ticket, text, "orange")
            return
        abnormal_terminal = bool(terminal_state and terminal_state not in bridge.NORMAL_WORKER_TERMINAL_STATES)
        suspended = (
            recovering
            or live.get("worker_activity_unknown")
            or live.get("worker_active")
            or stage in (UPSTREAM_RETRY_WAITING, SILENT_STALL_RETRY_WAITING)
        )
        if not suspended and (
            abnormal_terminal
            or (
                (live.get("session_idle_seconds") or 0) > 900
                and (not tool or activity.cache.get(ticket) == fingerprint)
            )
        ):
            bridge.finish_progress(db, ticket, "处理已中断，请核对或回复重试。", "orange")
            return
        if preserve_snapshot:
            bridge.refresh_progress_translation(db, ticket, locked=True)
            return
        checked = time.strftime("%H:%M:%S", time.localtime(time.time()))
        detail = bridge.telemetry.format_live_detail(
            model,
            [tool],
            checked_str=checked,
            quiet_text=bridge.progress.QUIET_TEXT,
            detailed=bool(bridge.progress_scope(event)),
        )
        if not bridge.footer_enabled(event):
            detail = None
        displayed = bridge.progress_live_display(detail, plan, milestone, actions_text=actions_text)
        bridge.verify_identity()
        if (
            stage in UPSTREAM_BLUE_STAGES
            or not activity
            or activity.cache.get(ticket) == fingerprint
            or not bridge.float_progress(db, ticket, event, stage, **displayed)
        ):
            context = bridge.progress_context(db, ticket, event)
            db.commit()
            bridge.progress.patch_card(
                card, stage, bridge.lark, bridge.environment(), ticket=ticket, **displayed, **context
            )
        db.execute(
            "UPDATE progress_cards SET ping_at=? WHERE ticket=?", (time.time() + bridge.progress.QUIET_SECONDS, ticket)
        )
        bridge.save_progress_live(
            db, ticket, detail, plan, milestone, displayed, actions_text=actions_text, worker=worker
        )
        if activity:
            activity.cache[ticket] = fingerprint


def maintain_bridge(bridge, db, activity_cache, now):
    log = pika_observability.Observability("bridge-progress", private_dir=bridge.PRIVATE)
    started = time.monotonic()
    path = db.execute("PRAGMA database_list").fetchone()[2]
    database = Path(path).name if path else None
    try:
        busy, frames, backfilled = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        wal_bytes = 0
        if path:
            with contextlib.suppress(FileNotFoundError):
                wal_bytes = Path(path + "-wal").stat().st_size
        log.emit(
            "sqlite.wal_checkpoint",
            outcome="busy" if busy or backfilled < frames else "ok",
            inputs=dict(database=database, busy=busy, mx_frame=frames, backfilled=backfilled, wal_bytes=wal_bytes),
            duration_ms=(time.monotonic() - started) * 1000,
        )
    except (OSError, sqlite3.Error) as exc:
        log.emit(
            "sqlite.wal_checkpoint",
            level="WARNING",
            outcome="error",
            inputs=dict(database=database, error_type=type(exc).__name__),
        )
    with bridge._identity_lock:
        for key in tuple(bridge._identity_verified_until)[
            : max(0, len(bridge._identity_verified_until) - bridge._MEMORY_CACHE_LIMIT)
        ]:
            del bridge._identity_verified_until[key]
            bridge._identity_grace_until.pop(key, None)
    for ticket in tuple(activity_cache)[: max(0, len(activity_cache) - bridge._MEMORY_CACHE_LIMIT)]:
        del activity_cache[ticket]
    gc.collect()


def maybe_replenish_hotpool(bridge, db):
    pool_path = bridge.windows.pool_database(db)
    if not pool_path:
        return None
    return bridge.hotpool.replenish_async(pool_path)


def monitor_progress(bridge, wake=None):
    log = pika_observability.Observability("bridge-progress", private_dir=bridge.PRIVATE)
    while True:
        try:
            _monitor_progress(bridge, wake, log)
        except bridge.ListenerStopped:
            return
        except Exception as exc:
            log.emit("progress.monitor", level="ERROR", outcome="restarting", inputs={"error_type": type(exc).__name__})
            time.sleep(1)


def _monitor_progress(bridge, wake, log):
    with contextlib.ExitStack() as stack:
        db = None

        def activity(ticket):
            row = db.execute(
                """SELECT w.owner_chat,w.worker,i.event,c.task_origin
                FROM inbox i LEFT JOIN work w USING(ticket) LEFT JOIN progress_cards c USING(ticket)
                WHERE i.ticket=?""",
                (ticket,),
            ).fetchone()
            raw_event = (row[3] or row[2]) if row else None
            try:
                event = json.loads(raw_event) if raw_event else {}
            except ValueError:
                event = {}
            detailed = bool(bridge.progress_scope(event))
            try:
                kwargs = {"detailed": True} if detailed else {}
                live = bridge.telemetry.inspect_live(
                    row[0] if row else None, ticket, worker=row[1] if row else None, **kwargs
                )
                model = live.get("model", "")
                if row and row[1]:
                    if not model or model.startswith(bridge.telemetry.WINDOW_MODEL_PREFIX):
                        live["model"] = bridge.telemetry.UNKNOWN_EXEC_MODEL
                    elif not model.startswith(bridge.telemetry.EXEC_MODEL_PREFIX):
                        live["model"] = bridge.telemetry.EXEC_MODEL_PREFIX + model
                return live
            except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
                log.emit(
                    "progress.activity",
                    level="WARNING",
                    outcome="error",
                    ticket=ticket,
                    inputs={"error_type": type(exc).__name__},
                )
                return {"model": bridge.telemetry.UNKNOWN_EXEC_MODEL} if row and row[1] else {}

        activity.cache = {}
        cycle = bridge.ProgressPass()
        now = time.monotonic()
        replenish_at = now + 300
        maintenance_at = now + bridge._MAINTENANCE_SECONDS
        while True:
            try:
                write_bridge_health(bridge, progress_heartbeat_ts=time.time())
            except Exception as exc:
                log.emit(
                    "progress.heartbeat", level="WARNING", outcome="error", inputs={"error_type": type(exc).__name__}
                )
            active = False
            try:
                if db is None:
                    db = stack.enter_context(contextlib.closing(bridge.open_bridge(busy_timeout=0.25)))
                now = time.monotonic()
                if now >= maintenance_at:
                    maintenance_at = now + bridge._MAINTENANCE_SECONDS
                    try:
                        bridge.maintain_bridge(db, activity.cache, now)
                    except Exception as exc:
                        log.emit(
                            "progress.maintenance",
                            level="WARNING",
                            outcome="error",
                            inputs={"error_type": type(exc).__name__},
                        )
                if wake is not None and now >= replenish_at:
                    replenish_at = now + 300
                    try:
                        bridge.maybe_replenish_hotpool(db)
                    except Exception as exc:
                        log.emit(
                            "progress.replenish",
                            level="WARNING",
                            outcome="error",
                            inputs={"error_type": type(exc).__name__},
                        )
                active = bridge.quiet_updates(db, activity, cycle=cycle)
            except Exception as exc:
                if db is not None:
                    with contextlib.suppress(sqlite3.Error):
                        db.rollback()
                log.emit("progress.poll", level="ERROR", outcome="error", inputs={"error_type": type(exc).__name__})
            try:
                write_bridge_health(bridge, progress_heartbeat_ts=time.time())
            except Exception as exc:
                log.emit(
                    "progress.heartbeat", level="WARNING", outcome="error", inputs={"error_type": type(exc).__name__}
                )
            delay = bridge.progress.LIVE_SECONDS if active else 15
            if db is not None and active:
                with contextlib.suppress(sqlite3.Error):
                    (due,) = db.execute(
                        """SELECT MIN(next_retry_at) FROM upstream_recoveries r JOIN inbox i USING(ticket)
                        WHERE r.stage='retry_scheduled' AND i.state='claimed' AND r.next_retry_at>?""",
                        (time.time(),),
                    ).fetchone()
                    if due is not None:
                        delay = min(delay, max(0.05, due - time.time()))
            if wake is None:
                time.sleep(delay)
            else:
                wake.wait(min(bridge.progress.FIRST_CARD_SECONDS, delay))
                wake.clear()


def footer_enabled(bridge, event):
    path = bridge.PRIVATE / "footer.sqlite"
    if not path.exists():
        return True
    prefs = bridge.slash_router.FooterPreferences(path)
    return prefs.enabled("chat:" + event["chat_id"], default=prefs.enabled("owner:" + bridge.OWNER))


def float_progress(bridge, db, ticket, event, stage, live_detail, plan_text, milestone, actions_text=None):
    if event["chat_type"] != "p2p":
        return False
    row = db.execute(
        """SELECT card,version FROM progress_cards WHERE ticket=? AND mode='card'
                    AND message_count>=8 AND finish_color IS NULL""",
        (ticket,),
    ).fetchone()
    if not row:
        return False
    old, version = row
    context = bridge.progress_context(db, ticket, event)
    payload = bridge.progress.card(
        stage,
        ticket=ticket,
        live_detail=live_detail,
        plan_text=plan_text,
        milestone=milestone,
        actions_text=actions_text,
        **context,
    )
    new, thread = bridge.post_card(event, payload, bridge.progress.digest(f"{ticket}:float:{version}"))
    bridge.progress.patch_card(
        old,
        "⬆️ 任务进展已跟进到聊天底部",
        bridge.lark,
        bridge.environment(),
        finished=True,
        header_template="grey",
        title=context["title"],
        task_summary=context["task_summary"],
    )
    with db:
        bridge.sent_schema(db)
        db.execute(
            "INSERT OR IGNORE INTO sent_messages VALUES (?,?,?,?,?)",
            (old, ticket, event["message_id"], "progress", event["chat_id"]),
        )
        db.execute(
            """UPDATE progress_cards SET card=?,message_count=0,version=version+1
            WHERE ticket=? AND version=? AND card=?""",
            (new, ticket, version, old),
        )
        db.execute("UPDATE progress_posts SET mid=?,thread=? WHERE ticket=? AND kind='card'", (new, thread, ticket))
    return True


def _finished_controls(bridge, state, text):
    return state == "done" or text == bridge.NETWORK_INTERRUPTED or text in UPSTREAM_ORANGE_STAGES


def _flush_recovery_text(bridge, db, ticket):
    row = db.execute(
        """SELECT i.event,r.stage,r.reason FROM inbox i JOIN progress_cards c USING(ticket)
        JOIN upstream_recoveries r USING(ticket) WHERE i.ticket=? AND i.state='claimed' AND c.mode='text'
        AND r.stage IN ('fused','fused_uncertain')""",
        (ticket,),
    ).fetchone()
    if not row:
        return
    event = json.loads(row[0])
    if not _authorized_recovery(bridge, event):
        return
    reason = row[2] or "network_error"
    if row[1] == "fused_uncertain":
        text = UPSTREAM_UNCERTAIN_REPLY
    elif reason == "silent_stall":
        text = SILENT_STALL_FUSED_REPLY
    else:
        text = UPSTREAM_FUSED_REPLY
    bridge.progress.prepare(db, ticket, [("upstream-finish", text)])
    reserved, mid = db.execute(
        "SELECT reserved,mid FROM progress_posts WHERE ticket=? AND kind='upstream-finish'", (ticket,)
    ).fetchone()
    if mid:
        return
    if time.time() - reserved >= bridge.progress.RETRY_WINDOW:
        with db:
            db.execute("INSERT OR IGNORE INTO progress_uncertain VALUES (?,'upstream-finish')", (ticket,))
        return
    bridge.verify_identity()
    with db:
        bridge.progress.post(db, ticket, event, "upstream-finish", bridge.lark, bridge.environment())


def stage_finish(db, ticket, text, color):
    if text in UPSTREAM_ORANGE_STAGES:
        uncertain = text in (UPSTREAM_UNCERTAIN, UPSTREAM_UNCERTAIN_REPLY)
        if not uncertain:
            recovering = db.execute(
                """SELECT delivery_generation FROM upstream_recoveries
                WHERE ticket=? AND stage='fallback_dispatching'""",
                (ticket,),
            ).fetchone()
            if recovering:
                db.execute(
                    "UPDATE work SET generation=generation-1 WHERE ticket=? AND generation=?", (ticket, recovering[0])
                )
        _write_recovery_stage(db, ticket, "fused_uncertain" if uncertain else "fused")
    db.execute(
        """UPDATE progress_cards SET stage=?,finish_pending=1,version=version+1,
               ping_at=NULL,finish_color=? WHERE ticket=? AND mode='card'""",
        (text, color, ticket),
    )


def finish_progress(bridge, db, ticket, text, color="green"):
    bridge.progress_columns(db)
    with db:
        stage_finish(db, ticket, text, color)
    bridge.flush_finish(db, ticket)
    if text in UPSTREAM_ORANGE_STAGES:
        _flush_recovery_text(bridge, db, ticket)


def flush_finish(bridge, db, ticket):
    bridge.progress_columns(db)
    row = db.execute(
        """SELECT card,stage,version,finish_color,plan_text,milestone,live_detail,event,task_origin,state,
            live_translation,finish_replacement,actions_text
        FROM progress_cards LEFT JOIN progress_live USING(ticket) LEFT JOIN inbox USING(ticket)
        WHERE ticket=? AND finish_pending=1""",
        (ticket,),
    ).fetchone()
    if not row:
        return
    (mid, text, version, color, plan, milestone, detail, raw, origin, state, translated, replacement, actions_text) = (
        row
    )
    origin_event = json.loads(origin or raw or "{}")
    title, summary = bridge.summarize_task_goal(db, ticket, origin_event)
    waiting = not replacement and bool(bridge.progress_live_pending(detail, plan, milestone))
    displayed = bridge.progress_live_display(detail, plan, milestone, translated, actions_text=actions_text)
    totem_label = (
        None
        if replacement
        else bridge.ticket_totem_label(
            db,
            ticket,
            origin_event,
            include_released=True,
        )
    )
    try:
        bridge.progress.patch_card(
            mid,
            text,
            bridge.lark,
            bridge.environment(),
            finished=True,
            ticket=ticket,
            title=title,
            header_template=color,
            task_summary=summary,
            totem_label=totem_label,
            controls=bridge.progress_scope(origin_event) if _finished_controls(bridge, state, text) else None,
            **displayed,
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return False
    with db:
        updated = db.execute(
            """UPDATE progress_cards SET finish_pending=0,card=COALESCE(finish_replacement,card),
            mode=CASE WHEN finish_replacement IS NULL THEN mode ELSE 'delivered' END,
            message_count=0,finish_replacement=NULL WHERE ticket=? AND version=? AND finish_pending=1""",
            (ticket, version),
        ).rowcount
        if updated:
            if any((detail, plan, milestone, actions_text)):
                bridge.save_progress_live(
                    db,
                    ticket,
                    detail,
                    plan,
                    milestone,
                    displayed,
                    actions_text=actions_text,
                    pending_translation=waiting,
                )
            else:
                db.execute("UPDATE progress_cards SET translation_pending=0 WHERE ticket=?", (ticket,))


def update_stage(bridge, db, ticket, event, stage):
    bridge.progress_columns(db)
    token = bridge.progress.digest(stage)
    if db.execute("SELECT 1 FROM progress_stages WHERE ticket=? AND digest=?", (ticket, token)).fetchone():
        return
    context = bridge.progress_context(db, ticket, event)
    mode, mid = db.execute("SELECT mode,card FROM progress_cards WHERE ticket=?", (ticket,)).fetchone()
    operation = "card" if mode == "new" else token
    receipt = None
    try:
        if mode == "new":
            receipt = bridge.progress.post(db, ticket, event, "card", bridge.lark, bridge.environment(), **context)
            mid = receipt[0]
            with db:
                db.execute("UPDATE progress_cards SET mode='card',card=? WHERE ticket=?", (mid, ticket))
            initial = db.execute("SELECT body FROM progress_posts WHERE ticket=? AND kind='card'", (ticket,)).fetchone()
            mode = "card" if initial != (stage,) else "posted"
            operation = token
        if mode == "card":
            live = db.execute(
                """SELECT live_detail,plan_text,milestone,live_translation,actions_text
                FROM progress_cards LEFT JOIN progress_live USING(ticket) WHERE ticket=?""",
                (ticket,),
            ).fetchone()
            detail, plan, milestone, translated, actions_text = live or (None, None, None, None, None)
            displayed = bridge.progress_live_display(detail, plan, milestone, translated, actions_text=actions_text)
            if not bridge.float_progress(db, ticket, event, stage, **displayed):
                bridge.progress.patch_card(
                    mid, stage, bridge.lark, bridge.environment(), ticket=ticket, **displayed, **context
                )
    except bridge.progress.Rejected:
        if db.execute(
            "SELECT 1 FROM progress_uncertain WHERE ticket=? AND operation=?", (ticket, operation)
        ).fetchone():
            raise RuntimeError("前次发送回执不明，保留原路由")
        mode = "text"
        with db:
            db.execute("UPDATE progress_cards SET mode='text' WHERE ticket=?", (ticket,))
    except bridge.progress.RateLimited:
        raise
    except (RuntimeError, OSError, subprocess.SubprocessError):
        with db:
            db.execute("INSERT OR IGNORE INTO progress_uncertain VALUES (?,?)", (ticket, operation))
        raise
    if mode == "text":
        with db:
            db.execute(
                "UPDATE progress_posts SET body=? WHERE ticket=? AND kind=? AND mid IS NULL",
                (bridge.strip_markdown_for_plain_text(stage), ticket, "text-" + token),
            )
        receipt = bridge.progress.post(db, ticket, event, "text-" + token, bridge.lark, bridge.environment())
    db.execute("INSERT INTO progress_stages VALUES (?,?)", (ticket, token))
    network_finish = (
        bridge.NETWORK_INTERRUPTED,
        bridge.NETWORK_INTERRUPTED_REPLY,
        SILENT_STALL_INTERRUPTED_REPLY,
        *UPSTREAM_ORANGE_STAGES,
    )
    placeholders = ",".join("?" for _ in network_finish)
    db.execute(
        f"""UPDATE progress_cards SET finish_color=NULL,finish_pending=0
                   WHERE ticket=? AND finish_color='orange' AND stage IN ({placeholders})""",
        (ticket, *network_finish),
    )
    db.execute(
        "UPDATE progress_cards SET stage=?,ping_at=?,version=version+1 WHERE ticket=?",
        (stage, time.time() + bridge.progress.QUIET_SECONDS if mid and mode != "text" else None, ticket),
    )
    return receipt
