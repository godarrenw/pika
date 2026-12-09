"""Cross-turn privacy filtering and idle-session orphan progress-card reconciliation."""

from __future__ import annotations

from dataclasses import dataclass
import json
import time
from typing import Any

import progress_events
import upstream_recovery_texts


ORPHAN_ASSET_IDLE_SECONDS: float = 30.0
ORPHAN_BOUND_WORKER_IDLE_SECONDS: float = 60.0
STAGE_ASSET_AND_SUPERSEDED = "相关附件已发送，后续回复已在本对话完成。"
STAGE_SUPERSEDED = "已合并至同会话后续回复完成。"
STAGE_ASSET_IDLE = "附件已在本对话发送，当前会话已结束。"

_RECOVERY_PENDING_STAGES = (
    "retry_scheduled",
    "retry_dispatching",
    "fallback_opening",
    "fallback_dispatching",
    "fallback_reconciling",
    "manual_compaction_pending",
)
_RETRY_WAITING_STAGES = frozenset(
    {upstream_recovery_texts.UPSTREAM_RETRY_WAITING, upstream_recovery_texts.SILENT_STALL_RETRY_WAITING}
)
_ASSET_DESTINATIONS = ("send-image", "send-file", "publish-doc")


@dataclass(frozen=True)
class ReconcileDecision:
    reason: str
    stage_text: str


def queued_telemetry_fields(
    queued: dict[str, Any], *, detailed: bool, source_ticket: str = ""
) -> tuple[dict[str, Any], str]:
    """Return safe queued telemetry updates, stripping predecessor details when not detailed."""
    pos = queued.get("queue_position")
    total = queued.get("queue_total") or 0
    updates: dict[str, Any] = {
        "queued": True,
        "queue_position": pos,
        "queue_total": total,
        "session_idle_seconds": None,
        "session_has_pending_work": True,
        "fallback_turn_ticket": source_ticket,
    }
    if detailed:
        updates["queue_summary"] = queued["queue_summary"]
        updates["action"] = queued["action"]
        updates["background_tasks"] = queued["background_tasks"]
        return updates, str(queued.get("plan") or "")
    wait = f"排队第 {pos} 位 · 等待前序任务完成" if pos else "排队中 · 等待前序任务完成"
    total_suffix = f"（共 {total} 条待处理）" if total else ""
    plan_body = (
        f"**队列等待状态**\n- ⏳ 排队第 {pos} 位{total_suffix}\n- 🔄 等待前序任务完成"
        if pos
        else "**队列等待状态**\n- ⏳ 等待前序任务完成"
    )
    updates["queue_summary"] = wait
    updates["action"] = wait
    updates["background_tasks"] = []
    return updates, plan_body


def suppress_private_fallback_turn(bridge: Any, db: Any, ticket: str, live: dict[str, Any]) -> bool:
    """Withhold cross-turn or queued predecessor details unless confirmed safe for this audience."""
    if not isinstance(live, dict) or not (live.get("cross_turn_fallback") or live.get("queued")):
        return False
    other = str(live.get("fallback_turn_ticket") or "")
    if other and other == ticket:
        return False
    unsafe = not other or bool(bridge.windows.is_private_ticket(db, other))
    if not unsafe and bridge.windows._has_table(db, "inbox"):
        row = db.execute("SELECT state FROM inbox WHERE ticket=?", (other,)).fetchone()
        unsafe = bool(row and row[0] == "owner_only")
    if not unsafe and bridge.windows._has_table(db, "work"):
        cur_row = db.execute("SELECT scope FROM work WHERE ticket=?", (ticket,)).fetchone()
        other_row = db.execute("SELECT scope FROM work WHERE ticket=?", (other,)).fetchone()
        s_cur = _parse_scope(cur_row[0]) if cur_row else None
        s_other = _parse_scope(other_row[0]) if other_row else None
        if not _is_valid_scope(s_cur) or (
            s_cur is not None
            and s_cur[0] == "group"
            and (not _is_valid_scope(s_other) or s_other is None or s_other[0] != "group" or s_other[1] != s_cur[1])
        ):
            unsafe = True
    if not unsafe:
        return False
    if live.get("queued"):
        updates, plan_body = queued_telemetry_fields(live, detailed=False, source_ticket="")
        live.update(updates)
        if live.get("plan"):
            live["plan"] = plan_body
    if live.get("cross_turn_fallback"):
        for key in ("action", "call_id", "actions_text", "plan", "milestone", "fallback_turn_ticket"):
            live[key] = ""
        live["actions"] = []
        live["background_tasks"] = []
        live["worker_active"] = False
        live["cross_turn_fallback"] = False
    return True


def _parse_scope(raw: Any) -> list[str] | None:
    if isinstance(raw, list):
        return [str(part) for part in raw]
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        parsed = json.loads(raw)
    except ValueError:
        return None
    return [str(part) for part in parsed] if isinstance(parsed, list) and parsed else None


def _is_valid_scope(parsed: list[str] | None) -> bool:
    if not parsed:
        return False
    return parsed[0] == "p2p" or (parsed[0] == "group" and len(parsed) >= 2 and bool(parsed[1]))


def _scopes_compatible(scope1: Any, mid1: str | None, scope2: Any, mid2: str | None) -> bool:
    s1, s2 = _parse_scope(scope1), _parse_scope(scope2)
    if not (_is_valid_scope(s1) and _is_valid_scope(s2)):
        return False
    assert s1 is not None and s2 is not None
    if s1[0] != s2[0]:
        return False
    if s1[0] == "p2p":
        return True
    if s1[0] != "group" or len(s1) < 2 or len(s2) < 2 or s1[1] != s2[1]:
        return False
    root1 = s1[2] if len(s1) > 2 else ""
    root2 = s2[2] if len(s2) > 2 else ""
    if root1 and root2:
        return root1 == root2
    if not root1 and root2:
        return root2 == (mid1 or "")
    if root1 and not root2:
        return root1 == (mid2 or "")
    return True


def _has_newer_done_ticket(
    bridge: Any,
    db: Any,
    ticket: str,
    owner_chat: str,
    scope: Any,
    mid: str | None,
    created: int,
    rowid: int,
) -> bool:
    if not _is_valid_scope(_parse_scope(scope)):
        return False
    has_routes = bridge.windows._has_table(db, "routes")
    ticket_marker = ""
    if has_routes:
        row = db.execute("SELECT marker FROM routes WHERE ticket=?", (ticket,)).fetchone()
        ticket_marker = str(row[0] or "") if row else ""
    candidates = db.execute(
        """SELECT w.ticket, w.scope, w.mid FROM work w JOIN inbox i USING(ticket)
        WHERE w.ticket != ? AND w.parent IS NULL AND i.state = 'done' AND w.owner_chat = ?
        AND (COALESCE(w.created, 0) > ? OR (COALESCE(w.created, 0) = ? AND w.rowid > ?))""",
        (ticket, owner_chat, created, created, rowid),
    ).fetchall()
    for cand_ticket, cand_scope, cand_mid in candidates:
        if not _is_valid_scope(_parse_scope(cand_scope)):
            continue
        if has_routes and ticket_marker:
            cand_row = db.execute("SELECT marker FROM routes WHERE ticket=?", (cand_ticket,)).fetchone()
            cand_marker = str(cand_row[0] or "") if cand_row else ""
            if cand_marker and cand_marker == ticket_marker:
                return True
        if _scopes_compatible(scope, mid, cand_scope, cand_mid):
            return True
    return False


def _sent_asset_timestamp(bridge: Any, db: Any, ticket: str) -> tuple[bool, float | None]:
    if bridge.windows._has_table(db, "progress_posts"):
        row = db.execute(
            """SELECT MAX(reserved) FROM progress_posts
            WHERE ticket=? AND mid IS NOT NULL
            AND (kind LIKE 'send-image-%' OR kind LIKE 'send-file-%' OR kind LIKE 'publish-doc-%')""",
            (ticket,),
        ).fetchone()
        if row and row[0] is not None:
            return True, float(row[0])
    if bridge.windows._has_table(db, "sent_messages"):
        placeholders = ",".join("?" for _ in _ASSET_DESTINATIONS)
        if db.execute(
            f"SELECT 1 FROM sent_messages WHERE ticket=? AND destination IN ({placeholders}) LIMIT 1",
            (ticket, *_ASSET_DESTINATIONS),
        ).fetchone():
            return True, None
    return False, None


def _has_pending_recovery(bridge: Any, db: Any, ticket: str) -> bool:
    if not bridge.windows._has_table(db, "upstream_recoveries"):
        return False
    placeholders = ",".join("?" for _ in _RECOVERY_PENDING_STAGES)
    return bool(
        db.execute(
            f"SELECT 1 FROM upstream_recoveries WHERE ticket=? AND stage IN ({placeholders})",
            (ticket, *_RECOVERY_PENDING_STAGES),
        ).fetchone()
    )


def find_orphan_reconciliation(
    bridge: Any,
    db: Any,
    ticket: str,
    live: dict[str, Any] | None,
    *,
    stage: str = "",
    recovering: bool = False,
    abnormal_terminal: bool = False,
    now: float | None = None,
) -> ReconcileDecision | None:
    """Return a reconciliation decision if an active ticket was orphaned on an idle session."""
    if not isinstance(live, dict) or not live:
        return None
    terminal_state = str(live.get("worker_terminal_state") or "").strip().lower()
    normal_states = getattr(bridge, "NORMAL_WORKER_TERMINAL_STATES", ())
    if terminal_state and terminal_state not in normal_states:
        abnormal_terminal = True
    if (
        recovering
        or abnormal_terminal
        or live.get("worker_activity_unknown")
        or live.get("worker_active")
        or live.get("queued")
        or live.get("session_has_pending_work")
        or live.get("upstream_network_error")
        or live.get("silent_stall")
        or live.get("network_interrupted")
        or stage in _RETRY_WAITING_STAGES
    ):
        return None
    idle_seconds = live.get("session_idle_seconds")
    if (
        idle_seconds is None
        or isinstance(idle_seconds, bool)
        or not isinstance(idle_seconds, (int, float))
        or idle_seconds < 0
    ):
        return None
    if not (bridge.windows._has_table(db, "work") and bridge.windows._has_table(db, "inbox")):
        return None
    if _has_pending_recovery(bridge, db, ticket):
        return None
    row = db.execute(
        """SELECT w.owner_chat, w.worker, w.scope, w.mid, COALESCE(w.created, 0), w.rowid
        FROM work w JOIN inbox i USING(ticket)
        WHERE w.ticket=? AND i.state='claimed' AND NULLIF(w.owner_chat,'') IS NOT NULL""",
        (ticket,),
    ).fetchone()
    if not row:
        return None
    if (
        bridge.windows._has_table(db, "final_intents")
        and db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (ticket,)).fetchone()
    ):
        return None
    if db.execute("SELECT 1 FROM work WHERE parent=? AND seen=0", (ticket,)).fetchone():
        return None

    owner_chat, worker, scope, mid, created, rowid = row
    if not _is_valid_scope(_parse_scope(scope)):
        return None
    has_newer_done = _has_newer_done_ticket(bridge, db, ticket, owner_chat, scope, mid, int(created), int(rowid))
    has_asset, asset_ts = _sent_asset_timestamp(bridge, db, ticket)
    if not has_newer_done and not has_asset:
        return None
    idle_val = float(idle_seconds)
    bound_worker = str(worker or "")
    if bound_worker and not has_asset and idle_val < ORPHAN_BOUND_WORKER_IDLE_SECONDS:
        return None
    if has_newer_done:
        if has_asset:
            return ReconcileDecision("asset_sent_superseded", STAGE_ASSET_AND_SUPERSEDED)
        return ReconcileDecision("superseded_by_newer_done", STAGE_SUPERSEDED)
    grace = ORPHAN_BOUND_WORKER_IDLE_SECONDS if bound_worker else ORPHAN_ASSET_IDLE_SECONDS
    current_now = time.time() if now is None else float(now)
    if idle_val >= grace:
        return ReconcileDecision("asset_sent_idle", STAGE_ASSET_IDLE)
    if idle_val == 0.0:
        ref_ts = asset_ts if asset_ts is not None else (float(created) / 1000.0 if created else None)
        if ref_ts is not None and current_now - ref_ts >= grace:
            return ReconcileDecision("asset_sent_idle", STAGE_ASSET_IDLE)
    return None


def _close_orphan_inbox(bridge: Any, db: Any, ticket: str) -> bool:
    clauses = ["ticket=?", "state='claimed'"]
    if bridge.windows._has_table(db, "final_intents"):
        clauses.append("NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=inbox.ticket)")
    if bridge.windows._has_table(db, "work"):
        clauses.append("NOT EXISTS(SELECT 1 FROM work w WHERE w.parent=inbox.ticket AND w.seen=0)")
    changed = db.execute(
        f"UPDATE inbox SET state='done', event='{{}}' WHERE {' AND '.join(clauses)}", (ticket,)
    ).rowcount
    if not changed:
        return False
    if bridge.windows._has_table(db, "notices"):
        db.execute("DELETE FROM notices WHERE ticket=?", (ticket,))
    return True


def reconcile_orphan_ticket(
    bridge: Any,
    db: Any,
    ticket: str,
    event: dict[str, Any],
    live: dict[str, Any] | None,
    *,
    stage: str = "",
    recovering: bool = False,
    abnormal_terminal: bool = False,
    card_mid: str | None = None,
    now: float | None = None,
) -> bool:
    """Close an orphaned carded ticket green when safe to reconcile."""
    decision = find_orphan_reconciliation(
        bridge,
        db,
        ticket,
        live,
        stage=stage,
        recovering=recovering,
        abnormal_terminal=abnormal_terminal,
        now=now,
    )
    if decision is None:
        return False
    bridge.remember_progress_origin(db, ticket, event)
    if not _close_orphan_inbox(bridge, db, ticket):
        return False
    bridge.finish_progress(db, ticket, decision.stage_text, "green")
    bridge.finish_typing(db, ticket)
    bridge.release_task_totem(db, ticket)
    progress_events.emit_card_state(
        bridge,
        ticket=ticket,
        outcome="reconciled",
        mid=card_mid,
        phase="quiet_update",
        color="green",
        reason=decision.reason,
    )
    return True


def reconcile_uncarded_orphan(
    bridge: Any,
    db: Any,
    ticket: str,
    live: dict[str, Any] | None,
    *,
    now: float | None = None,
) -> bool:
    """Close an orphaned uncarded ticket without posting a stale progress card."""
    decision = find_orphan_reconciliation(bridge, db, ticket, live, now=now)
    if decision is None:
        return False
    with db:
        if not _close_orphan_inbox(bridge, db, ticket):
            return False
        if bridge.windows._has_table(db, "progress_posts"):
            db.execute("DELETE FROM progress_posts WHERE ticket=? AND kind='card' AND mid IS NULL", (ticket,))
    bridge.finish_typing(db, ticket)
    bridge.release_task_totem(db, ticket)
    progress_events.emit_card_state(
        bridge,
        ticket=ticket,
        outcome="reconciled",
        mid=None,
        phase="first",
        color="green",
        reason=decision.reason,
    )
    return True
