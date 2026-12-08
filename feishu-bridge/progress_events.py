"""Structured lifecycle and failure telemetry for Feishu progress cards."""

from __future__ import annotations

from collections import OrderedDict
import contextlib
import gc
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import threading
import time

from tools import pika_observability


_DIAG_CHARS = re.compile(r"[^A-Za-z0-9_.:-]+")
_HEX_48 = re.compile(r"^[a-f0-9]{48}$")
_STATE_LOCK = threading.Lock()
_QUIET_STATES = OrderedDict()
_MAX_QUIET_STATES = 512
SLOW_PATCH_THRESHOLD_MS = 3000


def frame_identity(payload):
    """Return sanitized event_id from a Feishu event or WS frame payload."""
    header, event = payload.get("header"), payload.get("event")
    event_id = (
        (header.get("event_id") if isinstance(header, dict) else None)
        or payload.get("event_id")
        or (event.get("event_id") if isinstance(event, dict) else None)
    )
    return event_id if isinstance(event_id, str) and event_id else None


def remember_event_trace(ticket, event):
    """Register a ticket's trace_id from an inbox event payload if present."""
    if not ticket or not isinstance(event, dict):
        return None
    trace_id = event.get("_trace_id") or event.get("event_id") or event.get("message_id")
    if trace_id:
        return pika_observability.remember_ticket_trace(ticket, trace_id)
    return None


def _logger(bridge):
    private_dir = getattr(bridge, "PRIVATE", None)
    if private_dir is None:
        return None
    return pika_observability.Observability("bridge-progress", private_dir=private_dir)


def _safe_diag(value):
    if not isinstance(value, str):
        return None
    normalized = _DIAG_CHARS.sub(":", value.strip().replace("=", ":")).strip(":.-")
    return pika_observability.safe_label(normalized[:64]) if normalized else None


def _safe_operation(operation):
    if operation in ("card", "upstream-finish"):
        return operation
    if isinstance(operation, str) and _HEX_48.fullmatch(operation):
        return "stage"
    return "stage"


def _safe_dispatch_id(worker):
    if isinstance(worker, str) and worker.startswith("dispatch:"):
        return pika_observability.safe_label(worker)
    return None


def _emit(
    bridge,
    event,
    *,
    level="INFO",
    outcome="ok",
    ticket=None,
    message_id=None,
    dispatch_id=None,
    duration_ms=None,
    inputs=None,
    trace_id=None,
):
    log = _logger(bridge)
    if log is None:
        return None
    payload = {key: val for key, val in (inputs or {}).items() if val is not None}
    return log.emit(
        event,
        level=level,
        outcome=outcome,
        ticket=ticket,
        trace_id=trace_id,
        message_id=pika_observability.safe_label(message_id) if message_id else None,
        dispatch_id=_safe_dispatch_id(dispatch_id),
        duration_ms=duration_ms,
        inputs=payload or None,
    )


def emit_card_created(bridge, *, ticket, mid=None, phase="first", duration_ms=None, worker=None):
    """Emit structured event when a progress card is initially posted."""
    return _emit(
        bridge,
        "progress.card.created",
        outcome="created",
        ticket=ticket,
        message_id=mid,
        dispatch_id=worker,
        duration_ms=duration_ms,
        inputs={"phase": phase},
    )


def emit_card_state(
    bridge,
    *,
    ticket,
    outcome,
    mid=None,
    phase=None,
    color=None,
    reason=None,
    error_type=None,
    duration_ms=None,
    level="INFO",
):
    """Emit structured event for key progress card state transitions."""
    return _emit(
        bridge,
        "progress.card.state",
        level=level,
        outcome=outcome,
        ticket=ticket,
        message_id=mid,
        duration_ms=duration_ms,
        inputs={"phase": phase, "color": color, "reason": reason, "error_type": error_type},
    )


def emit_api_failure(bridge, *, ticket, phase, attempt, exc, diagnostic):
    """Emit retry or circuit_open failure for a progress pass."""
    diag = _safe_diag(diagnostic)
    is_circuit = (diag is not None and "circuit_open" in diag) or (
        hasattr(bridge, "feishu_direct")
        and isinstance(exc, (bridge.feishu_direct.CliCircuitOpen, bridge.feishu_direct.CircuitOpen))
    )
    if is_circuit:
        return _emit(
            bridge,
            "progress.api.circuit_open",
            level="ERROR",
            outcome="circuit_open",
            ticket=ticket,
            inputs={
                "phase": phase,
                "attempt": attempt,
                "diagnostic": diag or "circuit_open",
                "error_type": type(exc).__name__,
            },
        )
    is_rate = hasattr(bridge, "progress") and isinstance(exc, bridge.progress.RateLimited)
    return _emit(
        bridge,
        "progress.api.retry",
        level="WARNING",
        outcome="rate_limited" if is_rate else "retry",
        ticket=ticket,
        inputs={
            "phase": phase,
            "attempt": attempt,
            "diagnostic": diag,
            "error_type": type(exc).__name__,
        },
    )


def emit_api_recovered(bridge, *, ticket, phase, attempt):
    """Emit recovery when a previously failing ticket phase succeeds."""
    return _emit(
        bridge,
        "progress.api.recovered",
        outcome="recovered",
        ticket=ticket,
        inputs={"phase": phase, "attempt": attempt},
    )


def emit_uncertain_triggered(bridge, *, ticket, operation, exc=None, reason=None):
    """Emit structured warning when progress_uncertain is recorded."""
    diag = _safe_diag(getattr(exc, "diagnostic", None)) if exc is not None else None
    return _emit(
        bridge,
        "progress.uncertain.triggered",
        level="WARNING",
        outcome="uncertain",
        ticket=ticket,
        inputs={
            "operation": _safe_operation(operation),
            "error_type": type(exc).__name__ if exc is not None else None,
            "diagnostic": diag,
            "reason": reason,
        },
    )


def emit_uncertain_recovered(bridge, *, ticket, operation, mid=None):
    """Emit structured info when a prior progress_uncertain entry settles."""
    return _emit(
        bridge,
        "progress.uncertain.recovered",
        outcome="recovered",
        ticket=ticket,
        message_id=mid,
        inputs={"operation": _safe_operation(operation)},
    )


def clear_uncertain(bridge, db, ticket, operation, *, mid=None):
    """Delete a settled progress_uncertain entry and log recovery if one existed."""
    removed = db.execute("DELETE FROM progress_uncertain WHERE ticket=? AND operation=?", (ticket, operation)).rowcount
    if removed:
        emit_uncertain_recovered(bridge, ticket=ticket, operation=operation, mid=mid)
    return bool(removed)


def record_quiet_update(
    bridge,
    activity,
    ticket,
    *,
    mid,
    stage,
    live,
    rebound,
    duration_ms,
    recovery_stages,
    retried=False,
    timed_out=False,
):
    """Emit progress.card.state only on key state changes or slow card patches."""
    current = (
        bool(live.get("queued")),
        bool(live.get("background_tasks")),
        stage if stage in recovery_stages else "",
    )
    key = (str(getattr(bridge, "PRIVATE", "")), ticket)
    with _STATE_LOCK:
        cache = getattr(activity, "state_cache", None)
        if cache is None and activity is not None:
            cache = {}
            activity.state_cache = cache
        store = cache if cache is not None else _QUIET_STATES
        prev = store.get(key if cache is None else ticket)
        if cache is None:
            _QUIET_STATES[key] = current
            _QUIET_STATES.move_to_end(key)
            if len(_QUIET_STATES) > _MAX_QUIET_STATES:
                _QUIET_STATES.popitem(last=False)
        else:
            cache[ticket] = current

    level = "INFO"
    reason = None
    if timed_out:
        reason = "timeout_patch"
        level = "WARNING"
    elif rebound:
        reason = "worker_rebound"
    elif current[0] and (prev is None or not prev[0]):
        reason = "queued"
    elif prev is not None and prev[0] and not current[0]:
        reason = "dequeued"
    elif current[1] and (prev is None or not prev[1]):
        reason = "bg_started"
    elif prev is not None and prev[1] and not current[1]:
        reason = "bg_finished"
    elif current[2] and (prev is None or current[2] != prev[2]):
        reason = "recovery_stage"
    elif retried:
        reason = "retry_patch"
        level = "WARNING"
    elif duration_ms >= SLOW_PATCH_THRESHOLD_MS:
        reason = "slow_patch"

    if reason:
        emit_card_state(
            bridge,
            ticket=ticket,
            outcome=reason,
            mid=mid,
            phase="quiet_update",
            duration_ms=duration_ms,
            level=level,
        )


def maintain_bridge(bridge, db, activity_cache, now):
    """Run periodic SQLite WAL checkpoint and prune in-memory caches."""
    log = _logger(bridge)
    started = time.monotonic()
    path = db.execute("PRAGMA database_list").fetchone()[2]
    database = Path(path).name if path else None
    try:
        busy, frames, backfilled = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        wal_bytes = 0
        if path:
            with contextlib.suppress(FileNotFoundError):
                wal_bytes = Path(path + "-wal").stat().st_size
        if log is not None:
            log.emit(
                "sqlite.wal_checkpoint",
                outcome="busy" if busy or backfilled < frames else "ok",
                inputs=dict(database=database, busy=busy, mx_frame=frames, backfilled=backfilled, wal_bytes=wal_bytes),
                duration_ms=(time.monotonic() - started) * 1000,
            )
    except (OSError, sqlite3.Error) as exc:
        if log is not None:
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


def refresh_switched_card(bridge, db, parent, result):
    """Refresh active progress card after a model switch or handoff."""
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
        started = time.monotonic()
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
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (parent,))
            emit_card_state(
                bridge,
                ticket=parent,
                outcome="switch_failed",
                mid=mid,
                phase="switch",
                error_type=type(exc).__name__,
                duration_ms=(time.monotonic() - started) * 1000,
                level="WARNING",
            )
        else:
            db.execute(
                "UPDATE progress_cards SET ping_at=? WHERE ticket=?",
                (time.time() + bridge.progress.QUIET_SECONDS, parent),
            )
            emit_card_state(
                bridge,
                ticket=parent,
                outcome="switched",
                mid=mid,
                phase="switch",
                duration_ms=(time.monotonic() - started) * 1000,
            )


def saved_live_meta(raw):
    """Parse stored live_translation JSON into a dict, returning {} on invalid data."""
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def saved_live_kwargs(raw):
    """Return preserved worker, queue_summary, and handoff metadata kwargs for save_progress_live."""
    meta = saved_live_meta(raw)
    return {
        "worker": meta.get("_worker"),
        "queue_summary": meta.get("_queue_summary"),
        "carried": meta.get("_carried"),
        "handoff_worker": meta.get("_handoff_worker"),
    }


def display_stage(bridge, stage, saved_translation):
    """Preserve a queued ticket's rendered queue summary when stored stage is FIRST_CARD_TEXT."""
    base = stage or bridge.progress.FIRST_CARD_TEXT
    if base != bridge.progress.FIRST_CARD_TEXT:
        return base
    summary = saved_live_meta(saved_translation).get("_queue_summary")
    return summary.strip() if isinstance(summary, str) and summary.strip() else base


def refresh_progress_translation(bridge, db, ticket, *, locked=False, finished_controls=None):
    """Refresh card translations when asynchronous translation settles."""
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
                if color and finished_controls is not None and not finished_controls(bridge, state, stage):
                    context["controls"] = None
                bridge.verify_identity()
                bridge.progress.patch_card(
                    mid,
                    stage if color else display_stage(bridge, stage, previous),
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
                    queue_summary=None if color else (prev_obj.get("_queue_summary") if previous else None),
                    carried=prev_obj.get("_carried") if previous else None,
                    handoff_worker=prev_obj.get("_handoff_worker") if previous else None,
                )
            elif mark_settled:
                db.execute("UPDATE progress_cards SET translation_pending=0 WHERE ticket=?", (ticket,))
