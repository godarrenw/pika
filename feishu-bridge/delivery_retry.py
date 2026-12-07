"""Retry delivery while preserving Orca's existing launch and handoff receipts."""

import json
import subprocess
import sys
import time

import orca_runtime
import progress_events

DELIVERY_FAILURE_NOTICE = "delivery_failure_notice"
DELIVERY_PENDING_NOTICE = "delivery_pending_notice"
NOTICE_KINDS = (DELIVERY_FAILURE_NOTICE, DELIVERY_PENDING_NOTICE)
_RECONCILE_DELAYS = (4, 16, 60, 120, 300, 600, 900)
_DEFAULT_DELAYS = (4, 16, 60, 300)
_RECONCILE_ATTEMPTS = 18


class HandoffUncertain(RuntimeError):
    """The handoff may have succeeded and must be checked before resending."""


def reconcile_handoff(bridge, ticket, session, prefix):
    history = bridge.telemetry._read_history(session, time.monotonic() + 4, 100, ticket=ticket)
    if history:
        if (
            bridge.progress_monitor._fallback_delivery(bridge, session, history, prefix, prefix_match=True)
            == "delivered"
        ):
            return
    else:
        chats = bridge.windows.cli("bot", "chats", "--bot", "pika")["chats"]
        if any(chat["id"] == session and (chat.get("lastAsked") or "").startswith(prefix) for chat in chats):
            return
    raise HandoffUncertain("Unconfirmed Orca send; inspect receipt before resending")


def notice_retry(attempts):
    return _RECONCILE_ATTEMPTS, _RECONCILE_DELAYS[min(attempts, len(_RECONCILE_DELAYS)) - 1]


def record_failure(db, ticket, exc):
    uncertain = isinstance(exc, (orca_runtime.LaunchPending, subprocess.TimeoutExpired, TimeoutError, HandoffUncertain))
    delays = _RECONCILE_DELAYS if uncertain else _DEFAULT_DELAYS
    stamp = time.time()
    with db:
        row = db.execute(
            """UPDATE inbox SET attempts=attempts+1,last_error=?
            WHERE ticket=? AND state IN ('intake','queued','claimed','preprocessing') RETURNING attempts""",
            (type(exc).__name__, ticket),
        ).fetchone()
        if row is None:
            return False, False
        (attempts,) = row
        dead = attempts >= (_RECONCILE_ATTEMPTS if uncertain else 9)
        delay = delays[min(attempts, len(delays)) - 1]
        db.execute(
            "UPDATE inbox SET next_retry_at=?,state=CASE WHEN ? THEN 'dead_letter' ELSE state END WHERE ticket=?",
            (0 if dead else stamp + delay, dead, ticket),
        )
        queued = False
        if dead or (uncertain and attempts >= 4):
            kind = DELIVERY_FAILURE_NOTICE if dead else DELIVERY_PENDING_NOTICE
            queued = bool(
                db.execute(
                    """INSERT OR IGNORE INTO intake_frames(kind,id,payload,state,stamp)
                    VALUES (?,?,?,'pending',?)""",
                    (kind, ticket, json.dumps({"ticket": ticket}), stamp),
                ).rowcount
            )
    if dead:
        print("Feishu delivery retries exhausted:", type(exc).__name__, file=sys.stderr, flush=True)
    return dead, queued


def send_notice(bridge, event, *, pending):
    ticket = event["ticket"]
    if pending:
        with bridge.resident_bridge() as db:
            row = db.execute(
                """SELECT state FROM inbox WHERE ticket=? AND state IN ('intake','queued','preprocessing','claimed')""",
                (ticket,),
            ).fetchone()
            if row == ("claimed",) and not bridge.preclaim_pending(db, ticket):
                return False
        if not row:
            return False
        message = "一条飞书收件暂未确认投递，Pika 正在核对并重试。请先查看收件记录，避免重复提交。"
    else:
        message = "一条飞书收件在多次重试后仍未确认投递，自动重试已停止。请查看收件记录并人工核对。"
    return bridge.progress.request(
        bridge.lark(
            "im",
            "+messages-send",
            "--user-id",
            bridge.OWNER,
            "--idempotency-key",
            bridge.progress.digest(ticket + ("/pending" if pending else "/dead")),
            "--text=" + message,
        ),
        bridge.environment(),
    )


def is_timeout_error(bridge, exc):
    """Return True when exc represents a patch timeout or deadline expiry."""
    if isinstance(exc, (TimeoutError, subprocess.TimeoutExpired)):
        return True
    if not (hasattr(bridge, "progress") and isinstance(exc, bridge.progress.RequestError)):
        return False
    diag = (getattr(exc, "diagnostic", None) or "").lower()
    return (
        isinstance(getattr(exc, "__cause__", None), (TimeoutError, subprocess.TimeoutExpired))
        or "deadline" in diag
        or "timeout" in diag
    )


def is_retryable_finish_error(bridge, exc):
    """Return True when a finish card patch failed due to a transient transport error."""
    circuit_types = ()
    if hasattr(bridge, "feishu_direct"):
        circuit_types += (bridge.feishu_direct.CliCircuitOpen, bridge.feishu_direct.CircuitOpen)
    if hasattr(bridge, "progress") and hasattr(bridge.progress, "CircuitOpen"):
        circuit_types += (bridge.progress.CircuitOpen,)
    if circuit_types and isinstance(exc, circuit_types):
        return False
    if hasattr(bridge, "progress") and isinstance(exc, (bridge.progress.Rejected, bridge.progress.RateLimited)):
        return False
    return hasattr(bridge, "progress") and isinstance(exc, bridge.progress.RequestError)


def patch_finish_card(bridge, ticket, mid, text, color, **patch_kwargs):
    """Patch a progress card into its finished state with bounded retry on transient errors."""
    started = time.monotonic()
    max_attempts = 3
    last_exc = None
    succeeded_attempt = 1
    for attempt in range(1, max_attempts + 1):
        try:
            bridge.progress.patch_card(
                mid,
                text,
                bridge.lark,
                bridge.environment(),
                finished=True,
                ticket=ticket,
                header_template=color,
                **patch_kwargs,
            )
            last_exc = None
            succeeded_attempt = attempt
            break
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            last_exc = exc
            if attempt >= max_attempts or not is_retryable_finish_error(bridge, exc):
                break
            progress_events.emit_api_failure(
                bridge,
                ticket=ticket,
                phase="finish",
                attempt=attempt,
                exc=exc,
                diagnostic=getattr(exc, "diagnostic", None),
            )
            time.sleep(0.2 * attempt)
    elapsed_ms = (time.monotonic() - started) * 1000
    if last_exc is not None:
        progress_events.emit_card_state(
            bridge,
            ticket=ticket,
            outcome="finish_failed",
            mid=mid,
            phase="finish",
            color=color,
            error_type=type(last_exc).__name__,
            duration_ms=elapsed_ms,
            level="WARNING",
        )
        return False
    if succeeded_attempt > 1:
        progress_events.emit_api_recovered(bridge, ticket=ticket, phase="finish", attempt=succeeded_attempt)
    progress_events.emit_card_state(
        bridge,
        ticket=ticket,
        outcome="finished",
        mid=mid,
        phase="finish",
        color=color,
        duration_ms=elapsed_ms,
    )
    return True
