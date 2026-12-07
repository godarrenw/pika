"""Retry delivery while preserving Orca's existing launch and handoff receipts."""

import json
import subprocess
import sys
import time

import orca_runtime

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
