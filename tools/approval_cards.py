#!/usr/bin/env python3
"""Send patrol drafts to Pika's owner and handle authenticated Feishu card events.

The scheduler sends cards. The gateway authenticates card.action.trigger callbacks.
"""

from __future__ import annotations

import argparse
from contextlib import closing
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid

if __package__:
    from . import net_resilience
    from . import patrol_engine as patrol
else:
    import net_resilience
    import patrol_engine as patrol

BRIDGE_DIR = str(Path(__file__).resolve().parents[1] / "feishu-bridge")
if BRIDGE_DIR not in sys.path:
    sys.path.append(BRIDGE_DIR)

from feishu_card import (
    MAX_TITLE_CHARS,
    button_row,
    callback_button,
    card_config,
    card_header,
    notation,
    plain_text as _text,
)
from feishu_markdown import sanitize_for_feishu_card


OWNER_ID = patrol.OWNER_ID
OWNER_CHAT_ID = patrol.PIKA_DM_CHAT_ID
SNOOZE_SECONDS = 2 * 60 * 60
SEND_RETRY_WINDOW = 55 * 60
STUCK_EXECUTING_SECONDS = 120
MAX_PATROL_ATTEMPTS = 5
MAX_CARD_BYTES = 28_000
BUTTONS = {
    "approve": "直接发出",
    "revise": "微调",
    "snooze": "暂缓",
    "dismiss": "忽略",
}
HEADER_TEMPLATES = {
    "pending": "blue",
    "executing": "indigo",
    "revising": "turquoise",
    "snoozed": "wathet",
    "executed": "green",
    "execution_uncertain": "orange",
    "dismissed": "grey",
}
OUTCOMES = {
    "executing": "⏳ 已收到批准，正在执行…",
    "executed": "✅ 已执行。",
    "revising": "✏️ 请直接回复这张卡片，告诉我怎么改。",
    "snoozed": "💤 已暂缓 2 小时，到期后会重新发卡。",
    "dismissed": "已忽略。",
    "execution_uncertain": "⚠️ 执行结果待核对。请先查看目标会话或 Orca 事项。",
}
TARGETS = {
    "feishu_dm": "飞书私聊",
    "feishu_group": "飞书群聊",
    "orca_item": "在 Orca 事项下添加评论",
}


class ExplicitRejectionError(RuntimeError):
    """Raised when an approval target explicitly rejects execution before delivery."""


def _paragraph(content):
    return {"tag": "div", "text": _text(content)}


class _Markdown(dict):
    def __init__(self, content):
        super().__init__(tag="markdown", content=content)

    def __missing__(self, key):
        # Preserve bracket access for existing preview readers without adding
        # the legacy field to the JSON sent to Feishu.
        if key == "text":
            return _text(self["content"])
        raise KeyError(key)


def _friendly_audience(proposal):
    kind, target = proposal["target_kind"], proposal["target_id"]
    if kind == "feishu_dm" and target == OWNER_ID:
        return "主人私聊"
    explicit = proposal.get("target_name")
    if isinstance(explicit, str) and explicit.strip():
        return explicit.strip()
    if kind == "feishu_dm" and isinstance(target, str) and target.startswith("ou_"):
        return "指定飞书联系人"
    if kind == "feishu_group" and isinstance(target, str) and target.startswith("oc_"):
        return "指定飞书群聊"
    if kind == "orca_item":
        return f"事项 #{target}"
    return str(target or "")


def _button(proposal, action, label, *, primary=False):
    return callback_button(
        label,
        {"proposal_id": proposal["proposal_id"], "action": action, "nonce": proposal["nonce"]},
        style="primary_filled" if primary else "default",
    )


def _truncate_card(card, max_bytes=MAX_CARD_BYTES):
    if len(_json(card).encode("utf-8")) <= max_bytes:
        return card
    notice = "\n\n…（内容过长已截断，完整草稿请查看 Orca 提案）"
    # Truncate draft markdown first, then summary markdown if still over budget.
    markdowns = [
        el
        for el in card.get("body", {}).get("elements", [])
        if el.get("tag") == "markdown" and el.get("text_size") != "notation"
    ]
    for element in reversed(markdowns):
        if len(_json(card).encode("utf-8")) <= max_bytes:
            break
        text = element["content"]
        low, high = 0, len(text)
        best = ""
        while low <= high:
            mid = (low + high) // 2
            element["content"] = text[:mid] + notice
            if len(_json(card).encode("utf-8")) <= max_bytes:
                best = element["content"]
                low = mid + 1
            else:
                high = mid - 1
        element["content"] = best or notice.strip()
    return card


def build_approval_card(proposal):
    """Build a Card 2.0 preview with the exact payload and an opaque challenge."""
    kind = proposal["target_kind"]
    audience = _friendly_audience(proposal)
    summary_text = sanitize_for_feishu_card(proposal["summary"] or "", allow_code_blocks=False)
    draft_text = sanitize_for_feishu_card(proposal["draft_text"], allow_code_blocks=False)
    elements = [
        _paragraph(f"目标 · {TARGETS.get(kind, kind)} · {audience}"),
        _Markdown("**Pika 说明**\n" + (summary_text or "这是一条手动提交的草稿。")),
        {"tag": "hr"},
        _Markdown(f"**待发草稿**\n{draft_text}"),
    ]
    status = proposal.get("status", "pending")
    note = proposal.get("note")
    if status == "pending":
        if isinstance(note, str) and note.strip():
            elements.append(notation(note.strip()[:240]))
        elements.append(notation("直接发出将按上方目标执行。微调可改草稿，暂缓或忽略只处理本卡。"))
        elements.append(button_row(_button(proposal, "approve", BUTTONS["approve"], primary=True)))
        elements.append(
            button_row(*(_button(proposal, action, BUTTONS[action]) for action in ("revise", "snooze", "dismiss")))
        )
    else:
        elements.append({"tag": "hr"})
        outcome = (
            note.strip()
            if status == "execution_uncertain" and isinstance(note, str) and note.strip()
            else OUTCOMES.get(status, OUTCOMES["execution_uncertain"])
        )
        elements.append(notation(outcome))
    title = " ".join(proposal["title"].split())
    subtitle = ""
    if len(title) > MAX_TITLE_CHARS:
        subtitle = title if title not in summary_text else ""
        title = "需要你确认"
    return _truncate_card(
        {
            "schema": "2.0",
            "config": card_config(),
            "header": card_header(title, HEADER_TEMPLATES.get(status, "blue"), subtitle=subtitle),
            "body": {"elements": elements},
        }
    )


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _default_lark_runner(args):
    # Use the same bot profile and private configuration directory as feishu-bridge.
    env = dict(os.environ, LARKSUITE_CLI_CONFIG_DIR=str(patrol.DEFAULT_DB.parent))
    command = ["/opt/homebrew/bin/lark-cli", *args, "--profile", "pika", "--as", "bot"]
    result = net_resilience.run_with_dual_path(command, base_env=env, timeout=8, proxy_hosts=net_resilience.LARK_HOSTS)
    result.check_returncode()
    try:
        return json.loads(result.stdout)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise RuntimeError("飞书回执无法解析") from exc


def _send_message(target_flag, target_id, key, *content, runner=None):
    if not target_id:
        raise ValueError("Configure the Feishu recipient before sending")
    args = ["im", "+messages-send", target_flag, target_id, "--idempotency-key", key, *content]
    response = (runner or _default_lark_runner)(args)
    data = response.get("data") if isinstance(response, dict) and response.get("ok") is True else None
    mid = data.get("message_id") if isinstance(data, dict) else None
    if not isinstance(mid, str) or not re.fullmatch(r"om_[a-zA-Z0-9_]+", mid):
        raise RuntimeError("缺少飞书消息回执")
    return data


def _key(purpose, value):
    return hashlib.sha256(f"patrol:{purpose}:{value}".encode()).hexdigest()[:48]


def _card_payload(proposal):
    card = build_approval_card(proposal)
    body = _json(card)
    return card, body


def _rearm_if_due(proposal, now):
    if proposal["status"] == "snoozed" and (proposal["snooze_until"] or 0) <= now:
        return dict(
            proposal,
            status="pending",
            nonce=uuid.uuid4().hex,
            card_message_id=None,
            card_chat_id=None,
            card_reserved_at=None,
            snooze_until=None,
        )
    return proposal


def _within_send_window(now, reserved):
    return 0 <= now - reserved < SEND_RETRY_WINDOW


def send_approval_card(db, proposal_id, *, owner_id=OWNER_ID, lark_runner=None, dry_run=False):
    """Send once per card nonce. Injected lark_runner takes argv and returns CLI JSON."""
    if not owner_id or owner_id != OWNER_ID:
        raise ValueError("拍板卡仅发送到 Pika 已绑定的主人私聊")
    now = int(time.time())
    if dry_run:
        proposal = patrol.get_proposal(db, proposal_id)
        if not proposal:
            raise ValueError("找不到提案")
        preview = _rearm_if_due(proposal, now)
        if preview["status"] != "pending":
            return None
        if not preview["nonce"]:
            preview = dict(preview, nonce=uuid.uuid4().hex)
        return _card_payload(preview)[0]

    with patrol.write_transaction(db):
        stored = patrol.get_proposal(db, proposal_id)
        if not stored:
            raise ValueError("找不到提案")
        proposal = _rearm_if_due(stored, now)
        if proposal["status"] != "pending":
            return None
        if proposal["card_message_id"] and proposal["nonce"] and proposal["card_chat_id"]:
            return proposal["card_message_id"]
        nonce = proposal["nonce"] or uuid.uuid4().hex
        reserved = proposal["card_reserved_at"] or now
        if not _within_send_window(now, reserved):
            raise RuntimeError("拍板卡回执待核对，飞书去重窗口已结束")
        _, body = _card_payload(dict(proposal, nonce=nonce))
        # Commit the exact card generation before sending. A retry uses the same key.
        db.execute(
            """UPDATE proposals SET status='pending', nonce=?, card_reserved_at=?,
            card_message_id=NULL, card_chat_id=NULL, snooze_until=NULL, note=NULL, updated_at=?
            WHERE proposal_id=?""",
            (nonce, reserved, now, proposal_id),
        )

    if not _within_send_window(time.time(), reserved):
        raise RuntimeError("拍板卡回执待核对，飞书去重窗口已结束")
    receipt = _send_message(
        "--user-id", OWNER_ID, _key("card", nonce), "--msg-type", "interactive", "--content", body, runner=lark_runner
    )
    mid = receipt["message_id"]
    with patrol.write_transaction(db):
        current = patrol.get_proposal(db, proposal_id)
        if not current or current["nonce"] != nonce:
            return None
        if current["card_message_id"]:
            return current["card_message_id"]
        db.execute(
            """UPDATE proposals SET card_message_id=?, card_chat_id=?, updated_at=?
            WHERE proposal_id=? AND nonce=?""",
            (mid, receipt.get("chat_id") or OWNER_CHAT_ID, int(time.time()), proposal_id, nonce),
        )
    return mid


def _action_command(proposal):
    """Resolve only the supported routes, using the approved database payload."""
    kind, target, draft = (proposal[key] for key in ("target_kind", "target_id", "draft_text"))
    if kind == "feishu_dm" and re.fullmatch(r"ou_[A-Za-z0-9]+", target):
        return "--user-id", target
    if kind == "feishu_group" and re.fullmatch(r"oc_[A-Za-z0-9]+", target):
        return "--chat-id", target
    if kind == "orca_item" and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", target):
        return ["orca", "bot", "item", "comment", "--id", target, "--text=" + draft, "--json"]
    raise ValueError("未知动作或目标 ID 格式错误")


def _execute(proposal, command, *, lark_runner=None):
    try:
        if isinstance(command, tuple):
            _send_message(
                *command,
                _key("execute", proposal["proposal_id"]),
                "--text=" + proposal["draft_text"],
                runner=lark_runner,
            )
        else:
            # Orca authorizes item writes against the caller's native Pika chat.
            response = patrol._command(command, timeout=8)
            if not isinstance(response, dict) or response.get("ok") is not True:
                raise RuntimeError("缺少 Orca 操作回执")
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        # Direct inbox callbacks also call this with their own transport.
        raise RuntimeError("无法解析执行回执") from exc


def reconcile_stuck_executing(db, max_age_sec=STUCK_EXECUTING_SECONDS, *, now=None):
    """Downgrade proposals stuck in 'executing' beyond max_age_sec to 'execution_uncertain'."""
    now = int(time.time()) if now is None else int(now)
    cutoff = now - int(max_age_sec)
    note = f"⚠️ 执行超时待核对（超过 {int(max_age_sec)} 秒未收到回执）。请先查看目标会话或 Orca 事项。"
    with patrol.write_transaction(db):
        rows = patrol._rows(
            db,
            """SELECT proposal_id FROM proposals
            WHERE status='executing' AND updated_at <= ? ORDER BY updated_at, proposal_id""",
            (cutoff,),
        )
        reconciled = [row["proposal_id"] for row in rows]
        if reconciled:
            db.executemany(
                """UPDATE proposals SET status='execution_uncertain', note=?, updated_at=?
                WHERE proposal_id=? AND status='executing'""",
                ((note, now, pid) for pid in reconciled),
            )
    return reconciled


def finish_approval_execution(db, proposal, execute):
    try:
        if execute(proposal) is False:
            raise RuntimeError("执行器未确认成功")
        status = "executed"
    except Exception:
        status = "execution_uncertain"
    with patrol.write_transaction(db):
        db.execute(
            """UPDATE proposals SET status=?, note=?, updated_at=?
            WHERE proposal_id=? AND status='executing'""",
            (status, OUTCOMES[status], int(time.time()), proposal["proposal_id"]),
        )
    return status


def _callback_value(event, owner_id):
    # The caller authenticates the Feishu transport before forwarding this event.
    if not isinstance(event, dict) or not owner_id or event.get("operator_id") != owner_id:
        return None
    if (event.get("type"), event.get("host"), event.get("action_tag")) != (
        "card.action.trigger",
        "im_message",
        "button",
    ):
        return None
    now = time.time_ns() // 1_000_000
    stamp = event.get("timestamp")
    if not isinstance(stamp, str) or not re.fullmatch(r"[0-9]{13}", stamp):
        return None
    if not now - 300_000 <= int(stamp) <= now + 30_000:
        return None
    try:
        value = json.loads(event["action_value"])
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(value, dict) or not all(
        isinstance(value.get(key), str) for key in ("proposal_id", "action", "nonce")
    ):
        return None
    return value if value["action"] in BUTTONS else None


def find_revising_proposal(db, card_message_id):
    if not card_message_id:
        return None
    rows = patrol._rows(
        db,
        """SELECT * FROM proposals
        WHERE card_message_id=? AND status='revising' LIMIT 1""",
        (card_message_id,),
    )
    return rows[0] if rows else None


def begin_approval_optimistic(db, callback_event, *, owner_id=OWNER_ID, executor=None, dry_run=False):
    """Validate click, commit optimistic state, and return card JSON + optional pending execution."""
    value = _callback_value(callback_event, owner_id)
    if value is None:
        return None
    proposal_id, action = value["proposal_id"], value["action"]
    with patrol.write_transaction(db):
        proposal = patrol.get_proposal(db, proposal_id)
        if (
            not proposal
            or not proposal["card_message_id"]
            or proposal["card_message_id"] != callback_event.get("message_id")
            or not proposal["card_chat_id"]
            or proposal["card_chat_id"] != callback_event.get("chat_id")
            or not proposal["nonce"]
            or not hmac.compare_digest(proposal["nonce"].encode(), value["nonce"].encode())
        ):
            return None
        if proposal["status"] != "pending":
            return {
                "card": build_approval_card(proposal),
                "status": proposal["status"],
                "action": action,
                "pending_execution": None,
                "duplicate": True,
            }
        command = None
        if action == "approve" and executor is None:
            try:
                command = _action_command(proposal)
            except ValueError as exc:
                card = build_approval_card(proposal)
                card["body"]["elements"].insert(0, _paragraph(str(exc)))
                return {
                    "card": card,
                    "status": "pending",
                    "action": action,
                    "pending_execution": None,
                    "error": str(exc),
                }
        if dry_run:
            card = build_approval_card(proposal)
            card["body"]["elements"].insert(0, _paragraph(f"仅预演 · {BUTTONS[action]}"))
            return {
                "card": card,
                "status": "pending",
                "action": action,
                "pending_execution": None,
                "dry_run": True,
            }
        status = {"approve": "executing", "revise": "revising", "snooze": "snoozed", "dismiss": "dismissed"}[action]
        now = int(time.time())
        until = now + SNOOZE_SECONDS if status == "snoozed" else None
        db.execute(
            """UPDATE proposals SET status=?, snooze_until=?, note=?, updated_at=?
            WHERE proposal_id=?""",
            (status, until, OUTCOMES.get(status), now, proposal_id),
        )
        updated = patrol.get_proposal(db, proposal_id)
    pending_execution = (
        {"proposal": proposal, "proposal_id": proposal_id, "command": command, "nonce": proposal["nonce"]}
        if status == "executing"
        else None
    )
    return {
        "card": build_approval_card(updated),
        "status": status,
        "action": action,
        "pending_execution": pending_execution,
    }


def finish_approval_async(db, pending_execution, *, executor=None, lark_runner=None):
    """Execute a claimed approval outside DB locks, rolling back explicit rejections to pending."""
    proposal = pending_execution["proposal"] if "proposal" in pending_execution else pending_execution
    command = pending_execution.get("command") if isinstance(pending_execution, dict) else None
    proposal_id = proposal["proposal_id"]
    current = patrol.get_proposal(db, proposal_id)
    if not current or current["status"] != "executing" or current["nonce"] != proposal["nonce"]:
        displayed = current or dict(proposal, status="execution_uncertain")
        return {
            "status": displayed["status"],
            "card": build_approval_card(displayed),
            "proposal": current,
            "rolled_back": False,
            "reason": "",
        }
    reason = ""
    try:
        runner = executor or (lambda row: _execute(row, command or _action_command(row), lark_runner=lark_runner))
        if runner(proposal) is False:
            raise RuntimeError("执行器未确认成功")
        status = "executed"
        note = OUTCOMES["executed"]
    except ExplicitRejectionError as exc:
        status = "pending"
        reason = str(exc) or type(exc).__name__
        note = f"发送被拒绝：{reason[:200]}"
    except Exception as exc:
        status = "execution_uncertain"
        reason = type(exc).__name__
        note = f"⚠️ 执行结果待核对（{reason}）。请先查看目标会话或 Orca 事项。"
    now = int(time.time())
    with patrol.write_transaction(db):
        if status == "pending":
            db.execute(
                """UPDATE proposals SET status='pending', nonce=?, note=?, updated_at=?
                WHERE proposal_id=? AND status='executing' AND nonce=?""",
                (uuid.uuid4().hex, note, now, proposal_id, proposal["nonce"]),
            )
        else:
            db.execute(
                """UPDATE proposals SET status=?, note=?, updated_at=?
                WHERE proposal_id=? AND status='executing' AND nonce=?""",
                (status, note, now, proposal_id, proposal["nonce"]),
            )
        updated = patrol.get_proposal(db, proposal_id)
    final_status = updated["status"] if updated else status
    return {
        "status": final_status,
        "card": build_approval_card(updated or dict(proposal, status=final_status, note=note)),
        "proposal": updated,
        "rolled_back": final_status == "pending",
        "reason": reason,
    }


def handle_approval_callback(db, callback_event, *, owner_id=OWNER_ID, executor=None, dry_run=False):
    """Return a replacement card for an authenticated click, including a retry.

    A successful executor returns normally (including None); False or an exception
    records an uncertain outcome. A dry run leaves the proposal pending.
    """
    begun = begin_approval_optimistic(db, callback_event, owner_id=owner_id, executor=executor, dry_run=dry_run)
    if begun is None:
        return None
    pending = begun["pending_execution"]
    if pending is None:
        return begun["card"]
    # Persist the claim before any external write. An interrupted process leaves
    # it executing so another click cannot repeat a potentially successful write.
    proposal = pending["proposal"]
    command = pending["command"]
    status = finish_approval_execution(db, proposal, executor or (lambda row: _execute(row, command)))
    return build_approval_card(dict(proposal, status=status, note=OUTCOMES[status]))


def patrol_once(db, *, dry_run=False, limit=MAX_PATROL_ATTEMPTS, lark_runner=None):
    """Collect updates and deliver a bounded batch of cards, with failed sends retryable."""
    if dry_run:
        with patrol.sqlite_snapshot(db) as snapshot:
            return _patrol_once(snapshot, dry_run=True, limit=limit, lark_runner=lark_runner)
    return _patrol_once(db, dry_run=False, limit=limit, lark_runner=lark_runner)


def _patrol_once(db, *, dry_run, limit, lark_runner):
    if not dry_run:
        reconcile_stuck_executing(db)
    collection = patrol.collect_signals(db)
    proposals = patrol.list_proposals(db, "pending") + patrol.list_proposals(db, "snoozed")
    proposals.sort(key=lambda p: (p["urgency"] != "high", p["created_at"], p["proposal_id"]))
    result = {
        "status": collection["status"],
        "sources": {name: source["status"] for name, source in collection["sources"].items()},
        "new_proposal_ids": collection["new_proposal_ids"],
        "cards": {},
        "errors": {},
    }
    attempts_left = min(limit, MAX_PATROL_ATTEMPTS)
    now = time.time()
    for proposal in proposals:
        if attempts_left <= 0:
            break
        if proposal["status"] == "pending" and proposal["card_message_id"]:
            continue
        if proposal["status"] == "snoozed" and (proposal["snooze_until"] or 0) > now:
            continue
        proposal_id = proposal["proposal_id"]
        reserved = proposal["card_reserved_at"]
        if (
            not dry_run
            and proposal["status"] == "pending"
            and reserved is not None
            and not _within_send_window(now, reserved)
        ):
            result["errors"][proposal_id] = "RuntimeError"
            result["status"] = "degraded"
            continue
        attempts_left -= 1
        try:
            card = send_approval_card(db, proposal_id, dry_run=dry_run, lark_runner=lark_runner)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            result["errors"][proposal_id] = type(exc).__name__
            result["status"] = "degraded"
        else:
            if card:
                result["cards"][proposal_id] = card
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=patrol.DEFAULT_DB)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("patrol", help="采集增量并发送待拍板卡")
    run.add_argument("--dry-run", action="store_true", help="生成草稿和卡片预览")
    run.add_argument("--limit", type=int, default=MAX_PATROL_ATTEMPTS, help="每轮投递尝试次数（上限 5）")
    args = parser.parse_args(argv)
    if args.limit < 1:
        parser.error("--limit 需要大于 0")
    if args.dry_run:
        with patrol.sqlite_snapshot(args.db) as snapshot:
            patrol.schema(snapshot)
            result = _patrol_once(snapshot, dry_run=True, limit=args.limit, lark_runner=None)
    else:
        with closing(patrol.open_db(args.db)) as db:
            result = patrol_once(db, limit=args.limit)
    print(_json(result))


if __name__ == "__main__":
    main()
