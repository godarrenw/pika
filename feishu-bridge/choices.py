"""Authenticated, one-use decisions. Buttons contain an opaque decision id and option index."""

import hashlib
import html
import json
import re
import time

from feishu_card import button_row, callback_button, card_config, card_header, notation, plain_text
from feishu_markdown import escape_markdown_text


_COMPACT_LABEL = re.compile(r"[\w .，、？！?!-]{1,5}")


def schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS choices(
        nonce TEXT PRIMARY KEY,ticket TEXT,chat TEXT,card TEXT,question TEXT,options TEXT,selected INTEGER)""")


def _markdown_label(text):
    return escape_markdown_text(html.escape(" ".join(text.split())))


def prepare(ticket, text):
    obj = json.loads(text)
    question, options = obj.get("question"), obj.get("options")
    if not isinstance(question, str) or not 1 <= len(question.strip()) <= 200:
        raise ValueError("请提供简短的确认问题")
    if (
        not isinstance(options, list)
        or not 2 <= len(options) <= 5
        or not all(isinstance(o, str) and 0 < len(o.strip()) <= 80 for o in options)
        or len(set(options)) != len(options)
    ):
        raise ValueError("需要二至五个不同的简短选项")
    recommended = obj.get("recommended_index", obj.get("recommended"))
    if type(recommended) is not int or not 0 <= recommended < len(options):
        recommended = None
    nonce = hashlib.sha256((ticket + json.dumps([question, options])).encode()).hexdigest()[:40]
    long_options = any(not _COMPACT_LABEL.fullmatch(label.strip()) for label in options)
    elements = [{"tag": "markdown", "content": f"**{_markdown_label(question)}**"}]
    if long_options:
        lines = []
        for index, label in enumerate(options):
            suffix = "（推荐）" if recommended == index else ""
            lines.append(f"{index + 1}. {_markdown_label(label)}{suffix}")
        elements.append({"tag": "markdown", "content": "\n".join(lines)})
    buttons = []
    for index, label in enumerate(options):
        btn_label = f"选 {index + 1}" if long_options else label.strip()
        btn_type = "primary_filled" if recommended == index else "default"
        buttons.append(callback_button(btn_label, {"choice": nonce, "index": index}, style=btn_type))
    elements.append({"tag": "hr"})
    if long_options and len(buttons) in (3, 5):
        elements.append(button_row(*buttons[:3]))
        buttons = buttons[3:]
    elements.extend(button_row(*buttons[start : start + 2]) for start in range(0, len(buttons), 2))
    elements.append(
        notation("点选后按该选项继续当前任务。" + ("也可回复选项编号。" if long_options else "也可直接回复选项文字。"))
    )
    card = {
        "schema": "2.0",
        "config": card_config(),
        "header": card_header("需要你确认", "blue"),
        "body": {"elements": elements},
    }
    return nonce, question, options, card


def resolved_card(question, selected_label):
    return {
        "schema": "2.0",
        "config": card_config(),
        "header": card_header("已确认选择", "green"),
        "body": {
            "elements": [
                {"tag": "markdown", "content": f"**{_markdown_label(question)}**"},
                {"tag": "hr"},
                {"tag": "div", "text": plain_text(f"已选择：{selected_label}（正在继续处理）")},
            ]
        },
    }


def resolve(db, row, index):
    if not row:
        return False
    nonce, ticket, options = row
    if type(index) is not int or not 0 <= index < len(json.loads(options)):
        return False
    changed = db.execute("UPDATE inbox SET state='queued' WHERE ticket=? AND state='await_choice'", (ticket,))
    if changed.rowcount != 1:
        return False
    db.execute("UPDATE choices SET selected=? WHERE nonce=?", (index, nonce))
    return True


def _choice_value(event, owner):
    if (
        event.get("type") != "card.action.trigger"
        or not owner
        or event.get("operator_id") != owner
        or event.get("host") != "im_message"
        or event.get("action_tag") != "button"
    ):
        return None
    value = event.get("action_value")
    try:
        if isinstance(value, str):
            value = json.loads(value)
    except ValueError:
        return None
    if isinstance(value, dict) and isinstance(value.get("choice"), str) and "action" not in value:
        return value
    return None


def resolved_card_for_click(db, event, owner):
    """Return the recorded selection for an authenticated repeat click."""
    value = _choice_value(event, owner)
    if value is None:
        return None
    row = db.execute(
        """SELECT question, options, selected FROM choices
        WHERE nonce=? AND chat=? AND card=? AND selected IS NOT NULL""",
        (value["choice"], event.get("chat_id"), event.get("message_id")),
    ).fetchone()
    if row is None:
        return None
    question, options, selected = row
    labels = json.loads(options)
    if type(selected) is int and 0 <= selected < len(labels):
        return resolved_card(question, labels[selected])
    return None


def click(db, event, owner, start):
    stamp = event.get("timestamp")
    now = time.time_ns() // 1_000_000
    if (
        not isinstance(stamp, str)
        or not re.fullmatch("[0-9]{13}", stamp)
        or not max(start, now - 300000) <= int(stamp) <= now + 30000
    ):
        return False
    value = _choice_value(event, owner)
    if value is None:
        return False
    with db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute(
            "SELECT nonce,ticket,options FROM choices WHERE nonce=? AND chat=? AND card=? AND selected IS NULL",
            (value["choice"], event.get("chat_id"), event.get("message_id")),
        ).fetchone()
        return resolve(db, row, value.get("index"))


def text_selection(db, event, scope, root, acknowledge):
    # Only a uniquely matching open decision in this DM or this verified group thread.
    raw = event["content"].strip()
    raw = re.sub(r"^(?:@_user_\d+|@Pika)\s*", "", raw, flags=re.I).strip()
    with db:
        db.execute("BEGIN IMMEDIATE")
        reply = event.get("reply_to")
        direct = (
            reply and db.execute("SELECT 1 FROM choices WHERE chat=? AND card=?", (event["chat_id"], reply)).fetchone()
        )
        rows = db.execute(
            """SELECT c.nonce,c.ticket,c.options,w.mid,w.scope,c.card FROM choices c
                        JOIN work w USING(ticket) JOIN inbox i USING(ticket)
                        WHERE c.chat=? AND c.selected IS NULL AND i.state='await_choice'""",
            (event["chat_id"],),
        ).fetchall()
        matches = []
        for nonce, ticket, options, mid, other_scope, card in rows:
            if direct and card != reply:
                continue
            if not direct and event["chat_type"] == "group" and (not root or not (mid == root or other_scope == scope)):
                continue
            opts = json.loads(options)
            if re.fullmatch("[1-5]", raw):
                index = int(raw) - 1
                if index >= len(opts):
                    continue
            elif raw in opts:
                index = opts.index(raw)
            else:
                continue
            matches.append(((nonce, ticket, options), index))
        if len(matches) != 1:
            return False
        acknowledge()
        if not resolve(db, *matches[0]):
            return False
        db.execute("UPDATE inbox SET state='linked', event='{}' WHERE mid=?", (event["message_id"],))
        return True
