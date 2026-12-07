"""Ticket-scoped Feishu progress cards and idempotent original-message receipts."""

import hashlib
import html
import json
import os
import re
import subprocess
import time

import feishu_direct
from tools.worker_delivery import ensure_worker_index
from feishu_card import MAX_TITLE_CHARS, button_row, callback_button, card_config, card_header, notation
from feishu_markdown import (
    table_cells,
    sanitize_for_feishu_card,
    strip_markdown_for_plain_text,
    unwrap_outer_markdown_fence,
)


QUIET_SECONDS = 75
LIVE_SECONDS = 3
FIRST_CARD_SECONDS = 7
FIRST_CARD_TEXT = "已收到，正在处理中。"
RETRY_WINDOW = 55 * 60
QUIET_TEXT = "暂时没有新的阶段结果，有进展会在这里更新。"
FOLLOW_TEXT = "收到这条补充，我会并入原任务。"
SELECTION_TEXT = "收到你的选择，我会按这个选项继续。"
_CARD_MAX_BYTES = 30 * 1024
_CARD_SAFE_MAX_BYTES = 28 * 1024
LONG_REPLY_THRESHOLD_BYTES = 24 * 1024
PROGRESS_STATES = {
    "in_progress": ("任务进度", "blue"),
    "completed": ("已回复", "green"),
    "needs_confirm": ("需确认", "orange"),
}
_PROGRESS_ALIASES = {
    "running": "in_progress",
    "done": "completed",
    "confirm": "needs_confirm",
    "await_choice": "needs_confirm",
}
_VALID_HEADER_TEMPLATES = frozenset({"blue", "green", "orange", "grey", "indigo", "turquoise", "wathet", "red"})
_MERMAID_FENCE = re.compile(r"^ {0,3}(?:`{3,}|~{3,})\s*mermaid\b", re.IGNORECASE | re.MULTILINE)
_MARKDOWN = re.compile(
    r"^[ \t]*(?:#{1,6}[ \t]+|(?:[-*+]|\d+\.)[ \t]+|>[ \t]+)"
    r"|\*\*[^*\n]+?\*\*|`[^`\n]+`|```|\[[^\]\n]+\]\(https?://[^)\n]+\)",
    re.MULTILINE,
)
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_TABLE_SEPARATOR = re.compile(r"[ \t]*:?-{3,}:?[ \t]*")


class RequestError(RuntimeError):
    label = "飞书回执不明"

    def __init__(self, diagnostic):
        self.diagnostic = diagnostic
        super().__init__(self.label + " · " + diagnostic)


class Rejected(RequestError):
    label = "飞书明确拒绝该操作"


class RateLimited(RequestError):
    label = "飞书接口触发频控"


class CircuitOpen(RequestError):
    label = "飞书通道熔断中"


def schema(db):
    ensure_worker_index(db)
    db.execute("""CREATE TABLE IF NOT EXISTS progress_cards(
        ticket TEXT PRIMARY KEY, mode TEXT NOT NULL, card TEXT, stage TEXT, ping_at INTEGER)""")
    db.execute("""CREATE TABLE IF NOT EXISTS progress_live(
        ticket TEXT PRIMARY KEY, live_detail TEXT, plan_text TEXT, milestone TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS progress_posts(
        ticket TEXT, kind TEXT, body TEXT NOT NULL, reserved INTEGER NOT NULL, mid TEXT, thread TEXT,
        PRIMARY KEY(ticket,kind))""")
    db.execute("""CREATE TABLE IF NOT EXISTS progress_stages(
        ticket TEXT, digest TEXT, PRIMARY KEY(ticket,digest))""")
    db.execute("""CREATE TABLE IF NOT EXISTS progress_uncertain(
        ticket TEXT, operation TEXT, PRIMARY KEY(ticket,operation))""")
    db.execute("""CREATE TABLE IF NOT EXISTS final_intents(
        ticket TEXT PRIMARY KEY,digest TEXT NOT NULL,reserved INTEGER NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS final_text_formats(
        ticket TEXT PRIMARY KEY,format TEXT NOT NULL,attempt INTEGER NOT NULL)""")


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()[:48]


def prepare(db, ticket, posts):
    """Persist the exact first payload and retry window before any network mutation."""
    schema(db)
    with db:
        for kind, body in posts:
            db.execute(
                """INSERT OR IGNORE INTO progress_posts(ticket,kind,body,reserved)
                SELECT ticket,?,?,? FROM inbox WHERE ticket=? AND (state='claimed'
                OR (? IN ('follow','selection','inbox-light') AND state IN ('intake','queued','sent')))""",
                (kind, body, int(time.time()), ticket, kind),
            )


def progress_controls(ticket, finished, scope):
    if finished:
        first = callback_button("换模型重试", {"action": "progress_retry", "ticket": ticket})
        label, action = ("开新话题", "progress_new") if scope == "dm" else ("打开控制台", "progress_panel")
        return button_row(first, callback_button(label, {"action": action, "ticket": ticket}))
    return button_row(
        callback_button("停止本任务", {"action": "progress_stop", "ticket": ticket}, style="danger"),
        callback_button("刷新进度", {"action": "refresh", "ticket": ticket}),
    )


def _build_card_json(
    header,
    text,
    *,
    finished=False,
    live_detail=None,
    plan_text=None,
    milestone=None,
    actions_text=None,
    task_summary=None,
    totem_label=None,
    controls=None,
):
    stage = {"tag": "markdown", "content": text}
    elements = [stage]
    if task_summary:
        summary = re.sub(r"[`*_\[\]~]", lambda match: f"&#{ord(match[0])};", html.escape(task_summary))
        elements.insert(0, {"tag": "markdown", "content": "**任务**：" + summary})
    hint = "回复本卡可补充当前任务"
    details = []
    if plan_text:
        details.append({"tag": "markdown", "content": plan_text})
    if milestone:
        details.append({"tag": "markdown", "content": "**最新进展**\n" + milestone})
    if actions_text:
        details.append({"tag": "markdown", "content": actions_text})
    if live_detail and live_detail != hint and not task_summary:
        details.append(notation(str(live_detail)))
    if details or (task_summary and not finished):
        if not finished:
            lines = text.splitlines()
            opening = "\n".join(lines[:2]).rstrip()
            if len(opening) > 80:
                preview = strip_markdown_for_plain_text(opening)[:79].rstrip() + "…"
                stage.clear()
                stage.update(tag="div", text={"tag": "plain_text", "content": preview})
                details.insert(0, {"tag": "markdown", "content": text})
            elif len(lines) > 2:
                stage["content"] = opening
                details.insert(0, {"tag": "markdown", "content": "\n".join(lines[2:])})
        elements.append(
            {
                "tag": "collapsible_panel",
                "expanded": not finished,
                "header": {"title": {"tag": "plain_text", "content": "执行计划与过程"}},
                "border": {"color": "grey-200", "corner_radius": "6px"},
                "elements": details or [{"tag": "markdown", "content": "执行计划尚未更新。"}],
            }
        )
    elif live_detail == hint:
        elements.extend([{"tag": "hr"}, notation(hint)])
    if totem_label:
        suffix = "2小时内跨群贴此表情可收素材或续办" if finished else "跨群贴此表情收素材"
        elements.append(notation(f"素材图腾：{totem_label}（{suffix}）"))
    if task_summary and live_detail:
        elements.append(notation(str(live_detail)))
    if controls:
        elements.append(controls)
    return json.dumps(
        {
            "schema": "2.0",
            "config": card_config(),
            "header": header,
            "body": {"elements": elements},
        },
        ensure_ascii=False,
    )


def _truncate_utf8(text, max_bytes, suffix="\n\n…（内容过长，已自动截断）"):
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    suffix_bytes = suffix.encode("utf-8")
    budget = max(0, max_bytes - len(suffix_bytes))
    trimmed = encoded[:budget].decode("utf-8", errors="ignore").rstrip()
    return trimmed + suffix


def card(
    text,
    finished=False,
    ticket=None,
    *,
    live_detail=None,
    plan_text=None,
    milestone=None,
    actions_text=None,
    title=None,
    header_template=None,
    heading_prefix=None,
    task_summary=None,
    totem_label=None,
    controls=None,
    state=None,
):
    state = _PROGRESS_ALIASES.get(state, state)
    if state in PROGRESS_STATES:
        finished = state == "completed"
    default_heading, default_template = PROGRESS_STATES.get(
        state, PROGRESS_STATES["completed" if finished else "in_progress"]
    )
    heading = heading_prefix if isinstance(heading_prefix, str) and heading_prefix.strip() else default_heading
    subject = " ".join((title or "").split())
    subtitle = ""
    if subject:
        combined = f"{heading} · {subject}"
        if len(combined) <= MAX_TITLE_CHARS:
            heading = combined
        else:
            subtitle = subject
    if header_template in _VALID_HEADER_TEMPLATES:
        template = header_template
    else:
        template = default_template

    header = card_header(heading, template, subtitle=subtitle)
    clean_text = cur_text = sanitize_for_feishu_card(text, allow_code_blocks=False) or (
        "已处理。" if finished else FIRST_CARD_TEXT
    )
    cur_plan = sanitize_for_feishu_card(plan_text or "", allow_code_blocks=False)
    cur_milestone = sanitize_for_feishu_card(milestone or "", allow_code_blocks=False)
    cur_actions = sanitize_for_feishu_card(actions_text or "", allow_code_blocks=False)
    cur_summary = task_summary
    cur_live = live_detail
    if ticket and not finished:
        cur_live = " · ".join(filter(None, (str(live_detail).strip() if live_detail else "", "回复本卡可补充当前任务")))
    buttons = progress_controls(ticket, finished, controls) if ticket and controls in ("dm", "group") else None

    def render(body):
        return _build_card_json(
            header,
            body,
            finished=finished,
            live_detail=cur_live,
            plan_text=cur_plan,
            milestone=cur_milestone,
            actions_text=cur_actions,
            task_summary=cur_summary,
            totem_label=totem_label,
            controls=buttons,
        )

    rendered = render(cur_text)
    if len(rendered.encode("utf-8")) <= _CARD_SAFE_MAX_BYTES:
        return rendered

    # Enforce 28KB safe card ceiling by trimming secondary blocks first, then body text.
    if cur_summary:
        cur_summary = _truncate_utf8(str(cur_summary), 512, "…")
    if cur_plan:
        cur_plan = _truncate_utf8(cur_plan, 2048, "\n…（计划过长已截断）")
    if cur_milestone:
        cur_milestone = _truncate_utf8(cur_milestone, 1024, "…")
    if cur_actions:
        cur_actions = _truncate_utf8(cur_actions, 1024, "\n…（轨迹过长已截断）")
    if cur_live:
        cur_live = _truncate_utf8(str(cur_live), 1024, "…")
    rendered = render(cur_text)
    if len(rendered.encode("utf-8")) <= _CARD_SAFE_MAX_BYTES:
        return rendered

    overhead = len(render("").encode("utf-8"))
    # Account for JSON escaping margin safely.
    text_budget = max(256, _CARD_SAFE_MAX_BYTES - overhead - 512)
    cur_text = _truncate_utf8(cur_text, text_budget)
    rendered = render(cur_text)
    while len(rendered.encode("utf-8")) > _CARD_SAFE_MAX_BYTES and text_budget > 128:
        text_budget = max(128, int(text_budget * 0.75))
        cur_text = _truncate_utf8(clean_text, text_budget)
        rendered = render(cur_text)
    return rendered


def reply_card(text):
    content = json.dumps(
        {
            "schema": "2.0",
            "config": card_config(),
            "body": {
                "elements": [{"tag": "markdown", "content": sanitize_for_feishu_card(text, allow_code_blocks=False)}]
            },
        },
        ensure_ascii=False,
    )
    return content if len(content.encode("utf-8")) <= _CARD_MAX_BYTES else None


def _table_cells(line):
    if "|" not in line:
        return []
    return table_cells(line)


def classify_reply_format(text):
    fence = ""
    previous = ""
    for line in unwrap_outer_markdown_fence(text).splitlines():
        marker = _FENCE.match(line)
        if marker:
            run, suffix = marker.groups()
            if not fence:
                fence = run
                previous = ""
            elif run.startswith(fence) and not suffix.strip():
                fence = ""
            continue
        if fence:
            continue
        separator = _table_cells(line)
        if (
            separator
            and all(_TABLE_SEPARATOR.fullmatch(cell) for cell in separator)
            and len(_table_cells(previous)) == len(separator)
        ):
            return "card" if reply_card(text) else "markdown"
        previous = line
    return "markdown" if _MARKDOWN.search(text) else "text"


def is_oversize_reply(text, *, limit=LONG_REPLY_THRESHOLD_BYTES):
    """Return True when reply text exceeds the safe inline limit (>24KB) for doc degradation."""
    return len((text or "").encode("utf-8")) > limit


def classify_reply_format_detail(text):
    """Return reply format together with oversize (>24KB) and mermaid hints for callers."""
    fmt = classify_reply_format(text)
    encoded_len = len((text or "").encode("utf-8"))
    return {
        "format": fmt,
        "oversize": encoded_len > LONG_REPLY_THRESHOLD_BYTES,
        "bytes": encoded_len,
        "has_mermaid": bool(_MERMAID_FENCE.search(text or "")),
    }


def request(argv, env, timeout=15, *, sleep_fn=None):
    kind = feishu_direct.cli_operation(argv)
    with feishu_direct.operation_budget(kind, timeout, sleep_fn=sleep_fn) as operation:
        while True:
            try:
                raw = feishu_direct.cli_check_output(argv, env, timeout=timeout)
            except subprocess.CalledProcessError as exc:
                raw = exc.stderr or exc.output or b""
            except TimeoutError as exc:
                if operation.retry_after is not None:
                    raise RateLimited("rate_limit_deadline") from exc
                raise
            except feishu_direct.CliCircuitOpen as exc:
                raise CircuitOpen(str(exc) or "circuit_open") from exc
            except feishu_direct.DirectFeishuError as exc:
                raise RequestError(exc.diagnostic) from exc
            try:
                result = json.loads(raw)
            except (TypeError, ValueError):
                raise RequestError("invalid_receipt") from None
            if not isinstance(result, dict):
                raise RequestError("invalid_receipt")
            if result.get("ok") is True and isinstance(result.get("data") or {}, dict):
                return result.get("data") or {}
            limited, delay = feishu_direct.cli_rate_limit(result)
            if limited:
                if operation.remaining:
                    operation.retry_after = delay
                    continue
                raise RateLimited("http=429")
            if feishu_direct.cli_server_error(result) and operation.remaining:
                continue
            error = result.get("error")
            if not isinstance(error, dict):
                raise RequestError("invalid_receipt")
            code = error.get("code")
            diagnostic = f"code={code}" if type(code) is int and 0 <= code <= 9_999_999_999 else "invalid_receipt"
            if code in feishu_direct.REJECTED_CODES:
                raise Rejected(diagnostic)
            if error.get("subtype") == "missing_scope":
                raise Rejected("missing_scope")
            raise RequestError(diagnostic)


def _resolve_direct_client(direct_client):
    if direct_client is False:
        return None
    if direct_client is not None:
        return direct_client
    if os.environ.get("PIKA_FEISHU_DIRECT") == "0":
        return None
    return feishu_direct.get_default_client()


def reply_message_id(event):
    if event.get("_progress_reply_to"):
        return event["_progress_reply_to"]
    if event.get("_inbox_button") or event.get("_inbox_handoff"):
        anchor = event.get("root_id") or event.get("reply_to")
        if anchor:
            return anchor
    return event["message_id"]


def post(
    db,
    ticket,
    event,
    kind,
    lark,
    env,
    *,
    user_id=None,
    expected_chat=None,
    title=None,
    task_summary=None,
    totem_label=None,
    controls=None,
    direct_client=None,
):
    row = db.execute(
        "SELECT body,reserved,mid,thread FROM progress_posts WHERE ticket=? AND kind=?", (ticket, kind)
    ).fetchone()
    if not row:
        raise RuntimeError("缺少发送记录")
    body, reserved, mid, thread = row
    if mid:
        return mid, thread
    if not 0 <= time.time() - reserved < RETRY_WINDOW:
        raise RuntimeError("已过飞书去重窗口，需核对原会话")
    idem_key = digest(ticket + ":" + kind)
    card_body = (
        card(body, ticket=ticket, title=title, task_summary=task_summary, totem_label=totem_label, controls=controls)
        if kind == "card"
        else None
    )
    with feishu_direct.operation_budget("keyed_write", 15, cli_fallback=True) as operation:
        data = None
        client = _resolve_direct_client(direct_client)
        if client is not None and not user_id:
            msg_type = "interactive" if kind == "card" else "text"
            content_payload = card_body if kind == "card" else json.dumps({"text": body}, ensure_ascii=False)
            try:
                data = client.reply_message(
                    reply_message_id(event),
                    msg_type,
                    content_payload,
                    reply_in_thread=(event["chat_type"] == "group"),
                    uuid=idem_key,
                )
            except feishu_direct.DirectRejected as exc:
                raise Rejected(exc.diagnostic) from None
            except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError) as exc:
                if (
                    getattr(exc, "code", None) == feishu_direct.RATE_LIMIT_CODE
                    or getattr(exc, "http_status", None) == 429
                ):
                    raise RateLimited(exc.diagnostic) from exc
                if not operation.remaining:
                    raise RequestError(getattr(exc, "diagnostic", "attempt_budget_exhausted")) from exc
        if data is None:
            target = (
                ("+messages-send", "--user-id", user_id)
                if user_id
                else ("+messages-reply", "--message-id", reply_message_id(event))
            )
            args = lark("im", *target, "--idempotency-key", idem_key)
            if kind == "card":
                args.extend(["--msg-type", "interactive", "--content", card_body])
            else:
                args.append("--text=" + body)
            if event["chat_type"] == "group" and not user_id:
                args.append("--reply-in-thread")
            data = request(args, env)
    mid = data.get("message_id")
    if not isinstance(mid, str) or not re.fullmatch(r"om_[A-Za-z0-9]+", mid):
        raise RuntimeError("缺少飞书消息回执")
    if expected_chat and data.get("chat_id") not in (None, expected_chat):
        raise RuntimeError("私聊回执的会话与已核验的主人私聊不符")
    thread = data.get("thread_id")
    db.execute("UPDATE progress_posts SET mid=?,thread=? WHERE ticket=? AND kind=?", (mid, thread, ticket, kind))
    return mid, thread


def replace_card(mid, content, lark, env, *, direct_client=None):
    client = _resolve_direct_client(direct_client)
    attempts = 0
    if client is not None:
        try:
            client.patch_card(mid, content)
            return dict(feishu_direct.last_operation_meta())
        except feishu_direct.DirectRejected as exc:
            raise Rejected(exc.diagnostic) from None
        except feishu_direct.DirectUnavailable:
            attempts += max(1, feishu_direct.last_operation_meta().get("attempts", 1))
        except feishu_direct.CircuitOpen as exc:
            raise CircuitOpen(exc.diagnostic) from exc
        except feishu_direct.DirectFeishuError as exc:
            if exc.code == feishu_direct.RATE_LIMIT_CODE or exc.http_status == 429:
                raise RateLimited(exc.diagnostic) from exc
            raise RequestError(exc.diagnostic) from exc
    data = json.dumps({"content": content}, ensure_ascii=False)
    request(lark("im", "messages", "patch", "--message-id", mid, "--data", data), env)
    total = attempts + max(1, feishu_direct.last_operation_meta().get("attempts", 1))
    return {"retried": total > 1, "attempts": total}


def patch_card(
    mid,
    text,
    lark,
    env,
    finished=False,
    ticket=None,
    *,
    live_detail=None,
    plan_text=None,
    milestone=None,
    actions_text=None,
    title=None,
    header_template=None,
    heading_prefix=None,
    task_summary=None,
    totem_label=None,
    controls=None,
    direct_client=None,
    state=None,
):
    return replace_card(
        mid,
        card(
            text,
            finished,
            ticket,
            live_detail=live_detail,
            plan_text=plan_text,
            milestone=milestone,
            actions_text=actions_text,
            title=title,
            header_template=header_template,
            heading_prefix=heading_prefix,
            task_summary=task_summary,
            totem_label=totem_label,
            controls=controls,
            state=state,
        ),
        lark,
        env,
        direct_client=direct_client,
    )


def prepare_stage(db, ticket, text):
    if not text or len(text) > 1600:
        raise ValueError("请用 1 至 1600 字说明进度")
    prepare(db, ticket, [("text-" + digest(text), text), ("card", text)])


def reserve_final(db, ticket, state, destination, target_group, answer, *, reply_format=None):
    fingerprint = digest(json.dumps([destination, target_group, answer], ensure_ascii=False))
    inserted = db.execute(
        "INSERT OR IGNORE INTO final_intents VALUES (?,?,?)", (ticket, fingerprint, int(time.time()))
    ).rowcount
    if inserted:
        if reply_format:
            db.execute("INSERT INTO final_text_formats VALUES (?,?,0)", (ticket, reply_format))
        db.commit()
        db.execute("BEGIN IMMEDIATE")
    stored, reserved = db.execute("SELECT digest,reserved FROM final_intents WHERE ticket=?", (ticket,)).fetchone()
    if stored != fingerprint or not 0 <= time.time() - reserved < RETRY_WINDOW:
        raise ValueError("上次最终回复待核对，请先确认原会话的发送情况")
    if not db.execute(
        """SELECT 1 FROM inbox WHERE ticket=? AND state=?
            AND NOT EXISTS(SELECT 1 FROM work WHERE parent=? AND seen=0)""",
        (ticket, state, ticket),
    ).fetchone():
        raise ValueError("任务状态已变更，请核对后再交付")
    return bool(inserted)


def checkpoint_final_text(db, ticket, state, destination, target_group, answer, reply_format):
    """Persist the next format and fence senders that race while committing it."""
    attempt = db.execute(
        """INSERT INTO final_text_formats VALUES (?,?,1)
        ON CONFLICT(ticket) DO UPDATE SET format=excluded.format, attempt=attempt+1
        RETURNING attempt""",
        (ticket, reply_format),
    ).fetchone()[0]
    db.commit()
    db.execute("BEGIN IMMEDIATE")
    if db.execute("SELECT attempt FROM final_text_formats WHERE ticket=?", (ticket,)).fetchone() != (attempt,):
        raise ValueError("另一进程已接手回复，请核对发送情况")
    reserve_final(db, ticket, state, destination, target_group, answer)


def update(db, ticket, event, text, lark, env, *, title=None):
    if db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (ticket,)).fetchone():
        return
    token = digest(text)
    if db.execute("SELECT 1 FROM progress_stages WHERE ticket=? AND digest=?", (ticket, token)).fetchone():
        return
    db.execute("INSERT OR IGNORE INTO progress_cards(ticket,mode) VALUES (?,'new')", (ticket,))
    mode, mid, old_stage = db.execute("SELECT mode,card,stage FROM progress_cards WHERE ticket=?", (ticket,)).fetchone()
    receipt = None
    operation = "card" if mode == "new" else token
    try:
        if mode == "new":
            receipt = post(db, ticket, event, "card", lark, env, title=title)
            mid = receipt[0]
            db.execute("UPDATE progress_cards SET mode='card',card=? WHERE ticket=?", (mid, ticket))
            operation = token
            first = db.execute("SELECT body FROM progress_posts WHERE ticket=? AND kind='card'", (ticket,)).fetchone()[
                0
            ]
            if first != text:
                patch_card(mid, text, lark, env, ticket=ticket, title=title)
        elif mode == "card":
            live = db.execute(
                "SELECT live_detail,plan_text,milestone FROM progress_live WHERE ticket=?", (ticket,)
            ).fetchone()
            detail, plan, milestone = live or (None, None, None)
            patch_card(
                mid,
                text,
                lark,
                env,
                ticket=ticket,
                title=title,
                live_detail=detail,
                plan_text=plan,
                milestone=milestone,
            )
    except Rejected:
        if db.execute(
            "SELECT 1 FROM progress_uncertain WHERE ticket=? AND operation=?", (ticket, operation)
        ).fetchone():
            raise RuntimeError("前次发送回执不明，保留原路由")
        db.execute("UPDATE progress_cards SET mode='text' WHERE ticket=?", (ticket,))
        db.commit()
        db.execute("BEGIN IMMEDIATE")
        eligible = db.execute(
            """SELECT 1 FROM progress_cards JOIN inbox USING(ticket)
            WHERE ticket=? AND state='claimed' AND mode='text' AND stage IS ?
            AND NOT EXISTS(SELECT 1 FROM progress_stages WHERE ticket=? AND digest=?)
            AND NOT EXISTS(SELECT 1 FROM final_intents WHERE ticket=?)
            AND NOT EXISTS(SELECT 1 FROM work WHERE parent=? AND seen=0)""",
            (ticket, old_stage, ticket, token, ticket, ticket),
        ).fetchone()
        if not eligible:
            return
        mode = "text"
    except RateLimited:
        raise
    except (OSError, RuntimeError, subprocess.SubprocessError):
        db.execute("INSERT OR IGNORE INTO progress_uncertain VALUES (?,?)", (ticket, operation))
        db.commit()
        raise
    if mode == "text":
        receipt = post(db, ticket, event, "text-" + token, lark, env)
    db.execute("INSERT INTO progress_stages VALUES (?,?)", (ticket, token))
    next_ping = time.time() + QUIET_SECONDS if mid and mode != "text" else None
    db.execute("UPDATE progress_cards SET stage=?,ping_at=? WHERE ticket=?", (text, next_ping, ticket))
    return receipt
