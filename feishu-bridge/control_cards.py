"""CardKit 2.0 builders. Callback values are intents, never authorization."""

import hashlib
import html
import json
import math
import time
from typing import Any, Iterable, Optional

from feishu_card import (
    button_row,
    callback_button,
    card_config,
    card_header,
    notation,
    plain_text as _plain,
    short_title,
)
from feishu_markdown import escape_markdown_text, sanitize_for_feishu_card
from slash_router import EFFORTS, MODELS, SlashCommand, format_runtime_footer


Card = dict[str, Any]
MAX_CARD_BYTES = 28 * 1024
STOP_PAGE_SIZE = 8


def _md(content):
    return {"tag": "markdown", "content": sanitize_for_feishu_card(content, allow_code_blocks=False)}


def _button(label, action, style="default", **value):
    return callback_button(label, {"action": action, **value}, style=style)


def _rows(buttons):
    return [button_row(*buttons[start : start + 2]) for start in range(0, len(buttons), 2)]


def _card(title, elements, color="blue", *, subtitle=""):
    card = {
        "schema": "2.0",
        "config": card_config(),
        "header": card_header(title, color, subtitle=subtitle),
        "body": {"vertical_spacing": "8px", "padding": "8px 12px 12px 12px", "elements": elements},
    }
    if len(json.dumps(card, ensure_ascii=False, separators=(",", ":")).encode()) > MAX_CARD_BYTES:
        raise ValueError("Card exceeds 28 KiB")
    return card


def _slash(label, command, argument="", style="default"):
    return _button(label, "slash", style, command=command, argument=argument)


def _back():
    return button_row(_slash("返回控制台", "panel"))


def _literal(text):
    return escape_markdown_text(html.escape(text, quote=False))


def build_control_panel_card(
    status_summary: Optional[str] = None,
    footer_on: bool = True,
    focus_until: Optional[str] = None,
    *,
    scope="当前私聊话题",
    model="Hydrogen · 中（默认）",
    tasks=(),
    quotas: Optional[Iterable[str]] = None,
    owner_private: bool = True,
) -> Card:
    buttons = [
        _slash("模型与档位", "model", style="primary_filled"),
        _slash("停止运行中", "stop", style="danger"),
        _slash("状态与盯单", "status"),
    ]
    if owner_private:
        buttons.append(_slash("记忆与技能", "memory"))
    buttons.append(_slash("专注 2h", "focus", "2h"))
    if owner_private:
        buttons.append(_slash("开新话题", "new"))
    buttons.extend(
        [
            _slash("底栏开关", "footer", "off" if footer_on else "on"),
            _slash("刷新面板", "panel"),
        ]
    )
    running = "当前无运行中任务"
    if tasks:
        running = f"运行中 {len(tasks)} 项 · " + "、".join(_task_label(task) for task in tasks[:2])
        if len(tasks) > 2:
            running += " 等"
    elements = [
        _md(
            f"**范围** · {_literal(scope)}\n**当前模型** · {_literal(model)}"
            f"　底栏{'开' if footer_on else '关'}\n{running}"
        )
    ]
    if status_summary:
        elements.append(_md(status_summary))
    quota_lines = [_literal(line) for line in (quotas or ()) if isinstance(line, str) and line.strip()]
    if quota_lines:
        elements.append(_md("**当前额度**\n" + "\n".join(quota_lines)))
    elements.append(notation("模型限本话题 · 停止需选任务 · 专注限本人 · 底栏按会话"))
    if focus_until:
        elements.append(notation("专注至 " + focus_until))
    return _card("Pika 控制台", elements + [{"tag": "hr"}] + _rows(buttons))


def _options(title, command, options, current=None):
    return _card(
        title,
        _rows(
            [
                _slash(label, command, value, "primary_filled" if value == current else "default")
                for value, label in options
            ]
        )
        + [{"tag": "hr"}, _back()],
        subtitle="选好时长即开启专注" if command == "focus" else "点选即应用",
    )


MODEL_PICKER_OPTIONS = (
    ("hydrogen low", "Hy · 低快"),
    ("hydrogen medium", "Hy · 中默认"),
    ("hydrogen high", "Hy · 高"),
    ("orchestrator-neon medium", "Orch Neon"),
    ("neon medium", "Neon · 中"),
    ("sol medium", "Sol · 中"),
    ("carbon high", "Carbon · 高"),
)


def build_model_picker_card(
    current_model: Optional[str] = None,
    *,
    command="model",
    scope="当前私聊话题",
    marker=None,
    effort="medium",
    retry_ticket=None,
) -> Card:
    current = next((alias for alias, full in MODELS.items() if full == current_model), current_model)
    if current in MODELS:
        current += " " + (effort or "medium")
    if current is None:
        current = "hydrogen medium"
    payload = (
        dict(ticket=retry_ticket) if retry_ticket else dict(command=command, **({"marker": marker} if marker else {}))
    )
    buttons = [
        _button(
            label,
            "progress_retry_model" if retry_ticket else "slash",
            "primary_filled" if value == current else "default",
            argument=value,
            **payload,
        )
        for value, label in MODEL_PICKER_OPTIONS
    ]
    title = "模型与档位" if command == "model" else "重试模型"
    text = f"**范围** · {_literal(scope)}\n点选后切换本话题的模型和档位，其他群保持原设置。"
    if command == "retry":
        text = "点选本次重试使用的模型和档位。"
    if not retry_ticket:
        buttons.append(_slash("返回控制台", "panel"))
    return _card(title, [_md(text), {"tag": "hr"}] + _rows(buttons))


def _task_label(task):
    return _literal(f"[{task['where']}] {task['title']}")


def build_stop_selector_card(tasks, page):
    first = page * STOP_PAGE_SIZE
    current = tasks[first : first + STOP_PAGE_SIZE]
    if not current:
        return build_control_result_card("当前没有任何运行中的任务。")
    lines = [f"{index}. {_task_label(task)}" for index, task in enumerate(current, first + 1)]
    buttons = [
        _button(f"停 {index}", "control_stop", "danger", ticket=task["ticket"])
        for index, task in enumerate(current, first + 1)
    ]
    pages = [
        _button(label, "slash", command="stop", argument="", page=target)
        for label, target in (("上一页", page - 1), ("下一页", page + 1))
        if target >= 0 and target * STOP_PAGE_SIZE < len(tasks)
    ]
    return _card(
        "选择要停止的任务",
        [_md("点编号只停止对应任务。\n" + "\n".join(lines)), {"tag": "hr"}]
        + _rows(buttons)
        + _rows([*pages, _slash("返回控制台", "panel")]),
        "orange",
    )


def build_reasoning_picker_card(current_effort: Optional[str] = None) -> Card:
    return _options("选择推理强度", "reasoning", zip(EFFORTS, ("低", "中", "高", "极高")), current_effort)


def build_focus_picker_card() -> Card:
    return _options("专注多久？", "focus", [("30m", "30 分钟"), ("1h", "1 小时"), ("2h", "2 小时")])


def _submit(label, name):
    return callback_button(label, {"form": name}, style="primary_filled", form_name=name)


def build_command_picker_card(intent: SlashCommand, *, topics: Iterable[str] = ()) -> Card:
    """Render every picker returned by parse_slash_command."""
    kind, name = intent.card_type, intent.command
    if kind == "panel":
        return build_control_panel_card()
    if kind == "model_picker":
        return build_model_picker_card(command=name)
    if kind == "reasoning_picker":
        return build_reasoning_picker_card()
    if kind == "focus_picker":
        return build_focus_picker_card()
    if kind == "confirm":
        return _card(
            "确认指令",
            [_md(intent.echo)]
            + _rows(
                [
                    _button("确认", "confirm_slash", "primary_filled", command=name, argument=intent.argument),
                    _slash("返回控制台", "panel"),
                ]
            ),
        )
    if kind == "footer_picker":
        return _options("回复底栏", name, [("on", "开启"), ("off", "关闭")])
    if kind == "restart_picker":
        return _options("重启哪个服务？", name, [(key, key) for key in ("bridge", "sentinel", "all")])
    labels = {
        "topics": "输入话题关键词",
        "watch_input": "想等谁回复什么？",
        "title_input": "输入新标题",
        "memory_picker": "输入「查 关键词」或「删 关键词」",
    }
    if kind not in labels:
        raise ValueError("Expected an interactive command")
    elements = []
    if kind == "topics":
        options = list(topics)
        if options:
            lines = [
                f"{index}. {escape_markdown_text(html.escape(' '.join(topic.split())))}"
                for index, topic in enumerate(options, 1)
            ]
            elements.append(_md("\n".join(lines)))
            elements.extend(_rows([_slash(f"选 {index}", name, topic) for index, topic in enumerate(options, 1)]))
    elements.append(
        {
            "tag": "form",
            "name": "command_form",
            "elements": [
                {"tag": "input", "name": "argument", "required": True, "label": _plain(labels[kind])},
                _submit("确定", "slash_" + name),
            ],
        }
    )
    return _card(labels[kind], elements + [_back()])


def build_control_result_card(text, *, success=True, pending=False, back=True):
    title, color = ("处理中", "blue") if pending else (("已完成", "green") if success else ("操作提示", "orange"))
    return _card(title, [_md(_literal(text))] + ([_back()] if back else []), color)


def build_live_status_card(snapshot):
    def read_state(key, empty):
        if key in snapshot.get("pending", ()):
            return "查询中，可点刷新"
        return "暂不可读" if snapshot.get(key) is None else empty

    running = snapshot.get("running")
    bridge_running = snapshot.get("bridge_running")
    task_line = f"Orca 运行中 {running} 项" if running is not None else f"Orca {read_state('running', '')}"
    if bridge_running is not None:
        task_line += f" · 飞书处理中 {bridge_running} 项"
    items = snapshot.get("items") or ()
    item_lines = [f"• {_literal(short_title(title, 20))} · {_literal(state)}" for title, state in items[:2]]
    if len(items) > 2:
        item_lines[-1] += f"（另 {len(items) - 2} 项）"

    loops = snapshot.get("loops")
    loop_lines = (
        [read_state("loops", "暂无开放盯单")]
        if loops is None
        else [
            (f"待回 {loops['people']} 人" if loops.get("people") else f"待回 {loops.get('waiting_reply', 0)} 条"),
            *(_literal(line) for line in loops.get("summaries", ())[:1]),
        ]
    )
    focus = snapshot.get("focus")
    if focus:
        loop_lines[0] += f" · 专注剩 {max(0, math.ceil((focus - time.time()) / 60))} 分钟"
    else:
        loop_lines[0] += " · 专注" + read_state("focus", "未开启")

    inbox = snapshot.get("inbox")
    inbox_lines = (
        [read_state("inbox", "暂无待办")]
        if inbox is None
        else [
            f"待处理 {inbox['count']} 条",
            *(_literal(short_title(title, 20)) for title in inbox.get("titles", ())[:2]),
        ]
    )
    bridge = snapshot.get("bridge") or read_state("bridge", "")
    sentinel = snapshot.get("sentinel") or read_state("sentinel", "")
    quota_lines = [_literal(line) for line in snapshot.get("quotas") or () if isinstance(line, str) and line.strip()]
    quota_block = "\n".join(quota_lines) if quota_lines else "额度" + read_state("quotas", "暂无数据")
    elements = [
        _md("\n".join(["**进行中事项**", task_line, *(item_lines or [read_state("items", "暂无开放事项")])])),
        _md("\n".join(["**盯单与专注**", *loop_lines])),
        _md("\n".join(["**情报匣待办** · " + inbox_lines[0], *inbox_lines[1:]])),
        _md(
            "**守护与额度**\n桥接 "
            + (snapshot.get("bridge_transport", "") + "✓" if bridge == "正常" else bridge)
            + " · 哨兵 "
            + ("✓" if sentinel == "正常" else sentinel)
            + "\n"
            + quota_block
        ),
    ]
    elements.append(button_row(_slash("刷新状态", "status", style="primary_filled"), _slash("打开控制台", "panel")))
    return _card("状态与盯单", elements, "green" if bridge == sentinel == "正常" else "blue")


def build_memory_skills_card(recent_memories, skill_tips, *, view="recent", memory_count=5):
    if view == "skills":
        elements = [_md("**常用技能**\n" + "\n".join(f"• {_literal(tip)}" for tip in skill_tips))]
    else:
        lines = [
            f"{index}. {_literal(short_title(memory, 36))}"
            for index, memory in enumerate(recent_memories[:memory_count], 1)
        ]
        elements = [_md("\n".join([f"**最近 {memory_count} 条记忆**", *(lines or ["暂无可展示的记忆。"])]))]
    elements += [
        _md(
            "**快捷口令**\n`/hy hi` Hydrogen 高 · `/on` Orch Neon · `/ne` Neon\n"
            "`/m` 选模型 · `/focus 2h` 专注两小时\n`/watch ...` 加盯单 · `/stop` 停止当前任务"
        ),
        notation("仅在私聊展示 · 刷新索引会更新 Orca 工作区和本地文件索引"),
    ]
    if memory_count == 10:
        recent_label, recent_view = "最近5条记忆", "recent"
    else:
        recent_label, recent_view = "最近10条记忆", "recent10"
    elements.append({"tag": "hr"})
    elements.extend(
        _rows(
            [
                _button(recent_label, "control_view", view=recent_view),
                _button("常用技能", "control_view", view="skills"),
                _button("刷新索引", "control_view", view="atlas"),
                _slash("返回控制台", "panel"),
            ]
        )
    )
    return _card("记忆与技能", elements)


def build_collapsible_progress_card(
    title: str,
    summary: str,
    tool_steps: Iterable[str],
    *,
    finished=False,
    body_markdown="",
    model_label="",
    elapsed_sec=None,
    show_stop=True,
    header_template="blue",
) -> Card:
    steps = list(tool_steps)
    details = "\n".join(steps[-30:])
    elements = [_md(body_markdown)] if body_markdown else []
    if summary:
        elements.append(_md(summary))
    elements.append(
        {
            "tag": "collapsible_panel",
            "expanded": not finished,
            "header": {"title": _plain(f"工具步骤 · {len(steps)}")},
            "elements": [_md(details[-2400:])] if details else [],
        }
    )
    if show_stop and not finished:
        elements.append(button_row(_slash("停止任务", "stop", style="danger")))
    footer = format_runtime_footer(model_label, elapsed_sec)
    if footer:
        elements.append(notation(footer))
    return _card(title, elements, header_template)


def draft_submit_name(card_id: str, nonce: str, revision: int) -> str:
    binding = json.dumps([card_id, nonce, revision], ensure_ascii=False).encode()
    return "send_" + hashlib.sha256(binding).hexdigest()[:24]


def _preview(text, budget):
    def size(value):
        return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))

    if size(text) <= budget:
        return text
    suffix = "\n…（预览已截断，可复制完整原文）"
    low, high = 0, min(len(text), budget)
    while low < high:
        middle = (low + high + 1) // 2
        if size(text[:middle] + suffix) <= budget:
            low = middle
        else:
            high = middle - 1
    return text[:low] + suffix


def build_editable_draft_card(
    card_id: str,
    target_label: str,
    summary: str,
    draft_text: str,
    *,
    nonce: str,
    revision=1,
    editing=False,
    model_label="Gemini",
) -> Card:
    value = {"card_id": card_id, "nonce": nonce, "revision": revision}
    elements = [{"tag": "markdown", "content": _preview(_md(summary)["content"], 4096)}] if summary else []
    if editing:
        elements.append(
            {
                "tag": "form",
                "name": "draft_form",
                "elements": [
                    {
                        "tag": "input",
                        "name": "draft_text",
                        "input_type": "multiline_text",
                        "default_value": draft_text if len(draft_text) <= 1000 else "",
                        "required": True,
                        "max_length": 1000,
                    },
                    _submit("发出修改版", draft_submit_name(card_id, nonce, revision)),
                ],
            }
        )
        elements.append(button_row(_button("取消编辑", "draft_cancel_edit", **value)))
    else:
        elements.append({"tag": "div", "text": _plain(_preview(draft_text, 19 * 1024))})
        elements.append({"tag": "hr"})
        elements.append(button_row(_button("直接发出", "draft_send", "primary_filled", **value)))
        elements.extend(
            _rows(
                [
                    _button(label, action, **value)
                    for label, action in (
                        ("原地改字", "draft_edit"),
                        ("复制原文", "draft_copy"),
                        ("换口吻", "draft_rewrite"),
                        ("忽略", "draft_ignore"),
                    )
                ]
            )
        )
    action_hint = (
        (
            "原文超过 1000 字，编辑框为空。请粘贴核对后的完整稿件再提交。"
            if len(draft_text) > 1000
            else "提交修改后按草稿目标发送。"
        )
        if editing
        else "直接发出将按草稿目标发送。改字或复制前可先核对正文。"
    )
    elements.append(notation(" · ".join(filter(None, (action_hint, model_label)))))
    return _card("修改草稿" if editing else "待发草稿", elements, subtitle=target_label)


def build_high_risk_approval_card(approval_id: str, title: str, action_desc: str, impact: str, *, nonce: str) -> Card:
    value = {"approval_id": approval_id, "nonce": nonce}
    return _card(
        title,
        [_md(action_desc), _md("影响范围\n" + impact)]
        + _rows(
            [
                _button("仅此次允许", "approve_once", "primary_filled", **value),
                _button("拒绝", "deny", "danger", **value),
            ]
        ),
        "orange",
    )
