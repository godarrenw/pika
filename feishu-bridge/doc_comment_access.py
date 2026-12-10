"""Access-scope and prompt formatting helpers for Feishu document comments."""

from __future__ import annotations

import os


def allowed_open_ids(delegate_open_id: str) -> tuple[str, ...]:
    """Return non-owner open_ids authorized to @mention Pika in document comments."""
    return (delegate_open_id,) if delegate_open_id else ()


def access_scope(event: dict | None, *, owner_open_id: str) -> str:
    """Return 'owner' for the owner or 'document_public' for other authorized commenters."""
    return "owner" if event and event.get("author_open_id") == owner_open_id else "document_public"


def window_title(file_token: str, doc_title: str, day_key: str, *, scope: str) -> str:
    """Format the Orca window title for owner vs document_public doc comment rooms."""
    prefix = "云文档批注" if scope == "owner" else "云文档批注（公开域）"
    return f"{prefix} · {doc_title or file_token[:12]} · {day_key}"


def session_marker(event: dict, intent: dict, *, owner_open_id: str, day_key: str) -> str:
    """Isolate document_public Orca sessions from owner sessions on the same document."""
    scope = intent.get("access_scope") or access_scope(event, owner_open_id=owner_open_id)
    suffix = "" if scope == "owner" else ":public"
    return f"doc:{event['file_type']}:{event['file_token']}{suffix}:{day_key}"


def format_prompt(
    event: dict,
    *,
    bridge_path,
    owner_open_id: str = "",
    delegate_open_id: str = "",
    doc_title: str = "",
    request_text: str = "",
    scope: str = "owner",
) -> str:
    """Format an Orca worker prompt with explicit owner vs document_public boundaries."""
    file_type, file_token, comment_id = event["file_type"], event["file_token"], event["comment_id"]
    reply_id = event["reply_id"]
    quoted = (event.get("quoted_text") or "").strip()
    comment = (request_text or event.get("comment_text") or "").strip()
    history = event.get("thread_context") or []
    lines = [
        "【飞书云文档批注任务】",
        f"文档：{file_type} / {file_token}" + (f"（{doc_title}）" if doc_title else ""),
        f"批注定位：comment_id={comment_id}，reply_id={reply_id}",
    ]
    delegate_label = (os.environ.get("PIKA_DELEGATE_NAME") or "授权成员").strip()
    is_delegate = scope != "owner" and bool(delegate_open_id and event.get("author_open_id") == delegate_open_id)
    if scope != "owner":
        if is_delegate:
            lines.append(
                f"权限域：document_public（授权协作者：{delegate_label}；"
                "可在合作项目文档中按与主人一致的能力读取对应合作项目目录"
                "（可通过 `/Volumes/D/code/WORKSPACE_INDEX.md` 定位合作项目目录）、"
                "开展文献/网页/代码调研，并按批注要求直接修改当前文档；"
                "仅严禁读取、引用或泄露主人私人记忆（`MEMORY.md` / `memory/` 私人笔记）、"
                "私人飞书数据（私聊/情报匣/个人日历/个人待办）、"
                "与当前合作项目无关的他人隐私，以及切模或遥控等 owner 专属系统控制操作）"
            )
        else:
            lines.append(
                "权限域：document_public（非主人；仅限当前文档正文与该批注楼层上下文，"
                "严禁读取、引用或泄露主人私人记忆、私人飞书数据，严禁切模或遥控等 owner 专属操作）"
            )
    if event.get("is_whole_doc"):
        lines.append("批注范围：整篇文档")
    elif quoted:
        lines.append(f"划词原文：{quoted[:1200]}")
    if history:
        turns = [
            f"- {'主人' if t.get('author_open_id') == owner_open_id else (t.get('author_open_id') or '成员')}：{(t.get('comment_text') or '').strip()[:300]}"
            for t in history[-8:]
            if (t.get("comment_text") or "").strip()
        ]
        if turns:
            lines.append("楼层历史回复：\n" + "\n".join(turns))
    actor = "主人" if scope == "owner" else (delegate_label if is_delegate else "授权成员")
    lines.append(f"{actor}本次批注：{comment}")
    reply_cmd = (
        f"python3 {bridge_path} reply-doc-comment "
        f"--file-token {file_token} --file-type {file_type} "
        f"--comment-id {comment_id} --reply-id {reply_id} --text-file <临时回复文件>"
    )
    if scope == "owner":
        req_line = (
            "1) 先用 `lark-doc` 读取并核对文档相关段落，按主人批注要求直接修改文档"
            "（若是纯问答/建议类批注则按需作答不乱改文档）。"
        )
    elif is_delegate:
        req_line = (
            "1) 先用 `lark-doc` 读取并核对当前文档相关段落；可结合对应合作项目目录"
            "（通过 `/Volumes/D/code/WORKSPACE_INDEX.md` 定位）及文献/网页/代码调研，"
            "按批注要求直接修改当前文档（若是纯问答/建议类批注则按需作答不乱改文档），"
            "同时严格遵守上述私人记忆、私人飞书数据、无关他人隐私及 owner 专属操作限制。"
        )
    else:
        req_line = (
            "1) 先用 `lark-doc` 读取并核对当前文档相关段落，仅基于当前文档正文与该批注楼层上下文按批注要求处理或作答"
            "（严禁调用主人私人记忆、私人飞书数据源或 owner 专属能力）。"
        )
    lines.extend(
        [
            "执行要求：",
            req_line,
            f"2) 处理完成后**必须**将精炼修改结果写入临时文件并执行 `{reply_cmd}` 发回该批注楼层。",
        ]
    )
    return "\n".join(lines)
