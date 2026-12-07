"""Inspect session backgroundTasks, queuedMessages, and safe tool summaries."""

from __future__ import annotations

import json
from pathlib import PurePath
import re
import shlex


_HIDDEN = "[已隐藏]"
_ABS_PREFIX = r"(?:(?<![A-Za-z0-9_.-])(?<![A-Za-z0-9_.-]/)|(?<![A-Za-z0-9_./-])--?[A-Za-z][A-Za-z0-9_-]{0,15})"
_ABS_ROOT = (
    rf"(?:{_ABS_PREFIX}/(?:Users|Volumes|private|tmp|opt|etc|var|usr|home|bin|sbin|root"
    r"|mnt|proc|sys|dev|Library|System|Applications)(?=/|[\s`'\"”’)\]，。；、]|$)|"
    rf"{_ABS_PREFIX}~/)"
)
_ABS_PATH = re.compile(
    rf"""(["'`])(?:file://)?{_ABS_ROOT}.*?\1|“(?:file://)?{_ABS_ROOT}[^”]*”"""
    rf"""|‘(?:file://)?{_ABS_ROOT}[^’]*’|(?:file://)?{_ABS_ROOT}(?:\\ |[^\s<>"'`”’)\]，。；、])*"""
)
_ROOT_NAMES = frozenset(
    {"users", "volumes", "private", "tmp", "opt", "etc", "var", "usr", "home", "bin", "sbin", "root"}
)
_WORKING_BG_STATES = frozenset({"working", "running"})
_SKIP_QUEUE_STATES = frozenset({"returned", "withdrawn", "cancelled", "canceled"})
_BG_FALLBACK_KINDS = {
    "command": "后台命令",
    "agent": "后台代理",
    "monitor": "后台监控",
    "workflow": "后台工作流",
}
_SAFE_MODULE = re.compile(r"^[A-Za-z0-9_.-]{1,40}$")
_SAFE_GIT_SUB = frozenset(
    "status diff log show add commit fetch pull push branch checkout switch worktree rebase merge stash rev-parse".split()
)
_SAFE_SUBCOMMANDS = {
    "gh": frozenset({"issue", "pr", "run", "workflow", "status", "api", "repo"}),
    "ruff": frozenset({"check", "format"}),
    "orca": frozenset({"orchestration", "agent", "bot", "worktree", "automations", "skills"}),
    "codex": frozenset({"exec", "review", "status"}),
}
_EXTRA_SAFE_CLI = frozenset(
    {"claude", "lark-cli", "sqlite3", "jq", "ps", "lsof", "rsync", "tar", "zip", "unzip", "codex", "gh", "ruff"}
)
_SHELL_RUNNERS = frozenset({"sh", "bash", "zsh"})
_MAX_BG_TASKS = 4
_COMMAND_KEYS = ("command", "cmd", "CommandLine", "command_line")
_SHELL_TOKEN = re.compile(
    r"""[ \t\r]+|\#[^\n]*"""
    r"""|(?P<heredoc><<(?!<)(?P<heredoc_strip>-?)[ \t]*(?P<heredoc_delim>'[^'\n]+'|\"[^\"\n]+\"|\\?[A-Za-z0-9_.-]+))"""
    r"""|(?P<separator>[;&|\n]+)"""
    r"""|(?P<word>(?:'[^']*'|"(?:(?:\\[\s\S])|[^"\\])*"|\\[\s\S]|[^'"\\;&|\s<])+)"""
    r"""|<"""
)
_SHELL_ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
_CURL_USERINFO = re.compile(
    r"""(?i)(?<![a-z0-9_-])(?:-u|--(?:proxy-)?user)(?:\s+|=)"""
    r"""(?:"[^"\n:]*:[^"\n]*"|'[^'\n:]*:[^'\n]*'|(?=[^\s;,，。；、)\]]*:)[^\s;,，。；、)\]]+)"""
)


def command_parts(value):
    """Split shell command strings or argv lists into individual commands."""
    if isinstance(value, dict):
        value = next((value[key] for key in _COMMAND_KEYS if value.get(key)), None)
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except ValueError:
            decoded = None
        if isinstance(decoded, (dict, list)):
            yield from command_parts(decoded)
            return
        if isinstance(decoded, str):
            value = decoded
        parts, pos, pending_heredocs = [], 0, []
        while pos < len(value):
            match = _SHELL_TOKEN.match(value, pos)
            if not match:
                return
            pos = match.end()
            if match["heredoc"]:
                strip_tabs = bool(match["heredoc_strip"])
                raw_delim = match["heredoc_delim"]
                try:
                    delim = shlex.split(raw_delim)[0]
                except ValueError:
                    delim = raw_delim.strip("'\"\\")
                pending_heredocs.append((strip_tabs, delim))
            elif match["separator"]:
                if parts:
                    yield parts
                    parts = []
                if "\n" in match["separator"] and pending_heredocs:
                    for strip_tabs, delim in pending_heredocs:
                        while pos < len(value):
                            nl = value.find("\n", pos)
                            end = len(value) if nl == -1 else nl + 1
                            line = value[pos : nl if nl != -1 else len(value)].rstrip("\r")
                            pos = end
                            if strip_tabs:
                                line = line.lstrip("\t")
                            if line == delim:
                                break
                    pending_heredocs.clear()
            elif match["word"]:
                try:
                    parts.extend(shlex.split(match["word"]))
                except ValueError:
                    return
        if parts:
            yield parts
        return
    if not isinstance(value, (list, tuple)) or not all(isinstance(part, str) for part in value):
        return
    start = 0
    for index, token in enumerate(value):
        if token and all(char in ";&|\n" for char in token):
            if index > start:
                yield value[start:index]
            start = index + 1
    if start < len(value):
        yield value[start:]


def ordered_commands(value):
    """Yield inner argv segments after stripping env prefixes and subshells."""
    for parts in command_parts(value):
        if PurePath(parts[0]).name == "env":
            parts = parts[1:]
        start = next((i for i, part in enumerate(parts) if not _SHELL_ASSIGNMENT.match(part)), len(parts))
        parts = parts[start:]
        if not parts:
            continue
        program = PurePath(parts[0]).name
        if program in ("sh", "bash", "zsh") and len(parts) >= 3 and parts[1] in ("-c", "-lc"):
            yield from ordered_commands(parts[2])
            continue
        yield parts


def is_delegation_command(command, orca_programs):
    """Return True when command invokes an `orca orchestration` subcommand."""
    return any(PurePath(p[0]).name in orca_programs and p[1:2] == ["orchestration"] for p in ordered_commands(command))


def sanitize_session_text(raw, *, detailed, telemetry_mod, max_len=48):
    """Strip paths, secrets, and control markup from background/tool summary text."""
    if not isinstance(raw, str):
        return ""
    text = re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]", "", raw)
    text = re.sub(r"[\x00-\x1f\x7f-\x9f]", " ", text)
    text = text.replace(" · ", " - ")
    marker = "\x00"
    text = _CURL_USERINFO.sub(marker, text)
    text = telemetry_mod._PLAN_SECRET.sub(marker, text)
    text = telemetry_mod._PLAN_OPAQUE.sub(marker, text)

    def replace_path(match):
        if not detailed:
            return marker
        name = telemetry_mod._safe_basename(match[0])
        return name if name and name.lower() not in _ROOT_NAMES else marker

    text = _ABS_PATH.sub(replace_path, text)
    text = telemetry_mod._PLAN_PATH.sub(replace_path, text)
    cleaned = " ".join(text.replace(marker, _HIDDEN).split())
    if not cleaned:
        return ""
    remainder = cleaned.replace(_HIDDEN, "").strip(" -_，。；：:.,/\\()[]{}`'\"")
    if not any(ch.isalnum() for ch in remainder):
        return ""
    if telemetry_mod._MILESTONE_UNSAFE.search(cleaned):
        return ""
    if telemetry_mod._ABSOLUTE_TITLE_PATH.search(cleaned) or telemetry_mod._TITLE_URI.search(cleaned):
        return ""
    if not detailed and _HIDDEN in cleaned and telemetry_mod._MILESTONE_PATH_FRAGMENT.search(cleaned):
        return ""
    if len(cleaned) > max_len:
        cleaned = cleaned[: max_len - 1].rstrip() + "…"
    return cleaned


def _raw_bg_label(item):
    for key in ("description", "title", "name", "summary", "label", "command", "lastMessage"):
        val = item.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    op = item.get("operation")
    if isinstance(op, dict):
        tool_name = op.get("toolName")
        if isinstance(tool_name, str) and tool_name.strip():
            return tool_name.strip()
    return ""


def extract_active_background_tasks(history, *, detailed=False, telemetry_mod=None):
    """Return active (state=='working') backgroundTasks entries with redacted summaries."""
    if not isinstance(history, dict):
        return []
    bg = history.get("backgroundTasks")
    if isinstance(bg, list):
        raw_items = [(item, False) for item in bg]
    elif isinstance(bg, dict):
        tasks = bg.get("tasks") if isinstance(bg.get("tasks"), list) else ()
        children = bg.get("children") if isinstance(bg.get("children"), list) else ()
        raw_items = [*((item, False) for item in tasks), *((item, True) for item in children)]
    else:
        return []

    seen_ids = set()
    active = []
    for index, (item, is_child) in enumerate(raw_items):
        if not isinstance(item, dict):
            continue
        state = str(item.get("state") or "").strip().lower()
        if state not in _WORKING_BG_STATES:
            continue
        if is_child and str(item.get("membership") or "live").strip().lower() == "settled":
            continue
        task_id = item.get("id")
        task_id = task_id if isinstance(task_id, str) and task_id.strip() else f"bg-{index + 1}"
        if task_id in seen_ids:
            continue
        seen_ids.add(task_id)
        kind = str(item.get("kind") or "command").strip().lower()
        fallback = _BG_FALLBACK_KINDS.get(kind, "后台任务")
        raw_label = _raw_bg_label(item)
        if telemetry_mod is not None and raw_label:
            summary = sanitize_session_text(raw_label, detailed=detailed, telemetry_mod=telemetry_mod, max_len=48)
            summary = telemetry_mod._format_display(summary, 48) if summary else fallback
        else:
            summary = fallback
        active.append({"id": task_id, "kind": kind, "summary": summary, "state": "working"})
    return active[-_MAX_BG_TASKS:]


def has_active_background_tasks(history):
    """Fast check for any active backgroundTasks entry."""
    return bool(extract_active_background_tasks(history, detailed=False, telemetry_mod=None))


def format_background_tasks_plan(tasks, *, extra_plan=""):
    """Format active backgroundTasks into the card collapsible plan section."""
    if not tasks:
        return extra_plan
    lines = ["**后台任务**"]
    for task in tasks[-_MAX_BG_TASKS:]:
        summary = task.get("summary") or "后台任务"
        lines.append(f"- 🔄 {summary}（进行中）")
    section = "\n".join(lines)
    return f"{section}\n\n{extra_plan}" if extra_plan else section


def _queued_item_body(item):
    body = item.get("body")
    if isinstance(body, dict) and body:
        return body
    text = item.get("text")
    if isinstance(text, str) and text.strip():
        return {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": text}]}
    return {}


def _foreground_summary(history, *, detailed, telemetry_mod):
    latest = history.get("latestTurn") or {}
    turn = latest.get("turn") or {}
    turn_id = latest.get("itemId")
    if not (history.get("working") is True or turn.get("state") == "running"):
        return ""
    items = history.get("items") or ()
    action, _ = telemetry_mod._latest_action(items, turn_id, detailed=detailed)
    if action:
        for prefix in ("▶ 正在", "最近动作：已", "✗ 未完成", "正在"):
            if action.startswith(prefix):
                action = action[len(prefix) :].strip()
                break
        if action:
            return action
    plan = telemetry_mod._latest_plan(items, turn_id, detailed=detailed) or ""
    for line in plan.splitlines():
        if line.startswith("- 🔄 "):
            raw_title = re.sub(r"\\([*_`~#\[\]()>\\])", r"\1", line.removeprefix("- 🔄 ").strip())
            sanitized = sanitize_session_text(raw_title, detailed=detailed, telemetry_mod=telemetry_mod)
            return telemetry_mod._format_display(sanitized, 48) if sanitized else "前序任务"
    return "前序任务"


def inspect_queued_ticket(history, ticket, *, detailed=False, telemetry_mod):
    """Return queue position and sanitized predecessor summary when ticket is in queuedMessages."""
    if not isinstance(history, dict) or not ticket:
        return None
    raw_queue = history.get("queuedMessages")
    if not isinstance(raw_queue, list) or not raw_queue:
        return None
    active_queue = [
        item
        for item in raw_queue
        if isinstance(item, dict) and str(item.get("state") or "").strip().lower() not in _SKIP_QUEUE_STATES
    ]
    position = None
    for idx, item in enumerate(active_queue, 1):
        if telemetry_mod._user_matches_ticket(_queued_item_body(item), ticket):
            position = idx
            break
    if position is None:
        return None

    queue_total = len(active_queue)
    bg_tasks = extract_active_background_tasks(history, detailed=detailed, telemetry_mod=telemetry_mod)
    fg_summary = _foreground_summary(history, detailed=detailed, telemetry_mod=telemetry_mod)
    if bg_tasks:
        action = f"排队第 {position} 位 · 等待前序后台命令完成"
        wait_head = f"排队第 {position} 位 · 等待前序后台命令完成：{bg_tasks[0]['summary']}"
    else:
        action = f"排队第 {position} 位 · 等待前序任务完成"
        wait_head = (
            f"排队第 {position} 位 · 等待前序任务完成：{fg_summary}"
            if fg_summary and fg_summary != "前序任务"
            else f"排队第 {position} 位 · 等待前序任务完成"
        )

    plan_lines = [
        "**队列等待状态**",
        f"- ⏳ 排队第 {position} 位（共 {queue_total} 条待处理）",
    ]
    if bg_tasks:
        for task in bg_tasks:
            plan_lines.append(f"- 🔄 前序后台命令：{task['summary']}")
    elif fg_summary:
        plan_lines.append(f"- 🔄 前序活跃任务：{fg_summary}")
    else:
        plan_lines.append("- 🔄 等待前序任务或后台命令完成")

    return {
        "queued": True,
        "queue_position": position,
        "queue_total": queue_total,
        "queue_summary": wait_head,
        "action": action,
        "plan": "\n".join(plan_lines),
        "background_tasks": bg_tasks,
    }


def sanitize_tool_summary(body, inputs, *, telemetry_mod):
    """Extract and sanitize toolSummary for detailed owner progress display."""
    raw = None
    for container in (body, inputs if isinstance(inputs, dict) else None):
        if not isinstance(container, dict):
            continue
        for key in ("toolSummary", "tool_summary"):
            val = container.get(key)
            if isinstance(val, str) and val.strip():
                raw = val.strip()
                break
        if raw:
            break
    if not raw:
        return ""
    cleaned = sanitize_session_text(raw, detailed=True, telemetry_mod=telemetry_mod, max_len=42)
    if not cleaned or not telemetry_mod._is_safe_detailed_text(cleaned):
        return ""
    return cleaned


def _python_label(args, *, telemetry_mod):
    args_iter = iter(args)
    flag = next(
        (arg for arg in args_iter if arg not in ("-B", "-I", "-O", "-OO", "-u", "-E", "-s", "-S", "-q", "-v")), ""
    )
    if flag == "-m":
        module = next(args_iter, "")
        if module in ("pytest", "unittest"):
            return f"运行 {module}"
        if (
            _SAFE_MODULE.fullmatch(module)
            and not telemetry_mod._BASENAME_SECRET.search(module)
            and not telemetry_mod._MODEL_SECRET.search(module)
        ):
            return f"运行 {module}"
        return "运行 python 脚本"
    if flag == "-c" or not flag or flag.startswith("-"):
        return "运行 python 脚本"
    script_name = telemetry_mod._safe_basename(flag)
    if script_name:
        candidate = f"运行 {script_name}"
        if telemetry_mod._is_safe_detailed_text(candidate):
            return candidate
    return "运行 python 脚本"


def detailed_command_label(command, *, telemetry_mod):
    """Build a descriptive, path/secret-safe command label when toolSummary is absent."""
    commands = list(telemetry_mod._ordered_commands(command))
    if not commands:
        return telemetry_mod._command_label(command, detailed=False)
    selected = None
    for index, parts in enumerate(commands):
        prog = PurePath(parts[0]).name
        if prog in telemetry_mod._SETUP_COMMANDS or (prog == "echo" and index + 1 < len(commands)):
            continue
        selected = parts
        break
    if not selected:
        selected = commands[-1]
    program = PurePath(selected[0]).name
    args = selected[1:]
    if program == "uv" and len(args) >= 2 and args[0] == "run":
        program = PurePath(args[1]).name
        args = args[2:]
    if telemetry_mod._PYTHON.fullmatch(program):
        return _python_label(args, telemetry_mod=telemetry_mod)
    if program in _SHELL_RUNNERS and args and not args[0].startswith("-"):
        script_name = telemetry_mod._safe_basename(args[0])
        if script_name and telemetry_mod._is_safe_detailed_text(f"运行 {script_name}"):
            return f"运行 {script_name}"
    if program in ("pytest", "py.test"):
        return "运行 pytest"
    if program == "git" and args and args[0] in _SAFE_GIT_SUB:
        return f"运行 git {args[0]}"
    if program in _SAFE_SUBCOMMANDS and args and args[0] in _SAFE_SUBCOMMANDS[program]:
        return f"运行 {program} {args[0]}"
    if program in telemetry_mod._SAFE_DETAILED_CLI or program in _EXTRA_SAFE_CLI or program in ("curl", "wget"):
        return f"运行 {program}"
    return telemetry_mod._command_label(selected, detailed=False)


def format_actions_text(actions):
    """Format recent tool actions as a compact Markdown list."""
    if not actions:
        return ""
    lines = ["**最近动作**"]
    for entry in actions:
        label = entry.get("label") or "调用工具"
        state = entry.get("state")
        dur = entry.get("duration") or ""
        if state == "running":
            suffix = f"（{dur}）" if dur else ""
            lines.append(f"- 🔄 {label}{suffix}")
        elif state == "failed":
            suffix = f"（失败 · {dur}）" if dur else "（失败）"
            lines.append(f"- ⚠️ {label}{suffix}")
        else:
            suffix = f"（{dur}）" if dur else ""
            lines.append(f"- ✅ {label}{suffix}")
    return "\n".join(lines)


def select_plan_lines(lines, max_lines=12):
    """Keep head, tail, and the active step window within max_lines."""
    if len(lines) <= max_lines:
        return lines
    active_idx = next((i for i, line in enumerate(lines) if line.startswith("- 🔄 ")), None)
    if active_idx is None:
        active_idx = next((i for i, line in enumerate(lines) if line.startswith(("- ⬜ ", "- ⚠️ "))), len(lines) - 1)
    head, tail = 2, 1
    if active_idx <= max_lines - tail - 2:
        prefix = lines[: max_lines - tail - 1]
        omitted = len(lines) - tail - len(prefix)
        return [*prefix, f"- …（已略过 {omitted} 步）", *lines[-tail:]]
    suffix_start = len(lines) - (max_lines - head - 1)
    if active_idx >= suffix_start:
        omitted = suffix_start - head
        return [*lines[:head], f"- …（已略过 {omitted} 步）", *lines[suffix_start:]]
    mid_budget = max(1, max_lines - head - tail - 2)
    win_start = max(head, active_idx - mid_budget // 2)
    win_end = min(len(lines) - tail, win_start + mid_budget)
    win_start = max(head, win_end - mid_budget)
    result = list(lines[:head])
    if win_start > head:
        result.append(f"- …（已略过 {win_start - head} 步）")
    result.extend(lines[win_start:win_end])
    if win_end < len(lines) - tail:
        result.append(f"- …（已略过 {len(lines) - tail - win_end} 步）")
    result.extend(lines[-tail:])
    return result


def reply_downgrade_payload(active_worker):
    """Build structured stderr notice when bridge reply downgrades to update."""
    if isinstance(active_worker, str) and active_worker.startswith("background:"):
        return {
            "ok": True,
            "downgraded_to": "update",
            "reason": "active_background_tasks",
            "background_task": active_worker.removeprefix("background:"),
            "hint": "当前会话仍有后台任务在执行，已自动降级为进度更新保持卡片进行中；确需强制结单请使用 --final",
        }
    return {
        "ok": True,
        "downgraded_to": "update",
        "reason": "active_worker",
        "worker": active_worker,
        "hint": "绑定 worker 仍在执行，已自动降级为进度更新保持卡片进行中；确需强制结单请使用 --final",
    }
