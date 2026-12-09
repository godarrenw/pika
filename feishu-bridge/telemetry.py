"""Read local Orca progress and format display labels and sanitized plans."""

from collections import OrderedDict
from datetime import datetime, timezone
from html import escape
import json
from pathlib import PurePath
import re
import shlex
import subprocess
import sys
import threading
import time

import orca_runtime
from progress import QUIET_TEXT
import progress_reconcile
import session_background
import subworker_progress
import subworker_siblings
from tools import pika_observability
import upstream_errors


MODEL_LABELS = {
    "gemini-pro-orchestrator-neon": "Orchestrator (Neon)",
    "gemini-pro-orchestrator": "Orchestrator (Carbon)",
    "gemini-4-hydrogen": "Gemini 4 Hydrogen",
    "gemini-4-neon": "Gemini 4 Neon",
    "gemini-4-carbon": "Gemini 4 Carbon",
    "claude-opus-5-5": "Claude Opus 5.5",
    "claude-opus-5.5": "Claude Opus 5.5",
    "opus-5-5": "Claude Opus 5.5",
    "opus-5.5": "Claude Opus 5.5",
    "group/6.2-astra-flash-fallback": "GPT-6.2 Astra（可回退 Flash）",
    "group/6.2-sol-flash-fallback": "GPT-6.2 Sol（可回退 Flash）",
    "group/remote-6.2-astra": "Codex GPT-6.2 Astra",
    "group/remote-6.2-sol": "Codex GPT-6.2 Sol",
    "gpt-6.2-astra": "GPT-6.2 Astra",
    "gpt-6.2-sol": "GPT-6.2 Sol",
    "deepseek-flash": "DeepSeek Flash",
}
EFFORT_LABELS = {
    "none": "None",
    "minimal": "Minimal",
    "low": "Low",
    "medium": "Medium",
    "high": "High",
    "xhigh": "Extra High",
    "max": "Max",
    "ultra": "Ultra",
}
_TOOL_GROUPS = {
    "运行命令": (
        "execute",
        "execute_command",
        "exec",
        "exec_command",
        "run_command",
        "shell",
        "bash",
        "terminal",
        "send_command_input",
        "command_status",
        "write_stdin",
    ),
    "读取文件": ("read", "read_file", "view_file", "read_text_file"),
    "写入文件": ("write", "write_file", "write_to_file", "create_file"),
    "编辑文件": ("edit", "edit_file", "apply_patch", "replace_file_content", "multi_replace_file_content"),
    "读取图片": ("view_image", "open_image"),
    "检索网络资料": (
        "web",
        "web.run",
        "web_search",
        "search_web",
        "search_query",
        "web_fetch",
        "fetch_url",
        "read_url_content",
        "open_url",
        "browser_subagent",
    ),
    "检索资料": (
        "grep",
        "rg",
        "grep_search",
        "search_files",
        "find_by_name",
        "find_files",
        "glob",
        "list_dir",
        "list_files",
        "list_directory",
    ),
    "协调子代理": (
        "invoke_subagent",
        "spawn_agent",
        "send_input",
        "wait_agent",
        "resume_agent",
        "close_agent",
        "followup_task",
    ),
    "调用工具": ("call_mcp_tool", "list_mcp_resources", "read_mcp_resource", "tool_search"),
    "更新计划": ("update_steps", "update_plan", "task_boundary"),
    "确认选项": ("request_user_input",),
}
TOOL_LABELS = {name: label for label, names in _TOOL_GROUPS.items() for name in names}
TOOL_LABELS["apply_patch"] = "修改代码"
_COMMAND_LABELS = {
    "git": "运行 git 命令",
    "lark-cli": "调用 lark-cli",
    "orca": "调用 orca 命令",
    "pytest": "运行单元测试",
    "py.test": "运行单元测试",
    "unittest": "运行单元测试",
}
_FILE_EXTENSIONS = {
    "图片": {".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".bmp", ".tiff", ".heic"},
    "Python 文件": {".py", ".pyw", ".pyi"},
    "文档": {".md", ".rst", ".txt", ".pdf", ".doc", ".docx", ".rtf", ".odt"},
    "配置": {".json", ".toml", ".yaml", ".yml", ".ini", ".cfg", ".conf", ".env"},
    "脚本": {".sh", ".bash", ".zsh", ".ps1", ".js", ".ts", ".rb"},
}
_FILE_TYPES = {ext: kind for kind, extensions in _FILE_EXTENSIONS.items() for ext in extensions}
_FILE_LABELS = {
    "读取文件": {
        "图片": "读取图片",
        "Python 文件": "读取 Python 文件",
        "文档": "读取文档",
        "配置": "读取配置",
        "脚本": "读取脚本",
    },
    "写入文件": {
        "Python 文件": "写入脚本",
        "脚本": "写入脚本",
        "文档": "写入文档",
        "配置": "写入配置",
        "图片": "写入图片",
    },
    "编辑文件": {
        "Python 文件": "修改代码",
        "脚本": "编辑脚本",
        "文档": "编辑文档",
        "配置": "编辑配置",
        "图片": "编辑图片",
    },
}
_PYTHON = re.compile(r"python(?:[23](?:\.[0-9]+)*)?")
_RUNNING = {"running", "in_progress", "in-progress", "inProgress"}
_COMPLETE = {"completed", "complete", "success", "succeeded", "done", "finished"}
_FAILED = {"failed", "error", "cancelled", "canceled", "rejected", "declined"}
_DONE_WORKERS = {
    "done",
    "completed",
    "finished",
    "failed",
    "stopped",
    "lost",
    "exited",
    "abandoned",
    "cancelled",
    "canceled",
    "released",
    "timed_out",
    "timeout",
    "dead",
    "terminated",
}
_ACTIVE_WORKER_STATES = frozenset(
    {
        "working",
        "ready",
        "running",
        "dispatched",
        "in_progress",
        "in-progress",
        "inprogress",
        "pending",
        "starting",
        "queued",
        "active",
        "live",
    }
)
_DEAD_LIVENESS = frozenset({"dead", "lost", "stopped", "exited", "terminated", "offline"})
_CALL_TIMING = OrderedDict()
_CALL_TIMING_LOCK = threading.Lock()
_MAX_CALL_TIMING = 512
_ORCA = "/Applications/Orca.app/Contents/Resources/bin/orca"
_READ_ERRORS = (OSError, ValueError, RuntimeError, KeyError, TypeError, AttributeError, subprocess.SubprocessError)
_MAX_LOOKUP_SECONDS = 1.5
_OPTIONS_LOOKUP_SECONDS = subworker_progress.OPTIONS_LOOKUP_SECONDS
_MIN_HISTORY_SECONDS = subworker_progress.MIN_HISTORY_SECONDS
_SUBWORKER_LOOKUP_SECONDS = subworker_progress.SUBWORKER_LOOKUP_SECONDS
_MAX_TOTAL_LOOKUP_SECONDS = subworker_progress.MAX_TOTAL_LOOKUP_SECONDS
_MAX_CHILD_WORKERS = 4
_DISPATCH_ID = re.compile(r"(?:dispatch:)?([A-Za-z0-9_-]{1,128})")
_FOLLOW_UP_KEYS = ("latestDispatchId", "followUpDispatchId", "nextDispatchId")
_HIDDEN = "[已隐藏]"
_PATH_PREFIX = r"(?:(?<![A-Za-z0-9_.-])(?<![A-Za-z0-9_.-]/)|(?<![A-Za-z0-9_./-])--?[A-Za-z][A-Za-z0-9_-]{0,15})"
_PATH_ROOT = rf"(?:{_PATH_PREFIX}/(?:Users|Volumes|private|tmp|opt)(?=/|[\s`'\"”’)\]，。；、]|$)|{_PATH_PREFIX}~/)"
_PLAN_PATH = re.compile(
    rf"""(["'`])(?:file://)?{_PATH_ROOT}.*?\1|“(?:file://)?{_PATH_ROOT}[^”]*”"""
    rf"""|‘(?:file://)?{_PATH_ROOT}[^’]*’|(?:file://)?{_PATH_ROOT}(?:\\ |[^\s<>"'`”’)\]，。；、])*"""
)
_SECRET_NAME = (
    r"(?:[-a-z0-9_]*(?:token|cookie|password|passwd|passphrase|secret|credentials?)|authorization|"
    r"[-a-z0-9_]*[_-](?:key|pwd)|api[ ]key|apikey|key)"
)
_PLAN_SECRET = re.compile(
    rf"""(?ix)(?<![a-z0-9_-])(?:--{_SECRET_NAME}(?:\s*=\s*|\s+)|--?(?:passwd|passphrase|pwd)(?:\s*=\s*|\s+)"""
    rf"""|pwd["']?\s*[:=：]\s*|{_SECRET_NAME}["']?"""
    r"""(?:\s*[:=：]\s*|\s+(?=(?:Bearer|Basic|Digest)\s|["'`]|[A-Z0-9_/+=.-]{6,})))"""
    r"""(?:Bearer\s+|Basic\s+|Digest\s+)?(?:"[^"]*"|'[^']*'|`[^`]*`|[^\s;,，。；、)\]]+)"""
    r"""(?:,[ \t]*[\w-]+=(?:"[^"]*"|[^\s,，。；、]+))*"""
    r"""(?:[;][ \t]*[\w-]+=[^\s;,，。；、]+)*"""
)
_PLAN_OPAQUE = re.compile(
    r"(?i)(?<![a-z0-9])(?:https?://[^\s<>\"'`]+|[0-9a-f]{16,}|(?:sk|ghp|github_pat|xox[baprs])[-_][\w-]{8,}"
    r"|eyJ[\w-]+\.[\w-]+\.[\w-]+|(?:Bearer|Basic)\s+[\w/+=.-]+)"
)
_PLAN_MARKUP = re.compile(r"([\\`*_{}\[\]()#+!|~$])")
_PLAN_STATUS = {"done": "✅", "completed": "✅", "in_progress": "🔄", "pending": "⬜", "skipped": "⏭️", "failed": "⚠️"}
_MILESTONE_PLACEHOLDER = re.compile(r"(?i)\s*(?:NO_REPLY|就绪|待命(?:（等待飞书投递）|\(等待飞书投递\))?)[\s。.!！]*")
_UPSTREAM_NETWORK_ERROR = upstream_errors._UPSTREAM_NETWORK_ERROR
UPSTREAM_NETWORK_ERROR_TEXT = upstream_errors.UPSTREAM_NETWORK_ERROR_TEXT
_ANTIGRAVITY_NETWORK_BANNER = upstream_errors.ANTIGRAVITY_NETWORK_BANNER
_ANTIGRAVITY_LOCATION_BANNER = upstream_errors.ANTIGRAVITY_LOCATION_BANNER
_ECHO_REQUEST = upstream_errors._ECHO_REQUEST
_ECHO_LITERAL = upstream_errors._ECHO_LITERAL
_NETWORK_ERROR_CODES = upstream_errors._NETWORK_ERROR_CODES
_MILESTONE_UNSAFE = re.compile(
    rf"(?ix){_PATH_ROOT}|(?<![a-z0-9_-]){_SECRET_NAME}\s*[=:：]"
    rf"|(?<![a-z0-9_-]){_SECRET_NAME}[ \t]+[a-z0-9_/-]+"
    r"|(?<![a-z0-9_-])(?:--?pwd\b|pwd\s*[=:：])"
    r"|\b(?:authorization|cookie|bearer|password|passwd|passphrase|credentials?)\b"
)
_MILESTONE_PATH_FRAGMENT = re.compile(r"(?i)(?:[a-z0-9_.-]+/)+[a-z0-9_.-]+")
_TIME = re.compile(r"(?:[01][0-9]|2[0-3]):[0-5][0-9](?::[0-5][0-9])?")
_MODEL_TEXTS = {name for name in MODEL_LABELS.values()}
_CODEX_IDS = {"gpt-6.2-astra", "gpt-6.2-sol"}
_MODEL_TEXTS.update("Codex " + MODEL_LABELS[key] for key in _CODEX_IDS)
_MODEL_TEXTS.update(f"{name} ({effort})" for name in tuple(_MODEL_TEXTS) for effort in EFFORT_LABELS.values())
_ACTION_LABELS = (
    set(TOOL_LABELS.values())
    | set(_COMMAND_LABELS.values())
    | {"运行 python 脚本", "运行后台任务"}
    | {label for types in _FILE_LABELS.values() for label in types.values()}
)
_ACTION_TEXTS = {
    prefix + label for label in _ACTION_LABELS for prefix in ("正在", "▶ 正在", "最近动作：已", "✓ 已", "✗ 未完成")
}
_QUEUED_ACTION = re.compile(r"^排队第 [1-9]\d* 位 · 等待前序(?:任务|后台命令|后台任务|任务或后台命令)完成$")
_QUEUED_PART = re.compile(r"^(?:排队第 [1-9]\d* 位|等待前序(?:任务|后台命令|后台任务|任务或后台命令)完成)$")
_STEP_SEPARATOR = re.compile(r"\n| · ")
_QUIET_TEXTS = {QUIET_TEXT, "暂时没有新的工具动态。", "暂无进展", "等待中"}
EXEC_MODEL_PREFIX = "执行模型："
WINDOW_MODEL_PREFIX = "本窗口配置："
UNKNOWN_EXEC_MODEL = EXEC_MODEL_PREFIX + "未知"
_WORKER_STATE_LOCAL = threading.local()


_EFFORT_SUFFIX = re.compile(r" \((?:" + "|".join(EFFORT_LABELS.values()) + r")\)$")
_MODEL_NAMESPACES = frozenset(
    {
        "group",
        "openai",
        "anthropic",
        "google",
        "deepseek",
        "codex",
        "antigravity",
        "openrouter",
        "xai",
        "qwen",
        "meta",
        "mistral",
        "moonshot",
        "zhipu",
        "bytedance",
        "minimax",
    }
)
_MODEL_ID = re.compile(r"(?:(?P<ns>[a-z][a-z0-9_-]{0,23})/)?(?P<name>[a-z0-9][a-z0-9._-]{0,47})")
_VALID_MODEL_SEGMENT = re.compile(
    r"^(?:[a-z]{1,20}|\d{1,8}(?:\.\d{1,4})?|[a-z]{1,6}\d{1,4}(?:\.\d{1,4})?|\d{1,4}(?:\.\d{1,4})?[a-z]{1,4})$"
)
_MODEL_SECRET = re.compile(
    r"token|secret|password|passwd|credential|cookie|apikey|api[_-]?key|bearer|authorization|auth|private|session|jwt|oauth|cert|config",
    re.I,
)
_MODEL_FILE_SUFFIXES = frozenset(_FILE_TYPES) | {
    ".log",
    ".csv",
    ".tsv",
    ".sqlite",
    ".db",
    ".key",
    ".pem",
    ".crt",
    ".zip",
    ".tar",
    ".gz",
}


def _safe_fallback_model_id(model_id):
    if not isinstance(model_id, str):
        return ""
    cleaned = model_id.strip()
    if len(cleaned) > 64 or ".." in cleaned:
        return ""
    match = _MODEL_ID.fullmatch(cleaned)
    if not match:
        return ""
    namespace, name = match["ns"], match["name"]
    if namespace and namespace not in _MODEL_NAMESPACES:
        return ""
    if ("-" not in name and not re.search(r"\d", name)) or re.search(r"(?<!\d)\.|\.(?!\d)", name):
        return ""
    segments = re.split(r"[-_]", name)
    if not all(seg and _VALID_MODEL_SEGMENT.fullmatch(seg) for seg in segments):
        return ""
    if (
        re.search(r"[a-z]", name)
        and not _PLAN_OPAQUE.search(cleaned)
        and not _MODEL_SECRET.search(cleaned)
        and PurePath(cleaned).suffix.lower() not in _MODEL_FILE_SUFFIXES
    ):
        return cleaned
    return ""


def _valid_single_model_label(label, *, allow_fallback=False):
    if label in _MODEL_TEXTS:
        return True
    if allow_fallback:
        base = _EFFORT_SUFFIX.sub("", label).removeprefix("Codex ")
        return base in _MODEL_TEXTS or (bool(base) and base == _safe_fallback_model_id(base))
    return False


def _short_model_label(label):
    short = label.removeprefix(EXEC_MODEL_PREFIX).removeprefix(WINDOW_MODEL_PREFIX)
    return "" if short == "未知" else short


def _chain_model_label(parent_label, child_label):
    parent, child = map(_short_model_label, (parent_label, child_label))
    if not parent or not child:
        return EXEC_MODEL_PREFIX + (parent or child) if parent or child else UNKNOWN_EXEC_MODEL
    parent_short = _EFFORT_SUFFIX.sub("", parent)
    if parent_short == _EFFORT_SUFFIX.sub("", child):
        return EXEC_MODEL_PREFIX + child
    return f"{EXEC_MODEL_PREFIX}{parent_short} → {child}"


def _valid_model_text(text):
    if text == UNKNOWN_EXEC_MODEL:
        return True
    if text.startswith(WINDOW_MODEL_PREFIX):
        return _valid_single_model_label(text.removeprefix(WINDOW_MODEL_PREFIX), allow_fallback=True)
    parts = text.removeprefix(EXEC_MODEL_PREFIX).split(" → ")
    allow_fallback = text.startswith(EXEC_MODEL_PREFIX)
    return 1 <= len(parts) <= 3 and all(
        _valid_single_model_label(part, allow_fallback=allow_fallback) for part in parts
    )


_BASENAME_SECRET = re.compile(
    r"(?:^|[._-])(?:secret|password|passwd|credential|apikey|api[_-]?key|token|"
    r"private[_-]?key|cookie|jwt)(?:$|[._-])",
    re.I,
)
_SECRET_BASENAME_EXT = frozenset({".key", ".pem", ".crt", ".p12", ".pfx", ".secret", ".env"})
_SETUP_COMMANDS = frozenset({"cd", "export", "unset", "set", "source", ".", "true"})
_SAFE_DETAILED_CLI = frozenset(
    {
        "rg",
        "grep",
        "ls",
        "cat",
        "head",
        "tail",
        "sed",
        "awk",
        "launchctl",
        "npm",
        "pnpm",
        "bun",
        "uv",
        "pip",
        "pip3",
        "cargo",
        "go",
        "make",
        "docker",
        "swift",
        "find",
        "wc",
        "sort",
        "uniq",
        "stat",
        "file",
        "which",
        "pgrep",
        "pkill",
    }
)
_DETAILED_ACTION_PREFIXES = ("▶ 正在", "正在", "最近动作：已", "✓ 已", "✗ 未完成")


def _is_safe_detailed_text(text):
    if not isinstance(text, str) or not text or len(text) > 120:
        return False
    if re.search(r"[\x00-\x1f\x7f-\x9f]", text):
        return False
    if (_PATH_ROOT and re.search(_PATH_ROOT, text)) or _PLAN_PATH.search(text):
        return False
    if _PLAN_SECRET.search(text) or _PLAN_OPAQUE.search(text) or _MILESTONE_UNSAFE.search(text):
        return False
    return True


def _is_safe_detailed_action(text):
    return (
        isinstance(text, str)
        and len(text) <= 80
        and text.startswith(_DETAILED_ACTION_PREFIXES)
        and _is_safe_detailed_text(text)
    )


def _safe_basename(path_str):
    if not isinstance(path_str, str):
        return ""
    cleaned = path_str.strip().strip("\"'`“”‘’")
    if cleaned.startswith("file://"):
        cleaned = cleaned[len("file://") :]
    cleaned = cleaned.rstrip("/\\")
    if not cleaned:
        return ""
    name = PurePath(cleaned).name
    if not name or name in (".", ".."):
        return ""
    lower = name.lower()
    if lower == ".env" or lower.startswith(".env.") or PurePath(lower).suffix in _SECRET_BASENAME_EXT:
        return ""
    if _BASENAME_SECRET.search(name) or _PLAN_SECRET.search(name) or _PLAN_OPAQUE.search(name):
        return ""
    if re.search(r"[\x00-\x1f\x7f-\x9f\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]", name):
        return ""
    name = re.sub(r"[`*{}\[\]()<>|\\~#$]", "", name).strip()
    if not name or name in (".", ".."):
        return ""
    if len(name) > 40:
        name = name[:39].rstrip() + "…"
    return name


def mask_sensitive(text, *, detailed=False):
    """Allow only public status phrases. Raw commands, paths and secrets are opaque."""
    if not text:
        return ""
    clean = []
    for part in _STEP_SEPARATOR.split(str(text)):
        part = part.strip()
        if (
            _valid_model_text(part)
            or part in _ACTION_TEXTS
            or (detailed and _is_safe_detailed_action(part))
            or _QUEUED_ACTION.fullmatch(part)
            or _QUEUED_PART.fullmatch(part)
            or part in _QUIET_TEXTS
            or _TIME.fullmatch(part.removeprefix("最近更新 "))
        ):
            clean.append(part)
        elif part:
            clean.append(_HIDDEN)
    return " · ".join(clean)


def format_live_detail(model_text, steps, *, checked_str, quiet_text, detailed=False):
    """Render the check time, model and newest action or quiet message."""
    candidates = (steps,) if isinstance(steps, str) else steps or ()
    latest = next((step for step in reversed(candidates) if step and step.strip()), "")
    if _QUEUED_ACTION.fullmatch(latest.strip()):
        action = latest.strip()
    else:
        latest = next((part.strip() for part in reversed(_STEP_SEPARATOR.split(latest)) if part.strip()), "")
        if latest in _ACTION_TEXTS or (detailed and _is_safe_detailed_action(latest)) or _QUEUED_PART.fullmatch(latest):
            action = latest
        else:
            action = _HIDDEN if latest else ""
    model = model_text or ""
    if model and not _valid_model_text(model):
        model = _HIDDEN
    stamp = checked_str if _TIME.fullmatch(checked_str or "") else ""
    quiet = quiet_text if quiet_text in _QUIET_TEXTS else "暂时没有新的工具动态。"
    return " · ".join(filter(None, ("最近更新 " + stamp if stamp else "", model, action or quiet)))


def _cli(*args, deadline):
    budget = deadline - time.monotonic()
    if budget <= 0:
        return {}
    receipt = subprocess.run(
        [_ORCA, *args, "--environment", "local", "--json"], capture_output=True, text=True, timeout=budget, check=True
    )
    payload = json.loads(receipt.stdout)
    return payload.get("result", {}) if payload.get("ok") is True else {}


def _session_id(record):
    session = record.get("activeSessionId") or record.get("orcaSessionId") or record.get("sessionId")
    if not isinstance(session, str):
        return ""
    session = session.removeprefix("orca_session_id:")
    return session if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}", session) else ""


def _terminal_handle(record):
    terminal = record.get("terminal")
    if isinstance(terminal, dict):
        terminal = terminal.get("handle")
    return record.get("terminalHandle") or terminal


def _terminal_status_of(*records):
    states = []
    for record in records:
        if isinstance(record, dict):
            states.extend(record.get(key) for key in ("status", "state"))
        elif isinstance(record, str):
            states.append(record)
    terminal = [
        normalized
        for state in states
        if isinstance(state, str) and (normalized := state.strip().lower()) in _DONE_WORKERS | _COMPLETE | _FAILED
    ]
    return next(
        (state for state in terminal if state in {"completed", "succeeded"}),
        next((state for state in terminal if state != "released"), terminal[0] if terminal else ""),
    )


def _liveness_verdicts(*records):
    verdicts = []
    for record in records:
        if not isinstance(record, dict):
            continue
        liveness = record.get("liveness")
        if isinstance(liveness, dict):
            for key in ("verdict", "state", "status"):
                val = liveness.get(key)
                if isinstance(val, str) and val.strip():
                    verdicts.append(val.strip().lower())
        elif isinstance(liveness, str) and liveness.strip():
            verdicts.append(liveness.strip().lower())
    return verdicts


def _has_active_worker_state(*records):
    for record in records:
        if not isinstance(record, dict):
            continue
        for key in ("status", "state", "outcome", "activity"):
            val = record.get(key)
            if isinstance(val, str) and val.strip().lower() in _ACTIVE_WORKER_STATES:
                return True
    return any(verdict in _ACTIVE_WORKER_STATES for verdict in _liveness_verdicts(*records))


def _parse_timestamp_seconds(value):
    if isinstance(value, (int, float)):
        return float(value) / 1000.0 if value > 1e11 else float(value)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        try:
            num = float(text)
            return num / 1000.0 if num > 1e11 else num
        except ValueError:
            pass
        try:
            iso = text[:-1] + "+00:00" if text.endswith("Z") else text
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            return None
    return None


def _session_idle_seconds(history):
    if not isinstance(history, dict) or history.get("working") is not False:
        return None
    latest = history.get("latestTurn") or {}
    turn = latest.get("turn") or {}
    candidates = (
        turn.get("completedAt"),
        turn.get("endedAt"),
        turn.get("updatedAt"),
        latest.get("updatedAt"),
        latest.get("createdAt"),
        history.get("updatedAt"),
    )
    for raw in candidates:
        ts = _parse_timestamp_seconds(raw)
        if ts is not None:
            return max(0.0, time.time() - ts)
    return 0.0


def _launch_options(worker_info, projection):
    launch = (worker_info.get("startOptions") or {}).get("launch") or {}
    records = (launch.get("effective"), launch.get("requested"), projection.get("provider"))
    options = {}
    for record in records:
        if not isinstance(record, dict):
            continue
        for key in ("model", "effort"):
            value = record.get(key) or (record.get("reasoningEffort") if key == "effort" else "")
            if isinstance(value, str) and value:
                options.setdefault(key, value)
    return options


def _inspect_dispatch(dispatch_id, deadline):
    seen = set()
    while time.monotonic() < deadline:
        seen.add(dispatch_id)
        result = _cli("orchestration", "worker-show", "--dispatch", dispatch_id, "--full", deadline=deadline)
        if not result:
            break
        dispatch = result.get("dispatch") or result
        worker_info = result.get("worker") or dispatch.get("worker") or {}
        observation = result.get("observation") or {}
        projection = result.get("projection") or dispatch.get("projection") or {}
        stage = projection.get("stage") or {}
        resolved = result.get("result")
        resolved = resolved if isinstance(resolved, dict) else {}
        hints = (result, resolved, observation, worker_info, dispatch, projection)
        follow_ups = (
            _DISPATCH_ID.fullmatch(record[key])
            for key in _FOLLOW_UP_KEYS
            for record in hints
            if isinstance(record.get(key), str)
        )
        next_id = next((candidate[1] for candidate in follow_ups if candidate and candidate[1] not in seen), "")
        if next_id:
            dispatch_id = next_id
            continue

        terminal_state = _terminal_status_of(
            dispatch,
            worker_info,
            observation,
            projection,
            projection.get("outcome"),
            stage.get("dispatch"),
            stage.get("worker"),
        )
        if not terminal_state:
            terminal_state = next(
                (
                    verdict
                    for verdict in _liveness_verdicts(result, projection, observation, dispatch, worker_info)
                    if verdict in _DEAD_LIVENESS
                ),
                "",
            )
        effects = worker_info.get("effects")
        effect_records = [item for item in effects if isinstance(item, dict)] if isinstance(effects, list) else []
        records = (*hints, *effect_records)
        session = next(filter(None, (_session_id(record) for record in records)), "")
        incarnation = dispatch.get("processIncarnation")
        if not session and isinstance(incarnation, str) and incarnation.startswith("structured:"):
            session = _session_id({"sessionId": incarnation.removeprefix("structured:")})
        if not session and not terminal_state:
            terminal = next(filter(None, (_terminal_handle(record) for record in records)), None)
            try:
                agents = _cli("agent", "list", "--state", "working", deadline=deadline).get("agents", [])
                matches = {
                    _session_id(agent)
                    for agent in agents
                    if (
                        agent.get("dispatchId") == dispatch_id
                        or agent.get("mailbox") == f"dispatch:{dispatch_id}"
                        or (terminal and terminal == _terminal_handle(agent))
                    )
                }
                matches.discard("")
                session = matches.pop() if len(matches) == 1 else ""
            except _READ_ERRORS:
                pass
        is_active = not terminal_state and (
            _has_active_worker_state(result, dispatch, worker_info, observation, projection, stage) or bool(session)
        )
        return {
            "dispatch_id": dispatch_id,
            "session": session,
            "terminal_state": terminal_state,
            "is_active": is_active,
            "run_id": dispatch.get("runId") or projection.get("runId"),
            "task_id": dispatch.get("taskId") or dispatch.get("task_id") or projection.get("taskId"),
            "launch_options": _launch_options(worker_info, projection),
            "progress_note": dispatch.get("progressNote"),
        }
    return {}


def is_worker_active(worker, *, timeout=1.5):
    """Return None if a bound dispatch worker's activity could not be verified."""
    if not isinstance(worker, str) or not worker.startswith("dispatch:"):
        return False
    match = _DISPATCH_ID.fullmatch(worker)
    if not match:
        return None
    try:
        info = _inspect_dispatch(match[1], time.monotonic() + timeout)
    except _READ_ERRORS:
        return None
    if info.get("terminal_state"):
        return False
    return True if info.get("is_active") else None


def _worker_session(worker, deadline):
    _WORKER_STATE_LOCAL.terminal_state = ""
    _WORKER_STATE_LOCAL.dispatch_info = {}
    match = _DISPATCH_ID.fullmatch(worker) if worker.startswith("dispatch:") else None
    if not match:
        return ""
    info = _inspect_dispatch(match[1], deadline)
    _WORKER_STATE_LOCAL.dispatch_info = info
    _WORKER_STATE_LOCAL.terminal_state = info.get("terminal_state", "")
    return info.get("session", "")


def _read(method, session, deadline, **params):
    budget = deadline - time.monotonic()
    if budget <= 0:
        return {}
    return orca_runtime.call(method, {"sessionId": session, **params}, timeout=budget)


def _with_launch_options(current, launch):
    options = {key: value for key, value in current.items() if value}
    model = options.get("actualModel") or options.get("model")
    if launch.get("model"):
        options.setdefault("model", launch["model"])
    if (
        (not model or not launch.get("model") or model == launch["model"])
        and not options.get("reasoningEffort")
        and launch.get("effort")
    ):
        options.setdefault("effort", launch["effort"])
    return options


def _model_label(current, turn, *, worker):
    options = turn.get("sessionOptions") or turn.get("options") or {}
    actual = (
        turn.get("actualModel")
        or options.get("actualModel")
        or current.get("actualModel")
        or turn.get("model")
        or options.get("model")
    )
    model_id = actual or current.get("model", "")
    if not isinstance(model_id, str):
        return ""
    label = MODEL_LABELS.get(model_id) or _safe_fallback_model_id(model_id)
    if not label:
        return ""
    # A turn can use a fallback model; do not borrow an effort from a different model.
    effort = (
        turn.get("effort") or turn.get("reasoningEffort") or options.get("effort") or options.get("reasoningEffort")
    )
    if not effort and (not actual or actual in (current.get("model"), current.get("actualModel"))):
        effort = current.get("effort") or current.get("reasoningEffort")
    effort = EFFORT_LABELS.get(effort) if isinstance(effort, str) else None
    if model_id in _CODEX_IDS and (effort or worker or actual):
        label = "Codex " + label
    if effort:
        label = f"{label} ({effort})"
    if worker or (actual and label in _MODEL_TEXTS):
        return label
    return (EXEC_MODEL_PREFIX if actual else WINDOW_MODEL_PREFIX) + label


_FEISHU_TICKET_PREFIX = re.compile(r"飞书收件 ([^\s/]+)/")
_SUPPLEMENT_TICKET_RE = re.compile(r"飞书原任务收到补充[^\n]*?票据\s+([^\s。.]+)[\s。.]*")


def _visible_user_texts(body):
    if (
        not isinstance(body, dict)
        or body.get("kind") not in (None, "message")
        or body.get("role") not in (None, "user")
    ):
        return []
    return [
        str(block.get("text", "")).strip()
        for block in body.get("blocks", [])
        if _visible_text_block(block, legacy=True) and str(block.get("text", "")).strip()
    ]


def _extract_body_ticket(body, *, texts=None):
    texts = _visible_user_texts(body) if texts is None else texts
    if not texts:
        return ""
    for text in texts:
        if text.startswith("飞书收件 "):
            match = _FEISHU_TICKET_PREFIX.match(text)
            return match.group(1) if match else ""
    if len(texts) != 1:
        return ""
    if match := _SUPPLEMENT_TICKET_RE.fullmatch(texts[0]):
        return match.group(1)
    if texts[0].startswith("同一飞书对话的补充已写入原请求。"):
        _, _, tail = texts[0].partition("\n")
        try:
            payload = json.loads(tail.strip()) if tail.strip() else {}
        except ValueError:
            payload = {}
        original = payload.get("original_ticket") if isinstance(payload, dict) else ""
        return original if isinstance(original, str) else ""
    return ""


def _turn_user_body(items, turn):
    uid = turn.get("userItemId") if isinstance(turn, dict) else None
    return next(((item.get("body") or {}) for item in items if item.get("itemId") == uid), {}) if uid else {}


def _extract_turn_ticket(items, turn):
    return _extract_body_ticket(_turn_user_body(items, turn))


def _user_matches_ticket(body, ticket):
    if not ticket:
        return False
    texts = _visible_user_texts(body)
    if sum(text.startswith("飞书收件 ") for text in texts) > 1:
        return any(text.startswith(f"飞书收件 {ticket}/") for text in texts)
    return _extract_body_ticket(body, texts=texts) == ticket


def _in_ticket(items, turn, ticket):
    return _user_matches_ticket(_turn_user_body(items, turn), ticket)


def _ticket_turn_ids(items, latest, ticket):
    user_ids = {
        item["itemId"]
        for item in items
        if isinstance(item.get("itemId"), str) and _user_matches_ticket(item.get("body") or {}, ticket)
    }
    turn_ids = set()
    if not user_ids:
        return turn_ids
    if latest.get("itemId") and (latest.get("turn") or {}).get("userItemId") in user_ids:
        turn_ids.add(latest["itemId"])
    orca_suffixes = [uid.removeprefix("orca:") for uid in user_ids if uid.startswith("orca:") and len(uid) > 10]
    for item in items:
        body = item.get("body") or {}
        item_id = item.get("itemId")
        if body.get("kind") == "turn" and body.get("userItemId") in user_ids and isinstance(item_id, str) and item_id:
            turn_ids.add(item_id)
        scope_turn = (item.get("turnScope") or {}).get("turnItemId")
        if isinstance(scope_turn, str) and scope_turn:
            if item_id in user_ids or (orca_suffixes and any(suffix in scope_turn for suffix in orca_suffixes)):
                turn_ids.add(scope_turn)
    return turn_ids


def _command_label(command, *, detailed=False):
    if detailed:
        return _detailed_command_label(command)
    if isinstance(command, str):
        try:
            command = shlex.split(command)
        except ValueError:
            return "运行命令"
    if not isinstance(command, (list, tuple)) or not command:
        return "运行命令"
    if not isinstance(command[0], str):
        return "运行命令"
    program = PurePath(command[0]).name
    if _PYTHON.fullmatch(program):
        args = iter(command[1:])
        flag = next((arg for arg in args if arg not in ("-B", "-I", "-O", "-OO", "-u")), "")
        if flag == "-m" and next(args, "") in ("unittest", "pytest"):
            return "运行单元测试"
        return "运行 python 脚本"
    return _COMMAND_LABELS.get(program, "运行命令")


def _detailed_command_label(command):
    return session_background.detailed_command_label(command, telemetry_mod=sys.modules[__name__])


def _tool_name(body):
    name = body.get("name")
    # Only recognize explicit tool namespaces. MCP names may contain arbitrary text.
    return name.lower().removeprefix("functions.").removeprefix("functions__") if isinstance(name, str) else ""


_FILE_ACTION_VERBS = {
    "读取文件": "读取",
    "写入文件": "写入",
    "编辑文件": "编辑",
    "读取图片": "读取",
    "修改代码": "修改",
}
_PATCH_FILE = re.compile(r"^\*\*\*\s+(?:Update|Add|Delete)\s+File:\s*(.+?)\s*$", re.MULTILINE)


def _parse_tool_inputs(body):
    inputs = body.get("input")
    if isinstance(inputs, str):
        try:
            return json.loads(inputs)
        except ValueError:
            return {"command": inputs}
    return inputs if isinstance(inputs, dict) else None


def _action_label(body, *, detailed=False):
    inputs = _parse_tool_inputs(body) if detailed else None
    if detailed:
        summary = session_background.sanitize_tool_summary(body, inputs, telemetry_mod=sys.modules[__name__])
        if summary:
            return summary
    label = TOOL_LABELS.get(_tool_name(body), "调用工具")
    if (
        label != "运行命令"
        and label not in _FILE_LABELS
        and not (detailed and label in ("读取图片", "修改代码", "检索资料"))
    ):
        return label
    if not detailed:
        inputs = _parse_tool_inputs(body)
    if not isinstance(inputs, dict):
        return label
    if label == "运行命令":
        command = next(
            (inputs[key] for key in ("command", "cmd", "CommandLine", "command_line") if inputs.get(key)), None
        )
        return _command_label(command, detailed=detailed)
    path = next(
        (
            inputs[key]
            for key in (
                "path",
                "file_path",
                "filePath",
                "filename",
                "AbsolutePath",
                "TargetFile",
                "Path",
                "target_file",
            )
            if isinstance(inputs.get(key), str) and inputs[key]
        ),
        "",
    )
    if detailed and label == "修改代码" and not path:
        patch_text = inputs.get("patch") or inputs.get("input") or ""
        if isinstance(patch_text, str):
            match = _PATCH_FILE.search(patch_text)
            if match:
                path = match.group(1)
    if detailed:
        if label in _FILE_ACTION_VERBS:
            name = _safe_basename(path)
            if name:
                candidate = f"{_FILE_ACTION_VERBS[label]} {name}"
                if _is_safe_detailed_text(candidate):
                    return candidate
        elif label == "检索资料":
            search_path = path or next(
                (
                    inputs[key]
                    for key in ("SearchPath", "DirectoryPath")
                    if isinstance(inputs.get(key), str) and inputs[key]
                ),
                "",
            )
            name = _safe_basename(search_path)
            if name and "." in name and not name.startswith("."):
                candidate = f"检索 {name}"
                if _is_safe_detailed_text(candidate):
                    return candidate
            return label
    if label in _FILE_LABELS:
        file = PurePath(path)
        kind = _FILE_TYPES.get((file.suffix or file.name).lower())
        return _FILE_LABELS[label].get(kind, label)
    return label


def _latest_action_info(items, turn_id, *, detailed=False):
    if not turn_id:
        return "", "", False
    latest, seen = ("", "", False), set()
    for item in reversed(items):
        body = item.get("body") or {}
        if (item.get("turnScope") or {}).get("turnItemId") != turn_id or body.get("kind") != "tool-call":
            continue
        identity = body.get("toolCallId") or body.get("callId") or item.get("itemId")
        identity = identity if isinstance(identity, str) else ""
        if identity:
            if identity in seen:
                continue
            seen.add(identity)
        state = body.get("state")
        if state not in _RUNNING and (latest[0] or state not in (_COMPLETE | _FAILED)):
            continue
        label = _action_label(body, detailed=detailed)
        sep = " " if label[:1].isascii() and label[:1].isalnum() else ""
        if state in _RUNNING:
            tool_label = TOOL_LABELS.get(_tool_name(body))
            delegating = tool_label == "协调子代理"
            if not delegating and tool_label == "运行命令" and isinstance((ins := _parse_tool_inputs(body)), dict):
                cmd = ins.get("command") or ins.get("cmd") or ins.get("CommandLine") or ins.get("command_line")
                delegating = bool(cmd) and session_background.is_delegation_command(cmd, _ORCA_PROGRAMS)
            return "▶ 正在" + sep + label, identity, delegating
        prefix = "最近动作：已" if state in _COMPLETE else "✗ 未完成"
        latest = prefix + sep + label, identity, False
    return latest


def _latest_action(items, turn_id, *, detailed=False):
    return _latest_action_info(items, turn_id, detailed=detailed)[:2]


def _item_timestamp(item, body, keys):
    for container in (body, item):
        if not isinstance(container, dict):
            continue
        for key in keys:
            ts = _parse_timestamp_seconds(container.get(key))
            if ts is not None:
                return ts
    return None


def _extract_duration_seconds(item, body, identity, state, *, recorded_start=None, now=None):
    for container in (body, item):
        if not isinstance(container, dict):
            continue
        for key in ("durationMs", "duration_ms", "elapsedMs", "elapsed_ms"):
            val = container.get(key)
            if isinstance(val, (int, float)) and not isinstance(val, bool) and val >= 0:
                return float(val) / 1000.0
        for key in ("duration", "durationSeconds", "duration_seconds"):
            val = container.get(key)
            if isinstance(val, (int, float)) and not isinstance(val, bool) and val >= 0:
                return float(val)
    start_ts = _item_timestamp(item, body, ("startedAt", "createdAt"))
    observed_ts = _item_timestamp(item, body, ("observedAt",))
    end_ts = _item_timestamp(item, body, ("completedAt", "endedAt", "updatedAt"))
    if start_ts is not None and end_ts is not None:
        return max(0.0, end_ts - start_ts)
    current_time = time.time() if now is None else now
    if state in _RUNNING:
        start = recorded_start if recorded_start is not None else (start_ts if start_ts is not None else observed_ts)
        if identity:
            with _CALL_TIMING_LOCK:
                entry = _CALL_TIMING.get(identity)
                if entry is None:
                    if start is None:
                        start = current_time
                    _CALL_TIMING[identity] = {"start": start, "end": None}
                    if len(_CALL_TIMING) > _MAX_CALL_TIMING:
                        _CALL_TIMING.popitem(last=False)
                else:
                    _CALL_TIMING.move_to_end(identity)
                    start = entry["start"]
        return max(0.0, current_time - start) if start is not None else None
    if state in _COMPLETE | _FAILED:
        cached = None
        if identity:
            with _CALL_TIMING_LOCK:
                cached = _CALL_TIMING.get(identity)
                if cached is not None:
                    _CALL_TIMING.move_to_end(identity)
        start = (
            recorded_start
            if recorded_start is not None
            else (start_ts if start_ts is not None else (cached["start"] if cached else None))
        )
        if start is None:
            return None
        resolved_end = (
            end_ts
            if end_ts is not None
            else (
                cached["end"]
                if cached and cached.get("end") is not None
                else (observed_ts if observed_ts is not None else current_time)
            )
        )
        duration = max(0.0, resolved_end - start)
        if identity and cached is not None and cached.get("end") is None:
            with _CALL_TIMING_LOCK:
                if identity in _CALL_TIMING:
                    _CALL_TIMING[identity]["end"] = resolved_end
        return duration
    return None


def _format_duration(seconds, *, running=False):
    if seconds is None or seconds < 0:
        return ""
    if running:
        if seconds < 5:
            return ""
        if seconds < 15:
            bucket = int(seconds // 5) * 5
        else:
            bucket = int(seconds // 15) * 15
        if bucket < 60:
            return f"{bucket}s"
        return f"{bucket // 60}m{bucket % 60:02d}s"
    if seconds < 1.0:
        return f"{seconds:.1f}s" if seconds >= 0.1 else "<1s"
    if seconds < 60.0:
        return f"{int(round(seconds))}s"
    whole = int(seconds)
    return f"{whole // 60}m{whole % 60:02d}s"


def _recent_actions(items, turn_id, *, limit=5, detailed=False):
    if not turn_id or limit <= 0:
        return []
    ordered = OrderedDict()
    anonymous_index = 0
    for item in items:
        body = item.get("body") or {}
        if (item.get("turnScope") or {}).get("turnItemId") != turn_id or body.get("kind") != "tool-call":
            continue
        if _tool_name(body) in ("update_steps", "update_plan", "task_boundary"):
            continue
        state = body.get("state")
        if state in _RUNNING:
            norm_state = "running"
        elif state in _COMPLETE:
            norm_state = "completed"
        elif state in _FAILED:
            norm_state = "failed"
        else:
            continue
        identity = body.get("toolCallId") or body.get("callId") or item.get("itemId")
        identity = identity if isinstance(identity, str) else ""
        key = identity or f"__anon_{anonymous_index}"
        if not identity:
            anonymous_index += 1
        prev = ordered.get(key)
        recorded_start = (
            prev.get("start_ts") if prev else _item_timestamp(item, body, ("startedAt", "createdAt", "observedAt"))
        )
        if norm_state == "running" and recorded_start is None:
            recorded_start = _item_timestamp(item, body, ("observedAt",))
        seconds = _extract_duration_seconds(
            item, body, identity, state, recorded_start=prev.get("start_ts") if prev else None
        )
        label = _action_label(body, detailed=detailed)
        duration = _format_duration(seconds, running=(norm_state == "running"))
        ordered[key] = {
            "label": label,
            "state": norm_state,
            "duration": duration,
            "start_ts": recorded_start,
        }
    entries = list(ordered.values())[-limit:]
    return [{"label": e["label"], "state": e["state"], "duration": e["duration"]} for e in entries]


def _format_actions_text(actions):
    return session_background.format_actions_text(actions)


def _redact_display(text):
    text = re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]", "", text)
    text = re.sub(r"[\x00-\x1f\x7f-\x9f]", " ", text)
    marker = "\x00"
    text = _PLAN_PATH.sub(marker, text)
    text = _PLAN_SECRET.sub(marker, text)
    text = _PLAN_OPAQUE.sub(marker, text)
    return " ".join(text.replace(marker, _HIDDEN).split())


def _redact_display_detailed(text):
    text = re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]", "", text)
    text = re.sub(r"[\x00-\x1f\x7f-\x9f]", " ", text)
    marker = "\x00"
    text = _PLAN_SECRET.sub(marker, text)
    text = _PLAN_OPAQUE.sub(marker, text)

    def replace_path(match):
        name = _safe_basename(match[0])
        return name if name and name.lower() not in ("users", "volumes", "private", "tmp", "opt") else marker

    text = _PLAN_PATH.sub(replace_path, text)
    return " ".join(text.replace(marker, _HIDDEN).split())


def _format_display(text, limit):
    if len(text) > limit:
        text = text[: limit - 1].rstrip() + "…"
    return _PLAN_MARKUP.sub(r"\\\1", escape(text, quote=False)).replace(r"\[已隐藏\]", _HIDDEN)


def _select_plan_lines(lines, max_lines=12):
    return session_background.select_plan_lines(lines, max_lines=max_lines)


def _latest_plan(items, turn_id, *, detailed=False):
    if not turn_id:
        return None
    for item in reversed(items):
        if (item.get("turnScope") or {}).get("turnItemId") != turn_id:
            continue
        body = item.get("body") or {}
        kind = body.get("kind")
        name = _tool_name(body) if kind == "tool-call" else ""
        if kind == "plan" or (kind == "tool-call" and name in ("update_steps", "update_plan")):
            inputs = body.get("input")
            if isinstance(inputs, str):
                try:
                    inputs = json.loads(inputs)
                except ValueError:
                    inputs = None
            steps = inputs.get("steps" if name == "update_steps" else "plan") if isinstance(inputs, dict) else None
            if not isinstance(steps, list):
                steps = body.get("steps", body.get("plan"))
        else:
            continue
        if not isinstance(steps, list):
            continue
        lines = []
        redact = _redact_display_detailed if detailed else _redact_display
        for step in steps:
            if not isinstance(step, dict):
                continue
            title = step.get("title") or step.get("step")
            title = _format_display(redact(title), 60) if isinstance(title, str) else ""
            if title:
                status = step.get("status")
                icon = _PLAN_STATUS.get(status, "⬜") if isinstance(status, str) else "⬜"
                lines.append(f"- {icon} {title}")
        selected = _select_plan_lines(lines, max_lines=12)
        return "**当前计划**\n" + "\n".join(selected) if selected else ""
    return None


_visible_text_block = upstream_errors.visible_text_block
_visible_message_text = upstream_errors.visible_message_text
_network_error_text = upstream_errors.network_error_text
_structured_network_error = upstream_errors.structured_network_error
_network_request_text = upstream_errors.network_request_text
literal_upstream_error = upstream_errors.literal_upstream_error
_requested_network_message = upstream_errors.requested_network_message
_upstream_failure_turn = upstream_errors.upstream_failure_turn


def _turn_output_tokens(turn, latest):
    for container in (
        ((turn.get("contextUsage") or {}).get("used") or {}).get("usage"),
        ((latest.get("contextUsage") or {}).get("used") or {}).get("usage"),
        turn.get("usage"),
        latest.get("usage"),
    ):
        if isinstance(container, dict) and "outputTokens" in container:
            value = container.get("outputTokens")
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return int(value)
    return None


def _is_compact_turn(history):
    latest = history.get("latestTurn") or {}
    turn = latest.get("turn") or {}
    turn_id = latest.get("itemId")
    user_id = turn.get("userItemId")
    for item in history.get("items", []):
        if not isinstance(item, dict):
            continue
        body = item.get("body") or {}
        if user_id and item.get("itemId") == user_id:
            text = _visible_message_text(body).strip().lower()
            if text == "/compact" or text.startswith("/compact "):
                return True
        if turn_id and (item.get("turnScope") or {}).get("turnItemId") == turn_id:
            if body.get("kind") in ("compact", "compaction"):
                return True
    return False


def _silent_stall_turn(history, *, terminal=False):
    if history.get("working") is not False and not (terminal and history.get("working") is not True):
        return ""
    latest = history.get("latestTurn") or {}
    turn_id = latest.get("itemId")
    if not turn_id:
        return ""
    turn = latest.get("turn") or {}
    outcome = turn.get("outcome") or latest.get("outcome")
    verdict = outcome.get("status", outcome.get("kind")) if isinstance(outcome, dict) else outcome
    if upstream_errors.is_cancelled_or_running(turn, verdict):
        return ""
    if _turn_output_tokens(turn, latest) != 0:
        return ""
    if _is_compact_turn(history):
        return ""
    if turn.get("error") or latest.get("error"):
        return ""
    items = history.get("items", [])
    user_id = turn.get("userItemId")
    turn_items = upstream_errors.turn_bodies(items, turn_id, user_id)
    if (
        not turn_items
        and history.get("hasOlder") is True
        and user_id
        and not any(item.get("itemId") == user_id for item in items)
    ):
        return ""
    for body in turn_items:
        fact = body.get("failure") or body.get("error")
        if isinstance(fact, dict) and fact.get("kind") == "providerRetrying":
            continue
        if fact or body.get("kind") in ("error", "turn-error"):
            return ""
        if body.get("kind") == "status" and body.get("tone") == "error":
            return ""
        if body.get("kind") == "message" and body.get("role") == "assistant" and _visible_message_text(body):
            return ""
    return turn_id


def _network_interrupted(history, *, terminal=False):
    return bool(_upstream_failure_turn(history, terminal=terminal))


def history_turn_identity(history):
    latest = history.get("latestTurn") or {}
    turn = latest.get("turn") or {}
    return [latest.get("itemId"), turn.get("turnId") or latest.get("turnId")]


def _record_network_status(result, history, session, *, terminal=False):
    if result.get("worker_activity_unknown") or result.get("worker_active"):
        return
    failed_turn = _upstream_failure_turn(history, terminal=terminal)
    if failed_turn:
        result.update(
            upstream_network_error=True,
            upstream_failure_key=f"{session}/{failed_turn}",
            network_interrupted=True,
            recovery_reason="network_error",
        )
        return
    stalled_turn = _silent_stall_turn(history, terminal=terminal)
    if stalled_turn:
        result.update(
            silent_stall=True, upstream_failure_key=f"{session}/{stalled_turn}", recovery_reason="silent_stall"
        )


def _latest_milestone(items, turn_id, *, detailed=False):
    if not turn_id:
        return ""
    redact = _redact_display_detailed if detailed else _redact_display
    for item in reversed(items):
        if (item.get("turnScope") or {}).get("turnItemId") != turn_id:
            continue
        body = item.get("body") or {}
        if (
            body.get("kind") != "message"
            or body.get("role") != "assistant"
            or body.get("visibility") not in (None, "public", "visible")
            or body.get("hidden") is True
        ):
            continue
        blocks = (block.get("text") for block in body.get("blocks", []) if _visible_text_block(block))
        line = next((text.strip().splitlines()[0] for text in blocks if isinstance(text, str) and text.strip()), "")
        if not line or line.startswith(("```", "~~~")) or _MILESTONE_PLACEHOLDER.fullmatch(line):
            continue
        public = redact(line)
        if _MILESTONE_UNSAFE.search(public) or (
            not detailed and _HIDDEN in public and _MILESTONE_PATH_FRAGMENT.search(public)
        ):
            return ""
        if public and public != _HIDDEN:
            return _format_display(public, 120)
    return ""


def _current_options(session, deadline):
    try:
        capped = subworker_progress.options_deadline(
            deadline, now=time.monotonic(), max_seconds=_OPTIONS_LOOKUP_SECONDS
        )
        return _read("agentSession.options", session, capped).get("current") or {}
    except _READ_ERRORS:
        return {}


_SPAWN_FLAGS = ("task-title", "display-name", "name", "spec", "model", "effort", "agent", "retry-of")
_SPAWN_RECEIPT_ID = re.compile(
    r'(?i)\bdispatchId\s*["\']?\s*[:=]\s*["\']?(ctx_[A-Za-z0-9_-]+)'
    r"|\bdispatch:\s*(ctx_[A-Za-z0-9_-]+)|\b(ctx_[A-Za-z0-9_-]{6,})\b"
)
_TEXT_NONZERO_EXIT = re.compile(r"(?im)(?:^Command exited with code\s+[1-9]\d*\b|\bexit[ _]?code\s*[:=]\s*[1-9]\d*\b)")
_NON_SPAWN_RECEIPT_KEYS = frozenset(
    {
        "liveness",
        "observation",
        "projection",
        "terminalResource",
        "activity",
        "handedOnTo",
        "autoReleaseAt",
    }
)
_ABSOLUTE_TITLE_PATH = re.compile(
    r"(?<![A-Za-z0-9\u4e00-\u9fff])/[^\s，。；、！？：\]\)'\"”’]+"
    r"|(?<![A-Za-z0-9_./-])(?:--?[A-Za-z][A-Za-z0-9_-]{0,15})?/"
    r"(?:(?:Users|Volumes|private|tmp|opt|etc|var|usr|home|bin|sbin|root|mnt|proc|sys|dev|Library|System|Applications)(?:/[^\s]*|\b)"
    r"|[A-Za-z0-9._-]+/[A-Za-z0-9._-]+|[A-Za-z0-9_-]+\.[a-z]{2,}\d*"
    r"|(?:[^\s/，。；、！？：\]\)'\"”’]+/)+[^\s/，。；、！？：\]\)'\"”’]+)"
)
_TITLE_URI = re.compile(r"(?i)\b[a-z][a-z0-9+.-]{1,15}://[^\s<>\"'`]+")


def _command_parts(value):
    return session_background.command_parts(value)


def _ordered_commands(value):
    return session_background.ordered_commands(value)


_ORCA_PROGRAMS = frozenset({"orca", "${ORCA_CLI_COMMAND:-orca}", "$ORCA_CLI_COMMAND"})
_SPAWN_SUBCOMMANDS = (["orchestration", "worker-start"], ["orchestration", "dispatch"])


def _spawn_arguments(value):
    for parts in _ordered_commands(value):
        if PurePath(parts[0]).name not in _ORCA_PROGRAMS:
            continue
        if list(parts[1:3]) not in _SPAWN_SUBCOMMANDS:
            continue
        flags = {}
        for index, token in enumerate(parts[3:], 3):
            flag, sep, flag_val = token.removeprefix("--").partition("=")
            if token.startswith("--") and flag in _SPAWN_FLAGS:
                if not sep and index + 1 < len(parts) and not parts[index + 1].startswith("--"):
                    flag_val = parts[index + 1]
                if flag_val:
                    flags[flag] = flag_val
        yield flags


def _pre_spawn_info(value):
    refs = set()
    has_pre_spawn = False
    for parts in _ordered_commands(value):
        program = PurePath(parts[0]).name
        is_spawn = program in _ORCA_PROGRAMS and list(parts[1:3]) in _SPAWN_SUBCOMMANDS
        if is_spawn:
            break
        has_pre_spawn = True
        if program not in _ORCA_PROGRAMS or len(parts) < 3 or parts[1] != "orchestration":
            continue
        for index, token in enumerate(parts[3:], 3):
            flag, sep, flag_val = token.removeprefix("--").partition("=")
            if not token.startswith("--") or flag not in ("dispatch", "to"):
                continue
            if not sep and index + 1 < len(parts) and not parts[index + 1].startswith("--"):
                flag_val = parts[index + 1]
            if not isinstance(flag_val, str) or not flag_val:
                continue
            if flag == "to" and not flag_val.startswith("dispatch:"):
                continue
            match = _DISPATCH_ID.fullmatch(flag_val)
            if match:
                refs.add(match[1])
    return refs, has_pre_spawn


def _spawn_receipt(value):
    if isinstance(value, str):
        if _TEXT_NONZERO_EXIT.search(value):
            return {"failed": True}
        decoder = json.JSONDecoder()
        cursor = 0
        canonical_receipts = []
        other_receipts = []
        text_chunks = []
        saw_failed = False
        for start in re.finditer(r"\{", value):
            if start.start() < cursor:
                continue
            try:
                payload, end = decoder.raw_decode(value, start.start())
            except ValueError:
                continue
            text_chunks.append(value[cursor : start.start()])
            cursor = end
            is_canonical = (
                isinstance(payload, dict) and payload.get("ok") is True and isinstance(payload.get("result"), dict)
            )
            receipt = _spawn_receipt(payload)
            if receipt.get("failed"):
                saw_failed = True
            elif receipt.get("dispatchId") or receipt.get("dispatch_ids"):
                (canonical_receipts if is_canonical else other_receipts).append(receipt)
        text_chunks.append(value[cursor:])
        selected = canonical_receipts
        if not selected:
            plain = "\n".join(text_chunks)
            plain_matches = [match.groups() for match in _SPAWN_RECEIPT_ID.finditer(plain)]
            plain_ids = [first or second for first, second, _ in plain_matches if first or second] or [
                bare for _, _, bare in plain_matches if bare
            ]
            if other_receipts and not plain_ids:
                selected = other_receipts
            elif other_receipts and plain_ids:
                all_ids = []
                for receipt in other_receipts:
                    if receipt.get("dispatch_ids"):
                        all_ids.extend(receipt["dispatch_ids"])
                    elif receipt.get("dispatchId"):
                        all_ids.append(receipt["dispatchId"])
                all_ids.extend(plain_ids)
                return {"dispatch_ids": all_ids}
        if len(selected) == 1:
            return selected[0]
        if len(selected) > 1:
            dispatch_ids = []
            for receipt in selected:
                if receipt.get("dispatch_ids"):
                    dispatch_ids.extend(receipt["dispatch_ids"])
                elif receipt.get("dispatchId"):
                    dispatch_ids.append(receipt["dispatchId"])
            return {"dispatch_ids": dispatch_ids}
        if saw_failed:
            return {"failed": True}
        matches = [match.groups() for match in _SPAWN_RECEIPT_ID.finditer(value)]
        explicit = [first or second for first, second, _ in matches if first or second]
        return {"dispatch_ids": explicit or [bare for _, _, bare in matches if bare]}
    if isinstance(value, list):
        for item in value:
            receipt = _spawn_receipt(item)
            if receipt.get("dispatchId") or receipt.get("dispatch_ids") or receipt.get("failed"):
                return receipt
        return {}
    if not isinstance(value, dict):
        return {}
    if value.get("ok") is False:
        return {"failed": True}
    result = value.get("result")
    if isinstance(result, dict):
        if result.get("ok") is False:
            return {"failed": True}
        value = {**value, **result}
    if any(key in value for key in _NON_SPAWN_RECEIPT_KEYS):
        return {}
    if value.get("exitCode") not in (None, 0, "0"):
        return {"failed": True}
    if value.get("dispatchId"):
        return {key: value[key] for key in ("dispatchId", "taskId", "model", "effort", "agent") if key in value}
    for key in ("head", "stdout", "text", "output", "content", "result"):
        if value.get(key):
            receipt = _spawn_receipt(value[key])
            if receipt.get("dispatchId") or receipt.get("dispatch_ids") or receipt.get("failed"):
                return receipt
    return {}


def _extract_spawned_workers(items, *, turn_ids=None, exclude_dispatch=""):
    found = {}
    for item in items:
        body = item.get("body") or {}
        if (
            body.get("kind") != "tool-call"
            or TOOL_LABELS.get(_tool_name(body)) != "运行命令"
            or body.get("state") in _FAILED
            or body.get("exitCode") not in (None, 0, "0")
            or (turn_ids and (item.get("turnScope") or {}).get("turnItemId") not in turn_ids)
        ):
            continue
        command_input = body.get("input") or body
        commands = list(_spawn_arguments(command_input))
        if not commands:
            continue
        referenced, has_pre_spawn = _pre_spawn_info(command_input)
        receipts = [_spawn_receipt(body.get(key)) for key in ("output", "result")]
        if any(receipt.get("failed") for receipt in receipts):
            continue
        for receipt in receipts:
            ids = receipt.get("dispatch_ids") or [receipt.get("dispatchId")]
            candidates = list(
                dict.fromkeys(
                    match[1]
                    for value in ids
                    if isinstance(value, str)
                    for match in [_DISPATCH_ID.fullmatch(value)]
                    if match and match[1] != exclude_dispatch and match[1] not in referenced
                )
            )
            retries = {flags.get("retry-of", "").removeprefix("dispatch:") for flags in commands} - {""}
            filtered = [candidate for candidate in candidates if candidate not in retries]
            if has_pre_spawn and len(filtered) > len(commands):
                filtered = filtered[-len(commands) :]
            candidates = dict.fromkeys(filtered)
            for flags in commands:
                retry = flags.get("retry-of", "").removeprefix("dispatch:")
                dispatch_id = next((candidate for candidate in candidates if candidate != retry), "")
                if not dispatch_id:
                    continue
                candidates.pop(dispatch_id)
                title = (
                    flags.get("task-title")
                    or flags.get("display-name")
                    or flags.get("name")
                    or flags.get("spec", " ").splitlines()[0]
                )
                record = found.setdefault(dispatch_id, {"dispatch_id": dispatch_id})
                fields = {"title": title, "task_id": receipt.get("taskId"), "retry_of": retry}
                fields.update({key: receipt.get(key) or flags.get(key) for key in ("model", "effort", "agent")})
                for key, value in fields.items():
                    if isinstance(value, str) and value and not record.get(key):
                        record[key] = value
    return list(found.values())[-_MAX_CHILD_WORKERS:]


def _discover_child_tasks(run_id, parent_task_id, deadline):
    if not run_id or not parent_task_id:
        return []
    if time.monotonic() >= deadline - 0.35:
        return None
    try:
        # Full records include the parent linkage omitted by the concise CLI output.
        result = _cli("orchestration", "task-list", "--run", run_id, "--full", deadline=deadline)
    except _READ_ERRORS:
        return None
    tasks = result.get("tasks") if isinstance(result, dict) else result
    if not isinstance(tasks, list):
        return None
    children = []
    for task in tasks:
        if not isinstance(task, dict) or (task.get("parentId") or task.get("parent_id")) != parent_task_id:
            continue
        title = task.get("title") or task.get("task_title") or task.get("display_name")
        if not title and isinstance(task.get("spec"), str):
            title = next(iter(task["spec"].splitlines()), "")
        status = _terminal_status_of(task)
        dispatch = task.get("dispatchId") or task.get("dispatch_id")
        match = _DISPATCH_ID.fullmatch(dispatch) if isinstance(dispatch, str) else None
        if status:
            children.append({"title": title, "status": "done" if status in _COMPLETE else "failed"})
        elif match:
            children.append(
                {"title": title, "dispatch_id": match[1], "model": task.get("model"), "effort": task.get("effort")}
            )
    return children[-_MAX_CHILD_WORKERS:]


_history_log = pika_observability.Observability("orca-telemetry")


def _read_history(session, deadline, limit, *, ticket=None):
    started = time.monotonic()
    try:
        if started >= deadline:
            raise TimeoutError("Orca history deadline expired")
        page = _read("agentSession.history", session, deadline, direction="tail", limit=limit).get("page")
        if not isinstance(page, dict):
            raise ValueError("Orca history page missing")
        return page
    except _READ_ERRORS as exc:
        _history_log.emit(
            "orca.history",
            level="WARNING",
            outcome="unavailable",
            ticket=ticket,
            inputs={"error_type": type(exc).__name__},
            duration_ms=(time.monotonic() - started) * 1000,
        )
        return {}


def _has_active_queued_messages(history):
    queue = history.get("queuedMessages") if isinstance(history, dict) else None
    return isinstance(queue, list) and any(
        isinstance(i, dict) and str(i.get("state") or "").strip().lower() not in session_background._SKIP_QUEUE_STATES
        for i in queue
    )


def _history_has_work(history, *, ignore_skipped_queue=False):
    if not isinstance(history, dict):
        return False
    turn = (history.get("latestTurn") or {}).get("turn") or {}
    queued = _has_active_queued_messages(history) if ignore_skipped_queue else bool(history.get("queuedMessages"))
    return bool(
        history.get("working") is True
        or queued
        or history.get("actionablePromptIds")
        or turn.get("state") == "running"
        or session_background.has_active_background_tasks(history)
    )


def _session_has_pending_work(history):
    return (
        isinstance(history, dict)
        and isinstance(history.get("working"), bool)
        and _history_has_work(history, ignore_skipped_queue=True)
    )


def _ticket_seen_in_older_pages(session, history, ticket, deadline, *, max_pages=2):
    if not session or not isinstance(history, dict) or history.get("hasOlder") is not True:
        return False
    page, seen = history, set()
    for _ in range(max_pages):
        cursor = (page.get("window") or {}).get("oldest")
        if not isinstance(cursor, str) or not cursor or cursor in seen or time.monotonic() >= deadline:
            return False
        seen.add(cursor)
        try:
            reply = _read("agentSession.history", session, deadline, direction="before", cursor=cursor, limit=100)
        except _READ_ERRORS:
            return False
        page = reply.get("page") if isinstance(reply, dict) else None
        if not isinstance(page, dict):
            return False
        if any(_user_matches_ticket(item.get("body") or {}, ticket) for item in page.get("items", ())):
            return True
        if page.get("hasOlder") is not True:
            return False
    return False


def _can_fallback_to_active_latest_turn(session, history, items, latest, ticket, deadline):
    turn_id = latest.get("itemId") if isinstance(latest, dict) else None
    if not isinstance(history, dict) or history.get("working") is not True or not isinstance(turn_id, str):
        return False
    if not turn_id or _is_compact_turn(history):
        return False
    first_idx = next((i for i, item in enumerate(items) if _user_matches_ticket(item.get("body") or {}, ticket)), None)
    if first_idx is None:
        return _ticket_seen_in_older_pages(session, history, ticket, deadline)
    latest_uid = (latest.get("turn") or {}).get("userItemId")
    latest_uidx = next((i for i, item in enumerate(items) if latest_uid and item.get("itemId") == latest_uid), None)
    turn_last_idx = max(
        (
            i
            for i, x in enumerate(items)
            if x.get("itemId") == turn_id or (x.get("turnScope") or {}).get("turnItemId") == turn_id
        ),
        default=None,
    )
    if latest_uidx is not None:
        return latest_uidx >= first_idx or (turn_last_idx is not None and turn_last_idx > first_idx)
    return turn_last_idx is None or turn_last_idx >= first_idx


def _resolve_turn_display(items, turn_id, alt_turn, cfg, *, want_actions=True):
    max_steps, include_plan, detailed = cfg
    alt = alt_turn if alt_turn and alt_turn != turn_id else ""
    action, call_id, actions = "", "", []
    if want_actions and max_steps > 0:
        action, call_id = _latest_action(items, turn_id, detailed=detailed)
        actions = _recent_actions(items, turn_id, limit=5, detailed=detailed)
        if not actions and not action and alt:
            actions = _recent_actions(items, alt, limit=5, detailed=detailed)
            action, call_id = _latest_action(items, alt, detailed=detailed)
    raw_plan, milestone = None, ""
    if include_plan:
        raw_plan = _latest_plan(items, turn_id, detailed=detailed)
        if raw_plan is None and alt:
            raw_plan = _latest_plan(items, alt, detailed=detailed)
        milestone = _latest_milestone(items, turn_id, detailed=detailed) or (
            _latest_milestone(items, alt, detailed=detailed) if alt else ""
        )
    return action, call_id, actions, raw_plan, milestone


def _apply_bg_and_subworkers(result, bg_tasks, subworkers, cfg):
    max_steps, include_plan, detailed = cfg
    if bg_tasks:
        result["background_tasks"], result["worker_active"] = bg_tasks, True
        result["session_idle_seconds"] = None
        if max_steps > 0 and not result["action"]:
            result["action"] = "▶ 正在运行后台任务"
        if include_plan:
            result["plan"] = session_background.format_background_tasks_plan(bg_tasks, extra_plan=result["plan"])
    if include_plan and subworkers:
        result["plan"] = _format_subworker_plan(subworkers, extra_plan=result["plan"], detailed=detailed)


def _apply_queued_ticket(result, queued, subworkers, cfg, source_ticket=""):
    _, include_plan, detailed = cfg
    updates, plan_body = progress_reconcile.queued_telemetry_fields(
        queued, detailed=detailed, source_ticket=source_ticket
    )
    result.update(updates)
    if include_plan:
        sub_plan = _format_subworker_plan(subworkers, detailed=detailed) if subworkers else ""
        result["plan"] = f"{plan_body}\n\n{sub_plan}" if sub_plan else plan_body
    return result


def _populate_active_turn_progress(
    result, history, current, turn, turn_id, items, cfg, *, subworkers=(), fallback_scope_turn=""
):
    max_steps, include_plan, detailed = cfg
    result["session_idle_seconds"] = None
    result["model"] = _model_label(current, turn, worker=False) or result["model"]
    bg_tasks = session_background.extract_active_background_tasks(
        history, detailed=detailed, telemetry_mod=sys.modules[__name__]
    )
    action, call_id, actions, raw_plan, milestone = _resolve_turn_display(items, turn_id, fallback_scope_turn, cfg)
    if max_steps > 0:
        result["action"], result["call_id"] = action, call_id
        result["actions"], result["actions_text"] = actions, _format_actions_text(actions)
    if include_plan:
        result["plan"], result["milestone"] = raw_plan or "", milestone
    _apply_bg_and_subworkers(result, bg_tasks, subworkers, cfg)


def active_background_tasks(session, *, ticket="", detailed=False, timeout=1.5):
    """Return active working backgroundTasks entries for a session (fail-open)."""
    if not isinstance(session, str) or not session:
        return []
    history = _read_history(session, time.monotonic() + timeout, 60, ticket=ticket or None)
    return session_background.extract_active_background_tasks(
        history, detailed=detailed, telemetry_mod=sys.modules[__name__]
    )


def _phase_deadline(deadline, min_seconds, *, total_deadline=None):
    return subworker_progress.phase_deadline(
        deadline, min_seconds, max_lookup=_MAX_LOOKUP_SECONDS, now=time.monotonic(), total_deadline=total_deadline
    )


def _turn_context(items, turn_id, cfg):
    max_steps, include_plan, detailed = cfg
    if not turn_id:
        return [], "", "", ""
    actions = _recent_actions(items, turn_id, limit=5, detailed=detailed) if max_steps > 0 else []
    plan = (_latest_plan(items, turn_id, detailed=detailed) or "") if include_plan else ""
    milestone = _latest_milestone(items, turn_id, detailed=detailed) if include_plan else ""
    return actions, _format_actions_text(actions), plan, milestone


def _apply_child_takeover(
    target, subworkers, active, items, turn_id, cfg, *, parent_running=False, chain_model=False, parent=None
):
    actions, actions_text, plan, milestone = _turn_context(items, turn_id, cfg)
    p_action, p_call_id, *p_rest = parent if parent is not None else (target["action"], target["call_id"])
    subworker_progress.apply_active_child(
        target,
        subworkers,
        active,
        parent_running=parent_running,
        parent_action=p_action,
        parent_call_id=p_call_id,
        parent_actions=target["actions"] or actions,
        parent_actions_text=target["actions_text"] or actions_text,
        parent_plan=target["plan"] or plan,
        parent_milestone=milestone or target["milestone"],
        include_plan=cfg[1],
        detailed=cfg[2],
        format_subworker_plan=_format_subworker_plan,
        sanitize_title=_sanitize_subworker_title,
        parent_delegating=bool(p_rest[0]) if p_rest else False,
        chain_model_label=_chain_model_label if chain_model else None,
    )


def _active_subworker(subworkers):
    return subworker_progress.active_subworker(subworkers)


def _inspect_subworkers(
    spawned,
    deadline,
    *,
    max_steps,
    include_plan,
    parent_session="",
    seen_sessions=None,
    depth=2,
    detailed=False,
    ticket="",
    parent_task=None,
    tasks_by_run=None,
    total_deadline=None,
):
    seen = seen_sessions if seen_sessions is not None else set()
    if parent_session:
        seen.add(parent_session)
    ticket_ref = re.compile(rf"(?<![a-zA-Z0-9_]){re.escape(ticket)}(?![a-zA-Z0-9_])") if ticket else None
    tasks_by_run = {} if tasks_by_run is None else tasks_by_run
    children = []
    activity_unknown = False
    for record in reversed(spawned[-_MAX_CHILD_WORKERS:]):
        title = record.get("title")
        if record.get("status"):
            children.append({"title": title, "status": record["status"]})
            continue
        child_deadline = (
            deadline
            if total_deadline is None
            else _phase_deadline(deadline, _SUBWORKER_LOOKUP_SECONDS, total_deadline=total_deadline)
        )
        info = {}
        if time.monotonic() < child_deadline:
            try:
                info = _inspect_dispatch(record["dispatch_id"], child_deadline)
            except _READ_ERRORS:
                pass
        terminal = info.get("terminal_state")
        if ticket_ref:
            matches = _worker_matches_scope(info, ticket_ref, tasks_by_run, child_deadline, parent_task)
            if not matches:
                activity_unknown |= matches is None and not terminal
                continue
        current = {key: record[key] for key in ("model", "effort") if record.get(key)}
        current.update(info.get("launch_options") or {})
        child = subworker_progress.make_child_record(
            record,
            info,
            model=_chain_model_label("", _model_label(current, {}, worker=True)),
            ticket_scoped=bool(ticket_ref),
        )
        session = info.get("session")
        if terminal:
            child["status"] = "done" if terminal in _COMPLETE else "failed"
        elif session in seen:
            child["status"] = "idle"
            child["session_cycle"] = True
        elif session:
            seen.add(session)
            hist_deadline = (
                child_deadline
                if total_deadline is None
                else _phase_deadline(child_deadline, _MIN_HISTORY_SECONDS, total_deadline=total_deadline)
            )
            history = _read_history(session, hist_deadline, 60)
            child["history_unavailable"] = not isinstance(history.get("working"), bool)
            activity_unknown |= child["history_unavailable"]
            latest = history.get("latestTurn") or {}
            turn, turn_id = latest.get("turn") or {}, latest.get("itemId")
            if time.monotonic() < hist_deadline:
                current = _with_launch_options(_current_options(session, hist_deadline), current)
            child["model"] = _chain_model_label("", _model_label(current, turn, worker=True))
            items = history.get("items", [])
            running = history.get("working") is True or not latest
            nested = []
            if depth < 2:
                dispatch_id = info.get("dispatch_id") or record["dispatch_id"]
                lower = _extract_spawned_workers(items, exclude_dispatch=dispatch_id)
                nested_deadline = (
                    child_deadline
                    if total_deadline is None
                    else _phase_deadline(child_deadline, _SUBWORKER_LOOKUP_SECONDS, total_deadline=total_deadline)
                )
                if not lower:
                    lower = _discover_child_tasks(info.get("run_id"), info.get("task_id"), nested_deadline)
                nested, nested_unknown = _inspect_subworkers(
                    lower or (),
                    nested_deadline,
                    max_steps=max_steps,
                    include_plan=include_plan,
                    parent_session=session,
                    seen_sessions=seen,
                    depth=depth + 1,
                    detailed=detailed,
                    ticket=ticket,
                    parent_task=(info.get("run_id"), info.get("task_id")),
                    tasks_by_run=tasks_by_run,
                    total_deadline=total_deadline,
                )
                activity_unknown |= nested_unknown or lower is None
            active = _active_subworker(nested)
            child["has_work"] = _history_has_work(history) or any(entry.get("has_work") for entry in nested)
            child_delegating = False
            if running and max_steps > 0:
                child["action"], child["call_id"], child_delegating = _latest_action_info(
                    items, turn_id, detailed=detailed
                )
                child["actions"] = _recent_actions(items, turn_id, limit=5, detailed=detailed)
                child["actions_text"] = _format_actions_text(child["actions"])
            if active:
                _apply_child_takeover(
                    child,
                    nested,
                    active,
                    items,
                    turn_id,
                    (max_steps, include_plan, detailed),
                    parent_running=running,
                    chain_model=True,
                    parent=(child["action"], child["call_id"], child_delegating),
                )
            elif include_plan:
                plan = (_latest_plan(items, turn_id, detailed=detailed) or "") if running else ""
                child["plan"] = _format_subworker_plan(nested, extra_plan=plan, detailed=detailed) if nested else plan
                child["milestone"] = _latest_milestone(items, turn_id, detailed=detailed) if (running or nested) else ""
            if not running and not active:
                child["status"] = "idle"
        children.append(child)
    return list(reversed(children)), activity_unknown


def _sanitize_subworker_title(raw_title, index=None):
    public = _redact_display(raw_title) if isinstance(raw_title, str) else ""
    if (
        not public
        or public == _HIDDEN
        or _MILESTONE_UNSAFE.search(public)
        or _ABSOLUTE_TITLE_PATH.search(public)
        or _TITLE_URI.search(public)
        or (_HIDDEN in public and _MILESTONE_PATH_FRAGMENT.search(public))
    ):
        public = f"子任务 {index}" if index is not None else "子任务"
    return _format_display(public, 48)


def _format_subworker_plan(subworkers, *, extra_plan="", detailed=False):
    return subworker_progress.format_subworker_plan(
        subworkers,
        extra_plan=extra_plan,
        detailed=detailed,
        max_workers=_MAX_CHILD_WORKERS,
        sanitize_title=_sanitize_subworker_title,
        valid_model_text=_valid_model_text,
        short_model_label=_short_model_label,
        action_texts=_ACTION_TEXTS,
        is_safe_detailed_action=_is_safe_detailed_action,
    )


def _worker_matches_scope(info, ticket_ref, tasks_by_run, deadline, parent_task):
    """Return None when Orca cannot confirm the task record."""
    dispatch_id, run_id, task_id = (info.get(key) for key in ("dispatch_id", "run_id", "task_id"))
    if not (dispatch_id and run_id and task_id):
        return None
    if run_id not in tasks_by_run:
        try:
            records = _cli("orchestration", "task-list", "--run", run_id, "--full", deadline=deadline)
        except _READ_ERRORS:
            records = {}
        tasks = records.get("tasks") if isinstance(records, dict) else None
        tasks_by_run[run_id] = tasks if isinstance(tasks, list) else None
    tasks = tasks_by_run[run_id]
    if tasks is None:
        return None
    return any(
        isinstance(task, dict)
        and task.get("id") == task_id
        and (task.get("dispatchId") or task.get("dispatch_id")) == dispatch_id
        and (
            (parent_task and parent_task[1] and parent_task == (run_id, task.get("parentId") or task.get("parent_id")))
            or (isinstance(task.get("spec"), str) and ticket_ref.search(task["spec"]))
        )
        for task in tasks
    )


def _pick_discovered_worker(subworkers, active):
    return subworker_progress.pick_discovered_worker(subworkers, active)


def _inspect(session, ticket, worker, max_steps, *, include_plan, detailed=False):
    started = time.monotonic()
    deadline = started + _MAX_LOOKUP_SECONDS
    total_deadline = started + _MAX_TOTAL_LOOKUP_SECONDS
    cfg = (max_steps, include_plan, detailed)
    result = subworker_progress.empty_inspect_result()
    if not worker:
        if not session:
            return result
        current = _current_options(session, min(deadline, time.monotonic() + _OPTIONS_LOOKUP_SECONDS))
        result["model"] = _model_label(current, {}, worker=False)
        hist_deadline = _phase_deadline(deadline, _MIN_HISTORY_SECONDS, total_deadline=total_deadline)
        history = _read_history(session, hist_deadline, 100, ticket=ticket)
        result["owner_turn_identity"] = history_turn_identity(history)
        latest, items = history.get("latestTurn") or {}, history.get("items", [])
        turn, turn_id = latest.get("turn") or {}, latest.get("itemId")
        result["session_has_pending_work"] = _session_has_pending_work(history)
        result["session_idle_seconds"] = None if result["session_has_pending_work"] else _session_idle_seconds(history)
        ticket_turns = _ticket_turn_ids(items, latest, ticket)
        latest_in_ticket = bool(turn_id and turn_id in ticket_turns)
        spawned = _extract_spawned_workers(items, turn_ids=ticket_turns) if ticket_turns else []
        subworkers, sub_unknown = _inspect_subworkers(
            spawned,
            _phase_deadline(deadline, _SUBWORKER_LOOKUP_SECONDS, total_deadline=total_deadline),
            max_steps=max_steps,
            include_plan=include_plan,
            parent_session=session,
            depth=1,
            detailed=detailed,
            ticket=ticket,
            total_deadline=total_deadline,
        )
        active = _active_subworker(subworkers)
        result["discovered_worker"] = _pick_discovered_worker(subworkers, active)
        result["worker_activity_unknown"] = sub_unknown or not isinstance(history.get("working"), bool)
        result["worker_active"] = bool(
            active or result["discovered_worker"] or any(c.get("has_work") for c in subworkers)
        )
        if active:
            own = history.get("working") is True and latest_in_ticket
            owner_scope_turn = subworker_progress.latest_turn_id_in_scope(items, latest, ticket_turns)
            owner_info = (
                _latest_action_info(items, turn_id, detailed=detailed) if (own and max_steps > 0) else ("", "", False)
            )
            _apply_child_takeover(
                result, subworkers, active, items, owner_scope_turn, cfg, parent_running=own, parent=owner_info
            )
            result["session_idle_seconds"] = None
            return result
        if not latest_in_ticket:
            if queued := session_background.inspect_queued_ticket(
                history, ticket, detailed=detailed, telemetry_mod=sys.modules[__name__]
            ):
                return _apply_queued_ticket(result, queued, subworkers, cfg, _extract_turn_ticket(items, turn))
            if _can_fallback_to_active_latest_turn(session, history, items, latest, ticket, hist_deadline):
                alt = subworker_progress.latest_turn_id_in_scope(items, latest, ticket_turns)
                _populate_active_turn_progress(
                    result, history, current, turn, turn_id, items, cfg, subworkers=subworkers, fallback_scope_turn=alt
                )
                result["cross_turn_fallback"] = True
                result["fallback_turn_ticket"] = _extract_turn_ticket(items, turn)
            elif include_plan and subworkers:
                result["plan"] = _format_subworker_plan(subworkers, detailed=detailed)
            return result
        if history.get("working") is True:
            _populate_active_turn_progress(result, history, current, turn, turn_id, items, cfg, subworkers=subworkers)
            _record_network_status(result, history, session)
            return result
        bg_tasks = session_background.extract_active_background_tasks(
            history, detailed=detailed, telemetry_mod=sys.modules[__name__]
        )
        if bg_tasks:
            result["worker_active"] = True
            result["session_idle_seconds"] = None
        _record_network_status(result, history, session)
        if not result["upstream_network_error"] and not result["silent_stall"]:
            if max_steps > 0:
                result["actions"] = _recent_actions(items, turn_id, limit=5, detailed=detailed)
                result["actions_text"] = _format_actions_text(result["actions"])
            if include_plan:
                result["plan"] = _latest_plan(items, turn_id, detailed=detailed) or ""
                if (subworkers or bg_tasks) and not result["milestone"]:
                    result["milestone"] = _latest_milestone(items, turn_id, detailed=detailed)
        _apply_bg_and_subworkers(result, bg_tasks, subworkers, cfg)
        return result

    _WORKER_STATE_LOCAL.terminal_state = ""
    _WORKER_STATE_LOCAL.dispatch_info = {}
    try:
        child = _worker_session(worker, deadline)
    except _READ_ERRORS:
        child = ""
    worker_terminal = _WORKER_STATE_LOCAL.terminal_state
    dispatch_info = _WORKER_STATE_LOCAL.dispatch_info
    result["worker_terminal_state"] = worker_terminal
    result["observed_worker"] = worker
    if worker_terminal:
        result["terminal_worker"] = worker
    history = {}
    current = dict(dispatch_info.get("launch_options") or {})
    if child and child != session:
        worker_hist_deadline = _phase_deadline(deadline, _MIN_HISTORY_SECONDS, total_deadline=total_deadline)
        history = _read_history(child, worker_hist_deadline, 100, ticket=ticket)
        current = _with_launch_options(_current_options(child, deadline), current)
    latest, items = history.get("latestTurn") or {}, history.get("items", [])
    turn_id = latest.get("itemId")
    worker_items, worker_turn_id = items, turn_id
    result["model"] = _chain_model_label("", _model_label(current, latest.get("turn") or {}, worker=True))
    worker_working = history.get("working") is True
    result["session_has_pending_work"] = _session_has_pending_work(history)
    result["worker_active"] = _history_has_work(history)
    result["worker_activity_unknown"] = (
        worker.startswith("dispatch:") and not worker_terminal and not isinstance(history.get("working"), bool)
    )
    result["session_idle_seconds"] = None if result["session_has_pending_work"] else _session_idle_seconds(history)
    worker_plan = None
    child_bg = session_background.extract_active_background_tasks(
        history, detailed=detailed, telemetry_mod=sys.modules[__name__]
    )
    if child_bg:
        result["background_tasks"] = child_bg
        result["worker_active"] = True
        result["session_idle_seconds"] = None
    worker_delegating = False
    if worker_working or child_bg:
        if max_steps > 0 and worker_working:
            result["action"], result["call_id"], worker_delegating = _latest_action_info(
                items, turn_id, detailed=detailed
            )
            result["actions"] = _recent_actions(items, turn_id, limit=5, detailed=detailed)
            result["actions_text"] = _format_actions_text(result["actions"])
        if max_steps > 0 and child_bg and not result["action"]:
            result["action"] = "▶ 正在运行后台任务"
        if include_plan:
            worker_plan = _latest_plan(items, turn_id, detailed=detailed) if worker_working else ""
            if child_bg:
                worker_plan = session_background.format_background_tasks_plan(child_bg, extra_plan=worker_plan or "")
            result["plan"] = worker_plan or ""
            if worker_working:
                result["milestone"] = _latest_milestone(items, turn_id, detailed=detailed)

    subworkers = []
    if not worker_terminal:
        dispatch_id = dispatch_info.get("dispatch_id") or worker.removeprefix("dispatch:")
        spawned = _extract_spawned_workers(items, exclude_dispatch=dispatch_id)
        sub_deadline = _phase_deadline(deadline, _SUBWORKER_LOOKUP_SECONDS, total_deadline=total_deadline)
        if not spawned:
            spawned = _discover_child_tasks(dispatch_info.get("run_id"), dispatch_info.get("task_id"), sub_deadline)
        subworkers, descendants_unknown = _inspect_subworkers(
            spawned or (),
            sub_deadline,
            max_steps=max_steps,
            include_plan=include_plan,
            parent_session=child,
            seen_sessions={session, child} - {"", None},
            detailed=detailed,
            ticket=ticket,
            parent_task=(dispatch_info.get("run_id"), dispatch_info.get("task_id")),
            total_deadline=total_deadline,
        )
        result["worker_activity_unknown"] |= descendants_unknown or spawned is None
        result["worker_active"] |= any(c.get("has_work") for c in subworkers)
    active_child = _active_subworker(subworkers)
    if active_child:
        result["worker_active"] = True
        result["session_idle_seconds"] = None
        _apply_child_takeover(
            result,
            subworkers,
            active_child,
            items,
            turn_id,
            cfg,
            parent_running=worker_working,
            chain_model=True,
            parent=(result["action"], result["call_id"], worker_delegating),
        )
        return result
    if (worker_working or child_bg) and (
        not include_plan or (not session and (subworkers or (worker_plan is not None and bool(result["milestone"]))))
    ):
        if include_plan and subworkers:
            result["plan"] = _format_subworker_plan(subworkers, extra_plan=result["plan"], detailed=detailed)
        return result

    owner_hist_deadline = _phase_deadline(deadline, _MIN_HISTORY_SECONDS, total_deadline=total_deadline)
    owner_history = _read_history(session, owner_hist_deadline, 100, ticket=ticket) if session else {}
    result["worker_activity_unknown"] |= bool(session) and not isinstance(owner_history.get("working"), bool)
    result["owner_turn_identity"] = history_turn_identity(owner_history)
    latest = owner_history.get("latestTurn") or {}
    items = owner_history.get("items", [])
    owner_turns = _ticket_turn_ids(items, latest, ticket)
    owner_subworkers, sib_unknown, combined, active_sib = subworker_siblings.resolve_owner_siblings(
        items,
        owner_turns,
        worker=worker,
        dispatch_info=dispatch_info,
        deadline=deadline,
        total_deadline=total_deadline,
        worker_terminal=bool(worker_terminal),
        bound_running=bool(worker_working or child_bg),
        subworkers=subworkers,
        result=result,
        cfg=cfg,
        parent_session=session,
        child_session=child,
        ticket=ticket,
        telemetry_mod=sys.modules[__name__],
    )
    if active_sib:
        owner_scope_turn = subworker_progress.latest_turn_id_in_scope(items, latest, owner_turns)
        _apply_child_takeover(result, combined, active_sib, items, owner_scope_turn, cfg, parent=("", ""))
        return result
    if (worker_working or child_bg) and (
        subworkers or not include_plan or (worker_plan is not None and bool(result["milestone"]))
    ):
        if include_plan and subworkers:
            result["plan"] = _format_subworker_plan(subworkers, extra_plan=result["plan"], detailed=detailed)
        return result
    if worker_terminal:
        result["worker_activity_unknown"] |= sib_unknown
        if owner_subworkers:
            result["worker_active"] |= any(c.get("has_work") for c in owner_subworkers)
        owner_active = _active_subworker([child for child in owner_subworkers if child.get("is_active")])
        discovered = _pick_discovered_worker(owner_subworkers, owner_active)
        if discovered:
            result.update(discovered_worker=discovered, worker_terminal_state="", session_idle_seconds=None)
            if not owner_active:
                owner_active = next(
                    child
                    for child in owner_subworkers
                    if child.get("dispatch_id") == discovered.removeprefix("dispatch:")
                )
        if owner_active:
            owner_scope_turn = subworker_progress.latest_turn_id_in_scope(items, latest, owner_turns)
            result.update(worker_active=True, session_idle_seconds=None, actions=[], actions_text="", plan="")
            _apply_child_takeover(result, owner_subworkers, owner_active, items, owner_scope_turn, cfg, parent=("", ""))
            return result
    owner_scope_turn = subworker_progress.latest_turn_id_in_scope(items, latest, owner_turns)
    owner_turn = latest.get("turn") or {}
    owner_in_ticket = _in_ticket(items, owner_turn, ticket)
    owner_queued = None
    if not owner_in_ticket:
        owner_queued = session_background.inspect_queued_ticket(
            owner_history, ticket, detailed=detailed, telemetry_mod=sys.modules[__name__]
        )
        if owner_queued and not worker_working:
            return _apply_queued_ticket(result, owner_queued, subworkers, cfg, _extract_turn_ticket(items, owner_turn))
    owner_fallback = not (owner_in_ticket or owner_queued) and _can_fallback_to_active_latest_turn(
        session, owner_history, items, latest, ticket, owner_hist_deadline
    )
    if owner_history.get("working") and (owner_in_ticket or owner_fallback):
        result["session_idle_seconds"] = None
        result["session_has_pending_work"] = True
        turn_id = latest.get("itemId")
        alt_turn = owner_scope_turn if owner_fallback else ""
        if owner_fallback:
            result["cross_turn_fallback"] = True
            result["fallback_turn_ticket"] = _extract_turn_ticket(items, owner_turn)
        action, call_id, actions, raw_plan, milestone = _resolve_turn_display(
            items, turn_id, alt_turn, cfg, want_actions=(not worker_working)
        )
        if include_plan:
            if worker_plan is None and not result["plan"]:
                result["plan"] = raw_plan or ""
            if not result["milestone"]:
                result["milestone"] = milestone
        if not worker_working and max_steps > 0:
            result["action"], result["call_id"] = action, call_id
            result["actions"], result["actions_text"] = actions, _format_actions_text(actions)
    else:
        _record_network_status(result, history, child, terminal=bool(worker_terminal))
        if (
            not result["upstream_network_error"]
            and not result["silent_stall"]
            and not worker_working
            and owner_in_ticket
        ):
            _record_network_status(result, owner_history, session)
        if worker_working and include_plan and owner_scope_turn:
            if worker_plan is None and not result["plan"]:
                result["plan"] = _latest_plan(items, owner_scope_turn, detailed=detailed) or ""
            if not result["milestone"]:
                result["milestone"] = _latest_milestone(items, owner_scope_turn, detailed=detailed)
        if (
            not worker_working
            and not worker_terminal
            and not result["upstream_network_error"]
            and not result["silent_stall"]
        ):
            worker_own_plan = (
                (_latest_plan(worker_items, worker_turn_id, detailed=detailed) or "") if include_plan else ""
            )
            if subworkers and include_plan:
                result["plan"] = _format_subworker_plan(subworkers, extra_plan=worker_own_plan, detailed=detailed)
            elif include_plan and not result["plan"]:
                result["plan"] = worker_own_plan
            if include_plan and not result["milestone"]:
                result["milestone"] = _latest_milestone(worker_items, worker_turn_id, detailed=detailed)
            if max_steps > 0 and not result["actions"]:
                result["actions"] = _recent_actions(worker_items, worker_turn_id, limit=5, detailed=detailed)
                result["actions_text"] = _format_actions_text(result["actions"])
        elif subworkers and include_plan:
            result["plan"] = _format_subworker_plan(subworkers, detailed=detailed)
        result["session_has_pending_work"] = result["session_has_pending_work"] or _session_has_pending_work(
            owner_history
        )
        if result["session_has_pending_work"]:
            result["session_idle_seconds"] = None
        elif not worker_working and result["session_idle_seconds"] is None:
            result["session_idle_seconds"] = _session_idle_seconds(owner_history)
    return result


def inspect_live(session, ticket, worker=None, max_steps=3, *, detailed=False):
    """Return display fields from the local, scoped Orca turn."""
    return _inspect(session, ticket, worker, max_steps, include_plan=True, detailed=detailed)


def inspect(session, ticket, worker=None, max_steps=1):
    """Return the model and one action. A nonpositive max_steps disables activity."""
    result = _inspect(session, ticket, worker, max_steps, include_plan=False)
    return result["model"], result["action"]
