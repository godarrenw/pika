#!/usr/bin/env python3
"""Pika's global Orca status and owner-authorized chat dispatch.

Callers authenticate the owner before passing actor="owner".
"""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import errno
import fcntl
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import stat
import subprocess
import sys
import time
import unicodedata
from urllib.parse import unquote
from uuid import uuid4


if __package__:
    from . import private_config
else:
    import private_config


BOT_HOME = private_config.HOME
DEFAULT_SINCE = "7d"
ORCA_TIMEOUT = 22
COMPUTE_TIMEOUT = 6
SESSION_PREFIX = "orca_session_id:"
UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", re.I)
AGE = re.compile(r"[0-9]+[mhdw]")


class CommandError(Exception):
    def __init__(self, code, message, data=None):
        super().__init__(message)
        self.code = code
        self.data = data if isinstance(data, dict) else {}


class AuditError(OSError):
    def __init__(self, stage, cause):
        super().__init__(cause.errno, f"{stage}, errno={cause.errno}")
        self.stage = stage


def _run(argv, timeout):
    try:
        return subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as error:
        raise CommandError("timeout", "查询或回执超时") from error
    except FileNotFoundError as error:
        raise CommandError("missing_command", f"找不到 {Path(argv[0]).name}") from error
    except OSError as error:
        raise CommandError("execution_error", str(error)) from error


def _orca_json(*args, timeout=ORCA_TIMEOUT):
    result = _run(["orca", *args, "--json"], timeout)
    try:
        envelope = json.loads(result.stdout)
    except ValueError:
        envelope = None
    if isinstance(envelope, dict):
        error = envelope.get("error")
        if isinstance(error, dict):
            raise CommandError(
                error.get("code", "orca_error"),
                error.get("message", "Orca 请求失败"),
                error.get("data"),
            )
        if result.returncode == 0 and envelope.get("ok") is True:
            payload = envelope.get("result")
            if isinstance(payload, dict):
                return payload
    if result.returncode != 0:
        raise CommandError("orca_error", result.stderr.strip() or f"Orca 退出码 {result.returncode}")
    raise CommandError("invalid_response", "Orca 返回的 JSON 格式无效")


def _rows(payload, field):
    rows = payload.get(field)
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise CommandError("invalid_response", f"Orca 响应缺少有效的 {field}")
    return rows


def _session_id(value):
    if isinstance(value, str):
        identifier = value.removeprefix(SESSION_PREFIX)
        if UUID.fullmatch(identifier):
            return identifier.lower()
    return None


def _brief(value, limit=240):
    text = " ".join(value.split()) if isinstance(value, str) else ""
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _paired_id(host_id):
    if isinstance(host_id, str) and host_id.startswith("runtime:"):
        return unquote(host_id.split(":", 1)[1])
    return None


def parse_worktree_ps(payload):
    """Normalize the result object from `orca worktree ps --json`."""
    scope = payload.get("hostScope")
    if scope is not None:
        if not isinstance(scope, dict) or any(
            not isinstance(scope.get(field), list) or not all(isinstance(host, str) for host in scope[field])
            for field in ("hostIds", "omittedHostIds")
        ):
            raise CommandError("invalid_response", "Orca 返回了无效的 worktree hostScope")
        if "omittedHostSelectors" in scope:
            _rows(scope, "omittedHostSelectors")
    workspaces, sessions = [], []
    for row in _rows(payload, "worktrees"):
        workspace = {
            "worktree_id": row.get("worktreeId"),
            "workspace": row.get("displayName") or row.get("branch") or row.get("path"),
            "path": row.get("path"),
            "branch": row.get("branch"),
            "repo": row.get("repo"),
            "host_id": row.get("hostId"),
            "bot": row.get("bot"),
            "last_activity_at": row.get("lastActivityAt"),
        }
        workspaces.append(workspace)
        for agent in _rows(row, "agents"):
            address = agent.get("address")
            session_id = _session_id(agent.get("orcaSessionId"))
            if not session_id and isinstance(address, str) and address.startswith(SESSION_PREFIX):
                session_id = _session_id(address)
            sessions.append(
                {
                    **workspace,
                    "agent_type": agent.get("agentType"),
                    "status": {"done": "idle"}.get(agent.get("state"), agent.get("state")),
                    "session_id": session_id,
                    "session_handle": address,
                    "pane_key": agent.get("paneKey"),
                    "restored_unconfirmed": bool(agent.get("restoredUnconfirmed")),
                    "updated_at": agent.get("updatedAt"),
                    "last_asked": _brief(agent.get("prompt")),
                    "last_said": _brief(agent.get("lastAssistantMessage")),
                    "search_prompt": agent.get("prompt"),
                    "search_reply": agent.get("lastAssistantMessage"),
                }
            )
    return {
        "workspaces": workspaces,
        "sessions": sessions,
        "host_scope": scope,
        "truncated": bool(payload.get("truncated")),
        "total_count": payload.get("totalCount", len(workspaces)),
    }


def read_worktrees(since=DEFAULT_SINCE):
    if not AGE.fullmatch(since):
        raise CommandError("invalid_since", "时间范围示例 30m、12h、7d 或 2w")
    return parse_worktree_ps(_orca_json("worktree", "ps", "--since", since, "--environment", "local"))


def _read_items():
    deadline = time.monotonic() + ORCA_TIMEOUT
    items, seen_items, cursors = [], set(), set()
    cursor = None
    while True:
        remaining = deadline - time.monotonic()
        try:
            if remaining <= 0:
                raise CommandError("timeout", "事项分页超时")
            args = ["--cursor=" + cursor] if cursor else []
            result = _orca_json(
                "bot",
                "item",
                "list",
                "--bot",
                "pika",
                "--limit",
                "100",
                "--environment",
                "local",
                *args,
                timeout=remaining,
            )
            for item in _rows(result, "items"):
                key = item.get("id") or item.get("number")
                if key is None or key not in seen_items:
                    items.append(item)
                    seen_items.add(key)
            cursor = result.get("nextCursor")
            if not cursor:
                return {"items": items, "error": None}
            if not isinstance(cursor, str) or cursor in cursors:
                raise CommandError("invalid_response", "Orca 返回了无效或重复的事项分页游标")
            cursors.add(cursor)
        except CommandError as error:
            if not items:
                raise
            return {"items": items, "error": _error_view(error)}


def _read_workers():
    result = _orca_json("bot", "work", "list", "--bot", "pika", "--environment", "local")
    _rows(result, "items")
    if "workspaces" in result:
        _rows(result, "workspaces")
    return result


def _read_roster():
    result = _orca_json("bot", "list", "--environment", "local")
    _rows(result, "bots")
    if "unreachable" in result:
        _rows(result, "unreachable")
    return result


def _remote_nodes(inventory, roster, scope):
    nodes = {}
    names = {}

    def node(identifier, name=None):
        key = identifier or names.get(name) or name
        entry = nodes.setdefault(key, {"id": identifier, "name": name or key, "status": "unknown"})
        if name:
            names[name] = key
            entry["name"] = name
        return entry

    for host in inventory:
        if host.get("kind") == "environment" and host.get("id"):
            node(host["id"], host.get("name"))

    # The fleet view records reachability even for servers with no bots or workspaces.
    scope = scope or {}
    selectors = {row.get("hostId"): row.get("selector") for row in scope.get("omittedHostSelectors", [])}
    for field, status in (("hostIds", "reachable"), ("omittedHostIds", "unreachable")):
        for host_id in scope.get(field, []):
            identifier = _paired_id(host_id)
            if identifier:
                selector = selectors.get(host_id) or ""
                name = selector.removeprefix("--environment ") if selector.startswith("--environment ") else None
                node(identifier, name)["status"] = status

    for servers, status in (
        ((bot.get("server") for bot in roster.get("bots", [])), "reachable"),
        (roster.get("unreachable", []), "unreachable"),
    ):
        for server in servers:
            if not isinstance(server, dict) or not server.get("name"):
                continue
            selector = server.get("on")
            identifier = selector if isinstance(selector, str) and UUID.fullmatch(selector) else None
            entry = node(identifier or names.get(server["name"]), server["name"])
            # If probes disagreed, preserve the fact that at least one reached the server.
            if entry["status"] == "unknown" or status == "reachable":
                entry["status"] = status
    return sorted(nodes.values(), key=lambda entry: entry["name"].casefold())


def _compute_probe(name, slurm):
    ssh = [
        "ssh",
        "-T",
        "-oConnectTimeout=3",
        "-oConnectionAttempts=1",
        "-oStrictHostKeyChecking=yes",
        "-oClearAllForwardings=yes",
    ]
    if slurm:
        password_file = Path(os.environ.get("PIKA_SLURM_PASSWORD_FILE") or ".").expanduser()
        sshpass = shutil.which("sshpass")
        try:
            file_stat = password_file.lstat()
            private = (
                stat.S_ISREG(file_stat.st_mode) and file_stat.st_uid == os.getuid() and not file_stat.st_mode & 0o077
            )
        except OSError:
            private = False
        if sshpass and private:
            ssh = [
                sshpass,
                "-f",
                str(password_file),
                *ssh,
                "-o",
                "PreferredAuthentications=password",
                "-o",
                "PubkeyAuthentication=no",
                "-o",
                "NumberOfPasswordPrompts=1",
            ]
        else:
            ssh += ["-o", "BatchMode=yes"]
        argv = [*ssh, "--", name, "bash -lc 'sinfo -h -o %P,%a,%t,%D'"]
    else:
        argv = [
            *ssh,
            "-o",
            "BatchMode=yes",
            "--",
            name,
            "nvidia-smi --query-gpu=index,name,memory.used,memory.total --format=csv,noheader,nounits",
        ]
    try:
        result = _run(argv, COMPUTE_TIMEOUT)
    except CommandError as error:
        return {"name": name, "status": "offline", "reason": error.code}
    if result.returncode == 255 or (slurm and result.returncode in (5, 6, 7)):
        return {"name": name, "status": "offline", "reason": "ssh_unavailable"}
    if result.returncode:
        return {"name": name, "status": "unavailable", "reason": "probe_failed"}

    records = [line.split(",") for line in result.stdout.splitlines() if line.strip()]
    fields = (
        ("partition", "availability", "state", "nodes")
        if slurm
        else ("index", "name", "memory_used_mib", "memory_total_mib")
    )
    details = []
    for record in records:
        if len(record) == len(fields):
            details.append(dict(zip(fields, (value.strip() for value in record))))
    return {"name": name, "status": "online", "partitions" if slurm else "gpus": details}


def _error_view(error):
    return {"code": error.code, "message": str(error)}


def collect_sitrep(since=DEFAULT_SINCE, with_compute=False):
    jobs = {
        "worktree_ps": lambda: read_worktrees(since),
        "pika_items": _read_items,
        "pika_work": _read_workers,
        "bot_list": _read_roster,
        "host_list": lambda: _rows(_orca_json("host", "list"), "hosts"),
    }
    slurm = os.environ.get("PIKA_SLURM_HOST", "").strip()
    hosts = dict.fromkeys(filter(None, (slurm, *private_config.values("PIKA_GPU_HOSTS"))))
    if with_compute:
        for host in hosts:
            jobs[("compute", host)] = lambda host=host: _compute_probe(host, host == slurm)
    results, errors = {}, {}
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futures = {pool.submit(job): name for name, job in jobs.items()}
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = future.result()
            except CommandError as error:
                errors[name] = _error_view(error)

    worktrees = results.get("worktree_ps", {})
    items = results.get("pika_items", {})
    if items.get("error"):
        errors["pika_items"] = items["error"]
    worker_result = results.get("pika_work", {})
    return {
        "since": since,
        "workspaces": worktrees.get("workspaces", []),
        "sessions": [
            {key: value for key, value in row.items() if key not in ("search_prompt", "search_reply")}
            for row in worktrees.get("sessions", [])
        ],
        "worktree_total": worktrees.get("total_count"),
        "worktree_truncated": worktrees.get("truncated", False),
        "items": items.get("items", []),
        "workers": worker_result.get("items", []),
        "pika_workspaces": worker_result.get("workspaces", []),
        "orca_nodes": _remote_nodes(
            results.get("host_list", []), results.get("bot_list", {}), worktrees.get("host_scope")
        ),
        "orca_scope": worktrees.get("host_scope"),
        "compute": [results[("compute", host)] for host in hosts] if with_compute else None,
        "errors": errors,
    }


_SEARCH_FIELDS = {
    "workspace": 1.0,
    "branch": 0.95,
    "path": 0.86,
    "search_prompt": 0.90,
    "search_reply": 0.85,
}
_HAN = r"[\u3400-\u9fff\U00020000-\U000323af]"
_HAN_CHAR = re.compile(_HAN)
_SEARCH_WORDS = re.compile(rf"{_HAN}+|(?:(?!{_HAN})[^\W_])+")


def _normalized_words(text):
    normalized = unicodedata.normalize("NFKC", text if isinstance(text, str) else "").casefold()
    return _SEARCH_WORDS.findall(normalized)


def _query_parts(words):
    parts = []
    for word in words:
        if len(word) > 1 and _HAN_CHAR.fullmatch(word[0]):
            parts.extend(word[index : index + 2] for index in range(len(word) - 1))
        else:
            parts.append(word)
    return list(dict.fromkeys(parts))


def _match_score(words, parts, row):
    phrase = " ".join(words)
    best = 0.0
    term_scores = dict.fromkeys(parts, 0.0)
    for field, weight in _SEARCH_FIELDS.items():
        field_words = _normalized_words(row.get(field))
        normalized = " ".join(field_words)
        if phrase == normalized:
            best = max(best, weight)
        elif phrase in normalized:
            best = max(best, 0.94 * weight)
        for part in parts:
            if part in field_words:
                term_scores[part] = max(term_scores[part], weight)
            elif part in normalized:
                term_scores[part] = max(term_scores[part], 0.8 * weight)
    return max(best, 0.86 * sum(term_scores.values()) / len(parts))


def find_session(query, since=DEFAULT_SINCE, top_k=5):
    words = _normalized_words(query)
    if not words:
        raise CommandError("invalid_query", "请输入工作区名、分支或对话关键词")
    listing = read_worktrees(since)
    parts = _query_parts(words)
    ranked = []
    for row in listing["sessions"]:
        score = _match_score(words, parts, row)
        if score >= 0.25:
            ranked.append((score, row))
    ranked.sort(key=lambda pair: (pair[0], pair[1]["updated_at"] or 0), reverse=True)
    exact = (
        not listing["truncated"]
        and bool(ranked)
        and bool(ranked[0][1]["session_id"])
        and not ranked[0][1]["restored_unconfirmed"]
        and len("".join(words)) >= 2
        and ranked[0][0] >= 0.85
        and (len(ranked) == 1 or ranked[0][0] - ranked[1][0] >= 0.15)
    )
    matches = []
    for score, row in ranked[:top_k]:
        match = {key: value for key, value in row.items() if key not in ("search_prompt", "search_reply")}
        match["summary"] = row["last_asked"] or row["last_said"]
        match["confidence"] = round(score, 3)
        matches.append(match)
    return {"query": query, "exact_match": exact, "matches": matches, "truncated": listing["truncated"]}


def _append_audit(path, record):
    stage = "mkdir"
    try:
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        stage = "open"
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            folder = os.fstat(directory)
            if folder.st_uid != os.getuid() or folder.st_mode & 0o022:
                raise PermissionError(errno.EACCES, "审计目录须由当前用户拥有且仅允许本人写入")
            flags = os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK
            # Use exclusive creation so concurrent first writers can reopen the winner's file.
            try:
                descriptor = os.open(path.name, flags | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=directory)
            except FileExistsError:
                descriptor = os.open(path.name, flags, dir_fd=directory)
            with os.fdopen(descriptor, "a", encoding="utf-8") as stream:
                info = os.fstat(stream.fileno())
                if (
                    not stat.S_ISREG(info.st_mode)
                    or info.st_uid != os.getuid()
                    or info.st_mode & 0o077
                    or info.st_nlink != 1
                ):
                    raise PermissionError(errno.EACCES, "审计文件须由当前用户独占")
                stage = "write"
                fcntl.flock(stream, fcntl.LOCK_EX)
                stream.write(json.dumps(record, ensure_ascii=True) + "\n")
                stream.flush()
                os.fsync(stream.fileno())
        finally:
            os.close(directory)
    except OSError as exc:
        raise AuditError(stage, exc) from exc


def dispatch(session, text, *, actor=None, dry_run=False, audit_path=None):
    """Validate and send to an exact Orca session ID, returning a receipt or refusal."""
    path = Path(audit_path) if audit_path is not None else BOT_HOME / ".pika-feishu/command_audit.jsonl"
    identifier = _session_id(session)
    audit = {
        "attempt_id": str(uuid4()),
        "actor": _brief(actor, 80) or None,
        "session_id": identifier,
        "dry_run": dry_run,
        "text_length": len(text or ""),
    }

    def record(status, **fields):
        entry = {"timestamp": datetime.now(timezone.utc).isoformat(), **audit, "status": status, **fields}
        _append_audit(path, entry)

    def refuse(code, message):
        record("refused", code=code)
        return {"status": "refused", "code": code, "message": message, "session_id": identifier}

    try:
        if actor != "owner":
            return refuse("owner_required", "派发须由已验证的主人显式指定 --actor owner")
        if identifier is None:
            return refuse("invalid_session_id", "请输入完整的 Orca 会话 ID")
        if not text or not text.strip() or "\0" in text:
            return refuse("invalid_text", "消息须有正文，且不能含 NUL 字符")
        try:
            listing = read_worktrees()
        except CommandError as error:
            return refuse("verification_failed", f"无法核验会话（{error.code}）")

        targets = [row for row in listing["sessions"] if row["session_id"] == identifier]
        if not targets:
            return refuse("session_not_found", "近期会话清单中找不到该 ID")
        if listing["truncated"] or len(targets) != 1 or targets[0]["restored_unconfirmed"]:
            return refuse("session_unverified", "当前清单无法唯一确认该会话")
        target = targets[0]
        host_id = target["host_id"]
        environment = _paired_id(host_id) or "local"
        if host_id != "local" and not (_paired_id(host_id) and UUID.fullmatch(environment)):
            return refuse("unroutable_host", "无法确认会话所属的 Orca 主机")
        audit["environment"] = environment
        if (target["session_handle"] or "").startswith("term_"):
            return refuse("terminal_unsupported", "此版本的 orca agent send 仅支持聊天会话")

        args = ["agent", "send", SESSION_PREFIX + identifier]
        # Orca recognizes --text=value even when the message itself begins with --.
        args += ["--text=" + text] if text.startswith("--") else [text]
        args += ["--environment", environment]
        if dry_run:
            record("dry_run")
            return {"status": "dry_run", "session_id": identifier, "argv": ["orca", *args, "--json"]}

        record("sending")
    except AuditError as exc:
        return {
            "status": "audit_error",
            "code": "audit_write_failed",
            "audit_stage": exc.stage,
            "audit_errno": exc.errno,
            "message": f"无法写入发送前的审计记录（{exc.stage}, errno={exc.errno}）",
        }

    try:
        response = _orca_json(*args)
        receipt = response.get("receipt")
        if (
            response.get("status") != "accepted"
            or not isinstance(receipt, dict)
            or not receipt.get("requestId")
            or _session_id(receipt.get("orcaSessionId")) != identifier
        ):
            raise CommandError("invalid_response", "未收到与目标会话一致的接受回执")
        outcome = {"status": "accepted", "session_id": identifier, "receipt": receipt}
        audit_fields = {"request_id": receipt["requestId"]}
    except CommandError as error:
        request_id = error.data.get("orchestrationRequestId")
        status = (
            "unknown"
            if error.code
            in {
                "timeout",
                "runtime_timeout",
                "runtime_unavailable",
                "operation_unknown",
                "orca_error",
                "execution_error",
                "invalid_response",
            }
            else "failed"
        )
        outcome = {"status": status, "session_id": identifier, **_error_view(error)}
        audit_fields = {"code": error.code}
        if request_id:
            outcome["request_id"] = audit_fields["request_id"] = request_id
    try:
        record(outcome["status"], **audit_fields)
    except AuditError as exc:
        outcome.update(
            audit_stage=exc.stage,
            audit_errno=exc.errno,
            audit_error=f"追加回执审计记录失败（{exc.stage}, errno={exc.errno}）",
        )
    return outcome


def _inline(value, limit=72):
    text = _brief(value, limit)
    # Keep listing content on a single Markdown line, including link/image syntax.
    return re.sub(r"([\\`*_\[\]<>|@])", r"\\\1", text)


def render_sitrep(report, *, public=False, limit=800):
    """Render the same compact Markdown for terminal and Feishu."""
    errors = report["errors"]
    counts = Counter(row["status"] for row in report["sessions"])
    items = len(report["items"])
    workers = sum(worker.get("state") == "working" for worker in report["workers"])
    orca_nodes = Counter(node["status"] for node in report["orca_nodes"])
    lines = ["**Pika 全局战情**"]
    if "worktree_ps" in errors:
        lines.append("- 工作区与会话查询失败")
    else:
        partial = "（列表有截断）" if report["worktree_truncated"] else ""
        others = len(report["sessions"]) - counts["working"] - counts["idle"]
        extra = f" · 其他状态 {others}" if others else ""
        lines.append(
            f"- 工作区 {len(report['workspaces'])} · 会话运行 {counts['working']} / 空闲 {counts['idle']}{extra}{partial}"
        )
    item_count = (f"至少 {items}" if items else "查询失败") if "pika_items" in errors else str(items)
    work_count = "查询失败" if "pika_work" in errors else str(workers)
    lines.append(f"- Pika 未关闭事项 {item_count} · 在途 worker {work_count}")
    if orca_nodes:
        lines.append(
            f"- 配对 Orca {orca_nodes['reachable']} 可达 / {orca_nodes['unreachable']} 不可达"
            f" / {orca_nodes['unknown']} 待确认"
        )
    elif not {"worktree_ps", "host_list", "bot_list"}.isdisjoint(errors):
        lines.append("- 配对 Orca 状态未获取")
    else:
        lines.append("- 配对 Orca 0 台")
    if report["compute"]:
        state_words = {"online": "在线", "offline": "离线", "unavailable": "读数不可用"}
        readings = [f"{node['name']} {state_words.get(node['status'], '未获取')}" for node in report["compute"]]
        lines.append("- 算力 · " + " · ".join(readings))
    if not public:
        for node in report["orca_nodes"][:3]:
            if node["status"] != "reachable":
                state = "不可达" if node["status"] == "unreachable" else "待确认"
                lines.append(f"  - {_inline(node['name'], 40)} {state}")
        recent = sorted(report["sessions"], key=lambda row: row["status"] != "working")
        for row in recent[:4]:
            name = _inline(row["workspace"] or "未命名工作区", 42)
            status = {"working": "运行", "idle": "空闲", "blocked": "待批准", "waiting": "等待"}
            label = status.get(row["status"], "状态待确认")
            summary = _inline(row["last_said"] or row["last_asked"], 80)
            agent = _inline(row["agent_type"] or "agent", 20)
            lines.append(f"- {name} · {agent} {label}" + (f" · {summary}" if summary else ""))
        for item in report["items"][:2]:
            title = _inline(item.get("title") or "未命名事项")
            lines.append(f"- 事项 · {title}")
    selected = []
    used = 0
    for line in lines:
        if used + len(line) + 1 > limit:
            break
        selected.append(line)
        used += len(line) + 1
    return "\n".join(selected)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0], allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    sitrep = commands.add_parser("sitrep", allow_abbrev=False, help="全局态势简报")
    summary = commands.add_parser("summary-for-feishu", allow_abbrev=False, help="飞书手机端简报")
    for command in (sitrep, summary):
        command.add_argument("--since", default=DEFAULT_SINCE)
        command.add_argument("--with-compute", action="store_true")
    sitrep.add_argument("--json", action="store_true")
    summary.add_argument("--public", action="store_true", help="仅展示汇总数字和固定的算力节点名称")
    find = commands.add_parser("find-session", allow_abbrev=False, help="按工作区和对话关键词找会话")
    find.add_argument("query")
    find.add_argument("--json", action="store_true")
    send = commands.add_parser("dispatch", allow_abbrev=False, help="向一个已核验的 Orca 聊天会话发消息")
    send.add_argument("--session", required=True)
    send.add_argument("--text", required=True)
    send.add_argument("--actor")
    send.add_argument("--dry-run", action="store_true")
    send.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    as_json = getattr(args, "json", False)

    try:
        if args.command in ("sitrep", "summary-for-feishu"):
            if not AGE.fullmatch(args.since):
                raise CommandError("invalid_since", "时间范围示例 30m、12h、7d 或 2w")
            result = collect_sitrep(args.since, args.with_compute)
            output = render_sitrep(result, public=getattr(args, "public", False))
            exit_code = 0
        elif args.command == "find-session":
            result = find_session(args.query)
            lines = ["唯一高置信命中" if result["exact_match"] else "候选会话"]
            for row in result["matches"]:
                lines.append(
                    f"- {_inline(row['workspace'])} · {row['session_id'] or '暂无 ID'}"
                    f" · {row['confidence']:.0%} · {_inline(row['summary'])}"
                )
            output = "\n".join(lines) if result["matches"] else "未找到匹配会话"
            exit_code = 0
        else:
            result = dispatch(args.session, args.text, actor=args.actor, dry_run=args.dry_run)
            status = result["status"]
            if status == "dry_run":
                output = shlex.join(result["argv"])
            elif status == "accepted":
                output = f"Orca 已接受消息 · 请求 ID {result['receipt']['requestId']}"
            else:
                prefix = "发送结果待确认 · " if status == "unknown" else ""
                output = prefix + result["message"]
            if "audit_error" in result:
                output += "\n" + result["audit_error"]
            exit_code = 0 if status in ("accepted", "dry_run") and not result.get("audit_error") else 1
    except CommandError as error:
        result, output, exit_code = {"error": _error_view(error)}, str(error), 1

    print(json.dumps(result, ensure_ascii=False, indent=2) if as_json else output)
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
