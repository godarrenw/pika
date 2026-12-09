#!/usr/bin/env python3
"""Inspect Pika's dependencies and format deduplicated owner alerts."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from dataclasses import asdict, dataclass, field
import fcntl
import json
import math
import os
from pathlib import Path
import plistlib
from queue import Empty, SimpleQueue
import re
import shlex
import socket
import sqlite3
import stat
import subprocess
from threading import Thread
import time
import sys
from urllib.parse import unquote
from uuid import uuid4

if __package__:
    from . import net_resilience, private_config, remote_node_debounce
    from .pika_launchagents import PYTHON_NAME, extract_script_and_subcmd
    from .pika_observability import Observability, format_json
    from .sqlite_utils import check_sqlite_runtime_safety, connect
    from .state_files import atomic_write_json
    from .worker_delivery import is_worker_delivered_in_feishu
    from .worker_liveness import inspect_workers
else:
    import private_config
    import net_resilience
    import remote_node_debounce
    from pika_launchagents import PYTHON_NAME, extract_script_and_subcmd
    from pika_observability import Observability, format_json
    from sqlite_utils import check_sqlite_runtime_safety, connect
    from state_files import atomic_write_json
    from worker_delivery import is_worker_delivered_in_feishu
    from worker_liveness import inspect_workers


ROOT = private_config.HOME
LABEL = "local.pika.feishu"
SENTINEL_LABEL = "local.pika.sentinel"
WATCHDOG_LABEL = "local.pika.watchdog"
WATCHDOG_INTERVAL = 120
TIMEOUT = 3
ORCA_TIMEOUT = 6
ORCA_WORKERS_TIMEOUT = 20
ORCA_NODE_TIMEOUT = 30
ORCA_RETRY_ATTEMPTS = 2
ORCA_RETRY_BACKOFF = 0.5
REMOTE_NODE_DEBOUNCE_STREAK = remote_node_debounce.REMOTE_NODE_DEBOUNCE_STREAK
REMOTE_NODE_DEBOUNCE_SECONDS = remote_node_debounce.REMOTE_NODE_DEBOUNCE_SECONDS
COOLDOWN = 4 * 3600
STARTUP_GRACE = 60
STALE_LOCK = 60
STALE_SOURCE = 2 * 3600
STUCK_WORKER = 2 * 3600
STALE_FAILURE = 24 * 3600
SENTINEL_HEARTBEAT_STALE = 180
SENTINEL_RESTART_AFTER = 300
BRIDGE_PUMP_STALE = 300
BRIDGE_PROGRESS_STALE = 180
BRIDGE_WS_STALE = 60
BRIDGE_KICKSTART_COOLDOWN = 600
SENTINEL_KICKSTART_COOLDOWN = 600
LARK_BRAIN_ROOT = private_config.BRAIN_ROOT
LARK_BRAIN_PROFILE = os.environ.get("PIKA_BRAIN_PROFILE", "default")
BRAIN_LABEL_PREFIX = os.environ.get("PIKA_BRAIN_LABEL_PREFIX", "local.lark-brain")
LARK_BRAIN_SERVICE_LABEL = f"{BRAIN_LABEL_PREFIX}.service"
LARK_BRAIN_SYNC_LABELS = dict.fromkeys(("docs", "calendar", "minutes"), f"{BRAIN_LABEL_PREFIX}.inc-hourly")
LARK_BRAIN_SYNC_LABELS.update(
    messages=f"{BRAIN_LABEL_PREFIX}.inc-hot", index_built_at=f"{BRAIN_LABEL_PREFIX}.reindex-hot"
)
LARK_BRAIN_SERVICE_COOLDOWN = 600
LARK_BRAIN_SYNC_COOLDOWN = 900
TRANSIENT_TIMEOUT_CODES = ("TimeoutExpired", "TimeoutError")
TRANSIENT_PROBE_CODES = TRANSIENT_TIMEOUT_CODES + (
    "ConnectionResetError",
    "RemoteDisconnected",
    "ConnectionRefusedError",
    "ConnectionAbortedError",
    "BrokenPipeError",
    "URLError",
)
_AUTH_ERROR_RE = re.compile(r"need_user_authorization|token_missing|token_expired|invalid_grant", re.I)
FRESHNESS_URL = "http://127.0.0.1:8460/freshness"
FEISHU_PROBE_URL = "https://open.feishu.cn/"
NETWORK_PROBE_BUDGET = 2.5
NETWORK_OUTAGE_SIGNATURE = "both_paths_unreachable"
SOURCES = ("messages", "docs", "calendar", "minutes", "pocket", "index_built_at")
SUBSCRIPTIONS = {
    "im.message.receive_v1": "消息",
    "card.action.trigger": "卡片",
}
NATIVE_SUBSCRIPTIONS = {
    **SUBSCRIPTIONS,
    "application.bot.menu_v6": "底部菜单",
    "drive.notice.comment_add_v1": "文档评论",
    "im.message.reaction.created_v1": "表情",
    "im.message.recalled_v1": "撤回",
}


@dataclass(frozen=True)
class Issue:
    signature: str
    message: str
    command: str = ""


@dataclass
class Result:
    status: str
    summary: str
    issues: list = field(default_factory=list)
    details: dict = field(default_factory=dict)


def problem(status, signature, message, command=""):
    return Result(status, message, [Issue(signature, message, command)])


def run(*args, timeout=TIMEOUT, env=None):
    return subprocess.run(args, capture_output=True, text=True, errors="replace", timeout=timeout, env=env)


def timestamp(value):
    try:
        value = float(value) if not isinstance(value, bool) else 0
    except (ValueError, TypeError):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return value / 1000 if value >= 1e12 else value


def elapsed_seconds(value):
    days, sep, clock = value.partition("-")
    seconds = int(days) * 86400 if sep else 0
    elapsed = 0
    for part in (clock if sep else days).split(":"):
        elapsed = elapsed * 60 + int(part)
    return seconds + elapsed


def listener_inventory(root, program):
    # Support LaunchAgent's absolute path and explicit manual listeners of this bridge.
    paths = sorted(
        {
            str(program),
            str(root / "feishu-bridge/bridge.py"),
            "feishu-bridge/bridge.py",
            "./feishu-bridge/bridge.py",
            "bridge.py",
            "./bridge.py",
        },
        key=len,
        reverse=True,
    )
    reply = run("ps", "-ww", "-axo", "pid=,etime=,command=")
    if reply.returncode or not reply.stdout.strip():
        raise OSError("ps")
    listeners = {}
    for line in reply.stdout.splitlines():
        fields = line.split(None, 2)
        if len(fields) != 3:
            continue
        command = fields[2]
        if ".py" not in command or "listen" not in command:
            continue
        # ps joins argv without quoting, including spaces in the script path.
        # Quote only a known script path at the listen boundary.
        head, boundary, tail = command.partition(".py listen")
        candidate = head + ".py"
        if boundary and (not tail or tail[0].isspace()):
            for path in paths:
                if candidate.endswith(" " + path) or candidate == path:
                    command = candidate[: -len(path)] + shlex.quote(path) + " listen"
                    break
        try:
            argv = shlex.split(command)
        except ValueError:
            continue
        if not argv or (argv[0] not in paths and not PYTHON_NAME.fullmatch(Path(argv[0]).name)):
            continue
        script, subcmd = extract_script_and_subcmd(argv)
        if script in paths and subcmd == "listen":
            listeners[int(fields[0])] = elapsed_seconds(fields[1])
    return listeners


def lock_state(path, now):
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as lock:
            info = os.fstat(lock.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("invalid listener lock")
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return "held"
            return "stale" if now - info.st_mtime >= STALE_LOCK else "free"
    except FileNotFoundError:
        return "missing"


def subscription_log(path, pid):
    ready, warnings = set(), set()
    try:
        with path.open("rb") as log:
            size = log.seek(0, os.SEEK_END)
            log.seek(max(0, size - 65536))
            lines = log.read(65536).decode(errors="replace").splitlines()
    except FileNotFoundError:
        return ready, warnings
    current = False
    for line in lines:
        if line.startswith("{"):
            try:
                record = json.loads(line)
            except ValueError:
                continue
            if not isinstance(record, dict):
                continue
            current = record.get("pid") == pid
            summary = record.get("summary")
            key = record.get("event_key") or (summary.get("event_key") if isinstance(summary, dict) else None)
            key = key or record.get("event_id")
            if (
                current
                and isinstance(key, str)
                and key in SUBSCRIPTIONS
                and (record.get("event") in ("ready", "subscription_ready") or record.get("outcome") == "ready")
            ):
                ready.add(key)
                warnings.discard(key)
            continue
        tagged = re.match(r"(\d+) \[(?:event|source)\]", line)
        if tagged:
            current = int(tagged[1]) == pid
            match = re.fullmatch(r"\d+ \[event\] ready event_key=(\S+)", line)
            if current and match and match[1] in SUBSCRIPTIONS:
                ready.add(match[1])
                warnings.discard(match[1])
            elif current and line.endswith("[source] feishu-websocket: connected"):
                # 重连成功后 lark-cli 只打印 connected，不再重复 ready；视为该进程订阅已恢复。
                warnings.clear()
        elif current:
            if "Card listener interrupted" in line:
                warnings.add("card.action.trigger")
            elif "飞书事件连接已退出" in line:
                warnings.add("im.message.receive_v1")
            elif re.search(r"Feishu event stream warning|Traceback|\bERROR\b", line):
                # The bridge does not tag these warnings with a subscription.
                warnings.update(ready)
    return ready, warnings


def bridge_log(path, pid):
    ready, warnings = subscription_log(path, pid)
    return ready == SUBSCRIPTIONS.keys(), bool(warnings)


def read_bridge_health(path, pid):
    """Read structured bridge_health.json for the running PID, or return None to fall back."""
    try:
        raw = path.read_text(encoding="utf-8")
        data = json.loads(raw)
    except (OSError, ValueError):
        return None
    if not isinstance(data, dict) or data.get("pid") != pid:
        return None
    return data


def _bridge_progress_sample(private, health, uptime, now, ws_state):
    """Remember actual work advances and the start of a continuous reconnect."""
    counters = health.get("progress_counters")
    counters = counters if isinstance(counters, dict) else {}
    counts = {
        "pump": counters.get("pump", health.get("pump_progress_count")),
        "progress": counters.get("progress", health.get("progress_count")),
    }
    counts = {name: value for name, value in counts.items() if type(value) is int and value >= 0}
    reconnecting = ws_state in ("connecting", "reconnecting", "disconnected")
    path = private / "watchdog-bridge-progress.json"
    if not (counts or reconnecting or path.exists()):
        return {}, None
    pid = health["pid"]
    generation = health.get("start_gen")
    generation = generation if type(generation) in (str, int) else None
    process_started = now - uptime
    reconnect_hint = (
        timestamp(health.get("ws_reconnecting_since")) or timestamp(health.get("ws_heartbeat_ts"))
        if reconnecting
        else None
    )
    flags = os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    try:
        with os.fdopen(os.open(private / "watchdog-bridge-progress.lock", flags, 0o600), "wb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            previous = read_bridge_health(path, pid) or {}
            previous_start = timestamp(previous.get("process_started")) or 0
            if previous.get("start_gen") != generation or (
                generation is None and abs(process_started - previous_start) > 2
            ):
                previous = {}
            old_counts = previous.get("counts")
            old_counts = old_counts if isinstance(old_counts, dict) else {}
            old_advances = previous.get("advances")
            old_advances = old_advances if isinstance(old_advances, dict) else {}
            advances = {}
            for name, value in counts.items():
                old = old_counts.get(name)
                if type(old) is int and value > old:
                    advances[name] = now
                elif value == old and (advanced_at := timestamp(old_advances.get(name))) is not None:
                    advances[name] = advanced_at

            last_connected = timestamp(health.get("ws_connected_at"))
            reconnect_since = None
            if reconnecting:
                if last_connected == previous.get("ws_connected_at"):
                    reconnect_since = timestamp(previous.get("reconnect_since"))
                if reconnect_since is None:
                    reconnect_since = min(now, reconnect_hint or now)

            sample = dict(
                pid=pid,
                start_gen=generation,
                counts=counts,
                advances=advances,
                process_started=previous.get("process_started", process_started),
                ws_connected_at=last_connected,
                reconnect_since=reconnect_since,
            )
            if sample != previous:
                try:
                    atomic_write_json(path, sample, mode=0o600)
                except (OSError, ValueError):
                    pass
            return advances, reconnect_since
    except OSError:
        return {}, min(now, reconnect_hint or now) if reconnecting else None


class WatchdogLog(Observability):
    def __init__(self, private):
        super().__init__("watchdog", private_dir=private)
        self.path = private / "watchdog.log"
        self.trace_id = uuid4().hex
        self.repair_id = None

    def _append(self, line):
        record = json.loads(line)
        record["repair_id"] = self.repair_id
        return super()._append((format_json(record) + "\n").encode("utf-8"))

    def decision(self, result, eligible, phase):
        common = {"trace_id": self.trace_id}
        matched = result.details.get("argv_match")
        self.emit(
            "bridge_argv_match",
            outcome={True: "matched", False: "mismatch"}.get(matched, "unavailable"),
            event_id=phase,
            **common,
        )
        reason = result.issues[0].signature if result.issues else result.status
        self.emit(
            "bridge_repair_eligibility",
            outcome="eligible" if eligible else "ineligible",
            event_id=phase,
            inputs={"error_type": reason},
            **common,
        )


def _kickstart_cooldown_active(path, now, cooldown=BRIDGE_KICKSTART_COOLDOWN):
    try:
        last = float(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False
    return math.isfinite(last) and 0 <= now - last < cooldown


def _record_kickstart(path, now):
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(f"{now:.3f}\n")
        handle.flush()
    os.replace(tmp, path)


def inspect_bridge(root, target, program, now):
    private = root / ".pika-feishu"
    service = run("launchctl", "print", target)
    if service.returncode:
        if re.search(r"could not find service|service .*not found", service.stderr, re.I):
            return problem("failed", "not_loaded", "飞书 LaunchAgent 未加载。", f"launchctl print {target}"), False
        raise OSError("launchctl print")
    state = re.search(r"^\s*state = (.+)$", service.stdout, re.M)
    pid_match = re.search(r"^\s*pid = (\d+)$", service.stdout, re.M)
    pid = int(pid_match[1]) if pid_match else None
    if not state:
        raise ValueError("missing LaunchAgent state")
    state = state[1].strip()
    arguments = re.search(r"^[ \t]*arguments = \{[ \t]*\r?\n(.*?)^[ \t]*}", service.stdout, re.M | re.S)
    loaded_args = [line.strip() for line in arguments[1].splitlines()] if arguments else []
    bridge_loaded = extract_script_and_subcmd(loaded_args) == (str(program), "listen")
    processes = listener_inventory(root, program)
    lock = lock_state(private / "listener.lock", now)

    def decision(result, eligible=False):
        result.details.update(argv_match=bridge_loaded, eligible=eligible)
        return result, eligible

    if len(processes) > 1:
        return decision(
            problem("failed", "duplicate", f"发现 {len(processes)} 个飞书监听进程。", f"launchctl print {target}")
        )
    if state != "running" and not pid:
        if processes or lock == "held":
            return decision(
                problem(
                    "failed",
                    "listener_active",
                    "LaunchAgent 未运行，但仍有飞书监听进程或锁被占用。",
                    f"launchctl print {target}",
                )
            )
        result = problem("failed", "exited", "飞书监听已退出。", f"launchctl print {target}")
        if state in {"not running", "exited"} and lock == "stale":
            if bridge_loaded:
                return decision(result, True)
            return decision(
                problem(
                    "failed",
                    "service_mismatch",
                    "已加载的 LaunchAgent 参数与飞书监听配置不一致。",
                    f"launchctl print {target}",
                )
            )
        return decision(result)
    if state != "running" or pid not in processes:
        return decision(
            problem("failed", "pid_mismatch", "LaunchAgent 与飞书监听进程不一致。", f"launchctl print {target}")
        )

    health = read_bridge_health(private / "bridge_health.json", pid)
    subscriptions = SUBSCRIPTIONS
    if health is not None:
        if health.get("event_transport") == "native":
            subscriptions = NATIVE_SUBSCRIPTIONS
        ready = set(health.get("ready_keys") or []).intersection(subscriptions)
        warnings = set(health.get("warnings") or []).intersection(subscriptions)
        pump_ts = timestamp(health.get("pump_heartbeat_ts"))
        pump_age = max(0.0, now - pump_ts) if pump_ts is not None else processes[pid]
        progress_ts = timestamp(health.get("progress_heartbeat_ts"))
        progress_age = max(0.0, now - progress_ts) if progress_ts is not None else None
        ws_state = health.get("ws_state") if subscriptions is NATIVE_SUBSCRIPTIONS else None
        ws_ts = timestamp(health.get("ws_heartbeat_ts"))
        ws_age = max(0.0, now - ws_ts) if ws_ts is not None else None
        advances, reconnect_since = _bridge_progress_sample(private, health, processes[pid], now, ws_state)
        pump_idle = min(pump_age, max(0.0, now - advances.get("pump", 0)))
        progress_idle = progress_age
        if "progress" in advances:
            advance_age = max(0.0, now - advances["progress"])
            progress_idle = min(progress_age, advance_age) if progress_age is not None else advance_age
        reconnect_age = max(0.0, now - reconnect_since) if reconnect_since is not None else None
        missing = []
        if progress_idle is None:
            missing.append(("progress_heartbeat_missing", "进度卡"))
        if subscriptions is NATIVE_SUBSCRIPTIONS and ws_ts is None and reconnect_age is None:
            missing.append(("ws_heartbeat_missing", "WebSocket"))
        pump_stalled = pump_idle >= BRIDGE_PUMP_STALE
        progress_stalled = progress_idle is not None and progress_idle > BRIDGE_PROGRESS_STALE
        ws_idle = ws_age if ws_state == "connected" else reconnect_age
        ws_stalled = ws_idle is not None and ws_idle > BRIDGE_WS_STALE
        details = {
            "pid": pid,
            "health_source": "bridge_health.json",
            "log_ready": (
                ready == subscriptions.keys()
                and not warnings
                and not pump_stalled
                and not progress_stalled
                and not ws_stalled
                and not missing
                and (subscriptions is SUBSCRIPTIONS or ws_state == "connected")
            ),
            "subscriptions": {key: key in ready and key not in warnings for key in subscriptions},
            "pump_heartbeat_age_sec": round(pump_age, 1),
            "progress_heartbeat_age_sec": round(progress_age, 1) if progress_age is not None else None,
            "ws_state": ws_state,
            "ws_heartbeat_age_sec": round(ws_age, 1) if ws_age is not None else None,
            "ws_reconnect_age_sec": round(reconnect_age, 1) if reconnect_age is not None else None,
            "progress_counters_advanced_at": advances,
            "last_event_ts": timestamp(health.get("last_event_ts")),
        }
        for stalled, signature, label, age in (
            (progress_stalled, "progress_stalled", "进度卡心跳", progress_idle),
            (ws_stalled, "ws_stalled", "WebSocket 重连" if reconnect_age is not None else "WebSocket 心跳", ws_idle),
            (pump_stalled, "pump_stalled", "消息处理心跳", pump_idle),
        ):
            if stalled and lock == "held":
                msg = f"飞书{label}已停摆 {int(age)} 秒。"
                return decision(
                    Result("stale", msg, [Issue(signature, msg, f"launchctl print {target}")], details), bridge_loaded
                )
        if missing and lock == "held" and processes[pid] >= STARTUP_GRACE:
            issues = [
                Issue(signature, f"飞书{label}心跳在启动后仍未写入。", f"launchctl print {target}")
                for signature, label in missing
            ]
            return decision(
                Result("stale", " ".join(issue.message for issue in issues), issues, details), bridge_loaded
            )
    else:
        ready, warnings = subscription_log(private / "listener.log", pid)
        details = {
            "pid": pid,
            "health_source": "listener.log",
            "log_ready": ready == SUBSCRIPTIONS.keys() and not warnings,
            "subscriptions": {key: key in ready and key not in warnings for key in SUBSCRIPTIONS},
        }
    if lock == "held" and details["log_ready"]:
        return decision(Result("ok", "飞书单实例运行，消息和卡片订阅均已就绪。", details=details))
    if processes[pid] < STARTUP_GRACE:
        return decision(Result("starting", "飞书单实例正在启动。", details=details))
    if lock != "held":
        return decision(problem("failed", "lock_unheld", "飞书监听运行中，但未持有单实例锁。"))
    issues = []
    if not ready:
        issues.append(Issue("no_ready", "当前飞书监听进程缺少消息和卡片订阅的就绪记录。"))
    else:
        issues.extend(
            Issue(f"no_ready:{key}", f"当前飞书监听进程缺少{label}订阅的就绪记录。")
            for key, label in subscriptions.items()
            if key not in ready
        )
    if warnings:
        affected = "、".join(label for key, label in subscriptions.items() if key in warnings)
        issues.append(Issue("stream_warning", f"飞书{affected}订阅出现连接警告，等待重新就绪。"))
    if health is not None and reconnect_age is not None and not issues:
        issues.append(Issue("ws_reconnecting", "飞书 WebSocket 正在重连。"))
    return decision(Result("stale", " ".join(issue.message for issue in issues), issues, details))


def feishu_bridge(root, heal=False):
    target = f"gui/{os.getuid()}/{LABEL}"
    private = root / ".pika-feishu"
    log = WatchdogLog(private)
    sqlite_runtime = check_sqlite_runtime_safety()
    if sqlite_runtime["wal_reset_exposed"]:
        sqlite_runtime["advisory"] = (
            "SQLite runtime may be affected by the WAL-reset bug (sqlite.org/wal.html#walresetbug)."
        )
        log.emit(
            "sqlite_wal_reset",
            level="WARNING",
            outcome="potentially_exposed",
            trace_id=log.trace_id,
            inputs={"error_type": sqlite_runtime["sqlite_version"]},
        )

    def inspect(now, phase):
        result, eligible = inspect_bridge(root, target, program, now)
        result.details["sqlite_runtime"] = sqlite_runtime
        log.decision(result, eligible, phase)
        return result, eligible

    def repair_outcome(outcome, **fields):
        log.emit("bridge_repair", outcome=outcome, trace_id=log.trace_id, **fields)

    agent_dir = private_config.directory("PIKA_LAUNCHAGENTS_DIR", Path.home() / "Library/LaunchAgents")
    with (agent_dir / f"{LABEL}.plist").open("rb") as source:
        config = plistlib.load(source)
    script, subcmd = extract_script_and_subcmd(config["ProgramArguments"])
    if script is None or subcmd != "listen":
        result = problem("failed", "service_mismatch", "飞书 LaunchAgent 配置缺少监听脚本路径。")
        result.details.update(argv_match=False, eligible=False, sqlite_runtime=sqlite_runtime)
        log.decision(result, False, "config")
        return result
    program = Path(script)
    result, eligible = inspect(time.time(), "initial")
    if not eligible:
        return result
    if not heal:
        repair_outcome("observe_only")
        return result
    log.repair_id = uuid4().hex
    if program.resolve().parent.parent != root.resolve():
        repair_outcome("root_mismatch")
        return problem("failed", "root_mismatch", "巡检目录与 LaunchAgent 的部署目录不一致。")
    # Serialize watchdog repairs. The bridge owns its own flock; never unlink it.
    guard = private / "watchdog-heal.lock"
    cooldown_file = private / "watchdog-kickstart.ts"
    flags = os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(guard, flags, 0o600), "wb") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            repair_outcome("repair_in_progress")
            return Result("starting", "另一个巡检进程正在复核飞书监听。")
        now = time.time()
        result, eligible = inspect(now, "recheck")
        if not eligible:
            return result
        restart = result.status == "stale"
        if restart:
            if _kickstart_cooldown_active(cooldown_file, now):
                result.details["heal_cooldown"] = True
                repair_outcome("cooldown")
                return result
            _record_kickstart(cooldown_file, now)
        # An exited listener can be started without interrupting KeepAlive.
        repair_outcome("kickstart_k" if restart else "kickstart")
        reply = run("launchctl", "kickstart", *(("-k",) if restart else ()), target)
        deadline = time.monotonic() + TIMEOUT
        while True:
            verified, _ = inspect_bridge(root, target, program, time.time())
            if verified.status == "ok":
                repair_outcome("healed", inputs={"status_code": reply.returncode})
                verified.details["sqlite_runtime"] = sqlite_runtime
                return Result("healed", "飞书监听已恢复，已验证单实例和连接就绪。", details=verified.details)
            if reply.returncode or time.monotonic() >= deadline:
                break
            time.sleep(0.25)
        verified.details["sqlite_runtime"] = sqlite_runtime
        repair_outcome("unconfirmed", inputs={"status_code": reply.returncode})
        if verified.status == "starting":
            return verified
        if verified.issues and verified.issues[0].signature == "exited":
            verified.summary = "已尝试启动飞书监听，但未确认恢复。"
            verified.issues = [Issue("exited", verified.summary, f"launchctl print {target}")]
        return verified


def sentinel(root=ROOT, now=None):
    """Inspect local.pika.sentinel LaunchAgent and sentinel.heartbeat freshness."""
    result, _ = _inspect_sentinel(Path(root), time.time() if now is None else now)
    return result


def _inspect_sentinel(root, now):
    now = time.time() if now is None else now
    target = f"gui/{os.getuid()}/{SENTINEL_LABEL}"
    command = f"launchctl print {target}"
    service = run("launchctl", "print", target)
    if service.returncode:
        if re.search(r"could not find service|service .*not found", service.stderr, re.I):
            return problem("failed", "not_loaded", "本地哨兵 LaunchAgent 未加载。", command), False
        raise OSError("launchctl print")
    state_match = re.search(r"^\s*state = (.+)$", service.stdout, re.M)
    pid_match = re.search(r"^\s*pid = (\d+)$", service.stdout, re.M)
    if not state_match:
        raise ValueError("missing sentinel LaunchAgent state")
    state = state_match[1].strip()
    pid = int(pid_match[1]) if pid_match else None
    arguments = re.search(r"^\s*arguments = \{\n(.*?)^\s*}", service.stdout, re.M | re.S)
    argv = [line.strip() for line in arguments[1].splitlines()] if arguments else []
    program = str(root / "tools/event_watcher.py")
    matches = any(argv[index : index + 2] == [program, "watch"] for index in range(len(argv)))
    if state != "running" or not pid:
        return (
            problem("failed", "exited", "本地哨兵未运行。", command),
            "start" if matches and not pid and state in {"not running", "exited"} else False,
        )
    hb_path = root / ".pika-feishu/sentinel.heartbeat"
    try:
        hb = json.loads(hb_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        hb = {}
    if not isinstance(hb, dict):
        hb = {}
    hb_ts = timestamp(hb.get("ts"))
    age = max(0.0, now - hb_ts) if hb_ts is not None else None
    details = {
        "pid": pid,
        "heartbeat_pid": hb.get("pid"),
        "heartbeat_age_sec": round(age, 1) if age is not None else None,
        "last_scan_ok": hb.get("last_scan_ok"),
        "scan_ms": hb.get("scan_ms"),
    }
    if hb.get("pid") != pid or age is None:
        process = run("ps", "-o", "etime=", "-p", str(pid))
        uptime = elapsed_seconds(process.stdout.strip()) if not process.returncode and process.stdout.strip() else None
        if (uptime is not None and uptime < STARTUP_GRACE) or (age is not None and age < STARTUP_GRACE):
            return Result("starting", "本地哨兵正在启动，等待新进程心跳。", details=details), False
        signature = "heartbeat_pid_mismatch" if hb.get("pid") is not None and hb.get("pid") != pid else "no_heartbeat"
        msg = "本地哨兵缺少与当前进程匹配的有效心跳。"
        eligible = matches and uptime is not None and uptime >= SENTINEL_RESTART_AFTER
        return Result("stale", msg, [Issue(signature, msg, command)], details), "restart" if eligible else False
    if age >= SENTINEL_HEARTBEAT_STALE:
        msg = f"本地哨兵心跳已有 {int(age)} 秒未更新。"
        eligible = matches and age >= SENTINEL_RESTART_AFTER
        return Result("stale", msg, [Issue("heartbeat_stale", msg, command)], details), "restart" if eligible else False
    return Result("ok", "本地哨兵运行正常，心跳新鲜。", details=details), False


def heal_sentinel(root):
    root = Path(root)
    result, eligible = _inspect_sentinel(root, time.time())
    if not eligible:
        return result
    private = root / ".pika-feishu"
    private.mkdir(parents=True, mode=0o700, exist_ok=True)
    guard = private / "watchdog-sentinel-heal.lock"
    cooldown = private / "watchdog-sentinel-kickstart.ts"
    flags = os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(guard, flags, 0o600), "wb") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return Result("starting", "另一个巡检进程正在复核本地哨兵。")
        now = time.time()
        result, eligible = _inspect_sentinel(root, now)
        if not eligible:
            return result
        if _kickstart_cooldown_active(cooldown, now, SENTINEL_KICKSTART_COOLDOWN):
            result.details["heal_cooldown"] = True
            return result
        _record_kickstart(cooldown, now)
        target = f"gui/{os.getuid()}/{SENTINEL_LABEL}"
        options = ("-k",) if eligible == "restart" else ()
        reply = run("launchctl", "kickstart", *options, target)
        verified = sentinel(root)
        if verified.status == "ok":
            return Result("healed", "本地哨兵已恢复，已核对当前进程的心跳。", details=verified.details)
        if not reply.returncode:
            verified.details["restart_requested"] = True
        return verified


def orca_runtime(path=None):
    path = path or Path.home() / "Library/Application Support/orca/orca-runtime.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    endpoint = next((item["endpoint"] for item in data["transports"] if item.get("kind") == "unix"), None)
    if not isinstance(endpoint, str) or not endpoint:
        return problem("failed", "no_socket", "Orca 运行配置没有 Unix socket。")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(TIMEOUT)
        client.connect(endpoint)
    return Result("ok", "Orca 运行配置可读，Unix socket 可连接。")


def lark_brain(stale_after=STALE_SOURCE, now=None):
    opener = net_resilience.loopback_opener()
    with opener.open(FRESHNESS_URL, timeout=TIMEOUT) as response:
        data = json.loads(response.read(65536))
    if not isinstance(data, dict) or not any(name in data for name in SOURCES):
        raise ValueError("freshness schema")
    now = time.time() if now is None else now
    watermarks = {name: timestamp(data.get(name)) for name in SOURCES if name in data}
    stale = [
        name
        for name, value in watermarks.items()
        if name != "pocket" and value is not None and now - value > stale_after
    ]
    unknown = [name for name in SOURCES if name != "pocket" and watermarks.get(name) is None]
    issues = [
        Issue(f"stale:{name}", f"lark-brain 的 {name} 同步已超过 {stale_after / 3600:g} 小时未更新。") for name in stale
    ]
    if unknown:
        issues.extend(Issue(f"unknown:{name}", f"lark-brain 未提供 {name} 的有效同步时间。") for name in unknown)
    return Result(
        "stale" if stale else "failed" if unknown else "ok",
        "lark-brain 可连接。" if not issues else "lark-brain 可连接，部分同步水位需要检查。",
        issues,
        {"watermarks": watermarks, "stale_sources": stale, "unknown_sources": unknown},
    )


def _check_lark_brain_disk(brain_root=None):
    root_dir = Path(brain_root or LARK_BRAIN_ROOT)
    state_dir = root_dir / "state"
    try:
        os.listdir(state_dir)
        return None
    except PermissionError:
        return ("disk_permission", "读取 lark-brain 状态目录被 macOS 磁盘/TCC 权限拦截，需主人放行磁盘权限。")
    except FileNotFoundError:
        try:
            os.stat(root_dir)
            os.listdir(root_dir)
        except PermissionError:
            return ("disk_permission", "读取 lark-brain 状态目录被 macOS 磁盘/TCC 权限拦截，需主人放行磁盘权限。")
        except FileNotFoundError:
            return ("volume_missing", "lark-brain 目录不存在或外置盘未挂载，需主人检查磁盘挂载。")
        except OSError:
            return None
        return None
    except OSError:
        return None


def _check_lark_brain_auth(profile=LARK_BRAIN_PROFILE):
    auth_cmd = f"lark-cli auth login --profile={profile}"
    auth_msg = "lark-brain 同步暂停：lark-cli 用户身份授权失效（need_user_authorization），需主人重新登录授权。"
    try:
        reply = net_resilience.run_with_dual_path(
            ("lark-cli", "auth", "status", "--json", "--profile", profile),
            timeout=TIMEOUT,
            text=True,
            proxy_hosts=net_resilience.LARK_HOSTS,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    combined = f"{reply.stdout or ''}\n{reply.stderr or ''}"
    if _AUTH_ERROR_RE.search(combined):
        return ("need_user_authorization", auth_msg, auth_cmd)
    try:
        data = json.loads(reply.stdout or "")
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    if data.get("ok") is False:
        err = data.get("error")
        err_type = str(err.get("type") or "") if isinstance(err, dict) else ""
        err_sub = str(err.get("subtype") or "") if isinstance(err, dict) else ""
        err_msg = str(err.get("message") or "") if isinstance(err, dict) else str(err or "")
        if err_type.lower() == "authentication" or _AUTH_ERROR_RE.search(f"{err_type} {err_sub} {err_msg}"):
            return ("need_user_authorization", auth_msg, auth_cmd)
        return None
    identities = data.get("identities")
    if isinstance(identities, dict) and isinstance(identities.get("user"), dict):
        user = identities["user"]
        token_status = str(user.get("tokenStatus") or "").strip().lower()
        status = str(user.get("status") or "").strip().lower()
        if (
            user.get("available") is False
            or (status and status != "ready")
            or (token_status and token_status not in {"valid", "ok", "active"})
        ):
            return ("need_user_authorization", auth_msg, auth_cmd)
    return None


def _lark_brain_sync_active(brain_root=None):
    """Return True when an active lark-brain sync holds SyncLock."""
    state_dir = Path(brain_root or LARK_BRAIN_ROOT) / "state"
    for name in ("full_sync.lock", "incremental.lock"):
        lock_path = state_dir / name
        try:
            fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except OSError:
            continue
        try:
            fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.flock(fd, fcntl.LOCK_UN)
        except BlockingIOError:
            return True
        except OSError:
            continue
        finally:
            os.close(fd)
    return False


def _heal_lark_brain_service(root, exc, *, stale_after=STALE_SOURCE, now=None):
    private = Path(root) / ".pika-feishu"
    private.mkdir(parents=True, mode=0o700, exist_ok=True)
    guard = private / "watchdog-lark-brain-heal.lock"
    cooldown_file = private / "watchdog-lark-brain-service.ts"
    flags = os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    target = f"gui/{os.getuid()}/{LARK_BRAIN_SERVICE_LABEL}"
    command = f"launchctl print {target}"
    with os.fdopen(os.open(guard, flags, 0o600), "wb") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return Result("starting", "另一个巡检进程正在复核 lark-brain 服务。")
        current_now = time.time() if now is None else now
        if _kickstart_cooldown_active(cooldown_file, current_now, LARK_BRAIN_SERVICE_COOLDOWN):
            msg = "lark-brain 本地服务不可达（处于重启冷却期）。"
            return Result(
                "failed",
                msg,
                [Issue("service_unreachable", msg, command)],
                {
                    "heal_cooldown": True,
                    "attempted_actions": [f"冷却期内已重启过 {LARK_BRAIN_SERVICE_LABEL}，服务仍不可达"],
                },
            )
        _record_kickstart(cooldown_file, current_now)
        attempted = [f"尝试重启后台服务 {LARK_BRAIN_SERVICE_LABEL}"]
        try:
            reply = run("launchctl", "kickstart", "-k", target)
        except (OSError, subprocess.SubprocessError) as kick_exc:
            msg = f"lark-brain 本地服务不可达，且重启 {LARK_BRAIN_SERVICE_LABEL} 异常。"
            return Result(
                "failed",
                msg,
                [Issue("service_unreachable", msg, command)],
                {
                    "kickstart_failed": True,
                    "attempted_actions": [*attempted, f"launchctl kickstart -k 异常（{type(kick_exc).__name__}）"],
                },
            )
        if reply.returncode:
            msg = f"lark-brain 本地服务不可达，且重启 {LARK_BRAIN_SERVICE_LABEL} 失败。"
            return Result(
                "failed",
                msg,
                [Issue("service_unreachable", msg, command)],
                {
                    "kickstart_failed": True,
                    "attempted_actions": [*attempted, f"launchctl kickstart -k 失败（exit={reply.returncode}）"],
                },
            )
        deadline = time.monotonic() + TIMEOUT
        last_exc = exc
        while True:
            try:
                verified = lark_brain(stale_after=stale_after, now=now)
            except (OSError, subprocess.SubprocessError) as probe_exc:
                last_exc = probe_exc
                verified = None
            if verified is not None:
                if verified.status == "ok":
                    return Result(
                        "healed",
                        "lark-brain 本地服务已重启并恢复连接。",
                        details={**verified.details, "attempted_actions": attempted},
                    )
                details = {**verified.details, "attempted_actions": attempted}
                if verified.status == "stale":
                    return Result("starting", "已重启 lark-brain 本地服务，同步状态正在恢复。", details=details)
                return Result(verified.status, verified.summary, verified.issues, details)
            if time.monotonic() >= deadline:
                break
            time.sleep(0.25)
        return Result(
            "starting",
            f"已请求重启 {LARK_BRAIN_SERVICE_LABEL}，等待端口 8460 就绪（{type(last_exc).__name__}）。",
            details={"restart_requested": True, "attempted_actions": attempted},
        )


def heal_lark_brain(root=ROOT, stale_after=STALE_SOURCE, now=None):
    root = Path(root)
    current_now = time.time() if now is None else now
    try:
        result = lark_brain(stale_after=stale_after, now=current_now)
    except (OSError, subprocess.SubprocessError) as exc:
        disk_blocker = _check_lark_brain_disk()
        if disk_blocker:
            sig, msg = disk_blocker
            return Result(
                "failed",
                msg,
                [Issue(sig, msg)],
                {"requires_owner": True, "owner_reason": sig, "attempted_actions": ["已检查本地磁盘与目录权限"]},
            )
        return _heal_lark_brain_service(root, exc, stale_after=stale_after, now=now)
    if result.status == "ok":
        return result
    disk_blocker = _check_lark_brain_disk()
    if disk_blocker:
        sig, msg = disk_blocker
        return Result(
            "failed",
            msg,
            [Issue(sig, msg)],
            {
                **result.details,
                "requires_owner": True,
                "owner_reason": sig,
                "attempted_actions": ["已检查本地磁盘与目录权限"],
            },
        )
    auth_blocker = _check_lark_brain_auth()
    if auth_blocker:
        sig, msg, cmd = auth_blocker
        return Result(
            "failed",
            msg,
            [Issue(sig, msg, cmd)],
            {
                **result.details,
                "requires_owner": True,
                "owner_reason": sig,
                "attempted_actions": [f"已执行 lark-cli auth status --profile={LARK_BRAIN_PROFILE} 核验身份状态"],
            },
        )
    if _lark_brain_sync_active():
        return Result(
            "starting",
            "lark-brain 同步任务正在运行，等待水位更新。",
            details={
                **result.details,
                "sync_active": True,
                "attempted_actions": ["检测到 lark-brain 同步锁正在被活跃同步进程持有，等待本轮同步完成"],
            },
        )
    sources_to_sync = list(
        dict.fromkeys(
            [
                *(result.details.get("stale_sources") or ()),
                *(result.details.get("unknown_sources") or ()),
            ]
        )
    )
    labels = list(
        dict.fromkeys(LARK_BRAIN_SYNC_LABELS[src] for src in sources_to_sync if src in LARK_BRAIN_SYNC_LABELS)
    )
    if not labels:
        return result
    private = root / ".pika-feishu"
    private.mkdir(parents=True, mode=0o700, exist_ok=True)
    guard = private / "watchdog-lark-brain-heal.lock"
    flags = os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(guard, flags, 0o600), "wb") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return Result("starting", "另一个巡检进程正在触发 lark-brain 同步。")
        triggered = []
        attempted = []
        had_cooldown = False
        had_failure = False
        uid = os.getuid()
        for label in labels:
            short = label.removeprefix(f"{BRAIN_LABEL_PREFIX}.")
            cooldown_file = private / f"watchdog-lark-brain-{short}.ts"
            if _kickstart_cooldown_active(cooldown_file, current_now, LARK_BRAIN_SYNC_COOLDOWN):
                had_cooldown = True
                attempted.append(f"冷却期内已触发过 {label}，等待同步完成")
                continue
            _record_kickstart(cooldown_file, current_now)
            try:
                reply = run("launchctl", "kickstart", f"gui/{uid}/{label}")
            except (OSError, subprocess.SubprocessError) as exc:
                had_failure = True
                attempted.append(f"触发 {label} 失败（{type(exc).__name__}）")
                continue
            if reply.returncode == 0:
                triggered.append(label)
                attempted.append(f"已触发本地同步任务 {label}")
            else:
                had_failure = True
                attempted.append(f"触发 {label} 失败（exit={reply.returncode}）")
    if triggered:
        return Result(
            "starting",
            f"已触发 lark-brain 本地同步任务（{', '.join(triggered)}），等待同步更新。",
            details={**result.details, "triggered_labels": triggered, "attempted_actions": attempted},
        )
    details = {**result.details, "attempted_actions": attempted}
    if had_cooldown:
        details["heal_cooldown"] = True
    if had_failure:
        details["kickstart_failed"] = True
    return Result(result.status, result.summary, result.issues, details)


class OrcaError(Exception):
    pass


def orca(*args, local=False, timeout=ORCA_TIMEOUT):
    env = os.environ.copy()
    # A scheduled watchdog always inventories this machine's pairing store.
    for name in ("ORCA_ENVIRONMENT", "ORCA_PAIRING_CODE"):
        env.pop(name, None)
    full = [*args, "--json"]
    if local:
        full += ["--environment", "local"]
    attempts = ORCA_RETRY_ATTEMPTS if timeout <= ORCA_TIMEOUT else 1
    retry_timeout = min(ORCA_NODE_TIMEOUT, max(timeout, ORCA_TIMEOUT * 2))
    for attempt in range(attempts):
        current_timeout = timeout if attempt == 0 else retry_timeout
        try:
            reply = run("orca", *full, timeout=current_timeout, env=env)
            break
        except subprocess.TimeoutExpired:
            if attempt + 1 >= attempts:
                raise
            time.sleep(ORCA_RETRY_BACKOFF)
    data = json.loads(reply.stdout)
    if data.get("ok") is False:
        code = data.get("error", {}).get("code", "")
        raise OrcaError(code if re.fullmatch(r"[a-z_]{1,64}", code) else "command_error")
    if reply.returncode or not isinstance(data.get("result"), dict):
        raise ValueError("invalid Orca receipt")
    return data["result"]


def named_servers(entries):
    return {entry["name"].casefold(): entry["name"] for entry in entries if entry and entry.get("name")}


def remote_nodes():
    with ThreadPoolExecutor(max_workers=3) as pool:
        calls = {
            name: pool.submit(orca, *args)
            for name, args in {
                "bot list": ("bot", "list"),
                "worktree ps": ("worktree", "ps", "--limit", "1"),
                "environment list": ("environment", "list"),
            }.items()
        }
    reports = {}
    issues = []
    for name, call in calls.items():
        try:
            reports[name] = call.result()
        except PROBE_ERRORS as exc:
            issues.append(probe_issue(f"orca {name}", exc, f"orca {name} --json"))
    roster = reports.get("bot list", {})
    scope = reports.get("worktree ps", {}).get("hostScope") or {}
    environments = {entry["id"]: entry["name"] for entry in reports.get("environment list", {}).get("environments", [])}
    for entry in scope.get("omittedHostSelectors", []):
        selector = entry.get("selector") or ""
        if selector.startswith("--environment ") and entry["hostId"].startswith("runtime:"):
            environments.setdefault(unquote(entry["hostId"][8:]), selector[14:])
    unreachable = named_servers(roster.get("unreachable", []))
    reachable = named_servers(entry.get("server") for entry in roster.get("bots", []))

    def scope_servers(key):
        names = [environments.get(unquote(host[8:])) for host in scope.get(key, []) if host.startswith("runtime:")]
        return {name.casefold(): name for name in names if name}

    reachable.update(scope_servers("hostIds"))
    omitted = scope_servers("omittedHostIds")
    nodes = {**{name.casefold(): name for name in environments.values()}, **reachable, **omitted, **unreachable}
    statuses = {}
    commands = {}
    for key, name in sorted(nodes.items()):
        commands[name] = ["worktree", "ps", "--environment", name, "--limit", "1"]
        if key in reachable and key not in unreachable and key not in omitted:
            statuses[name] = "reachable"
        elif key not in reachable and key in unreachable:
            statuses[name] = "unreachable"
        else:
            statuses[name] = "unknown"

    # Old runtimes may not report host scope, and aggregate listings can time out.
    # A scoped request also resolves disagreement between the two listings.
    local_denied = any(issue.signature.endswith(":runtime_access_denied") for issue in issues)
    if not local_denied:
        with ThreadPoolExecutor(max_workers=4) as pool:
            probes = {
                name: pool.submit(orca, *commands[name], timeout=ORCA_NODE_TIMEOUT)
                for name, status in statuses.items()
                if status == "unknown"
            }
            for name, task in probes.items():
                try:
                    task.result()
                    statuses[name] = "reachable"
                except (OrcaError, subprocess.TimeoutExpired):
                    statuses[name] = "unreachable"
                except PROBE_ERRORS:
                    pass

    for name, status in statuses.items():
        if status == "reachable" or local_denied and status == "unknown":
            continue
        description = "不可达" if status == "unreachable" else "暂无法核实连通性"
        command = shlex.join(["orca", "worktree", "ps", "--environment", name, "--json"])
        issues.append(Issue(f"{status}:{name.casefold()}", f"Orca 节点 {name} {description}。", command))
    summary = "Orca 配对节点可达。" if nodes else "未发现 Orca 配对节点。"
    if issues:
        summary = "部分 Orca 节点或巡检命令需要检查。"
    return Result("failed" if issues else "ok", summary, issues, {"nodes": statuses})


def workers(stuck_after=STUCK_WORKER, now=None, stale_after=STALE_FAILURE):
    return inspect_workers(
        orca_fn=orca,
        timestamp_fn=timestamp,
        delivered_fn=is_worker_delivered_in_feishu,
        issue_cls=Issue,
        result_cls=Result,
        probe_errors=PROBE_ERRORS,
        timeout=ORCA_WORKERS_TIMEOUT,
        stuck_after=stuck_after,
        now=now,
        stale_after=stale_after,
    )


PROBE_ERRORS = (
    OSError,
    subprocess.SubprocessError,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
    IndexError,
    plistlib.InvalidFileException,
    OrcaError,
)


def probe_issue(name, exc, command=""):
    code = str(exc) if isinstance(exc, OrcaError) else type(exc).__name__
    return Issue(f"probe:{name}:{code}", f"{name} 巡检失败（{code}）。", command)


def _probe_feishu(route, proxy_url, timeout):
    env = net_resilience.build_outbound_env(os.environ, route=route, proxy_url=proxy_url)
    reply = run(
        "/usr/bin/curl",
        "-q",
        "--silent",
        "--head",
        "--output",
        "/dev/null",
        "--write-out",
        "%{http_code}",
        "--max-time",
        str(timeout),
        "--noproxy",
        "*" if route == "direct" else "",
        FEISHU_PROBE_URL,
        timeout=timeout,
        env=env,
    )
    if reply.returncode or not reply.stdout.isdecimal():
        return False
    status = int(reply.stdout)
    return 200 <= status < 500 and status != 407


def check_network_paths(*, proxy_probe=None, feishu_probe=None, timeout=NETWORK_PROBE_BUDGET):
    proxy_probe = proxy_probe or net_resilience.is_proxy_reachable
    feishu_probe = feishu_probe or _probe_feishu
    proxy_url = net_resilience.outbound_proxy_url()
    deadline = time.monotonic() + min(timeout, NETWORK_PROBE_BUDGET)
    reports = SimpleQueue()

    def probe_route(route):
        if route == "surge":
            try:
                reachable = proxy_probe(proxy_url, 0.4)
            except OSError:
                reachable = False
            reports.put(("surge_up", bool(reachable)))
            if not reachable:
                reports.put((route, (False, None)))
                return
        started = time.monotonic()
        remaining = deadline - started
        if remaining <= 0:
            reports.put((route, (False, None)))
            return
        try:
            ok = bool(feishu_probe(route, proxy_url, remaining))
        except (OSError, subprocess.SubprocessError):
            ok = False
        reports.put((route, (ok, round((time.monotonic() - started) * 1000, 1))))

    for route in ("direct", "surge"):
        Thread(target=probe_route, args=(route,), daemon=True).start()

    observed = {}
    while len(observed) < 3:
        try:
            name, value = reports.get(timeout=max(0, deadline - time.monotonic()))
        except Empty:
            break
        observed[name] = value
    surge_up = observed.get("surge_up", False)
    direct_ok, direct_ms = observed.get("direct", (False, None))
    surge_ok, surge_ms = observed.get("surge", (False, None))
    preferred = net_resilience.preferred_route(proxy_url) if surge_up else "direct"
    details = {
        "surge_up": surge_up,
        "direct_ok": direct_ok,
        "direct_ms": direct_ms,
        "surge_ok": surge_ok,
        "surge_ms": surge_ms,
        "preferred_route": preferred,
    }
    if direct_ok or surge_ok:
        return Result("ok", "飞书外网至少有一条路径可用。", details=details)
    surge_state = "端口可达，外网探测失败" if surge_up else "端口未连通"
    issue = Issue(NETWORK_OUTAGE_SIGNATURE, f"飞书外网直连失败，Surge {surge_state}。")
    return Result("failed", issue.message, [issue], details)


def inspect_all(root, heal=False):
    def inspect_bridge():
        try:
            allow_heal = heal and network_check.result().status == "ok"
        except PROBE_ERRORS:
            allow_heal = False
        return feishu_bridge(root, allow_heal)

    checks = {
        "feishu_bridge": inspect_bridge,
        "sentinel": lambda: heal_sentinel(root) if heal else sentinel(root),
        "orca_runtime": orca_runtime,
        "lark_brain": lambda: heal_lark_brain(root) if heal else lark_brain(),
        "remote_nodes": remote_nodes,
        "workers": workers,
    }
    with ThreadPoolExecutor(max_workers=len(checks) + 1) as pool:
        network_check = pool.submit(check_network_paths)
        pending = {"network_paths": network_check}
        pending.update({name: pool.submit(check) for name, check in checks.items()})
    results = {}
    for name, task in pending.items():
        try:
            results[name] = task.result()
        except PROBE_ERRORS as exc:
            issue = probe_issue(name, exc)
            results[name] = Result("failed", issue.message, [issue])
    return results


@contextmanager
def _state_db(path):
    path = Path(path)
    path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    os.close(fd)
    with closing(connect(path, timeout=5.0)) as db:
        db.execute("PRAGMA busy_timeout=5000")
        mode = (db.execute("PRAGMA journal_mode").fetchone() or ("",))[0]
        if str(mode).lower() != "wal":
            for attempt in range(5):
                try:
                    db.execute("PRAGMA journal_mode=WAL")
                    break
                except sqlite3.OperationalError as exc:
                    if "locked" not in str(exc).lower() or attempt == 4:
                        raise
                    time.sleep(0.05 * (attempt + 1))
        db.execute("PRAGMA synchronous=NORMAL")
        yield db


def is_transient_probe_signature(signature):
    if not isinstance(signature, str) or not signature.startswith("probe:"):
        return False
    return signature.rsplit(":", 1)[-1] in TRANSIENT_PROBE_CODES


def is_transient_bridge_signature(signature):
    return signature in (
        "no_ready",
        "stream_warning",
        "pump_stalled",
        "progress_stalled",
        "ws_stalled",
        "ws_reconnecting",
    ) or (isinstance(signature, str) and signature.startswith("no_ready:"))


def is_remote_node_transient_signature(check_name, signature):
    return remote_node_debounce.is_remote_node_transient(check_name, signature, is_transient_probe_signature)


def is_transient_alert_signature(check_name, signature):
    if is_transient_probe_signature(signature):
        return True
    if check_name == "feishu_bridge":
        return is_transient_bridge_signature(signature)
    if check_name == "sentinel":
        return signature in ("heartbeat_stale", "heartbeat_pid_mismatch", "no_heartbeat")
    if not isinstance(signature, str):
        return False
    if check_name == "remote_nodes":
        return signature.startswith(("unknown:", "unreachable:"))
    if check_name == "workers":
        return signature.startswith("unknown_time:")
    if check_name == "lark_brain":
        return signature == "service_unreachable" or signature.startswith("stale:")
    return False


def _alert_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS failures (
        check_name TEXT, signature TEXT, last_sent REAL, first_seen REAL NOT NULL DEFAULT 0,
        streak INTEGER NOT NULL DEFAULT 1,
        PRIMARY KEY (check_name, signature))""")
    db.execute("""CREATE TABLE IF NOT EXISTS recoveries (
        check_name TEXT, signature TEXT, recovered_at REAL NOT NULL DEFAULT 0,
        PRIMARY KEY (check_name, signature))""")
    db.execute("""CREATE TABLE IF NOT EXISTS observations (
        check_name TEXT PRIMARY KEY, observed_at REAL NOT NULL)""")
    for table, column, definition in (
        ("failures", "first_seen", "REAL NOT NULL DEFAULT 0"),
        ("failures", "streak", "INTEGER NOT NULL DEFAULT 1"),
        ("recoveries", "recovered_at", "REAL NOT NULL DEFAULT 0"),
    ):
        if column not in {row[1] for row in db.execute(f"PRAGMA table_info({table})")}:
            db.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


def _alert_signature(kind, name, signature, observed_at, generation, last_sent):
    return json.dumps(
        [kind, name, signature, observed_at, generation, last_sent], ensure_ascii=False, separators=(",", ":")
    )


class AlertState:
    """Store active failures and pending recoveries in one SQLite transaction."""

    def __init__(self, path, cooldown=COOLDOWN):
        self.path = path
        self.cooldown = cooldown

    def update(self, results, *, emit=False, commit=True, readonly=False, now=None, observed_at=None):
        now = time.time() if now is None else now
        observed_at = now if observed_at is None else observed_at
        if readonly:
            if __package__:
                from .patrol_engine import sqlite_snapshot
            else:
                from patrol_engine import sqlite_snapshot
            connection = sqlite_snapshot(self.path)
        else:
            connection = nullcontext(self.path) if isinstance(self.path, sqlite3.Connection) else _state_db(self.path)
        with connection as db, db:
            db.execute("BEGIN IMMEDIATE")
            _alert_schema(db)
            alerts = []
            for name, result in results.items():
                latest = db.execute("SELECT observed_at FROM observations WHERE check_name=?", (name,)).fetchone()
                if latest and observed_at < latest[0]:
                    continue
                db.execute("INSERT OR REPLACE INTO observations VALUES (?, ?)", (name, observed_at))
                if result.status == "starting":
                    continue
                active = {issue.signature: issue for issue in result.issues}
                previous = {
                    signature: (sent, first_seen, streak)
                    for signature, sent, first_seen, streak in db.execute(
                        "SELECT signature, last_sent, first_seen, streak FROM failures WHERE check_name=?", (name,)
                    )
                }
                # Probe errors cannot establish that an earlier specific failure recovered.
                unverified = any(signature.startswith("probe:") for signature in active)
                for signature, (sent, _, _) in previous.items():
                    if signature in active or unverified:
                        continue
                    db.execute("DELETE FROM failures WHERE check_name=? AND signature=?", (name, signature))
                    if sent is not None:
                        db.execute("INSERT OR IGNORE INTO recoveries VALUES (?, ?, ?)", (name, signature, observed_at))
                for signature, issue in active.items():
                    if signature in previous:
                        sent, first_seen, prev_streak = previous[signature]
                        streak = max(1, int(prev_streak or 0)) + 1
                        first_seen = first_seen or observed_at
                        db.execute(
                            "UPDATE failures SET streak=?, first_seen=? WHERE check_name=? AND signature=?",
                            (streak, first_seen, name, signature),
                        )
                    else:
                        sent, first_seen, streak = None, observed_at, 1
                        db.execute(
                            "INSERT OR IGNORE INTO failures (check_name, signature, last_sent, first_seen, streak) "
                            "VALUES (?, ?, NULL, ?, ?)",
                            (name, signature, first_seen, streak),
                        )
                    db.execute("DELETE FROM recoveries WHERE check_name=? AND signature=?", (name, signature))
                    req_streak, min_dur = remote_node_debounce.policy_for(
                        name,
                        signature,
                        default_streak=2,
                        is_transient_fn=is_transient_alert_signature,
                        is_transient_probe_fn=is_transient_probe_signature,
                    )
                    suppressed, elapsed = remote_node_debounce.should_suppress(
                        streak, first_seen, now, req_streak, min_dur
                    )
                    if suppressed:
                        if is_remote_node_transient_signature(name, signature):
                            remote_node_debounce.log_suppressed(signature, streak, req_streak, elapsed, min_dur)
                            if not readonly and isinstance(self.path, Path):
                                WatchdogLog(self.path.parent).emit(
                                    "remote_nodes_debounced",
                                    level="INFO",
                                    outcome="debounced",
                                    inputs={"error_type": signature, "count": streak},
                                )
                        continue
                    if emit and (sent is None or now - sent >= self.cooldown):
                        if commit:
                            db.execute(
                                "UPDATE failures SET last_sent=? WHERE check_name=? AND signature=?",
                                (now, name, signature),
                            )
                        alert = {"kind": "failure", "check_name": name, **asdict(issue)}
                        if not commit:
                            alert["ack_signature"] = _alert_signature(
                                "failure", name, signature, observed_at, first_seen, sent
                            )
                        alerts.append(alert)
            if emit:
                for name, signature, recovered_at in db.execute(
                    "SELECT check_name, signature, recovered_at FROM recoveries ORDER BY 1, 2"
                ):
                    alert = {
                        "kind": "recovery",
                        "check_name": name,
                        "signature": signature,
                        "message": f"{name} 已恢复（{signature}）。",
                        "command": "",
                    }
                    if not commit:
                        alert["ack_signature"] = _alert_signature(
                            "recovery", name, signature, observed_at, recovered_at, None
                        )
                    alerts.append(alert)
                if commit:
                    db.execute("DELETE FROM recoveries")
        return alerts


def format_alert(results, db, *, commit=True, record=False, now=None, observed_at=None):
    """Return formatted alert rows. A preview can optionally record observations."""
    state = db if isinstance(db, AlertState) else AlertState(db)
    return state.update(
        results, emit=True, commit=commit, readonly=not (commit or record), now=now, observed_at=observed_at
    )


def ack_alerts(db, signatures, *, now=None):
    """Acknowledge only the specific alert occurrences and cooldowns delivered."""
    now = time.time() if now is None else now
    if isinstance(db, AlertState):
        db = db.path
    connection = nullcontext(db) if isinstance(db, sqlite3.Connection) else _state_db(db)
    confirmed = 0
    receipts = [json.loads(signature) for signature in signatures]
    if any(not isinstance(row, list) or len(row) != 6 for row in receipts):
        raise ValueError("无效的告警确认标识")
    with connection as db, db:
        db.execute("BEGIN IMMEDIATE")
        _alert_schema(db)
        for kind, name, signature, observed_at, generation, prior_sent in receipts:
            key = (name, signature)
            latest = db.execute("SELECT observed_at FROM observations WHERE check_name=?", (name,)).fetchone()
            active = db.execute(
                "SELECT first_seen, last_sent FROM failures WHERE check_name=? AND signature=?", key
            ).fetchone()
            recent_observation = latest and latest[0] >= observed_at
            if kind == "failure":
                if active is None and not recent_observation:
                    # A standalone read-only peek can precede the first stored observation.
                    db.execute(
                        "INSERT INTO failures (check_name, signature, last_sent, first_seen, streak) "
                        "VALUES (?, ?, ?, ?, 1)",
                        (*key, now, generation),
                    )
                    db.execute("DELETE FROM recoveries WHERE check_name=? AND signature=?", key)
                elif active is not None and active == (generation, prior_sent):
                    db.execute("UPDATE failures SET last_sent=? WHERE check_name=? AND signature=?", (now, *key))
                else:
                    continue
            elif kind == "recovery":
                deleted = db.execute(
                    "DELETE FROM recoveries WHERE check_name=? AND signature=? AND recovered_at=?", (*key, generation)
                ).rowcount
                if not deleted:
                    if not active or recent_observation or active[0] > generation or active[1] is None:
                        continue
                    db.execute("DELETE FROM failures WHERE check_name=? AND signature=?", key)
            else:
                raise ValueError("未知告警确认类型")
            # Observations are per check, and a single preview can ACK several signatures.
            confirmed += 1
    return confirmed


def ack_command(db, alerts):
    return shlex.join(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "ack-alerts",
            "--state-db",
            str(Path(db).absolute()),
            "--",
            *(row["ack_signature"] for row in alerts),
        ]
    )


def render_plist(root=ROOT):
    root = Path(root).resolve()
    log = str(root / ".pika-feishu/watchdog.log")
    return plistlib.dumps(
        {
            "Label": WATCHDOG_LABEL,
            "ProgramArguments": ["/usr/bin/python3", "-B", str(root / "tools/health_watchdog.py"), "check", "--heal"],
            "WorkingDirectory": str(root),
            "EnvironmentVariables": {
                "PATH": "/Applications/Orca.app/Contents/Resources/bin:/opt/homebrew/bin:/usr/local/bin:"
                "/usr/bin:/bin:/usr/sbin:/sbin",
            },
            "StartInterval": WATCHDOG_INTERVAL,
            "RunAtLoad": True,
            "Umask": 0o077,
            "StandardOutPath": log,
            "StandardErrorPath": log,
        }
    ).decode("utf-8")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="format-alert --peek 预览待发告警。收到飞书回执后调用 ack-alerts。",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("check", "inspect", "heal", "render-plist", "format-alert", "ack-alerts"):
        command = commands.add_parser(name)
        command.add_argument("--root", type=Path, default=ROOT, help="部署中的 Pika 根目录")
        if name == "render-plist":
            continue
        command.add_argument("--json", action="store_true")
        command.add_argument("--state-db", type=Path)
        if name == "ack-alerts":
            command.add_argument("signatures", nargs="+")
        elif name in ("check", "format-alert"):
            command.add_argument("--heal", action="store_true", help="复核并恢复停摆的飞书监听或本地哨兵")
        if name == "format-alert":
            command.add_argument("--peek", action="store_true", help="只读预览告警与确认标识")
    args = parser.parse_args(argv)
    if args.command == "render-plist":
        print(render_plist(args.root), end="")
        return
    state_path = args.state_db or args.root / ".pika-feishu/watchdog_state.sqlite"
    try:
        if args.command == "ack-alerts":
            confirmed = ack_alerts(state_path, args.signatures)
            print(json.dumps({"confirmed": confirmed}) if args.json else f"已确认 {confirmed} 条告警")
            return
        emit = args.command == "format-alert"
        observed_at = time.time()
        healing = args.command == "heal" or (getattr(args, "heal", False) and not getattr(args, "peek", False))
        results = inspect_all(args.root.resolve(), healing)
        if emit:
            alerts = format_alert(results, state_path, commit=not args.peek, observed_at=observed_at)
        elif args.command != "inspect":
            AlertState(state_path).update(results, observed_at=observed_at)
    except (OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(2, f"巡检状态或告警确认不可用（{type(exc).__name__}）。\n")
    if emit:
        if args.json:
            print(json.dumps(alerts, ensure_ascii=False))
        else:
            for alert in alerts:
                suffix = f" 排查命令 `{alert['command']}`" if alert["command"] else ""
                print(f"- {alert['message']}{suffix}")
            if args.peek and alerts:
                print(ack_command(state_path, alerts))
    elif args.json:
        print(json.dumps({name: asdict(result) for name, result in results.items()}, ensure_ascii=False))
    else:
        for name, result in results.items():
            print(f"{name}  {result.status}  {result.summary}")
            for issue in result.issues:
                if issue.message != result.summary or issue.command:
                    print(f"  {issue.message} {issue.command}".rstrip())


if __name__ == "__main__":
    main()
