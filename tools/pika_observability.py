"""Structured Pika logs. Callers supply event names and opaque correlation IDs."""

from collections import OrderedDict, deque
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
import errno
import fcntl
import json
import math
import os
from pathlib import Path
import re
import stat
import sys
import threading
import time
import uuid
import warnings


if __package__:
    from . import private_config
else:
    import private_config


PRIVATE = private_config.HOME / ".pika-feishu"
MAX_LOG_BYTES = 5 * 1024 * 1024
TOTAL_LOG_BYTES = 64 * 1024 * 1024
ARCHIVES = 2
LOCK_WAIT_SECONDS = 0.1
LATENCY_BUCKETS_MS = (5, 20, 50, 100, 250, 500, 1000, 2500, 5000, 15000, 30000)
LEGACY_LOGS = ("listener.log", "sentinel.log", "watchdog.log", "creation.log")
STRUCTURED_SERVICES = frozenset(
    {
        "bridge",
        "bridge-progress",
        "card-callbacks",
        "hygiene",
        "orca-telemetry",
        "sentinel",
        "watchdog",
    }
)
STRUCTURED_LOGS = frozenset(f"{service}.jsonl" for service in STRUCTURED_SERVICES)
CORRELATION_FIELDS = ("trace_id", "span_id", "parent_span_id", "event_id", "message_id", "ticket", "dispatch_id")
_SAFE_COUNTS = frozenset(
    {
        "attempt",
        "count",
        "bytes",
        "items",
        "attachments",
        "status_code",
        "retry",
        "wal_bytes",
        "mx_frame",
        "backfilled",
        "busy",
        "elapsed_ms",
        "truncated",
    }
)
_SAFE_LABELS = frozenset({"error_type", "database", "phase", "operation", "reason", "diagnostic", "color"})
_INPUT_KINDS = {
    "message_type": frozenset(
        {"text", "post", "image", "file", "audio", "media", "interactive", "sticker", "share_chat", "share_user"}
    ),
}
_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})
_LABEL = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:/-]{0,127}\Z")
_SECRET = re.compile(
    r"(?i)(?:^|[^A-Za-z0-9])(?:sk-|gh[pousr]_|github_pat_|xox[baprs]-|cli_[a-z0-9]{16}|"
    r"Bearer[/_.:-]|(?:token|secret|password|authorization|api[_-]?key)[=:/_-]|"
    r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]+\.)"
)
_ARCHIVE_SUFFIX = re.compile(r"\.([1-9]\d*)\Z")
_CONTEXT = ContextVar("pika_span", default=None)
_TICKET_TRACES, _TICKET_TRACE_LOCK = OrderedDict(), threading.Lock()
_READ_FLAGS, _WRITE_FLAGS = os.O_NOFOLLOW | os.O_NONBLOCK | os.O_RDONLY, os.O_NOFOLLOW | os.O_NONBLOCK | os.O_RDWR


def safe_label(value):
    return value if type(value) is str and _LABEL.fullmatch(value) and not _SECRET.search(value) else None


def remember_ticket_trace(ticket, trace_id):
    """Associate a sanitized ticket with its trace_id for cross-thread log correlation."""
    st, sr = safe_label(ticket), safe_label(trace_id)
    if not st or not sr:
        return None
    with _TICKET_TRACE_LOCK:
        _TICKET_TRACES[st] = sr
        _TICKET_TRACES.move_to_end(st)
        if len(_TICKET_TRACES) > 1024:
            _TICKET_TRACES.popitem(last=False)
    return sr


def lookup_ticket_trace(ticket):
    """Return the remembered trace_id for a ticket, or None."""
    st = safe_label(ticket)
    if not st:
        return None
    with _TICKET_TRACE_LOCK:
        if (sr := _TICKET_TRACES.get(st)) is not None:
            _TICKET_TRACES.move_to_end(st)
        return sr


def current_trace_id():
    """Return the active span trace_id, if any."""
    cur = _CONTEXT.get()
    return cur.get("trace_id") if isinstance(cur, dict) else None


def bind_context(**correlation):
    """Bind sanitized correlation fields onto the active span context."""
    cur = _CONTEXT.get()
    if not isinstance(cur, dict):
        return {}
    updated = {**cur, **{k: v for k in CORRELATION_FIELDS if (v := safe_label(correlation.get(k)))}}
    _CONTEXT.set(updated)
    if updated.get("ticket") and updated.get("trace_id"):
        remember_ticket_trace(updated["ticket"], updated["trace_id"])
    return dict(updated)


def safe_summary(inputs):
    """Project caller input onto scalar operational metadata without inspecting payloads."""
    if type(inputs) is not dict:
        return {}
    result = {}
    for key in _SAFE_COUNTS:
        value = inputs.get(key)
        if type(value) is bool or (type(value) is int and abs(value) <= 2**63 - 1):
            result[key] = value
        elif type(value) is float and math.isfinite(value) and abs(value) <= 2**63 - 1:
            result[key] = value
    for key in _SAFE_LABELS:
        if value := safe_label(inputs.get(key)):
            if "/" not in value and (key != "database" or value.endswith(".sqlite")):
                result[key] = value
    for key, choices in _INPUT_KINDS.items():
        value = inputs.get(key)
        if type(value) is str and value in choices:
            result[key] = value
    return result


def format_json(record):
    """Serialize a sanitized observability record as one JSONL line."""
    return json.dumps(record, ensure_ascii=True, allow_nan=False, separators=(",", ":"))


def format_human(record):
    """Render a sanitized observability record for terminal output."""
    prefix = "{ts} {level} {service} {event} {outcome}".format_map(record)
    fields = ("pid", "thread", "src", *CORRELATION_FIELDS, "duration_ms", "summary")
    return " ".join([prefix] + [f"{key}={format_json(record[key])}" for key in fields if record.get(key) is not None])


class LatencyHistogram:
    """Cumulative millisecond bucket counts with an explicit +Inf bucket."""

    def __init__(self):
        self._counts = [0] * (len(LATENCY_BUCKETS_MS) + 1)
        self._lock = threading.Lock()

    def observe(self, duration_ms):
        if not math.isfinite(duration_ms) or duration_ms < 0:
            raise ValueError("duration must be finite and nonnegative")
        with self._lock:
            for i, bound in enumerate(LATENCY_BUCKETS_MS):
                if duration_ms <= bound:
                    self._counts[i] += 1
            self._counts[-1] += 1

    def snapshot(self):
        with self._lock:
            return dict(zip(map(str, (*LATENCY_BUCKETS_MS, "+Inf")), self._counts))


@contextmanager
def regular_file(path, flags=_READ_FLAGS, *, mode="rb"):
    fd = os.open(path, flags, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or (flags & os.O_RDWR and info.st_nlink != 1):
            raise OSError(errno.EINVAL, "expected a regular log file")
        with os.fdopen(fd, mode, closefd=False) as stream:
            yield stream
    finally:
        os.close(fd)


@contextmanager
def log_lock(root):
    """Serialize budget management and cooperative appenders across processes."""
    if not stat.S_ISDIR(root.lstat().st_mode):
        raise OSError(errno.ENOTDIR, "expected a log directory")
    deadline = time.monotonic() + LOCK_WAIT_SECONDS
    with regular_file(root / ".pika-log.lock", _WRITE_FLAGS | os.O_CREAT) as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.001)
        yield


def is_managed_log(name, *, auth=False):
    base = _ARCHIVE_SUFFIX.sub("", name)
    if auth:
        return base.startswith("auth-")
    return base in LEGACY_LOGS or base in STRUCTURED_LOGS


def managed_logs(root):
    """Yield active and archived logs, excluding symlinks and special files."""
    for directory, auth in ((root, False), (root / "logs", True)):
        if auth:
            try:
                if not stat.S_ISDIR(directory.lstat().st_mode):
                    continue
            except FileNotFoundError:
                continue
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    if is_managed_log(entry.name, auth=auth):
                        try:
                            info = entry.stat(follow_symlinks=False)
                        except FileNotFoundError:
                            continue
                        if stat.S_ISREG(info.st_mode):
                            yield Path(entry.path), info
        except FileNotFoundError:
            continue


def archive_number(path):
    match = _ARCHIVE_SUFFIX.search(path.name)
    return int(match[1]) if match else 0


def prune_log_budget(root, *, cap=TOTAL_LOG_BYTES, incoming=0, trim_active=False, dry_run=False):
    """Remove oldest archives first. Call under log_lock for a live pass."""
    files = list(managed_logs(root))
    used = sum(info.st_size for _, info in files) + incoming
    pruned = {}
    files.sort(key=lambda item: (not archive_number(item[0]), item[1].st_mtime_ns, item[0]))
    for path, info in files:
        version = archive_number(path)
        if used <= cap and version <= ARCHIVES:
            continue
        if version:
            if not dry_run:
                path.unlink(missing_ok=True)
            removed = info.st_size
        elif trim_active:
            removed = info.st_size
            if not dry_run:
                with regular_file(path, _WRITE_FLAGS) as stream:
                    fd = stream.fileno()
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    current = os.fstat(fd)
                    removed = current.st_size
                    os.ftruncate(fd, 0)
        else:
            continue
        used -= removed
        pruned[str(path.relative_to(root))] = removed
    return used <= cap, pruned


def advance_archives(path):
    older = path.with_name(f"{path.name}.1")
    try:
        os.replace(older, path.with_name(f"{path.name}.2"))
    except FileNotFoundError:
        return


class Observability:
    """Write per-service JSONL with bounded, in-memory fallback during I/O failures."""

    def __init__(
        self,
        service,
        *,
        private_dir=PRIVATE,
        max_log_bytes=MAX_LOG_BYTES,
        total_log_bytes=TOTAL_LOG_BYTES,
        fallback_records=32,
    ):
        if not isinstance(service, str) or service not in STRUCTURED_SERVICES:
            raise ValueError("service must be a registered observability service")
        if not 0 < max_log_bytes <= MAX_LOG_BYTES or not 0 < total_log_bytes <= TOTAL_LOG_BYTES:
            raise ValueError("log limits must fit the runtime caps")
        if not 0 <= fallback_records <= 32:
            raise ValueError("fallback must hold at most 32 records")
        self.service = service
        self.root = Path(private_dir)
        self.path = self.root / f"{service}.jsonl"
        self.max_log_bytes = max_log_bytes
        self.total_log_bytes = total_log_bytes
        self.fallback = deque(maxlen=fallback_records)
        self.histogram = LatencyHistogram()

    def _append(self, line):
        if len(line) > min(self.max_log_bytes, self.total_log_bytes):
            return False
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with log_lock(self.root):
            try:
                info = self.path.lstat()
            except FileNotFoundError:
                size = 0
            else:
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    return False
                size = info.st_size
            if size and size + len(line) > self.max_log_bytes:
                if size > self.max_log_bytes:
                    with regular_file(self.path, _WRITE_FLAGS) as active:
                        os.ftruncate(active.fileno(), 0)
                else:
                    advance_archives(self.path)
                    os.replace(self.path, self.path.with_name(f"{self.path.name}.1"))
            fits, _ = prune_log_budget(self.root, cap=self.total_log_bytes, incoming=len(line))
            if not fits:
                return False
            with regular_file(self.path, _WRITE_FLAGS | os.O_CREAT | os.O_APPEND) as stream:
                fd = stream.fileno()
                size = os.fstat(fd).st_size
                written = os.write(fd, line)
                if written != len(line):
                    os.ftruncate(fd, size)
                    return False
        return True

    def emit(self, event, *, level="INFO", outcome="ok", inputs=None, duration_ms=None, src=None, **correlation):
        level = level.upper() if type(level) is str else ""
        if src is None:
            caller = sys._getframe(1)
            src = f"{os.path.basename(caller.f_code.co_filename)}:{caller.f_lineno}"
        inherited = _CONTEXT.get() or {}
        resolved = {key: safe_label(correlation.get(key, inherited.get(key))) for key in CORRELATION_FIELDS}
        if resolved.get("trace_id") is None and resolved.get("ticket"):
            resolved["trace_id"] = lookup_ticket_trace(resolved["ticket"])
        elif resolved.get("trace_id") and resolved.get("ticket"):
            remember_ticket_trace(resolved["ticket"], resolved["trace_id"])
        record = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": level if level in _LEVELS else "INFO",
            "service": self.service,
            "event": safe_label(event) or "redacted",
            "outcome": safe_label(outcome) or "redacted",
            "pid": os.getpid(),
            "thread": threading.get_ident(),
            "src": _safe_source(src),
            **resolved,
            "duration_ms": None,
            "summary": safe_summary(inputs),
        }
        if duration_ms is not None:
            self.histogram.observe(duration_ms)
            record["duration_ms"] = round(duration_ms, 3)
        encoded = format_json(record)
        try:
            saved = self._append((encoded + "\n").encode("utf-8"))
        except OSError:
            saved = False
        if not saved:
            self.fallback.append(encoded)
        return record

    @contextmanager
    def span(self, event, *, trace_id=None, parent_span_id=None, inputs=None, **correlation):
        caller = sys._getframe(2)
        source = f"{os.path.basename(caller.f_code.co_filename)}:{caller.f_lineno}"
        parent = _CONTEXT.get() or {}
        context = {key: safe_label(correlation.get(key, parent.get(key))) for key in CORRELATION_FIELDS}
        context.update(
            trace_id=safe_label(trace_id) or parent.get("trace_id") or uuid.uuid4().hex,
            span_id=uuid.uuid4().hex[:16],
            parent_span_id=safe_label(parent_span_id) or parent.get("span_id"),
        )
        if context.get("ticket") and context.get("trace_id"):
            remember_ticket_trace(context["ticket"], context["trace_id"])
        token = _CONTEXT.set(context)
        started, failed, emit_inputs = time.monotonic_ns(), False, inputs
        try:
            yield dict(context)
        except BaseException as exc:
            failed = True
            emit_inputs = {**(inputs if isinstance(inputs, dict) else {})}
            emit_inputs.setdefault("error_type", type(exc).__name__)
            if isinstance(exc, OSError) and exc.errno:
                emit_inputs.setdefault("reason", errno.errorcode.get(exc.errno, f"errno_{exc.errno}"))
            if diag := getattr(exc, "diagnostic", None):
                emit_inputs.setdefault("diagnostic", diag)
            if type(status := getattr(exc, "status_code", None)) is int:
                emit_inputs.setdefault("status_code", status)
            raise
        finally:
            try:
                self.emit(
                    event,
                    level="ERROR" if failed else "INFO",
                    outcome="error" if failed else "ok",
                    src=source,
                    inputs=emit_inputs,
                    duration_ms=(time.monotonic_ns() - started) / 1_000_000,
                )
            finally:
                _CONTEXT.reset(token)


def _safe_source(src):
    if type(src) is str:
        name, sep, line = src.rpartition(":")
        if sep and line.isascii() and line.isdecimal() and len(line) <= 9:
            if label := safe_label(os.path.basename(name)):
                return f"{label}:{line}"
    return "unknown:0"


def install_exception_hooks(logger, *, loop=None):
    """Capture uncaught thread and event-loop exceptions without their raw messages."""
    import asyncio

    if loop is None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
    previous_thread = threading.excepthook
    previous_loop = loop.get_exception_handler() if loop is not None else None

    def report(event, error_type, traceback):
        source = "unknown:0"
        while traceback is not None:
            source = f"{traceback.tb_frame.f_code.co_filename}:{traceback.tb_lineno}"
            traceback = traceback.tb_next
        logger.emit(event, level="ERROR", outcome="error", src=source, inputs={"error_type": error_type.__name__})

    def thread_hook(args):
        if args.exc_type is not SystemExit:
            report("thread.exception", args.exc_type, args.exc_traceback)

    def asyncio_hook(_loop, context):
        error = context.get("exception")
        report("asyncio.exception", type(error), getattr(error, "__traceback__", None))

    threading.excepthook = thread_hook
    if loop is not None:
        loop.set_exception_handler(asyncio_hook)

    def restore():
        if threading.excepthook is thread_hook:
            threading.excepthook = previous_thread
        if loop is not None and loop.get_exception_handler() is asyncio_hook:
            loop.set_exception_handler(previous_loop)

    return restore


def install_lark_warning_deduplicator():
    """Deduplicate this SDK warning across source locations and preserve other warning behavior."""
    previous = warnings.showwarning
    lock = threading.Lock()
    seen = False

    def showwarning(message, category, filename, lineno, file=None, line=None):
        nonlocal seen
        if (
            issubclass(category, UserWarning)
            and "lark_oapi" in Path(filename).parts
            and str(message).startswith("pkg_resources is deprecated as an API")
        ):
            with lock:
                if seen:
                    return
                seen = True
        previous(message, category, filename, lineno, file, line)

    warnings.showwarning = showwarning

    def restore():
        if warnings.showwarning is showwarning:
            warnings.showwarning = previous

    return restore
