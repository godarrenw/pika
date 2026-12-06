#!/usr/bin/env python3
"""Read local Pika logs and status snapshots. Output is JSON on stdout."""

import sys

if __name__ == "__main__":
    sys.dont_write_bytecode = True

import argparse
from collections import Counter
from datetime import datetime, timezone
import heapq
import json
import math
import os
from pathlib import Path
import re
import stat
import time

if __package__:
    from . import pika_observability as obs
else:
    import pika_observability as obs


MAX_SECONDS = 8
MAX_FILES = 256
MAX_LINE_BYTES = 16 * 1024
MAX_STATUS_BYTES = 256 * 1024
MAX_RESULTS = 200
_LOG = re.compile(r"(?:\.jsonl|\.log)(?:\.\d+)?\Z")
_STATUS = re.compile(r"(?:^|[._-])(?:status|health|heartbeat)(?:[._-]|$)")
_INTERVAL = re.compile(r"([1-9][0-9]{0,7})([smhd])\Z")
_LEGACY_TIMESTAMP = re.compile(
    r"^\[?(\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d"
    r"(?:[.,]\d{1,6})?(?:Z|[+-]\d\d:?\d\d)?)"
)
_ID_ALIASES = {
    "trace_id": ("trace_id", "traceId"),
    "span_id": ("span_id", "spanId"),
    "parent_span_id": ("parent_span_id", "parentSpanId"),
    "event_id": ("event_id", "eventId"),
    "message_id": ("message_id", "messageId", "mid"),
    "ticket": ("ticket", "ticket_id", "ticketId"),
    "dispatch_id": ("dispatch_id", "dispatchId"),
}
_LEGACY_FIELDS = re.compile(
    r"""(?:^|[\s\[{,])["']?("""
    + "|".join(alias for names in _ID_ALIASES.values() for alias in names)
    + r"""|level|event|outcome)["']?\s*[:=]\s*["']?([A-Za-z0-9_][A-Za-z0-9_.:/-]{0,127})(?=$|[\s"'\]},])"""
)
_LEGACY_PAYLOAD = re.compile(
    r"""(?i)(?:^|[\s\[{,])["']?(?:message|body|payload|content|text|token|secret|authorization|password)["']?\s*[:=]"""
)
_LEGACY_LEVEL = re.compile(r"\b(DEBUG|INFO|WARNING|ERROR|CRITICAL)\b")
_STATUS_NUMBERS = (
    "pid",
    "updated_at",
    "heartbeat_ts",
    "pump_heartbeat_ts",
    "progress_heartbeat_ts",
    "last_event_ts",
    "ws_heartbeat_ts",
    "last_scan_ok",
    "scan_ms",
    "ready",
    "ok",
    "busy",
    "count",
)
_STATUS_LABELS = ("state", "status", "event_transport", "service", "level", "outcome", "event")
_STATUS_LISTS = ("ready_keys", "warnings")
_CONTAINERS = frozenset(
    {
        "summary",
        "context",
        "correlation",
        "status",
        "checks",
        "workers",
        "records",
        "events",
        "services",
        "tickets",
        "dispatches",
        "data",
        "details",
    }
)


def _timestamp(value):
    if type(value) in (int, float):
        if abs(value) < 10**15:
            stamp = value / 1000 if abs(value) >= 10**11 else value
            return stamp if math.isfinite(stamp) else None
    if type(value) is str and len(value) <= 40:
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except (ValueError, OverflowError, OSError):
            return None
    return None


def _utc(stamp):
    try:
        return datetime.fromtimestamp(stamp, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    except (ValueError, OverflowError, OSError):
        return None


def _ids(data):
    result = {}
    for field, aliases in _ID_ALIASES.items():
        for alias in aliases:
            value = data.get(alias)
            if field == "ticket" and type(value) is int and abs(value) < 10**20:
                value = str(value)
            if value := obs.safe_label(value):
                result[field] = value
                break
    return result


def _level(data):
    level = data.get("level")
    if type(level) is str and level.upper() in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        return level.upper()
    return "UNKNOWN"


def _record(data, source, stamp):
    fields = _ids(data)
    for key in ("summary", "context", "correlation"):
        nested = data.get(key)
        if isinstance(nested, dict):
            for name, value in _ids(nested).items():
                fields.setdefault(name, value)
    if stamp is not None and (ts := _utc(stamp)) is not None:
        fields["ts"] = ts
    for field in ("event", "outcome", "service"):
        if value := obs.safe_label(data.get(field)):
            fields[field] = value
    if (level := _level(data)) != "UNKNOWN":
        fields["level"] = level
    for field in ("pid", "thread", "duration_ms"):
        value = data.get(field)
        if type(value) in (int, float) and abs(value) <= 2**63 - 1:
            fields[field] = value
    src = obs._safe_source(data.get("src"))
    if src != "unknown:0":
        fields["src"] = src
    if summary := obs.safe_summary(data.get("summary")):
        fields["summary"] = summary
    return {"file": source, **fields}


def _log_data(raw):
    if raw.lstrip().startswith(b"{"):
        try:
            data = json.loads(raw)
        except (ValueError, RecursionError):
            return None
        if isinstance(data, dict):
            return data
        return None
    line = raw.decode("utf-8", errors="replace")
    if payload := _LEGACY_PAYLOAD.search(line):
        line = line[: payload.start()]
    timestamp = _LEGACY_TIMESTAMP.match(line)
    data = dict(_LEGACY_FIELDS.findall(line))
    if not timestamp and not data:
        return None
    if timestamp:
        data["ts"] = timestamp[1].replace(",", ".")
        if "level" not in data and (level := _LEGACY_LEVEL.search(line, timestamp.end(), timestamp.end() + 24)):
            data["level"] = level[1]
    return data


def _status_records(data, source, *, depth=0):
    if depth > 8:
        return
    if isinstance(data, list):
        for value in data:
            yield from _status_records(value, source, depth=depth + 1)
    elif isinstance(data, dict):
        stamp = next(
            (
                stamp
                for key in (
                    "ts",
                    "timestamp",
                    "updated_at",
                    "heartbeat_ts",
                    "pump_heartbeat_ts",
                    "progress_heartbeat_ts",
                    "last_event_ts",
                )
                if (stamp := _timestamp(data.get(key))) is not None
            ),
            None,
        )
        result = _ids(data)
        for key in _STATUS_LABELS:
            if value := obs.safe_label(data.get(key)):
                result[key] = value
        for key in _STATUS_NUMBERS:
            value = data.get(key)
            if type(value) in (bool, int, float) and abs(value) <= 2**63 - 1:
                result[key] = value
        for key in _STATUS_LISTS:
            if isinstance(values := data.get(key), list):
                result[key] = [label for value in values[:32] if (label := obs.safe_label(value))]
        if stamp is not None and (ts := _utc(stamp)) is not None:
            result["ts"] = ts
        if result:
            yield stamp, {"file": source, **result}
        for key in _CONTAINERS:
            nested = data.get(key)
            if isinstance(nested, dict):
                yield from _status_records(nested, source, depth=depth + 1)
                # Status collections may be keyed by service or dispatch identifier.
                for name, value in nested.items():
                    if name not in _CONTAINERS and isinstance(value, (dict, list)):
                        yield from _status_records(value, source, depth=depth + 1)
            elif isinstance(nested, list):
                yield from _status_records(nested, source, depth=depth + 1)


class Scan:
    def __init__(self, root):
        self.root = Path(root)
        self.deadline = time.monotonic() + MAX_SECONDS
        self.incomplete = set()
        self.files = self._discover()

    def expired(self):
        if time.monotonic() < self.deadline:
            return False
        self.incomplete.add("deadline")
        return True

    def _discover(self):
        files = []
        for directory in (self.root, self.root / "logs"):
            try:
                if not stat.S_ISDIR(directory.lstat().st_mode):
                    break
                with os.scandir(directory) as entries:
                    for entry in entries:
                        if self.expired():
                            return files
                        name = entry.name
                        status = name.endswith(".heartbeat") or (
                            name.endswith(".json") and bool(_STATUS.search(name[:-5]))
                        )
                        auth = directory != self.root and name.startswith("auth-")
                        if (
                            (status or auth or _LOG.search(name))
                            and obs.safe_label(name)
                            and entry.is_file(follow_symlinks=False)
                        ):
                            if len(files) >= MAX_FILES:
                                self.incomplete.add("file_limit")
                                return files
                            files.append((Path(entry.path), entry.stat(follow_symlinks=False), status))
            except FileNotFoundError:
                continue
            except OSError:
                self.incomplete.add("unreadable_directory")
        return files

    def records(self, *, log_needles=()):
        remaining = obs.TOTAL_LOG_BYTES
        # Emitted IDs are ASCII. A backslash may encode one in an older log.
        wanted = (
            re.compile(b"|".join(re.escape(value.encode("ascii")) for value in log_needles)) if log_needles else None
        )
        for path, _, status in sorted(self.files, key=lambda item: (-item[1].st_mtime_ns, item[0])):
            if self.expired():
                return
            source = str(path.relative_to(self.root))
            try:
                with obs.regular_file(path) as stream:
                    size = os.fstat(stream.fileno()).st_size
                    if status:
                        raw = stream.read(MAX_STATUS_BYTES + 1)
                        if len(raw) > MAX_STATUS_BYTES:
                            self.incomplete.add("status_limit")
                            continue
                        try:
                            data = json.loads(raw)
                        except (ValueError, RecursionError):
                            self.incomplete.add("invalid_status")
                            continue
                        for stamp, record in _status_records(data, source):
                            if self.expired():
                                return
                            yield True, stamp, source, record
                        continue
                    limit = min(remaining, size)
                    if limit < size:
                        self.incomplete.add("log_byte_limit")
                        if not limit:
                            continue
                        stream.seek(size - limit - 1)
                    discarding = limit < size and stream.read(1) != b"\n"
                    while limit and not self.expired():
                        raw = stream.readline(min(MAX_LINE_BYTES + 1, limit))
                        if not raw:
                            break
                        limit -= len(raw)
                        remaining -= len(raw)
                        if len(raw) > MAX_LINE_BYTES:
                            discarding = not raw.endswith(b"\n")
                            self.incomplete.add("long_line")
                        elif discarding:
                            discarding = not raw.endswith(b"\n")
                        elif wanted and b"\\" not in raw and not wanted.search(raw):
                            continue
                        elif data := _log_data(raw):
                            stamp = _timestamp(data.get("ts", data.get("timestamp")))
                            yield False, stamp, source, data
            except OSError:
                self.incomplete.add("unreadable_file")


def _add_recent(heap, stamp, sequence, record):
    item = (float("-inf") if stamp is None else stamp, sequence, record)
    if len(heap) < MAX_RESULTS:
        heapq.heappush(heap, item)
    elif item > heap[0]:
        heapq.heapreplace(heap, item)


def diagnose(root, seconds, *, now=None):
    now = time.time() if now is None else now
    cutoff = now - seconds
    scan = Scan(root)
    recent = []
    status = []
    levels = Counter()
    for i, (is_status, stamp, source, data) in enumerate(scan.records()):
        if is_status:
            _add_recent(status, stamp, i, data)
        elif stamp is not None and stamp >= cutoff:
            _add_recent(recent, stamp, i, (data, source))
            levels[_level(data)] += 1
    return {
        "since": _utc(cutoff),
        "files": len(scan.files),
        "levels": dict(levels),
        "records": [_record(data, source, stamp) for stamp, _, (data, source) in sorted(recent)],
        "status": [item[2] for item in sorted(status)],
        "incomplete": sorted(scan.incomplete),
    }


def _matches(record, field, value):
    seen = record.get(field)
    if field == "dispatch_id" and seen:
        return seen.removeprefix("dispatch:") == value.removeprefix("dispatch:")
    return seen == value


def trace(root, field, value):
    scan = Scan(root)
    recent = []
    count = 0
    traces = set()
    needle = value.removeprefix("dispatch:") if field == "dispatch_id" else value
    for i, (is_status, stamp, source, data) in enumerate(scan.records(log_needles=(needle,))):
        record = data if is_status else _record(data, source, stamp)
        if _matches(record, field, value):
            count += 1
            _add_recent(recent, stamp, i, record)
            if record.get("trace_id") and len(traces) < MAX_RESULTS:
                traces.add(record["trace_id"])
    if field != "trace_id" and traces and not scan.expired():
        for i, (is_status, stamp, source, data) in enumerate(scan.records(log_needles=sorted(traces)), i + 1):
            record = data if is_status else _record(data, source, stamp)
            if record.get("trace_id") in traces and not _matches(record, field, value):
                count += 1
                _add_recent(recent, stamp, i, record)
    return {
        "selector": field,
        "matches": count,
        "records": [item[2] for item in sorted(recent)],
        "incomplete": sorted(scan.incomplete),
    }


def _seconds(value):
    match = _INTERVAL.fullmatch(value)
    if not match:
        raise argparse.ArgumentTypeError("expected a positive interval such as 30m")
    return int(match[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400}[match[2]]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--private-dir", type=Path, default=obs.PRIVATE)
    commands = parser.add_subparsers(dest="command", required=True)
    recent = commands.add_parser("diagnose", help="summarize recent logs and local status")
    recent.add_argument("--since", type=_seconds, default=1800)
    lookup = commands.add_parser("trace", help="find local records by correlation identifier")
    selectors = lookup.add_mutually_exclusive_group(required=True)
    selectors.add_argument("trace_id", nargs="?")
    for field in ("event_id", "message_id", "ticket", "dispatch_id"):
        selectors.add_argument("--" + field.replace("_", "-"))
    for command in (recent, lookup):
        command.add_argument("--private-dir", type=Path, default=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.command == "diagnose":
        report = diagnose(args.private_dir, args.since)
    else:
        field = next(
            field
            for field in ("trace_id", "event_id", "message_id", "ticket", "dispatch_id")
            if getattr(args, field) is not None
        )
        value = obs.safe_label(getattr(args, field))
        if not value or (field == "dispatch_id" and value == "dispatch:"):
            lookup.error("expected a safe correlation identifier")
        report = trace(args.private_dir, field, value)
    print(json.dumps(report, ensure_ascii=True, allow_nan=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
