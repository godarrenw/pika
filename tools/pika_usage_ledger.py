#!/usr/bin/env python3
"""ToS-compliant, read-only AI usage attribution & hourly/daily ledger for Pika.

Strictly reads local official sources only:
- Antigravity local transcript logs (~/.gemini/antigravity-cli/brain/<id>/.system_generated/logs/transcript.jsonl)
- Antigravity conversation_summaries.db (read-only, recursive subagent attribution)
- Orca CLI (`orca bot chats`, `orca bot work list`) and its local read-only databases
- Official `agy usage --json` CLI (5h / 7d remaining quota snapshots)
- Local Magpie gateway `/v1/magpie/usage/requests` (Codex/other Orca sessions + Pika DeepSeek Flash)
- Local Pika direct-fallback usage log (`deepseek_direct_usage.jsonl`)
"""

from __future__ import annotations

import argparse
from collections import defaultdict, deque
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from typing import Any, Iterator
import urllib.request  # noqa: F401

if __package__:
    from . import magpie_cursor
    from .private_config import HOME
else:
    import magpie_cursor
    from private_config import HOME

BEIJING = timezone(timedelta(hours=8))
PRIVATE = HOME / ".pika-feishu"
DEFAULT_LEDGER_DB = PRIVATE / "pika_usage_ledger.sqlite"
DEFAULT_DIRECT_USAGE_LOG = PRIVATE / "deepseek_direct_usage.jsonl"
DEFAULT_ORCA_BIN = "/Applications/Orca.app/Contents/Resources/bin/orca"
DEFAULT_AGY_BIN = "agy"
DEFAULT_ORCA_DB_DIR = Path.home() / "Library/Application Support/orca"
DEFAULT_AGY_CLI_DIR = Path.home() / ".gemini/antigravity-cli"
DEFAULT_MAGPIE_URL = "http://127.0.0.1:3425/v1/magpie/usage/requests"
DEFAULT_SINCE_DAY = "2026-12-03"

# USD per 1M tokens: (uncached_input, cache_read, output), aligned with Magpie pricing.
MODEL_RATES_USD_PER_M: dict[str, tuple[float, float, float]] = {
    "gemini-4-hydrogen": (1.5, 0.075, 7.5),
    "gemini-4-neon": (3.0, 0.15, 15.0),
    "gemini-pro-orchestrator-neon": (3.0, 0.15, 15.0),
    "gemini-4-carbon": (6.0, 0.30, 30.0),
    "gemini-pro-orchestrator": (6.0, 0.30, 30.0),
    "gemini-flash-worker-agy": (0.30, 0.03, 2.50),
    "claude-opus-5-5": (15.0, 1.5, 75.0),
    "claude-sonnet-5-5": (3.0, 0.3, 15.0),
    "gpt-6.2-sol": (4.0, 0.2, 20.0),
    "gpt-6.2-astra": (8.0, 0.4, 40.0),
    "gpt-6.1-sol": (2.0, 0.1, 10.0),
    "deepseek-flash": (0.15, 0.003, 0.60),
    "deepseek-v4.1-flash": (0.15, 0.003, 0.60),
}

_EFFORT_SUFFIX_RE = re.compile(r"-(?:low|medium|high|xhigh)$", re.I)


@dataclass(frozen=True)
class AttributionIndex:
    """Resolved Pika session ownership maps across Orca, Antigravity, and Codex."""

    orca_sessions: dict[str, str]  # orca_session_id -> attribution role
    native_to_orca: dict[str, str]  # native_id / conv_id / thread_id -> orca_session_id
    native_role: dict[str, str]  # native_id -> attribution role (pika_chat/pika_worker/pika_subagent)
    agy_conversations: dict[str, str]  # conv_id -> attribution role
    complete: bool = True


def normalize_model_name(raw: str | None) -> str:
    name = (raw or "").strip()
    if not name:
        return "unknown"
    if "/" in name:
        name = name.rsplit("/", 1)[-1]
    lowered = name.lower()
    if lowered.startswith(("gemini-4-", "claude-", "gpt-")):
        lowered = _EFFORT_SUFFIX_RE.sub("", lowered)
    return lowered


def infer_provider(model: str, default_provider: str = "other") -> str:
    m = (model or "").lower()
    if m.startswith(("gemini-", "claude-")):
        return "antigravity" if default_provider == "antigravity" else default_provider
    if "deepseek" in m:
        return "deepseek"
    if m.startswith("gpt-"):
        return default_provider if default_provider in ("antigravity", "codex") else "codex"
    return default_provider


def estimate_cost_usd(
    model: str,
    input_tokens: int,
    cache_read_tokens: int,
    output_tokens: int,
) -> tuple[float, bool]:
    norm = normalize_model_name(model)
    rates = MODEL_RATES_USD_PER_M.get(norm)
    if rates is None:
        return 0.0, False
    in_rate, cache_rate, out_rate = rates
    cost = (
        max(0, int(input_tokens)) * in_rate
        + max(0, int(cache_read_tokens)) * cache_rate
        + max(0, int(output_tokens)) * out_rate
    ) / 1_000_000.0
    return round(cost, 8), True


def parse_timestamp(ts: str | None) -> datetime | None:
    if not ts or not isinstance(ts, str):
        return None
    text = ts.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def to_beijing_buckets(dt_utc: datetime) -> tuple[str, str]:
    bj = dt_utc.astimezone(BEIJING)
    return bj.strftime("%Y-%m-%d %H:00"), bj.strftime("%Y-%m-%d")


def _open_readonly_sqlite(path: Path) -> sqlite3.Connection | None:
    if not path.exists():
        return None
    try:
        con = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=5.0)
        con.row_factory = sqlite3.Row
        return con
    except sqlite3.Error:
        return None


def _run_json_command(args: list[str], *, timeout: float = 20.0) -> dict[str, Any] | None:
    try:
        proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    if proc.returncode != 0 or not proc.stdout.strip():
        return None
    try:
        data = json.loads(proc.stdout)
        return data if isinstance(data, dict) else None
    except ValueError:
        return None


def open_ledger_db(path: Path = DEFAULT_LEDGER_DB) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path), timeout=10.0)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=NORMAL")
    con.executescript(
        """
        CREATE TABLE IF NOT EXISTS usage_events (
            event_key TEXT PRIMARY KEY,
            ts_utc TEXT NOT NULL,
            hour_bj TEXT NOT NULL,
            day_bj TEXT NOT NULL,
            source TEXT NOT NULL,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            raw_model TEXT NOT NULL,
            attribution TEXT NOT NULL,
            orca_session_id TEXT,
            native_session_id TEXT,
            input_tokens INTEGER NOT NULL DEFAULT 0,
            cache_read_tokens INTEGER NOT NULL DEFAULT 0,
            output_tokens INTEGER NOT NULL DEFAULT 0,
            cost_usd REAL NOT NULL DEFAULT 0.0,
            priced INTEGER NOT NULL DEFAULT 1,
            caller TEXT,
            collected_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_usage_day_bj ON usage_events(day_bj, provider, model);
        CREATE INDEX IF NOT EXISTS idx_usage_hour_bj ON usage_events(hour_bj, provider, model);
        CREATE INDEX IF NOT EXISTS idx_usage_ts_utc ON usage_events(ts_utc);

        CREATE TABLE IF NOT EXISTS quota_snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            captured_at_utc TEXT NOT NULL,
            hour_bj TEXT NOT NULL,
            day_bj TEXT NOT NULL,
            group_name TEXT NOT NULL,
            bucket_id TEXT NOT NULL,
            window_name TEXT NOT NULL,
            remaining_fraction REAL NOT NULL,
            reset_time_utc TEXT,
            raw_json TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_quota_captured ON quota_snapshots(captured_at_utc, bucket_id);

        CREATE TABLE IF NOT EXISTS usage_file_cursors (
            path TEXT PRIMARY KEY, dev INTEGER NOT NULL, ino INTEGER NOT NULL,
            byte_offset INTEGER NOT NULL, line_no INTEGER NOT NULL,
            observed_size INTEGER NOT NULL, mtime_ns INTEGER NOT NULL,
            since_day TEXT NOT NULL, boundary BLOB NOT NULL
        );
        CREATE TABLE IF NOT EXISTS usage_events_archive AS SELECT * FROM usage_events WHERE 0;
        CREATE UNIQUE INDEX IF NOT EXISTS idx_archive_key ON usage_events_archive(event_key);
        CREATE TRIGGER IF NOT EXISTS skip_archived_usage BEFORE INSERT ON usage_events
        WHEN EXISTS (SELECT 1 FROM usage_events_archive WHERE event_key = NEW.event_key)
        BEGIN SELECT RAISE(IGNORE); END;
        """
    )
    magpie_cursor.ensure_cursor_table(con)
    # Install both summaries and backfill existing ledgers once, under the same writer lock.
    with con:
        con.execute("BEGIN IMMEDIATE")
        for granularity, view in (("day", "daily_summary"), ("hour", "hourly_summary")):
            table = f"usage_rollup_{granularity}"
            bucket = f"{granularity}_bj"
            if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                continue
            con.execute(f"""CREATE TABLE {table} (
                {bucket} TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL,
                calls INTEGER NOT NULL, input_tokens INTEGER NOT NULL, cache_read_tokens INTEGER NOT NULL,
                output_tokens INTEGER NOT NULL, cost_units INTEGER NOT NULL, unpriced_calls INTEGER NOT NULL,
                PRIMARY KEY ({bucket}, provider, model)) WITHOUT ROWID""")
            con.execute(f"""INSERT INTO {table}
                SELECT {bucket}, provider, model, COUNT(*), SUM(input_tokens), SUM(cache_read_tokens),
                       SUM(output_tokens), SUM(CAST(ROUND(cost_usd * 100000000) AS INTEGER)), SUM(priced = 0)
                FROM usage_events GROUP BY {bucket}, provider, model""")
            con.execute(f"""CREATE TRIGGER roll_up_{granularity} AFTER INSERT ON usage_events BEGIN
                INSERT INTO {table} VALUES (NEW.{bucket}, NEW.provider, NEW.model, 1, NEW.input_tokens,
                    NEW.cache_read_tokens, NEW.output_tokens, CAST(ROUND(NEW.cost_usd * 100000000) AS INTEGER),
                    NEW.priced = 0)
                ON CONFLICT DO UPDATE SET calls = calls + 1,
                    input_tokens = input_tokens + excluded.input_tokens,
                    cache_read_tokens = cache_read_tokens + excluded.cache_read_tokens,
                    output_tokens = output_tokens + excluded.output_tokens,
                    cost_units = cost_units + excluded.cost_units,
                    unpriced_calls = unpriced_calls + excluded.unpriced_calls;
                END""")
            con.execute(f"DROP VIEW IF EXISTS {view}")
            con.execute(f"""CREATE VIEW {view} AS SELECT {bucket}, provider, model, calls,
                input_tokens, cache_read_tokens, output_tokens, ROUND(cost_units / 1e8, 6) AS cost_usd,
                unpriced_calls FROM {table}""")
    return con


def archive_usage_events(con: sqlite3.Connection, *, now: datetime | None = None) -> int:
    """Move details older than 90 days out of the hot table. Rollups retain every call."""
    cutoff = ((now or datetime.now(timezone.utc)) - timedelta(days=90)).astimezone(timezone.utc)
    stamp = cutoff.isoformat(timespec="microseconds").replace("+00:00", "Z")
    # ISO timestamps use optional fractional seconds, so compare equal-second rows separately.
    where = "ts_utc < ? OR (ts_utc = ? AND ?)"
    params = (stamp, stamp[:19] + "Z", cutoff.microsecond != 0)
    con.execute("SAVEPOINT archive_usage")
    try:
        con.execute(f"INSERT INTO usage_events_archive SELECT * FROM usage_events WHERE {where}", params)
        count = con.execute(f"DELETE FROM usage_events WHERE {where}", params).rowcount
    except BaseException:
        con.execute("ROLLBACK TO archive_usage")
        raise
    finally:
        con.execute("RELEASE archive_usage")
    return count


def _expand_subagents(
    children: dict[str, list[str]], conversations: dict[str, str], roles: dict[str, str], owners: dict[str, str]
) -> None:
    """Walk each reachable parent once. Seed roles/owners take precedence on cycles."""
    pending = list(conversations)
    seed_count = len(pending)
    for parent in pending:
        owner = owners.get(parent)
        for child in children.get(parent, ()):
            if child in conversations:
                continue
            conversations[child] = "pika_subagent"
            if owner is not None:
                owners.setdefault(child, owner)
            pending.append(child)
    if len(pending) > seed_count:
        # A native handle already attributed by Orca keeps its more specific role.
        roles.update(conversations | roles)


def discover_pika_sessions(
    *,
    orca_bin: str = DEFAULT_ORCA_BIN,
    orca_db_dir: Path = DEFAULT_ORCA_DB_DIR,
    agy_cli_dir: Path = DEFAULT_AGY_CLI_DIR,
    chats_payload: dict[str, Any] | None = None,
    work_payload: dict[str, Any] | None = None,
) -> AttributionIndex:
    """Resolve all Orca chats, workers, native handles, and recursive Antigravity subagents for Pika."""
    orca_sessions: dict[str, str] = {}
    dispatch_ids: set[str] = set()
    discovery_complete = True

    chats = (
        chats_payload
        if chats_payload is not None
        else _run_json_command([orca_bin, "bot", "chats", "--bot", "pika", "--json"])
    )
    if chats and isinstance(chats.get("result"), dict):
        for item in chats["result"].get("chats") or []:
            cid = item.get("id")
            if isinstance(cid, str) and cid.strip():
                orca_sessions[cid.strip()] = "pika_chat"
    elif chats_payload is None:
        discovery_complete = False

    work = work_payload if work_payload is not None else _run_json_command([orca_bin, "bot", "work", "list", "--json"])
    if work and isinstance(work.get("result"), dict):
        for item in work["result"].get("items") or []:
            did = item.get("dispatchId")
            if isinstance(did, str) and did.strip():
                dispatch_ids.add(did.strip())
    elif work_payload is None:
        discovery_complete = False

    # Expand workers recursively via orchestration.db dispatch_contexts
    orch_db = orca_db_dir / "orchestration.db"
    orch_con = _open_readonly_sqlite(orch_db)
    if orch_con is not None:
        with closing(orch_con):
            try:
                rows = orch_con.execute(
                    "SELECT id, assignee_orca_session_id, creator_dispatch_id, creator_orca_session_id "
                    "FROM dispatch_contexts"
                ).fetchall()
            except sqlite3.Error:
                rows = []
                discovery_complete = False
            # Dispatch and session IDs have separate namespaces. Each key is expanded once.
            by_dispatch = defaultdict(list)
            by_creator = defaultdict(list)
            for row in rows:
                did, assignee, creator_did, creator_sid = ((value or "").strip() for value in row)
                edge = (did, assignee)
                if did:
                    by_dispatch[did].append(edge)
                if creator_did:
                    by_dispatch[creator_did].append(edge)
                if creator_sid:
                    by_creator[creator_sid].append(edge)
            pending = deque((by_dispatch, did) for did in dispatch_ids)
            pending.extend((by_creator, sid) for sid in orca_sessions)
            while pending:
                adjacency, key = pending.popleft()
                for did, assignee in adjacency.get(key, ()):
                    if did and did not in dispatch_ids:
                        dispatch_ids.add(did)
                        pending.append((by_dispatch, did))
                    if assignee and assignee not in orca_sessions:
                        orca_sessions[assignee] = "pika_worker"
                        pending.append((by_creator, assignee))

    elif orch_db.exists():
        discovery_complete = False

    # Resolve Orca session IDs -> native provider IDs (including /clear replacement chains)
    native_to_orca: dict[str, str] = {}
    native_role: dict[str, str] = {}
    agy_conversations: dict[str, str] = {}

    domain_db = orca_db_dir / "agent-session-domain.db"
    domain_con = _open_readonly_sqlite(domain_db)
    if domain_con is not None:
        with closing(domain_con):
            try:
                records = domain_con.execute(
                    "SELECT session_id, adopted_native_id, record_json FROM agent_session_records"
                ).fetchall()
            except sqlite3.Error:
                records = []
                discovery_complete = False

            parsed_records: dict[str, tuple[str | None, dict[str, Any]]] = {}
            for row in records:
                sid = (row["session_id"] or "").strip()
                if not sid:
                    continue
                try:
                    rec = json.loads(row["record_json"])
                except ValueError:
                    rec = {}
                parsed_records[sid] = (row["adopted_native_id"], rec if isinstance(rec, dict) else {})

            # Follow /clear replacementSessionId chains from known Pika sessions
            pending_sessions = deque(orca_sessions)
            while pending_sessions:
                sid = pending_sessions.popleft()
                entry = parsed_records.get(sid)
                if entry:
                    cmd = entry[1].get("conversationCommand")
                    rep = (cmd.get("replacementSessionId") or "").strip() if isinstance(cmd, dict) else ""
                    if rep and rep not in orca_sessions:
                        orca_sessions[rep] = orca_sessions[sid]
                        pending_sessions.append(rep)

            for sid, role in orca_sessions.items():
                entry = parsed_records.get(sid)
                if not entry:
                    continue
                adopted, rec = entry
                provider = str(rec.get("provider") or "").lower()
                native_ids: list[tuple[str, str]] = []
                if isinstance(adopted, str) and adopted.strip():
                    native_ids.append((adopted.strip(), provider))
                for link in rec.get("providerHandleChain") or []:
                    if not isinstance(link, dict):
                        continue
                    handle = link.get("handle")
                    if not isinstance(handle, dict):
                        continue
                    h_agent = str(handle.get("agent") or provider).lower()
                    for field in ("nativeId", "sessionId", "threadId"):
                        val = handle.get(field)
                        if isinstance(val, str) and val.strip():
                            native_ids.append((val.strip(), h_agent))
                for nid, agent_hint in native_ids:
                    native_to_orca.setdefault(nid, sid)
                    native_role.setdefault(nid, role)
                    if agent_hint == "antigravity" or (agy_cli_dir / "brain" / nid).exists():
                        agy_conversations.setdefault(nid, role)
    elif domain_db.exists():
        discovery_complete = False

    # Expand recursive Antigravity subagents via conversation_summaries.db
    summary_db = agy_cli_dir / "conversation_summaries.db"
    summary_con = _open_readonly_sqlite(summary_db)
    if summary_con is not None:
        with closing(summary_con):
            children: dict[str, list[str]] = defaultdict(list)
            try:
                tables = {r[0] for r in summary_con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            except sqlite3.Error:
                tables = set()
                discovery_complete = False
            specs = [("conversation_summaries", "parent_conversation_id")]
            if "conversation_parents" in tables:
                specs.append(("conversation_parents", "parent_id"))
            for tbl, col in specs:
                try:
                    sql = f"SELECT conversation_id, {col} FROM {tbl} WHERE {col} IS NOT NULL AND {col} != ''"
                    for cid, pid in summary_con.execute(sql):
                        if (c := (cid or "").strip()) and (p := (pid or "").strip()):
                            children[p].append(c)
                except sqlite3.Error:
                    discovery_complete = False
            _expand_subagents(children, agy_conversations, native_role, native_to_orca)
    elif summary_db.exists():
        discovery_complete = False

    return AttributionIndex(orca_sessions, native_to_orca, native_role, agy_conversations, discovery_complete)


class JsonlScan:
    """Checkpoint only complete records, and remember the size of an unfinished tail."""

    def __init__(self, con: sqlite3.Connection | None = None, since_day: str = ""):
        self.con = con
        self.since_day = since_day
        self.bytes_read = 0
        self.lines_read = 0

    def lines(self, path: Path) -> Iterator[tuple[int, bytes]]:
        try:
            stream = path.open("rb")
        except (FileNotFoundError, PermissionError):
            return
        key = str(path.absolute())
        with stream:
            stat = os.fstat(stream.fileno())
            cursor = None
            if self.con is not None:
                cursor = self.con.execute("SELECT * FROM usage_file_cursors WHERE path=?", (key,)).fetchone()
            offset = line_no = 0
            boundary = b""
            if (
                cursor
                and (cursor["dev"], cursor["ino"]) == (stat.st_dev, stat.st_ino)
                and cursor["since_day"] == self.since_day
            ):
                if cursor["observed_size"] == stat.st_size and cursor["mtime_ns"] == stat.st_mtime_ns:
                    return
                # Check the previous record boundary on growth to detect copy-truncate/regrow.
                if stat.st_size > cursor["observed_size"]:
                    offset, line_no, boundary = cursor["byte_offset"], cursor["line_no"], cursor["boundary"]
                    stream.seek(offset - len(boundary))
                    probe = stream.read(len(boundary))
                    self.bytes_read += len(probe)
                    if probe != boundary:
                        offset = line_no = 0
                        boundary = b""
            stream.seek(offset)
            observed = offset
            while observed < stat.st_size:
                raw = stream.readline(stat.st_size - observed)
                self.bytes_read += len(raw)
                observed += len(raw)
                if not raw.endswith(b"\n"):
                    break
                self.lines_read += 1
                yield line_no, raw
                offset = observed
                line_no += 1
                boundary = raw[-64:]
            if self.con is not None:
                self.con.execute(
                    """INSERT OR REPLACE INTO usage_file_cursors
                    (path, dev, ino, byte_offset, line_no, observed_size, mtime_ns, since_day, boundary)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        key,
                        stat.st_dev,
                        stat.st_ino,
                        offset,
                        line_no,
                        observed,
                        stat.st_mtime_ns,
                        self.since_day,
                        boundary,
                    ),
                )


def collect_antigravity_transcripts(
    index: AttributionIndex,
    *,
    agy_cli_dir: Path = DEFAULT_AGY_CLI_DIR,
    since_dt: datetime | None = None,
    scan: JsonlScan | None = None,
) -> list[dict[str, Any]]:
    """Parse local official transcript.jsonl files for all attributed Pika Antigravity conversations."""
    scan = scan or JsonlScan()
    events: list[dict[str, Any]] = []
    brain_dir = agy_cli_dir / "brain"
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    for conv_id, role in index.agy_conversations.items():
        tx_path = brain_dir / conv_id / ".system_generated/logs/transcript.jsonl"
        for line_no, raw in scan.lines(tx_path):
            if b"PLANNER_RESPONSE" not in raw:
                continue
            try:
                rec = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(rec, dict) or rec.get("type") != "PLANNER_RESPONSE":
                continue
            dt = parse_timestamp(rec.get("created_at"))
            if dt is None:
                continue
            if since_dt is not None and dt < since_dt:
                continue
            in_tok = int(rec.get("input_tokens") or 0)
            cache_tok = int(rec.get("cache_read_tokens") or 0)
            out_tok = int(rec.get("output_tokens") or 0)
            if in_tok == 0 and cache_tok == 0 and out_tok == 0:
                continue
            raw_model = str(rec.get("model") or "unknown")
            norm_model = normalize_model_name(raw_model)
            cost_usd, priced = estimate_cost_usd(norm_model, in_tok, cache_tok, out_tok)
            step_id = rec.get("step_index") if rec.get("step_index") is not None else line_no
            hour_bj, day_bj = to_beijing_buckets(dt)
            events.append(
                {
                    "event_key": f"agy_tx:{conv_id}:{step_id}",
                    "ts_utc": dt.isoformat().replace("+00:00", "Z"),
                    "hour_bj": hour_bj,
                    "day_bj": day_bj,
                    "source": "antigravity_transcript",
                    "provider": "antigravity",
                    "model": norm_model,
                    "raw_model": raw_model,
                    "attribution": role,
                    "orca_session_id": index.native_to_orca.get(conv_id),
                    "native_session_id": conv_id,
                    "input_tokens": in_tok,
                    "cache_read_tokens": cache_tok,
                    "output_tokens": out_tok,
                    "cost_usd": cost_usd,
                    "priced": 1 if priced else 0,
                    "caller": None,
                    "collected_at": now_iso,
                }
            )
    return events


def fetch_magpie_usage_rows(*, magpie_url: str = DEFAULT_MAGPIE_URL, **kwargs: Any) -> list[dict[str, Any]]:
    """Fetch recent usage rows from local Magpie API with --noproxy semantics and early stop."""
    return magpie_cursor.fetch_magpie_usage_rows(magpie_url=magpie_url, parse_ts=parse_timestamp, **kwargs)


def collect_magpie_events(
    index: AttributionIndex,
    rows: list[dict[str, Any]],
    *,
    since_dt: datetime | None = None,
) -> list[dict[str, Any]]:
    """Extract non-Antigravity Pika session calls (Codex/etc.) and Pika DeepSeek Flash calls from Magpie."""
    events: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    for row in rows:
        agent = str(row.get("agent") or "")
        source_field = str(row.get("source") or "")
        # Skip Antigravity local transcript mirror rows to avoid double-counting transcript.jsonl
        if agent == "agy" and source_field == "log":
            continue
        dt = parse_timestamp(row.get("t"))
        if dt is None:
            continue
        if since_dt is not None and dt < since_dt:
            continue
        if row.get("rejected"):
            continue

        session = str(row.get("session") or "").strip()
        caller_key_name = str(row.get("callerKeyName") or "").strip()
        is_pika_deepseek = caller_key_name.lower().startswith("pika") or agent.lower().startswith("pika-feishu")
        is_pika_session = bool(session) and (session in index.native_role or session in index.orca_sessions)
        if not is_pika_deepseek and not is_pika_session:
            continue

        in_tok = int(row.get("in") or 0)
        cache_tok = int(row.get("cache_read") or 0)
        out_tok = int(row.get("out") or 0)
        if in_tok == 0 and cache_tok == 0 and out_tok == 0:
            continue

        raw_model = str(row.get("served") or row.get("model") or "unknown")
        norm_model = normalize_model_name(raw_model)
        if row.get("priced") and isinstance(row.get("cost"), (int, float)):
            cost_usd = round(float(row["cost"]), 8)
            priced = 1
        else:
            est_cost, is_priced = estimate_cost_usd(norm_model, in_tok, cache_tok, out_tok)
            cost_usd = est_cost
            priced = 1 if is_priced else 0

        hour_bj, day_bj = to_beijing_buckets(dt)
        uniq = (
            row.get("response_id")
            or row.get("route_id")
            or f"{row.get('t')}|{session}|{agent}|{norm_model}|{in_tok}|{out_tok}"
        )
        if is_pika_deepseek and not is_pika_session:
            event_key = f"magpie_ds:{uniq}"
            ev_source = "magpie_deepseek"
            provider = infer_provider(norm_model, "deepseek")
            attribution = "pika_bridge_deepseek"
            orca_sid = None
            native_sid = None
            caller = caller_key_name or agent
        else:
            event_key = f"magpie:{uniq}"
            ev_source = "magpie_codex" if agent == "codex" else f"magpie_{agent or 'other'}"
            provider = "codex" if agent == "codex" else infer_provider(norm_model, row.get("provider") or "other")
            attribution = index.native_role.get(session) or index.orca_sessions.get(session) or "pika_worker"
            orca_sid = index.native_to_orca.get(session) or (session if session in index.orca_sessions else None)
            native_sid = session or None
            caller = caller_key_name or agent or None

        events.append(
            {
                "event_key": event_key,
                "ts_utc": dt.isoformat().replace("+00:00", "Z"),
                "hour_bj": hour_bj,
                "day_bj": day_bj,
                "source": ev_source,
                "provider": provider,
                "model": norm_model,
                "raw_model": raw_model,
                "attribution": attribution,
                "orca_session_id": orca_sid,
                "native_session_id": native_sid,
                "input_tokens": in_tok,
                "cache_read_tokens": cache_tok,
                "output_tokens": out_tok,
                "cost_usd": cost_usd,
                "priced": priced,
                "caller": caller,
                "collected_at": now_iso,
            }
        )
    return events


def collect_direct_deepseek_events(
    *,
    usage_log_path: Path = DEFAULT_DIRECT_USAGE_LOG,
    since_dt: datetime | None = None,
    scan: JsonlScan | None = None,
) -> list[dict[str, Any]]:
    """Read Pika's local direct-fallback DeepSeek JSONL log."""
    scan = scan or JsonlScan()
    events: list[dict[str, Any]] = []
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    for idx, raw in scan.lines(usage_log_path):
        if not raw.strip():
            continue
        try:
            rec = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(rec, dict):
            continue
        dt = parse_timestamp(rec.get("t"))
        if dt is None:
            continue
        if since_dt is not None and dt < since_dt:
            continue
        in_tok = int(rec.get("in") or 0)
        cache_tok = int(rec.get("cache_read") or 0)
        out_tok = int(rec.get("out") or 0)
        raw_model = str(rec.get("model") or "deepseek-flash")
        norm_model = normalize_model_name(raw_model)
        if rec.get("priced") and isinstance(rec.get("cost"), (int, float)):
            cost_usd = round(float(rec["cost"]), 8)
            priced = 1
        else:
            cost_usd, is_priced = estimate_cost_usd(norm_model, in_tok, cache_tok, out_tok)
            priced = 1 if is_priced else 0
        hour_bj, day_bj = to_beijing_buckets(dt)
        uniq = rec.get("response_id") or f"{rec.get('t')}|{rec.get('caller')}|{idx}"
        events.append(
            {
                "event_key": f"direct_ds:{uniq}",
                "ts_utc": dt.isoformat().replace("+00:00", "Z"),
                "hour_bj": hour_bj,
                "day_bj": day_bj,
                "source": "direct_deepseek",
                "provider": "deepseek",
                "model": norm_model,
                "raw_model": raw_model,
                "attribution": "pika_bridge_deepseek",
                "orca_session_id": None,
                "native_session_id": None,
                "input_tokens": in_tok,
                "cache_read_tokens": cache_tok,
                "output_tokens": out_tok,
                "cost_usd": cost_usd,
                "priced": priced,
                "caller": str(rec.get("caller") or "pika-feishu/direct"),
                "collected_at": now_iso,
            }
        )
    return events


def capture_agy_quota_snapshot(
    *,
    agy_bin: str = DEFAULT_AGY_BIN,
    payload: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Run official `agy usage --json` and parse 5h/weekly remaining quota buckets."""
    data = payload if payload is not None else _run_json_command([agy_bin, "usage", "--json"], timeout=15.0)
    if not data:
        return []
    groups = ((data.get("command") or {}).get("data") or {}).get("groups") or []
    now = datetime.now(timezone.utc)
    hour_bj, day_bj = to_beijing_buckets(now)
    captured_iso = now.isoformat().replace("+00:00", "Z")
    snapshots: list[dict[str, Any]] = []
    for group in groups:
        if not isinstance(group, dict):
            continue
        gname = str(group.get("name") or "unknown")
        for bucket in group.get("buckets") or []:
            if not isinstance(bucket, dict):
                continue
            rem = bucket.get("remaining_fraction")
            if not isinstance(rem, (int, float)):
                continue
            snapshots.append(
                {
                    "captured_at_utc": captured_iso,
                    "hour_bj": hour_bj,
                    "day_bj": day_bj,
                    "group_name": gname,
                    "bucket_id": str(bucket.get("id") or "unknown"),
                    "window_name": str(bucket.get("window") or "unknown"),
                    "remaining_fraction": float(rem),
                    "reset_time_utc": bucket.get("reset_time"),
                    "raw_json": json.dumps(bucket, ensure_ascii=False),
                }
            )
    return snapshots


def upsert_usage_events(con: sqlite3.Connection, events: list[dict[str, Any]]) -> int:
    own_transaction = not con.in_transaction
    inserted = 0
    sql = """
        INSERT INTO usage_events (
            event_key, ts_utc, hour_bj, day_bj, source, provider, model, raw_model,
            attribution, orca_session_id, native_session_id,
            input_tokens, cache_read_tokens, output_tokens, cost_usd, priced, caller, collected_at
        ) VALUES (
            :event_key, :ts_utc, :hour_bj, :day_bj, :source, :provider, :model, :raw_model,
            :attribution, :orca_session_id, :native_session_id,
            :input_tokens, :cache_read_tokens, :output_tokens, :cost_usd, :priced, :caller, :collected_at
        ) ON CONFLICT(event_key) DO NOTHING
        """
    for ev in events:
        cur = con.execute(sql, ev)
        if cur.rowcount == 0 and ev["source"] == "antigravity_transcript":
            # A rotated transcript can reuse step/line numbers for different calls.
            existing = con.execute(
                """SELECT ts_utc FROM usage_events WHERE event_key=?
                UNION ALL SELECT ts_utc FROM usage_events_archive WHERE event_key=?""",
                (ev["event_key"], ev["event_key"]),
            ).fetchone()
            if existing and existing[0] != ev["ts_utc"]:
                cur = con.execute(sql, {**ev, "event_key": f"{ev['event_key']}:{ev['ts_utc']}"})
        inserted += cur.rowcount
    if own_transaction:
        con.commit()
    return inserted


def insert_quota_snapshots(con: sqlite3.Connection, snapshots: list[dict[str, Any]]) -> int:
    if not snapshots:
        return 0
    own_transaction = not con.in_transaction
    for snap in snapshots:
        con.execute(
            """
            INSERT INTO quota_snapshots (
                captured_at_utc, hour_bj, day_bj, group_name, bucket_id, window_name,
                remaining_fraction, reset_time_utc, raw_json
            ) VALUES (
                :captured_at_utc, :hour_bj, :day_bj, :group_name, :bucket_id, :window_name,
                :remaining_fraction, :reset_time_utc, :raw_json
            )
            """,
            snap,
        )
    if own_transaction:
        con.commit()
    return len(snapshots)


def collect_all(
    *,
    db_path: Path = DEFAULT_LEDGER_DB,
    since_day: str = DEFAULT_SINCE_DAY,
    include_quota: bool = True,
    orca_bin: str = DEFAULT_ORCA_BIN,
    agy_bin: str = DEFAULT_AGY_BIN,
    orca_db_dir: Path = DEFAULT_ORCA_DB_DIR,
    agy_cli_dir: Path = DEFAULT_AGY_CLI_DIR,
    magpie_url: str = DEFAULT_MAGPIE_URL,
    direct_usage_log: Path | None = None,
    chats_payload: dict[str, Any] | None = None,
    work_payload: dict[str, Any] | None = None,
    magpie_rows: list[dict[str, Any]] | None = None,
    quota_payload: dict[str, Any] | None = None,
    incremental: bool | None = None,
    max_magpie_seconds: float | None = None,
) -> dict[str, Any]:
    if direct_usage_log is None:
        direct_usage_log = DEFAULT_DIRECT_USAGE_LOG
    since_dt = datetime.fromisoformat(f"{since_day}T00:00:00+08:00").astimezone(timezone.utc)
    use_cursor = (since_day == DEFAULT_SINCE_DAY) if incremental is None else incremental
    discovery_started_at = datetime.now(timezone.utc)
    index = discover_pika_sessions(
        orca_bin=orca_bin,
        orca_db_dir=orca_db_dir,
        agy_cli_dir=agy_cli_dir,
        chats_payload=chats_payload,
        work_payload=work_payload,
    )
    pagination = {"truncated": False, "reason": None, "pages": 0}
    if magpie_rows is not None:
        rows, cursor_dt = magpie_rows, None
    else:
        rows, cursor_dt = magpie_cursor.fetch_incremental_magpie(
            db_path,
            since_day,
            since_dt,
            default_since_day=DEFAULT_SINCE_DAY,
            incremental=use_cursor,
            fetch_fn=fetch_magpie_usage_rows,
            magpie_url=magpie_url,
            pagination=pagination,
            max_seconds=max_magpie_seconds,
        )
    mp_events = collect_magpie_events(index, rows, since_dt=since_dt)
    snapshots = capture_agy_quota_snapshot(agy_bin=agy_bin, payload=quota_payload) if include_quota else []

    with closing(open_ledger_db(db_path)) as con, con:
        # Serialize from cursor lookup to commit so overlapping collectors cannot rewind a file.
        con.execute("BEGIN IMMEDIATE")
        scan = JsonlScan(con, since_day)
        tx_events = collect_antigravity_transcripts(index, agy_cli_dir=agy_cli_dir, since_dt=since_dt, scan=scan)
        ds_events = collect_direct_deepseek_events(usage_log_path=direct_usage_log, since_dt=since_dt, scan=scan)
        inserted = upsert_usage_events(con, tx_events + mp_events + ds_events)
        snaps_inserted = insert_quota_snapshots(con, snapshots)
        if magpie_rows is None:
            magpie_cursor.commit_magpie_cursor(
                con,
                since_day,
                rows,
                cursor_dt,
                pagination,
                parse_timestamp,
                discovery_complete=index.complete,
                cursor_ceiling=discovery_started_at,
            )
        total_events = con.execute("SELECT COALESCE(SUM(calls), 0) FROM usage_rollup_day").fetchone()[0]

    return {
        "since_day": since_day,
        "attributed_orca_sessions": len(index.orca_sessions),
        "attributed_agy_conversations": len(index.agy_conversations),
        "attributed_native_sessions": len(index.native_role),
        "scanned": {
            "antigravity_transcript": len(tx_events),
            "magpie": len(mp_events),
            "direct_deepseek": len(ds_events),
        },
        "jsonl_bytes_read": scan.bytes_read,
        "jsonl_lines_read": scan.lines_read,
        "magpie_pagination": pagination,
        "inserted_events": inserted,
        "total_ledger_events": total_events,
        "quota_snapshots_recorded": snaps_inserted,
    }


def latest_quota_snapshot(con: sqlite3.Connection) -> dict[str, Any]:
    row = con.execute("SELECT MAX(captured_at_utc) AS latest FROM quota_snapshots").fetchone()
    latest = row["latest"] if row else None
    if not latest:
        return {}
    buckets = {}
    for item in con.execute(
        "SELECT group_name, bucket_id, window_name, remaining_fraction, reset_time_utc "
        "FROM quota_snapshots WHERE captured_at_utc = ? ORDER BY bucket_id",
        (latest,),
    ).fetchall():
        buckets[item["bucket_id"]] = {
            "group": item["group_name"],
            "window": item["window_name"],
            "remaining_pct": round(float(item["remaining_fraction"]) * 100.0, 2),
            "reset_time_utc": item["reset_time_utc"],
        }
    return {"captured_at_utc": latest, "buckets": buckets}


def query_summary(
    con: sqlite3.Connection,
    *,
    granularity: str = "day",
    since: str | None = None,
    until: str | None = None,
) -> dict[str, Any]:
    if granularity not in ("day", "hour"):
        raise ValueError("granularity must be 'day' or 'hour'")
    col = "day_bj" if granularity == "day" else "hour_bj"
    where = []
    params: list[Any] = []
    if since:
        where.append(f"{col} >= ?")
        params.append(since)
    if until:
        where.append(f"{col} <= ?")
        params.append(until)
    clause = ("WHERE " + " AND ".join(where)) if where else ""

    table = f"usage_rollup_{granularity}"
    if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
        calls = "SUM(calls)"
        cost = "SUM(cost_units) / 1e8"
        unpriced = "SUM(unpriced_calls)"
    else:
        # Readers must also serve pre-migration ledgers without changing the schema.
        table = "usage_events"
        calls, cost, unpriced = "COUNT(*)", "SUM(cost_usd)", "SUM(priced = 0)"
    sums = f"""COALESCE({calls}, 0) AS calls, COALESCE(SUM(input_tokens), 0) AS input_tokens,
        COALESCE(SUM(cache_read_tokens), 0) AS cache_read_tokens,
        COALESCE(SUM(output_tokens), 0) AS output_tokens, ROUND(COALESCE({cost}, 0.0), 4) AS cost_usd,
        COALESCE({unpriced}, 0) AS unpriced_calls FROM {table} {clause}"""
    bucket_rows = con.execute(f"SELECT {col} AS bucket, {sums} GROUP BY {col} ORDER BY {col}", params).fetchall()
    model_rows = con.execute(
        f"SELECT provider, model, {sums} GROUP BY provider, model ORDER BY cost_usd DESC, calls DESC, provider, model",
        params,
    ).fetchall()
    totals = con.execute(f"SELECT {sums}", params).fetchone()

    return {
        "granularity": granularity,
        "since": since,
        "until": until,
        "totals": dict(totals) if totals else {},
        "buckets": [dict(r) for r in bucket_rows],
        "by_model": [dict(r) for r in model_rows],
        "latest_quota": latest_quota_snapshot(con),
    }


def _open_ledger_reader(path: Path) -> sqlite3.Connection | None:
    con = _open_readonly_sqlite(path)
    if con is not None:
        try:
            con.execute("BEGIN")
            ready = (
                con.execute("""SELECT COUNT(*) FROM sqlite_master WHERE type='table'
                AND name IN ('usage_events', 'quota_snapshots')""").fetchone()[0]
                == 2
            )
            if ready:
                return con
        except sqlite3.Error:
            con.close()
            raise
        con.close()
    return None


def ledger_status_snapshot(db_path: Path = DEFAULT_LEDGER_DB) -> dict[str, Any]:
    """Compact status dict suitable for patrol_engine / control_status integration."""
    reader = _open_ledger_reader(db_path)
    if reader is None:
        return {"available": False, "db_path": str(db_path)}
    now_bj = datetime.now(BEIJING)
    today = now_bj.strftime("%Y-%m-%d")
    last_24h_bucket = (now_bj - timedelta(hours=24)).strftime("%Y-%m-%d %H:00")
    with closing(reader) as con:
        today_sum = query_summary(con, granularity="day", since=today, until=today)
        recent_24h = query_summary(con, granularity="hour", since=last_24h_bucket)
        overall = query_summary(con, granularity="day", since=DEFAULT_SINCE_DAY)
    return {
        "available": True,
        "db_path": str(db_path),
        "today_bj": today,
        "today": today_sum["totals"],
        "last_24h": recent_24h["totals"],
        "overall_since_default": overall["totals"],
        "top_models_today": today_sum["by_model"][:5],
        "latest_quota": today_sum["latest_quota"],
    }


def _format_summary_text(summary: dict[str, Any]) -> str:
    totals = summary.get("totals") or {}
    lines = [
        f"Pika AI 用量台账（粒度: {summary['granularity']}）",
        (
            f"总计: {totals.get('calls', 0)} 次 | "
            f"API折算 ${totals.get('cost_usd', 0.0):.4f} "
            f"(未计价 {totals.get('unpriced_calls', 0)} 次) | "
            f"in={totals.get('input_tokens', 0):,} "
            f"cache={totals.get('cache_read_tokens', 0):,} "
            f"out={totals.get('output_tokens', 0):,}"
        ),
    ]
    quota = summary.get("latest_quota") or {}
    buckets = quota.get("buckets") or {}
    if buckets:
        parts = []
        for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly"):
            if bid in buckets:
                parts.append(f"{bid}={buckets[bid]['remaining_pct']:.1f}%")
        if parts:
            lines.append("Antigravity 水位: " + " | ".join(parts) + f" (采集于 {quota.get('captured_at_utc')})")
    if summary.get("by_model"):
        lines.append("\n按模型汇总:")
        for row in summary["by_model"]:
            lines.append(
                f"  - [{row['provider']}] {row['model']}: {row['calls']} 次 | "
                f"${row['cost_usd']:.4f} | in={row['input_tokens']:,} "
                f"cache={row['cache_read_tokens']:,} out={row['output_tokens']:,}"
            )
    if summary.get("buckets"):
        lines.append(f"\n按{summary['granularity']}明细:")
        for row in summary["buckets"]:
            lines.append(
                f"  - {row['bucket']}: {row['calls']} 次 | ${row['cost_usd']:.4f} | "
                f"in={row['input_tokens']:,} cache={row['cache_read_tokens']:,} out={row['output_tokens']:,}"
            )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Pika ToS-compliant AI usage ledger")
    parser.add_argument(
        "--db",
        type=Path,
        default=Path(os.environ.get("PIKA_USAGE_LEDGER_DB") or DEFAULT_LEDGER_DB),
        help="Path to SQLite ledger database",
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_collect = sub.add_parser("collect", help="Collect incremental or backfill usage + quota snapshot")
    p_collect.add_argument("--since", default=None, help=f"Backfill start Beijing date (default: {DEFAULT_SINCE_DAY})")
    p_collect.add_argument("--max-magpie-seconds", type=float, default=None, help="Magpie pagination time budget")
    p_collect.add_argument("--no-quota", action="store_true", help="Skip agy usage --json snapshot")
    p_collect.add_argument("--json", action="store_true", dest="as_json")

    p_summary = sub.add_parser("summary", help="Query hourly or daily usage summary")
    p_summary.add_argument("--granularity", choices=("day", "hour"), default="day")
    p_summary.add_argument("--since", default=None, help="Filter >= YYYY-MM-DD or YYYY-MM-DD HH:00")
    p_summary.add_argument("--until", default=None, help="Filter <= YYYY-MM-DD or YYYY-MM-DD HH:00")
    p_summary.add_argument("--json", action="store_true", dest="as_json")

    p_status = sub.add_parser("status", help="Compact status snapshot for patrol/control cards")
    p_status.add_argument("--json", action="store_true", dest="as_json")

    sub.add_parser("archive", help="Archive event details older than 90 days")

    args = parser.parse_args(argv)
    if args.cmd == "archive":
        with closing(open_ledger_db(args.db)) as con:
            count = archive_usage_events(con)
        print(json.dumps({"archived_events": count}))
        return 0
    if args.cmd == "collect":
        result = collect_all(
            db_path=args.db,
            since_day=args.since or DEFAULT_SINCE_DAY,
            include_quota=not args.no_quota,
            incremental=args.since is None,
            max_magpie_seconds=args.max_magpie_seconds,
        )
        if args.as_json:
            print(json.dumps(result, ensure_ascii=False, indent=2))
        else:
            print(
                f"采集完成: 归因 Orca 会话 {result['attributed_orca_sessions']} / "
                f"Antigravity 会话 {result['attributed_agy_conversations']} | "
                f"本次新增 {result['inserted_events']} 条（累计 {result['total_ledger_events']} 条）| "
                f"水位快照 {result['quota_snapshots_recorded']} 条"
            )
            if result["magpie_pagination"]["truncated"]:
                print(f"Magpie usage incomplete ({result['magpie_pagination']['reason']})", file=sys.stderr)
        return 0

    if args.cmd == "summary":
        reader = _open_ledger_reader(args.db)
        if reader is None:
            print(f"Ledger unavailable: {args.db}", file=sys.stderr)
            return 1
        with closing(reader) as con:
            result = query_summary(con, granularity=args.granularity, since=args.since, until=args.until)
        if args.as_json:
            print(json.dumps(result, ensure_ascii=False, indent=2))
        else:
            print(_format_summary_text(result))
        return 0

    if args.cmd == "status":
        result = ledger_status_snapshot(args.db)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
