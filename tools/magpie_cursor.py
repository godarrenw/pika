"""Incremental high-water mark cursor for Magpie usage pagination."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import sys
import time
from typing import Any, Callable
from urllib.parse import urlencode
import urllib.request

MAGPIE_CURSOR_OVERLAP = timedelta(seconds=60)

CURSOR_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS usage_magpie_cursor (
    since_day TEXT PRIMARY KEY,
    last_ts_utc TEXT NOT NULL,
    complete INTEGER NOT NULL DEFAULT 1,
    resume_offset INTEGER NOT NULL DEFAULT 0,
    resume_since_utc TEXT NOT NULL DEFAULT '',
    cursor_version INTEGER NOT NULL DEFAULT 0
);
"""


def ensure_cursor_table(con: sqlite3.Connection) -> None:
    """Create or migrate the usage_magpie_cursor table."""
    con.execute(CURSOR_TABLE_SQL)
    cols = {row[1] for row in con.execute("PRAGMA table_info(usage_magpie_cursor)")}
    if "complete" not in cols:
        con.execute("ALTER TABLE usage_magpie_cursor ADD COLUMN complete INTEGER NOT NULL DEFAULT 1")
    if "resume_offset" not in cols:
        con.execute("ALTER TABLE usage_magpie_cursor ADD COLUMN resume_offset INTEGER NOT NULL DEFAULT 0")
    if "resume_since_utc" not in cols:
        con.execute("ALTER TABLE usage_magpie_cursor ADD COLUMN resume_since_utc TEXT NOT NULL DEFAULT ''")
    if "cursor_version" not in cols:
        con.execute("ALTER TABLE usage_magpie_cursor ADD COLUMN cursor_version INTEGER NOT NULL DEFAULT 0")


def _parse_iso_utc(ts: str | None) -> datetime | None:
    if not ts or not isinstance(ts, str):
        return None
    raw = ts.strip()
    if not raw:
        return None
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _read_cursor_from_con(con: sqlite3.Connection, since_day: str) -> datetime | None:
    try:
        row = con.execute(
            "SELECT last_ts_utc, complete FROM usage_magpie_cursor "
            "WHERE since_day <= ? AND complete = 1 AND last_ts_utc != '' "
            "ORDER BY last_ts_utc DESC LIMIT 1",
            (since_day,),
        ).fetchone()
    except sqlite3.OperationalError:
        try:
            row = con.execute(
                "SELECT last_ts_utc, 1 FROM usage_magpie_cursor "
                "WHERE since_day <= ? AND last_ts_utc != '' ORDER BY last_ts_utc DESC LIMIT 1",
                (since_day,),
            ).fetchone()
        except sqlite3.Error:
            return None
    except sqlite3.Error:
        return None
    if row and (dt := _parse_iso_utc(row[0])) is not None:
        return dt
    return None


def _read_resume_state_from_con(con: sqlite3.Connection, since_day: str) -> tuple[int, datetime | None]:
    try:
        row = con.execute(
            "SELECT resume_offset, resume_since_utc FROM usage_magpie_cursor "
            "WHERE since_day = ? AND complete = 0 AND resume_offset > 0",
            (since_day,),
        ).fetchone()
    except sqlite3.OperationalError:
        try:
            row = con.execute(
                "SELECT resume_offset, '' FROM usage_magpie_cursor "
                "WHERE since_day = ? AND complete = 0 AND resume_offset > 0",
                (since_day,),
            ).fetchone()
        except sqlite3.Error:
            return 0, None
    except sqlite3.Error:
        return 0, None
    if not row:
        return 0, None
    return (int(row[0]) if row[0] else 0, _parse_iso_utc(row[1]))


def _read_cursor_version_from_con(con: sqlite3.Connection, since_day: str) -> int:
    try:
        row = con.execute(
            "SELECT cursor_version FROM usage_magpie_cursor WHERE since_day = ?",
            (since_day,),
        ).fetchone()
    except sqlite3.Error:
        return 0
    return int(row[0]) if row and row[0] is not None else 0


def read_magpie_cursor(
    db_path: Path,
    since_day: str,
    *,
    default_since_day: str | None = None,
    incremental: bool = True,
) -> datetime | None:
    """Read the last synced Magpie timestamp when incremental mode is enabled and history is complete."""
    if not incremental or not db_path.exists() or db_path.stat().st_size == 0:
        return None
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None
    with closing(con):
        return _read_cursor_from_con(con, since_day)


def read_magpie_resume_state(db_path: Path, since_day: str, *, incremental: bool = True) -> tuple[int, datetime | None]:
    """Return saved (resume_offset, resume_since_dt) for an incomplete Magpie sync."""
    if not incremental or not db_path.exists() or db_path.stat().st_size == 0:
        return 0, None
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return 0, None
    with closing(con):
        return _read_resume_state_from_con(con, since_day)


def read_magpie_resume_offset(db_path: Path, since_day: str, *, incremental: bool = True) -> int:
    """Return saved pagination offset for an incomplete initial Magpie backfill."""
    offset, _ = read_magpie_resume_state(db_path, since_day, incremental=incremental)
    return offset


def read_magpie_cursor_version(db_path: Path, since_day: str) -> int:
    """Return the persisted cursor_version for since_day, or 0 if absent."""
    if not db_path.exists() or db_path.stat().st_size == 0:
        return 0
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return 0
    with closing(con):
        return _read_cursor_version_from_con(con, since_day)


def read_magpie_sync_snapshot(
    db_path: Path,
    since_day: str,
    *,
    incremental: bool = True,
) -> tuple[int, datetime | None, datetime | None, int]:
    """Read (resume_offset, resume_since_dt, cursor_dt, cursor_version) in a single read transaction."""
    if not db_path.exists() or db_path.stat().st_size == 0:
        return 0, None, None, 0
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return 0, None, None, 0
    with closing(con):
        try:
            con.execute("BEGIN")
        except sqlite3.Error:
            return 0, None, None, 0
        resume_offset, resume_since_dt = _read_resume_state_from_con(con, since_day) if incremental else (0, None)
        cursor_dt = None if (not incremental or resume_offset > 0) else _read_cursor_from_con(con, since_day)
        cursor_version = _read_cursor_version_from_con(con, since_day)
        return resume_offset, resume_since_dt, cursor_dt, cursor_version


def effective_magpie_since(since_dt: datetime, cursor_dt: datetime | None) -> datetime:
    """Return incremental cutoff with a small overlap window to avoid boundary misses."""
    if cursor_dt is None:
        return since_dt
    return max(since_dt, cursor_dt - MAGPIE_CURSOR_OVERLAP)


def max_magpie_row_dt(
    rows: list[dict[str, Any]],
    parse_ts: Callable[[str | None], datetime | None],
) -> datetime | None:
    """Return the newest valid timestamp among fetched Magpie rows."""
    newest: datetime | None = None
    for row in rows:
        if not isinstance(row, dict):
            continue
        dt = parse_ts(row.get("t"))
        if dt is not None and (newest is None or dt > newest):
            newest = dt
    return newest


def fetch_magpie_usage_rows(
    *,
    magpie_url: str,
    since_dt: datetime | None = None,
    start_offset: int = 0,
    page_size: int = 500,
    max_pages: int = 500,
    timeout: float = 10.0,
    max_seconds: float | None = None,
    pagination: dict[str, Any] | None = None,
    resume_state: dict[str, int] | None = None,
    parse_ts: Callable[[str | None], datetime | None] = _parse_iso_utc,
) -> list[dict[str, Any]]:
    """Fetch recent usage rows from local Magpie API with --noproxy semantics and early stop."""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    collected: list[dict[str, Any]] = []
    offset = max(0, start_offset)
    reason = None
    pages = 0
    deadline = (time.monotonic() + max_seconds) if max_seconds is not None else None
    for _ in range(max_pages):
        req_timeout = timeout
        if deadline is not None:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                reason = "time_budget"
                break
            req_timeout = min(timeout, max(0.5, remaining))
        query = urlencode({"period": "30d", "limit": page_size, "offset": offset})
        req = urllib.request.Request(f"{magpie_url}?{query}")
        try:
            with opener.open(req, timeout=req_timeout) as resp:
                data = json.load(resp)
        except (OSError, ValueError):
            reason = "fetch_error"
            break
        pages += 1
        rows = data.get("rows") if isinstance(data, dict) else None
        if not isinstance(rows, list):
            reason = "invalid_response"
            break
        more = data.get("has_more", data.get("hasMore"))
        total = data.get("total")
        if type(more) is not bool and type(total) is int:
            more = offset + len(rows) < total
        if not rows:
            if more is True:
                reason = "empty_page"
            break
        reached_cutoff = False
        for row in rows:
            if not isinstance(row, dict):
                continue
            dt = parse_ts(row.get("t"))
            if since_dt is not None and dt is not None and dt < since_dt:
                reached_cutoff = True
                continue
            collected.append(row)
        if reached_cutoff or more is False or (more is not True and len(rows) < page_size):
            break
        offset += len(rows)
    else:
        reason = "page_limit"
    if resume_state is not None:
        resume_state["next_offset"] = offset
    if pagination is not None:
        pagination.update(truncated=reason is not None, reason=reason, pages=pages)
    elif reason:
        print(f"Magpie usage incomplete ({reason}, {pages} pages)", file=sys.stderr)
    return collected


def fetch_incremental_magpie(
    db_path: Path,
    since_day: str,
    since_dt: datetime,
    *,
    default_since_day: str | None = None,
    incremental: bool = True,
    fetch_fn: Callable[..., list[dict[str, Any]]],
    magpie_url: str,
    pagination: dict[str, Any],
    max_seconds: float | None = None,
) -> tuple[list[dict[str, Any]], datetime | None]:
    """Read Magpie cursor, fetch only rows since (cursor - overlap), and return (rows, prev_cursor)."""
    _ = default_since_day
    resume_offset, resume_since_dt, cursor_dt, cursor_version = read_magpie_sync_snapshot(
        db_path, since_day, incremental=incremental
    )
    fetch_since = effective_magpie_since(since_dt, cursor_dt or resume_since_dt)
    resume_state: dict[str, int] = {}
    fetch_kwargs: dict[str, Any] = {
        "magpie_url": magpie_url,
        "since_dt": fetch_since,
        "pagination": pagination,
        "resume_state": resume_state,
    }
    if resume_offset > 0:
        fetch_kwargs["start_offset"] = resume_offset
    if resume_since_dt is not None:
        pagination["_resume_since_dt"] = resume_since_dt
    pagination["_cursor_version"] = cursor_version
    if max_seconds is not None:
        fetch_kwargs["max_seconds"] = max_seconds
    rows = fetch_fn(**fetch_kwargs)
    if "next_offset" in resume_state:
        pagination["_next_offset"] = resume_state["next_offset"]
    return rows, cursor_dt


def commit_magpie_cursor(
    con: sqlite3.Connection,
    since_day: str,
    rows: list[dict[str, Any]],
    prev_cursor: datetime | None,
    pagination: dict[str, Any],
    parse_ts: Callable[[str | None], datetime | None],
    *,
    discovery_complete: bool = True,
    cursor_ceiling: datetime | None = None,
) -> None:
    """Advance the persisted Magpie cursor or save resumable backfill offset on budget truncation."""
    next_offset = int(pagination.pop("_next_offset", 0) or 0)
    resume_since_dt = pagination.pop("_resume_since_dt", None)
    expected_version = pagination.pop("_cursor_version", None)
    if not discovery_complete:
        return
    row_max = max_magpie_row_dt(rows, parse_ts)
    if row_max is not None and cursor_ceiling is not None and row_max > cursor_ceiling:
        row_max = cursor_ceiling
    if pagination.get("truncated"):
        if pagination.get("reason") in ("time_budget", "page_limit") and next_offset > 0:
            write_magpie_cursor(
                con,
                since_day,
                row_max,
                complete=False,
                resume_offset=next_offset,
                resume_since_dt=prev_cursor or resume_since_dt,
                expected_version=expected_version,
            )
        return
    next_cursor = row_max or prev_cursor or resume_since_dt
    has_partial = (
        con.execute("SELECT 1 FROM usage_magpie_cursor WHERE since_day = ?", (since_day,)).fetchone() is not None
    )
    if next_cursor is not None or has_partial:
        write_magpie_cursor(
            con,
            since_day,
            next_cursor,
            complete=True,
            resume_offset=0,
            resume_since_dt=None,
            expected_version=expected_version,
        )


def write_magpie_cursor(
    con: sqlite3.Connection,
    since_day: str,
    cursor_dt: datetime | None,
    *,
    complete: bool = True,
    resume_offset: int = 0,
    resume_since_dt: datetime | None = None,
    expected_version: int | None = None,
) -> None:
    """Advance the persisted Magpie high-water mark inside the caller's transaction."""
    ensure_cursor_table(con)
    existing = con.execute(
        "SELECT last_ts_utc, cursor_version FROM usage_magpie_cursor WHERE since_day = ?",
        (since_day,),
    ).fetchone()
    db_version = int(existing[1]) if existing and existing[1] is not None else 0
    if expected_version is not None and db_version != expected_version:
        return
    prev = _parse_iso_utc(existing[0]) if existing else None
    target = cursor_dt.astimezone(timezone.utc) if cursor_dt is not None else None
    if prev is not None and (target is None or prev > target):
        target = prev
    stamp = target.isoformat(timespec="microseconds").replace("+00:00", "Z") if target is not None else ""
    resume_since_stamp = (
        resume_since_dt.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        if resume_since_dt is not None
        else ""
    )
    con.execute(
        "INSERT OR REPLACE INTO usage_magpie_cursor "
        "(since_day, last_ts_utc, complete, resume_offset, resume_since_utc, cursor_version) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (since_day, stamp, 1 if complete else 0, max(0, int(resume_offset)), resume_since_stamp, db_version + 1),
    )
