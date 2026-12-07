"""Incremental high-water mark cursor for Magpie usage pagination."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import sys
from typing import Any, Callable
from urllib.parse import urlencode
import urllib.request

MAGPIE_CURSOR_OVERLAP = timedelta(seconds=60)

CURSOR_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS usage_magpie_cursor (
    since_day TEXT PRIMARY KEY,
    last_ts_utc TEXT NOT NULL,
    complete INTEGER NOT NULL DEFAULT 1
);
"""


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


def read_magpie_cursor(db_path: Path, since_day: str, *, default_since_day: str) -> datetime | None:
    """Read the last synced Magpie timestamp for default_since_day once historical sync is complete."""
    if since_day != default_since_day or not db_path.exists() or db_path.stat().st_size == 0:
        return None
    try:
        con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=5.0)
    except sqlite3.Error:
        return None
    with closing(con):
        try:
            row = con.execute(
                "SELECT last_ts_utc, complete FROM usage_magpie_cursor "
                "WHERE since_day <= ? AND complete = 1 ORDER BY last_ts_utc DESC LIMIT 1",
                (since_day,),
            ).fetchone()
        except sqlite3.OperationalError:
            try:
                row = con.execute(
                    "SELECT last_ts_utc, 1 FROM usage_magpie_cursor "
                    "WHERE since_day <= ? ORDER BY last_ts_utc DESC LIMIT 1",
                    (since_day,),
                ).fetchone()
            except sqlite3.Error:
                return None
        except sqlite3.Error:
            return None
        if not row:
            return None
        if (dt := _parse_iso_utc(row[0])) is not None:
            return dt
        try:
            ev_row = con.execute("SELECT MAX(ts_utc) FROM usage_events WHERE source LIKE 'magpie%'").fetchone()
            if ev_row and (dt := _parse_iso_utc(ev_row[0])) is not None:
                return dt
        except sqlite3.Error:
            pass
    return None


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
    page_size: int = 500,
    max_pages: int = 500,
    timeout: float = 10.0,
    pagination: dict[str, Any] | None = None,
    parse_ts: Callable[[str | None], datetime | None] = _parse_iso_utc,
) -> list[dict[str, Any]]:
    """Fetch recent usage rows from local Magpie API with --noproxy semantics and early stop."""
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    collected: list[dict[str, Any]] = []
    offset = 0
    reason = None
    pages = 0
    for _ in range(max_pages):
        query = urlencode({"period": "30d", "limit": page_size, "offset": offset})
        req = urllib.request.Request(f"{magpie_url}?{query}")
        try:
            with opener.open(req, timeout=timeout) as resp:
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
    default_since_day: str,
    fetch_fn: Callable[..., list[dict[str, Any]]],
    magpie_url: str,
    pagination: dict[str, Any],
) -> tuple[list[dict[str, Any]], datetime | None]:
    """Read Magpie cursor, fetch only rows since (cursor - overlap), and return (rows, prev_cursor)."""
    cursor_dt = read_magpie_cursor(db_path, since_day, default_since_day=default_since_day)
    fetch_since = effective_magpie_since(since_dt, cursor_dt)
    rows = fetch_fn(magpie_url=magpie_url, since_dt=fetch_since, pagination=pagination)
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
) -> None:
    """Advance the persisted Magpie cursor when pagination and discovery completed without truncation."""
    if pagination.get("truncated") or not discovery_complete:
        return
    next_cursor = max_magpie_row_dt(rows, parse_ts) or prev_cursor
    write_magpie_cursor(con, since_day, next_cursor, complete=True)


def write_magpie_cursor(
    con: sqlite3.Connection,
    since_day: str,
    cursor_dt: datetime | None,
    *,
    complete: bool = True,
) -> None:
    """Advance the persisted Magpie high-water mark inside the caller's transaction."""
    existing = con.execute(
        "SELECT last_ts_utc FROM usage_magpie_cursor WHERE since_day = ?",
        (since_day,),
    ).fetchone()
    prev = _parse_iso_utc(existing[0]) if existing else None
    target = cursor_dt.astimezone(timezone.utc) if cursor_dt is not None else None
    if prev is not None and (target is None or prev > target):
        target = prev
    stamp = target.isoformat(timespec="microseconds").replace("+00:00", "Z") if target is not None else ""
    con.execute(
        "INSERT OR REPLACE INTO usage_magpie_cursor (since_day, last_ts_utc, complete) VALUES (?, ?, ?)",
        (since_day, stamp, 1 if complete else 0),
    )
