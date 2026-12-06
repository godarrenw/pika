#!/usr/bin/env python3
"""Build a short morning or evening decision card for Pika's owner."""

from __future__ import annotations

import argparse


SLOTS = {"morning": "早间决策简报", "evening": "晚间决策简报"}


def _parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate = commands.add_parser("generate")
    send = commands.add_parser("send")
    for command in (generate, send):
        command.add_argument("--slot", choices=SLOTS, default="morning")
    format_flags = generate.add_mutually_exclusive_group()
    format_flags.add_argument("--json", action="store_true")
    format_flags.add_argument("--markdown", action="store_true")
    send.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


# argparse can finish a help request before loading the collection and delivery modules.
if __name__ == "__main__":
    cli_args = _parse_args(None)

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import html
import json
import os
from pathlib import Path
import time

if __package__:
    from . import approval_cards, command_center, health_watchdog, patrol_engine, project_state
else:
    import approval_cards
    import command_center
    import health_watchdog
    import patrol_engine
    import project_state

from feishu_card import card_config, card_header


PROJECT_DIR = project_state.ROOT / "memory/projects"
SEND_DB = patrol_engine.DEFAULT_DB.with_name("digest_state.sqlite")
OWNER_TIMEZONE = timezone(timedelta(hours=8))
MAX_CHARS = 900
DUE_LOOKAHEAD = 14
DECISION_LIMIT = 3
PENDING_PROPOSALS_SQL = """SELECT proposal_id, title, summary, urgency
    FROM proposals WHERE status='pending'
    ORDER BY CASE urgency WHEN 'high' THEN 0 ELSE 1 END, created_at, proposal_id
    LIMIT ?"""


def _today():
    return datetime.now(OWNER_TIMEZONE).date()


def _pending(path):
    if not path.is_file():
        return []
    with closing(patrol_engine.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        return patrol_engine._rows(db, PENDING_PROPOSALS_SQL, (DECISION_LIMIT,))


def _projects(directory, today):
    projects, errors = (
        project_state.load_projects_safe()
        if directory == PROJECT_DIR
        else project_state.load_projects_safe(project_dir=directory)
    )
    rows = []
    for project in projects:
        if project["status"] == "done":
            continue
        deadline = project["deadline"]
        remaining = (date.fromisoformat(deadline) - today).days if deadline else None
        blocker = "、".join(project["blockers"])
        if (remaining is not None and remaining <= DUE_LOOKAHEAD) or blocker:
            rows.append({"title": project["name"], "days_left": remaining, "blocker": blocker})
    rows.sort(key=lambda row: row["days_left"] if row["days_left"] is not None else float("inf"))
    return rows, len(errors)


def _needs_decision(item, now_ms):
    until = item.get("snoozedUntil")
    return item.get("status") == "needs_you" and not (isinstance(until, (int, float)) and until > now_ms)


def _health():
    results = health_watchdog.inspect_all(health_watchdog.ROOT, heal=False)
    abnormal, unknown = [], []
    for name, result in results.items():
        if result.status == "starting":
            unknown.append(result.summary)
        elif result.status not in {"ok", "healed"}:
            abnormal.extend(issue.message for issue in result.issues if issue.message)
            if not result.issues:
                abnormal.append(result.summary or name)
    return {"issues": abnormal, "unverified": unknown, "checked": bool(results)}


def collect_snapshot(*, today=None, project_dir=PROJECT_DIR, patrol_db=patrol_engine.DEFAULT_DB):
    today = today or _today()
    jobs = {
        "orca": lambda: command_center.collect_sitrep(since="1d"),
        "proposals": lambda: _pending(Path(patrol_db)),
        "projects": lambda: _projects(Path(project_dir), today),
        "health": _health,
    }
    values, errors = {}, {}
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        pending = {name: pool.submit(job) for name, job in jobs.items()}
        for name, future in pending.items():
            try:
                values[name] = future.result()
            except Exception as exc:
                errors[name] = type(exc).__name__

    sitrep = values.get("orca", {})
    orca_errors = sitrep.get("errors", {})
    if "pika_items" in orca_errors:
        errors["orca_items"] = "unavailable"
    if "worktree_ps" in orca_errors:
        errors["sessions"] = "unavailable"

    now_ms = time.time() * 1000
    needs = [
        {"title": row.get("title"), "detail": row.get("doneMeans") or row.get("description"), "kind": "事项"}
        for row in sitrep.get("items", [])
        if _needs_decision(row, now_ms)
    ]
    approvals = [
        {"title": row["title"], "detail": row["summary"], "kind": "提案"} for row in values.get("proposals", [])
    ]
    # Give both decision queues a place when both have entries.
    decisions = [*needs[:2], *approvals, *needs[2:]][:DECISION_LIMIT]
    sessions = [row for row in sitrep.get("sessions", []) if not row.get("restored_unconfirmed")]
    sessions.sort(key=lambda row: row.get("status") != "working")
    projects, invalid = values.get("projects", ([], 0))
    if invalid:
        errors["projects"] = f"{invalid} 个项目文件读取失败"
    return {
        "date": today.isoformat(),
        "needs_you": decisions,
        "projects_and_sessions": {
            "projects": projects,
            "sessions": sessions[:3],
            "workspace_count": len(sitrep.get("workspaces", [])),
            "working_count": sum(row.get("status") == "working" for row in sessions),
        },
        "health": values.get("health", {}),
        "errors": errors,
    }


def _inline(value, limit):
    value = " ".join(value.split()) if isinstance(value, str) else ""
    parts, size = [], 0
    for index, char in enumerate(value):
        part = "\\" + char if char in "\\`*_~[]" else html.escape(char, quote=False)
        if size + len(part) + (index < len(value) - 1) > limit:
            parts.append("…")
            break
        parts.append(part)
        size += len(part)
    return "".join(parts)


def _project_line(project):
    days = project.get("days_left")
    if days is None:
        due = ""
    elif days < 0:
        due = f"逾期 {-days} 天"
    elif days == 0:
        due = "今天截止"
    else:
        due = f"剩 {days} 天"
    parts = [_inline(project.get("title"), 36), due, _inline(project.get("blocker"), 52)]
    return "- " + " · ".join(filter(None, parts))


def _session_line(session):
    workspace = session.get("workspace")
    if isinstance(workspace, str) and workspace.startswith("/"):
        workspace = Path(workspace).name
    status = {"working": "进行中", "idle": "最近活跃"}.get(session.get("status"), "")
    return "- " + " · ".join(
        filter(
            None,
            (
                _inline(workspace, 34) or "工作会话",
                status,
                _inline(session.get("last_said"), 48),
            ),
        )
    )


def _markdown(snapshot, budget):
    errors = snapshot.get("errors", {})
    decisions = snapshot.get("needs_you", [])[:DECISION_LIMIT]
    if decisions:
        decision_header = "**需要你决定**"
    elif any(name in errors for name in ("orca", "orca_items", "proposals")):
        decision_header = "**待决事项暂未查全**"
    else:
        decision_header = "**暂无待决事项**"
    lines = [decision_header]
    for row in decisions:
        title = _inline(row.get("title"), 50) or "待处理事项"
        detail = _inline(row.get("detail"), 48)
        lines.append("- " + " · ".join(filter(None, (_inline(row.get("kind"), 8), title, detail))))
    if decisions and any(name in errors for name in ("orca", "orca_items", "proposals")):
        lines.append("部分待决事项暂未查全。")

    progress = snapshot.get("projects_and_sessions", {})
    lines.extend(("", "**项目与工作区**"))
    health = snapshot.get("health", {})
    health_notes = health.get("issues", []) + health.get("unverified", [])
    if health_notes:
        summary = _inline("、".join(health_notes[:2]), 105)
        extra = f"等 {len(health_notes)} 项" if len(health_notes) > 2 else ""
        health_line = f"**基础设施** · {summary}{extra}"
    else:
        health_line = "**基础设施** · " + ("正常" if health.get("checked") else "暂未核实")
    reserved = len(health_line) + 2

    progress_lines = [_project_line(row) for row in progress.get("projects", [])[:3]]
    if "orca" in errors or "sessions" in errors:
        progress_lines.append("工作区暂未查全。")
    else:
        progress_lines.append(
            f"近期工作区 {progress.get('workspace_count', 0)} 个 · 进行中 {progress.get('working_count', 0)} 个会话"
        )
    if "projects" in errors:
        progress_lines.append("部分项目记录暂未读到。")
    progress_lines.extend(_session_line(row) for row in progress.get("sessions", [])[:3])
    for line in progress_lines:
        if len("\n".join([*lines, line])) + reserved <= budget:
            lines.append(line)
    return "\n".join([*lines, "", health_line])


def build_digest_card(snapshot, *, slot="morning"):
    if slot not in SLOTS:
        raise ValueError("简报时段必须是 morning 或 evening")
    day = _inline(snapshot.get("date") or _today().isoformat(), 10)
    title = SLOTS[slot]
    return {
        "schema": "2.0",
        "config": card_config(),
        "header": card_header(title, "blue" if slot == "morning" else "turquoise", subtitle=day),
        "body": {"elements": [{"tag": "markdown", "content": _markdown(snapshot, MAX_CHARS - len(title + day))}]},
    }


def digest_key(day, slot):
    if slot not in SLOTS:
        raise ValueError("简报时段必须是 morning 或 evening")
    return approval_cards._key("daily-digest", f"{day.isoformat()}:{slot}")


def _send_db(path):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.close(os.open(path, os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600))
    return patrol_engine.connect(path, timeout=5)


def _reserved_digest(path, key):
    path = Path(path)
    if not path.is_file():
        return None
    with closing(patrol_engine.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='digest_sends'").fetchone():
            return db.execute(
                "SELECT body, reserved_at, message_id FROM digest_sends WHERE idempotency_key=?",
                (key,),
            ).fetchone()
    return None


def _can_retry(reserved_at):
    return 0 <= time.time() - reserved_at < approval_cards.SEND_RETRY_WINDOW


def send_digest(snapshot=None, *, slot="morning", today=None, dry_run=False, state_db=SEND_DB, lark_runner=None):
    if not dry_run and not approval_cards.OWNER_ID:
        raise ValueError("PIKA_OWNER_OPEN_ID is required to send the digest")
    """Reserve one immutable card per local day and slot before attempting delivery."""
    today = today or _today()
    key = digest_key(today, slot)
    receipt = {"idempotency_key": key, "recipient": approval_cards.OWNER_ID}
    if dry_run:
        reserved = _reserved_digest(state_db, key)
        if reserved is not None:
            body, reserved_at, mid = reserved
            preview = {**receipt, "card": json.loads(body)}
            if mid:
                return {**preview, "status": "already_sent", "message_id": mid}
            status = "retry_pending" if _can_retry(reserved_at) else "retry_expired"
            return {**preview, "status": status}
    if snapshot is None:
        snapshot = collect_snapshot(today=today)
    card = build_digest_card({**snapshot, "date": today.isoformat()}, slot=slot)
    if dry_run:
        return {**receipt, "status": "dry_run", "card": card}

    with closing(_send_db(state_db)) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS digest_sends (
            idempotency_key TEXT PRIMARY KEY, body TEXT NOT NULL,
            reserved_at REAL NOT NULL, message_id TEXT)""")
        with patrol_engine.write_transaction(db):
            db.execute(
                "INSERT OR IGNORE INTO digest_sends VALUES (?, ?, ?, NULL)",
                (key, approval_cards._json(card), time.time()),
            )

        with patrol_engine.write_transaction(db):
            body, reserved_at, mid = db.execute(
                "SELECT body, reserved_at, message_id FROM digest_sends WHERE idempotency_key=?",
                (key,),
            ).fetchone()
            if mid:
                return {**receipt, "status": "already_sent", "message_id": mid}
            # A timed-out send may have been delivered. Retry only while Feishu
            # still deduplicates the exact same request.
            if not _can_retry(reserved_at):
                raise RuntimeError("简报发送回执待核对，飞书去重窗口已结束")
            delivery = approval_cards._send_message(
                "--user-id",
                approval_cards.OWNER_ID,
                key,
                "--msg-type",
                "interactive",
                "--content",
                body,
                runner=lark_runner,
            )
            mid = delivery["message_id"]
            db.execute("UPDATE digest_sends SET message_id=? WHERE idempotency_key=?", (mid, key))
            return {**receipt, "status": "sent", "message_id": mid}


def _run(args):
    today = _today()
    if args.command == "send":
        result = send_digest(slot=args.slot, today=today, dry_run=args.dry_run)
        print(json.dumps(result, ensure_ascii=False))
        return
    card = build_digest_card(collect_snapshot(today=today), slot=args.slot)
    if args.json:
        print(json.dumps(card, ensure_ascii=False))
    else:
        print(f"# {card['header']['title']['content']}\n")
        print(card["body"]["elements"][0]["content"])


def main(argv=None):
    _run(_parse_args(argv))


if __name__ == "__main__":
    _run(cli_args)
