#!/usr/bin/env python3
"""Run Pika's hourly checks and print a private report for the patrol agent."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import time

if __package__:
    from .sqlite_utils import local_reader, open_reader
    from . import (
        command_center,
        event_watcher,
        health_watchdog,
        inbox_cards,
        patrol_engine,
        pika_usage_ledger,
        playbooks,
        project_state,
    )
else:
    from sqlite_utils import local_reader, open_reader
    import command_center
    import event_watcher
    import health_watchdog
    import inbox_cards
    import patrol_engine
    import pika_usage_ledger
    import playbooks
    import project_state


QUICK_TIMEOUT = 4
CODE_ROOT = patrol_engine.private_config.WORKSPACE_ROOT
WINDOW_LIMIT = 12
ITEM_LIMIT = 15


def attempt(operation, *args, **kwargs):
    try:
        return operation(*args, **kwargs)
    except Exception as exc:
        # Raw exception messages can contain private paths, command arguments or content.
        return {"status": "degraded", "error": type(exc).__name__}


def check_health(heal):
    observed_at = datetime.now(timezone.utc).timestamp()
    results = health_watchdog.inspect_all(health_watchdog.ROOT, heal=heal)
    state_db = health_watchdog.ROOT / ".pika-feishu/watchdog_state.sqlite"
    receipt = attempt(
        lambda: {
            "alerts": health_watchdog.format_alert(
                results, state_db, commit=False, record=True, observed_at=observed_at
            ),
        }
    )
    pending = [row for row in receipt.get("alerts", []) if row["kind"] == "failure"]
    alerts = [f"- {row['message']}" + (f" 排查命令 `{row['command']}`" if row["command"] else "") for row in pending]
    degraded = "error" in receipt or any(
        result.status not in {"ok", "healed", "starting"} for result in results.values()
    )
    return {
        "status": "degraded" if degraded else "ok",
        "checks": {name: {"status": result.status, "summary": result.summary} for name, result in results.items()},
        "alert_text": "\n".join(alerts),
        "pending_alerts": pending,
        "ack_command": health_watchdog.ack_command(state_db, pending) if pending else None,
        **({"alert_error": receipt["error"]} if "error" in receipt else {}),
    }


def compact_text(value, limit=240):
    text = " ".join(value.split()) if isinstance(value, str) else ""
    return text if len(text) <= limit else text[: limit - 1] + "…"


def collect():
    with closing(patrol_engine.open_db()) as db:
        result = attempt(patrol_engine.collect_signals, db, timeout=5)
        now = int(time.time())
        due = [
            row["proposal_id"]
            for row in patrol_engine.list_proposals(db, "snoozed")
            if (row["snooze_until"] or 0) <= now
        ]
        proposals = []
        for proposal_id in result.get("new_proposal_ids", []):
            row = patrol_engine.get_proposal(db, proposal_id)
            if row:
                proposals.append(
                    {
                        "proposal_id": proposal_id,
                        "source": row["source"],
                        "title": row["title"],
                        "summary": compact_text(row["summary"]),
                        "excerpt": compact_text(row["draft_text"], 600),
                    }
                )
    return {
        **result,
        "new_proposals": proposals,
        "due_snoozed_proposal_ids": due,
        "source_summaries": summarize_sources(result),
    }


def summarize_sources(collection):
    summaries = {}
    for name, row in collection.get("sources", {}).items():
        summary = {key: row[key] for key in ("status", "last_seen", "changed", "error") if key in row}
        data = row.get("data")
        if name == "lark_brain_freshness" and isinstance(data, dict):
            summary["freshness"] = {
                key: data[key] for key in (*health_watchdog.SOURCES, "newest", "knowledge_as_of") if key in data
            }
        elif name == "lark_brain_catch_up" and isinstance(data, dict):
            summary["records"] = len(data["needs_attention"])
        elif isinstance(data, list):
            summary["records"] = len(data)
            if name == "orca_work":
                summary["workers"] = [
                    {key: worker.get(key) for key in ("id", "dispatchId", "title", "state")}
                    for worker in data[:ITEM_LIMIT]
                ]
        summaries[name] = summary
    return summaries


def recent_windows():
    view = command_center.parse_worktree_ps(
        command_center._orca_json(
            "worktree",
            "ps",
            "--since",
            "7d",
            "--environment",
            "local",
            timeout=QUICK_TIMEOUT,
        )
    )
    sessions = [
        row for row in view["sessions"] if isinstance(row["path"], str) and Path(row["path"]).is_relative_to(CODE_ROOT)
    ]
    sessions.sort(key=lambda row: row["status"] != "working")
    return {
        "windows": [
            {key: row[key] for key in ("workspace", "path", "agent_type", "status", "session_id")}
            for row in sessions[:WINDOW_LIMIT]
        ],
        "window_count": len(sessions),
        "windows_truncated": view["truncated"] or len(sessions) > WINDOW_LIMIT,
    }


def open_items(source):
    if source.get("status") == "ok":
        rows, truncated = source["data"], False
    else:
        view = command_center._orca_json(
            "bot",
            "item",
            "list",
            "--bot",
            "pika",
            "--limit",
            "100",
            "--environment",
            "local",
            timeout=QUICK_TIMEOUT,
        )
        rows, truncated = command_center._rows(view, "items"), bool(view.get("nextCursor"))
    active = [row for row in rows if row.get("status") not in {"done", "canceled"}]
    active.sort(key=lambda row: row.get("status") != "needs_you")
    return {
        "items": [
            {
                **{key: row.get(key) for key in ("id", "number", "title", "status", "snoozedUntil")},
                "detail": compact_text(row.get("description") or row.get("doneMeans")),
            }
            for row in active[:ITEM_LIMIT]
        ],
        "item_count": len(active),
        "items_truncated": truncated or len(active) > ITEM_LIMIT,
    }


def match_playbooks(proposals, items):
    query = "\n".join(
        " ".join(value for value in row.values() if isinstance(value, str)) for row in [*proposals, *items]
    )
    matches = playbooks.match_playbooks(query) if query else []
    return {
        "status": "ok",
        "matches": [
            {
                "id": book["id"],
                "title": book["title"],
                "audience": book["audience"],
                "summary": compact_text(book["content"].partition("## 修订沉淀")[0], 400),
            }
            for book in matches
        ],
    }


def project_signals():
    rows = project_state.list_projects()
    active = sorted(
        (row for row in rows if row["status"] != "done"), key=lambda row: (row["deadline"] or "9999", row["id"])
    )
    return {
        "status": "ok",
        "project_count": len(rows),
        "active": [
            {key: row[key] for key in ("id", "name", "status", "deadline", "next_action", "blockers")}
            for row in active[:ITEM_LIMIT]
        ],
    }


def event_signals(db_path=None, *, patrol_db_path=None):
    """Consume committed events with an hourly cursor independent of delivery and scanning."""
    source = "hourly_sentinel_events"
    events = []
    errors = {}
    freshness = {}
    path = Path(db_path or event_watcher.DEFAULT_DB)
    if not path.is_file():
        return {
            "status": "degraded",
            "events": [],
            "action_needed": False,
            "freshness": {},
            "errors": {"sentinel": "StateUnavailable"},
        }
    patrol_db_path = patrol_db_path or path.with_name(patrol_engine.DEFAULT_DB.name)
    cursor_db = patrol_engine.open_db(patrol_db_path)
    with closing(cursor_db) as patrol, closing(open_reader(path, timeout_ms=2000)) as reader:
        # Serialize consumers in patrol_state. The read-only snapshot never claims sentinel work.
        with patrol_engine.write_transaction(patrol), reader:
            reader.execute("BEGIN")
            row = patrol.execute("SELECT last_seen FROM patrol_watermarks WHERE source=?", (source,)).fetchone()
            previous = int(row[0]) if row else 0
            last = previous
            for last, fingerprint, payload in reader.execute(
                """SELECT seq, fingerprint, payload
                    FROM sentinel_event_feed WHERE seq > ? ORDER BY seq""",
                (previous,),
            ):
                try:
                    item = json.loads(payload)
                    if (
                        not isinstance(item, dict)
                        or item.get("fingerprint") != fingerprint
                        or not all(isinstance(item.get(key), str) for key in ("kind", "summary"))
                    ):
                        raise ValueError("invalid event")
                    key = inbox_cards.source_key(item)
                    events.append({**item, "source_key": key} if key else item)
                except (ValueError, TypeError, AttributeError, RecursionError):
                    errors["invalid_events"] = errors.get("invalid_events", 0) + 1
            snapshot = reader.execute(
                "SELECT cursor, updated_at FROM watermarks WHERE source=?", ("lark_brain_freshness",)
            ).fetchone()
            if snapshot:
                try:
                    cursor = json.loads(snapshot[0])
                    if not isinstance(cursor, dict):
                        raise ValueError("invalid freshness watermark")
                    freshness = cursor.get("freshness_snapshot")
                    if freshness is None:  # watermark written by an older sentinel
                        freshness = {key: cursor[key] for key in event_watcher.BRAIN_CHANNELS if key in cursor}
                    if not isinstance(freshness, dict):
                        raise ValueError("invalid freshness snapshot")
                    freshness["updated_at"] = snapshot[1]
                except (ValueError, TypeError, RecursionError):
                    freshness = {}
                    errors["freshness"] = "InvalidWatermark"
            if last != previous:
                patrol.execute(
                    """INSERT INTO patrol_watermarks(source, last_seen, updated_at) VALUES (?, ?, ?)
                    ON CONFLICT(source) DO UPDATE SET last_seen=excluded.last_seen, updated_at=excluded.updated_at""",
                    (source, str(last), int(time.time())),
                )
    return {
        "status": "degraded" if errors else "ok",
        "events": events,
        "action_needed": bool(events),
        "freshness": freshness,
        **({"errors": errors} if errors else {}),
    }


def inbox_signals(db_path=None):
    path = Path(db_path or event_watcher.DEFAULT_DB)
    rows = []
    if path.exists():
        with closing(local_reader(path, timeout=2.0)) as db:
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='inbox_cards'").fetchone():
                rows = db.execute("""SELECT source_key, status, message_id, title, send_reserved_at
                    FROM inbox_cards
                    ORDER BY updated_at DESC, card_id""").fetchall()
    now = time.time()
    return {
        "status": "ok",
        "active": sum(row[1] == "active" for row in rows),
        "pending_quiet": sum(row[1] == "pending_quiet" for row in rows),
        "source_keys": sorted({row[0] for row in rows}),
        "cards": [
            {
                "source_key": key,
                "status": status,
                "message_id": mid,
                "title": title,
                "delivery_unconfirmed": status in {"pending_quiet", "pending_debounce"}
                and mid is None
                and reserved is not None
                and now - reserved >= inbox_cards.SEND_RETRY_WINDOW,
            }
            for key, status, mid, title, reserved in rows
        ],
    }


def usage_ledger_signals():
    today_bj = datetime.now(pika_usage_ledger.BEIJING).strftime("%Y-%m-%d")
    collected = pika_usage_ledger.collect_all(since_day=today_bj, include_quota=True, incremental=True)
    snap = pika_usage_ledger.ledger_status_snapshot()
    return {
        "status": "ok",
        "inserted_events": collected.get("inserted_events", 0),
        "today": snap.get("today", {}),
        "latest_quota": snap.get("latest_quota", {}),
    }


def run_cycle(heal=True):
    health = {"alert_text": "", "pending_alerts": [], "ack_command": None, **attempt(check_health, heal)}
    collection = attempt(collect)
    proposals = collection.get("new_proposals", [])
    signals = {
        "status": collection["status"],
        "sources": collection.get("source_summaries", {}),
        "new_proposal_ids": collection.get("new_proposal_ids", []),
        "new_proposals": proposals,
        "due_snoozed_proposal_ids": collection.get("due_snoozed_proposal_ids", []),
    }
    if "error" in collection:
        signals["error"] = collection["error"]

    windows = attempt(recent_windows)
    items = attempt(open_items, collection.get("sources", {}).get("orca_items", {}))
    errors = {name: value["error"] for name, value in (("windows", windows), ("items", items)) if "error" in value}
    sitrep = {
        "status": "degraded" if errors else "ok",
        "errors": errors,
        **{key: value for part in (windows, items) for key, value in part.items() if key not in {"status", "error"}},
    }
    report = {
        "health": health,
        "signals": signals,
        "sitrep": sitrep,
        "playbooks": attempt(match_playbooks, proposals, sitrep.get("items", [])),
        "projects": attempt(project_signals),
        "events": attempt(event_signals),
        "inbox_cards": attempt(inbox_signals),
        "usage_ledger": attempt(usage_ledger_signals),
    }
    return {"status": "degraded" if any(part["status"] == "degraded" for part in report.values()) else "ok", **report}


def render_text(report):
    lines = ["Pika 巡查 · " + ("完成" if report["status"] == "ok" else "部分结果待核对")]
    health, signals, sitrep = (report[name] for name in ("health", "signals", "sitrep"))
    checks = {"ok": "正常", "healed": "已恢复", "starting": "启动中"}
    health_text = " · ".join(
        f"{name} {checks.get(row['status'], '待核对')}" for name, row in health.get("checks", {}).items()
    )
    lines.append("健康 · " + (health_text or "巡检未完成"))
    if health["alert_text"]:
        lines.append("待发送故障告警\n" + health["alert_text"])
        lines.append("飞书送达后执行确认\n" + health["ack_command"])
    lines.append(f"增量 · {len(signals['new_proposal_ids'])} 条新候选")
    for proposal in signals["new_proposals"][:3]:
        lines.append(f"- {proposal['title']}")
    if signals["due_snoozed_proposal_ids"]:
        lines.append("暂缓到期待重发 · " + "、".join(signals["due_snoozed_proposal_ids"]))
    failed = [name for name, row in signals["sources"].items() if row["status"] != "ok"]
    if failed or signals.get("error"):
        lines.append("采集待核对 · " + ("、".join(failed) or "巡查状态库"))
    counts = (sitrep.get("window_count", "待核对"), sitrep.get("item_count", "待核对"))
    lines.append(f"战情 · 活跃窗口 {counts[0]} · 在途事项 {counts[1]}")
    lines.append(f"项目 · {report['projects'].get('project_count', '待核对')}")
    events = report["events"]
    lines.append(f"新事件 · {len(events.get('events', []))} 条" if events["status"] == "ok" else "事件来源待核对")
    inbox = report["inbox_cards"]
    lines.append(
        f"收件箱 · 活跃 {inbox['active']} 张 · 静默待发 {inbox['pending_quiet']} 张"
        if inbox["status"] == "ok"
        else "收件箱待核对"
    )
    usage = report.get("usage_ledger")
    if isinstance(usage, dict) and usage.get("status") == "ok":
        today = usage.get("today") or {}
        buckets = (usage.get("latest_quota") or {}).get("buckets") or {}
        q_parts = []
        if "gemini-5h" in buckets:
            q_parts.append(f"5h {buckets['gemini-5h']['remaining_pct']:.0f}%")
        if "gemini-weekly" in buckets:
            q_parts.append(f"7d {buckets['gemini-weekly']['remaining_pct']:.0f}%")
        q_text = (" · Gemini水位 " + " / ".join(q_parts)) if q_parts else ""
        lines.append(f"用量 · 今日 ${today.get('cost_usd', 0.0):.2f}（{today.get('calls', 0)} 次）{q_text}")
    matches = report["playbooks"].get("matches", [])
    if matches:
        lines.append("参考做法 · " + "、".join(book["title"] for book in matches))
    elif report["playbooks"]["status"] == "degraded":
        lines.append("参考做法 · 读取失败")
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--heal", action=argparse.BooleanOptionalAction, default=True, help="安全自愈飞书监听，默认开启"
    )
    parser.add_argument("--json", action="store_true", help="输出一份紧凑 JSON")
    args = parser.parse_args(argv)
    report = run_cycle(heal=args.heal)
    print(json.dumps(report, ensure_ascii=False, separators=(",", ":")) if args.json else render_text(report))


if __name__ == "__main__":
    main()
