"""Run the Feishu bridge deployment checks on a disposable SQLite snapshot."""

import argparse
import base64
from contextlib import closing, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import re
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import traceback
from unittest.mock import patch
import uuid

import bridge
import hotpool
import orca_runtime
import topic_ledger
import windows

BUDGET_SECONDS = 5
# The deployment entry point owns inbox; the other tables are owned by their
# respective schema helpers. Probe columns because CREATE IF NOT EXISTS accepts
# an existing table even if its layout is stale.
_COLUMNS = {
    "inbox": "ticket, mid, event, state",
    "rooms": "marker, room, started, session, title",
    "routes": "ticket, marker, method, created, brief",
    "active_topics": "chat, alias",
    "work": "ticket, mid, scope, created, question, owner_chat, worker, parent, seen",
    "supplement_quotes": "ticket, quote",
    "supplement_sources": "ticket, sender, media",
    "thread_roots": "chat, alias, root",
    "history": "scope, mid, created, question, answer",
    "choices": "nonce, ticket, chat, card, question, options, selected",
    "progress_cards": "ticket, mode, card, stage, ping_at, task_title, task_summary, actions_text, translation_pending",
    "progress_posts": "ticket, kind, body, reserved, mid, thread",
    "progress_stages": "ticket, digest",
    "progress_uncertain": "ticket, operation",
    "final_intents": "ticket, digest, reserved",
    "final_text_formats": "ticket, format, attempt",
    "warm_windows": "session, agent, model, effort, created, state",
    "warm_launch": "slot, request, session, created",
    "topic_ledger": "topic_key, kind, label, value, updated_at",
    "preclaim_dispatch": "ticket, payload, delivered, legacy_read",
}
_LISTENER = re.compile(
    r"^(?:(?:\S*/)?python(?:\d+(?:\.\d+)*)?(?:\s+-[uIBEsSPqOb]+)*\s+)?"
    r'(?:(?:\S*/)?bridge\.py|"[^"]*/bridge\.py")\s+listen\s*$',
    re.I,
)
_PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGMQ6DjwHwAEXAJY2TdFNAAAAABJRU5ErkJggg=="
)


class CheckFailure(RuntimeError):
    pass


class DeadlineExceeded(Exception):
    pass


def _require(condition, message):
    if not condition:
        raise CheckFailure(message)


def _snapshot(source_path, db, deadline):
    uri = Path(source_path).resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=0.25)) as source:

        def check_deadline(status, remaining, total):
            if time.monotonic() >= deadline:
                raise CheckFailure(f"SQLite backup exceeded {BUDGET_SECONDS}s (status {status})")

        source.backup(db, pages=256, sleep=0.025, progress=check_deadline)


def _schema_report(db):
    (version,) = db.execute("PRAGMA user_version").fetchone()
    tables = sorted(
        name
        for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type='table'")
        if not name.startswith("sqlite_")
    )
    missing_tables = sorted(_COLUMNS.keys() - set(tables))
    missing_columns = {}
    for table in sorted(_COLUMNS.keys() & set(tables)):
        present = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
        missing = sorted(set(_COLUMNS[table].split(", ")) - present)
        if missing:
            missing_columns[table] = missing
    return {
        "user_version": version,
        "tables": tables,
        "missing_tables": missing_tables,
        "missing_columns": missing_columns,
    }


def _snapshot_and_schema(source_path, db, deadline, schemas):
    _snapshot(source_path, db, deadline)
    # The backup is the source schema at the same instant as the data being tested.
    schemas["source_schema"] = _schema_report(db)
    with db:
        db.execute("""CREATE TABLE IF NOT EXISTS inbox(
            ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)""")
        for schema in (
            windows.schema,
            bridge.conversation.schema,
            bridge.choices.schema,
            bridge.progress.schema,
            bridge.progress_columns,
            hotpool.schema,
            topic_ledger.schema,
            bridge.preclaim_schema,
        ):
            schema(db)
        schemas["snapshot_schema"] = _schema_report(db)
        for table, columns in _COLUMNS.items():
            try:
                db.execute(f"SELECT {columns} FROM {table} LIMIT 0")
            except sqlite3.OperationalError as exc:
                raise sqlite3.OperationalError(f"{table}: {exc}") from exc
    return "read-only SQLite backup and bridge schema checks passed"


def _event(chat, sender, *, mention=False, root=""):
    return {
        "type": bridge.EVENT,
        "chat_type": "group",
        "chat_id": chat,
        "message_type": "text",
        "message_id": "om_" + uuid.uuid4().hex,
        "sender_type": "user",
        "sender_id": sender,
        "content": "@Pika canary" if mention else "canary",
        "mentions": [{"id": bridge.BOT}] if mention else [],
        "create_time": str(time.time_ns() // 1_000_000),
        "root_id": root,
    }


def _permissions(db):
    chat = "oc_" + uuid.uuid4().hex
    sender = "ou_" + uuid.uuid4().hex
    inactive_root = "om_" + uuid.uuid4().hex
    before = db.execute("SELECT chat,alias FROM active_topics ORDER BY chat,alias").fetchall()
    for root in ("", inactive_root):
        for mention in (False, True):
            event = _event(chat, sender, mention=mention, root=root)
            scenario = ("inactive topic" if root else "group main chat") + (" with @Pika" if mention else "")
            _require(bridge.accepts(event, bridge.JOINED) is False, f"accepts() allowed {scenario}")
            accepted = bridge.record_live(db, event, bridge.JOINED, int(event["create_time"]))
            after = db.execute("SELECT chat,alias FROM active_topics ORDER BY chat,alias").fetchall()
            _require(before == after, f"{scenario} changed active_topics")
            _require(accepted is False, f"record_live() admitted {scenario}")
            _require(
                not db.execute("SELECT 1 FROM inbox WHERE mid=?", (event["message_id"],)).fetchone(),
                f"record_live() queued {scenario}",
            )
    return "ordinary group and inactive topic rejected with and without @Pika"


def _delivery(db):
    chat = "oc_" + uuid.uuid4().hex
    root = "om_" + uuid.uuid4().hex
    _require(bridge.AUTO_TOPIC_GROUPS, "AUTO_TOPIC_GROUPS is empty")
    auto_chat = min(bridge.AUTO_TOPIC_GROUPS)
    authorized = _event(chat, "ou_" + uuid.uuid4().hex, mention=True, root=root)
    automatic = _event(auto_chat, bridge.OWNER)
    sessions = [str(uuid.uuid4()), str(uuid.uuid4())]
    # Retain the copied schema and history. Only synthetic inbox items and
    # synthetic warm sessions should be processed in the sandbox.
    with db:
        db.execute("UPDATE inbox SET state='done' WHERE state IN ('intake','queued','claimed')")
        db.execute("UPDATE warm_windows SET state='retired' WHERE state='ready'")
        bridge.conversation.activate(db, {"chat_id": chat, "message_id": root})
        db.executemany(
            "INSERT INTO warm_windows VALUES (?,?,?,?,?,'ready')",
            [
                (session, windows.QUICK_AGENT, windows.QUICK_MODEL, windows.QUICK_EFFORT, int(time.time()))
                for session in sessions
            ],
        )
    for event, staging in ((authorized, False), (automatic, True)):
        _require(
            bridge.record_live(db, event, bridge.JOINED, int(event["create_time"]), staging=staging),
            "an authorized test event was rejected at intake",
        )

    prompts = {}

    def sandbox_orca(*args, timeout=None):
        if args[:2] == ("bot", "chats"):
            return {"chats": [{"id": session, "agent": windows.QUICK_AGENT} for session in sessions]}
        if args[:2] == ("chat", "rename") and args[3] in sessions:
            return {}
        if args[:2] == ("agent", "send") and args[2].removeprefix("orca_session_id:") in sessions:
            session = args[2].removeprefix("orca_session_id:")
            if session not in prompts:
                prompts[session] = args[3]
                return {"status": "accepted", "receipt": {"orcaSessionId": session}}
        raise AssertionError("unexpected Orca operation in the delivery sandbox")

    def sandbox_rpc(method, params, **kwargs):
        if method == "agentSession.options" and params.get("sessionId") in sessions:
            return {"current": {"model": windows.QUICK_MODEL, "effort": windows.QUICK_EFFORT}}
        if method == "agentSession.history" and params.get("sessionId") in sessions:
            return {
                "page": {
                    "working": False,
                    "hasOlder": False,
                    "items": [{"itemId": "init", "body": {"role": "user", "blocks": [{"text": windows.INIT_PROMPT}]}}],
                    "latestTurn": {"turn": {"userItemId": "init"}},
                }
            }
        raise AssertionError("unexpected Orca RPC in the delivery sandbox")

    def sandbox_feishu(argv, **kwargs):
        if argv[:6] == [bridge.CLI, "im", "reactions", "create", "--message-id", automatic["message_id"]]:
            return b'{"ok":true}'
        raise AssertionError("unexpected Feishu operation in the delivery sandbox")

    log = io.StringIO()
    with (
        patch.dict(os.environ, {"PIKA_HOTPOOL": "1"}),
        patch.object(subprocess, "Popen", side_effect=AssertionError("external process blocked in sandbox")),
        patch.object(subprocess, "check_output", sandbox_feishu),
        patch.object(socket, "socket", side_effect=AssertionError("external socket blocked in sandbox")),
        patch.object(socket, "getaddrinfo", side_effect=AssertionError("DNS blocked in sandbox")),
        patch.object(windows, "cli", sandbox_orca),
        patch.object(hotpool, "_local_cli", sandbox_orca),
        patch.object(hotpool, "replenish_async"),
        patch.object(orca_runtime, "call", sandbox_rpc),
        redirect_stderr(log),
        redirect_stdout(log),
    ):
        bridge.deliver(db, {"group": bridge.JOINED, "owner_dm": False})

    for event, topic in ((authorized, root), (automatic, automatic["message_id"])):
        row = db.execute(
            """SELECT i.ticket,i.state,p.delivered,r.session,r.room,w.state
            FROM inbox i LEFT JOIN preclaim_dispatch p USING(ticket)
            LEFT JOIN routes t USING(ticket) LEFT JOIN rooms r USING(marker)
            LEFT JOIN warm_windows w ON w.session=r.session WHERE i.mid=?""",
            (event["message_id"],),
        ).fetchone()
        scenario = "auto-topic group" if event is automatic else "active group topic"
        _require(
            row and row[1:3] == ("claimed", 1),
            f"{scenario} did not complete deliver() and preclaim: {log.getvalue().strip()}",
        )
        ticket, _, _, session, room, warm_state = row
        _require(room == f"group/{event['chat_id']}/delegated/{topic}", f"{scenario} routed to the wrong topic")
        _require(
            session in sessions and session in prompts and ticket in prompts[session],
            f"{scenario} did not dispatch through a validated warm window",
        )
        _require(warm_state in (None, "claimed"), f"{scenario} left its bound warm window available")
    return "both group routes preclaimed and dispatched with validated warm windows"


def _triage(db):
    chat = "oc_" + uuid.uuid4().hex
    first = _event(chat, bridge.OWNER, mention=True)
    feedback = dict(_event(chat, bridge.OWNER, root=first["message_id"]), content="空白太多")
    social = dict(_event(chat, bridge.OWNER, root=first["message_id"]), content="谢谢大家")
    delivered = []
    with db:
        db.execute("UPDATE inbox SET state='done' WHERE state IN ('intake','queued','claimed')")

    def materialize(conn, marker):
        with conn:
            conn.execute("UPDATE rooms SET session=? WHERE marker=? AND session IS NULL", (str(uuid.uuid4()), marker))
        return conn.execute("SELECT session FROM rooms WHERE marker=?", (marker,)).fetchone()[0]

    with (
        patch.object(
            bridge, "hand_to_chat", side_effect=lambda _, ticket, session, prompt: delivered.append((ticket, session))
        ),
        patch.object(windows, "materialize", side_effect=materialize),
        patch.object(bridge, "acknowledge"),
        patch.object(bridge, "finish_typing"),
        patch.object(subprocess, "Popen", side_effect=AssertionError("external process blocked in sandbox")),
        patch.object(socket, "socket", side_effect=AssertionError("external socket blocked in sandbox")),
        patch.object(bridge.triage, "_model_decision", side_effect=AssertionError("unexpected model call")),
    ):
        for event in (first, feedback, social):
            _require(
                bridge.record_live(db, event, bridge.JOINED, int(event["create_time"])),
                "active-topic fixture failed intake",
            )
            bridge.deliver(db, {"group": bridge.JOINED})
            if event is first:
                with db:
                    db.execute("UPDATE inbox SET state='done' WHERE mid=?", (first["message_id"],))
    _require(
        len(delivered) == 2 and delivered[0][1] == delivered[1][1],
        "owner feedback did not reuse the initial topic window, or social chatter was dispatched",
    )
    _require(
        db.execute("SELECT state FROM inbox WHERE mid=?", (feedback["message_id"],)).fetchone() == ("claimed",),
        "owner feedback was not dispatched",
    )
    _require(
        db.execute("SELECT state FROM inbox WHERE mid=?", (social["message_id"],)).fetchone() == ("done",),
        "social chatter was not ignored",
    )
    return "unmentioned owner feedback reused its topic window and social chatter was ignored"


def _local_image(db, temp_path):
    with db:
        db.execute("UPDATE inbox SET state='done' WHERE state IN ('intake','queued','claimed')")
    event = dict(
        _event("oc_" + uuid.uuid4().hex, bridge.OWNER, mention=True),
        message_type="image",
        content=json.dumps({"image_key": "img_canary"}),
    )
    _require(bridge.record_live(db, event, bridge.JOINED, int(event["create_time"])), "image event failed intake")
    extract = bridge.media.extract_media_event

    def download(argv, **kwargs):
        _require(argv[1:3] == ["im", "+messages-resources-download"], "unexpected Feishu resource call")
        _require(argv[argv.index("--message-id") + 1] == event["message_id"], "download has wrong message ID")
        _require(argv[argv.index("--file-key") + 1] == "img_canary", "download has wrong image key")
        output = argv[argv.index("--output") + 1]
        (Path(kwargs["cwd"]) / output).write_bytes(_PNG)
        return subprocess.CompletedProcess(
            argv,
            0,
            json.dumps(
                {
                    "ok": True,
                    "data": {
                        "file_name": "canary.png",
                        "saved_path": Path(output).name,
                        "size_bytes": len(_PNG),
                    },
                }
            ),
            "",
        )

    with (
        patch.object(bridge, "PRIVATE", Path(temp_path)),
        patch.object(bridge, "acknowledge_queued"),
        patch.object(
            bridge.media,
            "extract_media_event",
            side_effect=lambda event, **kwargs: extract(event, lark_runner=download, **kwargs),
        ),
        patch.object(windows, "materialize", return_value=str(uuid.uuid4())),
        patch.object(bridge, "hand_to_chat") as send,
        patch.object(subprocess, "Popen", side_effect=AssertionError("external process blocked in sandbox")),
        patch.object(socket, "socket", side_effect=AssertionError("external socket blocked in sandbox")),
    ):
        bridge.deliver(db, {"group": bridge.JOINED})
    send.assert_called_once()
    payload = json.loads(send.call_args.args[-1].splitlines()[-1])
    attachments = payload["media"]["attachments"]
    _require(len(attachments) == 1 and attachments[0]["kind"] == "image", "image missing in the Orca payload")
    path = Path(attachments[0]["path"])
    _require(
        path.is_relative_to(Path(temp_path).resolve()) and path.read_bytes() == _PNG,
        "image fixture was not stored intact in the private sandbox",
    )
    _require(path.stat().st_mode & 0o777 == 0o600, "image fixture permissions are not private")
    return "image intake downloaded the fixed local PNG and delivered its private path in the Orca payload"


def _card():
    def has_tag(node, tag):
        if isinstance(node, dict):
            return node.get("tag") == tag or any(has_tag(value, tag) for value in node.values())
        return isinstance(node, list) and any(has_tag(value, tag) for value in node)

    text = "```markdown\n## Canary\n\n正在验收"
    stage = "**Canary**\n\n正在验收"
    plan = "**当前计划**\n- ✅ 核对\n- 🔄 验收"
    milestone = "已核对初稿"
    detail = "最近更新 09:05 · Gemini 4 Hydrogen · 正在核对"
    for finished, plan_text, summary, expected in [
        (False, plan, "**Canary**", ["正在验收", plan, "**最新进展**\n" + milestone, detail]),
        (False, "", "**Canary**", ["正在验收", "**最新进展**\n" + milestone, detail]),
        (True, plan, stage, [plan, "**最新进展**\n" + milestone, detail]),
    ]:
        card = json.loads(
            bridge.progress.card(text, finished=finished, plan_text=plan_text, milestone=milestone, live_detail=detail)
        )
        _require(isinstance(card, dict), "progress.card() did not produce a JSON object")
        _require(card.get("schema") == "2.0", "progress card must use Card 2.0")
        _require(
            card.get("config") == {"update_multi": True, "width_mode": "compact"},
            "progress card must use shared updates and compact width",
        )
        body = card.get("body")
        elements = body.get("elements") if isinstance(body, dict) else None
        _require(not has_tag(card, "button"), "Card 2.0 contains an unexpected button")
        _require(
            isinstance(elements, list) and len(elements) == 2,
            "Card 2.0 must contain exactly the summary and process panel",
        )
        _require(elements[0] == {"tag": "markdown", "content": summary}, "incorrect progress summary")
        panel = elements[1]
        _require(
            isinstance(panel, dict)
            and panel.get("tag") == "collapsible_panel"
            and panel.get("expanded") is (not finished)
            and panel.get("header") == {"title": {"tag": "plain_text", "content": "执行计划与过程"}},
            "process panel must be expanded while running and collapsed when finished",
        )
        blocks = panel.get("elements")
        _require(
            isinstance(blocks, list)
            and len(blocks) == len(expected)
            and all(
                isinstance(el, dict) and el.get("tag") == "markdown" and isinstance(el.get("content"), str)
                for el in blocks
            ),
            "process panel must contain Markdown blocks",
        )
        _require(
            [el["content"] for el in blocks[:-1]] == expected[:-1],
            "Card 2.0 must isolate stage, plan or milestone and live status Markdown",
        )
        _require(
            blocks[-1]
            == {"tag": "markdown", "text_size": "notation", "content": f"<font color='grey'>{expected[-1]}</font>"},
            "live status must use grey notation",
        )
    active = json.loads(
        bridge.progress.card(
            "正在核对",
            ticket="canary",
            title="模板升级",
            task_summary="核对演示模板升级进度",
            totem_label="☕ 咖啡",
            plan_text=plan,
            live_detail=detail,
        )
    )
    goal, stage, panel, totem, footer = active["body"]["elements"]
    _require(
        active["header"]["title"]["content"] == "任务进度 · 模板升级"
        and goal["content"] == "**任务**：核对演示模板升级进度"
        and stage["content"] == "正在核对",
        "task goal must precede the live stage",
    )
    _require(
        panel["tag"] == "collapsible_panel" and panel["elements"][0]["content"] == plan,
        "task plan must stay in its collapsible panel",
    )
    _require(
        totem["text_size"] == footer["text_size"] == "notation"
        and "素材图腾：☕ 咖啡（跨群贴此表情收素材）" in totem["content"]
        and detail in footer["content"],
        "totem and live status must be readable footer lines",
    )
    actions_trail = "**最近动作**\n- ✅ 读取 windows.py（1s）"
    trail_card = json.loads(
        bridge.progress.card(
            "正在核对",
            finished=True,
            actions_text=actions_trail,
            live_detail=detail,
        )
    )
    trail_panel = trail_card["body"]["elements"][1]
    _require(
        trail_panel["tag"] == "collapsible_panel"
        and trail_panel["expanded"] is False
        and trail_panel["elements"][0]["content"] == actions_trail,
        "finished card must preserve action trail inside collapsed panel",
    )
    table = "| 检查 | 结果 |\n| --- | --- |\n| 卡片 | 通过 |"
    _require(bridge.progress.classify_reply_format(table) == "card", "Markdown table should use Card 2.0")
    reply = json.loads(bridge.progress.reply_card(table))
    _require(
        "header" not in reply and reply["body"]["elements"] == [{"tag": "markdown", "content": table}],
        "Markdown reply card should contain just the rendered reply",
    )
    return "progress Card 2.0 shows the task goal, stage, plan and totem, and supports table Markdown replies"


def _live_orca():
    # Use the exact template validator and a read-only RPC over the local Unix
    # socket. The adapter avoids the CLI's environment routing and 40s timeout.
    result = orca_runtime.call("automation.show", {"id": windows.WINDOW_AUTOMATION}, timeout=2)
    _require(
        isinstance(result, dict) and isinstance(result.get("automation"), dict),
        "local Orca did not return the quick window template",
    )
    with patch.object(windows, "cli", return_value=result) as cli:
        _require(
            windows.quick_window_available() is True,
            "quick window template must match Antigravity Hydrogen Medium with Fast disabled",
        )
        cli.assert_called_once_with("automations", "show", "--id", windows.WINDOW_AUTOMATION)
    return "local Unix socket and Antigravity Hydrogen Medium template verified"


def _listener(expected=1):
    result = subprocess.run(
        ["/bin/ps", "-ww", "-axo", "pid=,stat=,command="], capture_output=True, text=True, timeout=1, check=True
    )
    processes = [line.split(maxsplit=2) for line in result.stdout.splitlines() if line.strip()]
    _require(any(len(row) == 3 and row[0].isdigit() for row in processes), "ps returned no process inventory")
    pids = [
        pid
        for pid, status, command in (row for row in processes if len(row) == 3)
        if pid.isdigit() and not status.startswith("Z") and _LISTENER.fullmatch(command)
    ]
    _require(
        len(pids) == expected,
        f"expected {expected} active bridge.py listen process(es), found {len(pids)}; PIDs " + ", ".join(pids),
    )
    return f"{len(pids)} active bridge.py listen process(es), PIDs " + ", ".join(pids)


def _failed_check(name, exc, start):
    frames = traceback.extract_tb(exc.__traceback__)
    frame = frames[-1]
    if len(frames) > 1 and frame.filename == __file__ and frame.name in ("_require", "_timeout"):
        frame = frames[-2]
    return {
        "name": name,
        "status": "failed",
        "detail": f"{type(exc).__name__}: {exc}",
        "location": f"{Path(frame.filename).name}:{frame.lineno}",
        "duration_ms": round((time.monotonic() - start) * 1000, 3),
    }


def run(source_path, *, skip_live_orca=False, expected_listeners=1):
    start = time.monotonic()
    deadline = start + BUDGET_SECONDS
    checks = []

    def skip(name, reason):
        checks.append({"name": name, "status": "skipped", "detail": reason, "duration_ms": 0.0})

    def check(name, fn, *args):
        started = time.monotonic()
        try:
            if started >= deadline:
                raise DeadlineExceeded(f"exceeded the {BUDGET_SECONDS}s canary budget")
            detail = fn(*args)
        except (
            AssertionError,
            DeadlineExceeded,
            OSError,
            RuntimeError,
            sqlite3.Error,
            ValueError,
            KeyError,
            TypeError,
            subprocess.SubprocessError,
        ) as exc:
            checks.append(_failed_check(name, exc, started))
            return False
        checks.append(
            {
                "name": name,
                "status": "passed",
                "detail": detail,
                "duration_ms": round((time.monotonic() - started) * 1000, 3),
            }
        )
        return True

    with (
        tempfile.TemporaryDirectory(prefix="pika-canary-") as tmp,
        patch.object(bridge.feishu_direct, "get_default_client", return_value=None),
    ):
        with closing(sqlite3.connect(Path(tmp) / "bridge.sqlite", timeout=0.25)) as db:
            schemas = {"source_schema": None, "snapshot_schema": None}
            snapshot_ok = check("snapshot_and_schema", _snapshot_and_schema, source_path, db, deadline, schemas)
            checks[-1].update(schemas)
            if snapshot_ok:
                check("inactive_topic_permissions", _permissions, db)
                check("group_delivery", _delivery, db)
                check("active_topic_triage", _triage, db)
                check("local_image_ingress", _local_image, db, tmp)
            else:
                skip("inactive_topic_permissions", "SQLite snapshot is unavailable or incompatible")
                skip("group_delivery", "SQLite snapshot is unavailable or incompatible")
                skip("active_topic_triage", "SQLite snapshot is unavailable or incompatible")
                skip("local_image_ingress", "SQLite snapshot is unavailable or incompatible")
            check("progress_card", _card)
    if skip_live_orca:
        skip("live_orca", "disabled by --skip-live-orca")
    else:
        check("live_orca", _live_orca)
    check("single_listener", _listener, expected_listeners)
    return {
        "ok": all(item["status"] != "failed" for item in checks),
        "elapsed_ms": round((time.monotonic() - start) * 1000),
        "checks": checks,
    }


def _timeout(signum, frame):
    raise DeadlineExceeded(f"exceeded the {BUDGET_SECONDS}s canary budget")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    run_parser = parser.add_subparsers(dest="command", required=True).add_parser("run")
    run_parser.add_argument("--db", type=Path, default=topic_ledger.DEFAULT_DB)
    run_parser.add_argument("--skip-live-orca", action="store_true")
    run_parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    previous = signal.signal(signal.SIGALRM, _timeout)
    signal.setitimer(signal.ITIMER_REAL, BUDGET_SECONDS)
    started = time.monotonic()
    try:
        report = run(args.db, skip_live_orca=args.skip_live_orca)
    except (DeadlineExceeded, OSError, sqlite3.Error) as exc:
        failure = _failed_check("canary", exc, started)
        report = {"ok": False, "elapsed_ms": round(failure["duration_ms"]), "checks": [failure]}
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
    if args.json:
        print(json.dumps(report, ensure_ascii=False))
    else:
        for item in report["checks"]:
            location = f" [{item['location']}]" if "location" in item else ""
            print(
                f"{item['status'].upper()} {item['name']} ({item['duration_ms']:.3f} ms){location}  "
                f"{item['detail'] or ''}"
            )
            for key in ("source_schema", "snapshot_schema"):
                if item.get(key) is not None:
                    print(f"  {key} {json.dumps(item[key], ensure_ascii=False, sort_keys=True)}")
        print("\033[32mCanary passed\033[0m" if report["ok"] else "Canary failed")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
