"""Offline regression tests for godarrenw/pika#1 (backgroundTasks & queuedMessages)."""

import contextlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import bridge
import bridge_cli
import progress
import progress_monitor
import session_background
import telemetry
from tools import pika_observability


TICKET = "a" * 48
TICKET_Q1 = "b" * 48
TICKET_Q2 = "c" * 48
SESSION = "11111111-1111-4111-8111-111111111111"


def _event(mid="om_task1", chat_type="p2p", chat_id=None, content="修复回归问题"):
    return {
        "type": bridge.EVENT,
        "message_type": "text",
        "sender_type": "user",
        "chat_type": chat_type,
        "chat_id": chat_id or bridge.OWNER_DM_CHAT,
        "sender_id": bridge.OWNER,
        "message_id": mid,
        "create_time": "1800000000000",
        "content": content,
        "mentions": [],
    }


def _seed_ticket(db, ticket, event, *, owner_chat=SESSION, worker=None, created=1800000000000):
    with db:
        db.execute(
            "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
            (ticket, event["message_id"], json.dumps(event)),
        )
        bridge.conversation.register(db, ticket, event, bridge.OWNER_SCOPE)
        db.execute(
            "UPDATE work SET owner_chat=?, worker=?, created=? WHERE ticket=?",
            (owner_chat, worker, created, ticket),
        )


def _history_page(
    *,
    working=False,
    ticket=TICKET,
    turn_id="turn_1",
    user_item_id="user_1",
    background_tasks=None,
    queued_messages=None,
    extra_items=None,
):
    items = [
        {
            "itemId": user_item_id,
            "body": {
                "kind": "message",
                "role": "user",
                "blocks": [{"type": "text", "text": f"飞书收件 {ticket}/主线"}],
            },
        },
        *(extra_items or ()),
    ]
    return {
        "page": {
            "working": working,
            "items": items,
            "latestTurn": {
                "itemId": turn_id,
                "turn": {
                    "turnId": turn_id,
                    "userItemId": user_item_id,
                    "state": "running" if working else "completed",
                },
            },
            "backgroundTasks": background_tasks,
            "queuedMessages": queued_messages or [],
            "actionablePromptIds": [],
        }
    }


class Issue1BackgroundAndQueueTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.stack.enter_context(patch.dict("os.environ", {"HOME": str(self.private)}))
        self.stack.enter_context(
            patch.object(
                telemetry,
                "_history_log",
                pika_observability.Observability("orca-telemetry", private_dir=self.private),
            )
        )
        self.stack.enter_context(
            patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True})
        )
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        self.stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.stack.enter_context(patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fb: fb))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))

    def test_background_tasks_are_shown_and_sanitized(self):
        bg = {
            "state": "monitoring",
            "tasks": [
                {
                    "id": "bg_done",
                    "kind": "command",
                    "description": "completed task",
                    "state": "done",
                },
                {
                    "id": "bg_cmd",
                    "kind": "command",
                    "description": "codex exec /Users/demo/project/run.py --token sk-secret1234567890abcdef",
                    "state": "working",
                },
            ],
        }
        page = _history_page(working=False, background_tasks=bg)
        with (
            patch("telemetry.orca_runtime.call", side_effect=[{"current": {"model": "gemini-4-hydrogen"}}, page]),
        ):
            live_detailed = telemetry.inspect_live(SESSION, TICKET, detailed=True)
        with (
            patch("telemetry.orca_runtime.call", side_effect=[{"current": {"model": "gemini-4-hydrogen"}}, page]),
        ):
            live_public = telemetry.inspect_live(SESSION, TICKET, detailed=False)

        for live in (live_detailed, live_public):
            self.assertTrue(live["worker_active"])
            self.assertIsNone(live["session_idle_seconds"])
            self.assertEqual(len(live["background_tasks"]), 1)
            self.assertEqual(live["action"], "▶ 正在运行后台任务")
            self.assertIn("**后台任务**", live["plan"])
            self.assertNotIn("/Users/demo", live["plan"])
            self.assertNotIn("sk-secret", live["plan"])
            self.assertNotIn("completed task", live["plan"])
        self.assertIn("run.py", live_detailed["plan"])
        self.assertIn("[已隐藏]", live_public["plan"])
        self.assertNotIn("run.py", live_public["plan"])

    def test_reply_guard_downgrades_when_background_tasks_working_and_allows_final(self):
        ev = _event(mid="ombgguard1")
        ev["message_id"] = "om_bgguard1"
        _seed_ticket(self.db, TICKET, ev)
        bg = {
            "state": "monitoring",
            "tasks": [
                {
                    "id": "bg_exec_1",
                    "kind": "command",
                    "description": "codex exec fix issue",
                    "state": "working",
                }
            ],
        }
        commands = []

        def fake_cli(argv, env, **kw):
            commands.append(argv)
            data = {} if "patch" in argv else {"message_id": f"om_card{len(commands)}"}
            return json.dumps({"ok": True, "data": data}).encode()

        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
            patch("telemetry.orca_runtime.call", return_value=_history_page(working=False, background_tasks=bg)),
        ):
            stderr = io.StringIO()
            with patch("sys.stdin", io.StringIO("后台命令仍在运行，先更新进度")), contextlib.redirect_stderr(stderr):
                bridge.act(self.db, TICKET, True, destination="reply")
            payload = json.loads(stderr.getvalue())
            self.assertEqual(payload["downgraded_to"], "update")
            self.assertEqual(payload["reason"], "active_background_tasks")
            self.assertEqual(payload["background_task"], "bg_exec_1")
            self.assertEqual(
                self.db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("claimed",)
            )
            self.assertIsNone(
                self.db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()[0]
            )

            # Explicit --final bypasses backgroundTasks guard and closes green.
            with (
                patch.object(bridge, "open_bridge", return_value=self.db),
                patch.object(self.db, "close"),
                patch("sys.stdin", io.StringIO("强制结单")),
            ):
                bridge_cli.main(["reply", TICKET, "--final"])
            self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("done",))
            self.assertEqual(
                self.db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
                ("green",),
            )

    def test_reply_closes_when_background_tasks_finished_or_history_unavailable(self):
        for tid, mid, side_effect in (
            (TICKET_Q1, "om_donebg1", _history_page(background_tasks={"tasks": [{"id": "bg_1", "state": "done"}]})),
            (TICKET_Q2, "om_errbg1", RuntimeError("offline")),
        ):
            ev = _event(mid=mid)
            _seed_ticket(self.db, tid, ev)
            kwargs = (
                {"side_effect": side_effect} if isinstance(side_effect, Exception) else {"return_value": side_effect}
            )
            with (
                patch.object(
                    bridge.feishu_direct,
                    "cli_check_output",
                    return_value=json.dumps({"ok": True, "data": {"message_id": f"om_fin_{mid}"}}).encode(),
                ),
                patch("telemetry.orca_runtime.call", **kwargs),
                patch("sys.stdin", io.StringIO("已完成")),
            ):
                bridge.act(self.db, tid, True, destination="reply")
            self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (tid,)).fetchone(), ("done",))

    def test_queued_messages_show_position_and_redacted_predecessor_without_quiet_text(self):
        ev_q2 = _event(mid="om_q2", content="排队追问2")
        _seed_ticket(self.db, TICKET_Q2, ev_q2, created=1799999000000)
        bg = {
            "state": "monitoring",
            "tasks": [
                {
                    "id": "bg_99",
                    "kind": "command",
                    "description": "python3 /Users/demo/secret_repo/run_suite.py --token tok_abc123",
                    "state": "working",
                }
            ],
        }
        queue = [
            {
                "messageId": "m0",
                "state": "returned",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "飞书收件 old/x"}]},
            },
            {
                "messageId": "m1",
                "state": "queued",
                "body": {
                    "kind": "message",
                    "role": "user",
                    "blocks": [{"type": "text", "text": f"飞书收件 {TICKET_Q1}/先到"}],
                },
            },
            {
                "messageId": "m2",
                "state": "queued",
                "body": {
                    "kind": "message",
                    "role": "user",
                    "blocks": [{"type": "text", "text": f"飞书收件 {TICKET_Q2}/后到"}],
                },
            },
        ]
        page = _history_page(working=True, ticket=TICKET, background_tasks=bg, queued_messages=queue)

        with patch("telemetry.orca_runtime.call", side_effect=[{"current": {"model": "gemini-4-hydrogen"}}, page]):
            live = telemetry.inspect_live(SESSION, TICKET_Q2, detailed=True)

        self.assertTrue(live["queued"])
        self.assertEqual(live["queue_position"], 2)
        self.assertEqual(live["queue_total"], 2)
        self.assertIn("排队第 2 位", live["queue_summary"])
        self.assertIn("run\\_suite.py", live["queue_summary"])
        self.assertNotIn("/Users/demo", live["queue_summary"])
        self.assertNotIn("tok_abc123", live["queue_summary"])
        self.assertIn("排队第 2 位", live["plan"])
        detail = telemetry.format_live_detail(
            live["model"], [live["action"]], checked_str="10:00:00", quiet_text=progress.QUIET_TEXT, detailed=True
        )
        self.assertIn("排队第 2 位 · 等待前序后台命令完成", detail)
        self.assertNotIn(progress.QUIET_TEXT, detail)
        self.assertEqual(telemetry.mask_sensitive(detail, detailed=True), detail)

        # automatic_first_cards & quiet_update render queue status and never trip 900s idle interruption.
        live["session_idle_seconds"] = 1800
        posted_cards = []

        def fake_cli(argv, env, **kw):
            if "patch" in argv:
                posted_cards.append(json.loads(json.loads(argv[argv.index("--data") + 1])["content"]))
                return b'{"ok":true,"data":{}}'
            posted_cards.append(json.loads(argv[argv.index("--content") + 1]))
            return b'{"ok":true,"data":{"message_id":"om_qcard"}}'

        def activity(_tid):
            return dict(live)

        activity.cache = {}
        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
            patch.object(progress_monitor.time, "time", return_value=1800000100.0),
        ):
            bridge.automatic_first_cards(self.db, activity)
            self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET_Q2,))
            bridge.quiet_updates(self.db, activity)

        self.assertGreaterEqual(len(posted_cards), 1)
        rendered = json.dumps(posted_cards[-1], ensure_ascii=False)
        self.assertIn("排队第 2 位", rendered)
        self.assertNotIn(progress.QUIET_TEXT, rendered)
        self.assertNotIn("处理已中断", rendered)
        self.assertIsNone(
            self.db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET_Q2,)).fetchone()[0]
        )

    def test_dispatch_module_mandates_worker_start_and_background_guard(self):
        dispatch_doc = (Path(__file__).resolve().parent / "prompt_modules" / "dispatch.md").read_text(encoding="utf-8")
        self.assertIn("orca orchestration worker-start", dispatch_doc)
        self.assertIn("bridge.py attach", dispatch_doc)
        self.assertIn("backgroundTasks", dispatch_doc)

    def test_flag_adjacent_absolute_paths_redacted_in_summary_title_and_outbound_cards(self):
        pub = session_background.sanitize_session_text(
            "编译 -I/Users/demo/include", detailed=False, telemetry_mod=telemetry
        )
        det = session_background.sanitize_session_text(
            "编译 -I/Users/demo/include", detailed=True, telemetry_mod=telemetry
        )
        self.assertIn("编译", pub)
        self.assertIn("[已隐藏]", pub)
        self.assertNotIn("/Users", pub)
        self.assertNotIn("demo", pub)
        self.assertNotIn("include", pub)
        self.assertEqual(det, "编译 include")

        for cmd in (
            "编译 -I/home/demo/include",
            "gcc -isystem/Users/demo/inc -L/opt/local/lib -o/tmp/out.o",
            "Review /home/my-demo/private/my_report.txt",
        ):
            out = session_background.sanitize_session_text(cmd, detailed=False, telemetry_mod=telemetry)
            self.assertNotIn("demo", out)
            self.assertNotIn("private", out)
            self.assertNotIn("include", out)
            self.assertNotIn("out.o", out)

        self.assertTrue(telemetry._ABSOLUTE_TITLE_PATH.search("编译 -I/Users/demo/include"))
        self.assertTrue(telemetry._ABSOLUTE_TITLE_PATH.search("编译 -I/home/demo/include"))
        self.assertIsNone(telemetry._ABSOLUTE_TITLE_PATH.search("修复 进度卡/模型 显示"))
        self.assertEqual(telemetry._sanitize_subworker_title("编译 -I/Users/demo/include", 1), "编译 [已隐藏]")
        self.assertEqual(telemetry._sanitize_subworker_title("编译 -I/home/demo/include", 1), "子任务 1")
        self.assertEqual(telemetry.mask_sensitive("编译 -I/Users/demo/include"), "[已隐藏]")

        _seed_ticket(
            self.db,
            TICKET,
            _event(mid="om_flaggrp1", chat_type="group", chat_id=bridge.COMMAND_CHAT, content="群构建"),
            created=1700000000000,
        )
        _seed_ticket(
            self.db,
            TICKET_Q1,
            _event(mid="om_flagdm1", chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, content="私聊构建"),
            created=1700000000000,
        )
        bg = {
            "tasks": [
                {"id": "bg_inc", "kind": "command", "description": "编译 -I/Users/demo/include", "state": "working"}
            ]
        }
        side_effect = [
            {"current": {"model": "gemini-4-hydrogen"}},
            _history_page(working=False, ticket=TICKET, background_tasks=bg),
            {"current": {"model": "gemini-4-hydrogen"}},
            _history_page(working=False, ticket=TICKET_Q1, background_tasks=bg),
        ]
        outbound_cards = []

        def fake_cli(argv, _env, **_kw):
            if "--content" in argv:
                outbound_cards.append(argv[argv.index("--content") + 1])
            return json.dumps({"ok": True, "data": {"message_id": f"om_fcard{len(outbound_cards)}"}}).encode()

        with (
            patch("telemetry.orca_runtime.call", side_effect=side_effect),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
        ):
            bridge.automatic_first_cards(
                self.db, lambda tid: telemetry.inspect_live(SESSION, tid, detailed=(tid == TICKET_Q1))
            )

        self.assertEqual(len(outbound_cards), 2)
        group_card, dm_card = outbound_cards
        for payload in outbound_cards:
            self.assertIn("编译", payload)
            self.assertNotIn("/Users/demo/include", payload)
            self.assertNotIn("/Users", payload)
            self.assertNotIn("demo", payload)
        self.assertIn("[已隐藏]", group_card)
        self.assertNotIn("include", group_card)
        self.assertIn("include", dm_card)

    def test_curl_user_credentials_redacted_without_affecting_plain_dash_u(self):
        for raw in (
            "curl -u alice:s3cr3tPass",
            "curl --user alice:s3cr3tPass",
            "curl --user=alice:s3cr3tPass",
            'curl -u "alice:s3cr3t pass"',
            "curl --proxy-user bob:s3cr3tPass",
            "curl -u :s3cr3tPass",
        ):
            for detailed in (False, True):
                cleaned = session_background.sanitize_session_text(raw, detailed=detailed, telemetry_mod=telemetry)
                self.assertIn("curl", cleaned)
                self.assertIn("[已隐藏]", cleaned)
                for secret in ("s3cr3t", "alice", "bob"):
                    self.assertNotIn(secret, cleaned)

        for safe in ("python -u script.py", "git push -u origin main"):
            for detailed in (False, True):
                self.assertEqual(
                    session_background.sanitize_session_text(safe, detailed=detailed, telemetry_mod=telemetry),
                    safe,
                )

        bg = {
            "tasks": [
                {"id": "bg_curl", "kind": "command", "description": "curl --user alice:s3cr3tPass", "state": "working"}
            ]
        }
        for detailed in (False, True):
            with patch(
                "telemetry.orca_runtime.call",
                side_effect=[{"current": {"model": "gemini-4-hydrogen"}}, _history_page(background_tasks=bg)],
            ):
                live = telemetry.inspect_live(SESSION, TICKET, detailed=detailed)
            self.assertIn("curl", live["plan"])
            self.assertIn("[已隐藏]", live["plan"])
            self.assertNotIn("s3cr3tPass", live["plan"])
            self.assertNotIn("alice", live["plan"])

        _seed_ticket(
            self.db,
            TICKET_Q1,
            _event(mid="om_curldm1", chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, content="接口探测"),
            created=1700000000000,
        )
        sent = []

        def fake_cli(argv, _env, **_kw):
            if "--content" in argv:
                sent.append(argv[argv.index("--content") + 1])
            return json.dumps({"ok": True, "data": {"message_id": "om_curlcard1"}}).encode()

        with (
            patch(
                "telemetry.orca_runtime.call",
                side_effect=[
                    {"current": {"model": "gemini-4-hydrogen"}},
                    _history_page(ticket=TICKET_Q1, background_tasks=bg),
                ],
            ),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
        ):
            bridge.automatic_first_cards(self.db, lambda tid: telemetry.inspect_live(SESSION, tid, detailed=True))
        self.assertEqual(len(sent), 1)
        self.assertIn("curl", sent[0])
        self.assertNotIn("s3cr3tPass", sent[0])
        self.assertNotIn("alice", sent[0])


if __name__ == "__main__":
    unittest.main()
