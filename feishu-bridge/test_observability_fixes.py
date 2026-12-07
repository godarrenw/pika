"""Offline regression tests for observability fixes #2, #3, #4, and #5."""

import contextlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import bridge
import feishu_direct
import progress
import progress_events
import progress_monitor
import task_goal
import telemetry
import ws_events


TICKET = "d" * 48
SESSION = "22222222-2222-4222-8222-222222222222"


def _tool_item(name, state="running", *, call_id="c1", inputs=None, extra=None):
    body = {"kind": "tool-call", "name": name, "state": state, "callId": call_id, "input": inputs or {}}
    if extra:
        body.update(extra)
    return {"itemId": f"item_{call_id}", "turnScope": {"turnItemId": "turn_1"}, "body": body}


def _history(*items):
    return {
        "page": {
            "working": True,
            "items": [
                {
                    "itemId": "u1",
                    "body": {
                        "kind": "message",
                        "role": "user",
                        "blocks": [{"type": "text", "text": f"飞书收件 {TICKET}/主线"}],
                    },
                },
                *items,
            ],
            "latestTurn": {"itemId": "turn_1", "turn": {"turnId": "turn_1", "userItemId": "u1", "state": "running"}},
        }
    }


class ToolSummaryAndCommandFallbackTests(unittest.TestCase):
    def test_detailed_prefers_sanitized_tool_summary_and_descriptive_command_fallback(self):
        items = [
            _tool_item(
                "run_command",
                "completed",
                call_id="c1",
                inputs={
                    "CommandLine": "python3 -c 'print(1)'",
                    "toolSummary": "Inspect /Users/demo/project/telemetry.py with token=sk-secret1234567890abcdef",
                },
            ),
            _tool_item(
                "run_command",
                "completed",
                call_id="c2",
                inputs={"CommandLine": "python3 -c 'print(2)'"},
                extra={"toolSummary": "检查 /Users/demo/repo/.env 权限并对比 bridge.py"},
            ),
            _tool_item(
                "run_command",
                "completed",
                call_id="c3",
                inputs={"CommandLine": "python3 feishu-bridge/canary.py run"},
            ),
            _tool_item(
                "run_command",
                "completed",
                call_id="c4",
                inputs={"CommandLine": "python3 -m tools.pika_policy_lint"},
            ),
            _tool_item(
                "run_command",
                "running",
                call_id="c5",
                inputs={"CommandLine": "ruff check feishu-bridge/"},
            ),
        ]
        with patch(
            "telemetry.orca_runtime.call", side_effect=[{"current": {"model": "gemini-4-hydrogen"}}, _history(*items)]
        ):
            live = telemetry.inspect_live(SESSION, TICKET, detailed=True)

        self.assertIn("Inspect telemetry.py with [已隐藏]", live["actions_text"])
        self.assertIn("检查 [已隐藏] 权限并对比 bridge.py", live["actions_text"])
        self.assertIn("运行 canary.py", live["actions_text"])
        self.assertIn("运行 tools.pika_policy_lint", live["actions_text"])
        self.assertIn("运行 ruff check", live["actions_text"])
        self.assertEqual(live["action"], "▶ 正在运行 ruff check")
        self.assertNotIn("/Users/demo", live["actions_text"])
        self.assertNotIn("sk-secret", live["actions_text"])
        detail = telemetry.format_live_detail(
            live["model"], [live["action"]], checked_str="10:15:00", quiet_text=progress.QUIET_TEXT, detailed=True
        )
        self.assertIn("▶ 正在运行 ruff check", detail)

        # Public mode ignores toolSummary and keeps strict generic labels.
        with patch(
            "telemetry.orca_runtime.call", side_effect=[{"current": {"model": "gemini-4-hydrogen"}}, _history(*items)]
        ):
            public = telemetry.inspect_live(SESSION, TICKET, detailed=False)
        self.assertNotIn("canary.py", public["actions_text"])
        self.assertNotIn("telemetry.py", public["actions_text"])
        self.assertIn("运行 python 脚本", public["actions_text"])


class ShortReplyContextGoalTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))

    def _enqueue(self, mid, content, *, chat_type="p2p", chat_id=None, reply_to=""):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": chat_type,
            "chat_id": chat_id or bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": mid,
            "create_time": "1800000005000",
            "content": content,
            "reply_to": reply_to,
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, mid, json.dumps(ev)),
            )
            bridge.conversation.register(self.db, TICKET, ev, bridge.OWNER_SCOPE)
        return ev

    def test_short_confirmations_use_quoted_or_recent_context_and_reject_vague_magpie(self):
        quote = {
            "available": True,
            "message_id": "om_quote_1",
            "msg_type": "interactive",
            "content": json.dumps(
                {
                    "schema": "2.0",
                    "header": {"title": {"content": "任务进度"}},
                    "body": {
                        "elements": [
                            {"tag": "markdown", "content": "修复 telemetry 刷屏和 listener 报错，是否全部修复？"}
                        ]
                    },
                },
                ensure_ascii=False,
            ),
        }
        ev = self._enqueue("om_short_1", "全部修复", reply_to="om_quote_1")
        ev["_quoted_message"] = quote
        vague = {
            "choices": [
                {"message": {"content": json.dumps({"title": "确认任务", "summary": "用户表示可以，未提供具体任务"})}}
            ]
        }
        with patch.object(task_goal.deepseek_client, "chat_completion", return_value=(vague, None, None)):
            title, summary = bridge.summarize_task_goal(self.db, TICKET, ev)
        self.assertNotIn("确认任务", title)
        self.assertNotIn("未提供具体任务", summary)
        self.assertIn("telemetry", summary)
        self.assertIn("全部修复", summary)

        # Follow-up in same DM using SQLite history when quoted_message is absent.
        t2 = "e" * 48
        with self.db:
            self.db.execute(
                "INSERT INTO history VALUES (?,?,?,?,?)",
                (
                    bridge.OWNER_SCOPE,
                    "om_prev",
                    1800000001000,
                    "排查 bridge-progress.jsonl",
                    "已定位缺少建卡和熔断事件，要不要现在补齐？",
                ),
            )
            ev2 = {
                "type": bridge.EVENT,
                "message_type": "text",
                "sender_type": "user",
                "chat_type": "p2p",
                "chat_id": bridge.OWNER_DM_CHAT,
                "sender_id": bridge.OWNER,
                "message_id": "om_short_2",
                "create_time": "1800000010000",
                "content": "可以",
            }
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (t2, "om_short_2", json.dumps(ev2)),
            )
            bridge.conversation.register(self.db, t2, ev2, bridge.OWNER_SCOPE)
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fb: fb) as ask:
            title2, summary2 = bridge.summarize_task_goal(self.db, t2, ev2)
        self.assertIn("bridge-progress.jsonl", ask.call_args.args[0])
        self.assertIn("缺少建卡和熔断事件", summary2)
        self.assertNotIn("确认任务", title2)

    def test_group_context_excludes_owner_only_and_keeps_substantive_text_direct(self):
        t_priv = "f" * 48
        t_pub = "0" * 48
        scope = json.dumps(["group", bridge.COMMAND_CHAT, ""])
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'owner_only')",
                (t_priv, "om_priv", "{}"),
            )
            self.db.execute(
                "INSERT INTO work(ticket,mid,scope,created,question) VALUES (?,?,?,?,?)",
                (t_priv, "om_priv", scope, 1800000001000, "私人机密任务"),
            )
            ev_pub = {
                "type": bridge.EVENT,
                "message_type": "text",
                "sender_type": "user",
                "chat_type": "group",
                "chat_id": bridge.COMMAND_CHAT,
                "sender_id": bridge.OWNER,
                "message_id": "om_pub",
                "create_time": "1800000005000",
                "content": "好",
            }
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (t_pub, "om_pub", json.dumps(ev_pub)),
            )
            bridge.conversation.register(self.db, t_pub, ev_pub, bridge.OWNER_SCOPE)
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fb: fb):
            _, summary = bridge.summarize_task_goal(self.db, t_pub, ev_pub)
        self.assertNotIn("私人机密任务", summary)
        self.assertFalse(task_goal.needs_context("核对配置"))


class BridgeProgressJsonlTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.stack.enter_context(
            patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True})
        )
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        self.stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.stack.enter_context(patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fb: fb))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))

    def _rows(self):
        path = self.private / "bridge-progress.jsonl"
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()] if path.exists() else []

    def test_progress_lifecycle_retry_circuit_open_and_uncertain_events(self):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_obs1",
            "create_time": "1700000000000",
            "content": "秘密正文 sk-secret1234567890abcdef /Users/demo/private.txt",
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, "om_obs1", json.dumps(ev)),
            )
            bridge.conversation.register(self.db, TICKET, ev, bridge.OWNER_SCOPE)
        cycle = progress_monitor.ProgressPass(bridge)

        def activity(_tid):
            return {"model": "Gemini 4 Hydrogen", "action": "▶ 正在运行命令"}

        calls = []

        def transport(argv, _env, **_kw):
            calls.append(list(argv))
            if len(calls) == 1:
                raise feishu_direct.CliCircuitOpen("circuit_open")
            if "+messages-reply" in argv:
                return json.dumps({"ok": True, "data": {"message_id": "om_cardobs1"}}).encode("utf-8")
            return json.dumps({"ok": True, "data": {}}).encode("utf-8")

        with patch.object(bridge.feishu_direct, "cli_check_output", side_effect=transport):
            # 1. Transient failure -> uncertain triggered + circuit_open logged.
            bridge.automatic_first_cards(self.db, activity, cycle=cycle)
            self.assertEqual(
                self.db.execute("SELECT operation FROM progress_uncertain WHERE ticket=?", (TICKET,)).fetchone(),
                ("card",),
            )
            # 2. Retry succeeds -> api recovered + card created + uncertain recovered.
            cycle.failures[("first", TICKET)] = (1, 0)
            bridge.automatic_first_cards(self.db, activity, cycle=cycle)
            self.assertEqual(
                self.db.execute("SELECT card FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
                ("om_cardobs1",),
            )
            self.assertIsNone(self.db.execute("SELECT 1 FROM progress_uncertain WHERE ticket=?", (TICKET,)).fetchone())
            # 3. Routine quiet_update (no state change, fast) does NOT spam jsonl; bg_started DOES emit.
            progress_events.record_quiet_update(
                bridge,
                None,
                TICKET,
                mid="om_cardobs1",
                stage=progress.FIRST_CARD_TEXT,
                live={"queued": False, "background_tasks": []},
                rebound=False,
                duration_ms=12.0,
                recovery_stages=(),
            )
            progress_events.record_quiet_update(
                bridge,
                None,
                TICKET,
                mid="om_cardobs1",
                stage=progress.FIRST_CARD_TEXT,
                live={"queued": False, "background_tasks": [{"id": "bg1"}]},
                rebound=False,
                duration_ms=25.0,
                recovery_stages=(),
            )
            # 4. Stage update + finish emit structured durations via transport patch boundary.
            progress.prepare_stage(self.db, TICKET, "阶段一已完成")
            bridge.update_stage(self.db, TICKET, ev, "阶段一已完成")
            bridge.finish_progress(self.db, TICKET, "全部完成", "green")

        # 5. RateLimited retry emits progress.api.retry.
        cycle.failed(self.db, ("update", TICKET), progress.RateLimited("http=429"))

        patch_payloads = [
            argv[argv.index("--data") + 1]
            for argv in calls
            if argv[1:4] == ["im", "messages", "patch"] and "--data" in argv
        ]
        self.assertGreaterEqual(len(patch_payloads), 2)
        self.assertIn("阶段一已完成", patch_payloads[0])
        self.assertIn("全部完成", patch_payloads[-1])
        self.assertEqual(
            self.db.execute(
                "SELECT stage, finish_color, finish_pending FROM progress_cards WHERE ticket=?", (TICKET,)
            ).fetchone(),
            ("全部完成", "green", 0),
        )

        raw_log = (self.private / "bridge-progress.jsonl").read_text(encoding="utf-8")
        self.assertNotIn("秘密正文", raw_log)
        self.assertNotIn("sk-secret", raw_log)
        self.assertNotIn("/Users/demo", raw_log)
        events = [(r["event"], r["outcome"], r.get("summary") or {}) for r in self._rows()]
        names = [e[0] for e in events]
        self.assertIn("progress.uncertain.triggered", names)
        self.assertIn("progress.api.circuit_open", names)
        self.assertIn("progress.api.recovered", names)
        self.assertIn("progress.card.created", names)
        self.assertIn("progress.uncertain.recovered", names)
        self.assertIn("progress.api.retry", names)
        state_outcomes = [e[1] for e in events if e[0] == "progress.card.state"]
        self.assertIn("bg_started", state_outcomes)
        self.assertIn("stage_updated", state_outcomes)
        self.assertIn("finished", state_outcomes)
        # Only one quiet_update event emitted (for bg_started, not the steady-state call).
        self.assertEqual(
            sum(1 for e in events if e[0] == "progress.card.state" and e[2].get("phase") == "quiet_update"), 1
        )


class WsUnregisteredEventsTests(unittest.TestCase):
    def test_ws_event_handler_registers_ignored_events_and_suppresses_only_processor_not_found(self):
        registered = []
        built_inner = Mock()

        class FakeBuilder:
            def __getattr__(self, name):
                def register(*_args):
                    registered.append(name)
                    return self

                return register

            def build(self):
                return built_inner

        fake_lark = Mock()
        fake_lark.EventDispatcherHandler.builder.return_value = FakeBuilder()
        handler = ws_events.build_event_handler(
            fake_lark,
            on_message=lambda _: None,
            on_recalled=lambda _: None,
            on_card_action=lambda _: None,
            on_reaction=lambda _: None,
            on_menu=lambda _: None,
            doc_comment_event="drive.notice.comment_add_v1",
            on_doc_comment=lambda _: None,
        )
        for method in ws_events.IGNORED_P2_EVENT_REGISTRARS:
            self.assertIn(method, registered)

        built_inner.do_without_validation.side_effect = RuntimeError("processor not found, type: im.unknown.event_v1")
        self.assertIsNone(handler.do_without_validation(b"{}"))

        built_inner.do_without_validation.side_effect = RuntimeError(
            "callback processor not found, type: card.action.trigger"
        )
        with self.assertRaisesRegex(RuntimeError, "callback processor not found"):
            handler.do_without_validation(b"{}")

        built_inner.do_without_validation.side_effect = TimeoutError("Feishu card intake deadline exceeded")
        with self.assertRaises(TimeoutError):
            handler.do_without_validation(b"{}")

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_native_ws_runner_ignores_reaction_deleted_read_p2p_entered_and_unknown_events(self):
        cb = Mock()
        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_test", "test"),
            on_message=cb,
            on_recalled=cb,
            on_card_action=cb,
            on_reaction=cb,
            on_menu=cb,
            on_doc_comment=cb,
        )
        for etype in (
            "im.message.reaction.deleted_v1",
            "im.message.message_read_v1",
            "im.chat.access_event.bot_p2p_chat_entered_v1",
            "im.chat.member.user.added_v1",
            "im.unknown.future_event_v99",
        ):
            payload = {"schema": "2.0", "header": {"event_id": "e1", "event_type": etype}, "event": {}}
            self.assertIsNone(runner.handler.do_without_validation(json.dumps(payload).encode()))
        cb.assert_not_called()


if __name__ == "__main__":
    unittest.main()
