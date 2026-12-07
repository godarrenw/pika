"""Offline regression tests for PR #6 CodeRabbit review fixes (round 1)."""

from __future__ import annotations

import asyncio
import contextlib
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import bridge
import card_callbacks
import feishu_direct
import progress
import progress_translation
import session_background
import task_goal
import telemetry
import ws_events


TICKET_1, TICKET_2, TICKET_3, TICKET_4 = "1" * 48, "2" * 48, "3" * 48, "4" * 48
SESSION_1 = "11111111-1111-4111-8111-111111111111"


def _event(mid="om_evt1", *, chat_type="p2p", chat_id=None, content="处理回归测试", reply_to=""):
    return {
        "type": bridge.EVENT,
        "message_type": "text",
        "sender_type": "user",
        "chat_type": chat_type,
        "chat_id": chat_id or bridge.OWNER_DM_CHAT,
        "sender_id": bridge.OWNER,
        "message_id": mid,
        "create_time": "1700000000000",
        "content": content,
        "reply_to": reply_to,
        "mentions": [],
    }


def _seed_ticket(db, ticket, event, *, owner_chat=SESSION_1, worker=None):
    with db:
        db.execute(
            "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
            (ticket, event["message_id"], json.dumps(event)),
        )
        bridge.conversation.register(db, ticket, event, bridge.OWNER_SCOPE)
        db.execute(
            "UPDATE work SET owner_chat=?, worker=?, created=1700000000000 WHERE ticket=?", (owner_chat, worker, ticket)
        )


def _patch_data_payloads(calls):
    return [
        json.loads(argv[argv.index("--data") + 1])["content"]
        for argv in calls
        if argv[1:4] == ["im", "messages", "patch"] and "--data" in argv
    ]


class _BridgeBase(unittest.TestCase):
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


class QueuedCardRefreshTests(_BridgeBase):
    def test_translation_refresh_preserves_queue_summary_until_dequeued(self):
        ev = _event(mid="om_qmsg1", content="排队任务")
        _seed_ticket(self.db, TICKET_1, ev)
        queue_summary = "排队第 1 位 · 等待前序任务完成：修复登录超时"
        milestone_en = "Waiting for queued work item"
        calls = []

        def transport(argv, _env, **_kw):
            calls.append(list(argv))
            return json.dumps(
                {"ok": True, "data": {"message_id": "om_qcard1"} if "+messages-reply" in argv else {}}
            ).encode()

        cache = progress_translation.TranslationCache(lambda: None)
        self.addCleanup(cache.executor.shutdown)
        key = cache.source_key(milestone_en)
        self.assertIsNotNone(key)
        cache.pending.add(key)

        queued_live = {
            "model": "Gemini 4 Hydrogen",
            "action": "▶ 正在运行命令",
            "queued": True,
            "queue_summary": queue_summary,
            "plan": "**队列等待状态**\n- ⏳ 排队第 1 位（共 1 条待处理）",
            "milestone": milestone_en,
            "discovered_worker": "worker_q",
        }
        with (
            patch.object(bridge, "_progress_translations", cache),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=transport),
        ):
            bridge.automatic_first_cards(self.db, lambda _tid: queued_live)
            row = self.db.execute(
                "SELECT stage, live_translation FROM progress_cards WHERE ticket=?", (TICKET_1,)
            ).fetchone()
            self.assertEqual(row[0], progress.FIRST_CARD_TEXT)
            saved = json.loads(row[1])
            self.assertEqual((saved.get("_queue_summary"), saved.get("_worker")), (queue_summary, "worker_q"))

            cache.cache[key] = "正在等待前序排队任务"
            cache.pending.discard(key)
            bridge.refresh_progress_translation(self.db, TICKET_1)

            patches = _patch_data_payloads(calls)
            self.assertEqual(len(patches), 1)
            self.assertIn(queue_summary, patches[0])
            self.assertIn("正在等待前序排队任务", patches[0])
            self.assertNotIn(progress.FIRST_CARD_TEXT, patches[0])
            saved_after = json.loads(
                self.db.execute("SELECT live_translation FROM progress_cards WHERE ticket=?", (TICKET_1,)).fetchone()[0]
            )
            self.assertEqual(
                (saved_after.get("_queue_summary"), saved_after.get("_worker")), (queue_summary, "worker_q")
            )

            with self.db:
                self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET_1,))

            def active_activity(_tid):
                return {"model": "Gemini 4 Hydrogen", "action": "▶ 正在运行测试", "queued": False}

            active_activity.cache = {}
            bridge.quiet_updates(self.db, active_activity)
            patches_after = _patch_data_payloads(calls)
            self.assertEqual(len(patches_after), 2)
            self.assertIn(progress.FIRST_CARD_TEXT, patches_after[1])
            self.assertNotIn(queue_summary, patches_after[1])
            saved_dequeued = json.loads(
                self.db.execute("SELECT live_translation FROM progress_cards WHERE ticket=?", (TICKET_1,)).fetchone()[0]
            )
            self.assertNotIn("_queue_summary", saved_dequeued)

    def test_manual_card_refresh_callback_preserves_queue_summary_and_worker(self):
        ev = _event(mid="om_qmsg2", content="排队刷新测试")
        _seed_ticket(self.db, TICKET_2, ev)
        queue_summary = "排队第 2 位 · 等待前序任务完成：构建镜像"
        detail = "最近更新 12:00:00 · 执行模型：Gemini 4 Hydrogen"
        plan = "**队列等待状态**\n- ⏳ 排队第 2 位"
        with self.db:
            bridge.progress_columns(self.db)
            progress.prepare(self.db, TICKET_2, [("card", progress.FIRST_CARD_TEXT)])
            self.db.execute("UPDATE progress_posts SET mid='om_qcard2' WHERE ticket=? AND kind='card'", (TICKET_2,))
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage) VALUES (?,'card','om_qcard2',?)",
                (TICKET_2, progress.FIRST_CARD_TEXT),
            )
            displayed = bridge.progress_live_display(detail, plan, None)
            bridge.save_progress_live(
                self.db, TICKET_2, detail, plan, None, displayed, worker="worker_cb", queue_summary=queue_summary
            )

        calls = []

        def transport(argv, _env, **_kw):
            calls.append(list(argv))
            return json.dumps({"ok": True, "data": {}}).encode("utf-8")

        cb_event = {
            "message_id": "om_qcard2",
            "operator_id": bridge.OWNER,
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "timestamp": "1800000000",
        }
        with patch.object(bridge.feishu_direct, "cli_check_output", side_effect=transport):
            card_callbacks.progress_callback(bridge, self.db, cb_event, {"action": "refresh", "ticket": TICKET_2}, None)

        patches = _patch_data_payloads(calls)
        self.assertEqual(len(patches), 1)
        self.assertIn(queue_summary, patches[0])
        self.assertNotIn(progress.FIRST_CARD_TEXT, patches[0])
        saved = json.loads(
            self.db.execute("SELECT live_translation FROM progress_cards WHERE ticket=?", (TICKET_2,)).fetchone()[0]
        )
        self.assertEqual((saved.get("_queue_summary"), saved.get("_worker")), (queue_summary, "worker_cb"))


class SecurityRedactionTests(_BridgeBase):
    def test_passwd_and_credential_aliases_redacted_on_outbound_cards(self):
        for raw in (
            "mysql --passwd=hunter2",
            "mysql --pwd=hunter2",
            "mysql --pwd hunter2",
            "mysql db_pwd=hunter2",
            "mysql --passphrase=hunter2",
            "mysql --credential=hunter2",
        ):
            for detailed in (False, True):
                cleaned = session_background.sanitize_session_text(raw, detailed=detailed, telemetry_mod=telemetry)
                self.assertIn("mysql", cleaned)
                self.assertNotIn("hunter2", cleaned)
        self.assertEqual(
            session_background.sanitize_session_text("run pwd check", detailed=True, telemetry_mod=telemetry),
            "run pwd check",
        )

        def page_for(ticket):
            return {
                "page": {
                    "working": False,
                    "items": [
                        {
                            "itemId": "u1",
                            "body": {
                                "kind": "message",
                                "role": "user",
                                "blocks": [{"type": "text", "text": f"飞书收件 {ticket}/主线"}],
                            },
                        }
                    ],
                    "latestTurn": {"itemId": "t1", "turn": {"turnId": "t1", "userItemId": "u1", "state": "completed"}},
                    "backgroundTasks": {
                        "tasks": [
                            {
                                "id": "bg1",
                                "kind": "command",
                                "description": "mysql --passwd=hunter2",
                                "state": "working",
                            }
                        ]
                    },
                    "queuedMessages": [],
                }
            }

        _seed_ticket(
            self.db, TICKET_3, _event(mid="om_pwgrp1", chat_type="group", chat_id=bridge.COMMAND_CHAT, content="群测试")
        )
        _seed_ticket(
            self.db, TICKET_4, _event(mid="om_pwdm1", chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, content="私聊测试")
        )
        sent_contents = []

        def transport(argv, _env, **_kw):
            if "--content" in argv:
                sent_contents.append(argv[argv.index("--content") + 1])
            return json.dumps({"ok": True, "data": {"message_id": f"om_pwcard{len(sent_contents)}"}}).encode("utf-8")

        side_effect = [
            {"current": {"model": "gemini-4-hydrogen"}},
            page_for(TICKET_3),
            {"current": {"model": "gemini-4-hydrogen"}},
            page_for(TICKET_4),
        ]
        with (
            patch("telemetry.orca_runtime.call", side_effect=side_effect),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=transport),
        ):
            bridge.automatic_first_cards(
                self.db, lambda tid: telemetry.inspect_live(SESSION_1, tid, detailed=(tid == TICKET_4))
            )

        self.assertEqual(len(sent_contents), 2)
        for body in sent_contents:
            self.assertNotIn("hunter2", body)
            self.assertIn("mysql", body)

    def test_foreground_plan_step_redacts_home_and_non_mac_paths(self):
        for path_text, basename in (
            ("Review /home/demo/private/my_report.txt", "my_report.txt"),
            ("Review /home/demo/notes.txt", "notes.txt"),
        ):
            history = {
                "working": True,
                "latestTurn": {"itemId": "turn_fg", "turn": {"state": "running"}},
                "items": [
                    {
                        "itemId": "plan_1",
                        "turnScope": {"turnItemId": "turn_fg"},
                        "body": {"kind": "plan", "steps": [{"title": path_text, "status": "in_progress"}]},
                    }
                ],
                "queuedMessages": [
                    {"state": "queued", "body": {"blocks": [{"type": "text", "text": f"飞书收件 {TICKET_1}/主线"}]}}
                ],
            }
            pub = session_background.inspect_queued_ticket(history, TICKET_1, detailed=False, telemetry_mod=telemetry)
            det = session_background.inspect_queued_ticket(history, TICKET_1, detailed=True, telemetry_mod=telemetry)
            for payload in (pub["queue_summary"], pub["plan"], det["queue_summary"], det["plan"]):
                for forbidden in ("/home", "demo", "private", "\\\\_"):
                    self.assertNotIn(forbidden, payload)
            self.assertNotIn(basename, pub["queue_summary"])
            self.assertNotIn(basename, pub["plan"])
            self.assertIn(basename.replace("_", r"\_"), det["queue_summary"])
            self.assertIn(basename.replace("_", r"\_"), det["plan"])


class TaskGoalContextResolutionTests(_BridgeBase):
    def test_explicit_short_requests_keep_own_goal_while_confirmations_resolve_context(self):
        for phrase in ("写周报", "改简历", "查天气", "发邮件"):
            self.assertFalse(task_goal.needs_context(phrase))
        for confirm in ("好吧", "行吧", "可以", "继续", "试试"):
            self.assertTrue(task_goal.needs_context(confirm))

        with self.db:
            self.db.execute(
                "INSERT INTO history VALUES (?,?,?,?,?)",
                (bridge.OWNER_SCOPE, "om_old", 1800000001000, "修复登录接口超时", "已定位连接池问题，是否修复？"),
            )
            ev = _event(mid="om_weekly1", content="写周报")
            _seed_ticket(self.db, TICKET_1, ev)
        title, summary = bridge.summarize_task_goal(self.db, TICKET_1, ev)
        self.assertIn("写周报", title)
        self.assertIn("写周报", summary)
        self.assertNotIn("修复登录接口超时", title)
        self.assertNotIn("修复登录接口超时", summary)

    def test_reply_to_older_bot_message_resolves_via_sent_messages_with_group_isolation(self):
        t_a, t_b, t_c = "a" * 48, "b" * 48, "c" * 48
        with self.db:
            self.db.executemany(
                "INSERT INTO history VALUES (?,?,?,?,?)",
                [
                    (bridge.OWNER_SCOPE, "om_userA", 1800000001000, "修复 Redis 连接池", "要改为复用长连接吗？"),
                    (bridge.OWNER_SCOPE, "om_userB", 1800000009000, "生成季度周报", "已完成初稿，是否发出？"),
                ],
            )
            self.db.executemany(
                "INSERT INTO sent_messages VALUES (?,?,?,?,?)",
                [
                    ("om_botA", t_a, "om_userA", "reply", bridge.OWNER_DM_CHAT),
                    ("om_botB", t_b, "om_userB", "reply", bridge.OWNER_DM_CHAT),
                    ("om_privbot", t_a, "om_userA", "owner-reply", bridge.OWNER_DM_CHAT),
                    ("om_othergrp", t_b, "om_userB", "reply", "oc_othergroup"),
                ],
            )
            ev = _event(mid="om_replyA", content="可以", reply_to="om_botA")
            _seed_ticket(self.db, t_c, ev)

        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fb: fb) as ask:
            _title, summary = bridge.summarize_task_goal(self.db, t_c, ev)
        self.assertIn("复用长连接", ask.call_args.args[0])
        self.assertIn("复用长连接", summary)
        self.assertNotIn("季度周报", summary)

        grp_priv = _event(
            mid="om_grpreply1", chat_type="group", chat_id=bridge.COMMAND_CHAT, content="可以", reply_to="om_privbot"
        )
        self.assertEqual(task_goal.resolve_local_context(self.db, TICKET_2, grp_priv, bridge.OWNER_SCOPE), ("", ""))
        self.assertEqual(
            task_goal.resolve_local_context(
                self.db, TICKET_2, dict(grp_priv, reply_to="om_othergrp"), bridge.OWNER_SCOPE
            ),
            ("", ""),
        )


class WsUnregisteredFallbackTests(unittest.TestCase):
    def test_suppresses_legacy_and_underscored_validation_methods_and_frame_handler(self):
        built_inner = Mock()

        class FakeBuilder:
            def __getattr__(self, _name):
                return lambda *_args: self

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
        for method_name in ("do_without_validation", "_do_without_validation"):
            built_inner.reset_mock()
            getattr(built_inner, method_name).side_effect = RuntimeError(
                "processor not found, type: im.unknown.event_v1"
            )
            self.assertIsNone(getattr(handler, method_name)(b"{}"))

            getattr(built_inner, method_name).side_effect = RuntimeError(
                "callback processor not found, type: card.action.trigger"
            )
            with self.assertRaisesRegex(RuntimeError, "callback processor not found"):
                getattr(handler, method_name)(b"{}")

            getattr(built_inner, method_name).side_effect = TimeoutError("Feishu card intake deadline exceeded")
            with self.assertRaises(TimeoutError):
                getattr(handler, method_name)(b"{}")

        written = []

        class FakeClient:
            def __init__(self, event_handler):
                self._event_handler = event_handler

            async def _handle_data_frame(self, frame):
                code = 200
                try:
                    self._event_handler._do_without_validation(frame.payload)
                except RuntimeError:
                    code = 500
                written.append(json.dumps({"code": code}).encode())

        FakeSdk = SimpleNamespace(
            HEADER_TYPE="type",
            Client=FakeClient,
            MessageType=SimpleNamespace(CARD=SimpleNamespace(value="card")),
            _get_by_key=lambda headers, key: next((h.value for h in headers if h.key == key), ""),
        )

        fake_inner = Mock()
        fake_inner._do_without_validation.side_effect = RuntimeError("processor not found, type: im.unknown.v1")
        wrapped = ws_events._QuietUnregisteredEventHandler(fake_inner)
        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_test", "test"), lark_module=fake_lark
        )
        client = runner._client_class(FakeSdk)(wrapped)
        frame = SimpleNamespace(
            payload=b'{"header":{"event_type":"im.unknown.v1"}}', headers=[SimpleNamespace(key="type", value="event")]
        )
        asyncio.run(client._handle_data_frame(frame))
        self.assertEqual(json.loads(written[0])["code"], 200)

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_real_sdk_data_frame_handler_writes_200_for_unknown_event(self):
        import lark_oapi as lark
        import lark_oapi.ws.client as sdk

        cb, written = Mock(), []
        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_test", "test"),
            on_message=cb,
            on_recalled=cb,
            on_card_action=cb,
            on_reaction=cb,
            on_menu=cb,
            on_doc_comment=cb,
        )

        async def write(raw):
            resp = sdk.Frame()
            resp.ParseFromString(raw)
            written.append(json.loads(resp.payload))

        async def run_once():
            client = runner._client_class(sdk)(
                "cli_test", "test", event_handler=runner.handler, log_level=lark.LogLevel.WARNING
            )
            client._write_message = write
            frame = sdk.Frame(service=1, method=sdk.FrameType.DATA.value, SeqID=0, LogID=0)
            for k, v in (
                (sdk.HEADER_TYPE, "event"),
                (sdk.HEADER_MESSAGE_ID, "evt_unk1"),
                (sdk.HEADER_TRACE_ID, "t1"),
                (sdk.HEADER_SEQ, "0"),
                (sdk.HEADER_SUM, "1"),
            ):
                frame.headers.add(key=k, value=v)
            frame.payload = json.dumps(
                {"schema": "2.0", "header": {"event_id": "e_unk1", "event_type": "im.unknown.v99"}, "event": {}}
            ).encode()
            await client._handle_message(frame.SerializeToString())

        asyncio.run(run_once())
        self.assertEqual([item["code"] for item in written], [200])
        cb.assert_not_called()


if __name__ == "__main__":
    unittest.main()
