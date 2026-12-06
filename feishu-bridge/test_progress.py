import contextlib
from concurrent.futures import ThreadPoolExecutor
import io
import json
import runpy
import sqlite3
import subprocess
import tempfile
import threading
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import bridge
import progress
from test_bridge import EVENT, GROUP, TICKET


def progress_blocks(payload):
    _, stage, panel, detail = json.loads(payload)["body"]["elements"]
    assert panel["tag"] == "collapsible_panel"
    return [stage, *(block for block in panel["elements"] if block["content"] != "执行计划尚未更新。"), detail]


class IsolatedProgressCase(unittest.TestCase):
    def setUp(self):
        self.resources = contextlib.ExitStack()
        self.addCleanup(self.resources.close)
        directory = self.resources.enter_context(tempfile.TemporaryDirectory())
        self.root = Path(directory)
        self.resources.enter_context(
            patch.multiple(bridge, PRIVATE=self.root, _DEFAULT_PRIVATE=self.root, CONFIG=self.root / "bridge.json")
        )
        self.resources.enter_context(patch.dict("os.environ", {"HOME": directory}))
        self.resources.enter_context(
            patch.object(bridge.windows.orca_runtime, "call", side_effect=RuntimeError("offline test"))
        )
        self.resources.enter_context(
            patch.object(bridge.triage.deepseek_client, "chat_completion", side_effect=OSError("offline test"))
        )
        self.resources.enter_context(
            patch("subprocess.run", return_value=subprocess.CompletedProcess(["test-transport"], 1, "", "offline test"))
        )


class ProgressTest(IsolatedProgressCase):
    def setUp(self):
        super().setUp()
        self.path = self.root / "progress.sqlite"
        self.db = self.connect()
        self.db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
        self.resources.enter_context(patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}))
        self.resources.enter_context(patch.object(bridge, "verify_identity"))
        self.resources.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.resources.enter_context(patch.object(bridge.feishu_direct, "fallback_proxy_url", return_value=None))
        self.resources.enter_context(
            patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda text, fallback: fallback)
        )
        self.session = "11111111-1111-4111-8111-111111111111"
        self.resources.enter_context(patch.dict("os.environ", {"ORCA_AGENT_SESSION_ID": self.session}))
        self.send = self.resources.enter_context(patch("subprocess.check_output", side_effect=self.receipt))
        self.resources.enter_context(
            patch.object(
                bridge.feishu_direct, "cli_check_output", side_effect=lambda argv, env, **kw: self.send(argv, **kw)
            )
        )
        self.commands = []
        self.now = 1800000000
        self.resources.enter_context(patch("time.time", side_effect=lambda: self.now))

    def connect(self):
        return self.resources.enter_context(contextlib.closing(sqlite3.connect(self.path)))

    def receipt(self, argv, **kwargs):
        self.commands.append(argv)
        data = {} if "patch" in argv else {"message_id": "om_receipt" + str(len(self.commands))}
        return json.dumps({"ok": True, "data": data}).encode()

    def enroll(self, private=False, state="claimed", ticket=TICKET, **changes):
        event = dict(EVENT, create_time=str(self.now * 1000), **changes)
        if private:
            event.update(chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, mentions=[])
        with self.db:
            self.db.execute(
                "INSERT INTO inbox VALUES (?,?,?,?)", (ticket, event["message_id"], json.dumps(event), state)
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)
            if state in ("claimed", "owner_only"):
                self.db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (self.session, ticket))
        return event

    def act(self, command, text="", ticket=TICKET):
        with patch("sys.stdin", io.StringIO(text)), contextlib.redirect_stdout(io.StringIO()):
            bridge.act(self.db, ticket, True, destination=command)

    def test_hot_final_direct_transport_keeps_thread_target_and_idempotency_key(self):
        client = unittest.mock.Mock(app_id=bridge.APP)
        client.reply_message.return_value = {"message_id": "om_direct"}
        client._request_json.return_value = {"items": []}
        event = self.enroll()
        with (
            patch.object(bridge, "_runtime_wake", threading.Event()),
            patch.object(bridge.feishu_direct, "get_default_client", return_value=client),
        ):
            self.act("reply", "**核对完成**")
        self.assertEqual(self.commands, [])
        bridge.verify_identity.assert_not_called()
        subprocess.run.assert_not_called()
        call = client.reply_message.call_args
        self.assertEqual(call.args[:2], (event["message_id"], "post"))
        self.assertEqual(call.args[2]["zh_cn"]["content"][0][0]["tag"], "md")
        self.assertEqual(call.kwargs["uuid"], TICKET)
        self.assertTrue(call.kwargs["reply_in_thread"])

    def test_worker_reply_uses_direct_transport_and_checks_application(self):
        client = unittest.mock.Mock(app_id="other-bot")
        self.enroll(private=True)
        with contextlib.closing(sqlite3.connect(self.root / "bridge.sqlite")) as db:
            self.db.backup(db)
        with (
            patch.object(bridge.feishu_direct, "get_default_client", return_value=client),
            patch("sys.argv", [bridge.__file__, "reply", TICKET]),
            contextlib.redirect_stderr(io.StringIO()) as error,
        ):
            with patch("sys.stdin", io.StringIO("answer")), self.assertRaises(SystemExit) as rejected:
                runpy.run_path(bridge.__file__, run_name="__main__")
            self.assertEqual(rejected.exception.code, 1)
            self.assertIn("身份不匹配", error.getvalue())
            client.reply_message.assert_not_called()
            client.app_id = bridge.APP
            client.reply_message.return_value = {"message_id": "om_worker"}
            with patch("sys.stdin", io.StringIO("answer")), self.assertRaises(SystemExit) as delivered:
                runpy.run_path(bridge.__file__, run_name="__main__")
            self.assertEqual(delivered.exception.code, 0)
        client.reply_message.assert_called_once()
        bridge.verify_identity.assert_not_called()
        self.assertEqual(self.commands, [])

    def test_hot_final_chunk_receipt_survives_uncertain_second_part(self):
        client = unittest.mock.Mock(app_id=bridge.APP)
        client.send_message.side_effect = [
            {"message_id": "om_first", "chat_id": bridge.OWNER_DM_CHAT},
            bridge.feishu_direct.DirectFeishuError("ambiguous"),
            {"message_id": "om_second"},
            {"message_id": "om_third"},
        ]
        self.enroll(private=True)
        answer = "量" * 8500
        with (
            patch.object(bridge, "_runtime_wake", threading.Event()),
            patch.object(bridge.feishu_direct, "get_default_client", return_value=client),
        ):
            with self.assertRaises(progress.RequestError):
                self.act("owner-reply", answer)
            self.db = self.connect()
            self.act("owner-reply", answer)
        self.assertEqual(self.commands, [])
        calls = client.send_message.call_args_list
        self.assertEqual(
            [c.kwargs["uuid"] for c in calls], [progress.digest(f"{TICKET}/part/{n}") for n in (0, 1, 1, 2)]
        )
        self.assertTrue(all(c.args[0] == bridge.OWNER and c.kwargs["receive_id_type"] == "open_id" for c in calls))
        self.assertEqual(
            self.db.execute("""SELECT mid FROM progress_posts WHERE kind LIKE 'final-part-%'
                                             ORDER BY kind""").fetchall(),
            [("om_first",), ("om_second",), ("om_third",)],
        )

    def test_bridge_footer_uses_one_query_for_owner_and_chat(self):
        prefs = bridge.slash_router.FooterPreferences(self.path.parent / "footer.sqlite")
        prefs.set_enabled("owner:" + bridge.OWNER, False)
        prefs.set_enabled("chat:" + GROUP, True)
        db = prefs._reader()
        queries = []
        db.set_trace_callback(queries.append)
        try:
            self.assertTrue(bridge.footer_enabled({"chat_id": GROUP}))
            self.assertFalse(bridge.footer_enabled({"chat_id": "other"}))
        finally:
            db.set_trace_callback(None)
        self.assertEqual(len(queries), 2)

    def test_card_states_and_legacy_finished_flag(self):
        states = {
            "in_progress": ("任务进度", "blue"),
            "running": ("任务进度", "blue"),
            "completed": ("已回复", "green"),
            "done": ("已回复", "green"),
            "needs_confirm": ("需确认", "orange"),
            "confirm": ("需确认", "orange"),
            "await_choice": ("需确认", "orange"),
        }
        for state, (title, color) in states.items():
            with self.subTest(state=state):
                header = json.loads(progress.card("核对", state=state))["header"]
                self.assertEqual((header["title"]["content"], header["template"]), (title, color))
        self.assertEqual(json.loads(progress.card("完成", finished=True))["header"]["template"], "green")
        header = json.loads(progress.card("选项", state="confirm", heading_prefix="请核对", header_template="red"))[
            "header"
        ]
        self.assertEqual((header["title"]["content"], header["template"]), ("请核对", "red"))

    def test_group_stages_survive_restart_and_finalize_in_topic(self):
        self.enroll()
        markdown = "**整理清单**\n\n- 检查 `status`\n- [查看资料](https://example.com)"
        self.act("update", markdown)
        self.db = self.connect()
        self.act("update", markdown)
        self.act("update", "已核对 3 项")
        with self.db:
            self.db.execute("UPDATE progress_cards SET ping_at=NULL")
        self.now += 3600
        bridge.quiet_updates(self.db)
        self.act("reply", "清单已整理完毕")
        create, edit, heartbeat, final, close = self.commands
        self.assertIn("om_receipt1", heartbeat)
        self.assertIn(progress.QUIET_TEXT, json.loads(heartbeat[heartbeat.index("--data") + 1])["content"])
        self.assertIn("--reply-in-thread", create)
        self.assertIn("--reply-in-thread", final)
        self.assertIn(EVENT["message_id"], create)
        self.assertIn(EVENT["message_id"], final)
        self.assertIn("om_receipt1", edit)
        self.assertIn("om_receipt1", close)
        first = json.loads(create[create.index("--content") + 1])
        second = json.loads(json.loads(edit[edit.index("--data") + 1])["content"])
        closed = json.loads(json.loads(close[close.index("--data") + 1])["content"])
        scope_hint = {
            "tag": "markdown",
            "text_size": "notation",
            "content": "<font color='grey'>回复本卡可补充当前任务</font>",
        }
        self.assertEqual(first["header"]["title"]["content"], "任务进度 · hello")
        goal, stage, process, footer = first["body"]["elements"]
        self.assertEqual(goal["content"], "**任务**：hello")
        self.assertEqual(stage["content"], "**整理清单**")
        self.assertEqual(process["elements"][0]["content"], markdown.split("\n\n", 1)[1])
        self.assertEqual(footer, scope_hint)
        self.assertEqual(second["body"]["elements"][:2], [goal, {"tag": "markdown", "content": "已核对 3 项"}])
        self.assertEqual(
            closed["header"], {"template": "green", "title": {"tag": "plain_text", "content": "已回复 · hello"}}
        )
        summary, stage, footer = closed["body"]["elements"]
        self.assertEqual(summary, goal)
        self.assertEqual(stage, {"tag": "markdown", "content": "结果已在本对话回复。"})
        self.assertIn(progress.QUIET_TEXT, footer["content"])
        self.assertIsNotNone(self.db.execute("SELECT * FROM progress_live WHERE ticket=?", (TICKET,)).fetchone())
        self.assertEqual(
            self.db.execute("SELECT translation_pending FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(), (0,)
        )
        self.assertIsNotNone(
            self.db.execute("SELECT live_translation FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()[0]
        )
        self.assertFalse(any("+messages-send" in argv for argv in self.commands))

    def test_approval_summary_and_draft_serialize_as_native_markdown(self):
        summary = "**需要拍板**\n\n- 确认 `status`"
        draft = "[查看议程](https://example.com)"
        proposal = {
            "target_kind": "feishu_group",
            "target_id": "oc_review",
            "title": "确认议程",
            "summary": summary,
            "draft_text": draft,
            "proposal_id": "review",
            "nonce": "nonce",
        }
        card = json.loads(json.dumps(bridge.approval_cards.build_approval_card(proposal)))
        self.assertEqual(card["schema"], "2.0")
        self.assertEqual(card["header"]["title"], {"tag": "plain_text", "content": "确认议程"})
        md_contents = [el["content"] for el in card["body"]["elements"] if el.get("tag") == "markdown"]
        self.assertTrue(any(summary in content for content in md_contents))
        self.assertTrue(any(draft in content for content in md_contents))
        buttons = []
        for el in card["body"]["elements"]:
            if el.get("tag") == "button":
                buttons.append(el)
            elif el.get("tag") == "column_set":
                for col in el.get("columns", ()):
                    buttons.extend(sub for sub in col.get("elements", ()) if sub.get("tag") == "button")
        self.assertEqual(len(buttons), 4)

    def test_quiet_private_interval_resets_only_on_new_stage(self):
        self.assertEqual(progress.QUIET_SECONDS, 75)
        self.enroll(private=True)
        self.act("update", "正在汇总资料")
        self.now += progress.QUIET_SECONDS - 10
        bridge.quiet_updates(self.db)
        self.assertEqual(len(self.commands), 1)
        self.act("update", "已找到材料，正在核对")
        self.now += progress.QUIET_SECONDS - 1
        bridge.quiet_updates(self.db)
        self.assertEqual(len(self.commands), 2)
        self.now += 1
        self.db = self.connect()
        bridge.quiet_updates(self.db)
        self.assertIn("om_receipt1", self.commands[-1])
        self.assertIn(
            progress.QUIET_TEXT, json.loads(self.commands[-1][self.commands[-1].index("--data") + 1])["content"]
        )
        self.now += 1800
        bridge.quiet_updates(self.db)
        self.assertEqual(len(self.commands), 4)
        self.assertEqual(self.db.execute("SELECT stage FROM progress_cards").fetchone()[0], "已找到材料，正在核对")
        self.act("update", "正在校对结果")
        self.act("reply", "结果")
        self.now += 300
        bridge.quiet_updates(self.db)
        self.assertEqual(len(self.commands), 7)
        self.assertFalse(any("--reply-in-thread" in argv for argv in self.commands))

    def test_activity_updates_original_card_without_resetting_stage(self):
        self.enroll()
        self.act("update", "核对账务")
        status = dict(
            model="本窗口配置：GPT-6.2 Sol",
            action="正在运行 python 脚本",
            plan="**当前计划**\n- 🔄 核对",
            call_id="call_private_1",
        )

        def activity(ticket):
            self.assertEqual(ticket, TICKET)
            return status.copy()

        activity.cache = {}
        self.now += 3
        bridge.quiet_updates(self.db, activity)
        bridge.quiet_updates(self.db, activity)
        self.assertEqual(len(self.commands), 2)
        self.assertIn("om_receipt1", self.commands[-1])
        self.assertIn("正在运行 python 脚本", self.commands[-1][self.commands[-1].index("--data") + 1])
        status["call_id"] = "call_private_2"
        bridge.quiet_updates(self.db, activity)
        self.assertEqual(len(self.commands), 2)
        self.now += 3
        bridge.quiet_updates(self.db, activity)
        self.assertEqual(len(self.commands), 3)
        status["plan"] = "**当前计划**\n- ✅ 核对"
        self.now += 3
        bridge.quiet_updates(self.db, activity)
        bridge.quiet_updates(self.db, activity)
        self.assertEqual(len(self.commands), 4)
        payload = json.loads(self.commands[-1][self.commands[-1].index("--data") + 1])["content"]
        md_elements = progress_blocks(payload)
        stage, plan, detail = md_elements
        self.assertEqual(stage, {"tag": "markdown", "content": "核对账务"})
        self.assertEqual(plan, {"tag": "markdown", "content": status["plan"]})
        self.assertEqual(detail["tag"], "markdown")
        self.assertRegex(detail["content"], r"最近更新 \d\d:\d\d:\d\d")
        self.assertIn("<font color='grey'>", detail["content"])
        self.assertNotIn("call_private", payload)
        self.assertEqual(self.db.execute("SELECT stage FROM progress_cards").fetchone()[0], "核对账务")

    def test_patch_failure_logs_safe_code_and_does_not_advance_the_clock(self):
        self.enroll()
        self.act("update", "核对账务")
        self.now += 3
        deadline = self.db.execute("SELECT ping_at FROM progress_cards").fetchone()

        def activity(ticket):
            return {"call_id": "private_id"}

        activity.cache = {}
        rejected = b'{"ok":false,"error":{"code":230099,"message":"private reply body"}}'
        self.send.side_effect = [rejected, subprocess.TimeoutExpired(["private reply body"], 8)]
        with contextlib.redirect_stderr(io.StringIO()) as log:
            bridge.quiet_updates(self.db, activity)
            bridge.quiet_updates(self.db, activity)
        self.assertIn("code=230099", log.getvalue())
        self.assertIn("timeout", log.getvalue())
        self.assertNotIn("private reply body", log.getvalue())
        self.assertEqual(self.db.execute("SELECT ping_at FROM progress_cards").fetchone(), deadline)
        self.assertFalse(activity.cache)

    def test_no_plan_updates_milestone_then_tool_only_on_same_label_calls(self):
        self.enroll()
        self.act("update", "核对原稿")
        status = {"action": "▶ 正在运行 python 脚本", "call_id": "internal_a", "milestone": "已核对 [已隐藏]"}

        def activity(ticket):
            return status.copy()

        def elements():
            command = self.commands[-1]
            payload = json.loads(command[command.index("--data") + 1])["content"]
            self.assertNotIn("internal_", payload)
            return progress_blocks(payload)

        activity.cache = {}
        self.now += 3
        bridge.quiet_updates(self.db, activity)
        self.assertEqual(elements()[1], {"tag": "markdown", "content": "**最新进展**\n已核对 [已隐藏]"})
        status["milestone"] = ""
        self.now += 3
        bridge.quiet_updates(self.db, activity)
        stage, initial_tool = elements()
        self.assertEqual(stage["content"], "核对原稿")
        status["call_id"] = "internal_b"
        self.now += 3
        bridge.quiet_updates(self.db, activity)
        self.assertEqual(len(self.commands), 4)
        _, updated_tool = elements()
        self.assertIn(status["action"], updated_tool["content"])
        self.assertNotEqual(initial_tool["content"], updated_tool["content"])

    def test_reply_classification_and_utf8_card_limit(self):
        table = "| 检查 | 结果 |\n| :--- | ---: |\n| 卡片 | 通过 |"
        for answer, expected in [
            ("收到", "text"),
            ("已经私聊发你了", "text"),
            ("两行\n纯文字", "text"),
            ("# 标题\n内容", "markdown"),
            ("**加粗**\n后续", "markdown"),
            ("1. 第一步\n- 第二步", "markdown"),
            ("正文\n> 引用", "markdown"),
            ("运行 `status` 查看进展", "markdown"),
            ("[详情](https://example.com)", "markdown"),
            ("```txt\n" + table + "\n```", "markdown"),
            (table, "card"),
            ("```markdown\n" + table + "\n```", "card"),
            (table + "\n" + "字" * 10_240, "markdown"),
        ]:
            with self.subTest(expected=expected, sample=answer[:30]):
                self.assertEqual(progress.classify_reply_format(answer), expected)
        self.assertEqual(
            json.loads(progress.reply_card(table)),
            {
                "schema": "2.0",
                "config": {"update_multi": True, "width_mode": "compact"},
                "body": {"elements": [{"tag": "markdown", "content": table}]},
            },
        )
        self.assertIsNone(progress.reply_card("字" * 10_240))

    def test_tool_activity_is_scoped_to_ticket_and_omits_payload(self):
        model = {"current": {"model": "gemini-4-hydrogen"}}
        history = {
            "page": {
                "working": True,
                "latestTurn": {"itemId": "turn", "turn": {"userItemId": "user"}},
                "items": [
                    {"itemId": "user", "body": {"blocks": [{"text": f"飞书收件 {TICKET}/0。"}]}},
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "tool-call",
                            "state": "running",
                            "name": "run_command",
                            "input": {"command": "private"},
                        },
                    },
                ],
            }
        }
        legacy_model = {"current": {"model": "gpt-6.2-sol"}}
        with patch("telemetry.orca_runtime.call", side_effect=[model, history, model, history, legacy_model, history]):
            self.assertEqual(
                bridge.telemetry.inspect(self.session, TICKET), ("本窗口配置：Gemini 4 Hydrogen", "▶ 正在运行命令")
            )
            self.assertEqual(bridge.telemetry.inspect(self.session, "b" * 48), ("本窗口配置：Gemini 4 Hydrogen", ""))
            self.assertEqual(
                bridge.telemetry.inspect(self.session, TICKET), ("本窗口配置：GPT-6.2 Sol", "▶ 正在运行命令")
            )

    def test_quick_answer_and_waiting_choice(self):
        self.enroll(private=True)
        self.now += progress.FIRST_CARD_SECONDS - 1
        bridge.quiet_updates(self.db)
        self.act("reply", "可以")
        self.assertEqual(len(self.commands), 1)
        self.assertNotIn("interactive", self.commands[0])
        second = "b" * 48
        self.enroll(private=True, ticket=second, message_id="om_other")
        self.act("update", "正在确认", second)
        self.act("choice", '{"question":"选哪一个？","options":["甲","乙"]}', second)
        self.now += 300
        bridge.quiet_updates(self.db)
        self.assertEqual(len(self.commands), 4)

        def check_confirmation_card(command):
            payload = json.loads(json.loads(command[command.index("--data") + 1])["content"])
            self.assertEqual(payload["header"]["template"], "orange")
            self.assertTrue(payload["header"]["title"]["content"].startswith("需确认"))
            rendered = json.dumps(payload, ensure_ascii=False)
            self.assertIn("请确认下方选项。", rendered)
            return rendered

        check_confirmation_card(self.commands[-1])
        with self.db:
            self.db.execute(
                "INSERT OR REPLACE INTO progress_live VALUES (?,?,?,?)", (second, None, "Verify the plan", None)
            )
        with patch.object(
            bridge._progress_translations, "display", side_effect=lambda text: "核对计划" if text else text
        ):
            bridge.quiet_updates(self.db)
        self.assertEqual(len(self.commands), 5)
        self.assertIn("核对计划", check_confirmation_card(self.commands[-1]))

    def test_automatic_first_card_at_seven_seconds_skips_final_intents(self):
        question = "请帮我完成配置并核对结果是否符合要求"
        self.enroll(private=True, content=question)
        finishing = "b" * 48
        self.enroll(private=True, ticket=finishing, message_id="om_finishing")
        progress.schema(self.db)
        with self.db:
            self.db.execute("INSERT INTO final_intents VALUES (?,?,?)", (finishing, "digest", self.now))
        self.now += 6
        bridge.quiet_updates(self.db)
        self.assertFalse(self.commands)
        self.now += 1
        bridge.quiet_updates(self.db)
        bridge.quiet_updates(self.db)
        (first,) = self.commands
        document = json.loads(first[first.index("--content") + 1])
        self.assertEqual(document["header"]["title"]["content"], "任务进度 · 完成配置并核对结果")
        self.assertEqual(document["body"]["elements"][0]["content"], "**任务**：完成配置并核对结果是否符合要求")
        self.assertEqual(document["body"]["elements"][1]["content"], "已收到，正在处理中。")
        self.assertEqual(
            self.db.execute("SELECT ticket,card FROM progress_cards").fetchall(), [(TICKET, "om_receipt1")]
        )
        self.act("update", "正在核对测试结果")
        self.assertIn("patch", self.commands[-1])
        command = self.commands[-1]
        patched = json.loads(json.loads(command[command.index("--data") + 1])["content"])
        self.assertEqual(patched["header"], document["header"])

    def test_automatic_first_card_rechecks_final_intent_after_reserving(self):
        self.enroll(private=True)
        self.now += progress.FIRST_CARD_SECONDS
        prepare = progress.prepare

        def reserve_then_finalize(db, ticket, posts):
            prepare(db, ticket, posts)
            with contextlib.closing(sqlite3.connect(self.path, timeout=0)) as writer, writer:
                writer.execute("BEGIN IMMEDIATE")
                writer.execute("INSERT INTO final_intents VALUES (?,?,?)", (ticket, "digest", self.now))

        with patch.object(progress, "prepare", side_effect=reserve_then_finalize):
            bridge.quiet_updates(self.db)
        self.assertFalse(self.commands)
        self.assertEqual(self.db.execute("SELECT count(*) FROM progress_cards").fetchone(), (0,))

    def test_private_parallel_route_and_reply_to_inflight_card(self):
        self.enroll(private=True, content="核对账务")
        self.act("update", "正在核对账务")
        with self.db:
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,?,?)",
                ("accounting", "p2p/" + bridge.OWNER_DM_CHAT, self.now * 1000, self.session, "核对账务"),
            )
            self.db.execute(
                "INSERT INTO routes VALUES (?,?,?,?,?)", (TICKET, "accounting", "first", self.now * 1000, "核对账务")
            )
        self.now += 1
        parallel = "b" * 48
        self.enroll(private=True, ticket=parallel, state="queued", message_id="om_newtopic", content="读一篇论文")
        follow = "c" * 48
        self.enroll(
            private=True,
            ticket=follow,
            state="queued",
            message_id="om_followacct",
            reply_to="om_receipt1",
            content="按最新报表核对",
        )

        def materialize(db, marker):
            with db:
                db.execute("UPDATE rooms SET session='literature-session' WHERE marker=?", (marker,))
            return "literature-session"

        with (
            patch.object(bridge.windows, "choose", return_value="NEW") as choose,
            patch.object(bridge.windows, "materialize", side_effect=materialize),
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(bridge, "hand_to_chat") as dispatch,
        ):
            bridge.deliver(self.db, bridge.config())
        choose.assert_called_once()
        dispatch.assert_called_once()
        self.assertEqual(dispatch.call_args.args[1:3], (parallel, "literature-session"))
        self.assertNotEqual(bridge.windows.ticket_marker(self.db, parallel), "accounting")
        self.assertEqual(bridge.windows.ticket_marker(self.db, follow), "accounting")
        (addition,) = bridge.conversation.additions(self.db, TICKET)
        self.assertEqual(addition["message_id"], "om_followacct")
        self.assertTrue(any("om_followacct" in command and '"OK"' in " ".join(command) for command in self.commands))

    def test_explicit_rejection_falls_back_in_place(self):
        self.enroll()
        reject = subprocess.CalledProcessError(1, "im", stderr=b'{"ok":false,"error":{"code":230099}}')
        self.send.side_effect = [reject, b'{"ok":true,"data":{"message_id":"om_text"}}']
        self.act("update", "已开始")
        self.act("update", "已开始")
        self.assertEqual(self.send.call_count, 2)
        first, fallback = [call.args[0] for call in self.send.call_args_list]
        self.assertIn("interactive", first)
        self.assertIn("--text=已开始", fallback)
        self.assertTrue(all("--reply-in-thread" in argv and EVENT["message_id"] in argv for argv in [first, fallback]))
        self.send.side_effect = self.receipt
        self.act("update", "第二阶段完成")
        self.assertIn("--text=第二阶段完成", self.commands[0])

    def test_lost_create_receipt_reuses_payload_and_expires_safely(self):
        self.enroll()
        self.send.side_effect = [subprocess.TimeoutExpired("im", 8), b'{"ok":true,"data":{}}']
        for text in ("已开始", "有新进展"):
            with self.assertRaises((RuntimeError, subprocess.TimeoutExpired)):
                self.act("update", text)
            self.db = self.connect()
        first, second = [call.args[0] for call in self.send.call_args_list]
        self.assertEqual(first, second)
        self.send.side_effect = [b'{"ok":false,"error":{"code":230099}}']
        with self.assertRaisesRegex(RuntimeError, "回执不明"):
            self.act("update", "有新进展")
        self.now += 3601
        with self.assertRaisesRegex(RuntimeError, "去重窗口"):
            self.act("update", "已完成核对")
        self.assertEqual(self.send.call_count, 3)
        self.send.side_effect = self.receipt
        self.act("reply", "结果")
        self.assertEqual(len(self.commands), 1)

    def test_patch_timeout_stays_on_card_and_final_still_sends(self):
        self.enroll()
        self.act("update", "正在检查")
        self.send.side_effect = [subprocess.TimeoutExpired("patch", 8), b'{"ok":false,"error":{"code":230027}}']
        with self.assertRaises(subprocess.TimeoutExpired):
            self.act("update", "检查完毕")
        with self.assertRaisesRegex(RuntimeError, "回执不明"):
            self.act("update", "检查完毕")
        self.assertTrue(all("patch" in call.args[0] for call in self.send.call_args_list[-2:]))
        self.send.side_effect = self.receipt
        self.act("reply", "结果")
        self.assertIn("--text=结果", self.commands[-2])

    def test_fallback_timeout_restarts_with_same_text_and_uuid(self):
        self.enroll()
        reject = b'{"ok":false,"error":{"code":230099}}'
        self.send.side_effect = [reject, subprocess.TimeoutExpired("text", 8)]
        with self.assertRaises(subprocess.TimeoutExpired):
            self.act("update", "核对资料")
        self.db = self.connect()
        self.send.side_effect = self.receipt
        self.act("update", "核对资料")
        first, text, replay = [call.args[0] for call in self.send.call_args_list]
        self.assertIn("interactive", first)
        self.assertEqual(text, replay)
        self.assertIn("--text=核对资料", text)

    def test_reserved_final_reply_replays_after_worker_is_attached(self):
        self.enroll()
        self.send.side_effect = subprocess.TimeoutExpired("reply", 45)
        with self.assertRaises(subprocess.TimeoutExpired):
            self.act("reply", "最终结果")
        original_request = self.send.call_args.args[0]
        self.db = self.connect()
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:ctx_new' WHERE ticket=?", (TICKET,))
        self.send.side_effect = self.receipt
        with patch.object(bridge.telemetry, "is_worker_active", side_effect=AssertionError("already reserved")):
            self.act("reply", "最终结果")
        self.assertEqual(self.send.call_args.args[0], original_request)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("done",))

    def test_final_timeout_cannot_change_recipient_or_send_after_expiry(self):
        self.enroll(private=True)
        self.act("update", "核对中")
        self.send.side_effect = subprocess.TimeoutExpired("reply", 45)
        with self.assertRaises(subprocess.TimeoutExpired):
            self.act("reply", "结果")
        self.db = self.connect()
        self.send.side_effect = self.receipt
        with self.assertRaisesRegex(ValueError, "待核对"):
            self.act("owner-reply", "结果")
        with self.assertRaisesRegex(ValueError, "待核对"):
            self.act("reply", "改后的结果")
        self.now += 3600
        with self.assertRaisesRegex(ValueError, "待核对"):
            self.act("reply", "结果")
        bridge.quiet_updates(self.db)
        self.assertEqual(self.send.call_count, 2)

    def test_concurrent_restarts_publish_one_stage(self):
        event = self.enroll()
        progress.schema(self.db)
        gate = threading.Barrier(2)

        def publish():
            with contextlib.closing(sqlite3.connect(self.path)) as db:
                gate.wait(timeout=4)
                progress.prepare_stage(db, TICKET, "并发进度")
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    progress.update(db, TICKET, event, "并发进度", bridge.lark, {})

        with ThreadPoolExecutor(max_workers=2) as executor:
            runs = [executor.submit(publish) for _ in range(2)]
            for run in runs:
                run.result(timeout=5)
        self.assertEqual(len(self.commands), 1)
        self.assertIn("interactive", self.commands[0])

    def test_locked_private_request_and_waiting_supplement_do_not_open_cards(self):
        self.enroll()
        self.enroll(private=True, state="linked", ticket="b" * 48, message_id="om_more")
        with self.db:
            self.db.execute("UPDATE work SET parent=? WHERE ticket=?", (TICKET, "b" * 48))
        with self.assertRaisesRegex(ValueError, "补充"):
            self.act("update", "旧进展")
        with self.db:
            self.db.execute("UPDATE inbox SET state='owner_only' WHERE ticket=?", (TICKET,))
        with self.assertRaises(ValueError):
            self.act("update", "私事")
        self.assertFalse(self.commands)
        self.assertFalse(self.db.execute("SELECT 1 FROM progress_posts").fetchall())

    def test_private_receipt_is_optional_and_fixed_to_original_group_thread(self):
        private_text = "私聊正文和私人链接"
        self.enroll(state="owner_only")
        with self.assertRaises(ValueError):
            self.act("private-receipt")
        self.act("owner-reply", private_text)
        self.assertEqual(len(self.commands), 1)
        self.assertIn(bridge.OWNER, self.commands[0])
        self.db = self.connect()
        with patch.object(bridge, "config", return_value={"group": "oc_other"}), self.assertRaises(ValueError):
            self.act("private-receipt")
        self.act("private-receipt", private_text)
        self.act("private-receipt")
        self.assertEqual(len(self.commands), 2)
        notice = self.commands[-1]
        self.assertIn(EVENT["message_id"], notice)
        self.assertIn("--reply-in-thread", notice)
        self.assertIn("--text=已经私聊发你了", notice)
        self.assertFalse(any(private_text in arg for arg in notice))
        self.assertNotIn("--chat-id", notice)
        self.assertEqual(
            self.db.execute("SELECT scope,answer FROM history").fetchall(), [(bridge.OWNER_SCOPE, private_text)]
        )
        with self.assertRaises(ValueError):
            self.act("reply", private_text)

    def test_unconfirmed_or_mismatched_private_delivery_keeps_group_silent(self):
        self.enroll(state="owner_only")
        self.send.side_effect = [
            subprocess.TimeoutExpired("dm", 45),
            b'{"ok":true,"data":{}}',
            b'{"ok":true,"data":{"message_id":"om_wrong","chat_id":"oc_other"}}',
        ]
        for _ in range(3):
            with self.assertRaises((subprocess.TimeoutExpired, RuntimeError)):
                self.act("owner-reply", "私人内容")
            with self.assertRaises(ValueError):
                self.act("private-receipt")
        self.assertEqual(self.send.call_count, 3)
        self.assertTrue(all("--user-id" in call.args[0] for call in self.send.call_args_list))
        self.assertEqual(self.db.execute("SELECT state FROM inbox").fetchone(), ("owner_only",))

    def test_dm_origin_and_public_answer_cannot_enable_private_receipt(self):
        self.enroll(private=True, state="owner_only")
        self.act("owner-reply", "私聊")
        with self.assertRaises(ValueError):
            self.act("private-receipt")
        other = "b" * 48
        self.enroll(ticket=other, message_id="om_public")
        self.act("reply", "公开答复", other)
        self.assertIn("--reply-in-thread", self.commands[-1])
        with self.assertRaises(ValueError):
            self.act("private-receipt", ticket=other)
        self.assertEqual(len(self.commands), 2)

    def test_private_receipt_timeout_retries_only_fixed_notice(self):
        self.enroll(state="owner_only")
        self.act("owner-reply", "私人答复")
        self.send.side_effect = subprocess.TimeoutExpired("notice", 8)
        with self.assertRaises(subprocess.TimeoutExpired):
            self.act("private-receipt")
        self.db = self.connect()
        self.send.side_effect = self.receipt
        self.act("private-receipt")
        self.assertEqual(self.send.call_args_list[1].args[0], self.send.call_args_list[2].args[0])
        self.assertEqual(sum("--user-id" in call.args[0] for call in self.send.call_args_list), 1)

    def test_closed_ticket_receipt_requires_original_window_and_keeps_done(self):
        self.enroll(state="owner_only")
        with self.db:
            bridge.sent_schema(self.db)
            self.db.execute(
                "INSERT INTO sent_messages VALUES ('om_private',?,?,'owner-reply',?)",
                (TICKET, EVENT["message_id"], bridge.OWNER_DM_CHAT),
            )
            self.db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (TICKET,))
        for session in ("", "22222222-2222-4222-8222-222222222222"):
            with patch.dict("os.environ", {"ORCA_AGENT_SESSION_ID": session}), self.assertRaises(ValueError):
                self.act("private-receipt")
        self.assertFalse(self.commands)
        self.act("private-receipt")
        self.db = self.connect()
        self.act("private-receipt")
        self.assertEqual(len(self.commands), 1)
        self.assertIn("--text=" + bridge.PRIVATE_RECEIPT, self.commands[0])
        self.assertEqual(self.db.execute("SELECT state,event FROM inbox").fetchone(), ("done", "{}"))

    def test_followup_links_even_if_reaction_fails(self):
        self.enroll(private=True)
        other = "b" * 48
        correction = self.enroll(
            private=True, ticket=other, state="queued", message_id="om_more", content="补充：加上日期"
        )
        self.send.side_effect = subprocess.TimeoutExpired("im", 8)
        with patch("windows.route") as route, patch("windows.materialize") as materialize:
            bridge.deliver(self.db, bridge.config())
            self.assertEqual(
                self.db.execute("SELECT state FROM inbox WHERE ticket=?", (other,)).fetchone(), ("linked",)
            )
            self.send.side_effect = self.receipt
            bridge.deliver(self.db, bridge.config())
            bridge.deliver(self.db, bridge.config())
            route.assert_not_called()
            materialize.assert_not_called()
        (first,) = [call.args[0] for call in self.send.call_args_list]
        self.assertIn(correction["message_id"], first)
        self.assertIn("reactions", first)
        self.assertEqual(bridge.conversation.additions(self.db, TICKET)[0]["text"], correction["content"])

    def test_private_supplement_quoting_completed_work_stays_independent(self):
        self.enroll(private=True, state="done")
        bridge.progress.schema(self.db)
        bridge.choices.schema(self.db)
        bridge.windows.schema(self.db)
        bridge.sent_schema(self.db)
        pending = "b" * 48
        self.enroll(private=True, ticket=pending, message_id="om_pending")
        with self.db:
            self.db.execute("UPDATE inbox SET event='{}' WHERE ticket=?", (TICKET,))
            self.db.execute(
                "INSERT INTO sent_messages VALUES (?,?,?,'reply',?)",
                ("om_old_result", TICKET, EVENT["message_id"], bridge.OWNER_DM_CHAT),
            )
        for number, reference in enumerate(
            (
                {"reply_to": EVENT["message_id"]},
                {"root_id": EVENT["message_id"]},
                {"reply_to": "om_unknown", "root_id": EVENT["message_id"]},
                {"reply_to": "om_old_result"},
            )
        ):
            with self.subTest(reference=reference):
                ticket = str(number) * 48
                event = self.enroll(
                    private=True,
                    ticket=ticket,
                    state="queued",
                    message_id=f"om_more{number}",
                    content="补充：加上日期",
                    **reference,
                )
                with patch.object(bridge.windows, "route") as route:
                    self.assertFalse(bridge.link_supplement(self.db, ticket, event))
                    route.assert_not_called()
                self.assertEqual(
                    self.db.execute("SELECT state FROM inbox WHERE ticket=?", (ticket,)).fetchone(), ("queued",)
                )
        self.assertEqual(bridge.conversation.additions(self.db, pending), [])
        self.assertFalse(self.commands)

    def test_private_supplement_uses_only_the_referenced_window(self):
        self.enroll(private=True, state="owner_only")
        bridge.progress.schema(self.db)
        bridge.choices.schema(self.db)
        bridge.windows.schema(self.db)
        unrelated = "b" * 48
        self.enroll(private=True, ticket=unrelated, message_id="om_unrelated")
        follow = "c" * 48
        event = self.enroll(
            private=True,
            ticket=follow,
            state="queued",
            message_id="om_more",
            root_id="om_card",
            content="补充：加上日期",
        )
        with self.db:
            self.db.execute("INSERT INTO progress_cards(ticket,mode,card) VALUES (?,'card','om_card')", (TICKET,))
            self.db.executemany(
                "INSERT INTO routes VALUES (?,?,'first',?,'')",
                [(TICKET, "original-window", self.now * 1000), (unrelated, "another-window", self.now * 1000)],
            )
        with patch.object(bridge.windows, "route") as route:
            self.assertFalse(bridge.link_supplement(self.db, follow, event))
            route.assert_not_called()
        same_window = "d" * 48
        self.enroll(private=True, ticket=same_window, message_id="om_same")
        with self.db:
            self.db.execute(
                "INSERT INTO routes VALUES (?,'original-window','first',?,'')", (same_window, self.now * 1000)
            )
        with patch.object(bridge, "quoted_message", return_value=None), patch("subprocess.run"):
            self.assertTrue(bridge.link_supplement(self.db, follow, event))
        self.assertEqual(
            self.db.execute("SELECT parent FROM work WHERE ticket=?", (follow,)).fetchone(), (same_window,)
        )
        self.assertEqual(bridge.conversation.additions(self.db, unrelated), [])

    def test_private_supplement_with_unknown_reference_uses_its_routed_window(self):
        self.enroll(private=True)
        bridge.progress.schema(self.db)
        bridge.choices.schema(self.db)
        bridge.windows.schema(self.db)
        with self.db:
            self.db.execute("INSERT INTO routes VALUES (?,'pending-window','first',?,'')", (TICKET, self.now * 1000))
        follow = "b" * 48
        event = self.enroll(
            private=True,
            ticket=follow,
            state="queued",
            message_id="om_more",
            reply_to="om_unknown",
            content="补充：加上日期",
        )
        with patch.object(bridge.windows, "route", return_value="different-window") as route:
            self.assertFalse(bridge.link_supplement(self.db, follow, event))
        route.assert_called_once()
        self.assertEqual(bridge.conversation.additions(self.db, TICKET), [])

    def test_group_reply_to_progress_card_reuses_parent_route(self):
        self.enroll()
        self.act("update", "正在整理")
        with self.db:
            self.db.execute("INSERT INTO routes VALUES (?,'same','first',?,'整理')", (TICKET, self.now * 1000))
        other = "b" * 48
        self.enroll(
            ticket=other,
            state="queued",
            message_id="om_follow",
            content="更正：按新版",
            root_id=EVENT["message_id"],
            reply_to="om_receipt1",
        )
        with patch.object(bridge, "quoted_message", return_value=None), patch("windows.route") as route:
            bridge.deliver(self.db, bridge.config())
            route.assert_not_called()
        ack = self.commands[-1]
        self.assertIn("reactions", ack)
        self.assertIn("om_follow", ack)
        self.assertIn('{"reaction_type":{"emoji_type":"OK"}}', ack)
        self.assertEqual(self.db.execute("SELECT marker FROM routes WHERE ticket=?", (other,)).fetchone(), ("same",))

    def test_active_topic_other_mentions_fold_reply_absorb_and_ignore(self):
        self.enroll()
        with self.db:
            bridge.conversation.activate(self.db, EVENT)
        for index, decision in enumerate(("reply", "absorb", "ignore")):
            mid = "om_msg" + str(index)
            stamp = self.now * 1000
            event = dict(
                EVENT,
                sender_id="ou_member",
                mentions=[{"id": "ou_peer"}],
                message_id=mid,
                root_id=EVENT["message_id"],
                create_time=str(stamp),
                content="@同伴 看看这个",
            )
            if decision == "reply":
                event["reply_to"] = EVENT["message_id"]
            with patch("time.time_ns", return_value=stamp * 1000000):
                self.assertTrue(bridge.record_live(self.db, event, GROUP, stamp, staging=True))
            with (
                patch.object(bridge.triage, "classify", return_value={"decision": decision}) as classify,
                patch.object(bridge, "acknowledge") as typing,
                patch("windows.route") as route,
                patch.object(bridge, "quoted_message", return_value=None),
                patch.object(bridge, "finish_typing") as clear,
            ):
                bridge.deliver(self.db, bridge.config())
                self.assertTrue(classify.call_args.kwargs["mentions_other"])
                self.assertEqual(typing.call_count, int(decision == "reply"))
                route.assert_not_called()
                clear.assert_called_once()
            state = self.db.execute("SELECT state FROM inbox WHERE mid=?", (mid,)).fetchone()[0]
            self.assertEqual(state, "done" if decision == "ignore" else "linked")
        additions = bridge.conversation.additions(self.db, TICKET)
        self.assertEqual([entry["message_id"] for entry in additions], ["om_msg0", "om_msg1"])
        self.assertTrue(all(entry["sender_id"] == "ou_member" for entry in additions))
        self.act("updates")
        self.act("reply", "汇总结果")
        self.assertEqual(len([command for command in self.commands if "+messages-reply" in command]), 1)

    def test_absorbed_context_available_after_routing(self):
        note = self.enroll(
            ticket="b" * 48,
            state="intake",
            message_id="om_note",
            content="下周验收",
            root_id="om_thread",
            mentions=[],
            _verified_topic="om_thread",
            sender_id="ou_peer",
        )
        with (
            patch.object(bridge.triage, "classify", return_value={"decision": "absorb"}),
            patch.object(bridge, "acknowledge") as typing,
        ):
            bridge.deliver(self.db, bridge.config())
            typing.assert_not_called()
        later = dict(note, message_id="om_later")
        with self.db:
            self.enroll(ticket=TICKET, message_id="om_later", root_id="om_thread")
            self.db.execute("INSERT INTO routes VALUES (?,'route','first',0,'')", (TICKET,))
            loc = bridge.conversation.location(self.db, later, bridge.OWNER_SCOPE)
        for keyword in ("", "下周"):
            self.assertIn("下周验收", bridge.conversation.lookup(self.db, loc, "om_later", keyword)[0]["question"])

    def test_switch_quoted_card_hands_off_only_its_worker(self):
        self.enroll(private=True)
        self.act("update", "核对原稿")
        self.now += 1
        self.enroll(private=True, ticket="b" * 48, message_id="om_parallel")
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:old' WHERE ticket=?", (TICKET,))
        self.enroll(
            private=True,
            state="queued",
            ticket="c" * 48,
            message_id="om_switch",
            reply_to="om_receipt1",
            content="立刻切换到 Neon High",
        )
        record = {
            "dispatch": {"id": "old", "processIncarnation": "structured:child", "progressNote": "已检查原稿"},
            "worker": {"worktreeId": "folder:original"},
        }

        def cli(*args):
            if "worker-show" in args:
                return record
            if "worker-stop" in args:
                return {"dispatchId": "old", "processAction": "closed_agent_terminal", "state": "stopped"}
            if "worker-start" in args:
                self.assertIn("folder:original", args)
                self.assertIn("已检查原稿", args[-1])
                return {"state": "ready", "dispatchId": "new"}
            return {}

        with (
            patch.object(bridge.model_switch, "_lookup_worker", return_value=("child", "folder:original")),
            patch.object(bridge.model_switch, "apply_session_switch", return_value={"status": "busy"}),
            patch("windows.cli", side_effect=cli) as commands,
        ):
            bridge.deliver(self.db, bridge.config())
            bridge.deliver(self.db, bridge.config())
        self.assertEqual(
            [call.args[1] for call in commands.call_args_list], ["worker-show", "send", "worker-stop", "worker-start"]
        )
        self.assertEqual(
            self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone()[0], "dispatch:new"
        )
        self.assertIsNone(self.db.execute("SELECT worker FROM work WHERE mid='om_parallel'").fetchone()[0])
        self.assertIn("Gemini 4 Neon (High)", self.db.execute("SELECT stage FROM progress_cards").fetchone()[0])

    def test_active_sampler_requests_attached_worker_and_three_second_poll(self):
        self.enroll()
        stage = "核对原稿\n```python\nprint(1)"
        self.act("update", stage)
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:child' WHERE ticket=?", (TICKET,))
        self.now += 3
        snapshot = {
            "model": "Gemini 4 Neon (Medium)",
            "action": "▶ 正在运行 python 脚本",
            "plan": "**当前计划**\n- 🔄 核对",
            "call_id": "call_private",
        }
        with (
            patch.object(bridge, "PRIVATE", self.path.parent),
            patch.object(bridge, "open_bridge", return_value=self.connect()),
            patch("telemetry.inspect_live", return_value=snapshot) as inspect,
            patch("time.sleep", side_effect=KeyboardInterrupt) as sleep,
            self.assertRaises(KeyboardInterrupt),
        ):
            bridge.monitor_progress()
        inspect.assert_called_once_with(self.session, TICKET, worker="dispatch:child")
        sleep.assert_called_once_with(3)
        patch_data = json.loads(self.commands[-1][self.commands[-1].index("--data") + 1])
        body, plan, live = progress_blocks(patch_data["content"])
        self.assertEqual(body, {"tag": "markdown", "content": "核对原稿\n" + r"print\(1\)"})
        self.assertEqual(plan, {"tag": "markdown", "content": snapshot["plan"]})
        self.assertEqual(live["tag"], "markdown")
        self.assertEqual(live["text_size"], "notation")
        content = live["content"]
        self.assertIn("执行模型：Gemini 4 Neon (Medium) · ▶ 正在运行 python 脚本", content)
        self.assertNotIn("读取文件", content)

    def test_idle_sampler_sleeps_fifteen_seconds(self):
        with (
            patch.object(bridge, "open_bridge", return_value=self.connect()),
            patch("time.sleep", side_effect=KeyboardInterrupt) as sleep,
            self.assertRaises(KeyboardInterrupt),
        ):
            bridge.monitor_progress()
        sleep.assert_called_once_with(15)

    def test_unquoted_owner_switch_applies_then_forwards_only_remainder(self):
        self.enroll(private=True)
        self.enroll(
            private=True,
            ticket="b" * 48,
            state="intake",
            message_id="om_switch",
            content="切换到 Neon High，然后核对日期",
        )
        catalog = {"models": [{"id": "gemini-4-neon", "efforts": ["high"]}]}
        with (
            patch("orca_runtime.call", side_effect=[catalog, {"page": {"working": False, "fence": 1}}]),
            patch("orca_runtime.set_option") as setter,
            patch("windows.route") as route,
        ):
            bridge.deliver(self.db, bridge.config())
            route.assert_not_called()
        self.assertEqual(setter.call_count, 2)
        self.assertEqual(bridge.model_switch.get_model_preference(self.db, bridge.OWNER_SCOPE)["effort"], "high")
        (addition,) = bridge.conversation.additions(self.db, TICKET)
        self.assertEqual(addition["text"], "然后核对日期")
        self.assertFalse(self.commands)

    def test_failed_model_switch_acknowledges_and_dispatches_business_remainder(self):
        self.enroll(private=True)
        switch = "b" * 48
        self.enroll(
            private=True,
            ticket=switch,
            state="queued",
            message_id="om_switch",
            content="切换到 Neon High，然后核对日期",
        )
        with (
            patch.object(
                bridge.model_switch, "switch_task_model", return_value={"status": "failed", "message": "未确认切换。"}
            ),
            patch.object(bridge.windows, "materialize", return_value=self.session),
            patch.object(bridge, "hand_to_chat") as send,
        ):
            bridge.deliver(self.db, bridge.config())
        send.assert_called_once()
        payload = json.loads(send.call_args.args[-1].splitlines()[-1])
        self.assertEqual(payload["text"], "然后核对日期")
        self.assertTrue(any(arg.startswith("--text=") and "附带指令已保留" in arg for arg in self.commands[0]))
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (switch,)).fetchone(), ("claimed",))
        self.assertEqual(bridge.conversation.additions(self.db, TICKET), [])

    def test_after_turn_model_switch_refreshes_progress_card_when_idle(self):
        self.enroll(private=True)
        self.act("update", "核对原稿")
        plan = "**当前计划**\n- 🔄 核对原稿"

        def activity(ticket):
            return {"plan": plan}

        activity.cache = {}
        self.now += progress.LIVE_SECONDS
        bridge.quiet_updates(self.db, activity)
        self.enroll(
            private=True, ticket="b" * 48, state="queued", message_id="om_switch", content="本轮结束后切换到 Neon High"
        )
        with (
            # Finish the reaction receipt before its temporary database is removed.
            ThreadPoolExecutor(max_workers=1) as receipts,
            patch.object(bridge, "_acks", receipts),
            patch.object(
                bridge.model_switch, "switch_task_model", return_value={"status": "pending", "session_id": self.session}
            ),
            patch.object(
                bridge.model_switch,
                "apply_session_switch",
                side_effect=[{"status": "busy"}, {"status": "switched", "label": "Gemini 4 Neon"}],
            ),
        ):
            bridge.deliver(self.db, bridge.config())
            bridge.deliver(self.db, bridge.config())
            self.assertTrue(any("--text=收到，本轮结束后切换。" in command for command in self.commands))
            bridge.deliver(self.db, bridge.config())
        self.assertIn("Gemini 4 Neon", self.db.execute("SELECT stage FROM progress_cards").fetchone()[0])
        command = next(command for command in reversed(self.commands) if "patch" in command)
        self.assertIn("patch", command)
        updated_card = json.loads(json.loads(command[command.index("--data") + 1])["content"])
        self.assertIn({"tag": "markdown", "content": plan}, updated_card["body"]["elements"][2]["elements"])

    def test_private_cross_backend_opens_target_window_and_dispatches_remainder(self):
        self.enroll(private=True, content="配置电脑", message_id="om_previous")
        bridge.windows.schema(self.db)
        old_scope = json.dumps(["p2p", bridge.OWNER, "old"])
        old_pref = {"agent": "codex", "model": "gpt-6.2-sol", "effort": "medium"}
        with self.db:
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (TICKET,))
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,?,?)",
                ("old", "p2p/" + bridge.OWNER_DM_CHAT, self.now * 1000, self.session, "配置电脑"),
            )
            self.db.execute(
                "INSERT INTO routes VALUES (?,?,?,?,?)", (TICKET, "old", "first", self.now * 1000, "配置电脑")
            )
            bridge.model_switch._save_preference(self.db, old_scope, old_pref)
        self.now += 1
        switch = "b" * 48
        self.enroll(
            private=True,
            ticket=switch,
            state="queued",
            message_id="om_switch",
            reply_to="om_previous",
            content="切换 gemini 的 hy 模型，帮我完成配置",
        )
        with (
            patch.object(
                bridge.model_switch.orca_runtime,
                "call",
                return_value={"models": [{"id": "gpt-6.2-sol"}], "current": {"model": "gpt-6.2-sol"}},
            ),
            patch.object(bridge.windows, "materialize", return_value="antigravity-session") as materialize,
            patch.object(bridge.windows, "choose") as choose,
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(bridge, "hand_to_chat") as dispatch,
        ):
            bridge.deliver(self.db, bridge.config())
        choose.assert_not_called()
        marker = bridge.windows.ticket_marker(self.db, switch)
        self.assertNotEqual(marker, "old")
        self.assertEqual(materialize.call_args_list[0].args, (self.db, marker))
        self.assertEqual(
            materialize.call_args_list[0].kwargs, {"agent": "antigravity", "model": "gemini-4-hydrogen", "effort": None}
        )
        dispatch.assert_called_once()
        self.assertEqual(dispatch.call_args.args[1:3], (switch, "antigravity-session"))
        payload = json.loads(dispatch.call_args.args[-1].splitlines()[-1])
        self.assertEqual(payload["text"], "帮我完成配置")
        target_pref = {"agent": "antigravity", "model": "gemini-4-hydrogen", "effort": None}
        self.assertEqual(payload["model_preference"], target_pref)
        self.assertEqual(bridge.model_switch.get_model_preference(self.db, old_scope), old_pref)
        self.assertEqual(
            bridge.model_switch.get_model_preference(self.db, json.dumps(["p2p", bridge.OWNER, marker])), target_pref
        )

    def test_private_preference_is_isolated_by_window_marker(self):
        event = self.enroll(private=True)
        bridge.windows.schema(self.db)
        with self.db:
            for marker, model in (("first", "gemini-4-hydrogen"), ("second", "gemini-4-neon")):
                self.db.execute(
                    "INSERT INTO rooms VALUES (?,?,?,?,?)",
                    (marker, "p2p/" + bridge.OWNER_DM_CHAT, self.now, marker + "-session", marker),
                )
                bridge.model_switch._save_preference(
                    self.db,
                    bridge.preference_scope(event, bridge.OWNER_SCOPE, marker),
                    {"agent": "antigravity", "model": model, "effort": "medium"},
                )
        loc = bridge.conversation.location(self.db, event, bridge.OWNER_SCOPE)
        self.assertEqual(bridge.saved_model_preference(self.db, event, loc, "first")["model"], "gemini-4-hydrogen")
        self.assertEqual(bridge.saved_model_preference(self.db, event, loc, "second")["model"], "gemini-4-neon")
        self.assertIsNone(bridge.saved_model_preference(self.db, event, loc, "new-window"))

    def test_task_scoped_switch_does_not_overwrite_conversation_preference(self):
        event = self.enroll(private=True)
        bridge.windows.schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,?,?)",
                ("topic", "p2p/" + bridge.OWNER_DM_CHAT, self.now, self.session, "核对"),
            )
            self.db.execute("INSERT INTO routes VALUES (?,?,?,?,?)", (TICKET, "topic", "first", self.now, "核对"))
        loc = bridge.conversation.location(self.db, event, bridge.OWNER_SCOPE)
        scope = bridge.preference_scope(event, loc, "topic")
        with self.db:
            bridge.model_switch._save_preference(
                self.db, scope, {"agent": "antigravity", "model": "gemini-4-hydrogen", "effort": "medium"}
            )
        with (
            patch.object(
                bridge.model_switch,
                "apply_session_switch",
                return_value={"status": "switched", "label": "Gemini 4 Neon", "scope": "in_place"},
            ),
            patch.object(
                bridge.model_switch.orca_runtime,
                "call",
                return_value={"current": {"model": "gemini-4-hydrogen", "effort": "medium"}},
            ),
        ):
            result = bridge.model_switch.switch_task_model(
                self.db,
                target={
                    "agent": "antigravity",
                    "model": "gemini-4-neon",
                    "effort": "high",
                    "scope": "task",
                    "remainder": "",
                    "mode": "interrupt",
                },
                session_id=self.session,
                scope=scope,
                sender_id=bridge.OWNER,
            )
        self.assertEqual(result["status"], "switched")
        self.assertEqual(
            result["task_preference"], {"agent": "antigravity", "model": "gemini-4-neon", "effort": "high"}
        )
        self.assertEqual(bridge.model_switch.get_model_preference(self.db, scope)["model"], "gemini-4-hydrogen")

    def test_unattached_handoff_requires_completed_stop_turn_and_idle(self):
        self.enroll(private=True)
        bridge.progress.schema(self.db)
        bridge.preclaim_schema(self.db)
        plan = {
            "ticket": TICKET,
            "worker_dispatch": None,
            "workspace": "folder:pika",
            "agent": "antigravity",
            "model": "gemini-4-neon",
            "effort": "high",
        }
        with (
            patch.object(bridge.windows, "send", return_value={"requestId": "stop-request"}),
            patch.object(bridge.windows, "cli", return_value={"status": "done", "outcome": "success"}) as cli,
            patch.object(bridge.model_switch, "_wait_for_idle", return_value=None),
        ):
            with self.assertRaisesRegex(RuntimeError, "尚未空闲"):
                bridge.handoff_worker(self.db, self.session, plan)
            cli.assert_called_once_with("agent", "wait", "stop-request", "--timeout", "5")

    def test_inflight_attachment_preserves_quote_and_media_without_extra_reply(self):
        self.enroll()
        other = self.enroll(
            ticket="b" * 48,
            state="intake",
            message_id="om_audio",
            message_type="audio",
            root_id=EVENT["message_id"],
            reply_to=EVENT["message_id"],
            sender_id="ou_peer",
            mentions=[],
            _verified_topic=EVENT["message_id"],
        )
        extracted = {"type": "audio", "files": [{"path": "private/clip.opus", "preview": "转写内容"}]}
        quote = {"message_id": other["reply_to"], "available": True}

        def outside_transaction(result):
            self.assertFalse(self.db.in_transaction)
            with contextlib.closing(sqlite3.connect(self.path, timeout=0)) as writer:
                writer.execute("BEGIN IMMEDIATE")
            return result

        with (
            patch.object(bridge, "quoted_message", side_effect=lambda _: outside_transaction(quote)),
            patch("media.extract_media_event", side_effect=lambda *a, **kw: outside_transaction(extracted)),
            patch.object(bridge, "acknowledge") as typing,
        ):
            bridge.deliver(self.db, bridge.config())
            typing.assert_not_called()
        (supplement,) = bridge.conversation.additions(self.db, TICKET)
        self.assertEqual((supplement["media"], supplement["quoted_message"]), (extracted, quote))
        self.assertFalse(self.commands)

    def test_supplement_rechecks_original_state_after_transcription(self):
        self.enroll()
        follow = "b" * 48
        event = self.enroll(
            ticket=follow,
            state="queued",
            message_id="om_audio",
            message_type="audio",
            root_id=EVENT["message_id"],
            reply_to=EVENT["message_id"],
        )
        bridge.progress.schema(self.db)
        bridge.choices.schema(self.db)
        bridge.windows.schema(self.db)

        def complete_original(*args, **kwargs):
            with contextlib.closing(sqlite3.connect(self.path, timeout=0)) as writer, writer:
                writer.execute("UPDATE inbox SET state='done' WHERE ticket=?", (TICKET,))
            return {"text": "语音转写"}

        with (
            patch.object(bridge.media, "extract_media_event", side_effect=complete_original),
            patch.object(bridge, "quoted_message", return_value=None),
        ):
            self.assertFalse(bridge.link_supplement(self.db, follow, event))
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (follow,)).fetchone(), ("queued",))
        self.assertEqual(bridge.conversation.additions(self.db, TICKET), [])

    def test_independent_question_during_await_choice_gets_its_own_ticket(self):
        for private in (True, False):
            with self.subTest(private=private):
                parent = TICKET if private else "c" * 48
                follow = "b" * 48 if private else "d" * 48
                root = "om_litdm" if private else "om_litgroup"
                self.enroll(private=private, ticket=parent, message_id=root, state="await_choice", content="查论文")
                metadata = {} if private else {"root_id": root, "_active_topic": True, "mentions": []}
                self.enroll(
                    private=private,
                    ticket=follow,
                    state="queued",
                    message_id=root + "time",
                    content="北京几点了？",
                    **metadata,
                )
                with (
                    patch.object(bridge, "hand_to_chat") as send,
                    patch.object(bridge.windows, "materialize", return_value=self.session),
                    patch.object(bridge, "acknowledge"),
                ):
                    bridge.deliver(self.db, bridge.config())
                send.assert_called_once()
                self.assertEqual(send.call_args.args[1], follow)
                self.assertEqual(
                    self.db.execute("SELECT state FROM inbox WHERE ticket=?", (parent,)).fetchone(), ("await_choice",)
                )
                self.assertEqual(bridge.conversation.additions(self.db, parent), [])

    def test_rich_post_uses_real_text_and_inline_decorator_does_not_count_as_mention(self):
        post = {"zh_cn": {"title": "", "content": [[{"tag": "text", "text": "请核对 `@dataclass` 的用法？"}]]}}
        self.enroll(
            ticket=TICKET,
            state="queued",
            message_type="post",
            mentions=[],
            _active_topic=True,
            root_id="om_rich",
            content=json.dumps(post, ensure_ascii=False),
        )
        with (
            patch.object(bridge.triage, "classify", wraps=bridge.triage.classify) as classify,
            patch.object(bridge, "hand_to_chat") as send,
            patch.object(bridge, "acknowledge"),
            patch.object(bridge.windows, "materialize", return_value=self.session),
        ):
            bridge.deliver(self.db, bridge.config())
        self.assertEqual(classify.call_args.args[0], "请核对 `@dataclass` 的用法？")
        self.assertFalse(classify.call_args.kwargs["mentions_other"])
        self.assertTrue(bridge.looks_directed_elsewhere("请 @同伴 核对 `@dataclass`"))
        send.assert_called_once()

    def test_owner_inflight_followup_always_gets_ok_reaction(self):
        self.enroll()
        self.enroll(
            ticket="b" * 48,
            state="intake",
            message_id="om_ownerfollow",
            root_id=EVENT["message_id"],
            reply_to=EVENT["message_id"],
            sender_id=bridge.OWNER,
            mentions=[],
            _verified_topic=EVENT["message_id"],
            content="你看一下中西卡文件夹下有三个窗口，认真学习我的意见，总结一份放进去",
        )
        with patch.object(bridge, "acknowledge"):
            bridge.deliver(self.db, bridge.config())
        additions = bridge.conversation.additions(self.db, TICKET)
        self.assertEqual(len(additions), 1)
        self.assertTrue(
            any("reactions" in cmd and "om_ownerfollow" in cmd and '"OK"' in " ".join(cmd) for cmd in self.commands),
            self.commands,
        )

    def test_topic_initial_model_switch_persists_and_applies_to_followup_window(self):
        root_mid = "om_topicneonroot"
        first = "e" * 48
        second = "f" * 48
        self.enroll(
            ticket=first,
            state="intake",
            message_id=root_mid,
            sender_id=bridge.OWNER,
            content="@Pika 调用 neon 模型，基于今天的讨论，我们这里有什么需要更新的吗？给我列出来https://example.com/wiki/abc?from=from_copylink",
        )
        first_session = "11111111-1111-1111-1111-111111111111"
        second_session = "22222222-2222-2222-2222-222222222222"
        switched_sessions = []

        def fake_switch(session_id, target, **kwargs):
            switched_sessions.append((session_id, target["model"]))
            return {"status": "switched", "scope": "in_place", "session_id": session_id, "label": "Gemini 4 Neon"}

        def fake_materialize(target_session):
            def _mat(db, marker):
                with db:
                    db.execute("UPDATE rooms SET session=? WHERE marker=?", (target_session, marker))
                return target_session

            return _mat

        with (
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize(first_session)),
            patch.object(bridge.model_switch, "apply_session_switch", side_effect=fake_switch),
            patch.object(
                bridge.model_switch.orca_runtime,
                "call",
                return_value={"current": {"model": "gemini-4-neon", "effort": "medium"}},
            ),
            patch.object(bridge, "hand_to_chat") as send,
            patch.object(bridge, "acknowledge"),
        ):
            bridge.deliver(self.db, bridge.config())

        send.assert_called_once()
        self.assertIn((first_session, "gemini-4-neon"), switched_sessions)
        self.assertIn('"model": "gemini-4-neon"', send.call_args.args[3])
        scope = json.dumps(["group", EVENT["chat_id"], root_mid])
        self.assertEqual(bridge.model_switch.get_model_preference(self.db, scope)["model"], "gemini-4-neon")

        # Mark first ticket done, then send a follow-up in the same topic that lands on a fresh Hydrogen window.
        with self.db:
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (first,))
            self.db.execute("UPDATE rooms SET session=?", (second_session,))
        self.enroll(
            ticket=second,
            state="intake",
            message_id="om_topicneonfollow",
            root_id=root_mid,
            reply_to=root_mid,
            sender_id=bridge.OWNER,
            mentions=[],
            _verified_topic=root_mid,
            content="你复制一个新的文档，然后在这个文档里面修改吧",
        )
        with (
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize(second_session)),
            patch.object(bridge.model_switch, "apply_session_switch", side_effect=fake_switch),
            patch.object(
                bridge.model_switch.orca_runtime,
                "call",
                return_value={"current": {"model": "gemini-4-hydrogen", "effort": "medium"}},
            ),
            patch.object(bridge, "hand_to_chat") as send2,
            patch.object(bridge, "acknowledge"),
        ):
            bridge.deliver(self.db, bridge.config())

        send2.assert_called_once()
        self.assertIn((second_session, "gemini-4-neon"), switched_sessions)
        self.assertIn('"model": "gemini-4-neon"', send2.call_args.args[3])


class ProgressAndChoicesWaveBTests(IsolatedProgressCase):
    def test_rate_limit_99991400_retries_and_does_not_mark_uncertain(self):
        sleeps = []
        rate_err = b'{"ok":false,"error":{"code":99991400,"message":"rate limit"}}'
        ok_resp = b'{"ok":true,"data":{"message_id":"om_ok"}}'
        with patch("subprocess.check_output", side_effect=[rate_err, rate_err, ok_resp]):
            data = progress.request(["lark-cli"], {}, sleep_fn=sleeps.append)
        self.assertEqual(data["message_id"], "om_ok")
        self.assertEqual(len(sleeps), 2)

        # Persistent 99991400 raises RateLimited and must NOT insert progress_uncertain.
        db = sqlite3.connect(self.root / "rate-limit.sqlite")
        db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT, state TEXT, event TEXT)")
        db.execute("CREATE TABLE work(ticket TEXT PRIMARY KEY, parent TEXT, seen INTEGER)")
        progress.schema(db)
        db.execute("INSERT INTO inbox VALUES (?,?,?,?)", ("t" * 48, "om_src", "claimed", "{}"))
        progress.prepare_stage(db, "t" * 48, "处理中")
        with patch("progress.post", side_effect=progress.RateLimited("code=99991400")):
            with self.assertRaises(progress.RateLimited):
                progress.update(
                    db, "t" * 48, {"message_id": "om_src", "chat_type": "p2p"}, "处理中", lambda *a: list(a), {}
                )
        self.assertEqual(db.execute("SELECT count(*) FROM progress_uncertain").fetchone()[0], 0)
        db.close()

    def test_card_hierarchy_header_templates_and_28kb_cap(self):
        raw = progress.card(
            "```markdown\n## 主体进度\n已完成第一项\n```",
            live_detail="最近更新 12:00:00 · 正在检索",
            plan_text="**当前计划**\n- 🔄 第一步",
            header_template="orange",
            heading_prefix="处理中断",
        )
        doc = json.loads(raw)
        self.assertEqual(doc["header"]["template"], "orange")
        self.assertEqual(doc["header"]["title"]["content"], "处理中断")
        self.assertLessEqual(len(doc["header"]["title"]["content"]), 16)
        self.assertEqual(doc["config"], {"update_multi": True, "width_mode": "compact"})
        tags = [el["tag"] for el in doc["body"]["elements"]]
        self.assertEqual(tags, ["markdown", "collapsible_panel"])
        self.assertEqual(doc["body"]["elements"][0]["content"], "**主体进度**\n已完成第一项")
        panel = doc["body"]["elements"][-1]
        self.assertTrue(panel["expanded"])
        self.assertEqual(panel["elements"][-1]["text_size"], "notation")
        final = progress.card("完成", finished=True, plan_text="计划", live_detail="读取" * 40000)
        self.assertFalse(json.loads(final)["body"]["elements"][1]["expanded"])
        self.assertLessEqual(len(final.encode()), progress._CARD_SAFE_MAX_BYTES)

        empty = json.loads(progress.card("```markdown\n\n```"))
        self.assertEqual(empty["body"]["elements"][0]["content"], progress.FIRST_CARD_TEXT)
        huge = progress.card("甲" * 20000, plan_text="乙" * 5000, live_detail="最近更新 12:00:00")
        self.assertLessEqual(len(huge.encode("utf-8")), progress._CARD_SAFE_MAX_BYTES)
        self.assertIn("已自动截断", huge)

    def test_oversize_reply_detection(self):
        self.assertFalse(progress.is_oversize_reply("短消息"))
        long_text = "测" * 9000  # 27KB UTF-8
        self.assertTrue(progress.is_oversize_reply(long_text))
        detail = progress.classify_reply_format_detail("```mermaid\ngraph TD\nA-->B\n```\n" + long_text)
        self.assertTrue(detail["oversize"])
        self.assertTrue(detail["has_mermaid"])

    def test_ambiguous_unkeyed_patch_uses_only_one_transport(self):
        import feishu_direct

        direct = unittest.mock.MagicMock()
        direct.patch_card.return_value = {}
        with patch("progress.request") as cli_req:
            progress.replace_card("om_1", '{"schema":"2.0"}', lambda *a: list(a), {}, direct_client=direct)
        direct.patch_card.assert_called_once()
        cli_req.assert_not_called()

        direct.patch_card.side_effect = feishu_direct.DirectFeishuError("transport_error")
        direct.patch_card.reset_mock()
        with patch("progress.request") as cli_req, self.assertRaises(progress.RequestError):
            progress.replace_card("om_1", '{"schema":"2.0"}', lambda *a: list(a), {}, direct_client=direct)
        direct.patch_card.assert_called_once()
        cli_req.assert_not_called()

    def test_choices_mobile_layout_short_and_long_options(self):
        import choices

        # Short options: fixed short header, question in body, horizontal column_set, recommended primary_filled
        _, _, _, card_short = choices.prepare(
            "t" * 48,
            json.dumps(
                {
                    "question": "这是一个非常非常长的确认问题，不应该撑爆手机屏幕顶部蓝色标题栏。",
                    "options": ["直接发出", "先看草稿"],
                    "recommended_index": 0,
                }
            ),
        )
        self.assertEqual(card_short["header"]["title"]["content"], "需要你确认")
        self.assertEqual(card_short["config"], {"update_multi": True, "width_mode": "compact"})
        self.assertIn("非常非常长的确认问题", card_short["body"]["elements"][0]["content"])
        col_set = next(el for el in card_short["body"]["elements"] if el["tag"] == "column_set")
        self.assertEqual((col_set["flex_mode"], len(col_set["columns"])), ("bisect", 2))
        btns = [col["elements"][0] for col in col_set["columns"]]
        self.assertEqual([b["text"]["content"] for b in btns], ["直接发出", "先看草稿"])
        self.assertTrue(all(b["width"] == "fill" for b in btns))
        self.assertEqual(btns[0]["type"], "primary_filled")
        self.assertEqual(btns[1]["type"], "default")

        _, _, _, card_long = choices.prepare(
            "t" * 48,
            json.dumps(
                {
                    "question": "选择发布方式",
                    "options": [
                        "选项一非常长超过了十六个字符的移动端按钮展示上限",
                        "选项二也很长同样会触发正文编号列表和紧凑按钮",
                    ],
                    "recommended_index": 1,
                }
            ),
        )
        self.assertEqual(card_long["header"]["title"]["content"], "需要你确认")
        self.assertIn("1. 选项一非常长", card_long["body"]["elements"][1]["content"])
        self.assertIn("（推荐）", card_long["body"]["elements"][1]["content"])
        col_set_long = next(el for el in card_long["body"]["elements"] if el["tag"] == "column_set")
        btns_long = [col["elements"][0] for col in col_set_long["columns"]]
        self.assertEqual([b["text"]["content"] for b in btns_long], ["选 1", "选 2"])
        self.assertEqual(btns_long[1]["type"], "primary_filled")

    def test_choice_grids_split_five_options_and_keep_original_indices(self):
        from choices import prepare, resolved_card

        for options, layout in (
            (["甲", "乙乙乙乙乙", "丙", "丁", "戊"], [("bisect", 2), ("bisect", 2)]),
            (["甲", "乙乙乙乙乙乙", "丙", "丁", "戊"], [("trisect", 3), ("bisect", 2)]),
            (["甲", "乙", "🌞"], [("trisect", 3)]),
        ):
            with self.subTest(options=options):
                nonce, question, original, card = prepare(
                    "t" * 48, json.dumps({"question": "选择方案", "options": options})
                )
                elements = card["body"]["elements"]
                rows = [el for el in elements if el["tag"] == "column_set"]
                self.assertEqual([(row["flex_mode"], len(row["columns"])) for row in rows], layout)
                buttons = []
                for element in elements:
                    if element["tag"] == "column_set":
                        for column in element["columns"]:
                            (button,) = column["elements"]
                            label = button["text"]["content"]
                            self.assertRegex(
                                label, r"^[\w ]{1," + ("3" if element["flex_mode"] == "trisect" else "5") + "}$"
                            )
                            buttons.append(button)
                    elif element["tag"] == "button":
                        buttons.append(element)
                self.assertEqual(original, options)
                self.assertEqual(
                    [b["behaviors"][0]["value"] for b in buttons],
                    [{"choice": nonce, "index": index} for index in range(len(options))],
                )
                self.assertTrue(all(b["width"] == "fill" for b in buttons))
                self.assertEqual(elements[-1]["text_size"], "notation")
                self.assertIn("点选后按该选项继续当前任务", elements[-1]["content"])
                confirmed = resolved_card(question, original[-1])
                self.assertLessEqual(len(confirmed["header"]["title"]["content"]), 16)
                self.assertEqual(confirmed["config"], card["config"])

    def test_reply_guard_downgrades_active_worker_and_allows_final_override(self):
        import bridge_cli

        with contextlib.closing(bridge.open_bridge()) as db:
            event = dict(EVENT, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, mentions=[], create_time="1800000000000")
            with db:
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (TICKET, event["message_id"], json.dumps(event)),
                )
                bridge.conversation.register(db, TICKET, event, bridge.OWNER_SCOPE)
                db.execute(
                    "UPDATE work SET owner_chat=?, worker='dispatch:ctx_busy' WHERE ticket=?",
                    ("11111111-1111-4111-8111-111111111111", TICKET),
                )
            commands = []

            def fake_cli(argv, env, **kw):
                commands.append(argv)
                data = {} if "patch" in argv else {"message_id": f"om_g{len(commands)}"}
                return json.dumps({"ok": True, "data": data}).encode()

            with (
                patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}),
                patch.object(bridge, "verify_identity"),
                patch.object(bridge.feishu_direct, "get_default_client", return_value=None),
                patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
                patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
                patch.object(
                    bridge.telemetry,
                    "_cli",
                    return_value={"dispatch": {"status": "dispatched"}, "worker": {"state": "ready"}},
                ),
            ):
                with (
                    patch.object(bridge.telemetry, "_cli", side_effect=TimeoutError("offline")),
                    patch("sys.stdin", io.StringIO("尚未核对 worker")),
                    self.assertRaisesRegex(ValueError, "暂无法核对"),
                ):
                    bridge.act(db, TICKET, True, destination="reply")
                self.assertEqual(commands, [])
                self.assertEqual(
                    db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("claimed",)
                )
                stderr = io.StringIO()
                with patch("sys.stdin", io.StringIO("我将开始排查")), contextlib.redirect_stderr(stderr):
                    bridge.act(db, TICKET, True, destination="reply")
                self.assertIn("downgraded_to", stderr.getvalue())
                self.assertIn("--final", stderr.getvalue())
                self.assertEqual(
                    db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("claimed",)
                )
                self.assertIsNone(
                    db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()[0]
                )
                self.assertIsNone(db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (TICKET,)).fetchone())

                # CLI --final overrides the guard even while worker appears active.
                with (
                    patch.object(bridge, "open_bridge", return_value=db),
                    patch.object(db, "close"),
                    patch("sys.stdin", io.StringIO("最终结论已确认")),
                ):
                    bridge_cli.main(["reply", TICKET, "--final"])
                self.assertEqual(db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("done",))
                self.assertEqual(
                    db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
                    ("green",),
                )

            # Terminal worker and unbound worker both close normally without --final.
            t_done = "b" * 48
            t_plain = "c" * 48
            for tid, mid, worker, cli_payload in (
                (t_done, "om_done", "dispatch:ctx_done", {"dispatch": {"status": "completed"}}),
                (t_plain, "om_plain", None, None),
            ):
                ev = dict(event, message_id=mid)
                with db:
                    db.execute(
                        "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')", (tid, mid, json.dumps(ev))
                    )
                    bridge.conversation.register(db, tid, ev, bridge.OWNER_SCOPE)
                    db.execute(
                        "UPDATE work SET owner_chat=?, worker=? WHERE ticket=?",
                        ("11111111-1111-4111-8111-111111111111", worker, tid),
                    )
                with (
                    patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}),
                    patch.object(bridge, "verify_identity"),
                    patch.object(bridge.feishu_direct, "get_default_client", return_value=None),
                    patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
                    patch.object(
                        bridge.telemetry,
                        "_cli",
                        side_effect=(lambda *a, **k: cli_payload) if cli_payload else AssertionError("unexpected cli"),
                    ),
                    patch("sys.stdin", io.StringIO("直接结单")),
                ):
                    bridge.act(db, tid, True, destination="reply")
                self.assertEqual(db.execute("SELECT state FROM inbox WHERE ticket=?", (tid,)).fetchone(), ("done",))

    def test_auto_bind_worker_coexisting_panel_and_retained_trace_on_finish(self):
        with contextlib.closing(bridge.open_bridge()) as db:
            now = 1800000000
            event = dict(
                EVENT, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, mentions=[], create_time=str((now - 20) * 1000)
            )
            with db:
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (TICKET, event["message_id"], json.dumps(event)),
                )
                bridge.conversation.register(db, TICKET, event, bridge.OWNER_SCOPE)
                db.execute(
                    "UPDATE work SET owner_chat=? WHERE ticket=?", ("11111111-1111-4111-8111-111111111111", TICKET)
                )
            actions_trail = "**最近动作**\n- ✅ 读取 windows.py（1s）\n- 🔄 运行 pytest test_windows.py（15s）"
            snapshot = {
                "model": "执行模型：Gemini 4 Hydrogen (Medium)",
                "action": "▶ 正在运行 pytest test_windows.py",
                "actions_text": actions_trail,
                "plan": "**当前计划**\n- ✅ 排查\n- 🔄 单测",
                "milestone": "刚排查完 windows.py，正在跑单测。",
                "call_id": "call_1",
                "discovered_worker": "dispatch:ctx_auto1",
            }
            patched = []

            def fake_cli(argv, env, **kw):
                if "patch" in argv:
                    patched.append(json.loads(json.loads(argv[argv.index("--data") + 1])["content"]))
                    return b'{"ok":true,"data":{}}'
                return json.dumps({"ok": True, "data": {"message_id": f"om_auto{len(patched)}"}}).encode()

            def activity(ticket):
                return dict(snapshot)

            activity.cache = {}
            with (
                patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}),
                patch.object(bridge, "verify_identity"),
                patch.object(bridge.feishu_direct, "get_default_client", return_value=None),
                patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
                patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
                patch("time.time", return_value=now),
            ):
                bridge.quiet_updates(db, activity)
                self.assertEqual(
                    db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone(), ("dispatch:ctx_auto1",)
                )
                # Update snapshot without plan_text -> actions_text fills collapsible panel.
                snapshot_no_plan = {**snapshot, "plan": "", "call_id": "call_2"}

                def activity2(ticket):
                    return dict(snapshot_no_plan)

                activity2.cache = dict(activity.cache)
                with patch("time.time", return_value=now + 5):
                    bridge.quiet_updates(db, activity2)
                latest_panel = patched[-1]["body"]["elements"][2]
                self.assertTrue(latest_panel["expanded"])
                self.assertEqual(
                    [el["content"] for el in latest_panel["elements"]],
                    [
                        "**最新进展**\n" + snapshot["milestone"],
                        actions_trail,
                    ],
                )
                # Restore full plan before finishing.
                with patch("time.time", return_value=now + 10):
                    bridge.quiet_updates(db, activity)

                terminal = Mock(
                    return_value=dict(
                        observed_worker="dispatch:ctx_auto1",
                        terminal_worker="dispatch:ctx_auto1",
                        worker_terminal_state="completed",
                    )
                )
                terminal.cache = {}
                with patch("time.time", return_value=now + 300):
                    bridge.quiet_updates(db, terminal)
                self.assertEqual(
                    db.execute("SELECT actions_text FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
                    (actions_trail,),
                )
                terminal.return_value["session_idle_seconds"] = 901
                with patch("time.time", return_value=now + 950):
                    bridge.quiet_updates(db, terminal)
                self.assertEqual(
                    db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
                    ("orange",),
                )

                # Finish with --final: green card keeps collapsed panel with plan + milestone + actions_text!
                with (
                    patch.object(bridge.telemetry, "_cli", return_value={"dispatch": {"status": "completed"}}),
                    patch("sys.stdin", io.StringIO("已完成全部重构与验收。")),
                ):
                    bridge.act(db, TICKET, True, destination="reply")

            final_card = patched[-1]
            self.assertEqual(final_card["header"]["template"], "green")
            panel = next(el for el in final_card["body"]["elements"] if el.get("tag") == "collapsible_panel")
            self.assertIs(panel["expanded"], False)
            self.assertEqual(
                [el["content"] for el in panel["elements"]],
                [
                    snapshot["plan"],
                    "**最新进展**\n" + snapshot["milestone"],
                    actions_trail,
                ],
            )
            self.assertIsNotNone(db.execute("SELECT * FROM progress_live WHERE ticket=?", (TICKET,)).fetchone())
            self.assertEqual(
                db.execute(
                    "SELECT actions_text, translation_pending FROM progress_cards WHERE ticket=?", (TICKET,)
                ).fetchone(),
                (actions_trail, 0),
            )
            with (
                patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}),
                patch.object(bridge, "verify_identity"),
                patch.object(
                    bridge.feishu_direct,
                    "cli_check_output",
                    side_effect=AssertionError("finished ticket must not repoll"),
                ),
            ):
                self.assertFalse(bridge.quiet_updates(db))

    def test_monitor_progress_enables_detailed_redaction_only_for_owner_channels(self):
        with contextlib.closing(bridge.open_bridge()) as db:
            owner_session = "11111111-1111-4111-8111-111111111111"
            event = dict(EVENT, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, mentions=[], create_time="1800000000000")
            with db:
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (TICKET, event["message_id"], json.dumps(event)),
                )
                bridge.conversation.register(db, TICKET, event, bridge.OWNER_SCOPE)
                db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (owner_session, TICKET))
                db.execute(
                    "INSERT INTO progress_cards(ticket,mode,card,stage,ping_at) VALUES (?,'card','om_dm','处理中',0)",
                    (TICKET,),
                )
            snapshot = {
                "model": "Gemini 4 Hydrogen (Medium)",
                "action": "▶ 正在读取 windows.py",
                "actions_text": "**最近动作**\n- 🔄 读取 windows.py",
                "plan": "**当前计划**\n- 🔄 核对 windows.py",
                "milestone": "正在读取 windows.py",
                "call_id": "call_dm",
            }
            commands = []
            with (
                patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}),
                patch.object(bridge, "verify_identity"),
                patch.object(bridge, "open_bridge", return_value=db),
                patch.object(bridge.feishu_direct, "get_default_client", return_value=None),
                patch.object(
                    bridge.feishu_direct,
                    "cli_check_output",
                    side_effect=lambda argv, env, **kw: commands.append(argv) or b'{"ok":true,"data":{}}',
                ),
                patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
                patch("telemetry.inspect_live", return_value=snapshot) as inspect,
                patch("time.sleep", side_effect=KeyboardInterrupt),
                self.assertRaises(KeyboardInterrupt),
            ):
                bridge.monitor_progress()
            inspect.assert_called_once_with(owner_session, TICKET, worker=None, detailed=True)
            self.assertIn("▶ 正在读取 windows.py", commands[-1][commands[-1].index("--data") + 1])
