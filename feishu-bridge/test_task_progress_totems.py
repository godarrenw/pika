from contextlib import ExitStack, closing
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import bridge
import feishu_direct
import progress
import progress_translation
import task_goal
import telemetry
from emoji_totems import PRIMARY_TOTEMS, RETENTION_SECONDS, TOTEM_LABELS, TotemStore


COMMAND_CHAT = "oc_testcommand"
SESSION = "11111111-1111-4111-8111-111111111111"
TICKET = "a" * 48


class TaskProgressTotemTest(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.callback(bridge.card_callbacks.flush_ack_logs)
        self.stack.enter_context(patch.object(bridge, "PRIVATE", self.private))
        self.cfg = {"group": bridge.JOINED, "owner_dm": True}
        self.stack.enter_context(patch.object(bridge, "config", return_value=self.cfg))
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        bridge.clear_identity_cache()
        self.addCleanup(bridge.clear_identity_cache)
        self.db = self.stack.enter_context(closing(bridge.open_bridge()))
        self.created = str(int((time.time() - 20) * 1000))

    def enqueue(self, chat, *, ticket=TICKET, sender=None, chat_type="group", mid="om_ownertask", **fields):
        event = dict(
            type=bridge.EVENT,
            message_type="text",
            sender_type="user",
            chat_id=chat,
            sender_id=sender or bridge.OWNER,
            chat_type=chat_type,
            message_id=mid,
            create_time=self.created,
            content="核查模板升级进度",
        )
        event.update(fields)
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')", (ticket, mid, json.dumps(event))
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)
        return event

    def deliver(self, session=SESSION):
        with (
            patch.object(bridge, "_runtime_wake", threading.Event()),
            patch.object(bridge, "acknowledge_queued"),
            patch.object(bridge, "hand_to_chat") as hand,
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(bridge, "resolve_work_packet", return_value=None),
            patch.object(bridge, "apply_saved_preference"),
            patch.object(bridge.triage, "classify", return_value={"decision": "reply"}),
            patch.object(
                bridge.windows,
                "materialize",
                side_effect=lambda db, marker: bridge.windows.bind_window(db, marker, session, None),
            ),
            patch.object(bridge._acks, "submit") as react,
        ):
            bridge.deliver(self.db, self.cfg)
        hand.assert_called_once()
        return react

    def initial_card(self):
        live = {"model": "Gemini 4 Hydrogen", "action": "核对模板", "plan": "核对模板，再确认交付"}
        with patch.object(bridge, "post_card", return_value=("om_card", None)) as post:
            bridge.automatic_first_cards(self.db, lambda _: live)
        return json.loads(post.call_args.args[1])

    def button_event(self, action, *, chat=COMMAND_CHAT, actor=bridge.OWNER, mid="om_card", ticket=TICKET, **value):
        return dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            operator_id=actor,
            chat_id=chat,
            message_id=mid,
            timestamp=str(time.time_ns() // 1_000_000),
            action_value=dict(action=action, ticket=ticket, **value),
        )

    def finish_card(self):
        with (
            patch.object(progress, "request", return_value={"message_id": "om_final"}),
            patch.object(progress, "replace_card") as patch_card,
            patch("sys.stdin", io.StringIO("已完成")),
        ):
            bridge.act(self.db, TICKET, True)
        return json.loads(patch_card.call_args.args[1])

    @staticmethod
    def buttons(card):
        return [
            button
            for element in card["body"]["elements"]
            if element["tag"] == "column_set"
            for column in element["columns"]
            for button in column["elements"]
            if button["tag"] == "button"
        ]

    def test_translation_repaints_same_card_when_telemetry_is_unchanged(self):
        ready, release = threading.Event(), threading.Event()
        cache = progress_translation.TranslationCache(ready.set)
        self.addCleanup(cache.executor.shutdown)
        self.addCleanup(release.set)
        self.enqueue(COMMAND_CHAT)
        self.deliver()
        plan = "1. [ ] Verify the latest build in `bridge.py`"
        live = {"model": "Gemini 4 Hydrogen", "action": "核对模板", "plan": plan}

        def activity(_):
            return live

        def translate(_):
            self.assertTrue(release.wait(3))
            return "1. [ ] 核对 `bridge.py` 的最新构建"

        activity.cache = {}
        with (
            patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
            patch.object(bridge, "_progress_translations", cache),
            patch.object(progress_translation, "translate", side_effect=translate) as magpie,
            patch.object(bridge, "post_card", return_value=("om_card", None)) as post,
            patch.object(progress, "replace_card") as patch_card,
        ):
            bridge.quiet_updates(self.db, activity)
            self.assertIn(plan, post.call_args.args[1])
            patch_card.assert_not_called()
            deadline = self.db.execute("SELECT ping_at FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()
            activity.cache[TICKET] = progress.digest(
                json.dumps([progress.FIRST_CARD_TEXT, live["model"], live["action"], plan, "", ""])
            )
            release.set()
            self.assertTrue(ready.wait(2))
            bridge.quiet_updates(self.db, activity)
            bridge.quiet_updates(self.db, activity)
            patch_card.assert_called_once()
            magpie.assert_called_once_with(plan)
            self.assertEqual(patch_card.call_args.args[0], "om_card")
            self.assertIn("核对", patch_card.call_args.args[1])
            self.assertIn("的最新构建", patch_card.call_args.args[1])
            self.assertIn("Gemini 4 Hydrogen", patch_card.call_args.args[1])
            self.assertEqual(
                self.db.execute("SELECT ping_at FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(), deadline
            )

    def test_translation_covers_milestone_and_detail_prose_without_touching_model_or_time(self):
        cache = progress_translation.TranslationCache(lambda: None)
        self.addCleanup(cache.executor.shutdown)
        prose = "Reviewing the latest changes"
        milestone = "Verified the latest build"
        detail = "最近更新 08:00:00 · Gemini 4 Hydrogen · " + prose
        translations = {prose: "正在核对最新修改", milestone: "已核对最新构建"}
        with (
            patch.object(bridge, "_progress_translations", cache),
            patch.object(progress_translation, "translate", side_effect=translations.__getitem__) as magpie,
        ):
            original = bridge.progress_live_display(detail, None, milestone)
            self.assertEqual(original, dict(live_detail=detail, plan_text=None, milestone=milestone))
            cache.executor.shutdown(wait=True)
            localized = bridge.progress_live_display(detail, None, milestone)
        self.assertCountEqual([call.args[0] for call in magpie.call_args_list], [prose, milestone])
        self.assertEqual(
            localized,
            dict(
                live_detail="最近更新 08:00:00 · Gemini 4 Hydrogen · 正在核对最新修改",
                plan_text=None,
                milestone="已核对最新构建",
            ),
        )

    def test_controls_are_scoped_for_running_and_completed_cards(self):
        for chat, chat_type, sender, finished_label in (
            (bridge.OWNER_DM_CHAT, "p2p", bridge.OWNER, "开新话题"),
            (COMMAND_CHAT, "group", bridge.OWNER, "打开控制台"),
            (bridge.inbox_cards.INBOX_CHAT_ID, "group", bridge.OWNER, "打开控制台"),
            ("oc_external", "group", bridge.OWNER, None),
            ("oc_external", "group", bridge.DELEGATE, None),
        ):
            with self.subTest(chat=chat, sender=sender), closing(sqlite3.connect(":memory:")) as db:
                bridge.progress.schema(db)
                event = dict(chat_type=chat_type, chat_id=chat, sender_id=sender, content="核对测试")
                with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
                    context = bridge.progress_context(db, TICKET, event)
                for finished in (False, True):
                    card = progress.card("近期动态" * 8000, ticket=TICKET, finished=finished, **context)
                    self.assertLessEqual(len(card.encode()), 28 * 1024)
                    buttons = self.buttons(json.loads(card))
                    labels = [button["text"]["content"] for button in buttons]
                    expected = ["换模型重试", finished_label] if finished else ["停止本任务", "刷新进度"]
                    self.assertEqual(labels, expected if finished_label else [])
                    if buttons and not finished:
                        self.assertEqual([button["type"] for button in buttons], ["danger", "default"])

    def test_running_controls_are_deferred_scoped_and_reject_forged_callbacks(self):
        self.enqueue(COMMAND_CHAT)
        self.deliver()
        self.enqueue(COMMAND_CHAT, ticket="b" * 48, mid="om_second")
        self.deliver(session="22222222-2222-4222-8222-222222222222")
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            with patch.object(bridge, "post_card", side_effect=[("om_card", None), ("om_other", None)]):
                live = {"plan": "先核对测试，再看部署"}
                bridge.automatic_first_cards(self.db, lambda _: live)
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:target' WHERE ticket=?", (TICKET,))
        queued = []
        wake = threading.Event()
        with (
            patch.object(bridge._callbacks, "submit", side_effect=lambda func: func()),
            patch.object(progress, "replace_card") as patch_card,
            patch.object(
                bridge.windows,
                "cli",
                return_value={
                    "dispatchId": "target",
                    "state": "stopped",
                    "processAction": "closed_agent_terminal",
                    "helpers": [],
                },
            ) as stop_worker,
            patch.object(bridge.windows, "send") as send,
            patch.object(bridge, "schedule_typing_cleanup"),
        ):
            before = self.db.total_changes
            for action in (*bridge._PROGRESS_ACTIONS, "nudge", "pause"):
                event = self.button_event(action, actor="ou_foreign")
                self.assertIsNone(
                    bridge.receive_card(self.db, event, 0, wake, native=True, after_response=queued.append)
                )
                self.assertFalse(bridge.handle_card(self.db, event, 0))
            self.assertEqual(self.db.total_changes, before)
            for event in (
                self.button_event("progress_stop", mid="om_other"),
                self.button_event("progress_stop", chat=bridge.OWNER_DM_CHAT),
                self.button_event("progress_retry"),
            ):
                self.assertIsNone(
                    bridge.receive_card(self.db, event, 0, wake, native=True, after_response=queued.append)
                )
            self.assertEqual(queued, [])
            patch_card.assert_not_called()
            stop_worker.assert_not_called()

            for action, toast in (("refresh", "正在刷新进度"), ("progress_stop", "正在停止本任务")):
                event = self.button_event(action)
                received = bridge.receive_card(self.db, event, 0, wake, native=True, after_response=queued.append)
                self.assertEqual(received["toast"]["content"], toast)
                stop_worker.assert_not_called()
                queued.pop()()
            self.assertEqual([call.args[0] for call in patch_card.call_args_list], ["om_card", "om_card"])
            self.assertIn("先核对测试，再看部署", patch_card.call_args_list[0].args[1])
            self.assertEqual(
                [btn["text"]["content"] for btn in self.buttons(json.loads(patch_card.call_args.args[1]))],
                ["换模型重试", "打开控制台"],
            )
            stop_worker.assert_called_once_with("orchestration", "worker-stop", "--dispatch", "target")
            self.assertIn(TICKET, send.call_args.args[1])
            self.assertEqual(
                self.db.execute("SELECT state FROM inbox ORDER BY rowid").fetchall(), [("done",), ("claimed",)]
            )
            self.assertIsNone(
                bridge.receive_card(
                    self.db, self.button_event("refresh"), 0, wake, native=True, after_response=queued.append
                )
            )

    def test_completed_group_controls_open_separate_picker_and_retry_original_with_selected_model(self):
        question = "核对演示模板的升级进度，确认手机版"
        self.enqueue(COMMAND_CHAT, content=question)
        self.deliver()
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            self.initial_card()
        completed = self.finish_card()
        self.assertEqual([btn["text"]["content"] for btn in self.buttons(completed)], ["换模型重试", "打开控制台"])
        wake = threading.Event()
        with (
            patch.object(bridge, "post_card", side_effect=[("om_panel", None), ("om_picker", None)]) as post,
            patch.object(progress, "replace_card") as replace,
        ):
            bridge.progress_callback(
                self.db, self.button_event("progress_panel"), {"action": "progress_panel", "ticket": TICKET}, wake
            )
            bridge.handle_card(self.db, self.button_event("progress_retry"), 0)
            self.assertEqual([call.args[0]["message_id"] for call in post.call_args_list], ["om_card", "om_card"])
            replace.assert_not_called()
            picker = post.call_args.args[1]
            picked = next(
                btn["behaviors"][0]["value"]
                for btn in self.buttons(picker)
                if btn["behaviors"][0]["value"]["argument"] == "sol medium"
            )
            wrong_card = dict(self.button_event("progress_retry_model"), action_value=picked)
            self.assertFalse(bridge.handle_card(self.db, wrong_card, 0))
            click = dict(wrong_card, message_id="om_picker")
            self.assertTrue(bridge.handle_card(self.db, click, 0))
            self.assertFalse(bridge.handle_card(self.db, click, 0))
            replace.assert_called_once()
            self.assertEqual(replace.call_args.args[0], "om_picker")
        with (
            patch.object(
                bridge.windows,
                "materialize",
                side_effect=lambda db, marker, **options: bridge.windows.bind_window(
                    db, marker, "22222222-2222-4222-8222-222222222222", None
                ),
            ) as launch,
            patch.object(bridge, "hand_to_chat") as send,
            patch.object(bridge, "apply_saved_preference") as preferences,
            patch.object(bridge, "resolve_work_packet", return_value=None),
        ):
            bridge.deliver(self.db, self.cfg)
        launch.assert_called_once()
        self.assertEqual(
            launch.call_args.kwargs, dict(agent="codex", model="group/6.2-sol-flash-fallback", effort="medium")
        )
        payload = json.loads(send.call_args.args[-1].splitlines()[-1])
        self.assertEqual(payload["content"], question)
        self.assertEqual(payload["model_preference"], launch.call_args.kwargs)
        preferences.assert_not_called()

    def test_completed_dm_can_open_new_topic_without_overwriting_card(self):
        self.enqueue(bridge.OWNER_DM_CHAT, chat_type="p2p")
        self.deliver()
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            self.initial_card()
        completed = self.finish_card()
        self.assertEqual([btn["text"]["content"] for btn in self.buttons(completed)], ["换模型重试", "开新话题"])
        with (
            patch.object(bridge.windows, "open_window_for_target") as open_window,
            patch.object(bridge, "notice") as notice,
            patch.object(progress, "replace_card") as replace,
        ):
            self.assertFalse(
                bridge.handle_card(self.db, self.button_event("progress_new", chat=bridge.OWNER_DM_CHAT), 0)
            )
        open_window.assert_called_once()
        self.assertEqual(open_window.call_args.kwargs["room"], "p2p/" + bridge.OWNER_DM_CHAT)
        self.assertEqual(notice.call_args.args[0]["message_id"], "om_card")
        replace.assert_not_called()

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_command_room_card_and_native_reaction_delivery(self):
        origin = self.enqueue(COMMAND_CHAT)
        tagged = self.deliver()
        marker = bridge.windows.ticket_marker(self.db, TICKET)
        store = TotemStore(self.private / "totems.sqlite")
        emoji = store.assign(marker)
        tagged.assert_called_once_with(bridge.react, origin["message_id"], emoji)
        with patch.object(task_goal, "ask_magpie", return_value=("模板升级", "核对演示模板的升级进度")):
            card = self.initial_card()
        self.assertEqual(card["header"]["title"]["content"], "任务进度 · 模板升级")
        goal, stage, panel, totem, detail, buttons = card["body"]["elements"]
        self.assertEqual(goal["content"], "**任务**：核对演示模板的升级进度")
        self.assertEqual(stage["content"], progress.FIRST_CARD_TEXT)
        self.assertEqual(panel["header"]["title"]["content"], "执行计划与过程")
        self.assertEqual(totem["text_size"], "notation")
        self.assertIn(f"素材图腾：{TOTEM_LABELS[emoji]}（跨群贴此表情收素材）", totem["content"])
        self.assertIn("Gemini 4 Hydrogen", detail["content"])
        self.assertEqual(buttons["flex_mode"], "bisect")

        self.cfg["owner_dm"] = False
        source = dict(message_id="om_source", chat_id="oc_other", chat_name="教学工作群", content="新版模板已合入")
        delivered = []
        runner = feishu_direct.NativeFeishuWSRunner(
            credentials=feishu_direct.BotCredentials("cli_test", "sec_test"),
            on_message=lambda _: None,
            on_reaction=lambda event: delivered.append(
                (event, bridge.process_auxiliary(feishu_direct.REACTION_EVENT, event))
            ),
        )
        envelope = {
            "schema": "2.0",
            "header": {"event_id": "native-reaction", "event_type": feishu_direct.REACTION_EVENT},
            "event": {
                "operator_type": "user",
                "user_id": {"open_id": bridge.OWNER},
                "message_id": source["message_id"],
                "reaction_type": {"emoji_type": emoji},
            },
        }
        with (
            patch.object(progress, "request", return_value={"messages": [source]}) as fetch,
            patch.object(bridge.windows, "send") as send,
            patch.object(bridge, "react") as confirm,
            patch.object(bridge, "withdraw_owner_reaction", return_value=True) as withdraw,
        ):
            runner.handler.do_without_validation(json.dumps(envelope).encode())
            runner.handler.do_without_validation(json.dumps(envelope).encode())
        self.assertEqual([outcome for _, outcome in delivered], [True, False])
        reaction = delivered[0][0]
        self.assertEqual(reaction["user_id"], bridge.OWNER)
        self.assertEqual(reaction["operator_id"], bridge.OWNER)
        self.assertEqual(reaction["operator_type"], "user")
        fetch.assert_called_once()
        self.assertIn("om_source", fetch.call_args.args[0])
        send.assert_called_once()
        self.assertEqual(send.call_args.args[0], SESSION)
        notice, _, payload = send.call_args.args[1].splitlines()
        self.assertEqual(notice, "已从「教学工作群」收入 1 条素材。")
        self.assertEqual(json.loads(payload)["content"], source["content"])
        confirm.assert_called_once_with("om_source", emoji)
        withdraw.assert_called_once_with("om_source", emoji)
        self.assertEqual(store.sources(marker)[0]["message_id"], "om_source")

    def test_dm_progress_shows_totem_only_after_cross_chat_collection(self):
        event = self.enqueue(bridge.OWNER_DM_CHAT, chat_type="p2p", mid="om_private")
        emoji = self.deliver().call_args.args[2]
        store = TotemStore(self.private / "totems.sqlite")
        key = store.topic_for_ticket(TICKET) or bridge.windows.ticket_marker(self.db, TICKET)
        self.assertEqual(store.resolve(emoji), key)
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            initial = self.initial_card()
            self.assertNotIn("素材图腾", json.dumps(initial, ensure_ascii=False))
            self.assertTrue(store.collect(key, bridge.OWNER_DM_CHAT, "om_samechat", "同一私聊"))
            self.assertIsNone(bridge.progress_context(self.db, TICKET, event)["totem_label"])
            self.assertTrue(store.collect(key, "oc_other", "om_crosschat", "跨群素材"))
            context = bridge.progress_context(self.db, TICKET, event)
            card = progress.card("正在处理", ticket=TICKET, **context)
        self.assertIn(f"素材图腾：{TOTEM_LABELS[emoji]}（跨群贴此表情收素材）", card)

    def test_owner_totem_for_private_message_external_group_and_inbox_takeover(self):
        self.enqueue(bridge.OWNER_DM_CHAT, chat_type="p2p", mid="om_private")
        private = self.deliver().call_args.args
        self.enqueue("oc_external", ticket="b" * 48, mid="om_external", mentions=[{"id": bridge.BOT}])
        external = self.deliver(session="22222222-2222-4222-8222-222222222222").call_args.args
        context = dict(
            message_id="om_inboxcard",
            trigger_comment="",
            title="确认模板",
            summary="核对默认模板",
            source_key="测试来源",
            events=[],
            latest_messages=[],
            comments=[],
        )
        with patch.object(bridge.inbox_cards, "finish_takeover"):
            self.assertTrue(bridge.queue_inbox_takeover(self.db, None, "test_takeover", context))
        takeover = self.deliver(session="33333333-3333-4333-8333-333333333333").call_args.args
        self.assertEqual(
            [call[1] for call in (private, external, takeover)], ["om_private", "om_external", "om_inboxcard"]
        )
        self.assertEqual(len({call[2] for call in (private, external, takeover)}), 3)
        self.enqueue("oc_external", ticket="c" * 48, mid="om_x", sender=bridge.DELEGATE, mentions=[{"id": bridge.BOT}])
        self.deliver(session="44444444-4444-4444-8444-444444444444").assert_not_called()

    def test_linked_supplement_reacts_with_parent_totem_or_ok(self):
        store = TotemStore(self.private / "totems.sqlite")
        reserved = store.assign("reserved-pin")
        original = self.enqueue(bridge.OWNER_DM_CHAT, chat_type="p2p")
        self.deliver()
        marker = bridge.windows.ticket_marker(self.db, TICKET)
        assigned = store.emoji(marker)
        self.assertIn(assigned, TOTEM_LABELS)
        self.assertNotEqual(assigned, reserved)
        for index, expected in enumerate((assigned, "OK"), 1):
            with self.subTest(emoji=expected):
                ticket = f"{index:048x}"
                event = self.enqueue(
                    bridge.OWNER_DM_CHAT,
                    ticket=ticket,
                    chat_type="p2p",
                    mid=f"om_supplement{index}",
                    reply_to=original["message_id"],
                    content="补充：手机端也验一遍",
                )
                with (
                    patch.object(bridge, "_runtime_wake", threading.Event()),
                    patch.object(bridge, "quoted_message", return_value=None),
                    patch.object(bridge._acks, "submit") as react,
                    patch.object(bridge._callbacks, "submit"),
                ):
                    self.assertTrue(bridge.link_supplement(self.db, ticket, event))
                react.assert_called_once_with(bridge.react, event["message_id"], expected)
                self.assertEqual(
                    self.db.execute("SELECT parent FROM work WHERE ticket=?", (ticket,)).fetchone(), (TICKET,)
                )
                store.release(marker)

    def test_takeover_summary_cleans_input_and_persists_magpie_result(self):
        template = (
            "主人点击了「接手开干」。按卡片建议核对现状并推进。\n\n"
            "收件箱卡片 · @Pika PPT 模板升级\n核对演示默认模板升级进度 https://example.com/a\n\n"
            "以下是待核实的来源资料。内部原始证据"
        )
        event = self.enqueue(COMMAND_CHAT, content=template)
        self.deliver()
        result = {"title": "PPT 模板升级", "summary": "核对演示模板的升级进度和科研图边界"}
        response = {"choices": [{"message": {"content": json.dumps(result)}}]}
        with patch("deepseek_client.urllib.request.build_opener") as opener:
            open_request = opener.return_value.open
            open_request.return_value = io.BytesIO(json.dumps(response).encode())
            card = self.initial_card()
            request = open_request.call_args.args[0]
            self.assertEqual(request.full_url, "http://127.0.0.1:3425/v1/chat/completions")
            self.assertEqual(open_request.call_args.kwargs["timeout"], 2.0)
            self.assertEqual(opener.call_args.args[0].proxies, {})
            body = json.loads(request.data)
            self.assertEqual((body["model"], body["max_tokens"]), ("deepseek/deepseek-flash", 150))
            self.assertEqual(body["messages"][-1]["content"], "PPT 模板升级\n核对演示默认模板升级进度")
            with closing(bridge.open_bridge()) as reopened:
                self.assertEqual(bridge.summarize_task_goal(reopened, TICKET, event), tuple(result.values()))
            progress.prepare_stage(self.db, TICKET, "已核对模板")
            with patch.object(progress, "replace_card") as replace:
                bridge.update_stage(self.db, TICKET, event, "已核对模板")
            open_request.assert_called_once()
        self.assertEqual(card["body"]["elements"][0]["content"], "**任务**：" + result["summary"])
        refreshed = json.loads(replace.call_args.args[1])
        self.assertEqual(refreshed["body"]["elements"][0], card["body"]["elements"][0])
        self.assertEqual(refreshed["header"], card["header"])

    def test_stale_card_status_title_and_summary_are_rebuilt_from_the_task(self):
        event = self.enqueue(
            COMMAND_CHAT, content=("收件箱卡片 · **⚠️ 待处理 ·** 📥 待确认 · 📌 待处理 · 修复 lark-brain docs 同步滞后")
        )
        self.deliver()
        with self.db:
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,task_title,task_summary)
                               VALUES (?,'new','⚠️ 待处理 ·','📥 待确认 ·')""",
                (TICKET,),
            )
        goal = "修复 lark-brain docs 同步滞后"
        expected = ("修复 lark", goal)
        with patch.object(task_goal, "ask_magpie", side_effect=lambda text, fallback: fallback) as ask:
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, event), expected)
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, event), expected)
        ask.assert_called_once_with(goal, expected)

    def test_legacy_inbox_colon_prefix_invalidates_cached_summary(self):
        goal = "修复飞书文档同步"
        event = self.enqueue(COMMAND_CHAT, content="收件箱卡片：" + goal)
        self.deliver()
        with self.db:
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,task_title,task_summary)
                               VALUES (?,'new',?,'收件箱卡片：旧摘要')""",
                (TICKET, goal),
            )
        expected = (goal, goal)
        with patch.object(task_goal, "ask_magpie", return_value=expected) as ask:
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, event), expected)
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, event), expected)
        ask.assert_called_once_with(goal, expected)

    def test_ordinary_pinned_project_title_keeps_its_subject(self):
        title = "📌 项目周报：周五提交"
        self.assertEqual(task_goal.clean("📌 待处理 · " + title), title)
        self.assertTrue(task_goal.has_valid_summary(title))

    def test_cached_terminal_icons_are_replaced_from_the_original_task(self):
        source = "\ue0b6\U000f0035  核对 GitHub\u200b"
        event = self.enqueue(COMMAND_CHAT, content=source)
        self.deliver()
        with self.db:
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,task_title,task_summary)
                               VALUES (?,'new',?,'核对 GitHub')""",
                (TICKET, source),
            )
        expected = ("核对 GitHub", "核对 GitHub")
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback) as ask:
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, event), expected)
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, event), expected)
        ask.assert_called_once_with("核对 GitHub", expected)
        self.assertEqual(self.db.execute("SELECT task_title,task_summary FROM progress_cards").fetchone(), expected)

    def test_magpie_labels_strip_all_private_use_ranges_and_invisible_controls(self):
        title = "\x1b[32m\ue000\uf8ff\U000f0000\U000ffffd\U00100000\U0010fffd核\u200b对\x00  \t配置\x1b[0m"
        summary = "核对\u2066  GitHub\ufeff  配置"
        receipt = {"choices": [{"message": {"content": json.dumps({"title": title, "summary": summary})}}]}
        with patch.object(task_goal.deepseek_client, "chat_completion", return_value=(receipt, None, None)):
            self.assertEqual(task_goal.ask_magpie("核对配置", ("", "")), ("核对 配置", "核对 GitHub 配置"))

    def test_fallback_keeps_complete_ascii_words_and_meaningful_prefixes(self):
        prefix = "我现在给你这个"
        request = prefix + " GitHub"
        self.assertEqual(task_goal.fallback(request), (prefix, request))
        for text, limit, expected in (
            ("修复 GitHub", 8, "修复"),
            ("核对 v12345", 6, "核对"),
            ("核对 GitHub 配置", 9, "核对 GitHub"),
            ("修复 lark-brain", 9, "修复 lark"),
            ("GitHub 配置", 4, "GitH"),
            ("核对飞书配置", 4, "核对飞书"),
        ):
            with self.subTest(text=text):
                self.assertEqual(task_goal._short_label(text, limit), expected)

    def test_linked_supplement_cannot_change_saved_task_summary(self):
        original = self.enqueue(bridge.OWNER_DM_CHAT, chat_type="p2p")
        self.deliver()
        summary = ("原始任务", "核查模板升级进度")
        with patch.object(task_goal, "ask_magpie", return_value=summary) as ask:
            self.initial_card()
            supplement = self.enqueue(
                bridge.OWNER_DM_CHAT,
                ticket="b" * 48,
                chat_type="p2p",
                mid="om_extra",
                reply_to=original["message_id"],
                content="补充：手机端也验一遍",
            )
            with (
                patch.object(bridge, "_runtime_wake", threading.Event()),
                patch.object(bridge, "quoted_message", return_value=None),
                patch.object(bridge._acks, "submit"),
                patch.object(bridge._callbacks, "submit"),
            ):
                self.assertTrue(bridge.link_supplement(self.db, "b" * 48, supplement))
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, supplement), summary)
            self.assertEqual(bridge.progress_context(self.db, TICKET, supplement)["task_summary"], summary[1])
            with (
                patch.object(progress, "replace_card") as replace,
                patch.object(bridge, "float_progress", return_value=False),
            ):
                bridge.update_stage(self.db, TICKET, supplement, "已核对")
                self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET,))
                bridge.quiet_updates(self.db)
                self.assertEqual(replace.call_count, 2)
                self.assertTrue(all(summary[1] in call.args[1] for call in replace.call_args_list))
            ask.assert_called_once()
        self.assertEqual(
            self.db.execute("SELECT task_title,task_summary FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
            summary,
        )

    def test_blank_summary_uses_original_message_and_compare_and_swap_preserves_other_writer(self):
        original = self.enqueue(COMMAND_CHAT)
        self.deliver()
        with self.db:
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,task_summary) VALUES (?,'new',?)", (TICKET, " \t\n ")
            )
        supplement = {**original, "message_id": "om_extra", "message_type": "post", "content": "补充消息"}
        winner = ("先提交的标题", "先提交的任务总结")

        def concurrent_result(text, fallback):
            self.assertEqual(text, original["content"])
            with closing(bridge.open_bridge()) as other, other:
                other.execute("UPDATE progress_cards SET task_title=?,task_summary=? WHERE ticket=?", (*winner, TICKET))
            return "后返回的标题", "后返回的任务总结"

        with patch.object(task_goal, "ask_magpie", side_effect=concurrent_result) as ask:
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, supplement), winner)
            self.assertEqual(bridge.summarize_task_goal(self.db, TICKET, supplement), winner)
            ask.assert_called_once()
        self.assertEqual(
            self.db.execute("SELECT task_title,task_summary FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
            winner,
        )

        def concurrent_title_only(text, fallback):
            with closing(bridge.open_bridge()) as other, other:
                other.execute("UPDATE progress_cards SET task_title=? WHERE ticket=?", ("并发先改标题", TICKET))
            return "晚到标题", "晚到总结"

        with self.db:
            self.db.execute("UPDATE progress_cards SET task_title=NULL,task_summary='' WHERE ticket=?", (TICKET,))
        with patch.object(task_goal, "ask_magpie", side_effect=concurrent_title_only):
            result = bridge.summarize_task_goal(self.db, TICKET, supplement)
        self.assertEqual(result[0], "并发先改标题")
        self.assertEqual(
            self.db.execute("SELECT task_title FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
            ("并发先改标题",),
        )

    def test_card_trims_oversized_task_summary_and_ignores_stale_model_translation(self):
        huge = progress.card("正在执行", ticket=TICKET, task_summary="很长的历史总结" * 5000)
        self.assertLessEqual(len(huge.encode("utf-8")), 28 * 1024)
        cache = progress_translation.TranslationCache(lambda: None)
        self.addCleanup(cache.executor.shutdown)
        old_saved = json.dumps(
            {
                "live_detail": "最近更新 19:00:00 · 执行模型：Orchestrator (Neon) · 正在核对",
                "plan_text": "**子任务进度**\n- 🔄 旧任务\n\n**当前计划**\n1. [ ] 核对",
                "milestone": None,
            },
            ensure_ascii=False,
        )
        new_detail = "最近更新 19:05:00 · 执行模型：Orchestrator (Neon) → Codex GPT-6.2 Sol (High) · ▶ 正在修改代码"
        with patch.object(bridge, "_progress_translations", cache):
            displayed = bridge.progress_live_display(new_detail, None, None, old_saved)
        self.assertEqual(displayed["live_detail"], new_detail)

        # save_progress_live stores source digests: unchanged source reuses translation, changed source discards stale one.
        with self.db:
            self.enqueue(COMMAND_CHAT, mid="om_trans_test")
            bridge.progress_columns(self.db)
            self.db.execute("INSERT INTO progress_cards(ticket,mode,card) VALUES (?,'card','om_trans')", (TICKET,))
            bridge.save_progress_live(
                self.db,
                TICKET,
                "最近更新 19:00:00 · 执行模型：Gemini 4 Hydrogen · Checking",
                "**当前计划**\n- 🔄 Verify build",
                "Verified step 1",
                dict(
                    live_detail="最近更新 19:00:00 · 执行模型：Gemini 4 Hydrogen · 正在检查",
                    plan_text="**当前计划**\n- 🔄 核对构建",
                    milestone="已核对第 1 步",
                ),
            )
        saved_json = self.db.execute(
            "SELECT live_translation FROM progress_cards WHERE ticket=?", (TICKET,)
        ).fetchone()[0]
        self.assertIn("_sources", json.loads(saved_json))
        with patch.object(bridge, "_progress_translations", cache):
            reused = bridge.progress_live_display(
                "最近更新 19:00:00 · 执行模型：Gemini 4 Hydrogen · Checking",
                "**当前计划**\n- 🔄 Verify build",
                "Verified step 1",
                saved_json,
            )
            discarded = bridge.progress_live_display(
                "最近更新 19:00:00 · 执行模型：Gemini 4 Hydrogen · Checking",
                "**当前计划**\n- 🔄 Verify new build",
                "Verified step 2",
                saved_json,
            )
        self.assertEqual(reused["plan_text"], "**当前计划**\n- 🔄 核对构建")
        self.assertEqual(reused["milestone"], "已核对第 1 步")
        self.assertEqual(discarded["plan_text"], "**当前计划**\n- 🔄 Verify new build")
        self.assertEqual(discarded["milestone"], "Verified step 2")
        with patch.object(bridge, "_progress_translations", cache), patch.object(progress, "replace_card") as rep:
            bridge.refresh_progress_translation(self.db, TICKET)
            rep.assert_not_called()

    def test_quiet_updates_keeps_delegated_child_running_and_model_names_intact(self):
        from test_telemetry_triage import history, options, spawn, tool

        self.enqueue(COMMAND_CHAT)
        self.deliver()
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            self.initial_card()

        waiting = history(
            spawn("ctx_coding", "Verify assumptions and implement checks"),
            working=False,
            turn={"completedAt": time.time() - 1200},
        )
        coding = history(tool("apply_patch", call_id="coding-action"))

        def activity(ticket):
            live = telemetry.inspect_live(SESSION, ticket, "dispatch:ctx_waiting")
            self.assertIsNone(live["session_idle_seconds"])
            return live

        def rpc(method, params, timeout):
            if params["sessionId"] == "waiting":
                return (
                    waiting
                    if method == "agentSession.history"
                    else options("gemini-pro-orchestrator-neon", effort="medium")
                )
            self.assertEqual(params["sessionId"], "coding")
            return coding if method == "agentSession.history" else options("gpt-6.2-sol", effort="high")

        activity.cache = {}
        cache = progress_translation.TranslationCache(lambda: None)
        self.addCleanup(cache.executor.shutdown)
        with (
            patch.object(
                telemetry,
                "_inspect_dispatch",
                side_effect=lambda dispatch, deadline: {
                    "dispatch_id": dispatch,
                    "session": dispatch.removeprefix("ctx_"),
                    "run_id": "run_example",
                    "task_id": dispatch.removeprefix("ctx_"),
                },
            ),
            patch.object(
                telemetry,
                "_cli",
                return_value={"tasks": [{"id": "coding", "dispatchId": "ctx_coding", "parentId": "waiting"}]},
            ),
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
            patch.object(bridge, "_progress_translations", cache),
            patch.object(cache, "display", wraps=cache.display) as display,
            patch.object(progress, "replace_card") as replace,
            patch.object(bridge, "float_progress", return_value=False),
            patch.object(bridge, "finish_progress") as finish,
            patch.object(task_goal, "ask_magpie") as ask,
        ):
            for _ in range(2):
                with self.db:
                    self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET,))
                bridge.quiet_updates(self.db, activity)
            finish.assert_not_called()
            ask.assert_not_called()
        payload = replace.call_args.args[1]
        self.assertIn("Orchestrator (Neon) → Codex GPT-6.2 Sol (High)", payload)
        self.assertIn("**子任务进度**", payload)
        self.assertIn("Verify assumptions and implement checks", payload)
        self.assertIn("正在修改代码", payload)
        self.assertNotEqual(json.loads(payload)["header"]["template"], "orange")
        self.assertLessEqual(len(payload.encode("utf-8")), 28 * 1024)
        self.assertTrue(all("Codex" not in (call.args[0] or "") for call in display.call_args_list))

    def test_timeout_fallback_migrates_existing_cards_and_is_cached(self):
        content = (
            "主人点击了「接手开干」。按卡片建议核对现状并推进。收件箱卡片 · PPT 模板升级\n核对演示默认模板升级进度"
        )
        event = self.enqueue(COMMAND_CHAT, content=content)
        with closing(sqlite3.connect(self.private / "bridge.sqlite")) as old, old:
            old.execute("ALTER TABLE progress_cards DROP COLUMN task_summary")
            old.execute("ALTER TABLE progress_cards DROP COLUMN task_title")
            old.execute("PRAGMA user_version=20261205")
            old.execute(
                """INSERT INTO progress_cards(ticket,mode,card,stage)
                VALUES (?,'card','om_existing','正在处理')""",
                (TICKET,),
            )
        with closing(bridge.open_bridge()) as migrated, patch("deepseek_client.urllib.request.build_opener") as opener:
            open_request = opener.return_value.open
            open_request.side_effect = TimeoutError
            expected = ("PPT 模板升级", "核对演示默认模板升级进度")
            self.assertEqual(bridge.summarize_task_goal(migrated, TICKET, event), expected)
            self.assertEqual(bridge.summarize_task_goal(migrated, TICKET, event), expected)
            open_request.assert_called_once()
            self.assertEqual(
                migrated.execute("SELECT card,task_title,task_summary FROM progress_cards").fetchone(),
                ("om_existing", *expected),
            )

    def test_same_window_followups_reuse_totem_and_reactivate_within_retention(self):
        t1, t2, t3, t_other = TICKET, "b" * 48, "c" * 48, "f" * 48
        ev1 = self.enqueue(COMMAND_CHAT, ticket=t1, mid="om_sub1", root_id="om_root1", content="第一项任务")
        react1 = self.deliver()
        ev2 = self.enqueue(COMMAND_CHAT, ticket=t2, mid="om_sub2", root_id="om_root1", content="同一窗口追问")
        react2 = self.deliver()
        store = TotemStore(self.private / "totems.sqlite")
        m1 = bridge.windows.ticket_marker(self.db, t1)
        m2 = bridge.windows.ticket_marker(self.db, t2)
        self.assertEqual(m1, m2)
        self.assertEqual(store.topic_for_ticket(t1), m1)
        self.assertEqual(store.topic_for_ticket(t2), m1)
        e1 = react1.call_args.args[2]
        self.assertIn(e1, PRIMARY_TOTEMS)
        react2.assert_not_called()
        self.assertEqual(store.emoji(m1), e1)
        self.assertEqual(bridge.progress_context(self.db, t1, ev1)["totem_label"], TOTEM_LABELS[e1])
        self.assertEqual(bridge.progress_context(self.db, t2, ev2)["totem_label"], TOTEM_LABELS[e1])

        # Cross-group collection via shared window totem keeps routes.marker intact.
        source_msg = dict(message_id="om_src2", chat_id="oc_other", chat_name="外部群", content="窗口素材")
        with (
            patch.object(bridge.progress, "request", return_value={"messages": [source_msg]}),
            patch.object(bridge.windows, "send"),
            patch.object(bridge, "react"),
            patch.object(bridge, "withdraw_owner_reaction", return_value=True) as withdraw,
        ):
            self.assertTrue(
                bridge.handle_totem(
                    self.db,
                    dict(user_id=bridge.OWNER, message_id="om_src2", reaction_type={"emoji_type": e1}),
                    self.cfg,
                )
            )
        withdraw.assert_called_once_with("om_src2", e1)
        self.assertEqual(self.db.execute("SELECT marker FROM routes WHERE ticket=?", (t2,)).fetchone()[0], m1)

        # Supplement on task 2 gets the same window totem.
        sup2 = self.enqueue(
            COMMAND_CHAT, ticket="d" * 48, mid="om_sup2", root_id="om_root1", reply_to="om_sub2", content="补充任务二"
        )
        with (
            patch.object(bridge, "_runtime_wake", threading.Event()),
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(bridge._acks, "submit") as sup_react,
            patch.object(bridge._callbacks, "submit"),
        ):
            self.assertTrue(bridge.link_supplement(self.db, "d" * 48, sup2))
        sup_react.assert_called_once_with(bridge.react, "om_sup2", e1)

        # Releasing t1 while t2 is still active keeps m1 active; releasing t2 enters 2h retention.
        # A follow-up t3 within 2h reactivates and reuses e1, while a new window gets a distinct primary totem.
        now = time.time()
        with patch("emoji_totems.time.time", side_effect=lambda: now):
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (t1,))
            bridge.release_task_totem(self.db, t1)
            self.assertEqual(store.emoji(m1), e1)
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (t2,))
            bridge.release_task_totem(self.db, t2)
            self.assertIsNone(store.emoji(m1))
            self.assertEqual(store.resolve(e1), m1)
            self.assertFalse(store.resolve_entry(e1)["active"])

            self.enqueue(COMMAND_CHAT, ticket=t3, mid="om_sub3", root_id="om_root1", content="两小时内续聊")
            e3 = self.deliver().call_args.args[2]
            self.assertEqual(e3, e1)
            self.assertTrue(store.resolve_entry(e1)["active"])

            self.enqueue(COMMAND_CHAT, ticket=t_other, mid="om_other", root_id="om_root2", content="全新独立窗口")
            e_other = self.deliver(session="22222222-2222-4222-8222-222222222222").call_args.args[2]
            self.assertIn(e_other, PRIMARY_TOTEMS)
            self.assertNotEqual(e_other, e1)

            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (t3,))
            bridge.release_task_totem(self.db, t3)
            now += RETENTION_SECONDS + 1
            self.assertIsNone(store.resolve(e1))

    def test_first_card_shows_totem_even_before_materialize_or_without_wake(self):
        # 1) During deliver(), totem is already assigned before windows.materialize() runs.
        self.enqueue(COMMAND_CHAT, mid="om_firstorder")
        seen_in_materialize = []

        def fake_materialize(db, marker):
            store = TotemStore(self.private / "totems.sqlite")
            seen_in_materialize.append(store.emoji(store.topic_for_ticket(TICKET) or marker))
            return bridge.windows.bind_window(db, marker, SESSION, None)

        with (
            patch.object(bridge, "acknowledge_queued"),
            patch.object(bridge, "hand_to_chat"),
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(bridge, "resolve_work_packet", return_value=None),
            patch.object(bridge, "apply_saved_preference"),
            patch.object(bridge.triage, "classify", return_value={"decision": "reply"}),
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize),
        ):
            bridge.deliver(self.db, self.cfg)
        self.assertEqual(len(seen_in_materialize), 1)
        self.assertIn(seen_in_materialize[0], PRIMARY_TOTEMS)
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            first_card = self.initial_card()
        self.assertIn(TOTEM_LABELS[seen_in_materialize[0]], json.dumps(first_card, ensure_ascii=False))

        # 2) Even if a claimed ticket reaches automatic_first_cards() directly without prior assign_totem,
        # progress_context(..., ensure=True) assigns and renders a totem on the very first card.
        t_direct = "e" * 48
        self.enqueue(COMMAND_CHAT, ticket=t_direct, mid="om_directcard")
        with self.db:
            self.db.execute("UPDATE inbox SET state='claimed' WHERE ticket=?", (t_direct,))
            bridge.windows.schema(self.db)
            self.db.execute(
                "INSERT INTO routes VALUES (?,?, 'first', ?, '核对')",
                (t_direct, "direct-marker", int(time.time() * 1000)),
            )
        with (
            patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
            patch.object(bridge, "post_card", return_value=("om_carddirect", None)) as post,
        ):
            bridge.automatic_first_cards(self.db, lambda _: {"model": "Gemini 4 Hydrogen", "action": "核对"})
        direct_card = json.loads(post.call_args.args[1])
        direct_emoji = TotemStore(self.private / "totems.sqlite").emoji("direct-marker")
        self.assertIn(direct_emoji, PRIMARY_TOTEMS)
        self.assertIn(TOTEM_LABELS[direct_emoji], json.dumps(direct_card, ensure_ascii=False))

    def test_completed_card_keeps_totem_until_next_task_gets_new_totem(self):
        # 1) Command room task keeps its totem on the green finished card.
        self.enqueue(COMMAND_CHAT, mid="om_keep1", root_id="om_rootkeep")
        e1 = self.deliver().call_args.args[2]
        with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
            first = self.initial_card()
            finished = self.finish_card()
        self.assertIn(f"素材图腾：{TOTEM_LABELS[e1]}（跨群贴此表情收素材）", json.dumps(first, ensure_ascii=False))
        finished_text = json.dumps(finished, ensure_ascii=False)
        self.assertEqual(finished["header"]["template"], "green")
        self.assertIn(f"素材图腾：{TOTEM_LABELS[e1]}（2小时内跨群贴此表情可收素材或续办）", finished_text)

        # 2) Next task in the same window reuses the same totem and reactivates it cleanly.
        t2 = "b" * 48
        self.enqueue(COMMAND_CHAT, ticket=t2, mid="om_keep2", root_id="om_rootkeep", content="同一窗口续办")
        e2 = self.deliver().call_args.args[2]
        self.assertEqual(e2, e1)
        with (
            patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
            patch.object(bridge, "post_card", return_value=("om_card2", None)) as post2,
        ):
            bridge.automatic_first_cards(self.db, lambda _: {"model": "Gemini 4 Hydrogen", "action": "核对"})
        second_text = post2.call_args.args[1]
        self.assertIn(TOTEM_LABELS[e1], second_text)

        # 3) External group owner task (task_origin is NULL, inbox.event cleared on reply) also retains totem.
        t_ext = "c" * 48
        self.enqueue("oc_external", ticket=t_ext, mid="om_ext1", mentions=[{"id": bridge.BOT}], content="外部群任务")
        e_ext = self.deliver(session="22222222-2222-4222-8222-222222222222").call_args.args[2]
        with (
            patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
            patch.object(bridge, "post_card", return_value=("om_cardext", None)),
        ):
            bridge.automatic_first_cards(self.db, lambda _: {"model": "Gemini 4 Hydrogen", "action": "核对"})
        with (
            patch.object(progress, "request", return_value={"message_id": "om_finalext"}),
            patch.object(progress, "replace_card") as patch_ext,
            patch("sys.stdin", io.StringIO("外部群已完成")),
        ):
            bridge.act(self.db, t_ext, True)
        ext_finished = patch_ext.call_args.args[1]
        self.assertIn(TOTEM_LABELS[e_ext], ext_finished)
        direct_finished = progress.card("已完成", finished=True, totem_label="☀️ 晴天")
        self.assertIn("素材图腾：☀️ 晴天（2小时内跨群贴此表情可收素材或续办）", direct_finished)

    def test_retention_retrigger_and_expiration_cutoff(self):
        now = time.time()
        with patch("emoji_totems.time.time", side_effect=lambda: now):
            self.enqueue(COMMAND_CHAT, mid="om_origmsg", root_id="om_rootrt", content="初始话题任务")
            emoji = self.deliver().call_args.args[2]
            with patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback):
                self.initial_card()
                self.finish_card()

            store = TotemStore(self.private / "totems.sqlite")
            self.assertFalse(store.resolve_entry(emoji)["active"])

            # Within 2 hours: owner clicks the totem on a message in another group -> collects + retriggers!
            src = dict(message_id="om_extsrc", chat_id="oc_other", chat_name="教研群", content="补充一条新数据")
            wake = threading.Event()
            with (
                patch.object(bridge, "_runtime_wake", wake),
                patch.object(bridge.progress, "request", return_value={"messages": [src]}),
                patch.object(bridge, "react") as confirm,
                patch.object(bridge._acks, "submit", side_effect=lambda fn, *a: fn(*a)),
                patch.object(bridge, "withdraw_owner_reaction", return_value=True) as withdraw,
            ):
                self.assertTrue(
                    bridge.handle_totem(
                        self.db,
                        dict(
                            event_id="evt_retrigger_1",
                            user_id=bridge.OWNER,
                            message_id="om_extsrc",
                            reaction_type={"emoji_type": emoji},
                        ),
                        self.cfg,
                    )
                )
            self.assertTrue(wake.is_set())
            confirm.assert_called_once_with("om_extsrc", emoji)
            withdraw.assert_called_once_with("om_extsrc", emoji)
            self.assertTrue(store.resolve_entry(emoji)["active"])

            retriggered = self.db.execute(
                "SELECT ticket, mid, state, event FROM inbox WHERE ticket!=? ORDER BY rowid DESC LIMIT 1",
                (TICKET,),
            ).fetchone()
            self.assertIsNotNone(retriggered)
            new_ticket, new_mid, new_state, raw_ev = retriggered
            self.assertEqual(new_state, "queued")
            ev_obj = json.loads(raw_ev)
            self.assertTrue(ev_obj["_totem_retrigger"])
            self.assertEqual(ev_obj["_progress_reply_to"], "om_rootrt")
            self.assertEqual(ev_obj["root_id"], "om_rootrt")
            self.assertIn("教研群", ev_obj["content"])
            self.assertIn("补充一条新数据", ev_obj["content"])
            self.assertEqual(
                bridge.windows.ticket_marker(self.db, new_ticket), bridge.windows.ticket_marker(self.db, TICKET)
            )

            # Deliver retriggered ticket -> wakes original SESSION, does not re-react synthetic mid, shows same totem on card.
            with (
                patch.object(bridge, "_runtime_wake", threading.Event()),
                patch.object(bridge, "acknowledge_queued"),
                patch.object(bridge, "hand_to_chat") as hand,
                patch.object(bridge, "quoted_message", return_value=None),
                patch.object(bridge, "resolve_work_packet", return_value=None),
                patch.object(bridge, "apply_saved_preference"),
                patch.object(bridge.triage, "classify", return_value={"decision": "reply"}),
                patch.object(bridge._acks, "submit") as deliver_react,
            ):
                bridge.deliver(self.db, self.cfg)
            hand.assert_called_once()
            self.assertEqual(hand.call_args.args[1:3], (new_ticket, SESSION))
            deliver_react.assert_not_called()

            now += progress.FIRST_CARD_SECONDS + 1
            with (
                patch.object(task_goal, "ask_magpie", side_effect=lambda _, fallback: fallback),
                patch.object(bridge, "post_card", return_value=("om_retriggeredcard", None)) as post_rt,
            ):
                bridge.automatic_first_cards(self.db, lambda _: {"model": "Gemini 4 Hydrogen", "action": "续办"})
            self.assertEqual(post_rt.call_args.args[0]["_progress_reply_to"], "om_rootrt")
            self.assertIn(TOTEM_LABELS[emoji], post_rt.call_args.args[1])

            # Finish retriggered ticket and click same message with same emoji a second time (new event_id): succeeds cleanly!
            with (
                patch.object(progress, "request", return_value={"message_id": "om_finalrt"}),
                patch.object(progress, "replace_card"),
                patch("sys.stdin", io.StringIO("续办完成")),
            ):
                bridge.act(self.db, new_ticket, True)
            with (
                patch.object(bridge.progress, "request", return_value={"messages": [src]}),
                patch.object(bridge, "react"),
                patch.object(bridge, "withdraw_owner_reaction", return_value=True),
            ):
                self.assertTrue(
                    bridge.handle_totem(
                        self.db,
                        dict(
                            event_id="evt_retrigger_2",
                            user_id=bridge.OWNER,
                            message_id="om_extsrc",
                            reaction_type={"emoji_type": emoji},
                        ),
                        self.cfg,
                    )
                )
            self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone()[0], 3)

            # Finish again and advance past 2 hours -> clicking totem returns False and does not trigger.
            latest_ticket = self.db.execute("SELECT ticket FROM inbox ORDER BY rowid DESC LIMIT 1").fetchone()[0]
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (latest_ticket,))
            bridge.release_task_totem(self.db, latest_ticket)
            now += RETENTION_SECONDS + 1
            with patch.object(bridge.progress, "request") as fetch:
                self.assertFalse(
                    bridge.handle_totem(
                        self.db,
                        dict(
                            event_id="evt_expired",
                            user_id=bridge.OWNER,
                            message_id="om_extsrc",
                            reaction_type={"emoji_type": emoji},
                        ),
                        self.cfg,
                    )
                )
                fetch.assert_not_called()

    def test_withdraw_owner_reaction_uses_user_scope_and_degrades_silently(self):
        user_open_id = "ou_test_user"
        calls = []

        def fake_check_output(argv, **kwargs):
            calls.append((argv, kwargs.get("env", {})))
            if "whoami" in argv:
                return json.dumps(
                    {
                        "identity": "user",
                        "available": True,
                        "onBehalfOf": {"openId": user_open_id},
                    }
                ).encode()
            if "list" in argv:
                if "--page-token" not in argv:
                    return json.dumps(
                        {
                            "ok": True,
                            "data": {
                                "has_more": True,
                                "page_token": "p2",
                                "items": [
                                    {
                                        "reaction_id": "rx_app",
                                        "operator": {"operator_type": "app", "operator_id": bridge.APP},
                                        "reaction_type": {"emoji_type": "GeneralSun"},
                                    },
                                    {
                                        "reaction_id": "rx_other",
                                        "operator": {"operator_type": "user", "operator_id": bridge.DELEGATE},
                                        "reaction_type": {"emoji_type": "GeneralSun"},
                                    },
                                ],
                            },
                        }
                    ).encode()
                return json.dumps(
                    {
                        "ok": True,
                        "data": {
                            "has_more": False,
                            "items": [
                                {
                                    "reaction_id": "rx_owner_1",
                                    "operator": {"operator_type": "user", "operator_id": user_open_id},
                                    "reaction_type": {"emoji_type": "GeneralSun"},
                                },
                            ],
                        },
                    }
                ).encode()
            if "delete" in argv:
                return json.dumps({"ok": True}).encode()
            raise AssertionError(argv)

        with (
            patch.dict("os.environ", {"LARKSUITE_CLI_CONFIG_DIR": "/tmp/bot-override"}),
            patch.object(bridge.subprocess, "check_output", side_effect=fake_check_output),
        ):
            self.assertTrue(bridge.withdraw_owner_reaction("om_target123", "GeneralSun"))

        self.assertEqual(len(calls), 4)
        for argv, env in calls:
            self.assertIn("--as", argv)
            self.assertIn("user", argv)
            self.assertNotIn("--profile", argv)
            self.assertNotIn("LARKSUITE_CLI_CONFIG_DIR", env)
        self.assertIn("rx_owner_1", calls[-1][0])

        # Unauthorized UserScope degrades silently to False.
        bridge.clear_identity_cache()
        with patch.object(bridge.subprocess, "check_output", side_effect=subprocess.TimeoutExpired(["lark-cli"], 4)):
            self.assertFalse(bridge.withdraw_owner_reaction("om_target123", "GeneralSun"))

        # Reaction list/delete error does not block handle_totem.
        bridge.clear_identity_cache()
        store = TotemStore(self.private / "totems.sqlite")
        emoji = store.assign("room_fallback")
        bridge.windows.schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,?,?)",
                ("room_fallback", "p2p/" + bridge.OWNER_DM_CHAT, 0, SESSION, "话题"),
            )
        src = dict(message_id="om_srcfb", chat_id="oc_other", chat_name="外部群", content="消息")

        def fail_delete(argv, **kwargs):
            if "whoami" in argv:
                return json.dumps(
                    {"identity": "user", "available": True, "onBehalfOf": {"openId": user_open_id}}
                ).encode()
            raise subprocess.CalledProcessError(1, argv)

        with (
            patch.object(bridge.progress, "request", return_value={"messages": [src]}),
            patch.object(bridge.windows, "send"),
            patch.object(bridge, "react"),
            patch.object(bridge.subprocess, "check_output", side_effect=fail_delete),
        ):
            self.assertTrue(
                bridge.handle_totem(
                    self.db,
                    dict(user_id=bridge.OWNER, message_id="om_srcfb", reaction_type={"emoji_type": emoji}),
                    self.cfg,
                )
            )
