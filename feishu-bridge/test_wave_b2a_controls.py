import contextlib
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import bridge
from bridge import DELEGATE
from test_slash_router import tagged
from tools import open_loops, workspace_atlas


class OwnerControlTest(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.private = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.callback(bridge.card_callbacks.flush_ack_logs)
        stack.enter_context(patch.object(bridge, "PRIVATE", self.private))
        stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.cfg = dict(group=bridge.JOINED, owner_dm=True)
        stack.enter_context(patch.object(bridge, "config", return_value=self.cfg))
        self.db = stack.enter_context(contextlib.closing(bridge.open_bridge()))
        self.ticket = "a" * 48
        self.event = dict(
            type=bridge.EVENT,
            chat_id=bridge.OWNER_DM_CHAT,
            chat_type="p2p",
            sender_type="user",
            sender_id=bridge.OWNER,
            message_type="text",
            message_id="om_original",
            content="请核对",
            create_time=str(int(time.time() * 1000)),
        )
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,state,event) VALUES (?,?,'queued',?)",
                (self.ticket, self.event["message_id"], json.dumps(self.event)),
            )
            bridge.conversation.register(self.db, self.ticket, self.event, bridge.OWNER_SCOPE)

    def test_inline_alias_resolves_without_classifier_and_is_task_scoped(self):
        event = dict(self.event, content="/neon /high 核对材料")
        with patch.object(bridge.model_switch, "_INTENT_SLOTS", None):
            self.assertFalse(bridge.serve_shortcut(self.db, self.ticket, event))
        self.assertEqual(event["content"], "核对材料")
        target = event["_inline_switch"]
        self.assertEqual((target["model"], target["effort"], target["scope"]), ("gemini-4-neon", "high", "task"))

    def test_cross_group_collection_only_after_owner_reaction(self):
        bridge.windows.schema(self.db)
        store = bridge.emoji_totems.TotemStore(self.private / "totems.sqlite")
        emoji = store.assign("topic")
        self.db.execute(
            "INSERT INTO rooms VALUES (?,?,?,?,?)",
            ("topic", "p2p/" + bridge.OWNER_DM_CHAT, 0, "private-window", "话题"),
        )
        self.db.commit()
        reaction = dict(user_id={"open_id": bridge.OWNER}, message_id="om_group", reaction_type=dict(emoji_type=emoji))
        message = dict(message_id="om_group", chat_id="oc_public", content="素材")
        with (
            patch.object(bridge.progress, "request", return_value={"messages": [message]}) as fetch,
            patch.object(bridge.windows, "send") as send,
            patch.object(bridge, "react") as confirm,
            patch.object(bridge, "withdraw_owner_reaction", return_value=True) as withdraw,
        ):
            self.assertFalse(bridge.handle_totem(self.db, dict(reaction, user_id=DELEGATE), self.cfg))
            fetch.assert_not_called()
            self.assertTrue(bridge.handle_totem(self.db, reaction, self.cfg))
            self.assertEqual(send.call_args.args[0], "private-window")
            confirm.assert_called_once_with("om_group", emoji)
            withdraw.assert_called_once_with("om_group", emoji)
        self.assertEqual(store.sources("topic")[0]["content"], "素材")

    def test_replied_loop_prevents_draft_delivery(self):
        path = self.private / "open_loops.sqlite"
        loop = open_loops.add_loop(
            path,
            kind="waiting_reply",
            chat_id="oc_group",
            source_message_id="om_group",
            topic_summary="等反馈",
            remind_at=time.time() - 1,
        )
        open_loops.evaluate_loops(path, brain_query_fn=lambda row: dict(replied=True))
        card = dict(
            card_id="c",
            nonce="n",
            events_json=json.dumps(
                [
                    dict(
                        loop_id=loop,
                        card_kind="send_draft",
                        target_kind="feishu_dm",
                        target_id="ou_contact",
                        draft_text="请反馈。",
                    )
                ]
            ),
        )
        with (
            patch.object(bridge.inbox_cards, "LOOPS_DB", path),
            patch.object(bridge.inbox_cards, "mark_card_status") as mark,
            patch.object(bridge.approval_cards, "_execute") as execute,
        ):
            self.assertTrue(bridge.send_inbox_draft(self.db, card, reserved=dict(nonce="next")))
            execute.assert_not_called()
            self.assertEqual(mark.call_args.args[2], "self_resolved")

    def test_claimed_private_topic_moves_to_a_durable_synthetic_ticket(self):
        store = bridge.emoji_totems.TotemStore(self.private / "totems.sqlite")
        store.assign("first")
        second = store.assign("second")
        bridge.windows.schema(self.db)
        self.db.execute(
            "INSERT INTO rooms VALUES (?,?,?,?,?)", ("first", "p2p/" + bridge.OWNER_DM_CHAT, 0, "first-window", "一")
        )
        self.db.execute(
            "INSERT INTO rooms VALUES (?,?,?,?,?)", ("second", "p2p/" + bridge.OWNER_DM_CHAT, 0, "second-window", "二")
        )
        self.db.execute(
            "INSERT INTO routes VALUES (?,?,?,?,?)", (self.ticket, "first", "direct", int(time.time() * 1000), "初始")
        )
        self.db.execute("UPDATE inbox SET state='claimed'")
        self.db.commit()
        with (
            patch.object(bridge, "interrupt_ticket", return_value=True) as stop,
            patch.object(
                bridge.progress,
                "request",
                return_value={
                    "messages": [dict(message_id="om_original", chat_id=bridge.OWNER_DM_CHAT, content="请核对")]
                },
            ),
            patch.object(bridge, "react"),
            patch.object(bridge, "_acks") as acks,
            patch.object(bridge, "withdraw_owner_reaction", return_value=True),
            patch.object(bridge, "_runtime_wake", threading.Event()) as wake,
        ):
            acks.submit.side_effect = lambda fn, *a: fn(*a)
            self.assertTrue(
                bridge.handle_totem(
                    self.db,
                    dict(
                        user_id={"open_id": bridge.OWNER},
                        message_id="om_original",
                        reaction_type={"emoji_type": second},
                    ),
                    self.cfg,
                )
            )
        stop.assert_called_once()
        moved = self.db.execute(
            """SELECT i.state,r.marker,json_extract(i.event,'$.content')
            FROM inbox i JOIN routes r USING(ticket) WHERE i.ticket!=?""",
            (self.ticket,),
        ).fetchone()
        self.assertEqual(moved, ("queued", "second", "请核对"))
        self.assertTrue(wake.is_set())

    def test_stale_or_non_owner_draft_form_cannot_send(self):
        row = dict(
            card_id="draft", message_id="om_draft", nonce="n", revision=3, status="active", card_kind="send_draft"
        )
        rendered = bridge.control_cards.build_editable_draft_card(
            row["card_id"], "老师", "", "原稿", nonce=row["nonce"], revision=row["revision"], editing=True
        )
        form, _, _ = rendered["body"]["elements"]
        submit_button = form["elements"][-1]
        self.assertEqual((submit_button["text"]["content"], submit_button["width"]), ("发出修改版", "fill"))
        event = dict(
            type="card.action.trigger",
            host="im_message",
            action_tag="button",
            message_id="om_draft",
            chat_id=bridge.inbox_cards.INBOX_CHAT_ID,
            timestamp=self.event["create_time"],
            operator_id=bridge.OWNER,
            form_value={"draft_text": "改后的正文"},
            action_name=bridge.control_cards.draft_submit_name("draft", "n", 2),
        )
        with (
            patch.object(bridge.inbox_cards, "open_db", side_effect=lambda: sqlite3.connect(":memory:")),
            patch.object(bridge.inbox_cards, "get_card_by_message", return_value=row),
            patch.object(bridge._callbacks, "submit") as submit,
        ):
            self.assertIsNone(bridge.receive_card(self.db, event, 0, threading.Event()))
            fresh = dict(event, action_name=submit_button["name"])
            self.assertIsNone(bridge.receive_card(self.db, dict(fresh, operator_id=DELEGATE), 0, threading.Event()))
            submit.assert_not_called()

    def test_inbox_cli_clicks_from_card_payload_apply_feedback_before_side_effects(self):
        cards = bridge.inbox_cards
        open_inbox = cards.open_db
        ndb_path = self.private / "nerve.sqlite"
        observed = []

        def install(key, kind):
            draft = [{"card_kind": kind, "target_kind": "feishu_dm", "target_id": "ou_contact", "draft_text": "草稿👋"}]
            with contextlib.closing(open_inbox(ndb_path)) as ndb, ndb:
                ndb.execute(
                    """INSERT INTO inbox_cards
                    (card_id,source_key,kind,card_kind,status,nonce,title,summary,events_json,
                    first_seen_at,due_at,updated_at,message_id,revision)
                    VALUES (?,?, 'health_failure', ?, 'active','nonce','任务','', ?, 1,1,1, ?,1)""",
                    (key, key, kind, json.dumps(draft), "om_" + key),
                )
                return cards.build_card(cards.get_card_by_message(ndb, key))

        def click(key, payload, action, **changes):
            values = [button["behaviors"][0]["value"] for button in tagged(payload, "button")]
            value = next(value for value in values if value.get("action") == action)
            now = time.time_ns() // 1_000_000
            event = dict(
                type=bridge.CARD_EVENT,
                host="im_message",
                action_tag="button",
                timestamp=str(now * 1000 + 627),
                action_value=json.dumps(value),
                operator_id=bridge.OWNER,
                chat_id=cards.INBOX_CHAT_ID,
                message_id="om_" + key,
                event_id="click-" + key,
            )
            event.update(changes)
            return bridge.receive_card(self.db, event, now, threading.Event())

        def patch_card(mid, content, *_):
            observed.append(("card", mid, json.loads(content)["header"]["title"]["content"]))

        def submit(func, *args):
            return func(*args)

        # This test checks card state and replay behavior under the callback deadline.
        clock = SimpleNamespace(monotonic=lambda: 10.0, time=time.time, time_ns=time.time_ns)
        with (
            patch.object(bridge.card_callbacks, "time", clock),
            patch.object(cards, "open_db", side_effect=lambda: open_inbox(ndb_path)),
            patch.object(bridge._callbacks, "submit", side_effect=submit),
            patch.object(bridge.progress, "replace_card", side_effect=patch_card),
            patch.object(bridge, "inbox_lark", return_value={"ok": True}),
            patch.object(cards, "_refresh_latest_messages", return_value=([], None)),
            patch.object(
                bridge.approval_cards, "_execute", side_effect=lambda *_args, **_kwargs: observed.append(("send",))
            ),
            patch.object(bridge, "notice", side_effect=lambda *args: observed.append(("copy", args[1]))),
        ):
            actions = (
                ("takeover", "takeover", "正在交给 Orca", "handed_off"),
                ("snooze", "takeover", "已暂缓 2 小时", "snoozed"),
                ("dismiss", "takeover", "已忽略", "dismissed"),
                ("send_draft", "send_draft", "正在发送", "sent"),
                ("draft_copy", "send_draft", "待发草稿", "active"),
                ("draft_edit", "send_draft", "修改草稿", "active"),
                ("draft_rewrite", "send_draft", "正在交给 Orca", "handed_off"),
            )
            for index, (action, kind, header, status) in enumerate(actions):
                with self.subTest(action=action):
                    key = f"card{index}"
                    payload = install(key, kind)
                    self.assertIn("暂无摘要", str(payload))
                    self.assertIsNone(click(key, payload, action, operator_id=DELEGATE))
                    self.assertIsNone(click(key, payload, action, timestamp="1796411640"))
                    self.assertIsNone(
                        click(key, payload, action, timestamp=str((time.time_ns() // 1_000_000 - 301000) * 1000))
                    )
                    observed.clear()
                    answer = click(key, payload, action)
                    self.assertEqual(answer["card"]["data"]["schema"], "2.0")
                    self.assertEqual(observed[0], ("card", "om_" + key, header))
                    if action in ("draft_copy", "send_draft"):
                        self.assertEqual(observed[1], ("copy", "草稿👋") if action == "draft_copy" else ("send",))
                    with contextlib.closing(open_inbox(ndb_path)) as ndb:
                        self.assertEqual(cards.get_card_by_message(ndb, key)["status"], status)
                    if status != "active":
                        self.assertIsNone(click(key, payload, action))

            self.assertIsNone(click("card5", install("newdraft", "send_draft"), "draft_edit"))

    def test_missing_and_empty_status_databases_are_closed_empty(self):
        for initial_file_exists in (False, True):
            path = self.private / ("blank.sqlite" if initial_file_exists else "absent.sqlite")
            if initial_file_exists:
                path.touch()
            self.assertEqual(bridge.control_status._loops(path), {"summaries": []})
            self.assertEqual(bridge.control_status._focus(path), 0)
            self.assertEqual(bridge.control_status._inbox(path), {"count": 0, "titles": []})
            self.assertEqual(path.exists(), initial_file_exists)

    def test_first_totem_collection_handles_missing_rooms(self):
        store = bridge.emoji_totems.TotemStore(self.private / "totems.sqlite")
        emoji = store.assign("missing_room")
        event = dict(user_id=bridge.OWNER, message_id="om_original", reaction_type={"emoji_type": emoji})
        with patch.object(bridge.progress, "request") as fetch:
            self.assertFalse(bridge.handle_totem(self.db, event, self.cfg))
            self.assertFalse(bridge.handle_totem(self.db, dict(event, reaction_type="malformed"), self.cfg))
            fetch.assert_not_called()

    def test_dead_letter_cleans_typing_at_terminal_transition(self):
        self.db.execute("UPDATE inbox SET attempts=8 WHERE ticket=?", (self.ticket,))
        self.db.commit()
        with patch.object(bridge._acks, "submit"), patch.object(bridge, "schedule_typing_cleanup") as cleanup:
            bridge.record_failure(self.db, self.ticket, RuntimeError())
            cleanup.assert_called_once_with(self.db, self.ticket)
        self.assertEqual(
            self.db.execute("SELECT state FROM inbox WHERE ticket=?", (self.ticket,)).fetchone(), ("dead_letter",)
        )

    def test_pure_natural_model_switch_does_not_show_typing(self):
        for text, expected in (("切换到 Neon", True), ("切换到 Neon，然后核对材料", False)):
            self.assertEqual(bridge.quiet_owner_shortcut(dict(self.event, content=text)), expected)

    def test_activated_group_still_rejects_other_users_slash_and_inline_controls(self):
        source = dict(self.event, chat_type="group", chat_id="oc_public", message_id="om_topic")
        bridge.conversation.activate(self.db, source)
        stamp = int(source["create_time"])
        for sender in (DELEGATE, "ou_group_member"):
            for command in ("/help", "/neon /high 核对材料"):
                self.assertFalse(
                    bridge.record_live(
                        self.db,
                        dict(source, sender_id=sender, root_id="om_topic", message_id="om_command", content=command),
                        bridge.JOINED,
                        stamp,
                    )
                )
        question = dict(source, sender_id=DELEGATE, root_id="om_topic", message_id="om_question", content="请核对材料")
        self.assertTrue(bridge.record_live(self.db, question, bridge.JOINED, stamp))

    def test_native_handoff_releases_only_pika_cli_bus_without_force(self):
        env = {"PATH": "/usr/bin"}
        with patch.object(
            bridge.subprocess,
            "run",
            side_effect=[
                SimpleNamespace(stdout=json.dumps({"apps": [{"app_id": "cli_other", "running": True}]})),
                SimpleNamespace(stdout=json.dumps({"apps": [{"app_id": bridge.APP, "running": True}]})),
                SimpleNamespace(stdout="{}"),
            ],
        ) as run:
            bridge.release_cli_bus(env)
            self.assertEqual(run.call_count, 1)
            bridge.release_cli_bus(env)
        stop = run.call_args.args[0]
        self.assertEqual(stop[1:5], ["event", "stop", "--app-id", bridge.APP])
        self.assertNotIn("--force", stop)

    def test_native_listener_reports_six_ready_keys_without_a_cli_consumer(self):
        credentials = bridge.feishu_direct.BotCredentials(bridge.APP, "test")
        registered = {}
        snapshots = []

        class Runner:
            def __init__(self, creds, **handlers):
                self.creds = creds
                registered.update(handlers)

            def start(self):
                for state in ("connected", "reconnecting", "connected"):
                    stamp = time.time()
                    fields = {"ws_connected_at": stamp, "ws_heartbeat_ts": stamp} if state == "connected" else {}
                    registered["on_connection"](state, **fields)
                    snapshots.append(json.loads((self.private / "bridge_health.json").read_text()))

            def stop(self):
                pass

        Runner.private = self.private
        with (
            patch.object(bridge.feishu_direct, "NativeFeishuWSRunner", Runner),
            patch.object(bridge, "release_cli_bus") as release,
            patch.object(bridge, "launch_auxiliary") as launch,
        ):
            bridge.listen_native(credentials, 0, threading.Event(), {})
        release.assert_called_once_with({})
        launch.assert_not_called()
        self.assertEqual(
            set(registered),
            {
                "on_message",
                "on_card_action",
                "on_recalled",
                "on_reaction",
                "on_menu",
                "on_doc_comment",
                "on_connection",
            },
        )
        for snapshot in (snapshots[0], snapshots[2]):
            self.assertEqual(snapshot["event_transport"], "native")
            self.assertCountEqual(snapshot["ready_keys"], bridge.NATIVE_EVENTS)
            self.assertEqual(snapshot["warnings"], [])
            self.assertGreater(snapshot["ws_heartbeat_ts"], 0)
        self.assertEqual(snapshots[1]["ready_keys"], [])
        self.assertCountEqual(snapshots[1]["warnings"], bridge.NATIVE_EVENTS)
        state = json.loads((self.private / "bridge_health.json").read_text())
        self.assertEqual((state["ws_state"], state["ready_keys"]), ("reconnecting", []))

    def test_owner_only_doc_comment_never_hydrates_foreign_author(self):
        notice = {
            "header": {"event_type": bridge.feishu_direct.DOC_COMMENT_EVENT},
            "event": {
                "notice_meta": {
                    "file_type": "docx",
                    "file_token": "file",
                    "notice_type": "add_comment",
                    "from_user_id": {"open_id": "ou_stranger"},
                },
                "comment_id": "c1",
                "reply_id": "r1",
                "is_mentioned": True,
            },
        }
        with patch.object(bridge.progress, "request") as request:
            self.assertIsNone(bridge.handle_doc_comment(notice, self.fail))
            request.assert_not_called()

    def menu_event(self, key, actor=bridge.OWNER):
        return {
            "header": {"event_id": key},
            "event": {"event_key": key, "operator": {"operator_id": {"open_id": actor}}},
        }

    def send_menu(self, key, mid="om_menu123"):
        with self.db:
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (self.ticket,))
        with patch.object(bridge.progress, "request", return_value={"message_id": mid}) as request:
            self.assertTrue(bridge.handle_bot_menu(self.db, self.menu_event(key), self.cfg))
            self.assertFalse(bridge.handle_bot_menu(self.db, self.menu_event(key), self.cfg))
        request.assert_called_once()
        args = request.call_args.args[0]
        self.assertIn("+messages-send", args)
        return json.loads(args[args.index("--content") + 1])

    def click(self, mid, click_id, value=None, **fields):
        callback = dict(
            type="card.action.trigger",
            host="im_message",
            action_tag="button",
            timestamp=str(int(time.time() * 1000)),
            event_id=click_id,
            operator_id=bridge.OWNER,
            chat_id=bridge.OWNER_DM_CHAT,
            message_id=mid,
            action_value=value,
        )
        callback.update(fields)
        with patch.object(bridge._callbacks, "submit", side_effect=lambda function: function()):
            return bridge.receive_card(self.db, callback, 0, threading.Event(), native=True)

    def button_value(self, card, label):
        (button,) = [button for button in tagged(card, "button") if button["text"]["content"] == label]
        return button["behaviors"][0]["value"]

    def test_each_bot_menu_uses_the_real_owner_dm_card_id(self):
        with patch.object(bridge.progress, "request") as request, patch.object(bridge, "collect_live_status") as status:
            self.assertFalse(bridge.handle_bot_menu(self.db, self.menu_event("pika_status", DELEGATE), self.cfg))
            self.assertFalse(bridge.handle_bot_menu(self.db, self.menu_event("pika_status"), {"owner_dm": False}))
            request.assert_not_called()
            status.assert_not_called()
        for index, (key, title) in enumerate(
            (("pika_panel", "Pika 控制台"), ("pika_status", "状态与盯单"), ("pika_memory", "记忆与技能"))
        ):
            mid = "om_real" + str(index)
            with (
                patch.object(bridge, "collect_live_status", return_value={"running": 2}),
                patch.object(bridge, "recent_control_memories", return_value=["精简记忆"]),
            ):
                card = self.send_menu(key, mid)
            (raw,) = self.db.execute("SELECT event FROM control_origins WHERE mid=?", (mid,)).fetchone()
            self.assertEqual(json.loads(raw)["message_id"], mid)
            self.assertEqual(card["header"]["title"]["content"], title)

    def test_panel_picker_return_status_and_refresh_replace_one_card(self):
        mid = "om_panel123"
        panel = self.send_menu("pika_panel", mid)
        value = self.button_value(panel, "模型与档位")
        with (
            patch.object(bridge.progress, "replace_card") as replace,
            patch.object(bridge, "collect_live_status", side_effect=[{"running": 1}, {"running": 2}]) as status,
            patch.object(bridge, "post_card") as post,
            patch.object(bridge, "notice") as notice,
        ):
            self.assertIsNone(self.click(mid, "foreign", value, operator_id=DELEGATE))
            self.click(mid, "wrong-chat", value, chat_id="oc_wrong")
            bridge.deliver(self.db, self.cfg)
            replace.assert_not_called()
            self.click(mid, "models", value)
            self.click(mid, "models", value)
            bridge.deliver(self.db, self.cfg)
            replace.assert_called_once()
            picker = json.loads(replace.call_args.args[1])
            self.assertEqual(picker["header"]["title"]["content"], "模型与档位")
            self.click(mid, "back", self.button_value(picker, "返回控制台"))
            bridge.deliver(self.db, self.cfg)
            self.assertEqual(json.loads(replace.call_args.args[1])["header"]["title"]["content"], "Pika 控制台")
            self.click(mid, "status", self.button_value(panel, "状态与盯单"))
            bridge.deliver(self.db, self.cfg)
            status_card = json.loads(replace.call_args.args[1])
            self.assertIn("Orca 运行中 1 项", str(status_card))
            self.click(mid, "refresh", self.button_value(status_card, "刷新状态"))
            bridge.deliver(self.db, self.cfg)
            self.assertIn("Orca 运行中 2 项", replace.call_args.args[1])
            self.click(mid, "open", self.button_value(status_card, "打开控制台"))
            bridge.deliver(self.db, self.cfg)
            self.assertEqual(json.loads(replace.call_args.args[1])["header"]["title"]["content"], "Pika 控制台")
            self.click(mid, "panel-refresh", self.button_value(panel, "刷新面板"))
            bridge.deliver(self.db, self.cfg)
            self.assertIn("当前无运行中任务", replace.call_args.args[1])
            self.assertEqual(status.call_count, 2)
            self.assertEqual([call.args[0] for call in replace.call_args_list], [mid] * 6)
            post.assert_not_called()
            notice.assert_not_called()

    def test_control_commands_execute_and_report_on_the_original_card(self):
        mid = "om_actions123"
        panel = self.send_menu("pika_panel", mid)
        loops = self.private / "open_loops.sqlite"
        with (
            patch.object(bridge.progress, "replace_card") as replace,
            patch.object(bridge.inbox_cards, "LOOPS_DB", loops),
            patch.object(bridge.windows, "open_window_for_target", return_value={"session": "new-topic"}) as new,
            patch.object(bridge, "notice") as notice,
        ):
            for index, label in enumerate(("专注 2h", "底栏开关", "开新话题")):
                value = self.button_value(panel, label)
                self.click(mid, "command" + str(index), value)
                bridge.deliver(self.db, self.cfg)
                result = json.loads(replace.call_args.args[1])
                self.assertEqual(result["header"]["template"], "green")
                self.assertEqual(self.button_value(result, "返回控制台")["command"], "panel")
        self.assertTrue(open_loops.is_focus_active(loops))
        self.assertFalse(
            bridge.slash_router.FooterPreferences(self.private / "footer.sqlite").enabled(
                "chat:" + bridge.OWNER_DM_CHAT
            )
        )
        self.assertEqual(new.call_args.kwargs["title"], "新话题")
        notice.assert_not_called()
        self.assertEqual([call.args[0] for call in replace.call_args_list], [mid] * 3)

    def test_menu_model_picker_switches_the_displayed_topic(self):
        mid = "om_model123"
        marker = "pinned-topic"
        room = "p2p/" + bridge.OWNER_DM_CHAT
        bridge.windows.schema(self.db)
        with self.db:
            self.db.execute("INSERT INTO rooms VALUES (?,?,?,?,?)", (marker, room, 1, "pinned-session", "核对材料"))
        prepared = dict(status="switched", label="Orch Neon", message="已切换至 Orch Neon。")
        with (
            patch.object(
                bridge.telemetry, "_current_options", return_value={"model": "gemini-4-hydrogen", "effort": "medium"}
            ),
            patch.object(bridge.progress, "replace_card") as replace,
            patch.object(bridge.model_switch, "switch_task_model", return_value=prepared) as switch,
            patch.object(bridge, "post_card") as post,
        ):
            panel = self.send_menu("pika_panel", mid)
            body = tagged(panel, "markdown")[0]["content"]
            self.assertIn("当前私聊话题（核对材料）", body)
            self.assertIn("Hydrogen · 中", body)
            self.click(mid, "open-models", self.button_value(panel, "模型与档位"))
            bridge.deliver(self.db, self.cfg)
            picker = json.loads(replace.call_args.args[1])
            self.assertIn("其他群保持原设置", tagged(picker, "markdown")[0]["content"])
            selected = self.button_value(picker, "Orch Neon")
            self.assertEqual(selected["marker"], marker)
            with self.db:
                self.db.execute(
                    "INSERT INTO rooms VALUES (?,?,?,?,?)", ("other-topic", room, 2, "other-session", "另一个话题")
                )
            switch.return_value = dict(status="switched", label="Hy · 高", message="已切换至 Hy · 高。")
            self.click(mid, "set-hydrogen-high", self.button_value(picker, "Hy · 高"))
            bridge.deliver(self.db, self.cfg)
            self.assertEqual(switch.call_args.kwargs["target"]["effort"], "high")
            self.assertEqual(switch.call_args.kwargs["target"]["model"], "gemini-4-hydrogen")
            self.assertEqual(switch.call_args.kwargs["session_id"], "pinned-session")
            self.assertIn("Hy · 高", replace.call_args.args[1])
            switch.reset_mock()
            switch.return_value = prepared
            self.click(mid, "set-model", selected)
            bridge.deliver(self.db, self.cfg)
            switch.assert_called_once()
            self.assertEqual(switch.call_args.kwargs["target"]["model"], "gemini-pro-orchestrator-neon")
            self.assertEqual(switch.call_args.kwargs["session_id"], "pinned-session")
            pref = bridge.model_switch.get_model_preference(self.db, json.dumps(["p2p", bridge.OWNER, marker]))
            self.assertEqual(pref["model"], "gemini-pro-orchestrator-neon")
            self.assertIn(
                ("/model " + selected["argument"], "[快路径 /model] 已切换至 Orch Neon。"),
                self.db.execute("SELECT question,answer FROM history").fetchall(),
            )
            self.assertIsNone(
                bridge.model_switch.get_model_preference(self.db, json.dumps(["p2p", bridge.OWNER, "other-topic"]))
            )
            self.assertEqual([call.args[0] for call in replace.call_args_list], [mid] * 3)
            result = json.loads(replace.call_args.args[1])
            self.assertEqual(result["header"]["template"], "green")
            self.assertIn("仅影响本话题", tagged(result, "markdown")[0]["content"])
            post.assert_not_called()

    def test_stop_selector_only_stops_the_selected_ticket(self):
        mid = "om_stop123"
        panel = self.send_menu("pika_panel", mid)
        private_ticket, group_ticket = "b" * 48, "c" * 48
        group = dict(
            self.event,
            message_id="om_grouptask",
            chat_id="oc_group",
            chat_name="教学群",
            chat_type="group",
            root_id="om_topic",
            content="核对课程材料",
        )
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'preprocessing')",
                (private_ticket, "om_private", json.dumps(dict(self.event, content="整理个人材料"))),
            )
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (group_ticket, group["message_id"], json.dumps(group)),
            )
            bridge.conversation.register(self.db, group_ticket, group, bridge.OWNER_SCOPE)
        with patch.object(bridge.progress, "replace_card") as replace:
            self.click(mid, "list-tasks", self.button_value(panel, "停止运行中"))
            bridge.deliver(self.db, self.cfg)
            selector = json.loads(replace.call_args.args[1])
            self.assertIn("教学群", tagged(selector, "markdown")[0]["content"])
            self.assertIn("私聊", tagged(selector, "markdown")[0]["content"])
            self.assertEqual(
                self.db.execute("SELECT state FROM inbox WHERE ticket=?", (group_ticket,)).fetchone(), ("claimed",)
            )
            selected = self.button_value(selector, "停 1")
            self.assertEqual(selected["ticket"], group_ticket)
            self.click(mid, "stop-group", selected)
            bridge.deliver(self.db, self.cfg)
            result = json.loads(replace.call_args.args[1])
            self.assertEqual(result["header"]["template"], "green")
            self.assertIn("教学群", tagged(result, "markdown")[0]["content"])
            self.assertEqual(
                self.db.execute("SELECT state FROM inbox WHERE ticket=?", (group_ticket,)).fetchone(), ("done",)
            )
            self.assertEqual(
                self.db.execute("SELECT state FROM inbox WHERE ticket=?", (private_ticket,)).fetchone(),
                ("preprocessing",),
            )
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (private_ticket,))
            self.click(mid, "empty", self.button_value(panel, "停止运行中"))
            bridge.deliver(self.db, self.cfg)
            self.assertIn("当前没有任何运行中的任务", replace.call_args.args[1])

    def test_group_stop_selector_is_scoped_to_the_original_topic(self):
        mid = "om_groupstop"
        origin = dict(self.event, chat_id="oc_group", chat_type="group", root_id="om_same", _active_topic=True)
        bridge.remember_control_origin(self.db, mid, origin)
        task_rows = [("b" * 48, "om_same", "本话题任务"), ("c" * 48, "om_elsewhere", "另一话题任务")]
        with self.db:
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (self.ticket,))
            for target, root, question in task_rows:
                event = dict(origin, message_id="om_" + target[:5], root_id=root, content=question)
                self.db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (target, event["message_id"], json.dumps(event)),
                )
                bridge.conversation.register(self.db, target, event, bridge.OWNER_SCOPE)
        with patch.object(bridge.progress, "replace_card") as replace:
            self.click(mid, "group-list", {"action": "slash", "command": "stop"}, chat_id="oc_group")
            bridge.deliver(self.db, self.cfg)
            self.assertIn("本话题任务", replace.call_args.args[1])
            self.assertNotIn("另一话题任务", replace.call_args.args[1])
            self.click(mid, "outside-scope", {"action": "control_stop", "ticket": task_rows[1][0]}, chat_id="oc_group")
            bridge.deliver(self.db, self.cfg)
            self.assertIn("不在当前操作范围", replace.call_args.args[1])
        self.assertEqual(
            self.db.execute("SELECT state FROM inbox WHERE ticket=?", (task_rows[1][0],)).fetchone(), ("claimed",)
        )

    def test_cross_backend_model_switch_rebinds_only_the_selected_topic(self):
        mid = "om_backend"
        room = "p2p/" + bridge.OWNER_DM_CHAT
        bridge.windows.schema(self.db)
        self.db.executemany(
            "INSERT INTO rooms VALUES (?,?,?,?,?)",
            [
                ("old", room, 2, "original", "继续本题"),
                ("other", room, 1, "other-session", "另一个话题"),
            ],
        )
        self.db.commit()

        def open_backend(db, *, room, title, stamp, agent, model, effort, marker):
            with db:
                db.execute("INSERT INTO rooms VALUES (?,?,?,?,?)", (marker, room, stamp, "codex-session", title))
            return {"marker": marker, "session": "codex-session"}

        with (
            patch.object(
                bridge.telemetry, "_current_options", return_value={"model": "gemini-4-hydrogen", "effort": "medium"}
            ),
            patch.object(bridge.progress, "replace_card") as replace,
            patch.object(
                bridge.model_switch,
                "switch_task_model",
                return_value={"status": "handoff_required", "reason": "cross_agent", "message": "需要接力"},
            ),
            patch.object(bridge.windows, "open_window_for_target", side_effect=open_backend) as launch,
        ):
            panel = self.send_menu("pika_panel", mid)
            self.click(mid, "open-backend-picker", self.button_value(panel, "模型与档位"))
            bridge.deliver(self.db, self.cfg)
            picker = json.loads(replace.call_args.args[1])
            self.click(mid, "use-sol", self.button_value(picker, "Sol · 中"))
            bridge.deliver(self.db, self.cfg)
            self.assertEqual(json.loads(replace.call_args.args[1])["header"]["template"], "green")
            self.assertEqual(launch.call_args.kwargs["title"], "继续本题")
        self.assertEqual(
            self.db.execute("SELECT marker,session FROM rooms ORDER BY marker").fetchall(),
            [("old", "codex-session"), ("other", "other-session")],
        )

    def test_memory_views_and_background_atlas_result(self):
        mid = "om_memory123"
        with patch.object(bridge, "recent_control_memories", side_effect=lambda path, count: ["已记住"] * count):
            memory = self.send_menu("pika_memory", mid)
            with patch.object(bridge.progress, "replace_card") as replace:
                self.click(mid, "recent10", self.button_value(memory, "最近10条记忆"))
                bridge.deliver(self.db, self.cfg)
                self.assertIn("最近 10 条记忆", replace.call_args.args[1])
                recent10 = json.loads(replace.call_args.args[1])
                self.click(mid, "recent5", self.button_value(recent10, "最近5条记忆"))
                bridge.deliver(self.db, self.cfg)
                self.assertIn("最近 5 条记忆", replace.call_args.args[1])
                self.click(mid, "skills", self.button_value(memory, "常用技能"))
                bridge.deliver(self.db, self.cfg)
                self.assertIn("lark\\-brain", tagged(json.loads(replace.call_args.args[1]), "markdown")[0]["content"])
                self.click(mid, "atlas", self.button_value(memory, "刷新索引"))
                with patch.object(bridge._callbacks, "submit") as background:
                    bridge.deliver(self.db, self.cfg)
                self.assertIn("正在刷新", replace.call_args.args[1])
                with patch.object(
                    workspace_atlas,
                    "refresh_atlas",
                    return_value={"updated": ["workspaces"], "errors": {}, "pending": False},
                ) as refresh:
                    function, target = background.call_args.args
                    function(target)
                refresh.assert_called_once_with(wait=12)
                result = json.loads(replace.call_args.args[1])
                self.assertEqual(result["header"]["template"], "green")
                self.assertRegex(tagged(result, "markdown")[0]["content"], r"索引已更新 1 个来源 · \d+\\\.\d 秒")
                self.click(mid, "return-panel", self.button_value(result, "返回控制台"))
                bridge.deliver(self.db, self.cfg)
                self.assertEqual(json.loads(replace.call_args.args[1])["header"]["title"]["content"], "Pika 控制台")
                self.assertEqual([call.args[0] for call in replace.call_args_list], [mid] * 6)

    def test_slash_watch_form_uses_card_identity_and_dispatch_logs_failures(self):
        mid = "om_watch123"
        self.send_menu("pika_panel", mid)
        loops = self.private / "open_loops.sqlite"
        form = dict(action_name="slash_watch", form_value=json.dumps({"argument": "盯测试结果"}))
        with patch.object(bridge.inbox_cards, "LOOPS_DB", loops), patch.object(bridge.progress, "replace_card"):
            self.assertIsNone(self.click(mid, "foreign-form", operator_id=DELEGATE, **form))
            self.click(mid, "form", "{", **form)
            bridge.deliver(self.db, self.cfg)
        with contextlib.closing(sqlite3.connect(loops)) as db:
            self.assertEqual(
                db.execute("SELECT topic_summary,source_message_id FROM open_loops").fetchall(), [("盯测试结果", mid)]
            )
        with patch.object(bridge, "control_callback", side_effect=ValueError("api_key=private")):
            self.click(mid, "callback-error", **form)
        log = (self.private / "card-callbacks.jsonl").read_text()
        error = next(row for line in log.splitlines() if (row := json.loads(line))["event"] == "card.dispatch.error")
        self.assertEqual(error["summary"], {"error_type": "ValueError"})
        self.assertNotIn("private", log)

    def test_fastpath_history_covers_pickers_instant_status_and_owner_only_access(self):
        with (
            patch.object(bridge, "post_card", return_value=("om_control", None)),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "finish_typing"),
            patch.object(bridge.windows, "open_window_for_target") as open_window,
            patch.object(bridge, "notice"),
            patch.object(bridge.progress, "request", return_value={"message_id": "om_statusreply"}),
            patch.object(bridge.fastpath, "handle_instant_action", return_value="状态正常\n  当前有两项任务"),
        ):
            for command in ("panel", "help", "status", "model", "memory", "new"):
                event = dict(self.event, content="/" + command, message_id="om_" + command)
                self.assertTrue(bridge.serve_shortcut(self.db, self.ticket, event))
                scope, question, answer = self.db.execute(
                    "SELECT scope,question,answer FROM history WHERE mid=?", (event["message_id"],)
                ).fetchone()
                self.assertEqual((scope, question), (bridge.OWNER_SCOPE, event["content"]))
                self.assertTrue(answer.startswith(f"[快路径 /{command}] "))
                if command == "status":
                    self.assertEqual(answer, "[快路径 /status] 状态正常 当前有两项任务")
            open_window.assert_called_once()
            foreign = dict(self.event, sender_id=DELEGATE, content="/panel", message_id="om_foreign")
            self.assertTrue(bridge.serve_shortcut(self.db, self.ticket, foreign))
            self.assertIsNone(self.db.execute("SELECT 1 FROM history WHERE mid='om_foreign'").fetchone())

    def test_help_has_no_typing_and_clears_any_existing_receipt(self):
        event = dict(self.event, content="/help")
        with (
            patch.object(bridge, "post_card", return_value=("om_help", None)),
            patch.object(bridge, "react") as react,
            patch.object(bridge, "clear_typing") as clear,
        ):
            bridge.acknowledge(self.db, event, self.cfg)
            self.assertTrue(bridge.serve_shortcut(self.db, self.ticket, event))
            react.assert_not_called()
            clear.assert_called_once_with(self.db, self.ticket)
        (status,) = self.db.execute("SELECT state FROM inbox WHERE ticket=?", (self.ticket,)).fetchone()
        self.assertEqual(status, "done")

    def test_typed_model_switch_records_original_command_after_reload(self):
        event = dict(self.event, content="/m ne")
        self.assertFalse(bridge.serve_shortcut(self.db, self.ticket, event))
        result = {"status": "switched", "message": "已切换至 Neon。"}
        with (
            patch.object(bridge.windows, "materialize", return_value="test-session"),
            patch.object(bridge.model_switch, "switch_task_model", return_value=result),
            patch.object(bridge, "acknowledge_message"),
            patch.object(bridge, "finish_typing"),
        ):
            bridge.deliver(self.db, self.cfg)
        self.assertEqual(
            self.db.execute("SELECT question,answer FROM history").fetchone(),
            ("/m ne", "[快路径 /model] 已切换至 Neon。"),
        )

    def test_no_argument_memory_is_private_and_orders_compact_entries_by_date(self):
        path = self.private / "MEMORY.md"
        path.write_text(
            "- 2026-11-01 旧规则\n- 2026-12-05 第一条 · from: private\n"
            "- 2026-12-05 " + "较长的规则" * 14 + "\n- 2026-12-04 请查 /Users/example/private.txt",
            encoding="utf-8",
        )
        recent = bridge.recent_control_memories(path, 3)
        self.assertEqual(recent[0], "第一条")
        self.assertEqual(len(recent[1]), 36)
        self.assertIn("请查", recent[2])
        self.assertNotIn("/Users", recent[2])
        with (
            patch.object(bridge, "recent_control_memories", return_value=recent) as read,
            patch.object(bridge, "post_card", return_value=("om_memory", None)) as post,
            patch.object(bridge, "notice") as notice,
        ):
            group = dict(self.event, chat_id="oc_public", chat_type="group", content="/memory")
            self.assertTrue(bridge.serve_shortcut(self.db, self.ticket, group))
            read.assert_not_called()
            post.assert_not_called()
            notice.assert_called_once()
            self.assertTrue(bridge.serve_shortcut(self.db, self.ticket, dict(self.event, content="/memory")))
            self.assertEqual(post.call_args.args[1]["header"]["title"]["content"], "记忆与技能")

    def test_live_status_sources_and_redaction(self):
        loops = self.private / "open_loops.sqlite"
        inbox = self.private / "nerve_state.sqlite"
        for kind in ("my_promise", "waiting_reply"):
            open_loops.add_loop(
                loops,
                kind=kind,
                chat_id="oc_group",
                source_message_id="om_note",
                topic_summary="要点 /Users/someone/private.txt",
            )
        open_loops.handle_focus_command(loops, "/focus 2h")
        with contextlib.closing(bridge.inbox_cards.open_db(inbox)) as db, db:
            db.execute("""INSERT INTO inbox_cards(card_id,source_key,kind,card_kind,status,nonce,title,summary,
                events_json,first_seen_at,due_at,updated_at)
                VALUES ('test','source','sync','takeover','active','n','检查 api_key=secret-value','正文','[]',0,0,0)""")
        (self.private / "bridge_health.json").write_text(
            json.dumps({"pump_heartbeat_ts": time.time(), "ready_keys": [bridge.EVENT, "card.action.trigger"]})
        )
        (self.private / "sentinel.heartbeat").write_text(json.dumps({"ts": time.time(), "last_scan_ok": True}))
        quota = self.private / ".config/magpie/quotas.json"
        quota.parent.mkdir(parents=True)
        quota.write_text(
            json.dumps(
                {"account-private": {"quota": {"provider": "codex", "windows": [{"name": "7 days", "used": 25}]}}}
            )
        )

        def orca(args, **kwargs):
            self.assertGreater(kwargs["timeout"], 0)
            self.assertLessEqual(kwargs["timeout"], 1.5)
            items = (
                [{"title": "核对工作", "status": "in_progress"}, {"title": "略过", "status": "done"}]
                if args[2] == "item"
                else [{"state": "working"}, {"state": "completed"}]
            )
            return SimpleNamespace(stdout=json.dumps({"ok": True, "result": {"items": items}}))

        with (
            patch.object(bridge.inbox_cards, "LOOPS_DB", loops),
            patch.object(bridge.inbox_cards, "DEFAULT_DB", inbox),
            patch.object(Path, "home", return_value=self.private),
            patch.object(bridge.control_status.subprocess, "run", side_effect=orca),
            patch.object(bridge.control_status, "_agy_executable", return_value=None),
        ):
            self._reset_agy_cache()
            snapshot = bridge.collect_live_status(self.db)
        self.assertEqual(snapshot["items"], [("核对工作", "进行中")])
        self.assertEqual(snapshot["running"], 1)
        self.assertEqual(snapshot["loops"]["my_promise"], 1)
        self.assertEqual(snapshot["loops"]["waiting_reply"], 1)
        self.assertGreater(snapshot["focus"], time.time())
        self.assertEqual(snapshot["inbox"], {"count": 1, "titles": ["检查"]})
        self.assertEqual((snapshot["bridge"], snapshot["sentinel"]), ("正常", "正常"))
        self.assertEqual(snapshot["quotas"], ["Codex · 7天 75%"])
        packed = json.dumps(bridge.control_cards.build_live_status_card(snapshot), ensure_ascii=False)
        for private in ("/Users", "secret-value", "account-private", "略过"):
            self.assertNotIn(private, packed)

    def test_status_budget_keeps_local_sources_when_orca_is_slow(self):
        gate = threading.Event()

        def slow_items(_):
            gate.wait(2)
            return [("耗时来源", "等待中")]

        with (
            patch.object(bridge.inbox_cards, "LOOPS_DB", self.private / "missing-loops"),
            patch.object(bridge.inbox_cards, "DEFAULT_DB", self.private / "missing-inbox"),
            patch.object(bridge.control_status, "_items", side_effect=slow_items) as items,
            patch.object(bridge.control_status, "_tasks", return_value=2),
            patch.object(bridge.control_status, "wait", wraps=bridge.control_status.wait) as wait_mock,
            patch.object(Path, "home", return_value=self.private),
        ):
            try:
                started = time.monotonic()
                snapshot = bridge.collect_live_status(self.db)
                self.assertLess(time.monotonic() - started, 1.0)
                self.assertIn(0.28, [c.kwargs.get("timeout") for c in wait_mock.call_args_list])
                self.assertIn("items", snapshot["pending"])
                self.assertEqual(snapshot["running"], 2)
                self.assertEqual(snapshot["inbox"], {"count": 0, "titles": []})
            finally:
                gate.set()
            refreshed = bridge.collect_live_status(self.db)
            self.assertEqual(refreshed["items"], [("耗时来源", "等待中")])
            items.assert_called_once()

    def _reset_agy_cache(self):
        with bridge.control_status._agy_guard:
            bridge.control_status._agy_cache["lines"] = None
            bridge.control_status._agy_cache["fetched_at"] = 0.0
            bridge.control_status._agy_cache["last_attempt"] = float("-inf")
            bridge.control_status._agy_inflight = None

    def test_parse_agy_usage_handles_spinner_and_normalizes_order(self):
        sample = (
            "\r⠋ Fetching usage...\r⠙ Fetching usage...\r\n"
            "\x1b[1mQuota:\x1b[0m\n"
            "Gemini Models          Weekly Limit Remaining     91%   2026-12-11 12:26 CST\n"
            "Gemini Models          Five Hour Limit Remaining  98%   2026-12-05 08:26 CST\n"
            "Claude and GPT models  Weekly Limit Remaining     100%  1970-01-01 08:00 CST\n"
            "Claude and GPT models  Five Hour Limit Remaining  100%  1970-01-01 08:00 CST\n"
            "Invalid Row            Weekly Limit Remaining     120%  2026-12-11 12:26 CST\n"
        )
        self.assertEqual(
            bridge.control_status.parse_agy_usage(sample),
            [
                "Antigravity · Gemini 5小时 98% / 7天 91%",
                "Antigravity · Claude/GPT 5小时 100% / 7天 100%",
            ],
        )
        tsv_sample = (
            "Gemini Models\tWeekly Limit Remaining\t91%\t2026-12-11T04:26:47Z\n"
            "Gemini Models\tFive Hour Limit Remaining\t98%\t2026-12-05T00:26:47Z\n"
            "Claude and GPT models\tWeekly Limit Remaining\t100%\t1970-01-01T00:00:00Z\n"
            "Claude and GPT models\tFive Hour Limit Remaining\t100%\t1970-01-01T00:00:00Z\n"
        )
        self.assertEqual(
            bridge.control_status.parse_agy_usage(tsv_sample),
            [
                "Antigravity · Gemini 5小时 98% / 7天 91%",
                "Antigravity · Claude/GPT 5小时 100% / 7天 100%",
            ],
        )
        self.assertEqual(bridge.control_status.parse_agy_usage(""), [])

    def test_agy_quota_caches_and_falls_back_on_timeout_or_error(self):
        self._reset_agy_cache()
        quota = self.private / ".config/magpie/quotas.json"
        quota.parent.mkdir(parents=True, exist_ok=True)
        quota.write_text(
            json.dumps({"codex-main": {"quota": {"provider": "codex", "windows": [{"name": "7 days", "used": 25}]}}})
        )
        sample_out = (
            "Quota:\n"
            "Gemini Models          Five Hour Limit Remaining  95%   2026-12-05 08:26 CST\n"
            "Gemini Models          Weekly Limit Remaining     88%   2026-12-11 12:26 CST\n"
        )
        with (
            patch.object(bridge.control_status, "_agy_executable", return_value="/usr/local/bin/agy"),
            patch.object(
                bridge.control_status.subprocess, "run", return_value=SimpleNamespace(stdout=sample_out)
            ) as run_mock,
        ):
            first = bridge.control_status._quotas(quota)
            second = bridge.control_status._quotas(quota)
        self.assertEqual(first, ["Codex · 7天 75%", "Antigravity · Gemini 5小时 95% / 7天 88%"])
        self.assertEqual(second, first)
        self.assertEqual(run_mock.call_count, 1)

        # 超时/异常时兜底：不阻塞、不报错、仍保留本地 Codex 额度
        self._reset_agy_cache()
        with (
            patch.object(bridge.control_status, "_agy_executable", return_value="/usr/local/bin/agy"),
            patch.object(
                bridge.control_status.subprocess,
                "run",
                side_effect=bridge.control_status.subprocess.TimeoutExpired(["agy", "usage"], 6.0),
            ),
        ):
            fallback = bridge.control_status._quotas(quota)
        self.assertEqual(fallback, ["Codex · 7天 75%"])
        self._reset_agy_cache()

    def test_control_panel_and_status_cards_render_antigravity_quotas(self):
        quotas = [
            "Codex · 7天 75%",
            "DeepSeek · $120.00",
            "Antigravity · Gemini 5小时 98% / 7天 91%",
            "Antigravity · Claude/GPT 5小时 100% / 7天 100%",
        ]
        panel = bridge.control_cards.build_control_panel_card(quotas=quotas)
        panel_json = json.dumps(panel, ensure_ascii=False)
        self.assertIn("Antigravity · Gemini 5小时 98% / 7天 91%", panel_json)
        self.assertIn("Codex · 7天 75%", panel_json)
        self.assertIn("当前额度", panel_json)

        status = bridge.control_cards.build_live_status_card(
            {
                "items": [],
                "running": 0,
                "loops": {"waiting_reply": 0, "summaries": []},
                "inbox": {"count": 0, "titles": []},
                "bridge": "正常",
                "sentinel": "正常",
                "quotas": quotas,
            }
        )
        status_json = json.dumps(status, ensure_ascii=False)
        self.assertIn("Antigravity · Gemini 5小时 98% / 7天 91%", status_json)
        self.assertIn("Antigravity · Claude/GPT 5小时 100% / 7天 100%", status_json)

    def test_control_view_card_panel_includes_antigravity_quotas_only_for_owner_private(self):
        self._reset_agy_cache()
        quota = self.private / ".config/magpie/quotas.json"
        quota.parent.mkdir(parents=True, exist_ok=True)
        quota.write_text(
            json.dumps({"codex-main": {"quota": {"provider": "codex", "windows": [{"name": "7 days", "used": 25}]}}})
        )
        sample_out = (
            "Gemini Models\tWeekly Limit Remaining\t91%\t2026-12-11T04:26:47Z\n"
            "Gemini Models\tFive Hour Limit Remaining\t98%\t2026-12-05T00:26:47Z\n"
        )
        panel_intent = bridge.slash_router.parse_slash_command("/panel")
        owner_event = {
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_owner",
        }
        group_event = {"chat_type": "group", "chat_id": "oc_group", "sender_id": bridge.OWNER, "message_id": "om_group"}

        with (
            patch.object(Path, "home", return_value=self.private),
            patch.object(bridge.control_status, "_agy_executable", return_value="/usr/local/bin/agy"),
            patch.object(bridge.control_status.subprocess, "run", return_value=SimpleNamespace(stdout=sample_out)),
        ):
            owner_panel = json.dumps(bridge.control_view_card(self.db, owner_event, panel_intent), ensure_ascii=False)
            group_panel = json.dumps(bridge.control_view_card(self.db, group_event, panel_intent), ensure_ascii=False)

        self.assertIn("当前额度", owner_panel)
        self.assertIn("Codex · 7天 75%", owner_panel)
        self.assertIn("Antigravity · Gemini 5小时 98% / 7天 91%", owner_panel)
        self.assertNotIn("当前额度", group_panel)
        self.assertNotIn("Antigravity", group_panel)
        self._reset_agy_cache()

    def test_group_panel_hides_dm_only_buttons_and_blocks_memory_picker(self):
        panel_intent = bridge.slash_router.parse_slash_command("/panel", sender_is_owner=True)
        group_event = {"chat_type": "group", "chat_id": "oc_group", "sender_id": bridge.OWNER, "message_id": "om_group"}
        group_panel = bridge.control_view_card(self.db, group_event, panel_intent)
        labels = [btn["text"]["content"] for btn in tagged(group_panel, "button")]
        self.assertNotIn("记忆与技能", labels)
        self.assertNotIn("开新话题", labels)
        self.assertEqual(labels, ["模型与档位", "停止运行中", "状态与盯单", "专注 2h", "底栏开关", "刷新面板"])
        for cmd in ("/memory", "/memory ???", "/memory 查 测试"):
            t_id = bridge.progress.digest("grp-mem:" + cmd)[:48]
            ev = dict(self.event, chat_type="group", chat_id="oc_group", message_id="om_" + t_id[:8], content=cmd)
            with self.db:
                self.db.execute(
                    "INSERT INTO inbox(ticket,mid,state,event) VALUES (?,?,'queued',?)",
                    (t_id, ev["message_id"], json.dumps(ev)),
                )
            with patch.object(bridge, "notice") as notice, patch.object(bridge, "post_card") as post:
                self.assertTrue(bridge.serve_shortcut(self.db, t_id, ev))
                post.assert_not_called()
                notice.assert_called_once()
                self.assertIn("私聊", notice.call_args.args[1])

    def test_slash_restart_title_resume_memory_and_direct_retry(self):
        # /restart marks ticket done before scheduling bridge restart so restart never loops.
        restart_ticket = "r" * 48
        restart_event = dict(self.event, message_id="om_restart", content="/restart all")
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,state,event) VALUES (?,?,'queued',?)",
                (restart_ticket, restart_event["message_id"], json.dumps(restart_event)),
            )
        seen_state = []
        with (
            patch.object(bridge.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as run_kick,
            patch.object(bridge, "notice") as notice,
            patch.object(
                bridge,
                "schedule_bridge_restart",
                side_effect=lambda: seen_state.append(
                    self.db.execute("SELECT state FROM inbox WHERE ticket=?", (restart_ticket,)).fetchone()[0]
                ),
            ) as sched,
        ):
            self.assertTrue(bridge.serve_shortcut(self.db, restart_ticket, restart_event))
        run_kick.assert_called_once()
        self.assertIn("local.pika.sentinel", run_kick.call_args.args[0][-1])
        notice.assert_called_once()
        sched.assert_called_once()
        self.assertEqual(seen_state, ["done"])

        # /title and /resume work with real rooms schema (no last_active, no private_sessions conflict).
        bridge.windows.schema(self.db)
        room = "p2p/" + bridge.OWNER_DM_CHAT
        with self.db:
            self.db.execute("INSERT INTO rooms VALUES (?,?,?,?,?)", ("mk1", room, 100, "sess-1", "飞书私聊 · 旧话题一"))
            self.db.execute("INSERT INTO rooms VALUES (?,?,?,?,?)", ("mk2", room, 200, "sess-2", "飞书私聊 · 话题二"))
            self.db.execute("INSERT INTO routes VALUES (?,?,?,?,?)", ("x" * 48, "mk2", "first", 200, "初始话题二"))
        resume_picker = bridge.control_view_card(
            self.db, self.event, bridge.slash_router.parse_slash_command("/resume", sender_is_owner=True)
        )
        self.assertIn("话题二", json.dumps(resume_picker, ensure_ascii=False))
        self.assertIn("旧话题一", json.dumps(resume_picker, ensure_ascii=False))

        resume_ticket = "s" * 48
        resume_ev = dict(self.event, message_id="om_resume", content="/resume 旧话题一")
        with patch.object(bridge, "notice") as notice:
            self.assertTrue(bridge.serve_shortcut(self.db, resume_ticket, resume_ev))
        self.assertIn("旧话题一", notice.call_args.args[1])
        routed_marker = bridge.windows.route(
            self.db,
            "z" * 48,
            dict(self.event, message_id="om_after_resume", content="继续这个话题"),
            owner_id=bridge.OWNER,
        )
        self.assertEqual(routed_marker, "mk1")

        title_ticket = "t" * 48
        title_ev = dict(self.event, message_id="om_title", reply_to="om_after_resume", content="/title 实验新标题")
        with patch.object(bridge, "notice") as notice, patch.object(bridge.windows, "cli") as cli:
            self.assertTrue(bridge.serve_shortcut(self.db, title_ticket, title_ev))
        self.assertEqual(
            self.db.execute("SELECT title FROM rooms WHERE marker='mk1'").fetchone()[0], "飞书私聊 · 实验新标题"
        )
        cli.assert_called_once_with("chat", "rename", "--session", "sess-1", "--name", "飞书私聊 · 实验新标题")

        # /memory search and unique forget.
        mem_file = self.private / "MEMORY.md"
        mem_file.write_text("- 2026-12-05 唯一测试记忆 · from: test\n- 2026-12-05 保留条目\n", encoding="utf-8")
        ok_find, msg_find = bridge.handle_memory_command("查 唯一测试", memory_path=mem_file)
        self.assertTrue(ok_find)
        self.assertIn("唯一测试记忆", msg_find)
        with patch.object(bridge.subprocess, "run", return_value=SimpleNamespace(returncode=0)) as forget_run:
            ok_del, msg_del = bridge.handle_memory_command("删 唯一测试", memory_path=mem_file)
        self.assertTrue(ok_del)
        self.assertIn("已移除记忆", msg_del)
        self.assertEqual(
            forget_run.call_args.args[0][-4:], ["--bot", "pika", "--fact", "2026-12-05 唯一测试记忆 · from: test"]
        )

        # Direct /retry & /retry <model> work even after completed task cleared inbox.event='{}'.
        done_ticket = "d" * 48
        done_origin = dict(self.event, message_id="om_done_orig", content="请帮我查一下这个实验指标")
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,state,event) VALUES (?,?,'done','{}')", (done_ticket, "om_done_orig")
            )
            bridge.conversation.register(self.db, done_ticket, done_origin, bridge.OWNER_SCOPE)
            bridge.progress.schema(self.db)
            bridge.progress_columns(self.db)
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,task_origin) VALUES (?,?,?,?)",
                (done_ticket, "card", "om_done_card", json.dumps(done_origin)),
            )
        retry_ev = dict(self.event, message_id="om_retry_cmd", content="/retry sol")
        with patch.object(bridge, "notice") as notice:
            self.assertTrue(bridge.serve_shortcut(self.db, "u" * 48, retry_ev))
        self.assertIn("已提交重试上一条任务", notice.call_args.args[1])
        queued = self.db.execute("SELECT event FROM inbox WHERE state='queued' ORDER BY rowid DESC LIMIT 1").fetchone()
        parsed_retry = json.loads(queued[0])
        self.assertEqual(parsed_retry["content"], "请帮我查一下这个实验指标")
        self.assertEqual(parsed_retry["_progress_retry_model"]["model"], "group/6.2-sol-flash-fallback")

    def test_reaction_shortcuts_wire_all_four_actions(self):
        bridge.sent_schema(self.db)
        bridge.progress.schema(self.db)
        bridge.progress_columns(self.db)
        bridge.windows.schema(self.db)
        origin_ticket = "e" * 48
        origin_event = dict(self.event, message_id="om_bot_src", content="原始需求内容")
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,state,event) VALUES (?,?,'done','{}')", (origin_ticket, "om_bot_src")
            )
            bridge.conversation.register(self.db, origin_ticket, origin_event, bridge.OWNER_SCOPE)
            self.db.execute(
                "INSERT INTO sent_messages VALUES (?,?,?,?,?)",
                ("om_bot_reply", origin_ticket, "om_bot_src", "reply", bridge.OWNER_DM_CHAT),
            )
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,task_origin) VALUES (?,?,?,?)",
                (origin_ticket, "card", "om_bot_card", json.dumps(origin_event)),
            )

        mem_file = self.private / "MEMORY.md"
        mem_file.write_text("", encoding="utf-8")
        loops_db = self.private / "open_loops.sqlite"
        source_payload = {
            "messages": [
                {
                    "message_id": "om_bot_reply",
                    "chat_id": bridge.OWNER_DM_CHAT,
                    "msg_type": "interactive",
                    "sender": {"id": bridge.APP, "sender_type": "app"},
                    "content": json.dumps(
                        {
                            "schema": "2.0",
                            "body": {"elements": [{"tag": "markdown", "content": "这是机器人的关键结论 42"}]},
                        }
                    ),
                }
            ]
        }
        with (
            patch.object(bridge, "HOME", self.private),
            patch.object(bridge.inbox_cards, "LOOPS_DB", loops_db),
            patch.object(bridge.progress, "request", return_value=source_payload),
            patch.object(bridge, "notice") as notice,
        ):
            # 1. Pin -> archive_memory
            self.assertTrue(
                bridge.handle_reaction_shortcut(
                    self.db,
                    dict(user_id=bridge.OWNER, message_id="om_bot_reply", reaction_type={"emoji_type": "Pin"}),
                    self.cfg,
                )
            )
            self.assertIn("飞书归档：这是机器人的关键结论 42", mem_file.read_text(encoding="utf-8"))
            # 2. OnIt -> watch_reply (even on excluded OWNER_DM_CHAT)
            self.assertTrue(
                bridge.handle_reaction_shortcut(
                    self.db,
                    dict(user_id=bridge.OWNER, message_id="om_bot_reply", reaction_type={"emoji_type": "OnIt"}),
                    self.cfg,
                )
            )
            with contextlib.closing(sqlite3.connect(loops_db)) as ldb:
                self.assertEqual(ldb.execute("SELECT count(*) FROM open_loops").fetchone()[0], 1)
            # 3. REPEAT -> retry_stronger
            self.assertTrue(
                bridge.handle_reaction_shortcut(
                    self.db,
                    dict(user_id=bridge.OWNER, message_id="om_bot_reply", reaction_type={"emoji_type": "REPEAT"}),
                    self.cfg,
                )
            )
            retry_row = json.loads(
                self.db.execute("SELECT event FROM inbox WHERE state='queued' ORDER BY rowid DESC LIMIT 1").fetchone()[
                    0
                ]
            )
            self.assertEqual(retry_row["_progress_retry_model"]["model"], "gemini-pro-orchestrator-neon")
            # 4. ThumbsDown -> rewrite_gemini_style
            self.assertTrue(
                bridge.handle_reaction_shortcut(
                    self.db,
                    dict(user_id=bridge.OWNER, message_id="om_bot_reply", reaction_type={"emoji_type": "THUMBSDOWN"}),
                    self.cfg,
                )
            )
            rewrite_row = json.loads(
                self.db.execute("SELECT event FROM inbox WHERE state='queued' ORDER BY rowid DESC LIMIT 1").fetchone()[
                    0
                ]
            )
            self.assertIn("去掉 AI 腔", rewrite_row["content"])
            self.assertEqual(rewrite_row["_progress_retry_model"]["model"], "gemini-4-hydrogen")
            self.assertEqual(notice.call_count, 4)

    def test_stronger_retry_follows_antigravity_ladder(self):
        for model in (
            None,
            "",
            "unknown",
            "gemini-4-hydrogen",
            "gpt-6.2-sol",
            "gpt-6.2-astra",
            bridge.model_switch.MODEL_IDS["sol"],
            bridge.model_switch.MODEL_IDS["astra"],
        ):
            with self.subTest(model=model):
                self.assertEqual(bridge._stronger_retry_model(model), "orchestrator-neon medium")
        self.assertEqual(bridge._stronger_retry_model("gemini-pro-orchestrator-neon"), "neon medium")
        for model in ("gemini-4-neon", "gemini-pro-orchestrator", "gemini-4-carbon"):
            with self.subTest(model=model):
                self.assertEqual(bridge._stronger_retry_model(model), "carbon high")

    def test_hotpool_respects_disable_env_and_menu_sync_is_idempotent(self):
        db_file = self.private / "bridge.sqlite"
        with patch.dict("os.environ", {"PIKA_HOTPOOL": "0"}), patch.object(bridge.hotpool, "replenish_async") as rep:
            self.assertIsNone(bridge.windows.pool_database(self.db))
            self.assertIsNone(bridge.maybe_replenish_hotpool(self.db))
            rep.assert_not_called()
        with patch.dict("os.environ", {"PIKA_HOTPOOL": "0"}):
            self.assertIsNone(bridge.hotpool.replenish_async(db_file))

        from tools import sync_feishu_bot_menu

        fake_client = SimpleNamespace(
            calls=[],
            set_bot_menu=lambda uid, menu, **kw: (
                fake_client.calls.append((uid, menu)) or {"bot_menu": {"bot_menu_id": "m1"}}
            ),
        )
        first = sync_feishu_bot_menu.sync_bot_menu(
            config_dir=self.private, owner_id=bridge.OWNER, direct_client=fake_client
        )
        second = sync_feishu_bot_menu.sync_bot_menu(
            config_dir=self.private, owner_id=bridge.OWNER, direct_client=fake_client
        )
        self.assertEqual(first["action"], "synced")
        self.assertEqual(second["action"], "unchanged")
        self.assertEqual(len(fake_client.calls), 1)

    def test_completed_dm_task_retriggers_within_two_hour_retention(self):
        bridge.windows.schema(self.db)
        store = bridge.emoji_totems.TotemStore(self.private / "totems.sqlite")
        emoji = store.assign("dm_topic")
        store.bind_ticket(self.ticket, "dm_topic")
        with self.db:
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,?,?)",
                ("dm_topic", "p2p/" + bridge.OWNER_DM_CHAT, 0, "dm-window", "私聊话题"),
            )
            self.db.execute(
                "INSERT INTO routes VALUES (?,?,?,?,?)",
                (self.ticket, "dm_topic", "first", int(time.time() * 1000), "请核对"),
            )
            self.db.execute("UPDATE inbox SET state='done', event='{}' WHERE ticket=?", (self.ticket,))
        bridge.release_task_totem(self.db, self.ticket)
        self.assertFalse(store.resolve_entry(emoji)["active"])
        msg = dict(message_id="om_original", chat_id=bridge.OWNER_DM_CHAT, content="请核对")
        with (
            patch.object(bridge.progress, "request", return_value={"messages": [msg]}),
            patch.object(bridge, "react") as confirm,
            patch.object(bridge, "withdraw_owner_reaction", return_value=True) as withdraw,
            patch.object(bridge._acks, "submit", side_effect=lambda fn, *a: fn(*a)),
            patch.object(bridge, "_runtime_wake", threading.Event()) as wake,
        ):
            self.assertTrue(
                bridge.handle_totem(
                    self.db,
                    dict(
                        event_id="dm_retrigger_1",
                        user_id=bridge.OWNER,
                        message_id="om_original",
                        reaction_type={"emoji_type": emoji},
                    ),
                    self.cfg,
                )
            )
        self.assertTrue(wake.is_set())
        confirm.assert_called_once_with("om_original", emoji)
        withdraw.assert_called_once_with("om_original", emoji)
        self.assertTrue(store.resolve_entry(emoji)["active"])
        queued = self.db.execute(
            """SELECT i.state, r.marker, r.method, json_extract(i.event,'$._progress_reply_to'),
                      json_extract(i.event,'$._totem_retrigger')
               FROM inbox i JOIN routes r USING(ticket) WHERE i.ticket!=?""",
            (self.ticket,),
        ).fetchone()
        self.assertEqual(queued, ("queued", "dm_topic", "totem-retrigger", "om_original", 1))
