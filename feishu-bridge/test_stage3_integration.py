from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import bridge
import feishu_direct
from test_slash_router import tagged
from tools import event_watcher, inbox_cards, open_loops


TICKET = "a" * 48
MID = "om_stage3"


class StageThreeIntegrationTest(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.private = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.callback(bridge.card_callbacks.flush_ack_logs)
        stack.enter_context(patch.object(bridge, "PRIVATE", self.private))
        stack.enter_context(patch.object(feishu_direct, "get_default_client", return_value=None))
        self.db = stack.enter_context(closing(bridge.open_bridge()))
        self.config = {"group": bridge.JOINED, "owner_dm": True}
        stack.enter_context(patch.object(bridge, "config", return_value=self.config))
        stack.enter_context(patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda text, fallback: fallback))

    def callback(self, value=None, **fields):
        event = {
            "type": bridge.CARD_EVENT,
            "timestamp": str(time.time_ns() // 1_000_000),
            "action_tag": "button",
            "host": "im_message",
            "operator_id": bridge.OWNER,
            "chat_id": inbox_cards.INBOX_CHAT_ID,
            "message_id": MID,
            "action_value": value,
        }
        return dict(event, **fields)

    def test_failed_finish_retains_process_for_retry_and_success_collapses_it(self):
        with self.db:
            self.db.execute(
                """INSERT INTO progress_cards(ticket, mode, card, stage, finish_pending, version)
                VALUES (?, 'card', ?, '已交付', 1, 1)""",
                (TICKET, MID),
            )
            self.db.execute("INSERT INTO progress_live VALUES (?, ?, ?, ?)", (TICKET, "正在检查", "先核对", "完成一项"))
        with patch.object(bridge.progress, "replace_card", side_effect=[OSError(), None]) as replace:
            bridge.flush_finish(self.db, TICKET)
            self.assertEqual(self.db.execute("SELECT finish_pending FROM progress_cards").fetchone(), (1,))
            self.assertEqual(self.db.execute("SELECT plan_text FROM progress_live").fetchone(), ("先核对",))
            bridge.flush_finish(self.db, TICKET)
        self.assertEqual(self.db.execute("SELECT finish_pending FROM progress_cards").fetchone(), (0,))
        self.assertEqual(
            self.db.execute("SELECT plan_text, milestone FROM progress_live").fetchone(), ("先核对", "完成一项")
        )
        self.assertEqual(self.db.execute("SELECT translation_pending FROM progress_cards").fetchone(), (0,))
        for call in replace.call_args_list:
            summary, stage, panel, footer = json.loads(call.args[1])["body"]["elements"]
            self.assertEqual(summary["content"], "**任务**：处理当前请求")
            self.assertEqual(stage["content"], "已交付")
            self.assertIs(panel["expanded"], False)
            self.assertEqual([el["content"] for el in panel["elements"]], ["先核对", "**最新进展**\n完成一项"])
            self.assertIn("正在检查", footer["content"])

    def test_first_card_persists_the_process_already_shown(self):
        event = dict(
            type=bridge.EVENT,
            sender_type="user",
            sender_id=bridge.OWNER,
            chat_type="p2p",
            chat_id=bridge.OWNER_DM_CHAT,
            message_type="text",
            message_id=MID,
            content="核对",
            create_time=str((int(time.time()) - 10) * 1000),
        )
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?, ?, ?, 'claimed')",
                (TICKET, MID, json.dumps(event)),
            )
            bridge.conversation.register(self.db, TICKET, event, bridge.OWNER_SCOPE)
        live = {"model": "Gemini", "action": "核对中", "plan": "先检查，再交付", "milestone": "已启动"}
        with patch.object(bridge, "verify_identity"), patch.object(bridge, "post_card", return_value=("om_card", None)):
            bridge.automatic_first_cards(self.db, lambda _: live)
        self.assertEqual(
            self.db.execute("SELECT plan_text, milestone FROM progress_live").fetchone(),
            (live["plan"], live["milestone"]),
        )

    def test_typing_direct_paginates_and_only_removes_pikas_reaction(self):
        with self.db:
            self.db.execute("INSERT INTO inbox(ticket,mid,event,state) VALUES (?, ?, '{}', 'done')", (TICKET, MID))
            bridge.receipt_schema(self.db)
            self.db.execute("INSERT INTO receipts(mid) VALUES (?)", (MID,))
        own = {
            "operator": {"operator_type": "app", "operator_id": bridge.APP},
            "reaction_id": "pika",
            "reaction_type": {"emoji_type": "Typing"},
        }
        foreign = dict(own, operator={"operator_type": "app", "operator_id": "cli_other"})
        direct = Mock()
        direct.list_reactions.side_effect = [
            {"items": [foreign], "has_more": True, "page_token": "p2"},
            {"items": [own]},
        ]
        with (
            patch.object(feishu_direct, "get_default_client", return_value=direct),
            patch.object(bridge.subprocess, "check_output") as cli,
        ):
            bridge.clear_typing(self.db, TICKET)
            direct.delete_reaction.assert_called_once_with(MID, "pika")
            self.assertEqual([call.kwargs["page_token"] for call in direct.list_reactions.call_args_list], [None, "p2"])
            cli.assert_not_called()
            direct.list_reactions.side_effect = feishu_direct.DirectUnavailable()
            cli.side_effect = [json.dumps({"ok": True, "data": {"items": [own]}}), '{"ok": true}']
            bridge.clear_typing(self.db, TICKET)
            self.assertEqual([call.args[0][3] for call in cli.call_args_list], ["list", "delete"])

    def test_menu_direct_send_and_fallback_share_the_idempotency_key(self):
        direct = Mock()
        direct.send_message.side_effect = [{"message_id": "om_direct"}, feishu_direct.DirectUnavailable()]
        request = {"event_id": "first", "event_key": "pika_panel", "operator_id": bridge.OWNER}
        with (
            patch.object(feishu_direct, "get_default_client", return_value=direct),
            patch.object(bridge.progress, "request", return_value={"message_id": "om_cli"}) as cli,
        ):
            self.assertFalse(bridge.handle_bot_menu(self.db, dict(request, event_id=None), self.config))
            self.assertTrue(bridge.handle_bot_menu(self.db, request, self.config))
            self.assertFalse(bridge.handle_bot_menu(self.db, request, self.config))
            cli.assert_not_called()
            self.assertTrue(bridge.handle_bot_menu(self.db, dict(request, event_id="second"), self.config))
        self.assertEqual(direct.send_message.call_args.args[:2], (bridge.OWNER_DM_CHAT, "interactive"))
        argv = cli.call_args.args[0]
        self.assertEqual(argv[argv.index("--idempotency-key") + 1], direct.send_message.call_args.kwargs["uuid"])
        self.assertEqual(
            self.db.execute("SELECT mid FROM control_origins ORDER BY mid").fetchall(), [("om_cli",), ("om_direct",)]
        )

    def test_doc_hydration_reads_quote_and_prior_turns_and_rechecks_author(self):
        def reply(reply_id, author, text):
            return {"reply_id": reply_id, "user_id": author, "content": text}

        detail = {
            "comment_id": "comment",
            "quote": "文档选区",
            "reply_list": {
                "replies": [
                    reply("earlier", "ou_member", "上文"),
                    reply("target", bridge.OWNER, "问题"),
                    reply("later", "ou_member", "下文"),
                ]
            },
        }
        event = {
            "file_type": "docx",
            "file_token": "file",
            "comment_id": "comment",
            "reply_id": "target",
            "user_id": bridge.OWNER,
            "content": "问题",
            "mentions": [bridge.BOT],
        }
        payload = {"header": {"event_type": feishu_direct.DOC_COMMENT_EVENT}, "event": event}
        direct = Mock()
        answer = Mock(return_value="答复")
        with (
            patch.object(feishu_direct, "get_default_client", return_value=direct),
            patch.object(bridge.doc_comments, "fetch_comment_detail", return_value=detail) as fetch,
            patch.object(bridge.doc_comments, "reply_to_doc_comment", return_value={"state": "sent"}) as send,
        ):
            for guest in ("ou_guest_stranger", "ou_member"):
                self.assertIsNone(bridge.handle_doc_comment(dict(payload, event=dict(event, user_id=guest)), answer))
            fetch.assert_not_called()
            self.assertEqual(bridge.handle_doc_comment(payload, answer), {"state": "sent"})
            fetch.assert_called_once_with("file", "docx", "comment", direct_client=direct)
            prompt = answer.call_args.args[0]
            self.assertEqual(prompt["quoted_text"], "文档选区")
            self.assertEqual([turn["reply_id"] for turn in prompt["thread_context"]], ["earlier"])
            self.assertFalse(prompt["allow_private_sources"])
            self.assertIsNone(bridge.handle_doc_comment(payload, answer))
            send.assert_called_once()

    def draft_db(self):
        nerve = self.private / "nerve.sqlite"
        real_open = inbox_cards.open_db
        with closing(real_open(nerve)) as conn, conn:
            events = [
                {"card_kind": "send_draft", "target_kind": "feishu_dm", "target_id": "ou_contact", "draft_text": "原文"}
            ]
            conn.execute(
                """INSERT INTO inbox_cards (card_id, source_key, kind, card_kind, status, nonce,
                title, summary, events_json, first_seen_at, due_at, updated_at, message_id, revision)
                VALUES ('draft', 'draft', 'health_failure', 'send_draft', 'active', 'old',
                '草稿', '摘要', ?, 1, 1, 1, ?, 1)""",
                (json.dumps(events), MID),
            )
        return lambda **options: real_open(nerve, **options)

    def test_draft_cancel_invalidates_the_form_and_reopened_form_sends_once(self):
        open_draft = self.draft_db()

        def button(card, label):
            return next(el for el in tagged(card, "button") if el["text"]["content"] == label)

        def click(value=None, **fields):
            return bridge.receive_card(self.db, self.callback(value, **fields), 0, threading.Event(), native=True)

        def form_name(result):
            return button(result["card"]["data"], "发出修改版")["name"]

        edit_value = {"action": "draft_edit", "card_id": "draft", "revision": 1, "nonce": "old"}
        with (
            patch.object(inbox_cards, "open_db", side_effect=open_draft),
            patch.object(bridge._callbacks, "submit", side_effect=lambda fn, *args: fn(*args)),
            patch.object(bridge, "inbox_lark", return_value={"ok": True}),
            patch.object(bridge.approval_cards, "_execute") as send,
        ):
            self.assertIsNone(click(dict(edit_value, revision=True)))
            self.assertIsNone(click(dict(edit_value, nonce="expired")))
            edited = click(edit_value)
            self.assertIsNone(click(edit_value))
            old_form = form_name(edited)
            cancel_value = button(edited["card"]["data"], "取消编辑")["behaviors"][0]["value"]
            cancelled = click(cancel_value)
            self.assertIsNone(click(action_name=old_form, form_value={"draft_text": "旧稿"}))
            edit_again = button(cancelled["card"]["data"], "改字")["behaviors"][0]["value"]
            new_form = form_name(click(edit_again))
            self.assertNotEqual(old_form, new_form)
            for invalid in ("", " ", "字" * 1001, " " * 1000 + "字"):
                self.assertIsNone(click(action_name=new_form, form_value={"draft_text": invalid}))
            self.assertIsNotNone(click(action_name=new_form, form_value={"draft_text": "字" * 1000}))
            self.assertIsNone(click(action_name=new_form, form_value={"draft_text": "再次发送"}))
            send.assert_called_once()
            self.assertEqual(send.call_args.args[0]["draft_text"], "字" * 1000)

    def test_cli_editor_can_be_replayed_after_an_unconfirmed_patch(self):
        open_draft = self.draft_db()
        event = self.callback({"action": "draft_edit", "card_id": "draft", "revision": 1, "nonce": "old"})
        with (
            patch.object(inbox_cards, "open_db", side_effect=open_draft),
            patch.object(bridge._callbacks, "submit", side_effect=lambda fn, *args: fn(*args)),
            patch.object(bridge.progress, "replace_card", side_effect=OSError()),
        ):
            response = bridge.receive_card(self.db, event, 0, threading.Event())
        receipt = Mock(return_value={"ok": True})
        with closing(open_draft()) as db:
            row = inbox_cards.get_card_by_message(db, MID)
            self.assertEqual(row["patch_pending"], 1)
            self.assertTrue(inbox_cards.patch_card(db, row["card_id"], receipt, expected_revision=row["revision"]))
            self.assertEqual(inbox_cards.get_card_by_message(db, MID)["patch_pending"], 0)
        argv = receipt.call_args.args[0]
        replay = json.loads(json.loads(argv[argv.index("--data") + 1])["content"])
        self.assertEqual(replay, response["card"]["data"])

    def test_loop_reply_arriving_during_reservation_blocks_delivery(self):
        path = self.private / "loops.sqlite"
        loop_id = open_loops.add_loop(
            path, kind="waiting_reply", chat_id="oc_group", source_message_id=MID, topic_summary="等反馈", remind_at=1
        )
        open_loops.evaluate_loops(path, brain_query_fn=lambda _: {"replied": False})
        card = {
            "card_id": "draft",
            "nonce": "original",
            "events_json": json.dumps(
                [
                    {
                        "loop_id": loop_id,
                        "card_kind": "send_draft",
                        "target_kind": "feishu_dm",
                        "target_id": "ou_contact",
                        "draft_text": "请反馈",
                    }
                ]
            ),
        }

        def mark(_, __, status, **kwargs):
            if status == "sending":
                open_loops.evaluate_loops(path, brain_query_fn=lambda _: {"replied": True})
                return {"nonce": "reserved"}
            self.assertEqual(status, "self_resolved")
            self.assertEqual(kwargs["expected_nonce"], "reserved")
            return {}

        with (
            patch.object(inbox_cards, "LOOPS_DB", path),
            patch.object(inbox_cards, "mark_card_status", side_effect=mark) as update,
            patch.object(bridge.approval_cards, "_execute") as send,
        ):
            self.assertTrue(bridge.send_inbox_draft(self.db, card))
        self.assertEqual([call.args[2] for call in update.call_args_list], ["sending", "self_resolved"])
        send.assert_not_called()

    def test_latest_indexed_reply_blocks_the_draft_without_waiting_for_sentinel(self):
        path = self.private / "loops.sqlite"
        loop_id = open_loops.add_loop(
            path, kind="waiting_reply", chat_id="oc_group", source_message_id=MID, topic_summary="等反馈", remind_at=1
        )
        other_id = open_loops.add_loop(
            path,
            kind="waiting_reply",
            chat_id="oc_group",
            source_message_id="om_other",
            topic_summary="其他事项",
            remind_at=1,
        )
        open_loops.evaluate_loops(path, brain_query_fn=lambda _: {"replied": False})
        card = {
            "card_id": "draft",
            "nonce": "original",
            "events_json": json.dumps(
                [
                    {
                        "loop_id": loop_id,
                        "card_kind": "send_draft",
                        "target_kind": "feishu_dm",
                        "target_id": "ou_contact",
                        "draft_text": "请反馈",
                    }
                ]
            ),
        }
        with (
            patch.object(inbox_cards, "LOOPS_DB", path),
            patch.object(event_watcher, "_loop_evidence", return_value={"replied": True}) as read,
            patch.object(inbox_cards, "mark_card_status") as update,
            patch.object(bridge.approval_cards, "_execute") as send,
        ):
            self.assertTrue(bridge.send_inbox_draft(self.db, card, reserved={"nonce": "reserved"}))
        self.assertEqual(read.call_args.args[0]["loop_id"], loop_id)
        read.assert_called_once()
        self.assertEqual(update.call_args.args[2], "self_resolved")
        self.assertTrue(open_loops.all_nudged(path, {other_id}))
        send.assert_not_called()

    def test_missing_fields_are_inert_across_native_handlers(self):
        callbacks = [Mock() for _ in range(6)]
        runner = object.__new__(feishu_direct.NativeFeishuWSRunner)
        (
            runner._on_message,
            runner._on_recalled,
            runner._on_reaction,
            runner._on_menu,
            runner._on_doc_comment,
            runner._on_card_action,
        ) = callbacks
        empty = SimpleNamespace()
        for handler in (
            runner._handle_message,
            runner._handle_recalled,
            runner._handle_reaction,
            runner._handle_menu,
            runner._handle_doc_comment,
        ):
            handler(empty)
        self.assertFalse(bridge.record_live(self.db, callbacks[0].call_args.args[0], bridge.JOINED, 0, True))
        self.assertFalse(bridge.handle_recalled_event(self.db, callbacks[1].call_args.args[0], self.config))
        self.assertFalse(bridge.process_auxiliary(feishu_direct.REACTION_EVENT, callbacks[2].call_args.args[0]))
        self.assertFalse(bridge.handle_bot_menu(self.db, callbacks[3].call_args.args[0], self.config))
        self.assertIsNone(bridge.handle_doc_comment(callbacks[4].call_args.args[0], self.fail))
        self.assertIsNone(
            bridge.receive_card(self.db, feishu_direct.normalize_card_action_event(empty), 0, threading.Event())
        )
        runner._client = SimpleNamespace(_conn=SimpleNamespace(state=SimpleNamespace(name="CONNECTING")))
        self.assertFalse(runner.connected)

    def test_non_owner_controls_are_inert_even_in_an_active_group_topic(self):
        commands = ("/panel", "/help", "/status", "/stop", "/m", "/hy hi", "/watch", "/focus", "/memory", "/restart")
        event = {
            "type": bridge.EVENT,
            "chat_type": "group",
            "chat_id": "oc_test",
            "message_type": "text",
            "message_id": MID,
            "sender_type": "user",
            "create_time": str(time.time_ns() // 1_000_000),
            "root_id": "om_root",
            "mentions": [{"id": bridge.BOT}],
        }
        actions = (
            "slash",
            "confirm_slash",
            "control_view",
            "control_stop",
            "approve",
            "revise",
            "snooze",
            "dismiss",
            "approve_once",
            "deny",
            "takeover",
            "send_draft",
            "draft_send",
            "draft_copy",
            "draft_edit",
            "draft_cancel_edit",
            "draft_rewrite",
            "draft_ignore",
        )
        with (
            patch.object(bridge, "verified_topic_root", return_value="om_root"),
            patch.object(bridge._callbacks, "submit") as submit,
        ):
            for actor in (bridge.DELEGATE, "ou_member"):
                for command in commands:
                    self.assertFalse(
                        bridge.record_live(
                            self.db, dict(event, sender_id=actor, content="@Pika " + command), bridge.JOINED, 0, True
                        )
                    )
                for action in actions:
                    self.assertIsNone(
                        bridge.receive_card(
                            self.db, self.callback({"action": action}, operator_id=actor), 0, threading.Event()
                        )
                    )
                self.assertIsNone(
                    bridge.receive_card(
                        self.db, self.callback({"choice": "nonce"}, operator_id=actor), 0, threading.Event()
                    )
                )
            submit.assert_not_called()
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone(), (0,))

    def test_concurrent_short_writes_complete_on_wal(self):
        with self.db:
            self.db.execute("CREATE TABLE writes(id INTEGER PRIMARY KEY)")
        gate = threading.Barrier(8)

        def writer(index):
            gate.wait(timeout=5)
            with closing(bridge.open_bridge()) as db:
                for offset in range(25):
                    with db:
                        db.execute("INSERT INTO writes VALUES (?)", (index * 25 + offset,))

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(writer, range(8)))
        self.assertEqual(self.db.execute("PRAGMA journal_mode").fetchone(), ("wal",))
        self.assertEqual(self.db.execute("SELECT count(*) FROM writes").fetchone(), (200,))

    def test_draft_preview_is_bounded_after_json_escaping(self):
        long_text = '草稿\\"\n' * 6000
        for editing in (False, True):
            card = bridge.control_cards.build_editable_draft_card(
                "draft", "联系人", long_text, long_text, nonce="test", editing=editing
            )
            self.assertLess(len(json.dumps(card, ensure_ascii=False).encode()), 28 * 1024)
            self.assertIn("预览已截断", str(card))
            self.assertTrue(tagged(card, "button"))

    def test_trailing_backtick_without_code_is_rendered_as_literal(self):
        self.assertEqual(bridge.sanitize_for_feishu_card("命令结尾的 `"), "命令结尾的 \\`")
        self.assertEqual(bridge.sanitize_for_feishu_card("执行 `pytest"), "执行 `pytest`")

    def test_duplicate_classic_callback_cannot_dispatch_while_original_is_in_flight(self):
        entered = threading.Event()
        release = threading.Event()
        event = self.callback({"action": "refresh", "ticket": TICKET}, event_id="same")
        origin = dict(sender_id=bridge.OWNER, chat_type="group", chat_id=inbox_cards.INBOX_CHAT_ID)
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?, 'om_origin', ?, 'claimed')",
                (TICKET, json.dumps(origin)),
            )
            self.db.execute("INSERT INTO progress_cards(ticket,mode,card) VALUES (?, 'card', ?)", (TICKET, MID))
            self.db.execute(
                "INSERT INTO progress_posts(ticket,kind,body,reserved,mid) VALUES (?, 'card', '', 0, ?)", (TICKET, MID)
            )

        def dispatch(*_):
            entered.set()
            self.assertTrue(release.wait(timeout=5))
            return True

        def first_click():
            with closing(bridge.open_bridge()) as db:
                return bridge.handle_card(db, event, 0)

        with patch.object(bridge, "dispatch_card", side_effect=dispatch) as route, ThreadPoolExecutor(1) as pool:
            first = pool.submit(first_click)
            try:
                self.assertTrue(entered.wait(timeout=5))
                self.assertFalse(bridge.handle_card(self.db, event, 0))
            finally:
                release.set()
            self.assertTrue(first.result(timeout=5))
        route.assert_called_once()
