import contextlib
import io
import json
import sqlite3
import tempfile
import time
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import bridge


GROUP = "oc_example"
TICKET = "a" * 48
EVENT = dict(
    type=bridge.EVENT,
    sender_type="user",
    sender_id=bridge.OWNER,
    chat_type="group",
    chat_id=GROUP,
    message_type="text",
    message_id="om_example",
    mentions=[{"id": bridge.BOT}],
    content="@Pika hello",
)
SEND_OK = json.dumps({"ok": True, "data": {"message_id": "om_sent"}}).encode()
SAMPLE = f"https://connector.orca.dev/hooks/{bridge.HOOK_ID}?key=fixture"
INBOX_GROUP = bridge.inbox_cards.INBOX_CHAT_ID


def setUpModule():
    stack = contextlib.ExitStack()
    unittest.addModuleCleanup(stack.close)
    private = Path(stack.enter_context(tempfile.TemporaryDirectory()))
    stack.enter_context(patch.object(bridge, "PRIVATE", private))
    stack.enter_context(patch.object(bridge, "_DEFAULT_PRIVATE", private))
    stack.enter_context(patch.object(bridge, "CONFIG", private / "bridge.json"))
    stack.enter_context(patch("sys.stdin", new_callable=io.StringIO))
    stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
    stack.enter_context(patch.dict(bridge.os.environ, {"HOME": str(private), "LARKSUITE_CLI_CONFIG_DIR": str(private)}))
    stack.enter_context(patch("socket.socket.connect", side_effect=OSError("offline test transport")))
    popen = subprocess.Popen

    def local_process(argv, *args, **kwargs):
        if argv[0] == "/usr/bin/jq":
            return popen(argv, *args, **kwargs)
        raise FileNotFoundError("offline test subprocess")

    stack.enter_context(patch.object(subprocess, "Popen", side_effect=local_process))
    nerve_db = private / "nerve_state.sqlite"
    open_nerve = bridge.inbox_cards.open_db
    stack.enter_context(patch.object(bridge.inbox_cards, "DEFAULT_DB", nerve_db))
    stack.enter_context(patch.object(bridge.inbox_cards, "LOOPS_DB", private / "open_loops.sqlite"))
    stack.enter_context(
        patch.object(bridge.inbox_cards, "open_db", side_effect=lambda path=nerve_db, **kw: open_nerve(path, **kw))
    )


def tearDownModule():
    """Apple Python 3.9 runs registered module cleanups only when this hook exists."""


class IdentityCacheTest(unittest.TestCase):
    def setUp(self):
        bridge.clear_identity_cache()
        self.addCleanup(bridge.clear_identity_cache)

    def test_success_is_cached_until_expiry_or_clear_and_scoped_to_profile(self):
        app = bridge.APP
        clock = 1000
        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock),
            patch.object(
                bridge.subprocess,
                "check_output",
                side_effect=lambda *args, **kwargs: json.dumps({"identity": "bot", "appId": bridge.APP}),
            ) as whoami,
        ):
            bridge.verify_identity()
            clock += bridge.IDENTITY_TTL - 1
            bridge.verify_identity()
            self.assertEqual(whoami.call_count, 1)
            clock += 1
            bridge.verify_identity()
            for attribute, value in (
                ("PRIVATE", Path("/fixture/other-profile")),
                ("APP", app + "_other"),
                ("BOT", "ou_other_bot"),
            ):
                with self.subTest(attribute=attribute), patch.object(bridge, attribute, value):
                    previous = whoami.call_count
                    bridge.verify_identity()
                    self.assertEqual(whoami.call_count, previous + 1)
            bridge.verify_identity()
            self.assertEqual(whoami.call_count, 5)
            bridge.clear_identity_cache()
            bridge.verify_identity()
            self.assertEqual(whoami.call_count, 6)
            self.assertIn("whoami", whoami.call_args.args[0])

    def test_failed_identity_checks_are_retried(self):
        valid = json.dumps({"identity": "bot", "appId": bridge.APP})
        with patch.object(
            bridge.subprocess,
            "check_output",
            side_effect=[OSError("unavailable"), json.dumps({"identity": "bot", "appId": "cli_wrong"}), valid],
        ) as whoami:
            with self.assertRaises(OSError):
                bridge.verify_identity()
            with self.assertRaisesRegex(ValueError, "身份不匹配"):
                bridge.verify_identity()
            bridge.verify_identity()
            bridge.verify_identity()
            self.assertEqual(whoami.call_count, 3)

    def test_expired_identity_refresh_is_async_and_network_grace_is_scoped(self):
        clock = [1000.0]
        key = (str(bridge.PRIVATE), bridge.APP, bridge.BOT)
        valid = json.dumps({"identity": "bot", "appId": bridge.APP})
        timed_out = subprocess.TimeoutExpired(["lark-cli", "whoami"], 5)
        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=[valid, timed_out, timed_out]) as whoami,
        ):
            bridge.verify_identity()
            clock[0] += bridge.IDENTITY_TTL
            with (
                patch.object(bridge, "_runtime_wake", threading.Event()),
                patch.object(bridge._identity_executor, "submit") as submit,
            ):
                bridge.verify_identity()
                bridge.verify_identity()
                submit.assert_called_once()
                self.assertEqual(whoami.call_count, 1)
                refresh, *args = submit.call_args.args
                refresh(*args, **submit.call_args.kwargs)
                bridge.verify_identity()
                self.assertEqual(whoami.call_count, 2)
                self.assertEqual(bridge._identity_verified_until[key], clock[0] + 60)
                with patch.object(bridge, "BOT", "ou_other_bot"), self.assertRaises(subprocess.TimeoutExpired):
                    bridge.verify_identity()

    def test_identity_grace_stops_after_thirty_minutes_and_success_resets_it(self):
        clock = [1000.0]
        valid = json.dumps({"identity": "bot", "appId": bridge.APP})
        timeout = subprocess.TimeoutExpired(["lark-cli", "whoami"], 5)
        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(
                bridge.feishu_direct, "cli_check_output", side_effect=[valid, timeout, timeout, valid, timeout]
            ) as whoami,
        ):
            bridge.verify_identity()
            limit = clock[0] + bridge.IDENTITY_TTL + bridge.IDENTITY_GRACE_SECONDS
            clock[0] = limit - 1
            bridge.verify_identity()
            clock[0] = limit
            with patch.object(bridge, "_runtime_wake", threading.Event()), self.assertRaises(subprocess.TimeoutExpired):
                bridge.verify_identity()
            bridge.verify_identity()
            clock[0] += bridge.IDENTITY_TTL
            bridge.verify_identity()
        self.assertEqual(whoami.call_count, 5)


class InboxBridgeTest(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        enter = stack.enter_context
        self.temp = enter(tempfile.TemporaryDirectory())
        self.private = Path(self.temp)
        self.db = enter(contextlib.closing(sqlite3.connect(":memory:")))
        self.db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
        self.inbox = bridge.inbox_cards
        self.open_nerve = self.inbox.open_db
        self.nerve_path = self.private / "nerve.sqlite"
        enter(patch.object(self.inbox, "open_db", side_effect=lambda: self.open_nerve(self.nerve_path)))
        enter(patch.object(self.inbox, "DEFAULT_DB", self.nerve_path))
        enter(patch.object(bridge, "PRIVATE", self.private))
        enter(patch.object(bridge, "verify_identity"))
        enter(patch.object(bridge, "quoted_message", return_value=None))
        enter(patch.object(bridge, "acknowledge"))
        enter(patch.object(bridge, "finish_typing"))
        enter(patch.object(bridge.subprocess, "Popen", side_effect=AssertionError("external process")))
        enter(patch.object(bridge.subprocess, "check_output", side_effect=AssertionError("external process")))
        self.patch = enter(patch.object(bridge.progress, "request", side_effect=self.feishu))
        self.classify = enter(
            patch.object(self.inbox, "classify_card_comment", return_value={"decision": "escalate_to_orca"})
        )
        self.refresh = enter(patch.object(self.inbox, "_brain_messages", return_value=[{"text": "新增对话"}]))
        self.dispatch = enter(patch.object(bridge, "hand_to_chat"))
        enter(patch.object(bridge.windows, "materialize", side_effect=self.materialize))
        enter(patch.object(bridge, "apply_saved_preference"))
        enter(patch.object(bridge.model_switch, "_classify_switch_intent", return_value=None))
        self.now = time.time_ns() // 1_000_000
        self.cfg = {"group": bridge.JOINED, "owner_dm": True}

    def materialize(self, db, marker):
        session = "fixture-session"
        with db:
            db.execute("UPDATE rooms SET session=? WHERE marker=?", (session, marker))
        return session

    @staticmethod
    def feishu(argv, env, **kwargs):
        if "+messages-reply" in argv:
            return {"message_id": "om_reply", "thread_id": "omt_card"}
        if "+messages-send" in argv:
            return {"message_id": "om_sent"}
        if "patch" in argv:
            return {}
        raise AssertionError("unexpected Feishu route")

    def card(self, **entry):
        with contextlib.closing(self.inbox.open_db()) as ndb:
            (card_id,) = self.inbox.ingest_events(
                ndb,
                [
                    dict(
                        kind="deadline_reminder",
                        project_id="sample",
                        deadline="2026-12-08",
                        summary="查备料进度",
                        message_id="om_original",
                        **entry,
                    )
                ],
                llm_fn=lambda *args, **kwargs: "原摘要",
            )
            with ndb:
                ndb.execute("UPDATE inbox_cards SET status='active',message_id='om_card' WHERE card_id=?", (card_id,))
            return self.inbox.get_card_by_message(ndb, card_id)

    def stored(self):
        with contextlib.closing(self.inbox.open_db()) as ndb:
            return self.inbox.get_card_by_message(ndb, "om_card")

    def click(self, card, action, **changes):
        value = dict(type="inbox_card", card_id=card["card_id"], action=action, nonce=card["nonce"])
        value.update(changes.pop("value", {}))
        event = dict(
            type="card.action.trigger",
            host="im_message",
            action_tag="button",
            timestamp=str(self.now),
            event_id="clickid",
            chat_id=INBOX_GROUP,
            operator_id=bridge.OWNER,
            message_id="om_card",
            action_value=value,
        )
        return bridge.handle_card(self.db, {**event, **changes}, self.now)

    def comment(self, text, **changes):
        event = {
            **EVENT,
            "content": text,
            "chat_id": INBOX_GROUP,
            "mentions": [],
            "message_id": "om_comment",
            "root_id": "om_card",
            "reply_to": "om_card",
            "create_time": str(self.now),
            **changes,
        }
        return bridge.record_live(self.db, event, bridge.JOINED, self.now - 1, staging=True)

    def test_inbox_accepts_only_owner_even_after_topic_activation(self):
        self.assertTrue(self.comment("追问卡片"))
        for sender in ("ou_guest", bridge.DELEGATE):
            self.assertFalse(
                self.comment("追问卡片", sender_id=sender, message_id="om_guest", mentions=[{"id": bridge.BOT}])
            )
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone(), (1,))
        self.assertIn(INBOX_GROUP, bridge.subscribe_filter(self.now, False))

    def test_invalid_callbacks_never_patch_or_mutate(self):
        card = self.card()
        for bad in (
            dict(operator_id=bridge.DELEGATE),
            dict(chat_id=GROUP),
            dict(message_id="om_other"),
            dict(value={"nonce": "stale"}),
            dict(value={"card_id": "om_card"}),
        ):
            with self.subTest(bad=bad):
                self.assertFalse(self.click(card, "dismiss", **bad))
        self.assertEqual(self.stored(), card)
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone(), (0,))
        self.patch.assert_not_called()

    def test_dismiss_updates_original_card_without_dispatch(self):
        card = self.card()
        self.assertFalse(self.click(card, "dismiss"))
        self.assertEqual(self.stored()["status"], "dismissed")
        argv = self.patch.call_args.args[0]
        self.assertEqual(argv[2:6], ["messages", "patch", "--message-id", "om_card"])
        payload = json.loads(json.loads(argv[argv.index("--data") + 1])["content"])
        self.assertEqual(payload["header"]["template"], "grey")
        self.assertEqual(payload["header"]["title"]["content"], "已忽略")
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone(), (0,))

    def test_snooze_sets_two_hour_deadline_and_updates_original_card(self):
        card = self.card()
        with patch.object(bridge.time, "time", return_value=self.now / 1000):
            self.assertFalse(self.click(card, "snooze"))
        row = self.stored()
        self.assertEqual((row["status"], row["snooze_until"]), ("snoozed", self.now // 1000 + 7200))
        argv = self.patch.call_args.args[0]
        payload = json.loads(json.loads(argv[argv.index("--data") + 1])["content"])
        self.assertEqual(payload["header"]["title"]["content"], "已暂缓 2 小时")
        self.assertFalse(self.click(card, "takeover"))

    def test_button_takeover_queues_once_and_wakes_delivery(self):
        card = self.card()
        self.assertTrue(self.click(card, "takeover"))
        self.assertFalse(self.click(card, "takeover"))
        self.assertEqual(self.stored()["status"], "handed_off")
        ticket, mid, raw = self.db.execute("SELECT ticket,mid,event FROM inbox").fetchone()
        self.assertRegex(mid, r"^om_[a-zA-Z0-9]+$")
        event = json.loads(raw)
        self.assertEqual((event["root_id"], event["reply_to"], event["_verified_topic"]), ("om_card",) * 3)
        self.assertIn("新增对话", event["content"])
        bridge.deliver(self.db, self.cfg)
        self.dispatch.assert_called_once()
        self.assertEqual(self.dispatch.call_args.args[1], ticket)
        with self.db:
            bridge.progress.prepare(self.db, ticket, [("card", "task progress")])
            bridge.progress.post(self.db, ticket, event, "card", bridge.lark, bridge.environment())
        argv = self.patch.call_args.args[0]
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_card")
        self.assertIn("--reply-in-thread", argv)
        with (
            patch.object(bridge, "config", return_value=self.cfg),
            patch.object(bridge, "remember_thread"),
            patch("sys.stdin", io.StringIO("完成")),
        ):
            with self.assertRaisesRegex(ValueError, "原卡片话题"):
                bridge.act(self.db, ticket, True, destination="group-result")
            sys.stdin.seek(0)
            bridge.act(self.db, ticket, True)
        argv = self.patch.call_args.args[0]
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_card")
        self.assertIn("--reply-in-thread", argv)

    def test_native_takeover_posts_first_card_to_real_root_after_ack(self):
        card = self.card()
        with contextlib.closing(self.inbox.open_db()) as ndb, ndb:
            ndb.execute(
                "UPDATE inbox_cards SET title=? WHERE card_id=?",
                ("⚠️ 待处理 · 修复 lark-brain docs 同步滞后", card["card_id"]),
            )
        event = dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            timestamp=str(self.now),
            chat_id=INBOX_GROUP,
            operator_id=bridge.OWNER,
            message_id="om_card",
            action_value=dict(
                action="takeover", card_id=card["card_id"], nonce=card["nonce"], revision=card["revision"]
            ),
        )
        callbacks = []
        wake = threading.Event()
        with (
            patch.object(bridge, "_progress_wake", threading.Event()) as progress_wake,
            patch.object(bridge._callbacks, "submit", side_effect=lambda callback, *args: callback(*args)),
        ):
            response = bridge.receive_card(self.db, event, self.now, wake, native=True, after_response=callbacks.append)
            self.assertIn("card", response)
            self.refresh.assert_not_called()
            self.patch.assert_not_called()
            self.assertFalse(wake.is_set())
            (callback,) = callbacks
            callback()
            self.assertTrue(wake.is_set() and progress_wake.is_set())
        with contextlib.closing(bridge.open_bridge()) as db:
            bridge.deliver(db, self.cfg)
            (ticket,) = db.execute("SELECT ticket FROM inbox WHERE state='claimed'").fetchone()
            db.execute("UPDATE work SET created=created-20000 WHERE ticket=?", (ticket,))
            with (
                patch.object(bridge, "config", return_value=self.cfg),
                patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda text, fallback: fallback),
            ):
                bridge.automatic_first_cards(db)
            mid, title, summary = db.execute(
                "SELECT card,task_title,task_summary FROM progress_cards WHERE ticket=?", (ticket,)
            ).fetchone()
            self.assertEqual(mid, "om_reply")
            self.assertTrue(title.startswith("修复 lark"))
            self.assertEqual(summary, "修复 lark-brain docs 同步滞后")
        argv = self.patch.call_args.args[0]
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_card")
        self.assertIn("--reply-in-thread", argv)

    def test_button_takeover_rejects_an_external_group_before_progress_card_exists(self):
        self.assertTrue(self.click(self.card(), "takeover"))
        bridge.deliver(self.db, self.cfg)
        (ticket,) = self.db.execute("SELECT ticket FROM inbox").fetchone()
        self.assertIsNone(
            self.db.execute("SELECT 1 FROM progress_posts WHERE ticket=? AND kind='card'", (ticket,)).fetchone()
        )
        self.patch.reset_mock()
        with patch.object(bridge, "config", return_value=self.cfg), patch.object(bridge, "remember_thread"):
            with self.assertRaisesRegex(ValueError, "原卡片话题"):
                bridge.act(
                    self.db, ticket, True, destination="group-result", target_group="oc_other", target_name="Other"
                )
            self.patch.assert_not_called()
            with patch("sys.stdin", io.StringIO("完成")):
                bridge.act(self.db, ticket, True)
        argv = self.patch.call_args.args[0]
        self.assertIn("+messages-reply", argv)
        self.assertIn("--reply-in-thread", argv)
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_card")

    def test_button_takeover_recovers_after_bridge_enqueue_failure(self):
        card = self.card()
        with patch.object(bridge, "queue_inbox_takeover", side_effect=sqlite3.OperationalError("locked")):
            with self.assertRaises(sqlite3.OperationalError):
                self.click(card, "takeover")
        self.assertEqual(self.stored()["status"], "handed_off")
        bridge.recover_inbox_takeovers(self.db)
        bridge.recover_inbox_takeovers(self.db)
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone(), (1,))

    def test_comment_recovery_uses_original_ticket_before_and_after_commit(self):
        self.card()
        self.assertTrue(self.comment("查下同步任务"))
        ticket, raw = self.db.execute("SELECT ticket,event FROM inbox WHERE mid='om_comment'").fetchone()
        with contextlib.closing(self.inbox.open_db()) as ndb:
            context = self.inbox.build_takeover_context(
                ndb,
                self.stored()["card_id"],
                trigger_comment="查下同步任务",
                request_id="comment:om_comment",
                lark_runner=bridge.inbox_lark,
            )
        with patch.object(self.inbox, "finish_takeover", side_effect=OSError("process interrupted")):
            with self.assertRaises(OSError):
                bridge.recover_inbox_takeovers(self.db)
        recovered, state = self.db.execute("SELECT event,state FROM inbox WHERE ticket=?", (ticket,)).fetchone()
        self.assertNotEqual(recovered, raw)
        self.assertIn(state, ("intake", "queued"))
        self.assertEqual(json.loads(recovered)["_progress_reply_to"], "om_card")
        bridge.recover_inbox_takeovers(self.db)
        bridge.deliver(self.db, self.cfg)
        with contextlib.closing(self.inbox.open_db()) as ndb, ndb:
            ndb.execute("INSERT INTO inbox_takeovers VALUES (?,?)", ("comment:om_comment", json.dumps(context)))
        bridge.recover_inbox_takeovers(self.db)
        bridge.deliver(self.db, self.cfg)
        self.dispatch.assert_called_once()
        self.assertEqual(
            self.db.execute("SELECT ticket,mid,state FROM inbox").fetchall(), [(ticket, "om_comment", "claimed")]
        )
        self.db.execute("UPDATE work SET created=created-20000 WHERE ticket=?", (ticket,))
        self.patch.reset_mock()
        with (
            patch.object(bridge, "config", return_value=self.cfg),
            patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda text, fallback: fallback),
        ):
            bridge.automatic_first_cards(self.db)
            bridge.automatic_first_cards(self.db)
        self.patch.assert_called_once()
        argv = self.patch.call_args.args[0]
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_card")

    def test_native_unresolved_draft_is_handed_off_once_after_ack(self):
        card = self.card(card_kind="send_draft", target_kind="feishu_dm", draft_text="请核对")
        event = dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            timestamp=str(self.now),
            chat_id=INBOX_GROUP,
            operator_id=bridge.OWNER,
            message_id="om_card",
            action_value=dict(
                action="send_draft", card_id=card["card_id"], nonce=card["nonce"], revision=card["revision"]
            ),
        )
        callbacks = []
        wake = threading.Event()
        with (
            patch.object(bridge._callbacks, "submit", side_effect=lambda callback: callback()),
            patch.object(bridge.approval_cards, "_execute") as send,
        ):
            response = bridge.receive_card(self.db, event, self.now, wake, native=True, after_response=callbacks.append)
            self.assertIn("card", response)
            self.assertEqual(self.stored()["status"], "sending")
            self.refresh.assert_not_called()
            self.patch.assert_not_called()
            (callback,) = callbacks
            callback()
            callback()
            send.assert_not_called()
        self.assertTrue(wake.is_set())
        row = self.stored()
        self.assertEqual(row["status"], "handed_off")
        self.assertIn(bridge.INBOX_SEND_HANDOFF_NOTE, json.dumps(self.inbox.build_card(row), ensure_ascii=False))
        with contextlib.closing(bridge.open_bridge()) as db:
            bridge.recover_inbox_takeovers(db)
            bridge.deliver(db, self.cfg)
            (raw,) = db.execute("SELECT event FROM inbox").fetchone()
        self.assertIn(bridge.INBOX_SEND_HANDOFF, json.loads(raw)["content"])
        self.dispatch.assert_called_once()

    def test_native_edited_draft_fallback_recovers_and_dispatches_latest_approved_text(self):
        original_text = "旧稿，请核对"
        edited_text = " 最新正文，请周三前核对。\n谢谢！ "
        card = self.card(card_kind="send_draft", target_kind="feishu_dm", draft_text=original_text)
        with contextlib.closing(self.inbox.open_db()) as ndb:
            editing = self.inbox.set_draft_editing(
                ndb,
                card["card_id"],
                lambda nonce, revision: bridge.control_cards.build_editable_draft_card(
                    card["card_id"],
                    "发送目标待确认",
                    card["summary"],
                    original_text,
                    nonce=nonce,
                    revision=revision,
                    editing=True,
                ),
                expected_nonce=card["nonce"],
                expected_revision=card["revision"],
            )
        event = dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            timestamp=str(self.now),
            chat_id=INBOX_GROUP,
            operator_id=bridge.OWNER,
            message_id="om_card",
            action_name=bridge.control_cards.draft_submit_name(card["card_id"], editing["nonce"], editing["revision"]),
            form_value={"draft_text": edited_text},
        )
        callbacks = []
        wake = threading.Event()
        with (
            patch.object(bridge._callbacks, "submit", side_effect=lambda callback: callback()),
            patch.object(bridge.approval_cards, "_execute") as send,
            patch.object(bridge, "queue_inbox_takeover", side_effect=sqlite3.OperationalError("locked")) as queue,
        ):
            response = bridge.receive_card(self.db, event, self.now, wake, native=True, after_response=callbacks.append)
            self.assertIn("card", response)
            self.assertEqual(self.stored()["status"], "sending")
            queue.assert_not_called()
            self.refresh.assert_not_called()
            self.patch.assert_not_called()
            (callback,) = callbacks
            callback()
            queue.assert_called_once()
            send.assert_not_called()

        with contextlib.closing(self.inbox.open_db()) as ndb:
            ((_, context),) = self.inbox.pending_takeovers(ndb)
            self.assertEqual(context["approved_draft_text"], edited_text)
        with contextlib.closing(bridge.open_bridge()) as db:
            bridge.recover_inbox_takeovers(db)
            bridge.recover_inbox_takeovers(db)
            bridge.deliver(db, self.cfg)
            (raw,) = db.execute("SELECT event FROM inbox").fetchone()
        self.dispatch.assert_called_once()
        payload = json.loads(self.dispatch.call_args.args[-1].splitlines()[-1])
        for content in (json.loads(raw)["content"], payload["content"]):
            evidence = json.loads(content[content.index("\n{") :])
            self.assertEqual(evidence["主人最新核准正文"], edited_text)
            self.assertIn("以「主人最新核准正文」字段的完整内容为准发出", content)

    def test_light_reply_patches_and_replies_in_thread_once_without_orca(self):
        self.card()
        self.classify.return_value = dict(decision="light_discuss", reply="还缺一张图", updated_summary="补一张图")
        self.assertTrue(self.comment("差什么？", root_id=""))
        bridge.deliver(self.db, self.cfg)
        bridge.deliver(self.db, self.cfg)
        self.assertEqual(self.stored()["summary"], "补一张图")
        self.assertEqual(len(json.loads(self.stored()["comments_json"])), 1)
        self.assertEqual(self.db.execute("SELECT state FROM inbox").fetchone(), ("done",))
        self.assertEqual(self.patch.call_count, 2)
        argv = self.patch.call_args.args[0]
        self.assertIn("--reply-in-thread", argv)
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_comment")
        self.assertEqual(len(argv[argv.index("--idempotency-key") + 1]), 48)
        self.dispatch.assert_not_called()
        bridge.finish_typing.assert_called_once()

    def test_escalated_snoozed_comment_dispatches_with_context_then_continues_normally(self):
        card = self.card()
        self.click(card, "snooze")
        self.assertTrue(self.comment("帮我查原话"))
        bridge.deliver(self.db, self.cfg)
        self.assertEqual(self.stored()["status"], "handed_off")
        self.refresh.assert_called_once()
        self.dispatch.assert_called_once()
        raw = self.db.execute("SELECT event FROM inbox WHERE mid='om_comment'").fetchone()[0]
        text = json.loads(raw)["content"]
        for fragment in ("帮我查原话", "原摘要", "新增对话", "om_original"):
            self.assertIn(fragment, text)
        self.assertTrue(self.comment("还有一个问题？", message_id="om_follow"))
        with (
            patch.object(bridge.triage, "classify", return_value={"decision": "reply"}) as triage,
            patch.object(bridge, "link_supplement", return_value=False),
        ):
            bridge.deliver(self.db, self.cfg)
        triage.assert_called_once()
        self.classify.assert_called_once()
        self.assertEqual(self.dispatch.call_count, 2)

    def test_claimed_inbox_comment_uses_real_card_anchor_for_automatic_first_card(self):
        self.card()
        self.assertTrue(self.comment("查下同步任务", root_id=""))
        bridge.deliver(self.db, self.cfg)
        (ticket,) = self.db.execute("SELECT ticket FROM inbox WHERE state='claimed'").fetchone()
        self.db.execute("UPDATE work SET created=created-20000 WHERE ticket=?", (ticket,))
        with (
            patch.object(bridge, "config", return_value=self.cfg),
            patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda text, fallback: fallback),
        ):
            bridge.automatic_first_cards(self.db)
        argv = self.patch.call_args.args[0]
        self.assertEqual(argv[argv.index("--message-id") + 1], "om_card")
        self.assertIn("--reply-in-thread", argv)

    def test_switch_comment_reaches_model_switch_with_original_command(self):
        self.card()
        text = "切到 Hydrogen，继续核对材料"
        target = bridge.model_switch.parse_switch_request(text, sender_id=bridge.OWNER, allow_llm=False)
        self.assertIsNotNone(target)
        self.assertTrue(self.comment(text))
        with patch.object(
            bridge.model_switch,
            "switch_task_model",
            return_value={"status": "switched", "session_id": "fixture-session"},
        ) as switch:
            bridge.deliver(self.db, self.cfg)
        self.classify.assert_not_called()
        self.assertEqual(self.stored()["status"], "handed_off")
        target_seen = switch.call_args.kwargs["target"]
        self.assertEqual(target_seen["model"], target["model"])
        self.assertTrue(target_seen["remainder"].startswith(target["remainder"]))
        self.assertIn("新增对话", target_seen["remainder"])
        self.dispatch.assert_called_once()

    def test_inbox_switch_passes_owner_authorization_after_serialization(self):
        self.card()
        self.assertTrue(self.comment("换 Neon"))
        with patch.object(
            bridge.model_switch,
            "apply_session_switch",
            return_value={"status": "switched", "session_id": "fixture-session"},
        ) as apply:
            bridge.deliver(self.db, self.cfg)
        apply.assert_called_once()
        target = apply.call_args.args[1]
        self.assertFalse(target["pure_switch"])
        self.assertEqual(target["model"], "gemini-4-neon")
        self.assertIn("新增对话", target["remainder"])
        (stored,) = self.db.execute("SELECT result FROM switch_requests").fetchone()
        self.assertEqual(json.loads(stored)["status"], "switched")
        self.dispatch.assert_called_once()

    def test_none_switch_result_keeps_inbox_comment_evidence_for_dispatch(self):
        self.card()
        self.assertTrue(self.comment("换 Neon，核对材料"))
        with patch.object(bridge.model_switch, "switch_task_model", return_value=None):
            bridge.deliver(self.db, self.cfg)
        (result,) = self.db.execute("SELECT result FROM switch_requests").fetchone()
        self.assertEqual(json.loads(result)["status"], "unavailable")
        event, state = self.db.execute("SELECT event,state FROM inbox").fetchone()
        self.assertEqual(state, "claimed")
        self.assertIn("核对材料", json.loads(event)["content"])
        self.assertIn("新增对话", json.loads(event)["content"])
        self.dispatch.assert_called_once()

    def test_delivery_rolls_back_bad_tickets_and_continues_in_order(self):
        for mid in ("om_error1", "om_error2", "om_error3", "om_good"):
            self.assertTrue(self.comment("查材料", message_id=mid, _inbox_handoff=True))
        with self.db:
            self.db.execute("UPDATE inbox SET event='[' WHERE mid='om_error1'")

        def serve(db, ticket, event, loc):
            if event["message_id"] in ("om_error2", "om_error3"):
                db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (ticket,))
                if event["message_id"] == "om_error2":
                    raise TypeError("invalid payload")
                raise AttributeError("missing attribute")
            return False

        errors = io.StringIO()
        with patch.object(bridge, "serve_inbox_comment", side_effect=serve), contextlib.redirect_stderr(errors):
            bridge.deliver(self.db, self.cfg)
        self.assertEqual(
            self.db.execute("SELECT mid,state FROM inbox ORDER BY rowid").fetchall(),
            [("om_error1", "intake"), ("om_error2", "intake"), ("om_error3", "intake"), ("om_good", "claimed")],
        )
        for error in ("JSONDecodeError", "TypeError", "AttributeError"):
            self.assertIn(error, errors.getvalue())
        self.dispatch.assert_called_once()

    def test_delivery_queries_preserve_legacy_order_payloads_and_indexes(self):
        bridge.preclaim_schema(self.db)
        bridge.sent_schema(self.db)
        fixtures = [
            ("claimed", 0),
            ("done", 0),
            ("queued", 1),
            ("claimed", 1),
            ("intake", None),
            ("queued", 0),
            ("claimed", None),
        ]
        with self.db:
            for number, (state, delivered) in enumerate(fixtures):
                ticket = str(number) * 48
                self.db.execute(
                    "INSERT INTO inbox VALUES (?,?,?,?)",
                    (ticket, f"om_{number}", json.dumps({"number": number}), state),
                )
                if delivered is not None:
                    self.db.execute(
                        "INSERT INTO preclaim_dispatch VALUES (?,?,?,0)", (ticket, f"payload{number}", delivered)
                    )
        legacy = self.db.execute("""SELECT i.ticket,i.event,i.state,p.payload FROM inbox i
            LEFT JOIN preclaim_dispatch p USING(ticket)
            WHERE i.state IN ('intake','queued') OR (i.state='claimed' AND p.delivered=0)
            ORDER BY i.rowid""").fetchall()
        seen = []

        def capture_delivery(cursor, row):
            if tuple(column[0] for column in cursor.description) == ("ticket", "event", "state", "payload"):
                seen.append(row)
            return row

        self.db.row_factory = capture_delivery
        trace = []
        self.db.set_trace_callback(trace.append)
        with patch.object(bridge, "accepts", return_value=False) as accepts:
            bridge.deliver(self.db, self.cfg)
        self.db.set_trace_callback(None)
        self.assertEqual(seen, legacy)
        self.assertEqual(accepts.call_count, 4)
        delivery_query = next(sql for sql in trace if "UNION ALL" in sql)
        plan = [row[3] for row in self.db.execute("EXPLAIN QUERY PLAN " + delivery_query)]
        self.assertTrue(any("inbox_state" in detail for detail in plan), plan)
        self.assertTrue(any("preclaim_pending" in detail for detail in plan), plan)
        owner_reply = self.db.execute(
            """EXPLAIN QUERY PLAN SELECT 1 FROM sent_messages
            WHERE ticket=? AND destination='owner-reply' AND chat_id=?""",
            (TICKET, bridge.OWNER_DM_CHAT),
        )
        self.assertTrue(any("sent_owner_reply" in row[3] for row in owner_reply))

    def test_complete_draft_sends_once_through_approval_and_marks_sent(self):
        card = self.card(
            card_kind="send_draft", target_kind="feishu_dm", target_id="ou_recipient", draft_text="已备齐材料。"
        )
        self.assertFalse(self.click(card, "send_draft"))
        self.assertFalse(self.click(card, "send_draft"))
        sends = [call.args[0] for call in self.patch.call_args_list if "+messages-send" in call.args[0]]
        self.assertEqual(len(sends), 1)
        self.assertIn("ou_recipient", sends[0])
        self.assertIn("--text=已备齐材料。", sends[0])
        self.assertEqual(self.stored()["status"], "sent")

    def test_linked_proposal_uses_approval_execution(self):
        patrol = bridge.approval_cards.patrol
        with contextlib.closing(patrol.open_db(self.private / "patrol_state.sqlite")) as pdb:
            proposal = patrol.register_proposal(
                pdb, title="同步材料", draft_text="已备齐材料。", target_kind="feishu_group", target_id=GROUP
            )
        card = self.card(card_kind="send_draft", proposal_id=proposal["proposal_id"])
        self.assertFalse(self.click(card, "send_draft"))
        self.assertEqual(self.stored()["status"], "sent")
        with contextlib.closing(patrol.open_db(self.private / "patrol_state.sqlite")) as pdb:
            self.assertEqual(patrol.get_proposal(pdb, proposal["proposal_id"])["status"], "executed")

    def test_draft_targeting_inbox_falls_back_to_takeover_without_sending(self):
        card = self.card(card_kind="send_draft", target_kind="feishu_group", target_id=INBOX_GROUP, draft_text="草稿")
        self.assertTrue(self.click(card, "send_draft"))
        self.assertEqual(self.stored()["status"], "handed_off")
        self.assertIn(
            "核对完整草稿和唯一目标", json.loads(self.db.execute("SELECT event FROM inbox").fetchone()[0])["content"]
        )
        self.assertFalse(any("+messages-send" in call.args[0] for call in self.patch.call_args_list))


class BridgeTest(unittest.TestCase):
    def test_sqlite_retry_rolls_back_and_backs_off(self):
        db = Mock()
        sleep = Mock()
        locked = sqlite3.OperationalError("database is locked")
        busy = sqlite3.OperationalError("SQLITE_BUSY")
        attempts = Mock(side_effect=[locked, busy, "done"])
        self.assertEqual(bridge.run_with_sqlite_retry(attempts, db=db, sleep_fn=sleep), "done")
        self.assertEqual(db.rollback.call_count, 2)
        self.assertEqual([call.args for call in sleep.call_args_list], [(0.15,), (0.30,)])
        for error, retries in ((locked, 0), (sqlite3.OperationalError("no such table"), 4)):
            with self.subTest(error=str(error)), self.assertRaises(sqlite3.OperationalError) as raised:
                bridge.run_with_sqlite_retry(Mock(side_effect=error), retries=retries, sleep_fn=sleep)
            self.assertIs(raised.exception, error)
        self.assertEqual(sleep.call_count, 2)

    def test_post_card_prefers_direct_and_falls_back_with_same_key(self):
        client = Mock()
        client.reply_message.return_value = {"message_id": "om_card", "thread_id": "omt_topic"}
        payload = {"header": {"title": "任务进展"}}
        with patch.object(bridge.progress, "request", return_value={"message_id": "om_cli"}) as cli:
            self.assertEqual(bridge.post_card(EVENT, payload, "key", direct_client=client), ("om_card", "omt_topic"))
            client.reply_message.assert_called_once_with(
                EVENT["message_id"],
                msg_type="interactive",
                content_json=payload,
                reply_in_thread=True,
                uuid="key",
                timeout=12.0,
            )
            cli.assert_not_called()
            client.reply_message.side_effect = bridge.feishu_direct.DirectUnavailable()
            self.assertEqual(bridge.post_card(EVENT, payload, "key", direct_client=client), ("om_cli", None))
            args = cli.call_args.args[0]
            self.assertEqual(args[args.index("--idempotency-key") + 1], "key")
            self.assertEqual(json.loads(args[args.index("--content") + 1]), payload)
            self.assertIn("--reply-in-thread", args)
            self.assertEqual(cli.call_args.kwargs["timeout"], 15)
            client.reply_message.side_effect = bridge.feishu_direct.DirectRejected("code=230011")
            with self.assertRaises(bridge.progress.Rejected):
                bridge.post_card(EVENT, payload, "key", direct_client=client)
            cli.assert_called_once()

    def test_directed_elsewhere_skips_only_pika_mentions_and_inline_code(self):
        mentions = [{"id": bridge.BOT, "key": "@_user_1"}, {"id": bridge.DELEGATE, "key": "@_user_10"}]
        self.assertFalse(bridge.looks_directed_elsewhere("@ PiKa 小飞机是怎么贴的？"))
        self.assertFalse(bridge.looks_directed_elsewhere("@_user_1 `@小王` 怎么贴？", mentions))
        self.assertTrue(bridge.looks_directed_elsewhere("@_user_1 @_user_10 怎么贴？", mentions))
        self.assertTrue(bridge.looks_directed_elsewhere("@_user_10 怎么贴？", mentions))
        self.assertTrue(bridge.looks_directed_elsewhere("@Pika.other 怎么贴？"))

    def test_slash_aliases_are_owner_only_at_intake_and_dispatch(self):
        now = time.time_ns() // 1_000_000
        delegate = dict(EVENT, sender_id=bridge.DELEGATE, create_time=str(now))
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            for text in ("/panel", "/help", "/catchup", "/m on", "/r hi", "/hy lo 跑测试", "/onxh 继续"):
                event = dict(delegate, content="@Pika " + text)
                self.assertFalse(bridge.record_live(db, event, GROUP, now - 1))
                self.assertTrue(bridge.serve_shortcut(db, TICKET, event))
            event = dict(delegate, content="@Pika /Users/demo/guide")
            self.assertTrue(bridge.record_live(db, event, GROUP, now - 1))
            self.assertFalse(bridge.serve_shortcut(db, TICKET, event))
            owner = dict(EVENT, content="@Pika /on hi 跑测试")
            self.assertFalse(bridge.serve_shortcut(db, TICKET, owner))
            self.assertEqual(owner["content"], "跑测试")
            self.assertEqual(owner["_inline_switch"]["model"], "gemini-pro-orchestrator-neon")
            self.assertEqual(owner["_inline_switch"]["effort"], "high")
            self.assertEqual(owner["_inline_switch"]["scope"], "task")

    def test_work_packet_missing_failing_and_blocked_lookups_degrade(self):
        real_import = __import__

        def missing(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "workspace_atlas" or (name == "tools" and "workspace_atlas" in fromlist):
                raise ModuleNotFoundError("workspace_atlas missing", name="workspace_atlas")
            return real_import(name, globals, locals, fromlist, level)

        # Complete the immediate failures while their import fixtures are installed.
        with patch.object(threading.Thread, "start", threading.Thread.run):
            with patch("builtins.__import__", side_effect=missing):
                self.assertIsNone(bridge.resolve_work_packet(EVENT))
            lookup = Mock(side_effect=OSError("index busy"))
            with patch.dict(sys.modules, workspace_atlas=SimpleNamespace(resolve_work_packet=lookup)):
                self.assertIsNone(bridge.resolve_work_packet(EVENT))
                self.assertIsNone(bridge.resolve_work_packet(dict(EVENT, sender_id=bridge.DELEGATE)))
        lookup.assert_called_once()

        started, release = threading.Event(), threading.Event()

        def blocked_lookup(*args, **kwargs):
            started.set()
            release.wait(10)

        lookup = Mock(side_effect=blocked_lookup)
        with (
            patch.dict(sys.modules, workspace_atlas=SimpleNamespace(resolve_work_packet=lookup)),
            patch.object(bridge, "_WORK_PACKET_SLOT", threading.BoundedSemaphore(1)),
            patch.object(bridge.queue.Queue, "get", side_effect=bridge.queue.Empty) as wait_for_result,
        ):
            try:
                self.assertIsNone(bridge.resolve_work_packet(EVENT))
                self.assertTrue(started.wait(5))
                self.assertIsNone(bridge.resolve_work_packet(EVENT))
                wait_for_result.assert_called_once()
                timeout = wait_for_result.call_args.kwargs["timeout"]
                self.assertGreater(timeout, 0)
                self.assertLessEqual(timeout, 0.15)
                lookup.assert_called_once()
            finally:
                release.set()

    def test_topics_shortcut_lists_bound_dm_windows_without_dispatch(self):
        stamp = time.time_ns() // 1_000_000
        event = dict(
            EVENT, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, mentions=[], create_time=str(stamp), content="/topics"
        )
        with (
            contextlib.closing(sqlite3.connect(":memory:")) as db,
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "finish_typing"),
            patch.object(bridge.fastpath, "_session_model", return_value="Gemini 4 Hydrogen"),
            patch.object(bridge.progress, "request", return_value={"message_id": "om_topics"}) as send,
            patch.object(bridge, "hand_to_chat") as dispatch,
        ):
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            bridge.windows.schema(db)
            with db:
                db.execute(
                    "INSERT INTO inbox VALUES (?,?,?,'queued')", (TICKET, event["message_id"], json.dumps(event))
                )
                db.execute(
                    "INSERT INTO rooms VALUES (?,?,?,?,?)",
                    ("topic1", "p2p/" + bridge.OWNER_DM_CHAT, stamp, "topic-session", "论文修改"),
                )
            bridge.deliver(db, {"group": GROUP, "owner_dm": True})
            self.assertEqual(db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("done",))
            body = db.execute("SELECT body FROM progress_posts WHERE kind='instant'").fetchone()[0]
            self.assertIn("论文修改", body)
            self.assertIn("Gemini 4 Hydrogen", body)
            send.assert_called_once()
            dispatch.assert_not_called()

    def test_unactivated_group_and_team_topics_reject_members_without_side_effects(self):
        now = time.time_ns() // 1_000_000
        member = dict(EVENT, sender_id="ou_member", create_time=str(now))
        comment = dict(member, root_id="om_team", thread_id="omt_team")
        auto_group = "oc_testcommand"
        with contextlib.closing(sqlite3.connect(":memory:")) as db, patch("subprocess.check_output") as lark:
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            for event in (
                member,
                comment,
                dict(comment, mentions=[]),
                dict(comment, _verified_topic="om_team", _feng_topic="om_team", _active_topic=True),
                dict(comment, chat_id=auto_group),
                dict(comment, sender_id=bridge.OWNER, mentions=[]),
                dict(comment, sender_id=bridge.DELEGATE, mentions=[{"name": "Pika"}]),
            ):
                with self.subTest(event=event):
                    self.assertFalse(bridge.record_live(db, event, bridge.JOINED, now - 1, staging=True))
            for table in ("inbox", "active_topics", "work"):
                self.assertEqual(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)
            lark.assert_not_called()

    def test_owner_and_delegate_activate_topics_for_public_member_replies(self):
        now = time.time_ns() // 1_000_000
        for sender, chat, mentions in (
            (bridge.OWNER, GROUP, EVENT["mentions"]),
            (bridge.DELEGATE, GROUP, EVENT["mentions"]),
        ):
            with self.subTest(sender=sender, chat=chat), contextlib.closing(sqlite3.connect(":memory:")) as db:
                db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
                activation = dict(
                    EVENT,
                    sender_id=sender,
                    chat_id=chat,
                    create_time=str(now),
                    root_id="om_team",
                    thread_id="omt_team",
                    mentions=mentions,
                )
                self.assertTrue(bridge.record_live(db, activation, bridge.JOINED, now - 1))
                aliases = {(chat, "om_team"), (chat, "omt_team"), (chat, EVENT["message_id"])}
                self.assertEqual(set(db.execute("SELECT chat,alias FROM active_topics")), aliases)
                comment = dict(
                    activation, sender_id="ou_member", message_id="om_comment", mentions=[], content="请问进度？"
                )
                self.assertFalse(bridge.record_live(db, dict(comment, chat_id="oc_other"), bridge.JOINED, now - 1))
                with patch("subprocess.check_output") as lark:
                    self.assertTrue(bridge.record_live(db, comment, bridge.JOINED, now - 1))
                    self.assertTrue(
                        bridge.record_live(
                            db,
                            dict(comment, message_id="om_tagged", mentions=EVENT["mentions"]),
                            bridge.JOINED,
                            now - 1,
                        )
                    )
                    thread_only = dict(comment, message_id="om_threadonly", root_id=None)
                    self.assertTrue(bridge.record_live(db, thread_only, bridge.JOINED, now - 1))
                    lark.assert_not_called()
                streamed = subprocess.check_output(
                    ["/usr/bin/jq", "-c", bridge.subscribe_filter(now - 1, True)],
                    input=json.dumps(thread_only),
                    text=True,
                )
                self.assertEqual(json.loads(streamed), thread_only)
                self.assertEqual(set(db.execute("SELECT chat,alias FROM active_topics")), aliases)
                ticket, raw = db.execute("SELECT ticket,event FROM inbox WHERE mid='om_comment'").fetchone()
                self.assertEqual(json.loads(raw)["_verified_topic"], "om_team")
                raw = db.execute("SELECT event FROM inbox WHERE mid='om_threadonly'").fetchone()[0]
                self.assertEqual(json.loads(raw)["_verified_topic"], "om_team")
                with (
                    patch.object(bridge, "config", return_value={"group": bridge.JOINED}),
                    contextlib.redirect_stdout(io.StringIO()) as output,
                ):
                    bridge.act(db, ticket, False)
                    self.assertEqual(json.loads(output.getvalue())["requester_role"], "topic_member")
                    for destination in ("owner-reply", "group-result", "choice", "follow", "recall"):
                        with self.assertRaisesRegex(ValueError, "仅可在原话题"):
                            bridge.act(db, ticket, True, destination=destination)

    def test_auto_topic_groups_strictly_require_owner_even_in_activated_topics(self):
        now = time.time_ns() // 1_000_000
        for auto_group in ("oc_testcommand", bridge.inbox_cards.INBOX_CHAT_ID):
            with self.subTest(auto_group=auto_group), contextlib.closing(sqlite3.connect(":memory:")) as db:
                db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
                owner_msg = dict(
                    EVENT,
                    sender_id=bridge.OWNER,
                    chat_id=auto_group,
                    create_time=str(now),
                    root_id="om_team",
                    thread_id="omt_team",
                    mentions=[],
                )
                self.assertTrue(bridge.record_live(db, owner_msg, bridge.JOINED, now - 1))
                for sender in (bridge.DELEGATE, "ou_member"):
                    for extra in (
                        {},
                        {"mentions": EVENT["mentions"]},
                        {"_verified_topic": "om_team"},
                        {"_feng_topic": "om_team"},
                        {"_active_topic": True},
                    ):
                        foreign = dict(owner_msg, sender_id=sender, message_id="om_foreign_" + sender, **extra)
                        self.assertFalse(bridge.accepts(foreign, bridge.JOINED, owner_dm=True, active_topic=True))
                        self.assertFalse(bridge.record_live(db, foreign, bridge.JOINED, now - 1, owner_dm=True))
                self.assertEqual(db.execute("SELECT count(*) FROM inbox").fetchone()[0], 1)

    def test_dm_recovery_uses_direct_and_falls_back_on_the_same_page(self):
        now = time.time_ns() // 1_000_000
        item = dict(
            chat_id=bridge.OWNER_DM_CHAT,
            message_id="om_recovered",
            sender=dict(id=bridge.OWNER, sender_type="user"),
            create_time=str(now - 1000),
            msg_type="text",
            body={"content": '{"text":"补收"}'},
        )
        client = Mock()
        client.list_messages.side_effect = [
            {"items": [item], "has_more": True, "page_token": "next"},
            bridge.feishu_direct.DirectFeishuError("transport_error:TimeoutError"),
        ]
        with (
            contextlib.closing(sqlite3.connect(":memory:")) as db,
            patch("subprocess.check_output", return_value=json.dumps({"data": {"items": []}})) as cli,
        ):
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            self.assertEqual(bridge.reconcile_owner_dm(db, {"owner_dm": True}, now, direct_client=client), 1)
            self.assertEqual(db.execute("SELECT mid,state FROM inbox").fetchone(), ("om_recovered", "intake"))
            self.assertEqual(db.execute("SELECT through_ms FROM dm_recovery").fetchone(), (now // 1000 * 1000,))
            expected = dict(
                container_id=bridge.OWNER_DM_CHAT,
                container_id_type="chat",
                start_time=str(now // 1000 - 300),
                end_time=str(now // 1000),
                sort_type="ByCreateTimeAsc",
                page_size=50,
            )
            self.assertEqual(
                [call.kwargs for call in client.list_messages.call_args_list],
                [expected, dict(expected, page_token="next")],
            )
            cli.assert_called_once()
            args = cli.call_args.args[0]
            self.assertEqual(json.loads(args[args.index("--params") + 1]), dict(expected, page_token="next"))
            self.assertTrue(19 < cli.call_args.kwargs["timeout"] <= 20)

    def test_missing_dm_and_quote(self):
        now = time.time_ns() // 1_000_000
        chat = bridge.OWNER_DM_CHAT
        parent = "om_quoted"
        item = dict(
            chat_id=chat,
            message_id="om_missing",
            sender=dict(id=bridge.OWNER, sender_type="user"),
            create_time=str(now - 2000),
            msg_type="text",
            body={"content": '{"text":"this message"}'},
            parent_id=parent,
        )
        page = {"data": {"items": [item, dict(item, chat_id=GROUP, message_id="om_else")], "has_more": False}}
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        with contextlib.closing(sqlite3.connect(":memory:")) as db, patch.object(bridge, "config", return_value=cfg):
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            with patch("subprocess.check_output", return_value=json.dumps(page)):
                self.assertEqual(bridge.reconcile_owner_dm(db, cfg, now), 1)
                self.assertEqual(bridge.reconcile_owner_dm(db, cfg, now), 0)
            ticket, raw = db.execute("SELECT ticket,event FROM inbox").fetchone()
            event = json.loads(raw)
            self.assertFalse(bridge.record_live(db, event, bridge.JOINED, now - 300_000, True))
            quoted = dict(message_id=parent, chat_id=chat, content="actual parent text", msg_type="text")

            def response(msg):
                return json.dumps({"data": {"messages": [msg]}})

            for unavailable in (
                dict(quoted, chat_id=GROUP),
                dict(quoted, deleted=True),
                dict(quoted, message_id="om_else"),
            ):
                with patch("subprocess.check_output", return_value=response(unavailable)):
                    self.assertEqual(bridge.quoted_message(event), dict(message_id=parent, available=False))
            with db:
                db.execute("UPDATE inbox SET state='sent'")
            with (
                patch("subprocess.check_output", return_value=response(quoted)),
                contextlib.redirect_stdout(io.StringIO()) as out,
            ):
                bridge.act(db, ticket, False)
            self.assertEqual(json.loads(out.getvalue())["quoted_message"]["content"], "actual parent text")

    def test_dm_recovery_replays_from_persisted_cursor_after_sleep_and_partial_page_failure(self):
        now = time.time_ns() // 1_000_000 // 1000 * 1000
        before_sleep = now - 1_800_000
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        item = dict(
            chat_id=bridge.OWNER_DM_CHAT,
            message_id="om_duringsleep",
            sender=dict(id=bridge.OWNER, sender_type="user"),
            create_time=str(before_sleep + 1000),
            msg_type="text",
            body={"content": '{"text":"睡眠期间到达"}'},
        )
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "db.sqlite"
            with contextlib.closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
                with patch("subprocess.check_output", return_value='{"data":{"items":[]}}'):
                    self.assertEqual(bridge.reconcile_owner_dm(db, cfg, before_sleep), 0)
            with contextlib.closing(sqlite3.connect(path)) as db:
                page = json.dumps({"data": {"items": [item], "has_more": True, "page_token": "next"}})
                with patch("subprocess.check_output", side_effect=[page, OSError("connection lost")]) as api:
                    with self.assertRaises(OSError):
                        bridge.reconcile_owner_dm(db, cfg, now)
                argv = api.call_args_list[0].args[0]
                self.assertEqual(json.loads(argv[argv.index("--params") + 1])["start_time"], str(before_sleep // 1000))
                self.assertEqual(db.execute("SELECT through_ms FROM dm_recovery").fetchone(), (before_sleep,))
                with patch("subprocess.check_output", side_effect=[page, '{"data":{"items":[]}}']):
                    self.assertEqual(bridge.reconcile_owner_dm(db, cfg, now), 0)
                self.assertEqual(db.execute("SELECT mid,state FROM inbox").fetchall(), [(item["message_id"], "intake")])
                self.assertEqual(db.execute("SELECT through_ms FROM dm_recovery").fetchone(), (now,))

    def test_repeat_approval_refreshes_static_card_and_owner_revision_uses_original_draft(self):
        now = time.time_ns() // 1_000_000
        with (
            tempfile.TemporaryDirectory() as folder,
            patch.object(bridge, "PRIVATE", Path(folder)),
            patch.object(bridge.progress, "replace_card") as replace,
            contextlib.closing(sqlite3.connect(":memory:")) as db,
        ):
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
            patrol = bridge.approval_cards.patrol
            with contextlib.closing(patrol.open_db(Path(folder) / "patrol_state.sqlite")) as patrol_db:
                proposal = patrol.register_proposal(
                    patrol_db, title="标题", draft_text="原草稿", target_kind="feishu_dm", target_id=bridge.OWNER
                )
                with patrol.write_transaction(patrol_db):
                    patrol_db.execute(
                        "UPDATE proposals SET card_message_id=?,card_chat_id=?,nonce=?",
                        ("om_approval", bridge.OWNER_DM_CHAT, "challenge"),
                    )
            event = dict(
                type="card.action.trigger",
                timestamp=str(now),
                operator_id=bridge.OWNER,
                chat_id=bridge.OWNER_DM_CHAT,
                host="im_message",
                action_tag="button",
                message_id="om_approval",
                token="original-token",
                event_id="revise",
                action_value={"proposal_id": proposal["proposal_id"], "nonce": "challenge", "action": "revise"},
            )
            with patch.object(
                bridge.approval_cards, "handle_approval_callback", wraps=bridge.approval_cards.handle_approval_callback
            ) as callback:
                self.assertFalse(bridge.handle_card(db, event, now))
                self.assertFalse(bridge.handle_card(db, dict(event, event_id="repeat"), now))
                self.assertEqual(callback.call_args.args[1]["token"], "original-token")
            self.assertEqual(replace.call_count, 2)
            self.assertEqual(replace.call_args_list[0], replace.call_args_list[1])
            owner_feedback = dict(
                EVENT,
                chat_type="p2p",
                chat_id=bridge.OWNER_DM_CHAT,
                mentions=[],
                create_time=str(now),
                reply_to="om_approval",
                content="改得简短一点",
            )
            self.assertTrue(bridge.record_live(db, owner_feedback, GROUP, now, owner_dm=True))
            with (
                patch.object(bridge.windows, "materialize", return_value="owner-session"),
                patch.object(bridge, "hand_to_chat") as send,
                patch.object(bridge, "quoted_message", return_value=None),
            ):
                bridge.deliver(db, {"group": GROUP, "owner_dm": True})
            payload = json.loads(send.call_args.args[-1].splitlines()[-1])
            self.assertEqual(
                payload["approval_revision"], {"proposal_id": proposal["proposal_id"], "draft_excerpt": "原草稿"}
            )

    def test_open_orca_only_for_waiting_work(self):
        with contextlib.closing(sqlite3.connect(":memory:")) as db, patch("windows.cli") as cli:
            db.execute("CREATE TABLE inbox(state TEXT)")
            bridge.ensure_orca_for_queue(db)
            cli.assert_not_called()
            db.execute("INSERT INTO inbox VALUES ('queued')")
            cli.return_value = {"app": {"running": True}}
            bridge.ensure_orca_for_queue(db)
            cli.assert_called_once_with("status", "--environment", "local")
            cli.return_value = {"app": {"running": False}}
            bridge.ensure_orca_for_queue(db)
            cli.assert_called_with("open", "--environment", "local")

    def setUp(self):
        direct = patch.object(bridge.feishu_direct, "get_default_client", return_value=None)
        direct.start()
        self.addCleanup(direct.stop)
        read = patch.object(bridge, "remember_thread")
        read.start()
        self.addCleanup(read.stop)
        no_proxy = patch.object(bridge.feishu_direct, "fallback_proxy_url", return_value=None)
        no_proxy.start()
        self.addCleanup(no_proxy.stop)

    @patch.object(bridge.feishu_direct, "get_default_client", return_value=None)
    def test_live_intake_and_restarted_conversations(self, _direct_client):
        start = time.time_ns() // 1_000_000 - 5000
        group = dict(EVENT, create_time=str(start + 1))
        other_group = dict(group, chat_id="oc_second", message_id="om_two")
        dm = dict(group, chat_type="p2p", chat_id="oc_dm", mentions=[], message_id="om_dm")
        rejected = [
            dict(group, sender_id="ou_guest"),
            dict(group, mentions=[]),
            dict(dm, sender_id="ou_guest"),
            dict(group, sender_type="bot"),
            dict(group, create_time=str(start - 1)),
        ]
        records = [group, other_group, dm]
        compact = subprocess.check_output(
            ["/usr/bin/jq", "-c", bridge.subscribe_filter(start, True)],
            input="\n".join(map(json.dumps, records + rejected)),
            text=True,
        )
        self.assertEqual(list(map(json.loads, compact.splitlines())), records)
        config = {"group": bridge.JOINED, "owner_dm": True, "url": SAMPLE}
        with tempfile.TemporaryDirectory() as tmp, patch.object(bridge, "config", return_value=config):
            path = Path(tmp) / "test.sqlite"
            with contextlib.closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
                for event in records:
                    self.assertTrue(bridge.record_live(db, event, bridge.JOINED, start, True))
                    with patch("subprocess.check_output", return_value=b'{"ok":true}') as reaction:
                        bridge.acknowledge(db, event, config)
                        bridge.acknowledge(db, event, config)
                        self.assertEqual(reaction.call_count, 1)
                        self.assertIn(event["message_id"], reaction.call_args.args[0])
                for event in rejected + records:
                    self.assertFalse(bridge.record_live(db, event, bridge.JOINED, start, True))
                self.assertEqual(db.execute("SELECT count(*) FROM inbox").fetchone()[0], 3)

            def claim(db, mid):
                ticket = db.execute("SELECT ticket FROM inbox WHERE mid=?", (mid,)).fetchone()[0]
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    bridge.act(db, ticket, False)
                return ticket, json.loads(output.getvalue())

            with (
                contextlib.closing(sqlite3.connect(path)) as db,
                patch.object(bridge, "verify_identity"),
                patch("subprocess.check_output", return_value=SEND_OK) as send,
                patch.object(bridge, "clear_typing"),
            ):
                for event in records:
                    ticket, payload = claim(db, event["message_id"])
                    self.assertEqual(payload["chat_id"], event["chat_id"])
                    self.assertEqual(payload["recent"], [])
                    with patch("sys.stdin", io.StringIO(event["chat_id"])):
                        bridge.act(db, ticket, True)
                    self.assertEqual(send.call_args.args[0][4], event["message_id"])
                for event in records:
                    follow = dict(event, message_id=event["message_id"] + "next", create_time=str(start + 2))
                    self.assertTrue(bridge.record_live(db, follow, bridge.JOINED, start, True))
                    ticket, payload = claim(db, follow["message_id"])
                    expected = [event["chat_id"], "私下交付"] if event is dm else [event["chat_id"]]
                    self.assertEqual([r["answer"] for r in payload["recent"]], expected)
                    if event is group:
                        with patch("sys.stdin", io.StringIO("工作已开始")):
                            bridge.act(db, ticket, True, destination="update")
                        self.assertIn("--reply-in-thread", send.call_args.args[0])
                        with (
                            patch("sys.stdin", io.StringIO("群结果")),
                            patch("subprocess.check_output") as target,
                            self.assertRaisesRegex(ValueError, "原话题"),
                        ):
                            bridge.act(
                                db,
                                ticket,
                                True,
                                destination="group-result",
                                target_group="oc_second",
                                target_name="Team",
                            )
                        target.assert_not_called()
                        with patch("sys.stdin", io.StringIO("完成")):
                            bridge.act(db, ticket, True)
                    elif event is other_group:
                        bridge.act(db, ticket, True, True)
                        with patch("sys.stdin", io.StringIO("群结果")), self.assertRaises(ValueError):
                            bridge.act(db, ticket, True)
                        with patch("sys.stdin", io.StringIO("私下交付")):
                            bridge.act(db, ticket, True, destination="owner-reply")
                        self.assertIn("--user-id", send.call_args.args[0])
                        self.assertIn(bridge.OWNER, send.call_args.args[0])
                        self.assertNotIn("--reply-in-thread", send.call_args.args[0])

    def test_thread_followup_worker_restart_and_archive(self):
        start = time.time_ns() // 1_000_000 - 10000
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        original = dict(EVENT, create_time=str(start + 1))
        correction = dict(
            original,
            mentions=[],
            content="补充：用新版材料",
            thread_id="omt_one",
            root_id=original["message_id"],
            message_id="om_edit",
            create_time=str(start + 2),
        )

        def action(db, ticket, cmd, arg=None):
            with contextlib.redirect_stdout(io.StringIO()) as captured:
                bridge.act(db, ticket, cmd != "claim", destination=cmd, argument=arg)
            return captured.getvalue()

        with tempfile.TemporaryDirectory() as tmp, patch.object(bridge, "config", return_value=cfg):
            path = Path(tmp) / "work.sqlite"
            with contextlib.closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
                self.assertFalse(bridge.record_live(db, correction, bridge.JOINED, start))
                self.assertTrue(bridge.record_live(db, original, bridge.JOINED, start))
                for bad in (
                    dict(correction, chat_id="oc_else"),
                    dict(correction, root_id="om_else", thread_id="omt_else"),
                ):
                    self.assertFalse(bridge.record_live(db, bad, bridge.JOINED, start))
                self.assertTrue(bridge.record_live(db, correction, bridge.JOINED, start))
                first, second = [t for (t,) in db.execute("SELECT ticket FROM inbox ORDER BY rowid")]
                action(db, first, "claim")
                action(db, first, "attach", "dispatch:ctx_example")
            with contextlib.closing(sqlite3.connect(path)) as db:
                claim = json.loads(action(db, second, "claim"))
                self.assertEqual([i["message_id"] for i in claim["inflight"]], [original["message_id"]])
                correction_quote = {"message_id": original["message_id"], "available": True, "content": "original"}
                with (
                    patch("subprocess.run") as sent,
                    patch.object(bridge, "quoted_message", return_value=correction_quote),
                    patch.object(bridge, "verify_identity"),
                    patch("subprocess.check_output", return_value=b'{"ok":true,"result":{"liveness":"live"}}') as calls,
                ):
                    action(db, second, "follow", original["message_id"])
                    self.assertIn("worker-show", calls.call_args_list[0].args[0])
                    self.assertIn("dispatch:ctx_example", sent.call_args.args[0])
                with self.assertRaises(ValueError):
                    action(db, first, "reply")
                addition = json.loads(action(db, first, "updates"))[0]
                self.assertEqual(addition["text"], correction["content"])
                self.assertEqual(addition["quoted_message"], correction_quote)
                with (
                    patch("sys.stdin", io.StringIO("可公开的修订结果")),
                    patch.object(bridge, "verify_identity"),
                    patch.object(bridge.telemetry, "_cli", return_value={"dispatch": {"status": "completed"}}),
                    patch("subprocess.check_output", return_value=SEND_OK),
                ):
                    action(db, first, "reply")
                for n in range(5):
                    db.execute(
                        "INSERT INTO history VALUES (?,?,?,?,?)",
                        (
                            json.dumps(["group", GROUP, "om_example"]),
                            f"om_old{n}",
                            start - 90_000_000 + n,
                            "隔日旧事项" + str(n),
                            "已交付",
                        ),
                    )
                db.commit()
                follow = dict(correction, message_id="om_again", create_time=str(start + 3))
                self.assertTrue(bridge.record_live(db, follow, bridge.JOINED, start))
                token = db.execute("SELECT ticket FROM inbox WHERE mid='om_again'").fetchone()[0]
                context = json.loads(action(db, token, "claim"))
                self.assertIn("可公开的修订结果", [r["answer"] for r in context["recent"]])
                self.assertEqual(len(json.loads(action(db, token, "recall", "隔日旧事项"))), 5)

    def test_separate_binding(self):
        self.assertTrue(bridge.matches_hook(SAMPLE))
        for bad in (
            SAMPLE.replace(bridge.HOOK_ID, "wh_other"),
            SAMPLE.replace(".dev/", ".dev.evil/"),
            SAMPLE.replace("/hooks/", "/wh_other/"),
            SAMPLE.split("?")[0],
        ):
            self.assertFalse(bridge.matches_hook(bad))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "test.json"
            with patch.object(bridge, "CONFIG", path):
                bridge.update_config(url=SAMPLE)
                self.assertNotIn("group", bridge.config())
                bridge.update_config(group=GROUP)
                self.assertEqual(bridge.config(), {"url": SAMPLE, "group": GROUP})
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_gate(self):
        self.assertTrue(bridge.accepts(EVENT, GROUP))
        self.assertFalse(bridge.accepts(EVENT, None))
        for changed in (
            dict(sender_id="someone"),
            dict(sender_type="bot"),
            dict(chat_type="p2p"),
            dict(chat_id="oc_other"),
            dict(mentions=[{"name": "Pika"}]),
            dict(mentions=[{"id": "ou_other"}]),
            dict(type="other"),
            dict(mentions=[]),
        ):
            self.assertFalse(bridge.accepts(dict(EVENT, **changed), GROUP))

    def typing_ticket(self, db):
        db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
        db.execute("INSERT INTO inbox VALUES (?,?,?,'claimed')", (TICKET, EVENT["message_id"], json.dumps(EVENT)))
        db.execute("CREATE TABLE receipts(mid TEXT PRIMARY KEY, attempted INTEGER, confirmed INTEGER)")
        db.execute("INSERT INTO receipts VALUES (?,1,1)", (EVENT["message_id"],))
        db.commit()

    def test_final_text_routes_plain_markdown_and_table(self):
        table = "# 验收结果\n\n| 项目 | 结果 |\n| --- | --- |\n| 卡片 | 通过 |"
        for destination, target in (
            ("reply", ["+messages-reply", "--message-id", EVENT["message_id"]]),
            ("owner-reply", ["+messages-send", "--user-id", bridge.OWNER]),
            ("group-result", ["+messages-send", "--chat-id", GROUP]),
        ):
            for answer, flag in (("收到", "--text="), ("## 已完成\n- 结果", "--markdown="), (table, "--content")):
                with (
                    self.subTest(destination=destination, flag=flag),
                    contextlib.closing(sqlite3.connect(":memory:")) as db,
                    patch.object(bridge, "config", return_value={"group": GROUP}),
                    patch.object(bridge, "verify_identity"),
                    patch.object(bridge, "clear_typing") as clear,
                    patch("subprocess.check_output", return_value=SEND_OK) as send,
                    patch("sys.stdin", io.StringIO(answer)),
                ):
                    self.typing_ticket(db)
                    bridge.act(db, TICKET, True, destination=destination)
                    command = send.call_args.args[0]
                    self.assertEqual(command[2:5], target)
                    self.assertEqual("--reply-in-thread" in command, destination == "reply")
                    if flag == "--content":
                        self.assertEqual(command[command.index("--msg-type") + 1], "interactive")
                        card = json.loads(command[command.index(flag) + 1])
                        self.assertEqual(card["schema"], "2.0")
                        self.assertEqual(
                            card["body"]["elements"],
                            [
                                {"tag": "markdown", "content": answer.replace("# 验收结果", "**验收结果**", 1)},
                            ],
                        )
                    else:
                        self.assertIn(flag + ("**已完成**\n- 结果" if flag == "--markdown=" else answer), command)
                    self.assertEqual(
                        db.execute("SELECT message_id,destination FROM sent_messages").fetchone(),
                        ("om_sent", destination),
                    )
                    self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))
                    clear.assert_called_once()

    def test_final_text_style_warning_preserves_answer_and_ignores_literals(self):
        for answer, expected in (
            ("本次调整涉及门禁。", "Feishu style warning: forbidden terms=门禁"),
            ("~~~text\n门禁\n~~~\n原话是“门禁”。", ""),
        ):
            with (
                self.subTest(answer=answer),
                contextlib.closing(sqlite3.connect(":memory:")) as db,
                patch.object(bridge, "config", return_value={"group": GROUP}),
                patch.object(bridge, "verify_identity"),
                patch.object(bridge, "clear_typing"),
                patch("subprocess.check_output", return_value=SEND_OK) as send,
                patch("sys.stdin", io.StringIO(answer)),
                contextlib.redirect_stderr(io.StringIO()) as stderr,
            ):
                self.typing_ticket(db)
                bridge.act(db, TICKET, True)
                self.assertIn("门禁", " ".join(send.call_args.args[0]))
                self.assertEqual(db.execute("SELECT answer FROM history").fetchone(), (answer,))
                self.assertEqual(stderr.getvalue().strip(), expected)

    def test_card_and_markdown_rejection_downgrade_with_original_key(self):
        answer = "| 任务 | 状态 |\n| --- | --- |\n| 卡片 | 完成 |"
        rejected = b'{"ok":false,"error":{"code":230099}}'
        with (
            contextlib.closing(sqlite3.connect(":memory:")) as db,
            patch.object(bridge, "config", return_value={"group": GROUP}),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "clear_typing"),
            patch("sys.stdin", io.StringIO(answer)),
            patch("subprocess.check_output", side_effect=[rejected, rejected, SEND_OK]) as send,
        ):
            self.typing_ticket(db)
            bridge.act(db, TICKET, True)
            card, markdown, plain = [call.args[0] for call in send.call_args_list]
            self.assertIn("interactive", card)
            self.assertIn("--markdown=" + answer, markdown)
            self.assertIn("--text=" + answer, plain)
            for command in (card, markdown, plain):
                self.assertEqual(command[command.index("--idempotency-key") + 1], TICKET)
                self.assertIn("--reply-in-thread", command)

    def test_ambiguous_reply_receipt_pins_exact_format_across_retries(self):
        answer = "| 项目 |\n| --- |\n| 已核对 |"
        rejected = b'{"ok":false,"error":{"code":230099}}'
        unknown = b'{"ok":false,"error":{"code":999999,"message":"private body"}}'
        for initial_rejection, ambiguous in (
            (False, unknown),
            (False, b'{"ok":true,"data":{}}'),
            (True, subprocess.TimeoutExpired("im", 45)),
        ):
            with (
                self.subTest(initial_rejection=initial_rejection, ambiguous=repr(ambiguous)),
                tempfile.TemporaryDirectory() as folder,
                patch.object(bridge, "config", return_value={"group": GROUP}),
                patch.object(bridge, "verify_identity"),
                patch.object(bridge, "clear_typing") as clear,
                patch(
                    "feishu_direct.cli_check_output",
                    side_effect=([rejected] if initial_rejection else []) + [ambiguous, rejected, SEND_OK],
                ) as send,
            ):
                path = Path(folder) / "test.sqlite"
                with contextlib.closing(sqlite3.connect(path)) as db:
                    self.typing_ticket(db)
                    with (
                        patch("sys.stdin", io.StringIO(answer)),
                        self.assertRaises((RuntimeError, subprocess.TimeoutExpired)),
                    ):
                        bridge.act(db, TICKET, True)
                    self.assertEqual(send.call_count, 1 + initial_rejection)
                with contextlib.closing(sqlite3.connect(path)) as db:
                    with patch("sys.stdin", io.StringIO(answer)):
                        bridge.act(db, TICKET, True)
                    self.assertEqual(send.call_count, 3 + initial_rejection)
                    clear.assert_called_once()
                    self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))
                attempts = [call.args[0] for call in send.call_args_list]
                self.assertEqual(attempts[-3], attempts[-2])
                self.assertIn("--text=" + answer if initial_rejection else "--markdown=" + answer, attempts[-1])

    def test_legacy_final_intent_retries_original_plain_text(self):
        answer = "# 旧回复\n- 原来的内容"
        with (
            contextlib.closing(sqlite3.connect(":memory:")) as db,
            patch.object(bridge, "config", return_value={"group": GROUP}),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "clear_typing"),
            patch("sys.stdin", io.StringIO(answer)),
            patch("subprocess.check_output", return_value=SEND_OK) as send,
        ):
            self.typing_ticket(db)
            bridge.progress.schema(db)
            bridge.conversation.schema(db)
            with db:
                db.execute("BEGIN IMMEDIATE")
                bridge.progress.reserve_final(db, TICKET, "claimed", "reply", None, answer)
            bridge.act(db, TICKET, True)
            send.assert_called_once()
            self.assertIn("--text=旧回复\n- 原来的内容", send.call_args.args[0])

    def test_only_final_receipt_removes_own_typing_from_original(self):
        mid = EVENT["message_id"]
        own = {
            "operator": {"operator_id": bridge.APP, "operator_type": "app"},
            "reaction_type": {"emoji_type": "Typing"},
            "reaction_id": "own",
        }
        others = [
            dict(own, operator={"operator_id": "cli_other", "operator_type": "app"}),
            dict(own, operator={"operator_id": bridge.APP, "operator_type": "user"}),
            dict(own, reaction_type={"emoji_type": "OK"}),
        ]
        first = json.dumps({"ok": True, "data": {"items": others, "has_more": True, "page_token": "next"}})
        second = json.dumps({"ok": True, "data": {"items": [own], "has_more": False}})
        for destination in ("reply", "owner-reply", "group-result"):
            with (
                self.subTest(destination=destination),
                contextlib.closing(sqlite3.connect(":memory:")) as db,
                patch.object(bridge, "config", return_value={"group": GROUP}),
                patch.object(bridge, "verify_identity"),
            ):
                self.typing_ticket(db)
                with (
                    patch("sys.stdin", io.StringIO("working")),
                    patch("subprocess.check_output", return_value=SEND_OK) as send,
                ):
                    if destination != "group-result":
                        bridge.act(db, TICKET, True, destination="update")
                    bridge.clear_typing(db, TICKET)
                    self.assertEqual(send.call_count, int(destination != "group-result"))
                for unconfirmed in (b'{"ok": false}', b'{"ok":true,"data":{}}'):
                    with (
                        patch("sys.stdin", io.StringIO("finished")),
                        patch("subprocess.check_output", return_value=unconfirmed) as send,
                    ):
                        with self.assertRaises(RuntimeError):
                            bridge.act(db, TICKET, True, destination=destination)
                        self.assertEqual(send.call_count, 1)
                        self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("claimed",))
                with (
                    patch("sys.stdin", io.StringIO("finished")),
                    patch(
                        "subprocess.check_output", side_effect=[SEND_OK, first, second, b'{"ok":true}', b'{"ok":true}']
                    ) as send,
                ):
                    bridge.act(db, TICKET, True, destination=destination)
                    commands = [call.args[0] for call in send.call_args_list]
                    listing = bridge.lark(
                        "im", "reactions", "list", "--message-id", mid, "--reaction-type", "Typing", "--page-size", "50"
                    )
                    self.assertEqual(
                        commands[1:4],
                        [
                            listing,
                            listing + ["--page-token", "next"],
                            bridge.lark("im", "reactions", "delete", "--message-id", mid, "--reaction-id", "own"),
                        ],
                    )
                    if destination == "reply":
                        self.assertIn("patch", commands[4])
                    self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))

    def test_typing_cleanup_failure_preserves_final_and_can_retry_without_sending(self):
        with (
            tempfile.TemporaryDirectory() as folder,
            contextlib.closing(sqlite3.connect(Path(folder) / "bridge.sqlite")) as db,
            patch.object(bridge, "config", return_value={"group": GROUP}),
            patch.object(bridge, "verify_identity"),
        ):
            self.typing_ticket(db)
            with (
                patch("sys.stdin", io.StringIO("finished")),
                patch(
                    "feishu_direct.cli_check_output", side_effect=[SEND_OK, subprocess.TimeoutExpired("reactions", 5)]
                ),
                contextlib.redirect_stderr(io.StringIO()) as errors,
            ):
                bridge.act(db, TICKET, True)
            self.assertIn("clear-typing", errors.getvalue())
            self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))
            self.assertEqual(db.execute("SELECT message_id FROM sent_messages").fetchone(), ("om_sent",))
            with patch(
                "feishu_direct.cli_check_output", return_value=b'{"ok":true,"data":{"items":[],"has_more":false}}'
            ) as retry:
                bridge.clear_typing(db, TICKET)
                self.assertEqual(retry.call_count, 1)
                self.assertEqual(retry.call_args.args[0][2:4], ["reactions", "list"])

    def test_card_clicks_and_numbered_fallback(self):
        from bridge import choices

        now = time.time_ns() // 1_000_000
        for use_text in (False, True):
            with (
                contextlib.closing(sqlite3.connect(":memory:")) as db,
                patch.object(bridge, "config", return_value={"group": bridge.JOINED}),
            ):
                db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
                origin = dict(EVENT, create_time=str(now), thread_id="omt_example")
                self.assertTrue(bridge.record_live(db, origin, bridge.JOINED, now))
                ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
                with contextlib.redirect_stdout(io.StringIO()):
                    bridge.act(db, ticket, False)
                with (
                    patch("sys.stdin", io.StringIO('{"question":"Choose","options":["A","B"]}')),
                    patch.object(bridge, "verify_identity"),
                    patch("subprocess.check_output", return_value=b'{"ok":true,"data":{"message_id":"om_card"}}'),
                ):
                    bridge.act(db, ticket, True, destination="choice")
                nonce = db.execute("SELECT nonce FROM choices").fetchone()[0]
                click = dict(
                    type="card.action.trigger",
                    timestamp=str(now),
                    operator_id=bridge.OWNER,
                    host="im_message",
                    action_tag="button",
                    chat_id=GROUP,
                    message_id="om_card",
                    action_value=json.dumps({"choice": nonce, "index": 1}),
                )
                for wrong in (
                    dict(operator_id="ou_other"),
                    dict(chat_id="oc_other"),
                    dict(message_id="om_other"),
                    dict(action_value=json.dumps({"choice": nonce, "index": 17})),
                    dict(timestamp=str(now - 100)),
                ):
                    self.assertFalse(choices.click(db, dict(click, **wrong), bridge.OWNER, now))
                if use_text:
                    ev = dict(origin, mentions=[], root_id=origin["message_id"], message_id="om_vote", content="2")
                    self.assertTrue(bridge.record_live(db, ev, bridge.JOINED, now))
                    loc = bridge.conversation.location(db, ev, bridge.OWNER_SCOPE)
                    db.commit()
                    receipt = unittest.mock.Mock()
                    self.assertTrue(choices.text_selection(db, ev, loc[0], loc[2], receipt))
                    receipt.assert_called_once_with()
                else:
                    self.assertTrue(choices.click(db, click, bridge.OWNER, now))
                self.assertFalse(choices.click(db, click, bridge.OWNER, now))
                with contextlib.redirect_stdout(io.StringIO()) as out:
                    bridge.act(db, ticket, False)
                    self.assertEqual(json.loads(out.getvalue())["confirmed_choices"][0]["selected"], "B")

    def test_ticket_dispatch_claim_and_reply_are_durable_and_one_use(self):
        cfg = {"group": GROUP, "url": SAMPLE}
        session = "01234567-0000-4000-8000-000000000001"
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(bridge, "PRIVATE", Path(directory)),
            patch.object(bridge, "config", return_value=cfg),
            patch.dict("os.environ", {"ORCA_AGENT_SESSION_ID": session}),
            contextlib.closing(bridge.open_bridge()) as db,
            contextlib.closing(bridge.open_bridge()) as reader,
        ):
            now = time.time_ns() // 1_000_000
            event = dict(EVENT, create_time=str(now))
            self.assertTrue(bridge.record_live(db, event, GROUP, now))
            self.assertFalse(bridge.record_live(db, event, GROUP, now))
            ((ticket, state),) = reader.execute("SELECT ticket,state FROM inbox")
            self.assertEqual(state, "queued")
            workspace = {"botOwned": True, "worktree": {"id": "folder:pika-test", "path": str(bridge.windows.HOME)}}
            with (
                patch("windows.cli", return_value={"chats": [], "automation": {}, **workspace}),
                patch(
                    "windows.orca_runtime.call", return_value={"outcome": {"kind": "structured", "sessionId": session}}
                ),
                patch("windows.ensure_options"),
                patch("windows.send") as send,
            ):
                self.assertEqual(bridge.deliver(db, cfg), 1)
                self.assertEqual(reader.execute("SELECT state FROM inbox").fetchall(), [("claimed",)])
                self.assertEqual(bridge.deliver(db, cfg), 0)
                self.assertEqual(send.call_count, 1)
                self.assertEqual(send.call_args.args[0], session)
                self.assertIn(ticket, send.call_args.args[1])
            with self.assertRaises(ValueError):
                bridge.act(db, "f" * 48, False)
            with contextlib.redirect_stdout(io.StringIO()) as output:
                bridge.act(db, ticket, False)
                self.assertEqual(json.loads(output.getvalue())["text"], "@Pika hello")
            with self.assertRaisesRegex(ValueError, "事件已领取"):
                bridge.act(db, ticket, False)
            answer = "sample with $() and newline\n--profile someone"

            def transport(argv, **kwargs):
                if argv[2:4] == ["reactions", "list"]:
                    return b'{"ok":true,"data":{"items":[],"has_more":false}}'
                return SEND_OK

            with (
                patch.object(bridge, "verify_identity"),
                patch("subprocess.check_output", side_effect=transport) as send_reply,
            ):
                with patch("sys.stdin", io.StringIO(answer)):
                    bridge.act(db, ticket, True)
                with patch("sys.stdin", io.StringIO(answer)), self.assertRaises(ValueError):
                    bridge.act(db, ticket, True)
                self.assertEqual(reader.execute("SELECT state,event FROM inbox").fetchall(), [("done", "{}")])
                self.assertEqual(
                    reader.execute("SELECT message_id,source_mid FROM sent_messages").fetchall(),
                    [("om_sent", "om_example")],
                )
                replies = [call.args[0][1:] for call in send_reply.call_args_list if "+messages-reply" in call.args[0]]
                self.assertEqual(
                    replies,
                    [
                        [
                            "im",
                            "+messages-reply",
                            "--message-id",
                            "om_example",
                            "--idempotency-key",
                            ticket,
                            "--text=" + answer,
                            "--profile",
                            "pika",
                            "--as",
                            "bot",
                            "--reply-in-thread",
                        ]
                    ],
                )

    def test_auto_topic_group_accepts_unmentioned_and_routes_each_topic_to_new_window(self):
        auto_group = "oc_testcommand"
        now = time.time_ns() // 1_000_000
        self.assertIn(auto_group, bridge.subscribe_filter(now, True))
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            db.execute(
                "CREATE TABLE preclaim_dispatch(ticket TEXT PRIMARY KEY, payload TEXT, delivered INTEGER DEFAULT 0, legacy_read INTEGER DEFAULT 0)"
            )
            topic1_msg1 = {
                "type": bridge.EVENT,
                "chat_type": "group",
                "chat_id": auto_group,
                "message_type": "text",
                "message_id": "om_auto1",
                "sender_type": "user",
                "sender_id": bridge.OWNER,
                "content": "第一条消息",
                "create_time": str(now),
                "thread_id": "omt_auto1",
            }
            topic1_msg2 = {
                "type": bridge.EVENT,
                "chat_type": "group",
                "chat_id": auto_group,
                "message_type": "text",
                "message_id": "om_auto2",
                "sender_type": "user",
                "sender_id": bridge.OWNER,
                "content": "话题一追问",
                "create_time": str(now + 1000),
                "root_id": "om_auto1",
                "thread_id": "omt_auto1",
            }
            topic2_msg1 = {
                "type": bridge.EVENT,
                "chat_type": "group",
                "chat_id": auto_group,
                "message_type": "text",
                "message_id": "om_auto3",
                "sender_type": "user",
                "sender_id": bridge.OWNER,
                "content": "第二条新消息",
                "create_time": str(now + 2000),
                "thread_id": "omt_auto2",
            }
            self.assertTrue(bridge.record_live(db, topic1_msg1, bridge.JOINED, now))
            self.assertTrue(bridge.record_live(db, topic1_msg2, bridge.JOINED, now))
            self.assertTrue(bridge.record_live(db, topic2_msg1, bridge.JOINED, now))
            sessions = {}

            def fake_materialize(conn, marker):
                if marker not in sessions:
                    sessions[marker] = f"sess_{len(sessions) + 1}"
                with conn:
                    conn.execute("UPDATE rooms SET session=? WHERE marker=?", (sessions[marker], marker))
                return sessions[marker]

            with (
                patch.object(bridge, "acknowledge"),
                patch.object(bridge, "serve_shortcut", return_value=False),
                patch.object(bridge, "hand_to_chat"),
                patch.object(bridge.windows, "materialize", side_effect=fake_materialize),
                patch.object(bridge.windows, "choose", side_effect=AssertionError("should not call DeepSeek choose")),
            ):
                bridge.deliver(db, {"group": bridge.JOINED, "owner_dm": True})
            routes = dict(db.execute("SELECT i.mid, r.marker FROM inbox i JOIN routes r USING(ticket)").fetchall())
            self.assertEqual(routes["om_auto1"], routes["om_auto2"])
            self.assertNotEqual(routes["om_auto1"], routes["om_auto3"])


class ArtifactCommandTest(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        private = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.db = stack.enter_context(contextlib.closing(sqlite3.connect(private / "bridge.sqlite")))
        self.db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
        self.event = dict(EVENT, create_time="1796270000000")
        self.insert(TICKET, self.event)
        self.path = private / "result.pdf"
        self.path.write_bytes(b"sample artifact")
        stack.enter_context(patch.object(bridge, "PRIVATE", private))
        stack.enter_context(patch.object(bridge, "config", return_value={"group": GROUP, "owner_dm": True}))
        self.identity = stack.enter_context(patch.object(bridge, "verify_identity"))
        stack.enter_context(patch.object(bridge, "remember_thread"))
        self.typing = stack.enter_context(patch.object(bridge, "finish_typing"))
        self.lark = stack.enter_context(patch("subprocess.run", side_effect=self.receipt))
        self.reply = stack.enter_context(
            patch.object(bridge.progress, "request", return_value={"message_id": "om_link"})
        )
        self.grant = True
        self.restricted = False

    def insert(self, ticket, event, state="claimed"):
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)",
                (ticket, event["message_id"], json.dumps(event), state),
            )

    def receipt(self, argv, **kwargs):
        route = argv[1:3]
        if route in (["im", "images"], ["im", "files"]):
            data = {"image_key": "img_first", "file_key": "file_first"}
        elif route == ["im", "+messages-reply"]:
            data = {"message_id": "om_artifact"}
        elif route == ["docs", "+create"]:
            data = {"document": {"document_id": "abc", "url": "https://example.test/docx/abc"}}
        elif route == ["docs", "+fetch"]:
            data = {"document": {"document_id": "abc"}}
        elif route == ["drive", "+member-add"]:
            data = {}
        elif route == ["drive", "+member-list"]:
            member_type, member_id = ("openid", bridge.OWNER) if self.restricted else ("openchat", GROUP)
            data = {
                "items": [{"member_type": member_type, "member_id": member_id, "perm": "view"}] if self.grant else []
            }
        elif route == ["drive", "+permission-get-setting"]:
            data = {"permission_public": {"link_share_entity": "closed"}}
        else:
            self.fail(argv)
        return subprocess.CompletedProcess(argv, 0, json.dumps({"ok": True, "data": data}), "")

    def cli(self, command, *arguments, ticket=TICKET):
        with (
            patch("sys.argv", ["bridge.py", command, ticket, *map(str, arguments)]),
            contextlib.redirect_stdout(io.StringIO()) as out,
            patch("os.umask"),
        ):
            bridge.main()
        return json.loads(out.getvalue())

    def state(self):
        return self.db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone()[0]

    def test_image_replies_to_original_and_finalizes(self):
        received = self.cli("send-image", self.path, "--final")
        self.assertEqual(received["message_id"], "om_artifact")
        self.assertTrue(received["final"])
        send = self.lark.call_args.args[0]
        self.assertIn("--reply-in-thread", send)
        self.assertIn(self.event["message_id"], send)
        self.assertEqual(self.state(), "done")
        self.typing.assert_called_once()
        self.assertEqual(self.db.execute("SELECT answer FROM history").fetchone(), ("图片",))

    def test_legacy_claim_identifies_the_current_sender(self):
        cases = [
            (bridge.OWNER, "owner", "示例用户", "请直接称呼「你」"),
            (bridge.DELEGATE, "delegate", "授权成员", "请直接称呼「你」"),
            ("ou_guest", "topic_member", "小王", "群成员（小王），请按实际发送人称呼"),
        ]
        for index, (sender, role, name, hint) in enumerate(cases, 1):
            with self.subTest(role=role):
                ticket = str(index) * 48
                event = dict(
                    self.event,
                    sender_id=sender,
                    sender_name="小王",
                    mentions=[],
                    message_id=f"om_claim{index}",
                    _verified_topic="om_root",
                )
                self.insert(ticket, event, state="queued")
                with contextlib.redirect_stdout(io.StringIO()) as out:
                    bridge.act(self.db, ticket, False)
                payload = json.loads(out.getvalue())
                self.assertEqual(
                    (payload["requester_role"], payload["sender_name"], payload["sender_address_hint"]),
                    (role, name, hint),
                )

    def test_dismiss_rejects_direct_pika_questions(self):
        cases = [
            dict(content="@Pika 小飞机是怎么贴的？", mentions=[]),
            dict(content="@_user_1 小飞机是怎么贴的？", mentions=[{"id": bridge.BOT, "key": "@_user_1"}]),
            dict(
                message_type="post",
                content=json.dumps({"content": [[{"tag": "text", "text": "@Pika 小飞机是怎么贴的？"}]]}),
                mentions=[],
            ),
        ]
        for index, fields in enumerate(cases, 1):
            with self.subTest(fields=fields):
                ticket = str(index) * 48
                self.insert(
                    ticket, dict(self.event, message_id=f"om_dismiss{index}", _verified_topic="om_root", **fields)
                )
                with self.assertRaisesRegex(ValueError, "明确@Pika或直接向Pika提问的消息禁止静默结束，必须回复"):
                    bridge.act(self.db, ticket, True, destination="dismiss")
                self.assertEqual(
                    self.db.execute("SELECT state FROM inbox WHERE ticket=?", (ticket,)).fetchone(), ("claimed",)
                )

    def test_topic_worker_and_delivered_document_are_in_next_preclaim(self):
        bridge.act(self.db, TICKET, True, destination="attach", argument="dispatch:worker_example")
        self.cli("publish-doc", "--title", "已核验的报告", "--body-file", self.path, "--final")
        key = bridge.topic_ledger.topic_key("group", GROUP, self.event["message_id"])
        with self.db:
            bridge.topic_ledger.record(self.db, key, "workspace", "工作资料", "/Users/example/private")
        entries = bridge.topic_ledger.get_entries(self.db, key)
        self.assertEqual({row["kind"] for row in entries}, {"artifact", "worker", "workspace"})

        followup = dict(
            self.event,
            message_id="om_followup",
            root_id=self.event["message_id"],
            content="这份报告在哪？",
            create_time="1796270001000",
        )
        self.insert("b" * 48, followup, state="queued")
        with (
            patch.object(bridge.windows, "materialize", return_value="session"),
            patch.object(bridge, "hand_to_chat") as send,
        ):
            bridge.deliver(self.db, {"group": GROUP, "owner_dm": True})
        send.assert_called_once()
        prompt = send.call_args.args[-1]
        payload = json.loads(prompt.splitlines()[-1])
        self.assertIn("已核验的报告：https://example.test/docx/abc", payload["topic_ledger"])
        self.assertIn("dispatch:worker_example", payload["topic_ledger"])
        self.assertNotIn("/Users/example/private", prompt)

    def test_owner_work_packet_is_in_preclaimed_prompt_and_snapshot(self):
        followup = dict(self.event, message_id="om_atlas", chat_name="指挥舱", content="整理项目最近的测试记录")
        ticket = "b" * 48
        self.insert(ticket, followup, state="queued")
        packet = dict(
            project_root="/Projects/demo",
            worktree_selector="repo::/Projects/demo",
            project_type="git",
            launch_mode="new_child",
            matched_files=["/Users/example/Downloads/results.md"],
            icloud_dataless_files=["/Users/example/Desktop/outline.md"],
        )

        def resolve(query, *, chat_id, chat_name, llm_fn):
            self.assertEqual((query, chat_id, chat_name), (followup["content"], GROUP, "指挥舱"))
            self.assertEqual(llm_fn("unused prompt", timeout=2, max_tokens=350), {})
            return dict(packet, reason="project", repo_id="excluded")

        lookup = Mock(side_effect=resolve)
        with (
            patch.dict(sys.modules, workspace_atlas=SimpleNamespace(resolve_work_packet=lookup)),
            patch.object(bridge.windows, "materialize", return_value="session"),
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(bridge, "acknowledge_queued"),
            patch.object(bridge, "hand_to_chat") as send,
        ):
            bridge.deliver(self.db, {"group": GROUP, "owner_dm": True})
        lookup.assert_called_once()
        send.assert_called_once()
        prompt = send.call_args.args[-1]
        self.assertIn("优先使用 work_packet", prompt)
        self.assertIn("跳过未下载的 iCloud 占位文件", prompt)
        self.assertEqual(json.loads(prompt.splitlines()[-1])["work_packet"], packet)
        snapshot, delivered = self.db.execute(
            "SELECT payload,delivered FROM preclaim_dispatch WHERE ticket=?", (ticket,)
        ).fetchone()
        self.assertEqual(delivered, 1)
        self.assertEqual(json.loads(snapshot)["work_packet"], packet)

    def test_file_type_reuses_first_receipt_without_closing(self):
        self.cli("send-file", self.path, "--file-type", "stream")
        upload = self.lark.call_args_list[0].args[0]
        self.assertEqual(json.loads(upload[upload.index("--data") + 1])["file_type"], "stream")
        self.assertEqual(self.state(), "claimed")
        self.typing.assert_not_called()
        self.cli("send-file", self.path, "--file-type", "stream", "--final")
        self.assertEqual(self.lark.call_count, 2)
        self.typing.assert_called_once()

    def test_doc_retries_acl_verification_then_replies_in_thread(self):
        arguments = ["--title", "结果", "--body-file", self.path, "--final"]
        self.grant = False
        with self.assertRaisesRegex(ValueError, "verify_permissions"):
            self.cli("publish-doc", *arguments)
        self.reply.assert_not_called()
        self.assertEqual(self.state(), "claimed")
        self.grant = True
        result = self.cli("publish-doc", *arguments)
        self.assertEqual(result["url"], "https://example.test/docx/abc")
        commands = [c.args[0][2] for c in self.lark.call_args_list]
        self.assertEqual(commands.count("+create"), 1)
        self.assertEqual(commands.count("+member-add"), 2)
        self.assertEqual(commands.count("+member-list"), 2)
        reply = self.reply.call_args.args[0]
        self.assertIn("--text=" + result["url"], reply)
        self.assertIn("--reply-in-thread", reply)
        self.assertIn(self.event["message_id"], reply)
        self.assertEqual(self.state(), "done")

    def test_unknown_doc_creation_requires_reconciliation(self):
        self.lark.side_effect = subprocess.TimeoutExpired("docs", 60)
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, "create"):
                self.cli("publish-doc", "--title", "标题", "--body", "内容")
        self.lark.assert_called_once()
        self.reply.assert_not_called()
        self.typing.assert_not_called()

    def test_doc_reply_timeout_reuses_url_and_original_reply_key(self):
        arguments = ["--title", "结果", "--body", "正文", "--final"]
        self.reply.side_effect = [subprocess.TimeoutExpired("reply", 8), {"message_id": "om_link"}]
        with self.assertRaises(subprocess.TimeoutExpired):
            self.cli("publish-doc", *arguments)
        self.assertEqual(self.state(), "claimed")
        self.typing.assert_not_called()
        self.cli("publish-doc", *arguments)
        self.assertEqual(self.reply.call_args_list[0], self.reply.call_args_list[1])
        commands = [c.args[0][2] for c in self.lark.call_args_list]
        self.assertEqual(commands.count("+create"), 1)
        self.assertEqual(commands.count("+member-add"), 1)
        self.assertEqual(self.state(), "done")

    def test_dm_doc_defaults_to_owner_and_refuses_group(self):
        dm = dict(self.event, message_id="om_dm", chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT)
        self.insert("c" * 48, dm)
        args = ["--title", "标题", "--body", "正文", "--dry-run"]
        plan = self.cli("publish-doc", *args, ticket="c" * 48)
        grant = next(command for command in plan["commands"] if "+member-add" in command)
        self.assertIn(bridge.OWNER, grant)
        self.assertNotIn("--reply-in-thread", plan["commands"][-1])
        with self.assertRaisesRegex(ValueError, "原群"):
            self.cli("publish-doc", *args, "--audience", "group", ticket="c" * 48)

    def test_group_owner_document_sends_only_to_owner_dm_even_with_locked_ticket(self):
        self.restricted = True
        self.reply.return_value = {"message_id": "om_link", "chat_id": bridge.OWNER_DM_CHAT}
        args = ["--title", "限制范围", "--body", "正文"]
        self.cli("publish-doc", *args, "--audience", "owner")
        self.assertEqual(self.state(), "owner_only")
        self.cli("publish-doc", *args, "--final")
        self.reply.assert_called_once()
        argv = self.reply.call_args.args[0]
        self.assertEqual(argv[1:5], ["im", "+messages-send", "--user-id", bridge.OWNER])
        self.assertIn("--text=https://example.test/docx/abc", argv)
        self.assertNotIn("--reply-in-thread", argv)
        self.assertEqual(self.db.execute("SELECT chat_id FROM sent_messages").fetchone(), (bridge.OWNER_DM_CHAT,))
        self.assertEqual(self.db.execute("SELECT scope FROM history").fetchone(), (bridge.OWNER_SCOPE,))
        public = bridge.topic_ledger.topic_key("group", GROUP, self.event["message_id"])
        self.assertEqual(bridge.topic_ledger.get_entries(self.db, public), [])

    def test_already_locked_group_ticket_defaults_to_owner_for_first_publish(self):
        self.restricted = True
        with self.db:
            self.db.execute("UPDATE inbox SET state='owner_only'")
        self.cli("publish-doc", "--title", "私密报告", "--body", "正文", "--final")
        self.assertIn(bridge.OWNER, self.reply.call_args.args[0])
        self.assertNotIn(self.event["message_id"], self.reply.call_args.args[0])
        self.assertEqual(self.state(), "done")

    def test_dry_runs_preview_the_actual_route_without_writes(self):
        before = list(self.db.iterdump())
        for command, arguments in (
            ("send-image", [self.path]),
            ("send-file", [self.path]),
            ("publish-doc", ["--title", "T", "--body", "B", "--audience", "users", "--users", "ou_first,ou_second"]),
        ):
            result = self.cli(command, *arguments, "--dry-run", "--final")
            self.assertTrue(result["dry_run"])
            self.assertIn("--reply-in-thread", result["commands"][-1])
            self.assertIn(EVENT["message_id"], result["commands"][-1])
            if command == "publish-doc":
                members = [c[c.index("--member-id") + 1] for c in result["commands"] if "+member-add" in c]
                self.assertEqual(members, ["ou_first", "ou_second"])
        self.assertEqual(list(self.db.iterdump()), before)
        self.lark.assert_not_called()
        self.reply.assert_not_called()
        self.identity.assert_not_called()
        self.typing.assert_not_called()

    def test_locked_ticket_and_unauthorized_audience_fail_before_delivery(self):
        with self.db:
            self.db.execute("UPDATE inbox SET state='owner_only'")
        with self.assertRaisesRegex(ValueError, "仅向主人"):
            self.cli("send-file", self.path)
        guest = dict(self.event, sender_id=bridge.DELEGATE, message_id="om_guest")
        self.insert("b" * 48, guest)
        with self.assertRaisesRegex(ValueError, "原群"):
            self.cli("publish-doc", "--title", "T", "--body", "B", "--audience", "owner", ticket="b" * 48)
        self.lark.assert_not_called()
        self.reply.assert_not_called()

    def test_auto_topic_group_deliver_and_choice_card_feedback(self):
        from uuid import uuid4

        auto_chat = "oc_testcommand"
        ev = dict(
            EVENT,
            chat_id=auto_chat,
            message_id="om_autotopic1",
            mentions=[],
            content="帮我查下文章进度",
            create_time="1796366000000",
        )
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        with contextlib.closing(sqlite3.connect(":memory:")) as db, patch.object(bridge, "config", return_value=cfg):
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            db.execute("INSERT INTO inbox VALUES (?,?,?,'queued')", (TICKET, ev["message_id"], json.dumps(ev)))
            session = str(uuid4())
            workspace = {"botOwned": True, "worktree": {"id": "folder:pika-test", "path": str(bridge.windows.HOME)}}
            with (
                patch("windows.cli", return_value={"chats": [], "automation": {}, **workspace}),
                patch(
                    "windows.orca_runtime.call", return_value={"outcome": {"kind": "structured", "sessionId": session}}
                ),
                patch("windows.ensure_options"),
                patch("windows.send") as send,
            ):
                bridge.deliver(db, cfg)
                self.assertEqual(send.call_count, 1)
                self.assertEqual(
                    db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone()[0], "claimed"
                )
                # Simulate choice card creation and button click feedback + re-delivery
                nonce, question, options, card = bridge.choices.prepare(
                    TICKET, json.dumps({"question": "怎么发？", "options": ["直接发", "先核对"]})
                )
                self.assertTrue(card["config"]["update_multi"])
                with db:
                    db.execute(
                        "INSERT INTO choices VALUES (?,?,?,?,?,?,NULL)",
                        (
                            nonce,
                            TICKET,
                            auto_chat,
                            "om_choicecard",
                            question,
                            json.dumps(options),
                        ),
                    )
                    db.execute("UPDATE inbox SET state='await_choice' WHERE ticket=?", (TICKET,))
                now_ms = str(bridge.time.time_ns() // 1_000_000)
                click_event = {
                    "type": "card.action.trigger",
                    "timestamp": now_ms,
                    "operator_id": bridge.OWNER,
                    "host": "im_message",
                    "action_tag": "button",
                    "chat_id": auto_chat,
                    "message_id": "om_choicecard",
                    "action_value": json.dumps({"choice": nonce, "index": 0}),
                }
                with patch("progress.replace_card") as rep:
                    self.assertTrue(bridge.handle_card(db, click_event, int(now_ms) - 1000))
                    rep.assert_called_once()
                    self.assertIn("已选择：直接发", rep.call_args.args[1])
                bridge.deliver(db, cfg)
                self.assertEqual(send.call_count, 2)
                self.assertIn("直接发", send.call_args.args[1])


class BridgeIntegrationTest(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(patch.object(bridge, "PRIVATE", self.root))
        self.stack.callback(bridge.card_callbacks.flush_ack_logs)
        self.cfg = {"group": bridge.JOINED, "owner_dm": True}
        self.stack.enter_context(patch.object(bridge, "config", return_value=self.cfg))
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        self.stack.enter_context(patch.object(bridge, "finish_typing"))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))
        bridge.conversation.schema(self.db)
        self.event = dict(
            EVENT, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, mentions=[], create_time=str(int(time.time() * 1000))
        )
        self.enroll(TICKET, self.event)

    def enroll(self, ticket, event, state="claimed"):
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)",
                (ticket, event["message_id"], json.dumps(event), state),
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)

    def assert_unlocked(self):
        with contextlib.closing(sqlite3.connect(self.root / "bridge.sqlite", timeout=0)) as other:
            other.execute("BEGIN IMMEDIATE")
            other.rollback()

    def test_deliver_dispatches_direct_questions_even_if_triage_would_skip(self):
        cases = [
            ("@Pika 小飞机是怎么贴的？", [], "ignore"),
            ("@Pika 你是在我看不到的一个群里发的文件吗？", [], "absorb"),
            ("@_user_1 小飞机是怎么贴的？", [{"id": bridge.BOT, "key": "@_user_1"}], None),
        ]
        for index, (content, mentions, decision) in enumerate(cases, 1):
            with self.subTest(content=content):
                ticket = str(index) * 48
                event = dict(
                    EVENT,
                    sender_id="ou_guest",
                    sender_name="小王",
                    content=content,
                    mentions=mentions,
                    mentions_other=True,
                    root_id="om_root",
                    _verified_topic="om_root",
                    message_id=f"om_question{index}",
                    create_time=self.event["create_time"],
                )
                self.enroll(ticket, event, state="queued")
                with (
                    patch.object(bridge.triage, "classify", return_value={"decision": decision}) as classify,
                    patch.object(bridge, "link_supplement", return_value=True) as link,
                    patch.object(bridge, "acknowledge_queued"),
                    patch.object(bridge.windows, "route", return_value="fixture-marker"),
                    patch.object(bridge.windows, "materialize", return_value="fixture-session"),
                    patch.object(bridge, "apply_saved_preference"),
                    patch.object(bridge, "hand_to_chat") as dispatch,
                ):
                    bridge.deliver(self.db, self.cfg)
                if decision:
                    self.assertTrue(classify.call_args.kwargs["mentions_other"])
                link.assert_not_called()
                dispatch.assert_called_once()
                payload = json.loads(dispatch.call_args.args[3].splitlines()[-1])
                self.assertEqual((payload["ticket"], payload["sender_name"]), (ticket, "小王"))

    def card(self, count=0):
        with self.db:
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,card,stage,message_count,ping_at)
                         VALUES (?,'card','om_blue','正在处理',?,0)""",
                (TICKET, count),
            )

    def test_wal_and_stdin_network_without_database_lock(self):
        self.assertEqual(self.db.execute("PRAGMA journal_mode").fetchone(), ("wal",))
        self.assertGreaterEqual(self.db.execute("PRAGMA busy_timeout").fetchone()[0], 15000)
        self.assertEqual(self.db.execute("PRAGMA synchronous").fetchone(), (2,))
        self.assertEqual(self.db.execute("PRAGMA temp_store").fetchone(), (2,))
        self.assertEqual(self.db.execute("PRAGMA cache_size").fetchone(), (-8000,))

        def read():
            self.assert_unlocked()
            return "完成"

        def post(*args, **kwargs):
            self.assert_unlocked()
            return {"message_id": "om_sent"}

        with patch("sys.stdin.read", side_effect=read), patch.object(bridge.progress, "request", side_effect=post):
            bridge.act(self.db, TICKET, True)
        self.assertEqual(self.db.execute("SELECT state FROM inbox").fetchone(), ("done",))

    def test_bridge_maintenance_checkpoints_collects_and_caps_caches(self):
        statements = []
        self.db.set_trace_callback(statements.append)
        activity = dict.fromkeys(("oldest", "older", "recent", "latest"))
        identity = {"expired": 99, "old": 110, "recent": 120, "latest": 130}
        with (
            patch.object(bridge, "_MEMORY_CACHE_LIMIT", 2),
            patch.object(bridge, "_identity_verified_until", identity),
            patch.object(bridge.gc, "collect") as collect,
        ):
            bridge.maintain_bridge(self.db, activity, 100)
        collect.assert_called_once_with()
        self.assertIn("PRAGMA wal_checkpoint(PASSIVE)", statements)
        self.assertEqual(list(activity), ["recent", "latest"])
        self.assertEqual(list(identity), ["recent", "latest"])

    def test_monitor_runs_maintenance_every_thirty_minutes_even_after_failure(self):
        now = 100
        intervals = iter((1799, 1, 1800, 0))

        def advance(_seconds):
            nonlocal now
            now += next(intervals)

        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: now),
            patch.object(bridge.time, "sleep", side_effect=advance),
            patch.object(bridge, "quiet_updates", side_effect=[False, RuntimeError(), False, False, KeyboardInterrupt]),
            patch.object(bridge, "maintain_bridge", side_effect=[RuntimeError, None]) as maintain,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            with self.assertRaises(KeyboardInterrupt):
                bridge.monitor_progress()
        self.assertEqual([call.args[-1] for call in maintain.call_args_list], [1900, 3700])
        self.assertGreater(json.loads((self.root / "bridge_health.json").read_text())["progress_heartbeat_ts"], 0)

    def test_finish_failure_does_not_block_other_finishes_or_first_cards(self):
        self.card()
        other = "c" * 48
        with self.db:
            self.db.execute("UPDATE progress_cards SET finish_pending=1")
            self.db.execute("INSERT INTO progress_cards(ticket,mode,finish_pending) VALUES (?,'card',1)", (other,))
        with (
            patch.object(bridge, "flush_finish", side_effect=[TypeError(), None]) as flush,
            patch.object(bridge, "automatic_first_cards", return_value=True) as first,
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertTrue(bridge.quiet_updates(self.db))
        self.assertEqual({call.args[1] for call in flush.call_args_list}, {TICKET, other})
        first.assert_called_once()

    def test_first_card_type_error_retries_later_and_does_not_block_other_tickets(self):
        other = "c" * 48
        self.enroll(other, dict(self.event, message_id="om_other"))
        with self.db:
            self.db.execute("UPDATE work SET created=created-20000")
            self.db.executemany("INSERT INTO progress_cards(ticket,mode) VALUES (?,'new')", [(TICKET,), (other,)])
        cycle = bridge.ProgressPass()
        clock = [100.0]
        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(bridge, "progress_context", side_effect=[TypeError(), {}, {}]),
            patch.object(bridge.progress, "post", side_effect=[("om_second", None), ("om_first", None)]) as post,
        ):
            bridge.automatic_first_cards(self.db, cycle=cycle)
            bridge.automatic_first_cards(self.db, cycle=cycle)
            self.assertEqual([call.args[1] for call in post.call_args_list], [other])
            clock[0] += 5
            bridge.automatic_first_cards(self.db, cycle=cycle)
        self.assertEqual([call.args[1] for call in post.call_args_list], [other, TICKET])

    def test_each_progress_phase_has_a_budget_and_skips_held_ticket_locks(self):
        self.card()
        second = "c" * 48
        third = "d" * 48
        with self.db:
            self.db.execute("UPDATE progress_cards SET finish_pending=1 WHERE ticket=?", (TICKET,))
            for ticket in (second, third):
                self.db.execute("INSERT INTO progress_cards(ticket,mode,finish_pending) VALUES (?,'card',1)", (ticket,))
        clock = [100.0]
        flushed = []

        def finish(db, ticket):
            flushed.append(ticket)
            with db:
                db.execute("UPDATE progress_cards SET finish_pending=0 WHERE ticket=?", (ticket,))
            if ticket == second:
                clock[0] += bridge.PROGRESS_PHASE_SECONDS

        cycle = bridge.ProgressPass()
        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(bridge, "flush_finish", side_effect=finish),
            patch.object(bridge, "quiet_update") as update,
            bridge.ticket_guard(self.db, TICKET),
        ):
            bridge.quiet_updates(self.db, cycle=cycle)
            self.assertEqual(flushed, [second])
            bridge.quiet_updates(self.db, cycle=cycle)
            self.assertEqual(flushed, [second, third])
        update.assert_not_called()

    def test_quiet_update_type_error_is_isolated_and_backed_off(self):
        self.card()
        other = "c" * 48
        self.enroll(other, dict(self.event, message_id="om_other"))
        with self.db:
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,card,stage,ping_at)
                               VALUES (?,'card','om_second','正在处理',1)""",
                (other,),
            )
        cycle = bridge.ProgressPass()
        clock = [100.0]
        with (
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(bridge, "quiet_update", side_effect=[TypeError(), None, None, None, None]) as update,
        ):
            bridge.quiet_updates(self.db, cycle=cycle)
            bridge.quiet_updates(self.db, cycle=cycle)
            self.assertEqual([call.args[2] for call in update.call_args_list], [TICKET, other, other])
            clock[0] += 5
            bridge.quiet_updates(self.db, cycle=cycle)
            self.assertEqual(update.call_args_list[3].args[2], TICKET)

    def test_idle_network_error_turns_card_orange_and_keeps_retry_available(self):
        self.card()
        with self.db:
            self.db.execute("UPDATE progress_cards SET ping_at=?", (time.time() + 300,))
            self.db.execute("UPDATE progress_cards SET task_origin=?", (json.dumps(self.event),))
            bridge.progress.prepare(self.db, TICKET, [("card", bridge.progress.FIRST_CARD_TEXT)])
            self.db.execute("UPDATE progress_posts SET mid='om_blue' WHERE ticket=?", (TICKET,))

        def activity(_ticket):
            return {"network_interrupted": True}

        activity.cache = {}
        with patch.object(bridge.progress, "patch_card") as patch_card:
            bridge.quiet_updates(self.db, activity)
        self.assertEqual(patch_card.call_args.args[1], bridge.NETWORK_INTERRUPTED)
        self.assertEqual(patch_card.call_args.kwargs["header_template"], "orange")
        self.assertEqual(patch_card.call_args.kwargs["controls"], "dm")
        (mid,) = self.db.execute("SELECT card FROM progress_cards").fetchone()
        self.assertIsNotNone(
            bridge.progress_target(
                self.db,
                {"operator_id": bridge.OWNER, "chat_id": bridge.OWNER_DM_CHAT, "message_id": mid},
                {"action": "progress_retry", "ticket": TICKET},
            )
        )
        with patch.object(bridge.progress, "patch_card"), self.db:
            bridge.update_stage(self.db, TICKET, self.event, "已继续处理")
        self.assertEqual(
            self.db.execute("SELECT stage,finish_color FROM progress_cards").fetchone(), ("已继续处理", None)
        )

    def test_owner_reply_pending_finish_retries_once(self):
        self.card()
        with (
            patch("sys.stdin", io.StringIO("私聊答复")),
            patch.object(bridge.progress, "request", return_value={"message_id": "om_result"}),
            patch.object(bridge.progress, "patch_card", side_effect=[TimeoutError(), None]) as replace,
        ):
            bridge.act(self.db, TICKET, True, destination="owner-reply")
            self.assertEqual(self.db.execute("SELECT finish_pending FROM progress_cards").fetchone(), (1,))
            bridge.quiet_updates(self.db)
            bridge.quiet_updates(self.db)
        self.assertEqual(replace.call_count, 2)
        self.assertEqual(replace.call_args.args[1], "已通过私聊回复。")
        self.assertEqual(self.db.execute("SELECT finish_pending FROM progress_cards").fetchone(), (0,))

    def test_terminal_telemetry_stops_heartbeat(self):
        self.card()

        def activity(ticket):
            return {"worker_terminal_state": "exited"}

        activity.cache = {}
        with patch.object(bridge.progress, "patch_card") as replace:
            bridge.quiet_updates(self.db, activity)
            bridge.quiet_updates(self.db, activity)
        replace.assert_called_once()
        self.assertEqual(replace.call_args.kwargs["header_template"], "orange")

    def test_normal_worker_terminal_state_does_not_mark_interrupted(self):
        for state in ("completed", "succeeded", "finished"):
            with self.subTest(state=state):
                with self.db:
                    self.db.execute("DELETE FROM progress_cards")
                self.card()

                def activity(ticket):
                    return {"worker_terminal_state": state, "session_idle_seconds": 5}

                activity.cache = {}
                with patch.object(bridge.progress, "patch_card") as replace:
                    bridge.quiet_updates(self.db, activity)
                replace.assert_called_once()
                self.assertNotIn("header_template", replace.call_args.kwargs)
                self.assertIsNone(self.db.execute("SELECT finish_color FROM progress_cards").fetchone()[0])

    def test_abnormal_worker_terminal_states_and_completed_idle_timeout_mark_interrupted(self):
        for state in ("failed", "cancelled", "canceled", "timed_out", "error"):
            with self.subTest(state=state):
                with self.db:
                    self.db.execute("DELETE FROM progress_cards")
                self.card()

                def activity(ticket):
                    return {"worker_terminal_state": state}

                activity.cache = {}
                with patch.object(bridge.progress, "patch_card") as replace:
                    bridge.quiet_updates(self.db, activity)
                replace.assert_called_once()
                self.assertEqual(replace.call_args.kwargs["header_template"], "orange")
                self.assertIn("处理已中断", replace.call_args.args[1])

        with self.db:
            self.db.execute("DELETE FROM progress_cards")
        self.card()

        def idle_completed(ticket):
            return {"worker_terminal_state": "completed", "session_idle_seconds": 901}

        idle_completed.cache = {}
        with patch.object(bridge.progress, "patch_card") as replace:
            bridge.quiet_updates(self.db, idle_completed)
        replace.assert_called_once()
        self.assertEqual(replace.call_args.kwargs["header_template"], "orange")

    def test_poison_backoff_and_dead_letter(self):
        with (
            patch.object(bridge.time, "time", return_value=1000),
            patch.object(bridge._acks, "submit", side_effect=bridge.IntakeBusy),
            patch.object(bridge, "_runtime_wake", threading.Event()),
        ):
            for index in range(9):
                bridge.record_failure(self.db, TICKET, TimeoutError())
                attempts, retry, state = self.db.execute("SELECT attempts,next_retry_at,state FROM inbox").fetchone()
                self.assertEqual((attempts, retry), (index + 1, 1000 + (4, 16, 60, 300)[min(index, 3)]))
            self.assertEqual(state, "dead_letter")
            self.assertEqual(
                self.db.execute("SELECT kind,id,state FROM intake_frames").fetchall(),
                [(bridge.DELIVERY_FAILURE_NOTICE, TICKET, "pending")],
            )
            with (
                patch.object(bridge, "stopping", return_value=True),
                patch.object(bridge.progress, "request", return_value={"message_id": "om_notice"}) as send,
            ):
                bridge.drain_auxiliary()
            self.assertIn(bridge.progress.digest(TICKET + "/dead"), send.call_args.args[0])
            self.assertEqual(self.db.execute("SELECT state FROM intake_frames").fetchone(), ("done",))

    def test_async_typing_and_media_do_not_block_status(self):
        entered = threading.Event()
        release = threading.Event()
        wake = threading.Event()

        def extract(*args, **kwargs):
            entered.set()
            self.assertTrue(release.wait(5))
            return {"text": "附件内容"}

        start = int(self.event["create_time"])
        with (
            patch.object(bridge._acks, "submit") as ack,
            patch.object(bridge.media, "extract_media_event", side_effect=extract),
        ):
            try:
                bridge.accept_message(self.db, dict(self.event, message_id="om_file", message_type="file"), start, wake)
                bridge.prepare_media_queue(self.db, wake)
                self.assertTrue(entered.wait(2))
                bridge.accept_message(self.db, dict(self.event, message_id="om_status", content="/status"), start, wake)
                with (
                    patch.object(bridge.fastpath, "handle_instant_action", return_value="状态正常"),
                    patch.object(bridge.progress, "request", return_value={"message_id": "om_statusreply"}),
                ):
                    bridge.deliver(self.db, self.cfg)
                self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE mid='om_status'").fetchone(), ("done",))
                self.assertEqual(ack.call_count, 2)
            finally:
                wake.clear()
                release.set()
                self.assertTrue(wake.wait(2))

    def test_native_handlers_commit_before_return_and_surface_retryable_locks(self):
        wake = threading.Event()
        start = int(self.event["create_time"])
        handlers = {}

        def runner(_creds, **kwargs):
            handlers.update(kwargs)
            return Mock()

        with (
            patch.object(bridge.feishu_direct, "NativeFeishuWSRunner", side_effect=runner),
            patch.object(bridge, "release_cli_bus"),
            patch.object(bridge._acks, "submit"),
        ):
            bridge.listen_native(object(), start, wake, {})
            event = dict(self.event, message_id="om_durable", event_id="durable")
            with contextlib.closing(sqlite3.connect(self.root / "bridge.sqlite")) as reader:
                handlers["on_message"](event)
                self.assertEqual(
                    reader.execute("SELECT state FROM inbox WHERE mid='om_durable'").fetchone(), ("intake",)
                )
                handlers["on_message"](event)
                self.assertEqual(reader.execute("SELECT count(*) FROM inbox WHERE mid='om_durable'").fetchone(), (1,))
                handlers["on_doc_comment"]({"header": {"event_id": "doc1"}, "event": {"comment_id": "c1"}})
                stored = reader.execute("SELECT state,payload FROM intake_frames WHERE id='doc1'").fetchone()
                self.assertEqual((stored[0], json.loads(stored[1])["event"]["comment_id"]), ("pending", "c1"))
                with self.db:
                    self.db.execute("BEGIN IMMEDIATE")
                    for handler, frame in (
                        ("on_message", dict(event, message_id="om_locked", event_id="locked")),
                        ("on_menu", {"event_id": "menu1"}),
                        (
                            "on_card_action",
                            dict(
                                type=bridge.CARD_EVENT,
                                event_id="card1",
                                timestamp=str(start),
                                host="im_message",
                                action_tag="button",
                            ),
                        ),
                    ):
                        with self.subTest(handler=handler):
                            with self.assertRaises(sqlite3.OperationalError):
                                handlers[handler](frame)
                self.assertIsNone(reader.execute("SELECT 1 FROM inbox WHERE mid='om_locked'").fetchone())
                handlers["on_message"](dict(event, message_id="om_locked", event_id="locked"))
                self.assertIsNotNone(reader.execute("SELECT 1 FROM inbox WHERE mid='om_locked'").fetchone())

    def test_media_slot_survives_failed_submission_and_worker_open(self):
        wake = threading.Event()
        event = dict(self.event, message_id="om_media", message_type="file")
        self.enroll("media", event, state="intake")
        with patch.object(bridge._media_pool, "submit", side_effect=RuntimeError("closed")):
            with self.assertRaises(RuntimeError):
                bridge.prepare_media_queue(self.db, wake)
        row = "SELECT state,media_owner,media_lease_until FROM inbox WHERE ticket='media'"
        self.assertEqual(self.db.execute(row).fetchone(), ("intake", None, None))
        with patch.object(bridge, "open_bridge", side_effect=sqlite3.OperationalError("locked")):
            bridge.prepare_media_queue(self.db, wake)
            self.assertTrue(wake.wait(2))
        with self.db:
            self.db.execute("UPDATE inbox SET media_lease_until=? WHERE ticket='media'", (time.time() - 1,))
        wake.clear()
        with patch.object(bridge.media, "extract_media_event", return_value={"text": "done"}):
            bridge.prepare_media_queue(self.db, wake)
            self.assertTrue(wake.wait(2))
        self.assertEqual(self.db.execute(row).fetchone(), ("intake", None, None))
        self.assertEqual(
            json.loads(self.db.execute("SELECT event FROM inbox WHERE ticket='media'").fetchone()[0])["_media"]["text"],
            "done",
        )

    def test_duplicate_card_preserves_cached_feedback_and_runs_followup_once(self):
        wake = threading.Event()
        start = int(self.event["create_time"])
        event = dict(
            type=bridge.CARD_EVENT,
            event_id="repeat-card",
            timestamp=str(start),
            host="im_message",
            action_tag="button",
            message_id="om_card",
        )
        replies = []
        completed = threading.Event()
        calls = []

        def serve(*args, callbacks=None, **kwargs):
            calls.append(1)
            callbacks.submit(completed.set)
            return {"toast": {"type": "info", "content": "seen"}}

        with patch.object(bridge, "receive_card", side_effect=serve), bridge.listener_lifecycle():
            first = bridge.receive_card_frame(event, start, wake, replies.append)
            duplicate = bridge.receive_card_frame(event, start, wake, replies.append)
            self.assertEqual(first, duplicate)
            self.assertEqual(calls, [1])
            self.assertEqual(len(replies), 1)
            self.assertFalse(completed.is_set())
            replies[0]()
            self.assertTrue(completed.wait(2))
        self.assertEqual(
            self.db.execute("SELECT state FROM intake_frames WHERE id='repeat-card'").fetchone(), ("done",)
        )

    def test_float_updates_pointer_after_eight_messages(self):
        self.card(8)
        with (
            patch.object(bridge, "post_card", return_value=("om_bottom", None)),
            patch.object(bridge.progress, "patch_card") as fade,
        ):
            self.assertTrue(bridge.float_progress(self.db, TICKET, self.event, "有新进展", None, None, None))
            self.assertFalse(bridge.float_progress(self.db, TICKET, self.event, "更多进展", None, None, None))
        self.assertEqual(fade.call_args.args[0], "om_blue")
        self.assertEqual(self.db.execute("SELECT card,message_count FROM progress_cards").fetchone(), ("om_bottom", 0))

    def test_float_final_preserves_owner_progress_card_for_completed_controls(self):
        self.card(8)
        with (
            patch.object(bridge.progress, "request", return_value={"message_id": "om_final"}),
            patch.object(bridge.progress, "patch_card") as patch_card,
            patch("sys.stdin", io.StringIO("已完成")),
        ):
            bridge.act(self.db, TICKET, True)
        self.assertEqual(patch_card.call_args.args[0], "om_blue")
        self.assertEqual(patch_card.call_args.kwargs["controls"], "dm")
        self.assertEqual(self.db.execute("SELECT card,mode FROM progress_cards").fetchone(), ("om_blue", "card"))

    def test_generation_mismatch_cannot_reserve_or_deliver(self):
        with self.db:
            bridge.model_switch.bump_work_generation(self.db, TICKET)
        with patch("sys.stdin", io.StringIO("旧窗口的回复")), patch.object(bridge.progress, "request") as post:
            with self.assertRaisesRegex(ValueError, "执行者已变更"):
                bridge.act(self.db, TICKET, True)
            post.assert_not_called()
        self.assertEqual(self.db.execute("SELECT count(*) FROM final_intents").fetchone(), (0,))

    def test_first_card_contains_live_plan(self):
        self.db.execute("UPDATE work SET created=created-20000")
        self.db.commit()
        with patch.object(bridge, "post_card", return_value=("om_live", None)) as post:
            bridge.automatic_first_cards(self.db, lambda ticket: dict(plan="当前计划：核对原稿。"))
        self.assertIn("核对原稿", post.call_args.args[1])

    def test_first_cards_release_bridge_write_lock_before_external_calls(self):
        for live in ({}, {"plan": "校对原稿"}):
            with self.subTest(live=live):
                with self.db:
                    self.db.execute("DELETE FROM progress_cards")
                    self.db.execute("DELETE FROM progress_posts")
                    self.db.execute(
                        "UPDATE work SET created=? WHERE ticket=?", (int(time.time() * 1000) - 60000, TICKET)
                    )

                def assert_reserved():
                    self.assert_unlocked()
                    with contextlib.closing(sqlite3.connect(self.root / "bridge.sqlite", timeout=0)) as other:
                        self.assertEqual(
                            other.execute("SELECT body FROM progress_posts").fetchone(),
                            (bridge.progress.FIRST_CARD_TEXT,),
                        )

                def activity(ticket):
                    assert_reserved()
                    return live

                def task_goal(text, fallback):
                    assert_reserved()
                    return fallback

                def request(*args, **kwargs):
                    assert_reserved()
                    return {"message_id": "om_first", "thread_id": "omt_first"}

                with (
                    patch.object(bridge, "verify_identity", side_effect=assert_reserved) as identity,
                    patch.object(bridge.task_goal, "ask_magpie", side_effect=task_goal) as goal,
                    patch.object(bridge.progress, "request", side_effect=request) as send,
                ):
                    self.assertTrue(bridge.automatic_first_cards(self.db, activity))
                identity.assert_called_once()
                goal.assert_called_once()
                send.assert_called_once()
                self.assertEqual(
                    self.db.execute("SELECT mode,card FROM progress_cards").fetchone(), ("card", "om_first")
                )
                self.assertEqual(
                    self.db.execute("SELECT mid,thread FROM progress_posts").fetchone(), ("om_first", "omt_first")
                )

    def test_bundle_replies_in_order_and_records_each_receipt(self):
        from types import SimpleNamespace

        files = [dict(kind="image", path="a.png"), dict(kind="file", path="a.txt")]
        uploaded = [
            dict(ok=True, kind=entry["kind"], digest=str(index), metadata={}) for index, entry in enumerate(files)
        ]
        order = []

        def text(*args, **kwargs):
            self.assert_unlocked()
            order.append("text")
            return {"message_id": "om_text"}

        def send(mid, item, **kwargs):
            self.assert_unlocked()
            order.append(item["kind"])
            return dict(ok=True, message_id="om_" + item["kind"], thread_id=None)

        with (
            patch.object(bridge.delivery, "upload_attachments_parallel", return_value=uploaded),
            patch.object(bridge.delivery, "send_uploaded_reply", side_effect=send),
            patch.object(bridge.progress, "request", side_effect=text),
            patch("sys.stdin", io.StringIO("两份附件")),
        ):
            bridge.act(self.db, TICKET, True, destination="reply-bundle", argument=SimpleNamespace(attachments=files))
        self.assertEqual(order, ["text", "image", "file"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM sent_messages").fetchone(), (3,))

    def test_optimistic_native_takeover_reserves_before_background_io(self):
        card = dict(card_id="c", message_id="om_card", card_kind="takeover", nonce="nonce", revision=1, status="active")
        stamp = self.event["create_time"]
        event = dict(
            type="card.action.trigger",
            action_tag="button",
            host="im_message",
            timestamp=stamp,
            message_id="om_card",
            operator_id=bridge.OWNER,
            chat_id=INBOX_GROUP,
            action_value=dict(action="takeover", card_id="c", nonce="nonce", revision=1),
        )
        with (
            patch.object(bridge.inbox_cards, "open_db", side_effect=lambda: sqlite3.connect(":memory:")),
            patch.object(bridge.inbox_cards, "get_card_by_message", return_value=card),
            patch.object(
                bridge.inbox_cards,
                "begin_takeover_optimistic",
                return_value=dict(card_payload={"schema": "2.0"}, nonce="next", revision=2),
            ) as begin,
            patch.object(bridge.inbox_cards, "finish_takeover") as finish,
            patch.object(bridge._callbacks, "submit") as submit,
        ):
            response = bridge.receive_card(self.db, event, int(stamp), threading.Event(), native=True)
            self.assertEqual(response["card"]["data"], {"schema": "2.0"})
            self.assertFalse(begin.call_args.kwargs["patch"])
            finish.assert_not_called()
            submit.assert_called_once()

    def test_doc_comment_claim_reply_and_replay(self):
        event = dict(
            file_type="docx",
            file_token="file",
            comment_id="comment",
            reply_id="r1",
            user_id={"open_id": bridge.OWNER},
            mentions=[bridge.BOT],
            content="请解释这段",
        )
        with patch.object(bridge.doc_comments, "reply_to_doc_comment", return_value={"state": "sent"}) as reply:
            self.assertEqual(bridge.handle_doc_comment(event, lambda prompt: "答复"), {"state": "sent"})
            self.assertIsNone(bridge.handle_doc_comment(event, lambda prompt: "重复"))
            reply.assert_called_once()

    def test_recall_cancels_staged_and_claimed(self):
        self.card()
        recalled = dict(message_id=self.event["message_id"], chat_id=bridge.OWNER_DM_CHAT)
        with patch.object(bridge.progress, "patch_card") as fade:
            self.assertFalse(bridge.handle_recalled_event(self.db, dict(recalled, chat_id=GROUP), self.cfg))
            self.assertTrue(bridge.handle_recalled_event(self.db, recalled, self.cfg))
            self.assertFalse(bridge.handle_recalled_event(self.db, recalled, self.cfg))
            self.enroll("b" * 48, dict(self.event, message_id="om_queued"), "intake")
            self.assertTrue(bridge.handle_recalled_event(self.db, dict(recalled, message_id="om_queued"), self.cfg))
        fade.assert_called_once()
        self.assertEqual(self.db.execute("SELECT DISTINCT state FROM inbox").fetchall(), [("done",)])

    def test_control_panel_is_owner_only_and_draft_copy_is_plain(self):
        now = int(self.event["create_time"])
        guest = dict(EVENT, sender_id=bridge.DELEGATE, content="@Pika /help", create_time=str(now))
        self.assertFalse(bridge.record_live(self.db, guest, bridge.JOINED, now))
        with patch.object(bridge, "post_card", return_value=("om_panel", None)) as post:
            self.assertTrue(bridge.serve_shortcut(self.db, TICKET, dict(self.event, content="/panel")))
        self.assertIn("控制台", str(post.call_args.args[1]))
        callback = dict(
            type="card.action.trigger",
            host="im_message",
            action_tag="button",
            timestamp=str(now),
            operator_id=bridge.OWNER,
            chat_id=INBOX_GROUP,
            message_id="om_draft",
            action_value=dict(action="draft_copy", card_id="draft", nonce="n", revision=1),
        )
        card = dict(
            card_id="draft",
            message_id="om_draft",
            nonce="n",
            revision=1,
            status="active",
            card_kind="send_draft",
            events_json=json.dumps(
                [dict(card_kind="send_draft", target_kind="feishu_dm", target_id="ou_recipient", draft_text="原文。")]
            ),
        )
        with (
            patch.object(bridge.inbox_cards, "open_db", side_effect=lambda: sqlite3.connect(":memory:")),
            patch.object(bridge.inbox_cards, "get_card_by_message", return_value=card),
            patch.object(bridge._callbacks, "submit") as submit,
        ):
            self.assertIsNone(
                bridge.receive_card(self.db, dict(callback, operator_id=bridge.DELEGATE), now, threading.Event())
            )
            bridge.receive_card(self.db, callback, now, threading.Event(), native=True)
            self.assertEqual(submit.call_args.args[2], "原文。")

    def test_health_file_and_consumer_escalation(self):
        from unittest.mock import Mock

        bridge.health(ready=bridge.EVENT, pump_heartbeat_ts=42, last_event_ts=41)
        while_running = json.loads((self.root / "bridge_health.json").read_text())
        self.assertIn(bridge.EVENT, while_running["ready_keys"])
        self.assertEqual(while_running["pump_heartbeat_ts"], 42)
        proc = Mock()
        proc.wait.side_effect = [subprocess.TimeoutExpired("consumer", 5), 0]
        bridge.stop_consumer(proc)
        proc.kill.assert_called_once()
        self.assertEqual([call.args for call in proc.wait.call_args_list], [(5,), (2,)])


if __name__ == "__main__":
    unittest.main()
