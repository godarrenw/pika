import contextlib
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import MagicMock, call, patch

import bridge
import card_callbacks
import progress_monitor
import telemetry
import windows


TICKET = "a" * 48
OWNER_CHAT = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
FALLBACK_CHAT = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
ERROR_TEXT = "There was a network issue connecting to the server, please try again."
LOCATION_ERROR = "FAILED_PRECONDITION (code 400): User location is not supported for the API use."


class ModuleBoundaryTest(unittest.TestCase):
    def test_card_wrapper_resolves_patched_bridge_dispatch(self):
        now = time.time_ns() // 1_000_000
        event = {
            "type": bridge.CARD_EVENT,
            "host": "im_message",
            "action_tag": "button",
            "timestamp": now,
            "action_value": {"choice": 0},
        }
        with (
            contextlib.closing(sqlite3.connect(":memory:")) as db,
            patch.object(bridge, "dispatch_card", return_value=True) as dispatch,
            patch.object(card_callbacks, "handle_card", wraps=card_callbacks.handle_card) as handler,
        ):
            self.assertTrue(bridge.handle_card(db, event, now))
        self.assertIs(handler.call_args.args[0], bridge)
        self.assertEqual(dispatch.call_args.args[2:], ({"choice": 0}, now - bridge.CARD_REPLAY_MS))

    def test_progress_wrapper_resolves_patched_bridge_first_cards(self):
        with tempfile.TemporaryDirectory() as root, patch.object(bridge, "PRIVATE", Path(root)):
            with (
                contextlib.closing(bridge.open_bridge()) as db,
                patch.object(bridge, "automatic_first_cards", return_value=True) as first,
                patch.object(progress_monitor, "quiet_updates", wraps=progress_monitor.quiet_updates) as monitor,
            ):
                self.assertTrue(bridge.quiet_updates(db))
                self.assertIs(monitor.call_args.args[0], bridge)
                self.assertIs(first.call_args.args[0], db)


class NetworkTelemetryTest(unittest.TestCase):
    def inspect(
        self,
        answer,
        *,
        user="核对任务进度",
        working=False,
        earlier=None,
        visible=True,
        turn_fields=None,
        error_item=None,
    ):
        prompt = f"飞书收件 {TICKET}/0。\n" + json.dumps({"content": user}, ensure_ascii=False)
        items = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": prompt}]},
            }
        ]
        for text in [earlier, answer] if earlier is not None else [answer]:
            blocks = text if isinstance(text, list) else [{"type": "text", "text": text}]
            items.append(
                {
                    "turnScope": {"turnItemId": "turn"},
                    "body": {"kind": "message", "role": "assistant", "blocks": blocks, "hidden": not visible},
                }
            )
        if error_item:
            items.append({"turnScope": {"turnItemId": "turn"}, "body": error_item})
        page = {
            "working": working,
            "latestTurn": {
                "itemId": "turn",
                "turn": {
                    "userItemId": "user",
                    **({"state": "completed", "outcome": "failure"} if turn_fields is None else turn_fields),
                },
            },
            "items": items,
        }
        with (
            patch.object(telemetry, "_read_history", return_value=page),
            patch.object(telemetry, "_current_options", return_value={}),
        ):
            return telemetry.inspect_live(OWNER_CHAT, TICKET)

    def test_exact_visible_terminal_answer_only(self):
        result = self.inspect(" \n⚠️ " + ERROR_TEXT + "\n")
        self.assertTrue(result["upstream_network_error"])
        self.assertEqual(result["upstream_failure_key"], OWNER_CHAT + "/turn")
        for args in (
            {"answer": ERROR_TEXT, "working": True},
            {"answer": ERROR_TEXT, "visible": False},
            {"answer": ERROR_TEXT + " Let’s fix it."},
            {"answer": '"' + ERROR_TEXT + '"'},
            {"answer": "连接恢复，已完成", "earlier": ERROR_TEXT},
            {"answer": [{"type": "text", "text": ERROR_TEXT}, {"type": "text", "text": "\n请稍后手动重试。"}]},
            {"answer": ERROR_TEXT, "user": "Repeat exactly: " + ERROR_TEXT},
            {"answer": ERROR_TEXT, "user": "请逐字复述英文网络报错。"},
            {"answer": ERROR_TEXT, "user": "请把英文网络报错原样回复。"},
            {"answer": ERROR_TEXT, "user": ERROR_TEXT},
        ):
            with self.subTest(args=args):
                self.assertFalse(self.inspect(**args)["upstream_network_error"])

    def test_structured_failure_and_normalized_long_and_short_errors(self):
        for text in (
            "⚠️ There was a network issue\nconnecting to the server,\tplease try again.",
            "There was a network issue\nconnecting to the server.",
        ):
            self.assertTrue(self.inspect(text)["upstream_network_error"])
        self.assertTrue(
            self.inspect("正在核对", turn_fields={"outcome": "failure", "error": {"code": "ECONNRESET"}})[
                "upstream_network_error"
            ]
        )
        self.assertTrue(
            self.inspect(
                "正在核对",
                error_item={"kind": "status", "failure": {"kind": "providerRejected", "detail": {"text": ERROR_TEXT}}},
            )["upstream_network_error"]
        )
        self.assertFalse(self.inspect(ERROR_TEXT, turn_fields={"outcome": "success"})["upstream_network_error"])
        self.assertFalse(
            self.inspect(ERROR_TEXT, turn_fields={"outcome": "failure", "error": {"message": "Quota exceeded"}})[
                "upstream_network_error"
            ]
        )
        self.assertFalse(
            self.inspect(
                "任务已完成",
                error_item={"kind": "status", "failure": {"kind": "providerRetrying", "detail": {"text": ERROR_TEXT}}},
            )["upstream_network_error"]
        )

    def test_native_antigravity_banner_matches_recorded_success_turn(self):
        banner = "⚠ " + ERROR_TEXT
        wrapped = banner.replace("issue connecting", "issue\n\tconnecting")
        for turn in (
            {"state": "completed", "outcome": "success", "turnId": "provider-turn"},
            {"state": "completed", "turnId": "provider-turn"},
        ):
            self.assertEqual(
                self.inspect("\n" + banner + "\n", turn_fields=turn)["upstream_failure_key"], OWNER_CHAT + "/turn"
            )
            self.assertTrue(self.inspect(wrapped, turn_fields=turn)["upstream_network_error"])
            for args in (
                {"answer": ERROR_TEXT},
                {"answer": '"' + banner + '"'},
                {"answer": banner + "\n正在诊断。"},
                {"answer": "⚠ There was a network issue connecting to the server."},
                {"answer": banner, "user": f"请回答如下内容：\n{wrapped}"},
                {"answer": "已恢复", "earlier": banner},
                {"answer": banner, "working": True},
            ):
                with self.subTest(turn=turn, args=args):
                    self.assertFalse(self.inspect(turn_fields=turn, **args)["upstream_network_error"])

    def test_location_banner_requires_exact_visible_warning_and_unquoted_input(self):
        banner = "⚠ " + LOCATION_ERROR
        wrapped = banner.replace("User location", "User\n\tlocation")
        for outcome in ("success", "failure", None):
            turn = {"state": "completed", "outcome": outcome}
            result = self.inspect(wrapped, turn_fields=turn)
            self.assertEqual(result["upstream_failure_key"], OWNER_CHAT + "/turn")
            self.assertTrue(result["upstream_network_error"])
            for args in (
                {"answer": LOCATION_ERROR},
                {"answer": banner + " Please retry."},
                {"answer": '"' + banner + '"'},
                {"answer": banner, "user": f"查看这条错误：\n{wrapped}"},
                {"answer": banner, "working": True},
                {"answer": banner, "visible": False},
                {"answer": "已恢复", "earlier": banner},
            ):
                with self.subTest(outcome=outcome, args=args):
                    self.assertFalse(self.inspect(turn_fields=turn, **args)["upstream_network_error"])

    def test_structured_error_matches_without_outcome(self):
        self.assertTrue(
            self.inspect(
                "", turn_fields={"state": "completed"}, error_item={"kind": "turn-error", "message": ERROR_TEXT}
            )["upstream_network_error"]
        )

    def test_diagnostic_request_does_not_mask_a_real_failure(self):
        user = "Explain this network issue and show how to diagnose it: " + ERROR_TEXT
        self.assertTrue(self.inspect(ERROR_TEXT, user=user)["upstream_network_error"])
        self.assertFalse(
            self.inspect("This network error means the request never reached the server.", user=user)[
                "upstream_network_error"
            ]
        )

    def test_silent_stall_requires_zero_output_tokens_and_no_visible_assistant_reply(self):
        zero_usage = {
            "window": {"tokens": 1048576},
            "used": {
                "kind": "estimate",
                "usage": {
                    "inputTokens": 274000,
                    "cacheReadInputTokens": 0,
                    "cacheCreationInputTokens": 0,
                    "outputTokens": 0,
                },
            },
        }

        def inspect_raw(items, *, working=False, turn_fields=None):
            prompt = f"飞书收件 {TICKET}/0。\n" + json.dumps({"content": "核对进展"}, ensure_ascii=False)
            all_items = [
                {
                    "itemId": "user",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": prompt}]},
                }
            ] + list(items)
            turn = {
                "userItemId": "user",
                "state": "completed",
                "outcome": "success",
                "contextUsage": zero_usage,
                **(turn_fields or {}),
            }
            page = {"working": working, "latestTurn": {"itemId": "turn", "turn": turn}, "items": all_items}
            with (
                patch.object(telemetry, "_read_history", return_value=page),
                patch.object(telemetry, "_current_options", return_value={}),
            ):
                return telemetry.inspect_live(OWNER_CHAT, TICKET)

        # True silent stall cases: empty items, reasoning-only, tool-only, hidden assistant text.
        for label, extra_items in (
            ("empty", []),
            (
                "reasoning_only",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "reasoning",
                            "blocks": [{"type": "text", "text": "thinking..."}],
                        },
                    }
                ],
            ),
            (
                "tool_only",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {"kind": "tool-call", "name": "read_file", "state": "completed"},
                    }
                ],
            ),
            (
                "hidden_assistant",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "hidden": True,
                            "blocks": [{"type": "text", "text": "internal"}],
                        },
                    }
                ],
            ),
            (
                "internal_visibility",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "visibility": "internal",
                            "blocks": [{"type": "text", "text": "internal"}],
                        },
                    }
                ],
            ),
        ):
            with self.subTest(case=label):
                res = inspect_raw(extra_items)
                self.assertTrue(res["silent_stall"])
                self.assertFalse(res["upstream_network_error"])
                self.assertEqual(res["recovery_reason"], "silent_stall")
                self.assertEqual(res["upstream_failure_key"], OWNER_CHAT + "/turn")

        # False cases: NO_REPLY or normal reply, positive outputTokens, working, cancelled, error, network banner.
        negative_cases = (
            (
                "no_reply",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "blocks": [{"type": "text", "text": "NO_REPLY"}],
                        },
                    }
                ],
                {},
            ),
            (
                "visible_reply",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "blocks": [{"type": "text", "text": "已完成"}],
                        },
                    }
                ],
                {},
            ),
            (
                "positive_output_tokens",
                [],
                {
                    "turn_fields": {
                        "contextUsage": {
                            "window": {"tokens": 1048576},
                            "used": {"kind": "estimate", "usage": {"inputTokens": 1000, "outputTokens": 12}},
                        }
                    }
                },
            ),
            (
                "report_without_output_tokens",
                [],
                {
                    "turn_fields": {
                        "contextUsage": {"used": {"kind": "report", "usedTokens": 80000, "windowTokens": 996147}}
                    }
                },
            ),
            ("still_working", [], {"working": True}),
            ("cancelled", [], {"turn_fields": {"outcome": "cancelled"}}),
            (
                "explicit_turn_error",
                [],
                {"turn_fields": {"outcome": "failure", "error": {"message": "Quota exceeded"}}},
            ),
            (
                "error_status_item",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {"kind": "status", "tone": "error", "text": "⚠ failed to construct executor"},
                    }
                ],
                {"turn_fields": {"outcome": "failure"}},
            ),
            (
                "network_banner",
                [
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "blocks": [{"type": "text", "text": "⚠ " + ERROR_TEXT}],
                        },
                    }
                ],
                {},
            ),
        )
        for label, extra_items, kwargs in negative_cases:
            with self.subTest(negative=label):
                res = inspect_raw(extra_items, **kwargs)
                self.assertFalse(res["silent_stall"])


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.object(bridge, "PRIVATE", self.root))
        stack.enter_context(patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True}))
        self.now = time.time()
        stack.enter_context(patch.object(progress_monitor.time, "time", side_effect=lambda: self.now))
        stack.enter_context(patch.object(bridge, "verify_identity", side_effect=self.assert_unlocked))
        stack.enter_context(patch.object(bridge, "finish_typing"))
        self.cards = stack.enter_context(patch.object(bridge.progress, "patch_card", side_effect=self.patch_card))
        self.send = MagicMock(side_effect=self.send_prompt)
        self.send_rpc = stack.enter_context(patch.object(windows, "send_recovery", side_effect=self.guarded_send))
        self.open = stack.enter_context(patch.object(windows, "open_window_for_target", side_effect=self.open_window))
        self.histories = {}
        self.history = stack.enter_context(patch.object(telemetry, "_read_history", side_effect=self.history_page))
        stack.enter_context(patch.object(telemetry.orca_runtime, "call", return_value={}))
        self.db = bridge.open_bridge()
        self.addCleanup(lambda: self.db.close())
        self.event = {
            "type": bridge.EVENT,
            "message_id": "om_recovery",
            "chat_id": bridge.OWNER_DM_CHAT,
            "chat_type": "p2p",
            "sender_id": bridge.OWNER,
            "sender_type": "user",
            "message_type": "text",
            "content": "核对原始任务",
            "create_time": str(int(self.now * 1000)),
        }
        self.live = {}
        self.accepted = {}
        self.activity = MagicMock(side_effect=lambda ticket: dict(self.live))
        self.activity.cache = {}
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, self.event["message_id"], json.dumps(self.event)),
            )
            bridge.conversation.register(self.db, TICKET, self.event, bridge.OWNER_SCOPE)
            windows.schema(self.db)
            self.db.execute(
                "INSERT INTO rooms VALUES ('old',?,?,?, '原窗口')",
                ("p2p/" + self.event["chat_id"], int(self.now * 1000), OWNER_CHAT),
            )
            self.db.execute("INSERT INTO routes VALUES (?,'old','first',?,'原任务')", (TICKET, int(self.now * 1000)))
            self.db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (OWNER_CHAT, TICKET))
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,card,stage,ping_at,task_origin,task_summary)
                VALUES (?,'card','om_card','正在核对',?,?,?)""",
                (TICKET, self.now + 60, json.dumps(self.event), self.event["content"]),
            )
            self.db.execute(
                """INSERT INTO progress_posts(ticket,kind,body,reserved,mid)
                VALUES (?,'card',?,0,'om_card')""",
                (TICKET, bridge.progress.FIRST_CARD_TEXT),
            )
            self.db.execute(
                """INSERT INTO work(ticket,mid,parent,question)
                VALUES ('supplement','om_supplement',?,'补充任务资料')""",
                (TICKET,),
            )

    def assert_unlocked(self):
        self.assertFalse(self.db.in_transaction)
        with contextlib.closing(sqlite3.connect(self.root / "bridge.sqlite", timeout=0)) as other:
            other.execute("BEGIN IMMEDIATE")
            other.rollback()

    def patch_card(self, *args, **kwargs):
        self.assert_unlocked()

    def open_window(self, db, **kwargs):
        self.assertIs(db, self.db)
        self.assert_unlocked()
        with db:
            db.execute(
                "INSERT OR IGNORE INTO rooms VALUES (?,?,?,?,?)",
                (kwargs["marker"], kwargs["room"], kwargs["stamp"], FALLBACK_CHAT, kwargs["title"]),
            )
        self.set_history(FALLBACK_CHAT, "initializer")
        return {"marker": kwargs["marker"], "session": FALLBACK_CHAT}

    def history_page(self, session, deadline, limit, *, ticket=None):
        self.assert_unlocked()
        return self.histories[session]

    def set_history(self, session, item, *, working=False, queued=None, turn=None):
        self.histories[session] = {
            "working": working,
            "queuedMessages": queued or [],
            "hasOlder": False,
            "latestTurn": {"itemId": item, "turn": {"turnId": turn or item}},
        }

    def guarded_send(self, session, prompt, request_id, *, before_send):
        if not before_send():
            raise windows.RecoverySendCancelled()
        return self.send(session, prompt, request_id)

    def send_prompt(self, session, prompt, request_id):
        self.assert_unlocked()
        current = (session, prompt)
        self.assertEqual(self.accepted.setdefault(request_id, current), current)
        return {"orcaSessionId": session, "requestId": request_id}

    def failure(self, turn, session=OWNER_CHAT):
        self.set_history(session, turn)
        (owner,) = self.db.execute("SELECT owner_chat FROM work WHERE ticket=?", (TICKET,)).fetchone()
        self.live = {
            "upstream_network_error": True,
            "upstream_failure_key": f"{session}/{turn}",
            "owner_turn_identity": telemetry.history_turn_identity(self.histories[owner]),
            "session_idle_seconds": 1000,
            "worker_terminal_state": "failed",
        }
        bridge.quiet_updates(self.db, self.activity)

    def state(self):
        return self.db.execute(
            """SELECT stage,attempts,next_retry_at,fallback_session
            FROM upstream_recoveries WHERE ticket=?""",
            (TICKET,),
        ).fetchone()

    def retry_original(self):
        self.failure("original")
        self.now += 10
        self.failure("original")

    def group_event(self, sender=bridge.OWNER):
        self.event.update(
            chat_type="group",
            chat_id="oc_external",
            sender_id=sender,
            root_id="om_root",
            _verified_topic="om_root",
            _active_topic=True,
        )
        with self.db:
            self.db.execute("UPDATE inbox SET event=? WHERE ticket=?", (json.dumps(self.event), TICKET))
            self.db.execute(
                "UPDATE work SET scope=? WHERE ticket=?", (json.dumps(["group", "oc_external", "om_root"]), TICKET)
            )
            self.db.execute("UPDATE rooms SET room='group/oc_external' WHERE marker='old'")

    def test_active_external_group_member_cannot_schedule_or_consume_a_saved_recovery(self):
        self.failure("original")
        self.group_event(sender="ou_member")
        self.assertTrue(bridge.accepts(self.event, bridge.JOINED, True, True))
        self.now += 10
        bridge.quiet_updates(self.db)
        self.assertIsNone(self.state())
        self.failure("original")
        with self.db:
            self.db.execute("UPDATE progress_cards SET mode='text' WHERE ticket=?", (TICKET,))
        self.failure("original")
        self.assertIsNone(self.state())
        self.send.assert_not_called()
        self.open.assert_not_called()

    def test_manual_continuation_revokes_due_retry_even_when_item_id_stays_the_same(self):
        for change in ({"working": True}, {"queued": [{"text": "主人排队续跑"}]}, {"turn": "manual-turn"}):
            with self.subTest(change=change):
                self.failure("original")
                self.now += 10
                self.set_history(OWNER_CHAT, "original", **change)
                bridge.quiet_updates(self.db, self.activity)
                self.assertIsNone(self.state())
                self.send.assert_not_called()
                self.open.assert_not_called()
                self.assertEqual(
                    self.db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
                    (None,),
                )

    def test_manual_continuation_during_fallback_launch_revokes_dispatch(self):
        self.retry_original()

        def open_while_owner_resumes(db, **kwargs):
            opened = self.open_window(db, **kwargs)
            self.set_history(OWNER_CHAT, "manual", working=True)
            return opened

        self.open.side_effect = open_while_owner_resumes
        self.failure("retry")
        self.assertIsNone(self.state())
        self.send.assert_called_once()
        self.open.assert_called_once()

    def test_manual_continuation_between_preflight_and_socket_write_never_sends(self):
        self.failure("original")
        self.now += 10

        def owner_resumes(session, prompt, request_id, *, before_send):
            self.set_history(OWNER_CHAT, "manual", working=True)
            return self.guarded_send(session, prompt, request_id, before_send=before_send)

        self.send_rpc.side_effect = owner_resumes
        bridge.quiet_updates(self.db)
        self.assertIsNone(self.state())
        self.send.assert_not_called()

    def test_owner_queue_arriving_before_fallback_socket_write_prevents_dispatch(self):
        self.retry_original()

        def owner_queues(session, prompt, request_id, *, before_send):
            self.set_history(OWNER_CHAT, "retry", queued=[{"text": "主人续跑"}])
            return self.guarded_send(session, prompt, request_id, before_send=before_send)

        self.send_rpc.side_effect = owner_queues
        self.failure("retry")
        self.assertIsNone(self.state())
        self.send.assert_called_once()
        self.open.assert_called_once()

    def test_unsubmitted_fallback_restores_generation_when_worker_lookup_goes_offline(self):
        from test_telemetry_triage import cli_result

        self.retry_original()

        def open_then_bind_worker(db, **kwargs):
            result = self.open_window(db, **kwargs)
            with db:
                db.execute("UPDATE work SET worker='dispatch:ctx_example' WHERE ticket=?", (TICKET,))
            return result

        self.open.side_effect = open_then_bind_worker
        with patch.object(telemetry.subprocess, "run", side_effect=OSError("worker lookup unavailable")):
            self.failure("retry")
        self.assertEqual(self.state(), ("fallback_opening", 2, self.now + 10, FALLBACK_CHAT))
        self.assertEqual(self.db.execute("SELECT generation FROM work WHERE ticket=?", (TICKET,)).fetchone(), (0,))
        self.send.assert_called_once()

        self.now += 10
        with patch.object(telemetry.subprocess, "run", return_value=cli_result({"dispatch": {"status": "completed"}})):
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.open.assert_called_once()
        self.assertEqual(self.send.call_count, 2)

    def test_worker_failure_uses_original_window_turn_for_retry_fence(self):
        self.set_history(OWNER_CHAT, "task")
        self.failure("child-failure", FALLBACK_CHAT)
        self.assertEqual(self.state()[0], "retry_scheduled")
        self.now += 10
        self.set_history(OWNER_CHAT, "manual")
        bridge.quiet_updates(self.db, self.activity)
        self.assertIsNone(self.state())
        self.send.assert_not_called()

    def test_supplement_linked_while_fallback_is_in_flight_uses_new_window(self):
        self.retry_original()
        supplement = "c" * 48
        extra = dict(
            self.event,
            message_id="om_extra",
            reply_to=self.event["message_id"],
            create_time=str(int(self.now * 1000)),
            content="补充：检查手机端",
        )
        bridge.sent_schema(self.db)
        bridge.choices.schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                (supplement, extra["message_id"], json.dumps(extra)),
            )
            bridge.conversation.register(self.db, supplement, extra, bridge.OWNER_SCOPE)

        def receive_supplement(session, prompt, request_id):
            self.assertEqual(self.state()[3], FALLBACK_CHAT)
            self.assertTrue(bridge.link_supplement(self.db, supplement, extra, silent=True))
            return self.send_prompt(session, prompt, request_id)

        self.send.side_effect = receive_supplement
        with (
            patch.object(bridge, "_runtime_wake", MagicMock()),
            patch.object(bridge._acks, "submit"),
            patch.object(bridge._callbacks, "submit") as callback,
            patch.object(bridge, "quoted_message", return_value=None),
        ):
            self.failure("retry")
        callback.assert_called_once()
        with patch.object(windows, "send", side_effect=lambda *args, **kwargs: self.assert_unlocked()) as sent:
            callback.call_args.args[0]()
        self.assertEqual(sent.call_args.args[0], FALLBACK_CHAT)
        self.assertEqual(
            self.db.execute(
                """SELECT ticket,session FROM routes JOIN rooms USING(marker)
            WHERE ticket IN (?,?) ORDER BY ticket""",
                (TICKET, supplement),
            ).fetchall(),
            [(TICKET, FALLBACK_CHAT), (supplement, FALLBACK_CHAT)],
        )
        self.assertEqual(
            windows._anchor(self.db, "p2p/" + self.event["chat_id"], extra, group=False),
            windows.ticket_marker(self.db, TICKET),
        )
        self.assertEqual(
            windows._anchor(self.db, "p2p/" + self.event["chat_id"], {"reply_to": extra["message_id"]}, group=False),
            windows.ticket_marker(self.db, TICKET),
        )
        self.assertIsNone(windows._anchor(self.db, "p2p/oc_other", {"reply_to": extra["message_id"]}, group=False))
        self.assertIn("补充：检查手机端", [entry["text"] for entry in bridge.conversation.additions(self.db, TICKET)])

    def test_replies_to_migrated_follow_keep_anchoring_in_the_same_room(self):
        self.group_event()
        self.retry_original()
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES ('supplement','om_supplement','{}','linked')"
            )
            self.db.execute("INSERT INTO routes VALUES ('supplement','old','follow',?,'补充')", (int(self.now * 1000),))
        self.failure("retry")
        marker = windows.ticket_marker(self.db, TICKET)
        self.assertEqual(windows.ticket_marker(self.db, "supplement"), marker)
        previous = "om_supplement"
        for ticket, mid in (("first-reply", "om_first_reply"), ("second-reply", "om_second_reply")):
            reply = dict(self.event, message_id=mid, reply_to=previous, content="接着补充")
            with self.db:
                self.db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                    (ticket, mid, json.dumps(reply)),
                )
            self.assertEqual(windows.route(self.db, ticket, reply, owner_id=bridge.OWNER), marker)
            self.assertEqual(
                self.db.execute("SELECT method FROM routes WHERE ticket=?", (ticket,)).fetchone(), ("reply-anchor",)
            )
            previous = mid
        self.assertIsNone(windows._anchor(self.db, "group/oc_other", {"reply_to": previous}, group=True))
        with self.db:
            windows.mark_private(self.db, TICKET, scope="ticket")
        self.assertIsNone(windows._anchor(self.db, "group/oc_external", {"reply_to": previous}, group=True))

    def test_delayed_preclaim_cannot_restore_original_owner_or_resend(self):
        self.retry_original()
        bridge.preclaim_schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO preclaim_dispatch(ticket,payload) VALUES (?,?)",
                (TICKET, json.dumps({"ticket": TICKET, "content": self.event["content"]})),
            )

        def delayed_materialize(db, marker):
            self.assertEqual(marker, "old")
            self.failure("retry")
            return OWNER_CHAT

        with (
            patch.object(windows, "materialize", side_effect=delayed_materialize),
            patch.object(bridge, "apply_saved_preference"),
            patch.object(bridge, "hand_to_chat") as hand,
        ):
            bridge.deliver(self.db, bridge.config())
            bridge.deliver(self.db, bridge.config())
        self.assertEqual(
            self.db.execute(
                """SELECT owner_chat,session FROM work
            JOIN routes USING(ticket) JOIN rooms USING(marker) WHERE ticket=?""",
                (TICKET,),
            ).fetchone(),
            (FALLBACK_CHAT, FALLBACK_CHAT),
        )
        self.assertEqual(
            self.db.execute("SELECT delivered FROM preclaim_dispatch WHERE ticket=?", (TICKET,)).fetchone(), (1,)
        )
        hand.assert_not_called()
        with patch.dict(os.environ, {"ORCA_AGENT_SESSION_ID": OWNER_CHAT}):
            with self.assertRaisesRegex(ValueError, "收件窗口不匹配"):
                bridge.act(self.db, TICKET, False)

    def test_group_private_receipt_follows_confirmed_fallback_route(self):
        self.group_event()
        self.retry_original()
        self.failure("retry")
        bridge.sent_schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO sent_messages VALUES ('om_receipt',?,?, 'owner-reply',?)",
                (TICKET, self.event["message_id"], bridge.OWNER_DM_CHAT),
            )
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (TICKET,))
        with patch.dict(os.environ, {"ORCA_AGENT_SESSION_ID": FALLBACK_CHAT}):
            self.assertEqual(
                bridge.private_receipt_route(self.db, TICKET), (self.event["message_id"], "oc_external", "om_root")
            )
        with patch.dict(os.environ, {"ORCA_AGENT_SESSION_ID": OWNER_CHAT}):
            with self.assertRaisesRegex(ValueError, "缺少原窗口"):
                bridge.private_receipt_route(self.db, TICKET)

    def test_interrupt_stops_both_windows_after_fallback_send_crash(self):
        self.retry_original()

        def crash_after_fallback_send(session, prompt, request_id):
            self.assertEqual(self.state(), ("fallback_dispatching", 2, 0, FALLBACK_CHAT))
            self.send_prompt(session, prompt, request_id)
            raise SystemExit("simulated daemon exit before fallback receipt")

        self.send.side_effect = crash_after_fallback_send
        with self.assertRaises(SystemExit):
            self.failure("retry")
        self.db.close()
        self.db = bridge.open_bridge()

        def stop(session, *args, **kwargs):
            self.assert_unlocked()
            if session == OWNER_CHAT:
                raise ConnectionError("原会话不可达")

        with patch.object(windows, "send", side_effect=stop) as stop_send:
            with self.assertRaises(ConnectionError):
                bridge.interrupt_ticket(self.db, TICKET, "已取消")
        message = "已取消 请停止处理票据 " + TICKET + "。"
        self.assertEqual(
            stop_send.call_args_list, [call(OWNER_CHAT, message, now=True), call(FALLBACK_CHAT, message, now=True)]
        )
        self.assertIsNone(self.state())
        bridge.quiet_updates(self.db)
        self.assertEqual(self.send.call_count, 2)

    def test_fallback_window_is_durable_before_building_prompt_and_reused_after_restart(self):
        self.retry_original()

        def crash_before_prompt(*args):
            self.assertEqual(self.state(), ("fallback_opening", 2, 0, FALLBACK_CHAT))
            self.assert_unlocked()
            raise SystemExit("simulated daemon exit before fallback prompt")

        with patch.object(progress_monitor, "_fallback_prompt", side_effect=crash_before_prompt):
            with self.assertRaises(SystemExit):
                self.failure("retry")
        self.db.close()
        self.db = bridge.open_bridge()
        bridge.quiet_updates(self.db)
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.open.assert_called_once()
        self.assertEqual(self.send.call_count, 2)

    def lose_fallback_receipt(self):
        self.retry_original()

        def crash(session, prompt, request_id):
            self.send_prompt(session, prompt, request_id)
            raise SystemExit("simulated daemon exit before fallback receipt")

        self.send.side_effect = crash
        with self.assertRaises(SystemExit):
            self.failure("retry")
        self.send.side_effect = self.send_prompt
        self.db.close()
        self.db = bridge.open_bridge()
        return self.send.call_args.args[1:]

    def test_restart_reconciles_accepted_fallback_after_owner_advanced(self):
        prompt, request_id = self.lose_fallback_receipt()
        self.set_history(OWNER_CHAT, "manual", queued=[{"text": "主人另行排队"}])
        fallback = self.histories[FALLBACK_CHAT]
        fallback.update(working=True, hasOlder=True, window={"oldest": {"sequence": 31}})
        older = {
            "ok": True,
            "page": {
                "items": [
                    {
                        "itemId": "orca:sent",
                        "body": {"role": "user", "kind": "message", "blocks": [{"type": "text", "text": prompt}]},
                    }
                ],
                "submissions": [{"clientMessageId": "sent", "dispatchState": "accepted"}],
                "hasOlder": False,
            },
        }
        with patch.object(telemetry, "_read", return_value=older) as read:
            bridge.quiet_updates(self.db)
        self.assertEqual(read.call_args.kwargs["direction"], "before")
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.assertEqual(
            self.db.execute(
                """SELECT owner_chat,session,r.request_id FROM work
            JOIN routes USING(ticket) JOIN rooms USING(marker) JOIN upstream_recoveries r USING(ticket)
            WHERE ticket=?""",
                (TICKET,),
            ).fetchone(),
            (FALLBACK_CHAT, FALLBACK_CHAT, request_id),
        )
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_FALLBACK)
        self.assertEqual(self.send.call_count, 2)

    def test_restart_preserves_unverifiable_fallback_until_absence_is_confirmed(self):
        prompt, request_id = self.lose_fallback_receipt()
        self.set_history(OWNER_CHAT, "manual", working=True)
        self.histories[FALLBACK_CHAT] = {}
        bridge.quiet_updates(self.db)
        self.assertEqual(
            self.db.execute("SELECT request_id,prompt FROM upstream_recoveries WHERE ticket=?", (TICKET,)).fetchone(),
            (request_id, prompt),
        )
        self.set_history(FALLBACK_CHAT, "initializer")
        bridge.quiet_updates(self.db)
        self.assertIsNone(self.state())
        self.assertEqual(
            self.db.execute("SELECT owner_chat,generation FROM work WHERE ticket=?", (TICKET,)).fetchone(),
            (OWNER_CHAT, 0),
        )
        self.assertEqual(self.send.call_count, 2)

    def test_lost_fallback_receipt_waits_for_socket_and_reconciles_without_resending(self):
        self.retry_original()

        def send_then_lose_receipt(session, prompt, request_id, *, before_send):
            if session == FALLBACK_CHAT and self.send_rpc.call_count > 2:
                raise ConnectionRefusedError("Orca socket offline")
            self.guarded_send(session, prompt, request_id, before_send=before_send)
            self.histories[session] = {}
            raise windows.RecoverySendUncertain()

        self.send_rpc.side_effect = send_then_lose_receipt
        self.failure("retry")
        self.assertEqual(self.state(), ("fallback_reconciling", 2, self.now + 10, FALLBACK_CHAT))
        _, prompt, request_id = self.send.call_args.args
        self.db.close()
        self.db = bridge.open_bridge()
        self.now += 10
        bridge.quiet_updates(self.db)
        self.assertEqual(self.state(), ("fallback_reconciling", 2, self.now + 10, FALLBACK_CHAT))
        self.assertEqual(
            self.db.execute("SELECT request_id,prompt FROM upstream_recoveries WHERE ticket=?", (TICKET,)).fetchone(),
            (request_id, prompt),
        )
        self.assertEqual(
            self.db.execute("SELECT finish_color FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(), (None,)
        )
        self.set_history(FALLBACK_CHAT, "initializer")
        self.now += 10
        bridge.quiet_updates(self.db)
        self.assertEqual(self.state(), ("fallback_reconciling", 2, self.now + 10, FALLBACK_CHAT))
        self.set_history(OWNER_CHAT, "manual", working=True)
        self.set_history(
            FALLBACK_CHAT,
            "accepted",
            queued=[{"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": prompt}]}}],
        )
        self.now += 10
        bridge.quiet_updates(self.db)
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.assertEqual(
            self.db.execute(
                """SELECT owner_chat,session,r.request_id FROM work
            JOIN routes USING(ticket) JOIN rooms USING(marker) JOIN upstream_recoveries r USING(ticket)
            WHERE ticket=?""",
                (TICKET,),
            ).fetchone(),
            (FALLBACK_CHAT, FALLBACK_CHAT, request_id),
        )
        self.assertEqual(self.send_rpc.call_count, 2)

    def test_manual_retry_waits_for_both_uncertain_windows_before_enqueuing(self):
        self.lose_fallback_receipt()
        stopped = []

        def stop(_bridge, session, ticket, *, confirm):
            self.assert_unlocked()
            self.assertTrue(confirm)
            self.assertEqual(ticket, TICKET)
            self.assertEqual(self.db.execute("SELECT count(*) FROM inbox").fetchone(), (1,))
            stopped.append(session)
            return permit_fallback or session == OWNER_CHAT

        picker = "om_picker"
        value = {"ticket": TICKET, "argument": "sol"}
        with self.db:
            self.db.execute(
                "INSERT INTO progress_retry_pickers(mid,ticket,source_card) VALUES (?,?,?)", (picker, TICKET, "om_card")
            )
        for via in ("slash", "card"):
            with self.subTest(via=via):
                if via == "slash":

                    def queue():
                        return bridge.queue_slash_retry(
                            self.db,
                            "manual",
                            dict(self.event, message_id="om_manual", content="/retry sol"),
                            "sol",
                            explicit_origin_ticket=TICKET,
                        )[0]
                else:

                    def queue():
                        return bridge.queue_progress_retry(self.db, {"message_id": picker}, value, self.event)

                permit_fallback = via == "card"
                with (
                    patch.object(progress_monitor, "stop_recovery_window", side_effect=stop),
                    patch.object(bridge, "replace_control_card"),
                ):
                    self.assertEqual(queue(), permit_fallback)
                self.assertEqual(stopped, [OWNER_CHAT, FALLBACK_CHAT])
                stopped.clear()
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (1,))

    def test_manual_retry_aborts_when_cancel_receipt_is_not_confirmed_in_history(self):
        self.set_history(OWNER_CHAT, "old", working=True)
        page = self.histories[OWNER_CHAT]
        page["fence"] = 1
        page["latestTurn"]["turn"]["userItemId"] = "old-prompt"
        page["items"] = [
            {
                "itemId": "old-prompt",
                "body": {
                    "kind": "message",
                    "role": "user",
                    "blocks": [{"type": "text", "text": f"飞书收件 {TICKET}/0。"}],
                },
            }
        ]
        with (
            patch.object(windows.orca_runtime, "mutate_session", return_value={"cancelled": True}) as stop,
            patch.object(progress_monitor.time, "sleep"),
        ):
            queued, _ = bridge.queue_slash_retry(
                self.db,
                "manual",
                dict(self.event, message_id="om_manual", content="/retry sol"),
                "sol",
                explicit_origin_ticket=TICKET,
            )
        self.assertFalse(queued)
        stop.assert_called_once()
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (0,))

    def test_manual_retry_requires_confirmed_worker_stop_even_when_window_is_idle(self):
        self.set_history(OWNER_CHAT, "idle")
        picker = "om_picker"
        value = {"ticket": TICKET, "argument": "sol"}
        slash = dict(self.event, message_id="om_manual", content="/retry sol")
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:old' WHERE ticket=?", (TICKET,))
            self.db.execute(
                "INSERT INTO progress_retry_pickers(mid,ticket,source_card) VALUES (?,?,?)", (picker, TICKET, "om_card")
            )
        receipt = {"dispatchId": "old", "state": "stop_unknown", "processAction": "closed_agent_terminal"}
        with (
            patch.object(windows, "cli", return_value=receipt) as stop,
            patch.object(bridge, "notice", side_effect=lambda *args: self.assert_unlocked()) as notice,
            patch.object(bridge, "replace_control_card") as replace,
        ):
            self.assertEqual(
                bridge.queue_slash_retry(self.db, "manual", slash, "sol", explicit_origin_ticket=TICKET),
                (False, bridge.RETRY_STOP_UNCONFIRMED),
            )
            self.assertFalse(bridge.queue_progress_retry(self.db, {"message_id": picker}, value, self.event))
            self.assertEqual(stop.call_args_list, [call("orchestration", "worker-stop", "--dispatch", "old")] * 2)
            self.assertEqual(notice.call_args.args[0]["_progress_reply_to"], picker)
            self.assertEqual(notice.call_args.args[1], bridge.RETRY_STOP_UNCONFIRMED)
            replace.assert_not_called()
            self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (0,))
            self.assertEqual(
                self.db.execute("SELECT selected FROM progress_retry_pickers WHERE mid=?", (picker,)).fetchone(),
                (None,),
            )
            receipt["state"] = "stopped"
            self.assertTrue(bridge.queue_progress_retry(self.db, {"message_id": picker}, value, self.event))
            replace.assert_called_once()
            self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (1,))

    def test_interrupt_cancels_matching_turns_and_removes_only_matching_queued_messages(self):
        self.retry_original()

        def simulate_inflight(session, prompt, request_id):
            self.send_prompt(session, prompt, request_id)
            raise SystemExit("simulated exit before fallback receipt")

        self.send.side_effect = simulate_inflight
        with self.assertRaises(SystemExit):
            self.failure("retry")
        for index, session in enumerate((OWNER_CHAT, FALLBACK_CHAT), 1):
            self.set_history(session, f"last-{index}", working=True)
            page = self.histories[session]
            page["fence"] = index
            page["latestTurn"]["turn"]["userItemId"] = "user"
            task = {
                "kind": "message",
                "role": "user",
                "blocks": [{"type": "text", "text": f"飞书收件 {TICKET}/网络恢复。"}],
            }
            other = dict(task, blocks=[{"type": "text", "text": "不相关的任务"}])
            page["items"] = [{"itemId": "user", "body": task}]
            page["queuedMessages"] = [{"messageId": "cancel", "body": task}, {"messageId": "retain", "body": other}]

        def rpc(method, params, timeout):
            self.assert_unlocked()
            self.assertEqual(timeout, 4)
            self.assertIn("payloadFingerprint", params["envelope"])
            if method == "agentSession.cancel":
                return {"ok": True, "value": {"cancelled": True}}
            return {"ok": True, "value": {"deleted": True}}

        with (
            patch.object(windows.orca_runtime, "call", side_effect=rpc) as invoked,
            patch.object(windows, "send") as sent,
        ):
            self.assertTrue(bridge.interrupt_ticket(self.db, TICKET, "已取消"))
        sent.assert_not_called()
        self.assertEqual(
            [
                (method, args["envelope"]["sessionId"], args.get("messageId") or args.get("turnId"))
                for method, args in (record.args for record in invoked.call_args_list)
            ],
            [
                ("agentSession.queuedMessageDelete", OWNER_CHAT, "cancel"),
                ("agentSession.cancel", OWNER_CHAT, "last-1"),
                ("agentSession.queuedMessageDelete", FALLBACK_CHAT, "cancel"),
                ("agentSession.cancel", FALLBACK_CHAT, "last-2"),
            ],
        )

    def test_private_and_manual_retry_keep_old_writes_fenced(self):
        self.group_event()
        self.retry_original()
        self.failure("retry")
        with patch.dict(os.environ, {"PIKA_WORK_GENERATION": "1"}):
            bridge.act(self.db, TICKET, True, private=True)
        self.assertEqual(self.state(), ("superseded", 2, 0, FALLBACK_CHAT))
        with patch.dict(os.environ, {"PIKA_WORK_GENERATION": "0"}):
            with self.assertRaisesRegex(ValueError, "执行者已变更"):
                bridge.act(self.db, TICKET, True, destination="attach", argument="dispatch:stale")
            with contextlib.redirect_stdout(io.StringIO()):
                bridge.act(self.db, TICKET, True, destination="updates")
        self.assertEqual(self.db.execute("SELECT seen FROM work WHERE ticket='supplement'").fetchone(), (0,))
        queued, _ = bridge.queue_slash_retry(
            self.db,
            "manual",
            dict(self.event, message_id="om_manual", content="/retry sol"),
            "sol",
            explicit_origin_ticket=TICKET,
        )
        self.assertTrue(queued)
        self.assertEqual(self.state()[3], FALLBACK_CHAT)
        with patch.dict(os.environ, {"PIKA_WORK_GENERATION": "1"}):
            with self.assertRaisesRegex(ValueError, "执行者已变更"):
                bridge.act(self.db, TICKET, True, destination="attach", argument="dispatch:stale")

    def test_float_progress_commits_cached_summary_origin_before_totem_and_feishu(self):
        with self.db:
            self.db.execute("UPDATE progress_cards SET task_origin=NULL,message_count=8 WHERE ticket=?", (TICKET,))

        def post(*args):
            self.assert_unlocked()
            return "om_floated", None

        with (
            patch.object(bridge, "ticket_totem_label", side_effect=lambda *a, **k: self.assert_unlocked()) as totem,
            patch.object(bridge, "post_card", side_effect=post),
        ):
            self.assertTrue(bridge.float_progress(self.db, TICKET, self.event, "新进展", None, None, None))
        totem.assert_called_once()
        self.cards.assert_called_once()
        self.assertEqual(
            self.db.execute("SELECT card FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(), ("om_floated",)
        )

    def test_orange_translation_refresh_keeps_retry_controls_and_releases_sqlite(self):
        self.retry_original()
        self.failure("retry")
        with self.db:
            self.db.execute("UPDATE progress_cards SET task_origin=NULL WHERE ticket=?", (TICKET,))
            self.db.execute("INSERT OR REPLACE INTO progress_live VALUES (?,?,?,?)", (TICKET, None, None, "Retrying"))
        with (
            patch.object(bridge, "progress_live_pending", return_value=False),
            patch.object(
                bridge,
                "progress_live_display",
                return_value={"live_detail": None, "plan_text": None, "milestone": "重试中"},
            ),
        ):
            self.failure("fallback", FALLBACK_CHAT)
            with self.db:
                self.db.execute(
                    "UPDATE progress_cards SET task_origin=NULL, live_translation=NULL WHERE ticket=?", (TICKET,)
                )
                self.db.execute(
                    "INSERT OR REPLACE INTO progress_live VALUES (?,?,?,?)", (TICKET, None, None, "Retrying")
                )
            self.cards.reset_mock()
            bridge.refresh_progress_translation(self.db, TICKET)
        self.cards.assert_called_once()
        self.assertEqual(self.cards.call_args.kwargs["header_template"], "orange")
        self.assertEqual(self.cards.call_args.kwargs["controls"], "dm")

    def test_text_mode_fuse_notifies_once_with_no_write_lock(self):
        with self.db:
            self.db.execute("UPDATE progress_cards SET mode='text' WHERE ticket=?", (TICKET,))
        self.now += 8
        self.retry_original()
        self.failure("retry")

        def notify(args, env):
            self.assert_unlocked()
            self.assertIn("--text=" + progress_monitor.UPSTREAM_FUSED_REPLY, args)
            return {"message_id": "om_fused"}

        with (
            patch.object(bridge.progress, "_resolve_direct_client", return_value=None),
            patch.object(bridge.progress, "request", side_effect=notify) as sent,
        ):
            self.failure("fallback", FALLBACK_CHAT)
            bridge.quiet_updates(self.db, self.activity)
        sent.assert_called_once()
        self.cards.assert_not_called()

    def test_expired_text_fuse_notice_is_sealed_without_sending_again(self):
        with self.db:
            self.db.execute("UPDATE progress_cards SET mode='text' WHERE ticket=?", (TICKET,))
        self.now += 8
        self.retry_original()
        self.failure("retry")
        with (
            patch.object(bridge, "environment", return_value={}),
            patch.object(bridge.progress, "_resolve_direct_client", return_value=None),
            patch.object(bridge.progress, "request", side_effect=ConnectionError()) as sent,
        ):
            self.failure("fallback", FALLBACK_CHAT)
        self.assertGreater(sent.call_count, 0)
        self.now += bridge.progress.RETRY_WINDOW
        with patch.object(bridge.progress, "post") as resend:
            self.assertTrue(bridge.quiet_updates(self.db))
            self.assertFalse(bridge.quiet_updates(self.db))
        resend.assert_not_called()
        self.assertEqual(
            self.db.execute("SELECT operation FROM progress_uncertain WHERE ticket=?", (TICKET,)).fetchone(),
            ("upstream-finish",),
        )

    def test_location_banner_retries_after_ten_seconds_then_uses_magpie(self):
        def location_failure(turn):
            self.set_history(OWNER_CHAT, turn)
            page = self.histories[OWNER_CHAT]
            page["latestTurn"]["turn"].update(userItemId="user", state="completed", outcome="success")
            page["items"] = [
                {
                    "itemId": "user",
                    "body": {
                        "kind": "message",
                        "role": "user",
                        "blocks": [
                            {"type": "text", "text": f"飞书收件 {TICKET}/0。\n" + '{"content":"核对原始任务"}'},
                        ],
                    },
                },
                {
                    "turnScope": {"turnItemId": turn},
                    "body": {
                        "kind": "message",
                        "role": "assistant",
                        "blocks": [{"type": "text", "text": "⚠ " + LOCATION_ERROR}],
                    },
                },
            ]
            with (
                patch.object(telemetry, "_read_history", return_value=page),
                patch.object(telemetry, "_current_options", return_value={}),
            ):
                self.live = telemetry.inspect_live(OWNER_CHAT, TICKET)
            bridge.quiet_updates(self.db, self.activity)

        location_failure("original")
        self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
        self.now += 9
        location_failure("original")
        self.send.assert_not_called()
        self.now += 1
        location_failure("original")
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertEqual(self.send.call_args.args[0], OWNER_CHAT)
        location_failure("retried")
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.assertEqual(self.open.call_args.kwargs["agent"], "codex")
        self.assertEqual(self.open.call_args.kwargs["model"], "group/6.2-sol-flash-fallback")

    def test_two_attempts_then_orange_card_and_manual_retry(self):
        self.failure("original")
        self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRY_WAITING)
        self.assertIsNone(self.cards.call_args.kwargs.get("header_template"))
        self.now += 9.99
        self.failure("original")
        self.send.assert_not_called()
        self.now += 0.02
        self.failure("original")
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertEqual(self.send.call_args.args[0], OWNER_CHAT)
        self.assertIn(f"bridge.py reply {TICKET}", self.send.call_args.args[1])
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRIED)
        self.open.assert_not_called()

        self.failure("retried")
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.assertEqual(self.open.call_args.kwargs["agent"], "codex")
        self.assertEqual(self.open.call_args.kwargs["model"], "group/6.2-sol-flash-fallback")
        self.assertEqual(self.open.call_args.kwargs["effort"], "medium")
        self.assertEqual(self.send.call_args.args[0], FALLBACK_CHAT)
        prompt = self.send.call_args.args[1]
        payload = json.loads(prompt.splitlines()[-1])
        self.assertEqual((payload["ticket"], payload["content"]), (TICKET, self.event["content"]))
        self.assertEqual(payload["supplements"][0]["text"], "补充任务资料")
        self.assertIn(f"bridge.py reply {TICKET}", prompt)
        self.assertIn("PIKA_WORK_GENERATION=1", prompt)
        self.assertEqual(
            self.db.execute("SELECT owner_chat,worker FROM work WHERE ticket=?", (TICKET,)).fetchone(),
            (FALLBACK_CHAT, None),
        )
        with patch.dict(os.environ, {"PIKA_WORK_GENERATION": "0"}):
            with self.assertRaisesRegex(ValueError, "执行者已变更"):
                bridge.act(self.db, TICKET, True, destination="attach", argument="dispatch:stale")
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_FALLBACK)

        with patch.object(bridge, "finish_progress", wraps=bridge.finish_progress) as finish:
            self.failure("fallback", FALLBACK_CHAT)
            self.failure("fallback", FALLBACK_CHAT)
            self.assertEqual(finish.call_count, 1)
        self.assertEqual(self.state(), ("fused", 2, 0, FALLBACK_CHAT))
        self.assertEqual(self.cards.call_args.kwargs["header_template"], "orange")
        self.assertEqual(self.cards.call_args.kwargs["controls"], "dm")
        self.assertIsNotNone(
            bridge.progress_target(
                self.db,
                {"operator_id": bridge.OWNER, "chat_id": bridge.OWNER_DM_CHAT, "message_id": "om_card"},
                {"action": "progress_retry", "ticket": TICKET},
            )
        )
        self.assertEqual(self.send.call_count, 2)
        self.open.assert_called_once()

        queued, _ = bridge.queue_slash_retry(
            self.db,
            "manual",
            dict(self.event, message_id="om_manual", content="/retry sol"),
            "sol",
            explicit_origin_ticket=TICKET,
        )
        self.assertTrue(queued)
        self.assertEqual(self.state()[0], "superseded")

    def test_reopens_database_before_deadline_and_reuses_key_after_lost_commit(self):
        self.failure("original")
        with self.db:
            self.db.execute("ALTER TABLE upstream_recoveries DROP COLUMN retry_worker")
            self.db.execute("ALTER TABLE upstream_recoveries DROP COLUMN compact_operation_id")
        self.db.close()
        self.db = bridge.open_bridge()
        self.assertEqual(self.db.execute("PRAGMA user_version").fetchone(), (20261212,))
        self.now += 9
        bridge.quiet_updates(self.db)
        self.send.assert_not_called()
        self.now += 1

        def crash_after_acceptance(session, prompt, request_id):
            self.send_prompt(session, prompt, request_id)
            raise SystemExit("simulated daemon exit before SQLite writeback")

        self.send.side_effect = crash_after_acceptance
        with self.assertRaises(SystemExit):
            bridge.quiet_updates(self.db)
        self.assertEqual(self.state()[0], "retry_dispatching")
        first_send = self.send.call_args
        self.db.close()
        self.db = bridge.open_bridge()
        self.send.side_effect = self.send_prompt
        bridge.quiet_updates(self.db)
        self.assertEqual(self.send.call_args, first_send)
        self.assertEqual(len(self.accepted), 1)
        self.assertEqual(self.state()[0], "retried")
        self.failure("original")
        self.open.assert_not_called()
        self.assertEqual(self.send.call_count, 2)

    def test_same_version_upgrade_replays_legacy_retry_with_a_bound_worker(self):
        from test_telemetry_triage import cli_result

        self.failure("original")
        request_id = "00000000-0000-4000-8000-000000000001"
        with self.db:
            self.db.execute("ALTER TABLE upstream_recoveries DROP COLUMN retry_worker")
            self.db.execute(
                """UPDATE upstream_recoveries SET stage='retry_dispatching',next_retry_at=0,request_id=?,
                prompt='Continue the original ticket' WHERE ticket=?""",
                (request_id, TICKET),
            )
            self.db.execute("UPDATE work SET worker='dispatch:ctx_example' WHERE ticket=?", (TICKET,))
        self.db.close()
        self.db = bridge.open_bridge()
        with patch.object(telemetry.subprocess, "run", return_value=cli_result({"dispatch": {"status": "completed"}})):
            bridge.quiet_updates(self.db)
        self.send.assert_called_once_with(OWNER_CHAT, "Continue the original ticket", request_id)
        self.assertEqual(self.state()[0], "retried")
        self.assertEqual(
            self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone(),
            ("dispatch:ctx_example",),
        )

    def test_restart_reconciles_retry_already_visible_in_orca_queue_without_sending(self):
        from test_telemetry_triage import cli_result

        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:ctx_previous' WHERE ticket=?", (TICKET,))
        self.failure("original")
        self.now += 10

        def crash_after_queue(session, prompt, request_id):
            self.send_prompt(session, prompt, request_id)
            self.set_history(
                session,
                "original",
                queued=[{"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": prompt}]}}],
            )
            with self.db:
                self.db.execute("UPDATE work SET worker='dispatch:ctx_replacement' WHERE ticket=?", (TICKET,))
            raise SystemExit("simulated exit after Orca queued the retry")

        self.send.side_effect = crash_after_queue
        with (
            patch.object(telemetry.subprocess, "run", return_value=cli_result({"dispatch": {"status": "completed"}})),
            self.assertRaises(SystemExit),
        ):
            bridge.quiet_updates(self.db)
        self.db.close()
        self.db = bridge.open_bridge()
        bridge.quiet_updates(self.db)
        self.assertEqual(self.state()[0], "retried")
        self.send.assert_called_once()
        self.assertEqual(
            self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone(),
            ("dispatch:ctx_replacement",),
        )

    def test_confirmed_send_failure_switches_to_fallback_and_launch_failure_fuses(self):
        self.failure("original")
        self.send.side_effect = ConnectionRefusedError()
        self.open.side_effect = TimeoutError()
        self.now += 10
        self.failure("original")
        self.assertEqual(self.state()[:2], ("fused", 2))
        self.assertEqual(self.cards.call_args.kwargs["header_template"], "orange")
        self.send.assert_called_once()
        self.open.assert_called_once()

    def test_fallback_send_refused_restores_original_generation(self):
        self.failure("original")
        self.now += 10
        self.failure("original")
        self.send.side_effect = windows.CliFailure({"code": "send_refused"})
        self.failure("retry")
        self.assertEqual(self.state()[:2], ("fused", 2))
        self.assertEqual(
            self.db.execute("SELECT generation,owner_chat FROM work WHERE ticket=?", (TICKET,)).fetchone(),
            (0, OWNER_CHAT),
        )

    def test_recovery_runs_when_initial_card_delivery_fell_back_to_text(self):
        with self.db:
            self.db.execute("UPDATE progress_cards SET mode='text' WHERE ticket=?", (TICKET,))
        self.now += 8
        self.failure("original")
        self.assertEqual(self.state()[:2], ("retry_scheduled", 1))
        self.now += 10
        self.failure("original")
        self.assertEqual(self.state()[:2], ("retried", 1))
        self.send.assert_called_once()
        self.cards.assert_not_called()

    def test_cancel_and_done_clear_pending_recovery(self):
        self.failure("original")
        with patch.object(windows, "send"):
            self.assertTrue(bridge.interrupt_ticket(self.db, TICKET, "已取消"))
        self.assertIsNone(self.state())
        self.now += 10
        bridge.quiet_updates(self.db)
        self.send.assert_not_called()

    def test_ambiguous_receipt_is_replayed_without_cross_session_duplicate(self):
        self.failure("original")
        self.now += 10
        self.send.side_effect = [windows.RecoverySendUncertain(), ConnectionRefusedError()]
        self.failure("original")
        self.assertEqual(self.send.call_args_list[0], self.send.call_args_list[1])
        self.open.assert_not_called()
        self.assertEqual(self.state()[0], "fused_uncertain")
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_UNCERTAIN)


class OrcaRecoverySendTest(unittest.TestCase):
    def test_keyed_send_uses_same_durable_request_id_in_wire_envelope(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "Library/Application Support/orca/orca-runtime.json"
            path.parent.mkdir(parents=True)
            path.write_text(
                json.dumps(
                    {
                        "transports": [{"kind": "unix", "endpoint": "/tmp/orca-test"}],
                        "runtimeId": "runtime",
                        "authToken": "test",
                    }
                )
            )
            socket = MagicMock()
            client = socket.return_value.__enter__.return_value
            request_id = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"
            receipt = {"requestId": request_id, "orcaSessionId": OWNER_CHAT}

            def read():
                request = json.loads(client.sendall.call_args.args[0])
                return json.dumps(
                    {
                        "id": request["id"],
                        "ok": True,
                        "_meta": {"runtimeId": "runtime"},
                        "result": {"status": "accepted", "receipt": receipt},
                    }
                ).encode()

            client.makefile.return_value.__enter__.return_value.readline.side_effect = read
            with (
                patch.object(windows.Path, "home", return_value=Path(root)),
                patch.object(windows.socket, "socket", socket),
            ):
                with self.assertRaises(windows.RecoverySendCancelled):
                    windows.send_recovery(OWNER_CHAT, "继续处理", request_id, before_send=lambda: False)
                client.sendall.assert_not_called()
                for _ in range(2):
                    self.assertEqual(windows.send_recovery(OWNER_CHAT, "继续处理", request_id), receipt)
            requests = [json.loads(call.args[0]) for call in client.sendall.call_args_list]
            self.assertNotEqual(requests[0].pop("id"), requests[1].pop("id"))
            self.assertEqual(requests[0], requests[1])
            self.assertEqual(requests[0]["method"], "agent.send")
            self.assertEqual(requests[0]["orchestrationRequestId"], request_id)


class SilentStallRecoveryTest(RecoveryTest):
    def accept_compaction(
        self, session, send_fn, operation_id="compact-operation-example", *, delivery="admitted_submitted"
    ):
        receipt = {"orcaSessionId": session, "chat": {"operationId": operation_id}, "delivery": delivery}
        with patch.object(windows, "cli", return_value={"status": "accepted", "receipt": receipt}) as cli:
            send_fn(session, "/compact")
        cli.assert_called_once_with("agent", "send", "orca_session_id:" + session, "/compact")
        return "orca:" + operation_id

    def stall(self, turn, session=OWNER_CHAT, *, worker_activity_unknown=False):
        self.set_history(session, turn)
        (owner,) = self.db.execute("SELECT owner_chat FROM work WHERE ticket=?", (TICKET,)).fetchone()
        self.live = {
            "upstream_network_error": False,
            "silent_stall": True,
            "recovery_reason": "silent_stall",
            "upstream_failure_key": f"{session}/{turn}",
            "owner_turn_identity": telemetry.history_turn_identity(self.histories[owner]),
            "session_idle_seconds": 1000,
            "worker_terminal_state": "",
            "worker_activity_unknown": worker_activity_unknown,
        }
        bridge.quiet_updates(self.db, self.activity)

    def test_silent_stall_waits_while_worker_activity_cannot_be_verified(self):
        with patch.object(bridge, "finish_progress") as finish:
            self.stall("stalled-1", worker_activity_unknown=True)
            finish.assert_not_called()
        self.assertIsNone(self.state())
        self.send.assert_not_called()
        self.open.assert_not_called()

        self.stall("stalled-1")
        self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 5, None))

    def test_pending_retry_rechecks_worker_before_compaction_and_delivery(self):
        from test_telemetry_triage import cli_result

        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:ctx_example' WHERE ticket=?", (TICKET,))
        self.stall("stalled-1")
        self.now += 5
        self.set_history(FALLBACK_CHAT, "child", queued=[{"text": "Follow up"}])
        unavailable = OSError("worker lookup unavailable")
        finished = cli_result({"dispatch": {"status": "completed"}})
        queued = cli_result({"dispatch": {"sessionId": FALLBACK_CHAT, "status": "running"}})
        with (
            patch.object(
                telemetry.subprocess, "run", side_effect=[unavailable, queued, finished, unavailable, finished]
            ),
            patch.object(windows, "compact_session", return_value={"action": "settled"}) as compact,
        ):
            bridge.quiet_updates(self.db, self.activity)
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state()[:2], ("retry_scheduled", 1))
            compact.assert_not_called()
            self.send_rpc.assert_not_called()

            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state()[:2], ("retry_dispatching", 1))
            compact.assert_called_once()
            self.send.assert_not_called()

            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retried", 1, 0, None))
            compact.assert_called_once()
            self.send.assert_called_once()
            self.assertEqual(self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone(), (None,))

    def test_silent_stall_compacts_retries_then_falls_back_to_hot_standby_then_fuses(self):
        self.stall("stalled-1")
        self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 5, None))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRY_WAITING)

        # Backoff not elapsed yet.
        self.now += 4.9
        self.stall("stalled-1")
        self.send.assert_not_called()

        def fake_compact(session, *, db=None, **kwargs):
            self.assert_unlocked()
            self.assertEqual(session, OWNER_CHAT)
            self.assertTrue(kwargs.get("force"))
            user_item = self.accept_compaction(session, kwargs["send_fn"])
            self.histories[OWNER_CHAT] = {
                "working": False,
                "queuedMessages": [],
                "hasOlder": False,
                "latestTurn": {
                    "itemId": "compact-item",
                    "turn": {"turnId": "compact-turn", "userItemId": user_item, "state": "completed"},
                },
                "items": [
                    {
                        "itemId": user_item,
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                    }
                ],
            }
            return {"action": "compacted", "used_tokens_before": 274000, "used_tokens_after": 32000}

        self.now += 0.2
        with patch.object(windows, "compact_session", side_effect=fake_compact) as compact_mock:
            self.stall("stalled-1")
        compact_mock.assert_called_once()
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertEqual(self.send.call_args.args[0], OWNER_CHAT)
        self.assertIn("静默恢复1", self.send.call_args.args[1])
        self.assertIn("/compact", self.send.call_args.args[1])
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRIED)
        self.open.assert_not_called()

        # Second silent stall on retried turn opens a default hot-standby window (not forced Codex override).
        self.stall("stalled-2")
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.open.assert_called_once()
        self.assertEqual(self.open.call_args.kwargs["title"], "静默恢复")
        self.assertNotIn("agent", self.open.call_args.kwargs)
        self.assertNotIn("model", self.open.call_args.kwargs)
        self.assertEqual(self.send.call_args.args[0], FALLBACK_CHAT)
        self.assertIn("静默恢复2", self.send.call_args.args[1])
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_FALLBACK)

        # Third silent stall fuses to orange card and stops further retries.
        with patch.object(bridge, "finish_progress", wraps=bridge.finish_progress) as finish:
            self.stall("stalled-3", FALLBACK_CHAT)
            self.stall("stalled-3", FALLBACK_CHAT)
            self.assertEqual(finish.call_count, 1)
        self.assertEqual(self.state(), ("fused", 2, 0, FALLBACK_CHAT))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_FUSED)
        self.assertEqual(self.cards.call_args.kwargs["header_template"], "orange")
        self.assertEqual(self.send.call_count, 2)

    def test_silent_stall_compact_error_still_retries_once(self):
        self.stall("stalled-1")
        self.now += 5
        with patch.object(windows, "compact_session", return_value={"action": "failed", "reason": "send_error"}):
            self.stall("stalled-1")
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRIED_NO_COMPACT)
        self.assertNotIn("已先执行 /compact", self.send.call_args.args[1])

    def test_silent_stall_does_not_report_compaction_when_history_is_unchanged(self):
        self.stall("stalled-1")
        self.now += 5
        with patch.object(windows, "compact_session", return_value={"action": "settled"}):
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRIED_NO_COMPACT)
        self.assertNotIn("已先执行 /compact", self.send.call_args.args[1])

    def test_silent_stall_retry_reports_confirmed_same_turn_compaction(self):
        self.stall("stalled-1")
        self.now += 5
        with patch.object(windows, "compact_session", return_value={"action": "compacted"}):
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRIED)
        self.assertIn("已先执行 /compact", self.send.call_args.args[1])

    def test_completed_compaction_with_unlinked_receipt_reports_uncertainty(self):
        self.stall("stalled-1")
        self.now += 5

        def compact(session, **kwargs):
            with patch.object(
                windows, "cli", return_value={"status": "accepted", "receipt": {"orcaSessionId": session}}
            ):
                kwargs["send_fn"](session, "/compact")
            self.set_history(session, "compact-item", turn="compact-turn")
            history = self.histories[session]
            history["latestTurn"]["turn"].update(userItemId="compact-message", state="completed")
            history["items"] = [
                {
                    "itemId": "compact-message",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ]
            return {"action": "compacted"}

        with patch.object(windows, "compact_session", side_effect=compact) as submit:
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.now += 60
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("fused_uncertain", 1, 0, None))
        submit.assert_called_once()
        self.send.assert_not_called()
        self.open.assert_not_called()

    def test_cancelled_compact_turn_retries_without_claiming_success(self):
        self.stall("stalled-1")
        self.now += 5

        def compact(session, **kwargs):
            user_item = self.accept_compaction(session, kwargs["send_fn"])
            self.set_history(session, "compact-item", turn="compact-turn")
            history = self.histories[session]
            history["latestTurn"]["turn"].update(userItemId=user_item, state="cancelled")
            history["items"] = [
                {
                    "itemId": user_item,
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ]
            return {"action": "settled"}

        with patch.object(windows, "compact_session", side_effect=compact):
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.send.assert_called_once()
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRIED_NO_COMPACT)
        self.assertNotIn("已先执行 /compact", self.send.call_args.args[1])

    def test_resumes_completed_compaction_after_history_read_fails(self):
        self.stall("stalled-1")
        self.now += 5
        read_history = progress_monitor._read_owner_history
        fail_next_read = False

        def flaky_history(bridge, session):
            nonlocal fail_next_read
            if fail_next_read:
                fail_next_read = False
                raise progress_monitor.RecoveryHistoryUnavailable()
            return read_history(bridge, session)

        def compact(session, **kwargs):
            nonlocal fail_next_read
            user_item = self.accept_compaction(session, kwargs["send_fn"])
            fail_next_read = True
            self.set_history(session, "compact-item", turn="compact-turn")
            self.histories[session]["latestTurn"]["turn"].update(userItemId=user_item, state="completed")
            self.histories[session]["items"] = [
                {
                    "itemId": user_item,
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ]
            return {"action": "compacted"}

        with (
            patch.object(windows, "compact_session", side_effect=compact) as compact_call,
            patch.object(progress_monitor, "_read_owner_history", side_effect=flaky_history),
        ):
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state()[:2], ("retry_scheduled", 1))
            self.send.assert_not_called()
            bridge.quiet_updates(self.db, self.activity)
        compact_call.assert_called_once()
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.assertIn("已先执行 /compact", self.send.call_args.args[1])

    def test_silent_stall_compact_timeout_defers_once_then_escalates_to_hot_standby(self):
        self.stall("stalled-1")
        self.now += 5
        operation_id = "compact-operation-example"

        def compact_timeout(session, **kwargs):
            self.accept_compaction(session, kwargs["send_fn"], operation_id)
            self.histories[OWNER_CHAT] = {
                "working": True,
                "fence": 9,
                "queuedMessages": [],
                "hasOlder": False,
                "latestTurn": {"itemId": "compact-stuck", "turn": {"turnId": "compact-turn-9", "userItemId": "u-c"}},
                "submissions": [
                    {"clientMessageId": operation_id, "providerItemId": "u-c", "dispatchState": "accepted"}
                ],
                "items": [
                    {
                        "itemId": "u-c",
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                    }
                ],
            }
            return {"action": "timeout", "reason": "wait_timeout"}

        with patch.object(windows, "compact_session", side_effect=compact_timeout) as compact_mock:
            bridge.quiet_updates(self.db, self.activity)
        compact_mock.assert_called_once()
        self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
        self.assertEqual(
            self.db.execute("SELECT compacted FROM upstream_recoveries WHERE ticket=?", (TICKET,)).fetchone(), (2,)
        )
        self.send.assert_not_called()

        # After 10s, /compact is still stuck -> cancel best-effort and escalate to hot-standby without re-compacting.
        self.now += 10

        def cancel_compaction(*args, **kwargs):
            self.histories[OWNER_CHAT]["working"] = False

        with (
            patch.object(windows, "compact_session", side_effect=AssertionError("must not re-compact")),
            patch.object(windows.orca_runtime, "mutate_session", side_effect=cancel_compaction) as cancel,
        ):
            bridge.quiet_updates(self.db, self.activity)
        cancel.assert_called_once_with("agentSession.cancel", OWNER_CHAT, 9, {"turnId": "compact-turn-9"}, timeout=4)
        self.assertEqual(self.state(), ("fallback_dispatched", 2, 0, FALLBACK_CHAT))
        self.open.assert_called_once()
        self.send.assert_called_once()

    def test_restarted_recovery_never_cancels_or_adopts_manual_compaction(self):
        self.stall("stalled-1")
        self.now += 5
        self.set_history(OWNER_CHAT, "compact-item", turn="compact-turn", working=True)
        history = self.histories[OWNER_CHAT]
        history["fence"] = 9
        history["latestTurn"]["turn"]["userItemId"] = "compact-message"
        history["items"] = [
            {
                "itemId": "compact-message",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
            }
        ]
        with self.db:
            self.db.execute(
                "UPDATE upstream_recoveries SET compacted=4,updated_at=? WHERE ticket=?",
                (self.now, TICKET),
            )
        self.db.close()
        self.db = bridge.open_bridge()
        with patch.object(windows.orca_runtime, "mutate_session") as cancel:
            bridge.quiet_updates(self.db, self.activity)
            self.now += 10
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.now += 10
            history["working"] = False
            history["latestTurn"]["turn"]["state"] = "completed"
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.now += 40
            bridge.quiet_updates(self.db, self.activity)
        cancel.assert_not_called()
        self.assertEqual(self.state(), ("fused_uncertain", 1, 0, None))
        self.assertEqual(
            self.db.execute("SELECT owner_chat FROM work WHERE ticket=?", (TICKET,)).fetchone(), (OWNER_CHAT,)
        )
        self.open.assert_not_called()
        self.send.assert_not_called()

    def test_silent_stall_manual_owner_continuation_during_compact_aborts_recovery(self):
        self.stall("stalled-1")
        self.now += 5

        def owner_interrupts(session, **kwargs):
            queued = [
                {
                    "itemId": self.accept_compaction(session, kwargs["send_fn"], delivery="admitted_queued"),
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ]
            self.set_history(OWNER_CHAT, "manual-msg", turn="manual-turn", working=True, queued=queued)
            self.histories[OWNER_CHAT]["fence"] = 9
            return {"action": "timeout"}

        with (
            patch.object(windows, "compact_session", side_effect=owner_interrupts),
            patch.object(windows.orca_runtime, "mutate_session") as cancel,
        ):
            bridge.quiet_updates(self.db, self.activity)
        cancel.assert_not_called()
        self.assertEqual(self.state(), ("manual_compaction_pending", 1, 0, None))
        self.assertEqual(
            self.db.execute(
                "SELECT compact_operation_id FROM upstream_recoveries WHERE ticket=?", (TICKET,)
            ).fetchone(),
            ("compact-operation-example",),
        )
        self.assertEqual(
            self.db.execute("SELECT stage FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
            (progress_monitor.SILENT_STALL_MANUAL_COMPACT_QUEUED,),
        )
        supplement = "c" * 48
        extra = dict(self.event, message_id="om_extra", reply_to=self.event["message_id"], content="补充：检查手机端")
        bridge.sent_schema(self.db)
        bridge.choices.schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                (supplement, extra["message_id"], json.dumps(extra)),
            )
            bridge.conversation.register(self.db, supplement, extra, bridge.OWNER_SCOPE)
        with (
            patch.object(bridge, "_runtime_wake", MagicMock()),
            patch.object(bridge._acks, "submit"),
            patch.object(bridge._callbacks, "submit", side_effect=lambda callback: callback()),
            patch.object(bridge, "quoted_message", return_value=None),
            patch.object(windows, "send") as forward,
        ):
            self.assertTrue(bridge.link_supplement(self.db, supplement, extra, silent=True))
        forward.assert_called_once()
        self.assertEqual(forward.call_args.args[0], OWNER_CHAT)
        self.assertIn(TICKET, forward.call_args.args[1])

        bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state()[:2], ("manual_compaction_pending", 1))
        owner = self.histories[OWNER_CHAT]
        owner["queuedMessages"] = []
        owner["latestTurn"]["turn"]["userItemId"] = "manual-user"
        owner["items"] = [{"itemId": "manual-user", "body": {"blocks": [{"text": "Continue checking the draft"}]}}]
        self.now += 10
        bridge.quiet_updates(self.db, self.activity)
        self.assertIsNone(self.state())
        self.assertNotEqual(
            self.db.execute("SELECT stage FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
            (progress_monitor.SILENT_STALL_MANUAL_COMPACT_QUEUED,),
        )
        self.send.assert_not_called()
        self.open.assert_not_called()

    def test_model_retry_waits_for_pending_compaction_before_queuing_replacement(self):
        self.stall("stalled-1")
        self.now += 5
        message = {"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]}}

        def queue_compact(session, **kwargs):
            message["itemId"] = self.accept_compaction(session, kwargs["send_fn"], delivery="admitted_queued")
            self.histories[session]["queuedMessages"] = [message]
            return {"action": "timeout"}

        with patch.object(windows, "compact_session", side_effect=queue_compact):
            bridge.quiet_updates(self.db, self.activity)
        self.now += 60
        bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state()[0], "fused_uncertain")
        generation = bridge.model_switch.get_work_generation(self.db, TICKET)

        picker = "om_picker"
        with self.db:
            self.db.execute(
                "INSERT INTO progress_retry_pickers(mid,ticket,source_card) VALUES (?,?,?)", (picker, TICKET, "om_card")
            )
        with patch.object(bridge, "notice") as notice, patch.object(bridge, "replace_control_card"):
            self.assertFalse(
                bridge.queue_progress_retry(
                    self.db, {"message_id": picker}, {"ticket": TICKET, "argument": "sol"}, self.event
                )
            )
            self.assertEqual(notice.call_args.args[1], bridge.RETRY_STOP_UNCONFIRMED)
            self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (0,))
            self.assertEqual(bridge.model_switch.get_work_generation(self.db, TICKET), generation)
            self.assertEqual(self.state()[0], "fused_uncertain")

            self.set_history(OWNER_CHAT, "manual-item", turn="manual-turn", working=True)
            manual = self.histories[OWNER_CHAT]
            manual["fence"] = 1
            manual["latestTurn"]["turn"]["userItemId"] = "manual-user"
            manual["items"] = [
                {
                    "itemId": "manual-user",
                    "body": {"kind": "message", "role": "user", "blocks": [{"text": f"飞书收件 {TICKET}/0。"}]},
                }
            ]
            with self.db:
                self.db.execute(
                    "UPDATE upstream_recoveries SET stage='manual_compaction_pending' WHERE ticket=?", (TICKET,)
                )
                self.db.execute(
                    "UPDATE progress_cards SET stage=?,finish_color=NULL WHERE ticket=?",
                    (progress_monitor.SILENT_STALL_MANUAL_COMPACT_QUEUED, TICKET),
                )

            def cancel_manual(*args, **kwargs):
                manual["working"] = False
                return {"cancelled": True}

            with (
                patch.object(windows.orca_runtime, "mutate_session", side_effect=cancel_manual) as cancel,
                patch.object(progress_monitor.time, "sleep"),
            ):
                self.assertTrue(
                    bridge.queue_progress_retry(
                        self.db, {"message_id": picker}, {"ticket": TICKET, "argument": "sol"}, self.event
                    )
                )
            cancel.assert_called_once()
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (1,))
        self.assertEqual(self.state()[0], "superseded")
        self.assertEqual(
            self.db.execute("SELECT stage FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(),
            ("正在继续处理",),
        )

    def test_late_compaction_refuses_retry_without_replacing_the_executor(self):
        self.set_history(OWNER_CHAT, "manual")
        idle = self.histories[OWNER_CHAT]
        queued = dict(idle, queuedMessages=[{"body": {"blocks": [{"type": "text", "text": "/compact"}]}}])
        picker = "om_picker"
        label = progress_monitor.SILENT_STALL_MANUAL_COMPACT_QUEUED
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:example' WHERE ticket=?", (TICKET,))
            self.db.execute("UPDATE progress_cards SET stage=? WHERE ticket=?", (label, TICKET))
            self.db.execute(
                """INSERT INTO upstream_recoveries(ticket,stage,updated_at,compacted)
                VALUES (?,'manual_compaction_pending',?,4)""",
                (TICKET, self.now),
            )
            self.db.execute(
                "INSERT INTO progress_retry_pickers(mid,ticket,source_card) VALUES (?,?,?)", (picker, TICKET, "om_card")
            )
        generation = bridge.model_switch.get_work_generation(self.db, TICKET)
        for route in ("card", "slash"):
            with (
                self.subTest(route=route),
                patch.object(telemetry, "_read_history", side_effect=[idle, queued]),
                patch.object(windows.orca_runtime, "mutate_session") as mutate,
                patch.object(windows, "cli") as worker_stop,
                patch.object(bridge, "notice"),
            ):
                if route == "card":
                    self.assertFalse(
                        bridge.queue_progress_retry(
                            self.db, {"message_id": picker}, {"ticket": TICKET, "argument": "sol"}, self.event
                        )
                    )
                else:
                    slash = dict(self.event, message_id="om_manual", content="/retry sol")
                    self.assertEqual(
                        bridge.queue_slash_retry(self.db, "manual", slash, "sol", explicit_origin_ticket=TICKET),
                        (False, bridge.RETRY_STOP_UNCONFIRMED),
                    )
                mutate.assert_not_called()
                worker_stop.assert_not_called()
                self.assertEqual(bridge.model_switch.get_work_generation(self.db, TICKET), generation)
                self.assertEqual(self.state()[0], "manual_compaction_pending")
                self.assertEqual(
                    self.db.execute("SELECT stage FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone(), (label,)
                )
                self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (0,))

    def test_model_retry_checks_owner_for_compaction_without_a_recovery_row(self):
        self.set_history(
            OWNER_CHAT,
            "manual-turn",
            queued=[{"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]}}],
        )
        picker = "om_picker"
        value = {"ticket": TICKET, "argument": "sol"}
        with self.db:
            self.db.execute(
                "INSERT INTO progress_retry_pickers(mid,ticket,source_card) VALUES (?,?,?)", (picker, TICKET, "om_card")
            )
        with patch.object(bridge, "notice") as notice, patch.object(bridge, "replace_control_card"):
            for state in ("claimed", "done"):
                with self.subTest(state=state):
                    with self.db:
                        self.db.execute("UPDATE inbox SET state=? WHERE ticket=?", (state, TICKET))
                    self.assertIsNone(self.state())
                    self.assertFalse(bridge.queue_progress_retry(self.db, {"message_id": picker}, value, self.event))
                    self.assertEqual(notice.call_args.args[1], bridge.RETRY_STOP_UNCONFIRMED)
                    self.assertEqual(
                        self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (0,)
                    )
            self.set_history(OWNER_CHAT, "compaction-complete")
            self.assertTrue(bridge.queue_progress_retry(self.db, {"message_id": picker}, value, self.event))
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox WHERE state='queued'").fetchone(), (1,))

    def test_silent_recovery_waits_for_owned_compact_queued_behind_manual_compaction(self):
        self.stall("stalled-1")
        self.now += 5
        message = {
            "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
        }

        def queue_compact(session, **kwargs):
            message["itemId"] = self.accept_compaction(session, kwargs["send_fn"])
            self.histories[session]["queuedMessages"] = [message]
            return {"action": "timeout"}

        with patch.object(windows, "compact_session", side_effect=queue_compact) as compact:
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.send.assert_not_called()
            self.now += 10
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.send.assert_not_called()
            self.now += 10
            manual = {"itemId": "manual-message", "body": message["body"]}
            self.set_history(OWNER_CHAT, "manual-item", working=True, queued=[{"body": message["body"]}])
            history = self.histories[OWNER_CHAT]
            history["latestTurn"]["turn"]["userItemId"] = manual["itemId"]
            history["items"] = [manual]
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))

            self.now += 10
            self.set_history(OWNER_CHAT, "compact-item", turn="compact-turn", working=True)
            history = self.histories[OWNER_CHAT]
            history["latestTurn"]["turn"].update(userItemId=message["itemId"], state="running")
            history["items"] = [message]
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.send.assert_not_called()

            self.now += 10
            history["working"] = False
            history["latestTurn"]["turn"]["state"] = "completed"
            bridge.quiet_updates(self.db, self.activity)
        compact.assert_called_once()
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.send.assert_called_once()
        self.assertIn("已先执行 /compact", self.send.call_args.args[1])
        self.open.assert_not_called()

    def test_silent_recovery_reports_queued_compact_expiry_during_worker_lookup_outage(self):
        from test_telemetry_triage import cli_result

        self.stall("stalled-1")
        self.now += 5
        message = {
            "itemId": "compact-message",
            "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
        }

        def queue_compact(session, **kwargs):
            self.histories[session]["queuedMessages"] = [message]
            return {"action": "timeout"}

        with (
            patch.object(windows, "compact_session", side_effect=queue_compact) as compact,
            patch.object(windows.orca_runtime, "mutate_session") as mutate,
        ):
            bridge.quiet_updates(self.db, self.activity)
            self.histories[OWNER_CHAT]["queuedMessages"].append(
                {"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "Follow up"}]}}
            )
            self.now += 10
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("retry_scheduled", 1, self.now + 10, None))
            self.now += 50
            with self.db:
                self.db.execute("UPDATE work SET worker='dispatch:ctx_example' WHERE ticket=?", (TICKET,))
            self.set_history(FALLBACK_CHAT, "active-child", working=True)
            active = cli_result({"dispatch": {"sessionId": FALLBACK_CHAT, "status": "running"}})
            with patch.object(telemetry.subprocess, "run", return_value=active):
                bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state()[:2], ("retry_scheduled", 1))
            with patch.object(telemetry.subprocess, "run", side_effect=OSError("worker lookup unavailable")):
                bridge.quiet_updates(self.db, self.activity)
                self.assertEqual(self.state(), ("fused_uncertain", 1, 0, None))
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("fused_uncertain", 1, 0, None))
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_UNCERTAIN)
        compact.assert_called_once()
        mutate.assert_not_called()
        self.send.assert_not_called()
        self.open.assert_not_called()

    def test_completed_queued_compaction_survives_worker_lookup_outage_at_deadline(self):
        from test_telemetry_triage import cli_result

        self.stall("stalled-1")
        self.now += 5
        message = {"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]}}

        def queue_compact(session, **kwargs):
            message["itemId"] = self.accept_compaction(session, kwargs["send_fn"], delivery="admitted_queued")
            self.histories[session]["queuedMessages"] = [message]
            return {"action": "timeout"}

        with patch.object(windows, "compact_session", side_effect=queue_compact):
            bridge.quiet_updates(self.db, self.activity)
        self.set_history(OWNER_CHAT, "compact-item", turn="compact-turn")
        completed = self.histories[OWNER_CHAT]
        completed["latestTurn"]["turn"].update(userItemId=message["itemId"], state="completed")
        completed["items"] = [message]
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:ctx_example' WHERE ticket=?", (TICKET,))
        self.db.close()
        self.db = bridge.open_bridge()
        self.now += 60
        with patch.object(telemetry.subprocess, "run", side_effect=OSError("worker lookup unavailable")):
            self.histories[OWNER_CHAT] = {}
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state()[:2], ("retry_scheduled", 1))
            self.histories[OWNER_CHAT] = completed
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state()[:2], ("retry_scheduled", 1))
        self.send.assert_not_called()

        with patch.object(telemetry.subprocess, "run", return_value=cli_result({"dispatch": {"status": "completed"}})):
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("retried", 1, 0, None))
        self.send.assert_called_once()
        self.assertIn("已先执行 /compact", self.send.call_args.args[1])

    def test_running_compaction_at_deadline_reports_uncertainty_without_cancellation(self):
        self.stall("stalled-1")
        with self.db:
            self.db.execute("UPDATE upstream_recoveries SET compacted=2 WHERE ticket=?", (TICKET,))
        history = self.histories[OWNER_CHAT]
        history.update(working=True, fence=1)
        history["latestTurn"]["turn"]["userItemId"] = "compact-message"
        history["items"] = [
            {
                "itemId": "compact-message",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
            }
        ]
        self.now += 60
        with patch.object(windows.orca_runtime, "mutate_session") as mutate:
            bridge.quiet_updates(self.db, self.activity)
        self.assertEqual(self.state(), ("fused_uncertain", 1, 0, None))
        mutate.assert_not_called()
        self.send.assert_not_called()

    def test_restarted_compaction_can_observe_expired_queue_during_worker_lookup_outage(self):
        self.stall("stalled-1")
        self.now += 5

        def crash_after_queue(session, **kwargs):
            self.histories[session]["queuedMessages"] = [
                {"body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]}}
            ]
            raise SystemExit("simulated exit before recording compaction admission")

        with patch.object(windows, "compact_session", side_effect=crash_after_queue), self.assertRaises(SystemExit):
            bridge.quiet_updates(self.db, self.activity)
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:ctx_example' WHERE ticket=?", (TICKET,))
        self.db.close()
        self.db = bridge.open_bridge()
        self.now += 60
        with patch.object(telemetry.subprocess, "run", side_effect=OSError("worker lookup unavailable")):
            bridge.quiet_updates(self.db, self.activity)
            self.assertEqual(self.state(), ("fused_uncertain", 1, 0, None))
        self.send.assert_not_called()
        self.open.assert_not_called()

    def test_intervening_owner_turn_prevents_compaction_and_automatic_retry(self):
        self.stall("stalled-1")
        self.now += 5
        newer = {
            "working": False,
            "latestTurn": {"itemId": "manual-item", "turn": {"turnId": "manual-turn", "state": "completed"}},
        }

        def read_newer(session, **kwargs):
            self.histories[session] = newer
            self.live = {}
            return newer

        with (
            patch.object(windows, "_read_history_page", side_effect=read_newer),
            patch.object(windows, "send") as send_compact,
        ):
            bridge.quiet_updates(self.db, self.activity)
        self.assertIsNone(self.state())
        send_compact.assert_not_called()
        self.send.assert_not_called()
        self.open.assert_not_called()

    def test_non_owner_silent_stall_finishes_orange_without_owner_recovery(self):
        self.group_event(sender="ou_member")
        self.stall("member-stalled")
        self.assertIsNone(self.state())
        self.send.assert_not_called()
        self.open.assert_not_called()
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_INTERRUPTED_REPLY)
        self.assertEqual(self.cards.call_args.kwargs["header_template"], "orange")
