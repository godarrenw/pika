import contextlib
import fcntl
import http.client
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import bridge
import progress_monitor
import surge_switch
import telemetry
from tools import session_error_recovery as sentinel_recovery
import upstream_errors
import windows


TICKET = "c" * 48
OWNER_CHAT = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
NETWORK_TEXT = upstream_errors.UPSTREAM_NETWORK_ERROR_TEXT
NETWORK_BANNER = upstream_errors.ANTIGRAVITY_NETWORK_BANNER
PLAN_MODEL_TEXT = upstream_errors.UPSTREAM_PLAN_MODEL_ERROR_TEXT
PLAN_MODEL_BANNER = upstream_errors.ANTIGRAVITY_PLAN_MODEL_BANNER
LOCATION_TEXT = upstream_errors.UPSTREAM_LOCATION_ERROR_TEXT


def _prompt(user="核对任务"):
    return f"飞书收件 {TICKET}/0。\n" + json.dumps({"content": user}, ensure_ascii=False)


class UpstreamErrorsRegressionTests(unittest.TestCase):
    def _inspect(self, items, *, turn_fields=None):
        turn = {"userItemId": "user", "state": "completed", **(turn_fields or {})}
        page = {"working": False, "latestTurn": {"itemId": "turn", "turn": turn}, "items": items}
        with (
            patch.object(telemetry, "_read_history", return_value=page),
            patch.object(telemetry, "_current_options", return_value={}),
        ):
            return telemetry.inspect_live(OWNER_CHAT, TICKET)

    def test_user_quote_without_warning_icon_excluded_for_all_banners(self):
        cases = (
            (
                "plan_short_quote",
                "请复述 failed to construct executor: plan model not specified",
                "⚠ failed to construct executor: plan model not specified",
            ),
            ("plan_full_quote", f"Repeat: {PLAN_MODEL_TEXT}", PLAN_MODEL_BANNER),
            ("location_quote", f"Explain {LOCATION_TEXT}", "⚠ " + LOCATION_TEXT),
            ("network_quote", f"Quote: {NETWORK_TEXT}", NETWORK_BANNER),
        )
        for label, user_text, assistant_text in cases:
            with self.subTest(case=label):
                items = [
                    {
                        "itemId": "user",
                        "body": {
                            "kind": "message",
                            "role": "user",
                            "blocks": [{"type": "text", "text": _prompt(user_text)}],
                        },
                    },
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "blocks": [{"type": "text", "text": assistant_text}],
                        },
                    },
                ]
                self.assertFalse(self._inspect(items, turn_fields={"outcome": "success"})["upstream_network_error"])
                plain_items = [
                    {
                        "itemId": "user",
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": user_text}]},
                    },
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "blocks": [{"type": "text", "text": assistant_text}],
                        },
                    },
                ]
                self.assertEqual(
                    sentinel_recovery._turn_error(plain_items, "turn", {"userItemId": "user", "outcome": "success"}), ""
                )

    def test_cancelled_or_interrupted_state_without_outcome_excluded(self):
        for state in ("cancelled", "canceled", "interrupted", "interruption"):
            with self.subTest(state=state):
                items = [
                    {
                        "itemId": "user",
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
                    },
                    {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "state": state}},
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER},
                    },
                ]
                self.assertFalse(self._inspect(items, turn_fields={"state": state})["upstream_network_error"])
                self.assertEqual(
                    sentinel_recovery._turn_error(items, "turn", {"userItemId": "user", "state": state}), ""
                )

        failed_items = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "state": "failed"}},
            {"turnScope": {"turnItemId": "turn"}, "body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
        ]
        self.assertTrue(self._inspect(failed_items, turn_fields={"state": "failed"})["upstream_network_error"])
        self.assertEqual(
            sentinel_recovery._turn_error(failed_items, "turn", {"userItemId": "user", "state": "failed"}),
            "network_error",
        )

    def test_hidden_status_error_without_fact_does_not_mask_assistant_banner(self):
        items = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {
                "itemId": "turn",
                "body": {"kind": "turn", "userItemId": "user", "state": "completed", "outcome": "failure"},
            },
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": NETWORK_BANNER}]},
            },
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "status", "tone": "error", "hidden": True, "text": "internal"},
            },
        ]
        self.assertTrue(self._inspect(items, turn_fields={"outcome": "failure"})["upstream_network_error"])
        self.assertEqual(
            sentinel_recovery._turn_error(items, "turn", {"userItemId": "user", "outcome": "failure"}), "network_error"
        )

        visible_non_recoverable = [
            *items[:-1],
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "status", "tone": "error", "text": "⚠ Quota exceeded"},
            },
        ]
        self.assertFalse(
            self._inspect(visible_non_recoverable, turn_fields={"outcome": "failure"})["upstream_network_error"]
        )
        self.assertEqual(
            sentinel_recovery._turn_error(
                visible_non_recoverable, "turn", {"userItemId": "user", "outcome": "failure"}
            ),
            "",
        )


class SurgeSwitchHardeningRegressionTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.key_file = self.root / "surge.key"
        self.key_file.write_text("test-surge-key\n", encoding="utf-8")
        os.chmod(self.key_file, 0o600)
        self.env = {
            "PIKA_SURGE_API_URL": "http://127.0.0.1:6171",
            "PIKA_SURGE_API_KEY_FILE": str(self.key_file),
            "PIKA_SURGE_AI_GROUP": "AI-Proxy",
            "PIKA_SURGE_FALLBACK_NODES": "Node-A,Node-B",
            "PIKA_SURGE_SWITCH_COOLDOWN_SECONDS": "180",
        }

    def test_clock_read_inside_lock_preserves_backwards_cooldown_and_records_post_time(self):
        ticks = iter([100.0, 103.0, 101.0])

        class Opener:
            def __init__(self):
                self.calls = 0

            def open(self, req, timeout=None):
                self.calls += 1
                body = {"policy": "Node-A"} if req.get_method() == "GET" else {}
                resp = io.BytesIO(json.dumps(body).encode("utf-8"))
                resp.status = 200
                resp.headers = {}
                return resp

        opener = Opener()
        r1 = surge_switch.maybe_switch_node(state_dir=self.root, env=self.env, opener=opener, clock=lambda: next(ticks))
        self.assertTrue(r1.switched)
        state_path = self.root / surge_switch.STATE_FILENAME
        self.assertEqual(json.loads(state_path.read_text())["AI-Proxy"]["last_switched_at"], 103.0)

        # Backwards clock skew (101.0 < 103.0) keeps cooldown and does not overwrite timestamp.
        r2 = surge_switch.maybe_switch_node(state_dir=self.root, env=self.env, opener=opener, clock=lambda: next(ticks))
        self.assertEqual((r2.status, r2.switched), ("cooldown", False))
        self.assertEqual(opener.calls, 2)
        self.assertEqual(json.loads(state_path.read_text())["AI-Proxy"]["last_switched_at"], 103.0)

    def test_nonblocking_lock_respects_deadline_without_hanging(self):
        lock_fd = os.open(self.root / surge_switch.LOCK_FILENAME, os.O_CREAT | os.O_RDWR, 0o600)
        self.addCleanup(os.close, lock_fd)
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.addCleanup(fcntl.flock, lock_fd, fcntl.LOCK_UN)
        ticks = iter([10.0, 15.0, 15.0])
        with patch.object(surge_switch.time, "monotonic", side_effect=lambda: next(ticks, 15.0)):
            res = surge_switch.maybe_switch_node(state_dir=self.root, env=self.env, timeout=1.0)
        self.assertEqual((res.status, res.reason, res.error_type), ("error", "timeout", "TimeoutError"))

    def test_unexpanded_tilde_user_and_read_oserror_and_incomplete_read(self):
        bad_tilde = {**self.env, "PIKA_SURGE_API_KEY_FILE": "~no_such_user_pika_test/surge.key"}
        r_tilde = surge_switch.maybe_switch_node(state_dir=self.root, env=bad_tilde, now=1000.0)
        self.assertEqual((r_tilde.status, r_tilde.reason), ("rejected", "invalid_key_path"))

        with patch("os.fdopen", side_effect=OSError("io failure")):
            r_io = surge_switch.maybe_switch_node(state_dir=self.root, env=self.env, now=1000.0)
        self.assertEqual((r_io.status, r_io.reason), ("error", "key_file_unreadable"))

        opener = MagicMock()
        opener.open.side_effect = http.client.IncompleteRead(b"part", 10)
        r_inc = surge_switch.maybe_switch_node(state_dir=self.root, env=self.env, opener=opener, now=1000.0)
        self.assertEqual((r_inc.status, r_inc.reason, r_inc.error_type), ("error", "request_failed", "IncompleteRead"))


class RecoveryFlowRegressionTests(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.object(bridge, "PRIVATE", self.root))
        stack.enter_context(patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True}))
        self.now = 1_796_540_000.0
        stack.enter_context(patch.object(progress_monitor.time, "time", side_effect=lambda: self.now))
        stack.enter_context(patch.object(bridge, "verify_identity"))
        stack.enter_context(patch.object(bridge, "finish_typing"))
        self.cards = stack.enter_context(patch.object(bridge.progress, "patch_card"))
        self.sent = []
        self.histories = {}
        stack.enter_context(
            patch.object(bridge.telemetry, "_read_history", side_effect=lambda s, *_a, **_kw: self.histories[s])
        )
        stack.enter_context(patch.object(bridge.telemetry.orca_runtime, "call", return_value={}))
        self.send_rpc = stack.enter_context(patch.object(windows, "send_recovery", side_effect=self._send_rpc))
        self.db = bridge.open_bridge()
        self.addCleanup(self.db.close)
        windows.schema(self.db)
        key_file = self.root / "surge.key"
        key_file.write_text("test-surge-key\n", encoding="utf-8")
        os.chmod(key_file, 0o600)
        self.surge_env = {
            "PIKA_SURGE_API_URL": "http://127.0.0.1:6171",
            "PIKA_SURGE_API_KEY_FILE": str(key_file),
            "PIKA_SURGE_AI_GROUP": "AI-Proxy",
            "PIKA_SURGE_FALLBACK_NODES": "Node-A,Node-B",
            "PIKA_SURGE_SWITCH_COOLDOWN_SECONDS": "180",
        }
        self._seed()

    def _send_rpc(self, session, prompt, request_id, *, before_send):
        if not before_send():
            raise windows.RecoverySendCancelled()
        self.sent.append((session, prompt, request_id))
        return {"orcaSessionId": session, "requestId": request_id}

    def _seed(self):
        event = {
            "type": bridge.EVENT,
            "message_id": "om_reg",
            "chat_id": bridge.OWNER_DM_CHAT,
            "chat_type": "p2p",
            "sender_id": bridge.OWNER,
            "sender_type": "user",
            "message_type": "text",
            "content": "核对任务",
            "create_time": str(int(self.now * 1000)),
        }
        self.histories[OWNER_CHAT] = {
            "working": False,
            "queuedMessages": [],
            "hasOlder": False,
            "latestTurn": {"itemId": "t1", "turn": {"turnId": "t1"}},
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, "om_reg", json.dumps(event)),
            )
            bridge.conversation.register(self.db, TICKET, event, bridge.OWNER_SCOPE)
            self.db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (OWNER_CHAT, TICKET))
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage,ping_at,task_origin,task_summary) VALUES (?,'card','om_card','正在核对',?,?,?)",
                (TICKET, self.now + 60, json.dumps(event), event["content"]),
            )
        live = {
            "upstream_network_error": True,
            "upstream_failure_key": f"{OWNER_CHAT}/t1",
            "owner_turn_identity": ["t1", "t1"],
            "session_idle_seconds": 120,
        }
        act = MagicMock(side_effect=lambda _t: dict(live))
        act.cache = {}
        bridge.quiet_updates(self.db, act)

    def test_progress_monitor_replay_and_history_confirm_preserve_node_switched(self):
        switch_calls = []

        def fake_switch(**kwargs):
            switch_calls.append(kwargs)
            return surge_switch.SurgeSwitchResult(status="switched", reason=kwargs["reason"], switched=True)

        def crash_send(session, prompt, request_id, *, before_send):
            self._send_rpc(session, prompt, request_id, before_send=before_send)
            raise SystemExit("crash after send")

        self.now += 10
        with (
            patch.dict(os.environ, self.surge_env),
            patch.object(surge_switch, "maybe_switch_node", side_effect=fake_switch),
            patch.object(windows, "send_recovery", side_effect=crash_send),
            self.assertRaises(SystemExit),
        ):
            bridge.quiet_updates(self.db)
        row = self.db.execute(
            "SELECT stage,node_switched,prompt FROM upstream_recoveries WHERE ticket=?", (TICKET,)
        ).fetchone()
        self.assertEqual(row[:2], ("retry_dispatching", 1))
        self.assertIn("已切换代理出口节点", row[2])
        self.assertEqual(len(switch_calls), 1)

        # Subcase A: Replay on restart does NOT call Surge again and shows UPSTREAM_RETRIED_SWITCHED.
        with patch.dict(os.environ, self.surge_env), patch.object(surge_switch, "maybe_switch_node") as no_reswitch:
            bridge.quiet_updates(self.db)
        no_reswitch.assert_not_called()
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRIED_SWITCHED)

        # Subcase B: Reconcile accepted retry in owner history preserves UPSTREAM_RETRIED_SWITCHED.
        for accepted_in in ("items", "queued"):
            with self.subTest(accepted_in=accepted_in):
                with self.db:
                    self.db.execute(
                        "UPDATE upstream_recoveries SET stage='retry_dispatching',next_retry_at=0,request_id='r1',prompt=?,node_switched=1 WHERE ticket=?",
                        (row[2], TICKET),
                    )
                    self.db.execute(
                        "UPDATE progress_cards SET stage='重试中',finish_color=NULL WHERE ticket=?", (TICKET,)
                    )
                msg_body = {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": row[2]}]}
                if accepted_in == "items":
                    self.histories[OWNER_CHAT] = {
                        "working": True,
                        "queuedMessages": [],
                        "latestTurn": {"itemId": "t2", "turn": {"turnId": "t2", "userItemId": "u2"}},
                        "items": [{"itemId": "u2", "body": msg_body}],
                    }
                else:
                    self.histories[OWNER_CHAT] = {
                        "working": False,
                        "queuedMessages": [{"messageId": "m2", "body": msg_body}],
                        "latestTurn": {"itemId": "t1", "turn": {"turnId": "t1"}},
                        "items": [],
                    }
                bridge.quiet_updates(self.db)
                self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRIED_SWITCHED)

    def test_progress_monitor_skips_surge_when_unreserved_and_rechecks_after_surge(self):
        self.now += 10
        orig_gen = bridge.model_switch.get_work_generation

        def finish_before_reserve(db, ticket):
            with db:
                db.execute("INSERT INTO final_intents VALUES (?,?,?)", (ticket, "digest", self.now))
            return orig_gen(db, ticket)

        with (
            patch.object(bridge.model_switch, "get_work_generation", side_effect=finish_before_reserve),
            patch.object(surge_switch, "maybe_switch_node") as mocked_switch,
        ):
            bridge.quiet_updates(self.db)
        mocked_switch.assert_not_called()

        with self.db:
            self.db.execute("DELETE FROM final_intents WHERE ticket=?", (TICKET,))

        def user_replies_during_surge(**_kwargs):
            self.histories[OWNER_CHAT] = {
                "working": True,
                "queuedMessages": [],
                "latestTurn": {"itemId": "t2", "turn": {"turnId": "t2"}},
            }
            return surge_switch.SurgeSwitchResult(status="switched", reason="network_error", switched=True)

        with patch.object(surge_switch, "maybe_switch_node", side_effect=user_replies_during_surge):
            bridge.quiet_updates(self.db)
        self.assertEqual(self.sent, [])
        self.assertIsNone(self.db.execute("SELECT stage FROM upstream_recoveries WHERE ticket=?", (TICKET,)).fetchone())

    def test_sentinel_revalidates_after_surge_and_rolls_back_reservation(self):
        state_db = self.root / "nerve.sqlite"
        with contextlib.closing(sqlite3.connect(state_db)) as sdb:
            sentinel_recovery.schema(sdb)
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (TICKET,))
            now = 1_796_540_000
            rows = [{"id": OWNER_CHAT, "home": False, "closed": False, "lastActivityAt": now * 1000}]
            fail_page = {
                "page": {
                    "sessionId": OWNER_CHAT,
                    "latestTurn": {
                        "itemId": "turn-0",
                        "turn": {"kind": "turn", "turnId": "turn-0", "userItemId": "user-0", "outcome": "failure"},
                    },
                    "items": [
                        {
                            "itemId": "user-0",
                            "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "继续"}]},
                        },
                        {
                            "itemId": "turn-0",
                            "body": {"kind": "turn", "turnId": "turn-0", "userItemId": "user-0", "outcome": "failure"},
                        },
                        {"body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
                    ],
                    "working": False,
                    "queuedMessages": [],
                }
            }
            clean_page = {
                "page": {
                    "sessionId": OWNER_CHAT,
                    "latestTurn": {
                        "itemId": "turn-1",
                        "turn": {"kind": "turn", "turnId": "turn-1", "userItemId": "user-1", "outcome": "success"},
                    },
                    "items": [
                        {
                            "itemId": "user-1",
                            "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "继续"}]},
                        },
                        {
                            "turnScope": {"turnItemId": "turn-1"},
                            "body": {
                                "kind": "message",
                                "role": "assistant",
                                "blocks": [{"type": "text", "text": "已完成"}],
                            },
                        },
                    ],
                    "working": False,
                    "queuedMessages": [],
                }
            }
            calls = [0]

            def hist(_m, _p, *, timeout):
                calls[0] += 1
                return fail_page if calls[0] <= 2 else clean_page

            with (
                patch.object(
                    sentinel_recovery.command_center, "_orca_json", return_value={"bot": "pika", "chats": rows}
                ),
                patch.object(sentinel_recovery.orca_runtime, "call", side_effect=hist),
                patch.object(
                    surge_switch,
                    "maybe_switch_node",
                    return_value=surge_switch.SurgeSwitchResult(status="error", reason="timeout", switched=False),
                ),
                patch.object(
                    sentinel_recovery.windows,
                    "send_recovery",
                    side_effect=lambda s, t, k, *, timeout, before_send: (
                        (_ for _ in ()).throw(sentinel_recovery.windows.RecoverySendCancelled())
                        if not before_send()
                        else None
                    ),
                ),
            ):
                sentinel_recovery.scan(sdb, self.root / "bridge.sqlite", now=now)
                report = sentinel_recovery.scan(sdb, self.root / "bridge.sqlite", now=now + 15)
            self.assertEqual((report["retried"], report["errors"]), (0, []))
            rec = sdb.execute(
                "SELECT error_kind, status, attempts FROM session_error_recoveries WHERE session_id=?", (OWNER_CHAT,)
            ).fetchone()
            self.assertEqual(rec, ("network_error", "pending", 0))
