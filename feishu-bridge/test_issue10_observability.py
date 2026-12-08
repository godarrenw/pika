"""Regression tests for Issue #10 observability gaps."""

import contextlib
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

import bridge
import delivery_retry
import progress
import progress_events
import progress_monitor
import telemetry
from tools import pika_observability


TICKET = "d" * 48
SESSION = "22222222-2222-4222-8222-222222222222"


def _tool_item(name, state="running", *, call_id="c1", inputs=None):
    body = {"kind": "tool-call", "name": name, "state": state, "callId": call_id, "input": inputs or {}}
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


class Issue10ObservabilityGapsTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.runtime_log = pika_observability.Observability("bridge", private_dir=self.private)
        self.stack.enter_context(
            patch.multiple(
                bridge,
                PRIVATE=self.private,
                _DEFAULT_PRIVATE=self.private,
                CONFIG=self.private / "bridge.json",
                _runtime_log=self.runtime_log,
            )
        )
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))

    def _rows(self, filename):
        path = self.private / filename
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]

    def test_inspect_reserves_history_budget_when_options_times_out(self):
        history_log = pika_observability.Observability("orca-telemetry", private_dir=self.private)
        seen_timeouts = []
        clock = [100.0]

        def fake_monotonic():
            return clock[0]

        def fake_call(method, _params, timeout=None):
            seen_timeouts.append((method, timeout))
            if method == "agentSession.options":
                clock[0] += 1.6
                raise TimeoutError("options timed out")
            return _history(_tool_item("run_command", "running", inputs={"CommandLine": "pytest"}))

        with (
            patch.object(telemetry, "_history_log", history_log),
            patch.object(telemetry.time, "monotonic", side_effect=fake_monotonic),
            patch("telemetry.orca_runtime.call", side_effect=fake_call),
        ):
            live = telemetry.inspect_live(SESSION, TICKET)

        self.assertEqual([m for m, _ in seen_timeouts], ["agentSession.options", "agentSession.history"])
        self.assertLessEqual(seen_timeouts[0][1], 0.5 + 1e-6)
        self.assertGreaterEqual(seen_timeouts[1][1], 0.75 - 1e-6)
        self.assertTrue(live["action"])
        self.assertEqual(self._rows("orca-telemetry.jsonl"), [])

    def test_slow_patch_threshold_3000ms_and_distinguishes_timeout_retry(self):
        kwargs = dict(
            mid="om_card_slow",
            stage=progress.FIRST_CARD_TEXT,
            live={"queued": False, "background_tasks": []},
            rebound=False,
            recovery_stages=(),
        )
        progress_events.record_quiet_update(bridge, None, TICKET, duration_ms=1500.0, **kwargs)
        progress_events.record_quiet_update(bridge, None, TICKET, duration_ms=2999.0, **kwargs)
        self.assertEqual(self._rows("bridge-progress.jsonl"), [])

        progress_events.record_quiet_update(bridge, None, TICKET, duration_ms=3000.0, **kwargs)
        progress_events.record_quiet_update(bridge, None, TICKET, duration_ms=3200.0, timed_out=True, **kwargs)
        progress_events.record_quiet_update(bridge, None, TICKET, duration_ms=3200.0, retried=True, **kwargs)
        progress_events.record_quiet_update(
            bridge,
            None,
            TICKET,
            mid="om_card_slow",
            stage=progress.FIRST_CARD_TEXT,
            live={"queued": False, "background_tasks": []},
            rebound=True,
            timed_out=True,
            duration_ms=3200.0,
            recovery_stages=(),
        )

        rows = self._rows("bridge-progress.jsonl")
        self.assertEqual(
            [(r["outcome"], r["level"]) for r in rows],
            [
                ("slow_patch", "INFO"),
                ("timeout_patch", "WARNING"),
                ("retry_patch", "WARNING"),
                ("timeout_patch", "WARNING"),
            ],
        )

    def test_receive_message_frame_binds_message_id_and_ticket_on_error(self):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_errctx1",
            "event_id": "evt_err_ctx_1",
            "create_time": str(int(time.time() * 1000)),
            "content": "秘密内容",
        }
        with (
            patch.object(bridge, "check_intake"),
            patch.object(bridge, "config", return_value={"owner_dm": True, "group": None}),
            patch.object(bridge, "resident_bridge", return_value=contextlib.nullcontext(self.db)),
            patch.object(bridge.conversation, "register", side_effect=RuntimeError("boom private")),
        ):
            with self.assertRaises(RuntimeError):
                bridge.receive_message_frame(ev, 0, Mock())

        rows = self._rows("bridge.jsonl")
        self.assertEqual(len(rows), 1)
        rec = rows[0]
        self.assertEqual(rec["outcome"], "error")
        self.assertEqual(rec["trace_id"], "evt_err_ctx_1")
        self.assertEqual(rec["message_id"], "om_errctx1")
        self.assertTrue(rec["ticket"])
        self.assertEqual(rec["summary"].get("error_type"), "RuntimeError")
        self.assertNotIn("秘密内容", (self.private / "bridge.jsonl").read_text(encoding="utf-8"))

    def test_trace_id_propagates_to_progress_events_and_telemetry(self):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_trace1",
            "event_id": "evt_trace_prop_1",
            "create_time": str(int(time.time() * 1000)),
            "content": "hello",
        }
        with (
            patch.object(bridge, "check_intake"),
            patch.object(bridge, "config", return_value={"owner_dm": True, "group": None}),
            patch.object(bridge, "resident_bridge", return_value=contextlib.nullcontext(self.db)),
            patch.object(bridge._acks, "submit"),
        ):
            bridge.receive_message_frame(ev, 0, Mock())

        ticket = self.db.execute("SELECT ticket FROM inbox WHERE mid=?", ("om_trace1",)).fetchone()[0]
        progress_events.emit_card_created(bridge, ticket=ticket, mid="om_card_trace_1")

        history_log = pika_observability.Observability("orca-telemetry", private_dir=self.private)
        with (
            patch.object(telemetry, "_history_log", history_log),
            patch("telemetry.orca_runtime.call", side_effect=TimeoutError("rpc timeout")),
        ):
            telemetry.active_background_tasks(SESSION, ticket=ticket)

        self.assertEqual(self._rows("bridge.jsonl")[0]["trace_id"], "evt_trace_prop_1")
        self.assertEqual(self._rows("bridge-progress.jsonl")[0]["trace_id"], "evt_trace_prop_1")
        self.assertEqual(self._rows("orca-telemetry.jsonl")[0]["trace_id"], "evt_trace_prop_1")

    def test_flush_finish_retries_transient_request_error(self):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_fin_1",
            "event_id": "evt_fin_1",
            "create_time": "1700000000000",
            "content": "finish test",
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, "om_fin_1", json.dumps(ev)),
            )
            bridge.conversation.register(self.db, TICKET, ev, bridge.OWNER_SCOPE)
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage,version,finish_color,finish_pending) "
                "VALUES (?,?,?,?,?,?,?)",
                (TICKET, "card", "om_card_fin_1", "已完成", 1, "green", 1),
            )

        attempts = []
        sent_cards = []

        def flaky_replace(mid, content, *_args, **_kwargs):
            attempts.append(1)
            sent_cards.append((mid, json.loads(content)))
            if len(attempts) < 3:
                raise progress.RequestError("transient_net")
            return {"retried": False, "attempts": 1}

        goal_receipt = {
            "choices": [
                {
                    "message": {
                        "content": json.dumps({"title": "测试任务", "summary": "完成可观测性验证"}, ensure_ascii=False)
                    }
                }
            ]
        }

        with (
            patch.object(bridge.task_goal.deepseek_client, "chat_completion", return_value=(goal_receipt, None, None)),
            patch.object(bridge.progress, "replace_card", side_effect=flaky_replace),
            patch.object(delivery_retry.time, "sleep") as sleep_mock,
        ):
            progress_monitor.flush_finish(bridge, self.db, TICKET)

        self.assertEqual(len(attempts), 3)
        self.assertEqual(sleep_mock.call_count, 2)
        target_mid, card_payload = sent_cards[-1]
        self.assertEqual(target_mid, "om_card_fin_1")
        self.assertEqual(card_payload["schema"], "2.0")
        self.assertEqual(card_payload["header"]["template"], "green")
        self.assertIn("已回复", card_payload["header"]["title"]["content"])
        self.assertIn("config", card_payload)
        self.assertIn("elements", card_payload["body"])
        self.assertIn("已完成", json.dumps(card_payload["body"], ensure_ascii=False))
        self.assertEqual(
            self.db.execute("SELECT finish_pending FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()[0], 0
        )
        rows = self._rows("bridge-progress.jsonl")
        self.assertEqual(
            [r["event"] for r in rows],
            ["progress.api.retry", "progress.api.retry", "progress.api.recovered", "progress.card.state"],
        )
        self.assertEqual(rows[-1]["outcome"], "finished")
        self.assertTrue(all(r["trace_id"] == "evt_fin_1" for r in rows))

        with self.db:
            self.db.execute("UPDATE progress_cards SET finish_pending=1 WHERE ticket=?", (TICKET,))
        rejected_calls = []

        def rejected_replace(*_args, **_kwargs):
            rejected_calls.append(1)
            raise progress.Rejected("message recalled")

        with (
            patch.object(bridge.task_goal.deepseek_client, "chat_completion", return_value=(goal_receipt, None, None)),
            patch.object(bridge.progress, "replace_card", side_effect=rejected_replace),
            patch.object(delivery_retry.time, "sleep") as sleep_mock,
        ):
            result = progress_monitor.flush_finish(bridge, self.db, TICKET)

        self.assertFalse(result)
        self.assertEqual(len(rejected_calls), 1)
        sleep_mock.assert_not_called()

    def test_quiet_update_records_retry_and_timeout_patch_on_real_call_path(self):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_qu_1",
            "event_id": "evt_qu_1",
            "create_time": str(int(time.time() * 1000)),
            "content": "quiet update test",
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, "om_qu_1", json.dumps(ev)),
            )
            bridge.conversation.register(self.db, TICKET, ev, bridge.OWNER_SCOPE)
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage,version,ping_at) VALUES (?,?,?,?,?,?)",
                (TICKET, "card", "om_card_qu_1", progress.FIRST_CARD_TEXT, 1, 0),
            )

        eligible = "mode='card' AND card IS NOT NULL AND stage IS NOT NULL AND state='claimed' AND finish_color IS NULL"

        class DummyActivity:
            cache = {}

            def __call__(self, _ticket):
                return {"model": "Gemini 4 Hydrogen", "action": "▶ 正在运行命令"}

        activity = DummyActivity()
        direct = Mock()
        direct.patch_card.side_effect = bridge.feishu_direct.DirectUnavailable("unavailable")
        cli_ok = json.dumps({"ok": True, "data": {}}).encode("utf-8")

        goal_receipt = {
            "choices": [
                {
                    "message": {
                        "content": json.dumps({"title": "测试任务", "summary": "静默更新测试"}, ensure_ascii=False)
                    }
                }
            ]
        }

        with (
            patch.object(bridge.task_goal.deepseek_client, "chat_completion", return_value=(goal_receipt, None, None)),
            patch.object(bridge, "config", return_value={"owner_dm": True, "group": None}),
            patch.object(bridge, "accepts", return_value=True),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "float_progress", return_value=False),
            patch.object(bridge.progress, "_resolve_direct_client", return_value=direct),
            patch.object(bridge.feishu_direct, "cli_check_output", return_value=cli_ok),
        ):
            progress_monitor.quiet_update(bridge, self.db, activity, TICKET, 0, progress.FIRST_CARD_TEXT, eligible)

        with (
            patch.object(bridge.task_goal.deepseek_client, "chat_completion", return_value=(goal_receipt, None, None)),
            patch.object(bridge, "config", return_value={"owner_dm": True, "group": None}),
            patch.object(bridge, "accepts", return_value=True),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "float_progress", return_value=False),
            patch.object(bridge.progress, "_resolve_direct_client", return_value=None),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=TimeoutError("patch timed out")),
        ):
            activity.cache.clear()
            with self.db:
                self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET,))
            with self.assertRaises(TimeoutError):
                progress_monitor.quiet_update(bridge, self.db, activity, TICKET, 0, progress.FIRST_CARD_TEXT, eligible)

        rows = self._rows("bridge-progress.jsonl")
        self.assertEqual(
            [(r["outcome"], r["level"]) for r in rows],
            [("retry_patch", "WARNING"), ("timeout_patch", "WARNING")],
        )
        self.assertTrue(all(r["trace_id"] == "evt_qu_1" for r in rows))

    def test_read_history_without_ticket_inherits_active_span_trace(self):
        history_log = pika_observability.Observability("orca-telemetry", private_dir=self.private)
        with (
            patch.object(telemetry, "_history_log", history_log),
            patch("telemetry.orca_runtime.call", side_effect=TimeoutError("rpc timeout")),
        ):
            with self.runtime_log.span("stop_recovery", trace_id="span_keep_1"):
                telemetry._read_history(SESSION, time.monotonic() + 1.0, 20, ticket=None)

        rows = self._rows("orca-telemetry.jsonl")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["trace_id"], "span_keep_1")

    def test_callback_span_and_emit_do_not_overwrite_origin_ticket_trace(self):
        pika_observability.remember_ticket_trace(TICKET, "origin_trace_1")
        with self.runtime_log.span("card.progress", trace_id="cb_trace_9", ticket=TICKET):
            emitted = self.runtime_log.emit("card.progress.step", trace_id="cb_emit_2", ticket=TICKET)

        self.assertEqual(emitted["trace_id"], "cb_emit_2")
        self.assertEqual(self._rows("bridge.jsonl")[-1]["trace_id"], "cb_trace_9")
        self.assertEqual(pika_observability.lookup_ticket_trace(TICKET), "origin_trace_1")

    def test_flush_finish_does_not_retry_or_sleep_on_circuit_open(self):
        ev = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_fin_cb",
            "event_id": "evt_fin_cb",
            "create_time": "1700000000000",
            "content": "circuit open finish test",
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, "om_fin_cb", json.dumps(ev)),
            )
            bridge.conversation.register(self.db, TICKET, ev, bridge.OWNER_SCOPE)
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage,version,finish_color,finish_pending) "
                "VALUES (?,?,?,?,?,?,?)",
                (TICKET, "card", "om_card_fin_cb", "已完成", 1, "green", 1),
            )

        goal_receipt = {
            "choices": [
                {"message": {"content": json.dumps({"title": "测试任务", "summary": "熔断测试"}, ensure_ascii=False)}}
            ]
        }
        direct = Mock()
        direct.patch_card.side_effect = bridge.feishu_direct.CircuitOpen()

        with (
            patch.object(bridge.task_goal.deepseek_client, "chat_completion", return_value=(goal_receipt, None, None)),
            patch.object(bridge.progress, "_resolve_direct_client", return_value=direct),
            patch.object(delivery_retry.time, "sleep") as sleep_mock,
        ):
            result = progress_monitor.flush_finish(bridge, self.db, TICKET)

        self.assertFalse(result)
        self.assertEqual(direct.patch_card.call_count, 1)
        sleep_mock.assert_not_called()
        self.assertEqual(
            self.db.execute("SELECT finish_pending FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()[0], 1
        )
        rows = self._rows("bridge-progress.jsonl")
        self.assertEqual(rows[-1]["outcome"], "finish_failed")
        self.assertEqual(rows[-1]["summary"].get("error_type"), "CircuitOpen")


if __name__ == "__main__":
    unittest.main()
