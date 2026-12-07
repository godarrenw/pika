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
        self.assertLessEqual(seen_timeouts[0][1], telemetry._OPTIONS_LOOKUP_SECONDS + 1e-6)
        self.assertGreaterEqual(seen_timeouts[1][1], telemetry._MIN_HISTORY_SECONDS - 1e-6)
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

        rows = self._rows("bridge-progress.jsonl")
        self.assertEqual(
            [(r["outcome"], r["level"]) for r in rows],
            [("slow_patch", "INFO"), ("timeout_patch", "WARNING"), ("retry_patch", "WARNING")],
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

        def flaky_patch(*_args, **_kwargs):
            attempts.append(1)
            if len(attempts) < 3:
                raise progress.RequestError("transient_net")

        with (
            patch.object(bridge.progress, "patch_card", side_effect=flaky_patch),
            patch.object(delivery_retry.time, "sleep") as sleep_mock,
        ):
            progress_monitor.flush_finish(bridge, self.db, TICKET)

        self.assertEqual(len(attempts), 3)
        self.assertEqual(sleep_mock.call_count, 2)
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

        def rejected_patch(*_args, **_kwargs):
            rejected_calls.append(1)
            raise progress.Rejected("message recalled")

        with (
            patch.object(bridge.progress, "patch_card", side_effect=rejected_patch),
            patch.object(delivery_retry.time, "sleep") as sleep_mock,
        ):
            result = progress_monitor.flush_finish(bridge, self.db, TICKET)

        self.assertFalse(result)
        self.assertEqual(len(rejected_calls), 1)
        sleep_mock.assert_not_called()


if __name__ == "__main__":
    unittest.main()
