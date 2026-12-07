"""Regression tests for Jev triage timeout grace vs. budget exhaustion in event_watcher."""

from __future__ import annotations

import threading
import time
import unittest
from unittest.mock import patch

if __package__:
    from . import event_watcher as nerve, patrol_engine as patrol
else:
    import event_watcher as nerve
    import patrol_engine as patrol


class JevTriageTimeoutTests(unittest.TestCase):
    def setUp(self):
        nerve.clear_triage_cache()
        self.addCleanup(nerve.clear_triage_cache)

    def test_single_jev_timeout_fails_open_and_caches_fallback(self):
        stamp = 1_700_000_000
        rows = [dict(ts=stamp + 1, sender="示例同事", text="设备参数确认一下？", message_id="om_timeout")]
        payload = {
            "needs_attention": [],
            "groups": [{"kind": "messages", "chat_id": "oc_lab", "chat_name": "实验群", "items": rows}],
        }
        clock = [100.0]

        def decide_timeout(state, questions, *, timeout):
            clock[0] += timeout + 0.01
            return None

        with (
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 1}),
            patch.object(nerve, "_catch_up", return_value=payload),
            patch.object(nerve, "_message_pages", return_value=([], None)),
            patch.object(nerve.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(nerve.jev_client, "decide", side_effect=decide_timeout) as decide,
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            cursor, items, error = nerve._brain({"messages": stamp}, stamp + 3, False)
            self.assertEqual((cursor["messages"], error), (stamp + 1, None))
            self.assertNotIn("_triage_pending", cursor)
            self.assertEqual([item["message_id"] for item in items], ["om_timeout"])
            self.assertEqual(items[0]["triage_category"], "fallback")
            _, _, error = nerve._brain(cursor, stamp + 63, False)
            self.assertIsNone(error)
            self.assertEqual(decide.call_count, 1)

    def test_timeout_grace_keeps_page_open_for_fallback_return(self):
        stamp = 1_700_000_000
        rows = [dict(ts=stamp + 1, sender="示例同事", text="实验方案确认一下？", message_id="om_grace")]
        payload = {
            "needs_attention": [],
            "groups": [{"kind": "messages", "chat_id": "oc_lab", "chat_name": "实验群", "items": rows}],
        }
        gate = threading.Event()
        self.addCleanup(gate.set)

        def slow_fallback(**kwargs):
            gate.wait(0.08)
            return {"actionable": True, "category": "fallback", "source": "fallback"}

        with (
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 1}),
            patch.object(nerve, "_catch_up", return_value=payload),
            patch.object(nerve, "_message_pages", return_value=([], None)),
            patch.object(nerve, "JEV_TRIAGE_BUDGET", 2.0),
            patch.object(nerve, "JEV_CALL_TIMEOUT", 0.05),
            patch.object(nerve, "JEV_TIMEOUT_GRACE", 0.5),
            patch.object(nerve, "JEV_CONCURRENCY", 1),
            patch.object(nerve.jev_client, "triage_inbox_message", side_effect=slow_fallback),
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            cursor, items, error = nerve._brain({"messages": stamp}, stamp + 3, False)
        self.assertEqual((cursor["messages"], error), (stamp + 1, None))
        self.assertNotIn("_triage_pending", cursor)
        self.assertEqual([item["message_id"] for item in items], ["om_grace"])
        self.assertEqual(items[0]["triage_category"], "fallback")

    def test_unresponsive_jev_client_trips_budget_without_hanging_until_deadline(self):
        stamp = 1_700_000_000
        rows = [dict(ts=stamp + 1, sender="示例同事", text="实验进度如何？", message_id="om_stuck")]
        payload = {
            "needs_attention": [],
            "groups": [{"kind": "messages", "chat_id": "oc_lab", "chat_name": "实验群", "items": rows}],
        }
        release = threading.Event()
        self.addCleanup(release.set)

        def stuck_triage(**kwargs):
            release.wait(2.0)
            return {"actionable": True, "category": "fallback", "source": "fallback"}

        with (
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 1}),
            patch.object(nerve, "_catch_up", return_value=payload),
            patch.object(nerve, "_message_pages", return_value=([], None)),
            patch.object(nerve, "JEV_TRIAGE_BUDGET", 2.0),
            patch.object(nerve, "JEV_CALL_TIMEOUT", 0.05),
            patch.object(nerve, "JEV_TIMEOUT_GRACE", 0.05),
            patch.object(nerve, "JEV_CONCURRENCY", 1),
            patch.object(nerve.jev_client, "triage_inbox_message", side_effect=stuck_triage),
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            started = time.monotonic()
            cursor, items, error = nerve._brain({"messages": stamp}, stamp + 3, False)
            elapsed = time.monotonic() - started
        self.assertEqual((cursor["messages"], error), (stamp + 1, "JevBudgetExceeded"))
        self.assertEqual(items, [])
        self.assertEqual(len(cursor["_triage_pending"]), 1)
        self.assertLess(elapsed, 1.0)


if __name__ == "__main__":
    unittest.main()
