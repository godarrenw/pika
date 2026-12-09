"""Regression tests for Issue #33: stray literal @, bot mentions in open auto-topic groups, and compact timeout."""

import contextlib
import io
import sqlite3
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bridge
import triage
import windows


class Issue33MentionsAndCompactTests(unittest.TestCase):
    def test_looks_directed_elsewhere_ignores_stray_literal_at_and_emails(self):
        self.assertFalse(bridge.looks_directed_elsewhere("@不是之前改的"))
        self.assertFalse(bridge.looks_directed_elsewhere("@不是之前改的", []))
        self.assertFalse(bridge.looks_directed_elsewhere("@不是之前改的", None))
        self.assertFalse(bridge.looks_directed_elsewhere("这是 @ 符号"))
        self.assertFalse(bridge.looks_directed_elsewhere("contact test@example.com"))
        self.assertTrue(bridge.looks_directed_elsewhere("@小王，看下", [{"id": "ou_other", "key": "@小王"}]))

    def test_triage_explicit_bot_request_alongside_other_mention(self):
        with patch("triage._model_decision") as api:
            result = triage.classify(
                "@_user_1 要 pika 帮你排一下吗",
                sender_role="topic_member",
                mentions_other=True,
            )
        self.assertEqual((result["decision"], result["method"]), ("reply", "rule"))
        self.assertTrue(triage.is_direct_pika_question("@_user_1 要 pika 帮你排一下吗"))
        api.assert_not_called()

    def test_compact_default_timeout_is_90s_and_reconciles_late_completion(self):
        self.assertEqual(windows.COMPACT_WAIT_TIMEOUT_SECONDS, 90.0)
        high_cu = {
            "window": {"tokens": 1_048_576},
            "used": {"kind": "report", "usedTokens": 195_000},
        }
        low_cu = {
            "window": {"tokens": 1_048_576},
            "used": {"kind": "report", "usedTokens": 35_000},
        }
        idle_high = {
            "working": False,
            "latestTurn": {
                "itemId": "item-1",
                "turn": {"turnId": "turn-1", "state": "completed", "contextUsage": high_cu},
            },
            "items": [],
        }
        still_working = {"working": True, "latestTurn": {"itemId": "item-c", "turn": {"state": "running"}}}
        compacted_page = {
            "working": False,
            "latestTurn": {
                "itemId": "item-c",
                "turn": {"turnId": "turn-c", "userItemId": "user-c", "state": "completed", "contextUsage": low_cu},
            },
            "items": [
                {
                    "itemId": "user-c",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ],
        }

        now = 0.0

        def sleep(seconds):
            nonlocal now
            now += seconds

        clock = SimpleNamespace(monotonic=lambda: now, time=lambda: now, sleep=sleep)
        with (
            contextlib.closing(sqlite3.connect(":memory:")) as db,
            contextlib.redirect_stderr(io.StringIO()),
            patch.object(windows, "time", clock),
        ):
            timed_out = windows.maybe_compact_session(
                "sess-late",
                db=db,
                history=idle_high,
                wait_timeout=0.01,
                poll_interval=0.005,
                read_history=lambda s: still_working,
                send_fn=lambda s, p: {"orcaSessionId": s},
            )
            self.assertEqual(timed_out["action"], "timeout")
            row = db.execute("SELECT outcome FROM session_compactions WHERE session='sess-late'").fetchone()
            self.assertEqual(row, ("timeout",))

            # Later, when compaction settles, the next check reconciles outcome to compacted.
            followup = windows.maybe_compact_session(
                "sess-late",
                db=db,
                history=compacted_page,
                send_fn=lambda *args: self.fail("must not re-compact after settling"),
            )
            self.assertEqual(followup, {"action": "skipped", "reason": "already_compacted_turn"})
            row_after = db.execute(
                "SELECT outcome, post_turn_id FROM session_compactions WHERE session='sess-late'"
            ).fetchone()
            self.assertEqual(row_after, ("compacted", "item-c/turn-c"))

            # If compaction settles right at the deadline during the final sleep, final check catches it.
            polls = 0

            def settles_at_deadline(_session):
                nonlocal polls
                polls += 1
                return compacted_page if polls >= 2 else still_working

            caught = windows.maybe_compact_session(
                "sess-deadline-catch",
                db=db,
                history=idle_high,
                wait_timeout=0.01,
                poll_interval=0.005,
                read_history=settles_at_deadline,
                send_fn=lambda s, p: {"orcaSessionId": s},
            )
            self.assertEqual(caught["action"], "compacted")
