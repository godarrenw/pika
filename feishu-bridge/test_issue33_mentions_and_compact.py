"""Regression tests for Issue #33: stray literal @, bot mentions in open auto-topic groups, and compact timeout."""

import contextlib
import io
import sqlite3
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bridge
import bridge_store
import triage
import windows


class Issue33MentionsAndCompactTests(unittest.TestCase):
    def test_looks_directed_elsewhere_ignores_stray_literal_at_and_emails(self):
        self.assertFalse(bridge.looks_directed_elsewhere("@不是之前改的"))
        self.assertFalse(bridge.looks_directed_elsewhere("@不是之前改的", []))
        self.assertFalse(bridge.looks_directed_elsewhere("@不是之前改的", None))
        self.assertFalse(bridge.looks_directed_elsewhere("这是 @ 符号"))
        self.assertFalse(bridge.looks_directed_elsewhere("请检查 @- 和配置"))
        self.assertFalse(bridge.looks_directed_elsewhere("请检查 @. 和 @_ 配置"))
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
        for positive_text in (
            "@_user_1 要 pika 帮你排一下吗",
            "@_user_1 需要 pika 帮忙",
        ):
            with self.subTest(positive_text=positive_text):
                self.assertTrue(triage.explicitly_addresses_bot(positive_text))

        for negated_text in (
            "@_user_1 不需要 pika 处理报告，你来确认",
            "@_user_1 不要 pika 管这个",
            "@_user_1 不用 pika 处理",
            "@_user_1 别让 pika 插手",
            "@_user_1 不用叫 pika",
        ):
            with self.subTest(negated_text=negated_text):
                self.assertFalse(triage.explicitly_addresses_bot(negated_text))
                self.assertFalse(triage.is_direct_pika_question(negated_text))
                with patch("triage._model_decision", return_value="ignore"):
                    res = triage.classify(negated_text, sender_role="topic_member", mentions_other=True)
                self.assertNotEqual(res["decision"], "reply")
        self.assertTrue(triage.is_direct_pika_question("@_user_1 要 pika 帮你排一下吗"))
        api.assert_not_called()

    def test_triage_does_not_treat_third_person_or_email_as_direct_call(self):
        third_person = "@_user_1 这是 pika 给我的报告，请你确认"
        self.assertFalse(triage.explicitly_addresses_bot(third_person))
        self.assertFalse(triage.is_direct_pika_question(third_person))
        with patch("triage._model_decision") as api:
            result = triage.classify(third_person, sender_role="topic_member", mentions_other=True)
        self.assertEqual((result["decision"], result["method"]), ("absorb", "rule"))
        api.assert_not_called()

        for email_text in (
            "@_user_1 pika@example.com",
            "pika@example.com?",
            "@_user_1 要 pika@example.com 吗",
            "@_user_1 请看代码 `@Pika` 的用法",
            "@_user_1 示例：\n```\n@Pika 帮我看下\n```",
        ):
            with self.subTest(email_text=email_text):
                self.assertFalse(triage.explicitly_addresses_bot(email_text))
                self.assertFalse(triage.is_direct_pika_question(email_text))
                with patch("triage._model_decision", return_value="ignore"):
                    res = triage.classify(email_text, sender_role="topic_member", mentions_other=True)
                self.assertNotEqual(res["decision"], "reply")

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

    def test_compact_final_read_respects_db_deadline_budget(self):
        high_cu = {
            "window": {"tokens": 1_048_576},
            "used": {"kind": "report", "usedTokens": 195_000},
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

        # Case 1: Remaining db.deadline after loop leaves 1.4s -> final read timeout is capped at 0.4s.
        now = 0.0
        timeouts = []

        def sleep(seconds):
            nonlocal now
            now += seconds

        def slow_poll_reader(_session, timeout=None):
            timeouts.append(timeout)
            if len(timeouts) == 1:
                now_advance = 1.1
                sleep(now_advance)
            return still_working

        clock = SimpleNamespace(monotonic=lambda: now, time=lambda: now, sleep=sleep)
        with (
            contextlib.closing(sqlite3.connect(":memory:", factory=bridge_store.Connection)) as db,
            contextlib.redirect_stderr(io.StringIO()),
            patch.object(windows, "time", clock),
            patch.object(bridge_store.time, "monotonic", lambda: now),
        ):
            db.deadline = 2.5  # resolved_wait = min(90, 2.5 - 2.0) = 0.5
            res = windows.maybe_compact_session(
                "sess-budget-cap",
                db=db,
                history=idle_high,
                wait_timeout=10.0,
                poll_interval=0.1,
                read_history=slow_poll_reader,
                send_fn=lambda s, p: {"orcaSessionId": s},
            )
            self.assertEqual(res["action"], "timeout")
            self.assertEqual(len(timeouts), 2)
            # poll_interval (0.1) + reader sleep (1.1) -> now == 1.2, db.deadline == 2.5 -> remaining - 1.0 == 0.3
            self.assertAlmostEqual(timeouts[1], 0.3, places=6)

        # Case 2: Remaining db.deadline after loop is below 1.2s (budget < 0.2s) -> final read is skipped,
        # and _write_compact_state succeeds without OperationalError.
        now = 0.0
        timeouts = []

        def overrun_poll_reader(_session, timeout=None):
            timeouts.append(timeout)
            sleep(1.7)
            return still_working

        with (
            contextlib.closing(sqlite3.connect(":memory:", factory=bridge_store.Connection)) as db,
            contextlib.redirect_stderr(io.StringIO()),
            patch.object(windows, "time", clock),
            patch.object(bridge_store.time, "monotonic", lambda: now),
        ):
            db.deadline = 2.5
            res = windows.maybe_compact_session(
                "sess-budget-skip",
                db=db,
                history=idle_high,
                wait_timeout=10.0,
                poll_interval=0.1,
                read_history=overrun_poll_reader,
                send_fn=lambda s, p: {"orcaSessionId": s},
            )
            self.assertEqual(res["action"], "timeout")
            self.assertEqual(len(timeouts), 1)
            row = db.execute("SELECT outcome FROM session_compactions WHERE session='sess-budget-skip'").fetchone()
            self.assertEqual(row, ("timeout",))
