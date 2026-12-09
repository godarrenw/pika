"""Regression tests for Issue #34 quiet_update adaptive backoff."""

import contextlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import bridge
import feishu_direct
import progress
import progress_backoff
import progress_monitor


TICKET_A = "a" * 48
TICKET_B = "b" * 48
TICKET_C = "c" * 48


def _event(mid="om_msg_1", eid="evt_msg_1", create_time=1_700_000_000_000):
    return {
        "type": bridge.EVENT,
        "message_type": "text",
        "sender_type": "user",
        "chat_type": "p2p",
        "chat_id": bridge.OWNER_DM_CHAT,
        "sender_id": bridge.OWNER,
        "message_id": mid,
        "event_id": eid,
        "create_time": str(create_time),
        "content": "quiet backoff test",
    }


class QuietUpdateBackoffTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge,
                PRIVATE=self.private,
                _DEFAULT_PRIVATE=self.private,
                CONFIG=self.private / "bridge.json",
            )
        )
        progress_backoff.reset(bridge)
        self.addCleanup(lambda: progress_backoff.reset(bridge))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))
        bridge.progress.schema(self.db)
        bridge.progress_columns(self.db)
        bridge.conversation.schema(self.db)
        progress_monitor.recovery_schema(self.db)

    def _rows(self):
        path = self.private / "logs" / "bridge-progress.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]

    def _enroll_card(self, ticket, *, mid="om_card_1", finish_pending=0, finish_color=None, mode="card", card=True):
        ev = _event(mid=f"om_{ticket[:6]}", eid=f"evt_{ticket[:6]}")
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (ticket, ev["message_id"], json.dumps(ev)),
            )
            bridge.conversation.register(self.db, ticket, ev, bridge.OWNER_SCOPE)
            if card:
                self.db.execute(
                    """INSERT INTO progress_cards(ticket,mode,card,stage,version,ping_at,finish_pending,finish_color)
                    VALUES (?,?,?,?,?,?,?,?)""",
                    (
                        ticket,
                        mode,
                        mid if mode == "card" else None,
                        progress.FIRST_CARD_TEXT,
                        1,
                        0,
                        finish_pending,
                        finish_color,
                    ),
                )
        return ev

    def _common_patches(self):
        goal_receipt = {
            "choices": [
                {"message": {"content": json.dumps({"title": "测试任务", "summary": "退避测试"}, ensure_ascii=False)}}
            ]
        }
        return [
            patch.object(bridge.task_goal.deepseek_client, "chat_completion", return_value=(goal_receipt, None, None)),
            patch.object(bridge, "config", return_value={"owner_dm": True, "group": None}),
            patch.object(bridge, "accepts", return_value=True),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge, "float_progress", return_value=False),
        ]

    def test_slow_patch_triggers_exponential_backoff_and_healthy_patch_resets(self):
        self._enroll_card(TICKET_A)
        clock = [100.0]
        wall = [1_700_000_100.0]
        step = [0]

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": f"step-{step[0]}"}

        fake_activity.cache = {}

        def slow_then_fast(*_args, **_kwargs):
            if step[0] <= 2:
                clock[0] += 3.5  # >= 3000ms -> slow_patch
            else:
                clock[0] += 0.2  # healthy patch
            return {"retried": False, "attempts": 1}

        cycle = bridge.ProgressPass()
        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "time", side_effect=lambda: wall[0]))
            patch_card = stack.enter_context(patch.object(bridge.progress, "patch_card", side_effect=slow_then_fast))

            # 1st slow patch -> level 1 (10s backoff)
            step[0] = 1
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 1)
            level, blocked_until, reason = progress_backoff.current_state(bridge)
            self.assertEqual((level, reason), (1, "slow_patch"))
            self.assertAlmostEqual(blocked_until, 103.5 + 10.0)

            # 4s later, fingerprint changed, still inside 10s backoff -> skipped!
            step[0] = 2
            clock[0] += 4.0
            wall[0] += 4.0
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 1)

            # Advance past 10s backoff -> 2nd slow patch -> level 2 (20s backoff)
            clock[0] = blocked_until + 0.1
            wall[0] += 10.0
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 2)
            level, blocked_until, reason = progress_backoff.current_state(bridge)
            self.assertEqual((level, reason), (2, "slow_patch"))
            self.assertAlmostEqual(blocked_until, clock[0] + 20.0)

            # 15s later -> still skipped inside 20s backoff
            step[0] = 3
            clock[0] += 15.0
            wall[0] += 15.0
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 2)

            # Advance past 20s backoff -> healthy patch resets backoff cleanly
            clock[0] = blocked_until + 0.1
            wall[0] += 10.0
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 3)
            self.assertEqual(progress_backoff.current_state(bridge), (0, 0.0, None))

            # Baseline cadence (4s > LIVE_SECONDS) works immediately again
            step[0] = 4
            clock[0] += 4.0
            wall[0] += 4.0
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 4)

    def test_read_timeout_error_backs_off_quiet_update_with_cap(self):
        self._enroll_card(TICKET_A)
        clock = [200.0]

        class ReadTimeoutError(OSError):
            pass

        exc = progress.RequestError("transport_error:ReadTimeoutError")
        exc.__cause__ = ReadTimeoutError("read timed out")

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "running"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            patch_card = stack.enter_context(patch.object(bridge.progress, "patch_card", side_effect=exc))

            for expected_level, expected_delay in [(1, 10.0), (2, 20.0), (3, 40.0), (4, 80.0), (5, 120.0), (5, 120.0)]:
                with self.assertRaises(progress.RequestError):
                    progress_monitor.quiet_update(
                        bridge, self.db, fake_activity, TICKET_A, 0, progress.FIRST_CARD_TEXT, "1=1"
                    )
                level, blocked_until, reason = progress_backoff.current_state(bridge)
                self.assertEqual((level, reason), (expected_level, "timeout_patch"))
                self.assertAlmostEqual(blocked_until, clock[0] + expected_delay)
                # While inside backoff window, quiet_update skips without calling patch_card
                before = patch_card.call_count
                progress_monitor.quiet_update(
                    bridge, self.db, fake_activity, TICKET_A, 0, progress.FIRST_CARD_TEXT, "1=1"
                )
                self.assertEqual(patch_card.call_count, before)
                clock[0] = blocked_until + 0.1

    def test_open_circuit_skips_quiet_update_without_burning_retries_or_uncertain(self):
        self._enroll_card(TICKET_A)
        clock = [300.0]
        breaker = feishu_direct._CircuitBreaker(lambda: clock[0])
        breaker.failures = 3
        breaker.open_until = 330.0
        direct = Mock()
        direct._circuits = {"rest": breaker}

        cycle = bridge.ProgressPass()
        # Simulate an earlier non-circuit failure recorded on this ticket to verify it is NOT falsely cleared.
        cycle.failures[("update", TICKET_A)] = (1, 299.0)

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "thinking"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(bridge.progress, "_resolve_direct_client", return_value=direct))
            patch_card = stack.enter_context(patch.object(bridge.progress, "patch_card"))

            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)

        patch_card.assert_not_called()
        self.assertEqual(cycle.failures[("update", TICKET_A)][0], 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM progress_uncertain").fetchone()[0], 0)
        outcomes = [r["outcome"] for r in self._rows()]
        self.assertNotIn("circuit_open", outcomes)
        self.assertNotIn("uncertain", outcomes)
        self.assertNotIn("recovered", outcomes)

    def test_circuit_open_exception_during_patch_backs_off_without_error_storm(self):
        self._enroll_card(TICKET_A)
        clock = [400.0]
        cycle = bridge.ProgressPass()

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "editing"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            patch_card = stack.enter_context(
                patch.object(bridge.progress, "patch_card", side_effect=progress.CircuitOpen("circuit_open"))
            )

            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 1)
            # Second tick inside backoff window does not even call patch_card
            clock[0] += 3.0
            bridge.quiet_updates(self.db, fake_activity, cycle=cycle)
            self.assertEqual(patch_card.call_count, 1)

        self.assertEqual(cycle.failures, {})
        self.assertEqual(progress_backoff.current_state(bridge)[2], "circuit_open")
        outcomes = [r["outcome"] for r in self._rows()]
        self.assertNotIn("circuit_open", outcomes)
        self.assertNotIn("uncertain", outcomes)

    def test_first_and_finish_are_not_starved_by_quiet_update_backoff(self):
        # Ticket A: active card in quiet_update
        self._enroll_card(TICKET_A, mid="om_card_a")
        # Ticket B: pending finish card
        self._enroll_card(TICKET_B, mid="om_card_b", finish_pending=1, finish_color="green")
        # Ticket C: needs initial 'first' card (mode='new', no progress_cards row yet)
        ev_c = _event(mid="om_c", eid="evt_c", create_time=1_699_999_000_000)
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET_C, ev_c["message_id"], json.dumps(ev_c)),
            )
            bridge.conversation.register(self.db, TICKET_C, ev_c, bridge.OWNER_SCOPE)

        clock = [500.0]
        # Put quiet_update into backoff
        progress_backoff.record_pressure(bridge, reason="slow_patch", now=clock[0])

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "working"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(bridge, "_live_direct_client", return_value=False))
            post_mock = stack.enter_context(patch.object(bridge, "post_card", return_value=("om_card_c", None)))
            patch_mock = stack.enter_context(
                patch.object(bridge.progress, "patch_card", return_value={"retried": False, "attempts": 1})
            )

            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())

        # 'first' created card for TICKET_C
        self.assertEqual(post_mock.call_count, 1)
        self.assertEqual(post_mock.call_args.args[0]["message_id"], "om_c")
        # 'finish' patched card for TICKET_B, while 'quiet_update' for TICKET_A was skipped!
        self.assertEqual(patch_mock.call_count, 1)
        self.assertEqual(patch_mock.call_args.args[0], "om_card_b")
        self.assertTrue(patch_mock.call_args.kwargs.get("finished"))

    def test_open_cli_circuit_skips_quiet_update(self):
        self._enroll_card(TICKET_A)
        clock = [600.0]
        cli_breaker = feishu_direct._CircuitBreaker(lambda: clock[0])
        cli_breaker.failures = 3
        cli_breaker.open_until = 630.0
        key = (feishu_direct.DEFAULT_DOMAIN, None)

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "cli-check"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(bridge.progress, "_resolve_direct_client", return_value=None))
            stack.enter_context(patch.object(bridge, "environment", return_value={}))
            stack.enter_context(patch.dict(feishu_direct._CLI_CIRCUITS, {key: cli_breaker}, clear=True))
            patch_card = stack.enter_context(
                patch.object(bridge.progress, "patch_card", return_value={"retried": False, "attempts": 1})
            )

            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())
            patch_card.assert_not_called()
            row_before = self.db.execute(
                "SELECT stage, ping_at, version FROM progress_cards WHERE ticket=?", (TICKET_A,)
            ).fetchone()
            self.assertEqual(row_before, (progress.FIRST_CARD_TEXT, 0, 1))

            # Advance fake clock past open_until and verify recovery.
            clock[0] = 631.0
            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())

        self.assertEqual(patch_card.call_count, 1)
        self.assertEqual(patch_card.call_args.args[0], "om_card_1")
        self.assertEqual(patch_card.call_args.args[1], progress.FIRST_CARD_TEXT)
        self.assertIsNone(patch_card.call_args.kwargs.get("color"))
        row_after = self.db.execute(
            "SELECT stage, ping_at, version FROM progress_cards WHERE ticket=?", (TICKET_A,)
        ).fetchone()
        self.assertEqual(row_after[0], progress.FIRST_CARD_TEXT)
        self.assertGreater(row_after[1], 0)

    def test_open_cli_circuit_still_checked_when_direct_client_healthy(self):
        self._enroll_card(TICKET_A)
        clock = [600.0]
        cli_breaker = feishu_direct._CircuitBreaker(lambda: clock[0])
        cli_breaker.failures = 3
        cli_breaker.open_until = 630.0
        key = (feishu_direct.DEFAULT_DOMAIN, None)
        healthy_direct = Mock()
        healthy_direct.is_circuit_open.return_value = False
        healthy_direct._circuits = {"rest": feishu_direct._CircuitBreaker(lambda: clock[0])}

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "cli-check"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(bridge.progress, "_resolve_direct_client", return_value=healthy_direct))
            stack.enter_context(patch.object(bridge, "environment", return_value={}))
            stack.enter_context(patch.dict(feishu_direct._CLI_CIRCUITS, {key: cli_breaker}, clear=True))
            patch_card = stack.enter_context(
                patch.object(bridge.progress, "patch_card", return_value={"retried": False, "attempts": 1})
            )

            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())
            patch_card.assert_not_called()
            row_before = self.db.execute(
                "SELECT stage, ping_at, version FROM progress_cards WHERE ticket=?", (TICKET_A,)
            ).fetchone()
            self.assertEqual(row_before, (progress.FIRST_CARD_TEXT, 0, 1))

            clock[0] = 631.0
            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())

        self.assertEqual(patch_card.call_count, 1)
        self.assertEqual(patch_card.call_args.args[0], "om_card_1")
        self.assertEqual(patch_card.call_args.args[1], progress.FIRST_CARD_TEXT)
        row_after = self.db.execute(
            "SELECT stage, ping_at, version FROM progress_cards WHERE ticket=?", (TICKET_A,)
        ).fetchone()
        self.assertEqual(row_after[0], progress.FIRST_CARD_TEXT)
        self.assertGreater(row_after[1], 0)

    def test_translation_refresh_respects_quiet_backoff(self):
        self._enroll_card(TICKET_A)
        with self.db:
            bridge.save_progress_live(
                self.db,
                TICKET_A,
                "Running checks",
                None,
                None,
                {"live_detail": "Running checks", "plan_text": None, "milestone": None},
                pending_translation=True,
            )
            self.db.execute("UPDATE progress_cards SET ping_at=? WHERE ticket=?", (9999999999.0, TICKET_A))
        clock = [600.0]
        cli_breaker = feishu_direct._CircuitBreaker(lambda: clock[0])
        cli_breaker.failures = 3
        cli_breaker.open_until = 630.0
        key = (feishu_direct.DEFAULT_DOMAIN, None)

        def fake_activity(_ticket):
            return {"model": "Gemini 4 Hydrogen", "action": "idle"}

        fake_activity.cache = {}

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(progress_backoff.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(progress_monitor.time, "monotonic", side_effect=lambda: clock[0]))
            stack.enter_context(patch.object(bridge.progress, "_resolve_direct_client", return_value=None))
            stack.enter_context(patch.object(bridge, "environment", return_value={}))
            stack.enter_context(patch.dict(feishu_direct._CLI_CIRCUITS, {key: cli_breaker}, clear=True))
            stack.enter_context(
                patch.object(
                    bridge._progress_translations,
                    "display",
                    side_effect=lambda text: "正在运行检查" if text == "Running checks" else text,
                )
            )
            stack.enter_context(patch.object(bridge._progress_translations, "waiting", return_value=False))
            patch_card = stack.enter_context(
                patch.object(bridge.progress, "patch_card", return_value={"retried": False, "attempts": 1})
            )

            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())
            patch_card.assert_not_called()
            trans_before, pending_before = self.db.execute(
                "SELECT live_translation, translation_pending FROM progress_cards WHERE ticket=?", (TICKET_A,)
            ).fetchone()
            self.assertEqual(json.loads(trans_before)["live_detail"], "Running checks")
            self.assertEqual(pending_before, 1)

            # Advance past open_until and verify translation patch runs and persists.
            clock[0] = 631.0
            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())

        self.assertEqual(patch_card.call_count, 1)
        self.assertEqual(patch_card.call_args.args[0], "om_card_1")
        self.assertEqual(patch_card.call_args.kwargs.get("live_detail"), "正在运行检查")
        trans_after, pending_after = self.db.execute(
            "SELECT live_translation, translation_pending FROM progress_cards WHERE ticket=?", (TICKET_A,)
        ).fetchone()
        self.assertEqual(json.loads(trans_after)["live_detail"], "正在运行检查")
        self.assertEqual(pending_after, 0)


if __name__ == "__main__":
    unittest.main()
