"""Regression tests for Issue #34 translation patch backoff and failure preservation."""

import contextlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import bridge
import feishu_direct
import progress
import progress_backoff
import progress_monitor


TICKET_A = "a" * 48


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


class TranslationBackoffTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        progress_backoff.reset(bridge)
        self.addCleanup(lambda: progress_backoff.reset(bridge))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))
        bridge.progress.schema(self.db)
        bridge.progress_columns(self.db)
        bridge.conversation.schema(self.db)
        progress_monitor.recovery_schema(self.db)

    def _enroll_pending_translation(self, ticket=TICKET_A):
        ev = _event(mid=f"om_{ticket[:6]}", eid=f"evt_{ticket[:6]}")
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (ticket, ev["message_id"], json.dumps(ev)),
            )
            bridge.conversation.register(self.db, ticket, ev, bridge.OWNER_SCOPE)
            self.db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage,version,ping_at,finish_pending,finish_color) VALUES (?,?,?,?,?,?,?,?)",
                (ticket, "card", "om_card_1", progress.FIRST_CARD_TEXT, 1, 0, 0, None),
            )
            bridge.save_progress_live(
                self.db,
                ticket,
                "Running checks",
                None,
                None,
                {"live_detail": "Running checks", "plan_text": None, "milestone": None},
                pending_translation=True,
            )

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
            patch.object(
                bridge._progress_translations,
                "display",
                side_effect=lambda t: "正在运行检查" if t == "Running checks" else t,
            ),
            patch.object(bridge._progress_translations, "waiting", return_value=False),
        ]

    def test_translation_refresh_respects_quiet_backoff(self):
        self._enroll_pending_translation(TICKET_A)
        with self.db:
            self.db.execute("UPDATE progress_cards SET ping_at=? WHERE ticket=?", (9999999999.0, TICKET_A))
        clock = [600.0]
        cli_breaker = feishu_direct._CircuitBreaker(lambda: clock[0])
        cli_breaker.failures, cli_breaker.open_until = 3, 630.0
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
            patch_card = stack.enter_context(
                patch.object(bridge.progress, "patch_card", return_value={"retried": False, "attempts": 1})
            )

            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())
            patch_card.assert_not_called()
            trans_before, pending_before = self.db.execute(
                "SELECT live_translation, translation_pending FROM progress_cards WHERE ticket=?", (TICKET_A,)
            ).fetchone()
            self.assertEqual((json.loads(trans_before)["live_detail"], pending_before), ("Running checks", 1))

            clock[0] = 631.0
            bridge.quiet_updates(self.db, fake_activity, cycle=bridge.ProgressPass())

        self.assertEqual(patch_card.call_count, 1)
        self.assertEqual(patch_card.call_args.args[0], "om_card_1")
        self.assertEqual(patch_card.call_args.kwargs.get("live_detail"), "正在运行检查")
        trans_after, pending_after = self.db.execute(
            "SELECT live_translation, translation_pending FROM progress_cards WHERE ticket=?", (TICKET_A,)
        ).fetchone()
        self.assertEqual((json.loads(trans_after)["live_detail"], pending_after), ("正在运行检查", 0))

    def test_translate_phase_preserves_failure_on_circuit_open_skip(self):
        self._enroll_pending_translation(TICKET_A)
        with self.db:
            self.db.execute("UPDATE inbox SET state='await_choice' WHERE ticket=?", (TICKET_A,))
        cycle = bridge.ProgressPass()
        cycle.failures[("translate", TICKET_A)] = (2, 0.0)
        recovered = []

        with contextlib.ExitStack() as stack:
            for ctx in self._common_patches():
                stack.enter_context(ctx)
            stack.enter_context(patch.object(bridge.progress, "patch_card", side_effect=feishu_direct.CircuitOpen()))
            stack.enter_context(
                patch.object(
                    progress_monitor.progress_events,
                    "emit_api_recovered",
                    side_effect=lambda *a, **kw: recovered.append(kw),
                )
            )

            with cycle.ticket(self.db, "translate", TICKET_A) as acquired:
                self.assertTrue(acquired)
                bridge.refresh_progress_translation(self.db, TICKET_A, locked=True)

        self.assertEqual(cycle.failures.get(("translate", TICKET_A), (None,))[0], 2)
        self.assertEqual(recovered, [])


if __name__ == "__main__":
    unittest.main()
