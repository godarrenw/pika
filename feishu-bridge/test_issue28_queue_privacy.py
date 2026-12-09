"""Regression tests for PR #29 Round 2: queued summary privacy isolation."""

from __future__ import annotations

import contextlib
import json
from pathlib import Path
import tempfile
from typing import Any
import unittest
from unittest.mock import patch

import bridge
import progress
import progress_monitor
import progress_reconcile
import telemetry
from tools import pika_observability


SESSION = "11111111-1111-4111-8111-111111111111"
WORKER_SESSION = "33333333-3333-4333-8333-333333333333"
T1, T2, T3, T_UNKNOWN = "1" * 48, "2" * 48, "3" * 48, "8" * 48
GROUP_CHAT = "oc_testgroupalpha"
AUTO_GROUP = "oc_testautogroup"
MODELS_OK = {"current": {"model": "gemini-4-hydrogen", "effort": "medium"}}


def _user(item_id: str, ticket: str) -> dict:
    return {
        "itemId": item_id,
        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": f"飞书收件 {ticket}/0。"}]},
    }


def _event(mid: str, *, chat_type: str = "group", chat_id: str = GROUP_CHAT, content: str = "任务") -> dict:
    ev: dict = {
        "type": bridge.EVENT,
        "message_type": "text",
        "sender_type": "user",
        "chat_type": chat_type,
        "chat_id": chat_id,
        "sender_id": bridge.OWNER,
        "message_id": mid,
        "root_id": "",
        "create_time": "1800000000000",
        "content": content,
        "mentions": [],
    }
    if chat_type == "group":
        ev["_active_topic"] = True
    return ev


def _queued_page(*, ticket: str, pred_ticket: str | None, pred_user_id: str | None = "u2") -> dict:
    items: list[dict] = [_user("u1", ticket)]
    if pred_ticket and pred_user_id:
        items.append(_user(pred_user_id, pred_ticket))
    items.append(
        {
            "itemId": "plan_b",
            "turnScope": {"turnItemId": "turn_2"},
            "body": {
                "kind": "tool-call",
                "name": "update_steps",
                "state": "completed",
                "toolCallId": "p_b",
                "input": {"steps": [{"title": "私人机密步骤", "status": "in_progress"}]},
            },
        }
    )
    turn_obj: dict = {"turnId": "turn_2", "state": "running"}
    if pred_user_id:
        turn_obj["userItemId"] = pred_user_id
    return {
        "page": {
            "working": True,
            "latestTurn": {"itemId": "turn_2", "turn": turn_obj},
            "items": items,
            "backgroundTasks": {
                "tasks": [
                    {
                        "id": "bg_priv",
                        "kind": "command",
                        "description": "python3 secret_task.py --secret topsecret",
                        "state": "working",
                    }
                ]
            },
            "queuedMessages": [{"messageId": "q1", "state": "queued", "body": _user("q1", ticket)["body"]}],
        }
    }


class _OnceWake:
    def wait(self, _timeout: float) -> None:
        raise bridge.ListenerStopped

    def clear(self) -> None:
        return None


class QueuedSummaryPrivacyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.stack.enter_context(patch.dict("os.environ", {"HOME": str(self.private)}))
        self.stack.enter_context(
            patch.object(
                telemetry, "_history_log", pika_observability.Observability("orca-telemetry", private_dir=self.private)
            )
        )
        self.stack.enter_context(
            patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True})
        )
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        self.stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.stack.enter_context(patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fb: fb))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))

    def _seed(
        self,
        ticket: str,
        event: dict,
        *,
        card_mid: str | None = None,
        worker: str | None = None,
        created: int = 1800000000000,
    ) -> None:
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)",
                (ticket, event["message_id"], json.dumps(event), "claimed"),
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)
            self.db.execute(
                "UPDATE work SET owner_chat=?, worker=?, created=? WHERE ticket=?",
                (SESSION, worker, created, ticket),
            )
            if card_mid is not None:
                bridge.progress.schema(self.db)
                bridge.progress_columns(self.db)
                self.db.execute(
                    "INSERT INTO progress_cards(ticket,mode,card,stage,ping_at,task_summary) VALUES (?,'card',?,?,?,?)",
                    (ticket, card_mid, progress.FIRST_CARD_TEXT, 1800000000.0, event["content"]),
                )

    def test_non_detailed_queued_telemetry_withholds_predecessor_details(self) -> None:
        worker_page = {"page": {"working": False, "latestTurn": {"itemId": "w1", "turn": {"state": "completed"}}}}
        owner_page = _queued_page(ticket=T1, pred_ticket=T2, pred_user_id="u2")

        def fake_rpc(method: str, params: dict, **_kw: object) -> dict:
            if method == "sessionOptions.getCurrent":
                return MODELS_OK
            return worker_page if params.get("sessionId") == WORKER_SESSION else owner_page

        worker_show = {
            "dispatch": {"dispatchId": "ctx_w1", "sessionId": WORKER_SESSION, "status": "completed"},
            "projection": {"outcome": "succeeded"},
        }
        with (
            patch("telemetry._cli", return_value=worker_show),
            patch("telemetry.orca_runtime.call", side_effect=fake_rpc),
        ):
            worker_live = telemetry.inspect_live(SESSION, T1, worker="dispatch:ctx_w1", detailed=False)

        unattributed = _queued_page(ticket=T1, pred_ticket=None, pred_user_id=None)
        with patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, unattributed]):
            direct_live = telemetry.inspect_live(SESSION, T1, detailed=False)

        for label, live, expected_src in (("bound_worker", worker_live, T2), ("direct", direct_live, "")):
            with self.subTest(path=label):
                self.assertTrue(live["queued"])
                self.assertEqual(live["queue_position"], 1)
                self.assertEqual(live["fallback_turn_ticket"], expected_src)
                self.assertEqual(live["queue_summary"], "排队第 1 位 · 等待前序任务完成")
                self.assertEqual(live["action"], "排队第 1 位 · 等待前序任务完成")
                self.assertEqual(live["background_tasks"], [])
                self.assertEqual(
                    live["plan"],
                    "**队列等待状态**\n- ⏳ 排队第 1 位（共 1 条待处理）\n- 🔄 等待前序任务完成",
                )
                for forbidden in ("私人机密步骤", "secret_task.py", "topsecret"):
                    self.assertNotIn(forbidden, live["queue_summary"])
                    self.assertNotIn(forbidden, live["plan"])

    def test_group_cards_withhold_private_or_unverified_queued_summary(self) -> None:
        self._seed(
            T1,
            _event("om_pubgrp", chat_id=AUTO_GROUP, content="自动群任务"),
            card_mid="om_cardauto",
            worker="dispatch:ctx_w1",
        )
        self._seed(
            T2,
            _event("om_privdm", chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, content="私聊任务"),
            created=1800000099000,
        )
        bridge.windows.mark_private(self.db, T2, scope="ticket")
        self._seed(T3, _event("om_samegrp", chat_id=AUTO_GROUP, content="同群前序"), created=1800000099000)
        self.db.commit()

        # Fail-closed suppression checks: empty and unknown sources strip; same-group public preserves.
        for label, src, expect_suppressed in (
            ("empty", "", True),
            ("unknown", T_UNKNOWN, True),
            ("private_dm", T2, True),
            ("same_group_public", T3, False),
        ):
            with self.subTest(source=label):
                snap: dict[str, Any] = {
                    "queued": True,
                    "queue_position": 1,
                    "queue_total": 1,
                    "queue_summary": "排队第 1 位 · 等待前序任务完成：secret_task.py",
                    "action": "排队第 1 位 · 等待前序后台命令完成",
                    "plan": "**队列等待状态**\n- ⏳ 排队第 1 位（共 1 条待处理）\n- 🔄 前序后台命令：secret_task.py",
                    "background_tasks": [{"id": "bg_priv", "summary": "secret_task.py"}],
                    "fallback_turn_ticket": src,
                }
                changed = progress_reconcile.suppress_private_fallback_turn(bridge, self.db, T1, snap)
                self.assertEqual(changed, expect_suppressed)
                if expect_suppressed:
                    self.assertEqual(snap["queue_summary"], "排队第 1 位 · 等待前序任务完成")
                    self.assertNotIn("secret_task.py", snap["plan"])
                    self.assertEqual(snap["background_tasks"], [])
                else:
                    self.assertIn("secret_task.py", snap["queue_summary"])

        # End-to-end monitor_progress on AUTO_GROUP (detailed=True, group chat) waiting behind private DM T2.
        worker_page = {"page": {"working": False, "latestTurn": {"itemId": "w1", "turn": {"state": "completed"}}}}
        owner_page = _queued_page(ticket=T1, pred_ticket=T2, pred_user_id="u2")
        patched: list[dict] = []

        def fake_cli(argv: list[str], _env: dict, **_kw: object) -> bytes:
            if "patch" in argv:
                patched.append(json.loads(json.loads(argv[argv.index("--data") + 1])["content"]))
            return b'{"ok":true,"data":{"message_id":"om_unexpected"}}'

        def fake_rpc(method: str, params: dict, **_kw: object) -> dict:
            if method == "sessionOptions.getCurrent":
                return MODELS_OK
            return worker_page if params.get("sessionId") == WORKER_SESSION else owner_page

        worker_show = {
            "dispatch": {"dispatchId": "ctx_w1", "sessionId": WORKER_SESSION, "status": "completed"},
            "projection": {"outcome": "succeeded"},
        }
        with (
            patch.object(bridge, "AUTO_TOPIC_GROUPS", frozenset({AUTO_GROUP})),
            patch("telemetry._cli", return_value=worker_show),
            patch("telemetry.orca_runtime.call", side_effect=fake_rpc),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
            patch.object(progress_monitor.time, "time", return_value=1800000100.0),
        ):
            bridge.monitor_progress(_OnceWake())

        self.assertEqual(len(patched), 1)
        rendered = json.dumps(patched[0], ensure_ascii=False)
        self.assertIn("排队第 1 位 · 等待前序任务完成", rendered)
        for forbidden in ("私人机密步骤", "secret_task.py", "topsecret"):
            self.assertNotIn(forbidden, rendered)


if __name__ == "__main__":
    unittest.main()
