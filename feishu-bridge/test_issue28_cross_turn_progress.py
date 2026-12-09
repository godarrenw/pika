"""Regression tests for godarrenw/pika#28: cross-turn latestTurn progress fallback."""

from __future__ import annotations

import contextlib
import json
from pathlib import Path
import tempfile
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
T1, T2, T3, T4, T_ABSENT = "1" * 48, "2" * 48, "3" * 48, "4" * 48, "9" * 48
GROUP_CHAT = "oc_testgroupalpha"
OTHER_GROUP = "oc_testgroupbeta"
MODELS_OK = {"current": {"model": "gemini-4-hydrogen", "effort": "medium"}}


def _user(item_id: str, ticket: str) -> dict:
    return {
        "itemId": item_id,
        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": f"飞书收件 {ticket}/0。"}]},
    }


def _tool(name: str, state: str, *, scope: str, call_id: str, inputs: dict | None = None) -> dict:
    return {
        "itemId": f"item_{call_id}",
        "turnScope": {"turnItemId": scope},
        "body": {"kind": "tool-call", "name": name, "state": state, "toolCallId": call_id, "input": inputs or {}},
    }


def _plan(steps: list[dict], *, scope: str, call_id: str = "plan_1") -> dict:
    return _tool("update_steps", "completed", scope=scope, call_id=call_id, inputs={"steps": steps})


def _msg(text: str, *, scope: str) -> dict:
    return {
        "turnScope": {"turnItemId": scope},
        "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": text}]},
    }


def _page(working: bool, turn_id: str, user_item_id: str, items: list[dict], **extra: object) -> dict:
    state = "running" if working else "completed"
    return {
        "page": {
            "working": working,
            "latestTurn": {"itemId": turn_id, "turn": {"turnId": turn_id, "userItemId": user_item_id, "state": state}},
            "items": items,
            "queuedMessages": [],
            **extra,
        }
    }


def _event(
    mid: str, *, chat_type: str = "p2p", chat_id: str | None = None, root_id: str = "", content: str = "任务"
) -> dict:
    ev: dict = {
        "type": bridge.EVENT,
        "message_type": "text",
        "sender_type": "user",
        "chat_type": chat_type,
        "chat_id": chat_id or bridge.OWNER_DM_CHAT,
        "sender_id": bridge.OWNER,
        "message_id": mid,
        "root_id": root_id,
        "create_time": "1800000000000",
        "content": content,
        "mentions": [],
    }
    if chat_type == "group":
        ev["_active_topic"] = True
    return ev


class _OnceWake:
    def wait(self, _timeout: float) -> None:
        raise bridge.ListenerStopped

    def clear(self) -> None:
        return None


class CrossTurnLatestTurnProgressTests(unittest.TestCase):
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
        state: str = "claimed",
        owner_chat: str = SESSION,
        created: int = 1800000000000,
        card_mid: str | None = None,
        ping_at: float = 1800000050.0,
    ) -> None:
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)",
                (ticket, event["message_id"], json.dumps(event), state),
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)
            self.db.execute("UPDATE work SET owner_chat=?, created=? WHERE ticket=?", (owner_chat, created, ticket))
            if card_mid is not None:
                bridge.progress.schema(self.db)
                bridge.progress_columns(self.db)
                self.db.execute(
                    "INSERT INTO progress_cards(ticket,mode,card,stage,ping_at,task_summary) VALUES (?,'card',?,?,?,?)",
                    (ticket, card_mid, progress.FIRST_CARD_TEXT, ping_at, event["content"]),
                )

    def test_sequential_same_session_ticket_surfaces_latest_turn_with_tier_redaction(self) -> None:
        fake_token = "sk-" + "secret1234567890"
        page = _page(
            True,
            "turn_2",
            "u2",
            [
                _user("u1", T1),
                {"itemId": "turn_1", "body": {"kind": "turn", "userItemId": "u1"}},
                _user("u2", T2),
                _plan(
                    [
                        {"title": "排查 /tmp/demo/progress.py 进度逻辑", "status": "done"},
                        {"title": "运行单测验证修复", "status": "in_progress"},
                    ],
                    scope="turn_2",
                ),
                _msg("已更新 /tmp/demo/progress.py，正在跑测试", scope="turn_2"),
                _tool(
                    "run_command",
                    "running",
                    scope="turn_2",
                    call_id="c_test",
                    inputs={"CommandLine": f"pytest /tmp/demo/secret.py --token {fake_token}"},
                ),
            ],
        )
        for detailed in (True, False):
            with self.subTest(detailed=detailed), patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, page]):
                live = telemetry.inspect_live(SESSION, T1, detailed=detailed)
            self.assertTrue(live["cross_turn_fallback"])
            self.assertEqual(live["fallback_turn_ticket"], T2)
            self.assertTrue(live["session_has_pending_work"])
            self.assertIsNone(live["session_idle_seconds"])
            self.assertNotIn("/tmp/demo", live["plan"])
            self.assertNotIn("secret1234567890", live["actions_text"])
            if detailed:
                self.assertEqual(live["action"], "▶ 正在运行 pytest")
                self.assertIn("progress.py", live["plan"])
                self.assertIn("progress.py", live["milestone"])
            else:
                self.assertEqual(live["action"], "▶ 正在运行单元测试")
                self.assertIn("[已隐藏]", live["plan"])
                self.assertNotIn("progress.py", live["plan"])
                self.assertNotIn("secret.py", live["actions_text"])
                self.assertIn("运行单元测试", live["actions_text"])

    def test_batched_burst_and_own_turn_plan_fallback(self) -> None:
        page = _page(
            True,
            "turn_3",
            "u_batch",
            [
                _user("u1", T1),
                {"itemId": "turn_1", "body": {"kind": "turn", "userItemId": "u1"}},
                _plan([{"title": "初版计划", "status": "in_progress"}], scope="turn_1", call_id="p1"),
                _user("u2", T2),
                _tool("read_file", "running", scope="turn_3", call_id="r3", inputs={"path": "/tmp/demo/main.py"}),
            ],
        )
        for tid in (T1, T2):
            with self.subTest(ticket=tid), patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, page]):
                live = telemetry.inspect_live(SESSION, tid, detailed=True)
            self.assertTrue(live["cross_turn_fallback"])
            self.assertEqual(live["action"], "▶ 正在读取 main.py")
            if tid == T1:
                self.assertIn("初版计划", live["plan"])
            else:
                self.assertEqual(live["plan"], "")

    def test_deep_burst_paginates_older_pages_and_blocks_absent_ticket(self) -> None:
        tail = _page(
            True,
            "turn_2",
            "u2",
            [_user("u2", T2), _plan([{"title": "深分页步骤", "status": "in_progress"}], scope="turn_2")],
            hasOlder=True,
            window={"oldest": "cur_1"},
        )
        older = {"page": {"hasOlder": False, "items": [_user("u1", T1)]}}
        with patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, tail, older]):
            found = telemetry.inspect_live(SESSION, T1, detailed=True)
        self.assertTrue(found["cross_turn_fallback"])
        self.assertIn("深分页步骤", found["plan"])
        with patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, tail, older]):
            missing = telemetry.inspect_live(SESSION, T_ABSENT, detailed=True)
        self.assertFalse(missing["cross_turn_fallback"])
        self.assertEqual((missing["plan"], missing["action"], missing["milestone"]), ("", "", ""))

    def test_fallback_guards_block_idle_queued_older_compact_and_absent(self) -> None:
        cases = [
            (
                "idle",
                _page(
                    False,
                    "turn_2",
                    "u2",
                    [_user("u1", T1), _user("u2", T2), _plan([{"title": "旧步骤", "status": "done"}], scope="turn_2")],
                )["page"],
                False,
            ),
            (
                "queued",
                {
                    **_page(
                        True,
                        "turn_2",
                        "u2",
                        [_user("u2", T2), _plan([{"title": "前序", "status": "in_progress"}], scope="turn_2")],
                    )["page"],
                    "queuedMessages": [{"messageId": "q1", "state": "queued", "body": _user("q1", T1)["body"]}],
                },
                True,
            ),
            (
                "absent",
                _page(
                    True,
                    "turn_2",
                    "u2",
                    [_user("u2", T2), _plan([{"title": "无关", "status": "in_progress"}], scope="turn_2")],
                    hasOlder=False,
                )["page"],
                False,
            ),
            (
                "older_turn",
                _page(
                    True,
                    "turn_old",
                    "u_old",
                    [
                        _user("u_old", T2),
                        _tool("read_file", "running", scope="turn_old", call_id="c0"),
                        _user("u1", T1),
                    ],
                )["page"],
                False,
            ),
            (
                "compact",
                _page(
                    True,
                    "turn_cmp",
                    "u_cmp",
                    [
                        _user("u1", T1),
                        {
                            "itemId": "u_cmp",
                            "body": {"kind": "message", "role": "user", "blocks": [{"text": "/compact"}]},
                        },
                        {"turnScope": {"turnItemId": "turn_cmp"}, "body": {"kind": "compaction"}},
                    ],
                )["page"],
                False,
            ),
        ]
        for label, body, expect_queued in cases:
            with (
                self.subTest(case=label),
                patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, {"page": body}]) as rpc,
            ):
                live = telemetry.inspect_live(SESSION, T1, detailed=True)
            self.assertEqual(rpc.call_count, 2)
            self.assertFalse(live["cross_turn_fallback"])
            self.assertEqual(live["queued"], expect_queued)
            if not expect_queued:
                self.assertEqual((live["action"], live["plan"], live["milestone"]), ("", "", ""))

    def test_bound_worker_owner_session_cross_turn_fallback(self) -> None:
        worker_page = _page(False, "w_t1", "wu1", [])
        owner_page = _page(
            True,
            "turn_2",
            "u2",
            [
                _user("u1", T1),
                _user("u2", T2),
                _plan([{"title": "主人会话续跑步骤", "status": "in_progress"}], scope="turn_2"),
                _tool("execute", "running", scope="turn_2", call_id="c2", inputs={"cmd": "pytest -q"}),
            ],
        )

        def fake_rpc(method: str, params: dict, **_kw: object) -> dict:
            if method == "sessionOptions.getCurrent":
                return MODELS_OK
            sid = params.get("sessionId")
            return worker_page if sid == WORKER_SESSION else owner_page

        worker_show = {
            "dispatch": {"dispatchId": "ctx_w1", "sessionId": WORKER_SESSION, "status": "completed"},
            "projection": {"outcome": "succeeded"},
        }
        with (
            patch("telemetry._cli", return_value=worker_show),
            patch("telemetry.orca_runtime.call", side_effect=fake_rpc),
        ):
            live = telemetry.inspect_live(SESSION, T1, worker="dispatch:ctx_w1", detailed=True)
        self.assertTrue(live["cross_turn_fallback"])
        self.assertEqual(live["fallback_turn_ticket"], T2)
        self.assertIn("主人会话续跑步骤", live["plan"])
        self.assertEqual(live["action"], "▶ 正在运行 pytest")

    def test_bound_worker_owner_queued_ticket_blocks_cross_turn_fallback(self) -> None:
        worker_page = _page(False, "w_t1", "wu1", [])
        owner_page = _page(
            True,
            "turn_2",
            "u2",
            [
                _user("u1", T1),
                _user("u2", T2),
                _plan([{"title": "当前票据B步骤", "status": "in_progress"}], scope="turn_2"),
                _tool("execute", "running", scope="turn_2", call_id="c2", inputs={"cmd": "pytest -q"}),
            ],
            queuedMessages=[{"messageId": "q_sup1", "state": "queued", "body": _user("q_sup1", T1)["body"]}],
        )

        def fake_rpc(method: str, params: dict, **_kw: object) -> dict:
            return (
                MODELS_OK
                if method == "sessionOptions.getCurrent"
                else (worker_page if params.get("sessionId") == WORKER_SESSION else owner_page)
            )

        worker_show = {
            "dispatch": {"dispatchId": "ctx_w1", "sessionId": WORKER_SESSION, "status": "completed"},
            "projection": {"outcome": "succeeded"},
        }
        with (
            patch("telemetry._cli", return_value=worker_show),
            patch("telemetry.orca_runtime.call", side_effect=fake_rpc),
        ):
            live = telemetry.inspect_live(SESSION, T1, worker="dispatch:ctx_w1", detailed=True)
        self.assertTrue(live["queued"])
        self.assertEqual(live["queue_position"], 1)
        self.assertFalse(live["cross_turn_fallback"])
        self.assertTrue(live["session_has_pending_work"])
        self.assertIsNone(live["session_idle_seconds"])
        self.assertNotIn("当前票据B步骤", live["plan"])
        self.assertNotIn("pytest", live["action"])

    def test_private_fallback_suppressed_and_public_fallback_renders_card(self) -> None:
        self._seed(
            T1,
            _event("om_pub1", chat_type="group", chat_id=GROUP_CHAT, content="群公开问题"),
            card_mid="om_cardpub",
            ping_at=1800000000.0,
        )
        self._seed(T2, _event("om_priv2", chat_type="group", chat_id=GROUP_CHAT, content="私人指令"))
        bridge.windows.mark_private(self.db, T2, scope="ticket")
        self._seed(
            T3, _event("om_owner3", chat_type="group", chat_id=GROUP_CHAT, content="owner_only"), state="owner_only"
        )
        self._seed(T4, _event("om_dm4", content="私聊任务"), state="claimed")
        self.db.commit()

        for label, other_ticket in (("marked_private", T2), ("owner_only", T3), ("cross_chat_dm", T4)):
            priv_page = _page(
                True,
                "turn_2",
                "u2",
                [
                    _user("u1", T1),
                    _user("u2", other_ticket),
                    _plan([{"title": "私人计划步骤", "status": "in_progress"}], scope="turn_2"),
                    _msg("私人里程碑", scope="turn_2"),
                    _tool("read_file", "running", scope="turn_2", call_id="p_r"),
                ],
            )
            with (
                self.subTest(suppression=label),
                patch("telemetry.orca_runtime.call", side_effect=[MODELS_OK, priv_page]),
            ):
                live_priv = telemetry.inspect_live(SESSION, T1, detailed=False)
            self.assertTrue(progress_reconcile.suppress_private_fallback_turn(bridge, self.db, T1, live_priv))
            self.assertEqual((live_priv["plan"], live_priv["milestone"], live_priv["action"]), ("", "", ""))
            self.assertFalse(live_priv["cross_turn_fallback"])

        pub_ticket = "5" * 48
        self._seed(
            pub_ticket,
            _event("om_pub5", chat_type="group", chat_id=GROUP_CHAT, content="群续问"),
            card_mid="om_cardpub2",
            ping_at=1800000500.0,
        )
        with self.db:
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket IN (?, ?)", (T2, T4))
        pub_page = _page(
            True,
            "turn_3",
            "u3",
            [
                _user("u1", T1),
                _user("u3", pub_ticket),
                _plan([{"title": "生成对比图表", "status": "in_progress"}], scope="turn_3"),
                _tool("execute", "running", scope="turn_3", call_id="c3", inputs={"cmd": "python3 chart.py"}),
            ],
        )
        priv_wire_page = _page(
            True,
            "turn_2",
            "u2",
            [
                _user("u1", T1),
                _user("u2", T2),
                _plan([{"title": "私人计划步骤", "status": "in_progress"}], scope="turn_2"),
                _msg("私人里程碑", scope="turn_2"),
                _tool("read_file", "running", scope="turn_2", call_id="p_r"),
            ],
        )
        patched: list[dict] = []

        def fake_cli(argv: list[str], _env: dict, **_kw: object) -> bytes:
            if "patch" in argv:
                patched.append(json.loads(json.loads(argv[argv.index("--data") + 1])["content"]))
            return b'{"ok":true,"data":{"message_id":"om_unexpected"}}'

        current_page = [priv_wire_page]

        def fake_rpc(method: str, _params: dict, **_kw: object) -> dict:
            return MODELS_OK if method == "sessionOptions.getCurrent" else current_page[0]

        with (
            patch("telemetry.orca_runtime.call", side_effect=fake_rpc),
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
        ):
            with patch.object(progress_monitor.time, "time", return_value=1800000080.0):
                bridge.monitor_progress(_OnceWake())
            current_page[0] = pub_page
            with patch.object(progress_monitor.time, "time", return_value=1800000100.0):
                bridge.monitor_progress(_OnceWake())
        self.assertEqual(len(patched), 2)
        suppressed = json.dumps(patched[0], ensure_ascii=False)
        self.assertIn(progress.QUIET_TEXT, suppressed)
        self.assertNotIn("私人计划步骤", suppressed)
        rendered = json.dumps(patched[1], ensure_ascii=False)
        self.assertIn("生成对比图表", rendered)
        self.assertIn("▶ 正在运行 python 脚本", rendered)
        self.assertNotIn(progress.QUIET_TEXT, rendered)


if __name__ == "__main__":
    unittest.main()
