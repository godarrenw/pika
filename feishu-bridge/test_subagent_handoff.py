"""End-to-end tests for subagent handoff continuity and plan-prose translation reuse."""

from __future__ import annotations

import contextlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import bridge
import progress_translation
import telemetry
from tools import pika_observability


OWNER = "11111111-1111-4111-8111-111111111111"
TICKET = "a" * 48


def setUpModule():
    directory = tempfile.TemporaryDirectory()
    unittest.addModuleCleanup(directory.cleanup)
    log_patch = patch.object(
        telemetry, "_history_log", pika_observability.Observability("orca-telemetry", private_dir=directory.name)
    )
    log_patch.start()
    unittest.addModuleCleanup(log_patch.stop)


def _tool(name, state="running", scope="turn", call_id=None, **fields):
    return {
        "turnScope": {"turnItemId": scope},
        "body": {"kind": "tool-call", "name": name, "state": state, "toolCallId": call_id, **fields},
    }


def _plan_tool(steps, *, scope="turn"):
    return _tool("update_steps", "completed", scope=scope, input={"steps": steps})


def _msg(text, *, scope="turn"):
    return {
        "turnScope": {"turnItemId": scope},
        "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": text}]},
    }


def _spawn(dispatch, title, *, scope="turn", model="gpt-6.2-sol", state="completed", call_id=None):
    return _tool(
        "execute",
        state,
        scope=scope,
        call_id=call_id,
        input={"cmd": f'orca orchestration worker-start --task-title "{title}" --model {model} --effort high'},
        output={"head": json.dumps({"ok": True, "result": {"dispatchId": dispatch}})},
    )


def _history(*items, ticket=TICKET, working=True, turn=None, turn_id="turn"):
    user = {
        "itemId": "user",
        "body": {"kind": "message", "role": "user", "blocks": [{"text": f"飞书收件 {ticket}/0。"}]},
    }
    return {
        "page": {
            "working": working,
            "latestTurn": {"itemId": turn_id, "turn": {"userItemId": "user", **(turn or {})}},
            "items": [user, *items],
        }
    }


def _options(model="gemini-pro-orchestrator-neon", effort="medium"):
    return {"current": {"model": model, "effort": effort}}


def _cli_ok(result):
    return subprocess.CompletedProcess([], 0, stdout=json.dumps({"ok": True, "result": result}))


def _worker_cli(dispatches, tasks):
    def run(argv, **kwargs):
        if argv[1:4] == ["orchestration", "worker-show", "--dispatch"]:
            return _cli_ok({"dispatch": dispatches[argv[4]]})
        if argv[1:5] == ["orchestration", "task-list", "--run", "run_1"]:
            return _cli_ok({"tasks": tasks})
        raise AssertionError(argv[:6])

    return run


class ProgressHandoffEndToEndTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.stack.enter_context(
            patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True})
        )
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        self.stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.stack.enter_context(patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fb: fb))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))
        self.event = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "p2p",
            "chat_id": bridge.OWNER_DM_CHAT,
            "sender_id": bridge.OWNER,
            "message_id": "om_e2e",
            "create_time": "1700000000000",
            "content": "全链路测试",
            "reply_to": "",
            "mentions": [],
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (TICKET, "om_e2e", json.dumps(self.event)),
            )
            bridge.conversation.register(self.db, TICKET, self.event, bridge.OWNER_SCOPE)
            self.db.execute("UPDATE work SET owner_chat=?, created=1700000000000 WHERE ticket=?", (OWNER, TICKET))

    def test_full_chain_owner_worker_nested_relay_and_handback(self):
        now = [1800000000.0]
        patched: list[str] = []
        pages: dict[str, dict] = {}
        records: dict[str, dict] = {}
        tasks: list[dict] = []
        current_live: list[dict] = []

        def fake_cli(argv, _env, **_kw):
            if "patch" in argv:
                patched.append(argv[argv.index("--data") + 1])
                return b'{"ok":true,"data":{}}'
            return json.dumps({"ok": True, "data": {"message_id": "om_card1"}}).encode()

        def activity(_ticket):
            row = self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone()
            snap = telemetry.inspect_live(OWNER, TICKET, worker=row[0], detailed=True)
            current_live.append(snap)
            return snap

        activity.cache = {}

        def step(phase_fn):
            phase_fn()
            now[0] += 5
            with self.db:
                self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET,))
            bridge.quiet_updates(self.db, activity)
            return self.db.execute(
                "SELECT plan_text, milestone FROM progress_live WHERE ticket=?", (TICKET,)
            ).fetchone()

        def phase_owner_working():
            pages[OWNER] = _history(
                _plan_tool([{"title": "主控计划", "status": "in_progress"}]),
                _msg("主控启动派工"),
                _tool("read_file", "running", call_id="o1"),
                working=True,
            )

        def phase_owner_waiting_worker1_booting():
            pages[OWNER] = _history(
                _plan_tool([{"title": "主控计划", "status": "in_progress"}]),
                _msg("主控等待 W1"),
                _spawn("ctx_w1", "W1执行"),
                working=False,
            )
            pages["w1"] = _history(working=True)
            records["ctx_w1"] = {"sessionId": "w1", "runId": "run_1", "taskId": "tw1"}
            tasks[:] = [{"id": "tw1", "dispatchId": "ctx_w1", "spec": f"Ticket {TICKET}"}]

        def phase_worker1_active():
            pages["w1"] = _history(
                _plan_tool([{"title": "W1专属计划", "status": "in_progress"}]),
                _msg("W1正在排查"),
                _tool("read_file", "running", call_id="w1_1"),
                working=True,
            )

        def phase_nested_worker2():
            pages["w1"] = _history(
                _plan_tool([{"title": "W1专属计划", "status": "in_progress"}]),
                _msg("W1正在排查"),
                _spawn("ctx_w2", "W2嵌套"),
                working=False,
            )
            pages["w2"] = _history(
                _plan_tool([{"title": "W2深层计划", "status": "in_progress"}]),
                _msg("W2正在修改"),
                _tool("apply_patch", "running", call_id="w2_1"),
                working=True,
            )
            records["ctx_w2"] = {"sessionId": "w2", "runId": "run_1", "taskId": "tw2"}
            tasks.append({"id": "tw2", "dispatchId": "ctx_w2", "parentId": "tw1"})

        def phase_nested_worker2_done_worker1_idle():
            records["ctx_w2"] = {"status": "completed", "runId": "run_1", "taskId": "tw2"}

        def phase_transient_unknown():
            pages["w1"] = {"page": {"latestTurn": {}, "items": []}}

        def phase_relay_to_worker3_booting():
            records["ctx_w1"] = {"status": "completed", "runId": "run_1", "taskId": "tw1"}
            records["ctx_w3"] = {"sessionId": "w3", "runId": "run_1", "taskId": "tw3"}
            tasks[:] = [
                {"id": "tw1", "dispatchId": "ctx_w1", "status": "completed", "spec": f"Ticket {TICKET}"},
                {"id": "tw3", "dispatchId": "ctx_w3", "spec": f"Ticket {TICKET}"},
            ]
            pages[OWNER] = _history(
                _spawn("ctx_w1", "W1执行", scope="turn"), _spawn("ctx_w3", "W3接力", scope="turn"), working=False
            )
            pages["w3"] = _history(_tool("read_file", "running", call_id="w3_read"), working=True)

        def phase_worker3_own():
            pages["w3"] = _history(
                _plan_tool([{"title": "W3验收计划", "status": "in_progress"}]), _msg("W3验收中"), working=True
            )

        def phase_handback_to_owner():
            records["ctx_w3"] = {"status": "completed", "runId": "run_1", "taskId": "tw3"}
            pages[OWNER] = _history(
                _spawn("ctx_w3", "W3接力"), _tool("read_file", "running", call_id="owner_final"), working=True
            )

        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
            patch("time.time", side_effect=lambda: now[0]),
        ):
            p1, m1 = step(phase_owner_working)
            self.assertEqual((p1, m1), ("**当前计划**\n- 🔄 主控计划", "主控启动派工"))

            p2, m2 = step(phase_owner_waiting_worker1_booting)
            self.assertIn("主控计划", p2)
            self.assertEqual(m2, "主控等待 W1")
            self.assertEqual(
                self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone()[0], "dispatch:ctx_w1"
            )

            p3, m3 = step(phase_worker1_active)
            self.assertEqual((p3, m3), ("**当前计划**\n- 🔄 W1专属计划", "W1正在排查"))

            p4, m4 = step(phase_nested_worker2)
            self.assertIn("W2深层计划", p4)
            self.assertEqual(m4, "W2正在修改")

            p4b, m4b = step(phase_nested_worker2_done_worker1_idle)
            self.assertIn("W1专属计划", p4b)
            self.assertEqual(m4b, "W1正在排查")

            p5, m5 = step(phase_transient_unknown)
            self.assertTrue(current_live[-1]["worker_activity_unknown"])
            self.assertIn("W1专属计划", p5)
            self.assertEqual(m5, "W1正在排查")

            p6, m6 = step(phase_relay_to_worker3_booting)
            self.assertEqual(
                self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone()[0], "dispatch:ctx_w3"
            )
            self.assertIn("W1专属计划", p6)
            self.assertEqual(m6, "W1正在排查")

            p7, m7 = step(phase_worker3_own)
            self.assertEqual((p7, m7), ("**当前计划**\n- 🔄 W3验收计划", "W3验收中"))

            p8, m8 = step(phase_handback_to_owner)
            self.assertIn("W3验收计划", p8)
            self.assertEqual(m8, "W3验收中")

    def test_plan_prose_translation_survives_subworker_header_change(self):
        cache = progress_translation.TranslationCache(lambda: None)
        self.addCleanup(cache.executor.shutdown)
        en_prose = "**当前计划**\n- 🔄 Check build"
        zh_prose = "**当前计划**\n- 🔄 核对构建"
        plan_v1 = "**子任务进度**\n- 🔄 子任务（进行中）\n\n" + en_prose
        displayed_v1 = {
            "live_detail": "detail",
            "plan_text": "**子任务进度**\n- 🔄 子任务（进行中）\n\n" + zh_prose,
            "milestone": "m",
        }
        with self.db:
            bridge.progress_columns(self.db)
            self.db.execute("INSERT INTO progress_cards(ticket,mode,card) VALUES (?,'card','om_t')", (TICKET,))
            bridge.save_progress_live(self.db, TICKET, "detail", plan_v1, "m", displayed_v1)
        saved = self.db.execute("SELECT live_translation FROM progress_cards WHERE ticket=?", (TICKET,)).fetchone()[0]
        plan_v2 = "**子任务进度**\n- ✅ 子任务（已完成）\n\n" + en_prose
        with patch.object(bridge, "_progress_translations", cache):
            out = bridge.progress_live_display("detail", plan_v2, "m", saved)
        self.assertEqual(out["plan_text"], "**子任务进度**\n- ✅ 子任务（已完成）\n\n" + zh_prose)

    def test_handoff_while_history_unreadable_carries_across_next_readable_round(self):
        now = [1800000000.0]
        pages: dict[str, dict] = {}
        records: dict[str, dict] = {}
        tasks: list[dict] = []

        def fake_cli(argv, _env, **_kw):
            if "patch" in argv:
                return b'{"ok":true,"data":{}}'
            return json.dumps({"ok": True, "data": {"message_id": "om_card_unknown"}}).encode()

        def activity(_ticket):
            row = self.db.execute("SELECT worker FROM work WHERE ticket=?", (TICKET,)).fetchone()
            return telemetry.inspect_live(OWNER, TICKET, worker=row[0], detailed=True)

        activity.cache = {}

        def step(phase_fn):
            phase_fn()
            now[0] += 5
            with self.db:
                self.db.execute("UPDATE progress_cards SET ping_at=0 WHERE ticket=?", (TICKET,))
            bridge.quiet_updates(self.db, activity)
            return self.db.execute(
                "SELECT plan_text, milestone FROM progress_live WHERE ticket=?", (TICKET,)
            ).fetchone()

        def phase_a_active():
            with self.db:
                self.db.execute("UPDATE work SET worker=? WHERE ticket=?", ("dispatch:ctx_a", TICKET))
            records["ctx_a"] = {"sessionId": "wa", "runId": "run_1", "taskId": "ta"}
            tasks[:] = [{"id": "ta", "dispatchId": "ctx_a", "spec": f"Ticket {TICKET}"}]
            pages[OWNER] = _history(_spawn("ctx_a", "A任务"), working=False)
            pages["wa"] = _history(
                _plan_tool([{"title": "A任务计划", "status": "in_progress"}]),
                _msg("A关键里程碑"),
                _tool("read_file", "running", call_id="a1"),
                working=True,
            )

        def phase_b_takes_over_history_unreadable():
            with self.db:
                self.db.execute("UPDATE work SET worker=? WHERE ticket=?", ("dispatch:ctx_b", TICKET))
            records["ctx_b"] = {"sessionId": "wb", "runId": "run_1", "taskId": "tb"}
            tasks[:] = [
                {"id": "ta", "dispatchId": "ctx_a", "status": "completed", "spec": f"Ticket {TICKET}"},
                {"id": "tb", "dispatchId": "ctx_b", "spec": f"Ticket {TICKET}"},
            ]
            pages[OWNER] = _history(_spawn("ctx_b", "B接管"), working=False)
            pages["wb"] = {"page": {"latestTurn": {}, "items": []}}

        def phase_b_history_readable_no_plan_or_milestone():
            pages["wb"] = _history(_tool("read_file", "running", call_id="b1"), working=True)

        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=fake_cli),
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
            patch("time.time", side_effect=lambda: now[0]),
        ):
            p_a, m_a = step(phase_a_active)
            self.assertEqual((p_a, m_a), ("**当前计划**\n- 🔄 A任务计划", "A关键里程碑"))

            p_b1, m_b1 = step(phase_b_takes_over_history_unreadable)
            self.assertEqual((p_b1, m_b1), ("**当前计划**\n- 🔄 A任务计划", "A关键里程碑"))

            p_b2, m_b2 = step(phase_b_history_readable_no_plan_or_milestone)
            self.assertEqual((p_b2, m_b2), ("**当前计划**\n- 🔄 A任务计划", "A关键里程碑"))
