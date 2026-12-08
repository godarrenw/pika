"""Regression tests for sibling subworker aggregation and termination unknown-state handling."""

from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import subworker_siblings
import telemetry
from tools import pika_observability


OWNER = "11111111-1111-4111-8111-111111111111"
TICKET = "c" * 48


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


class SubworkerSiblingsTests(unittest.TestCase):
    def test_combine_bound_with_siblings_handles_missing_and_duplicate_dispatch_ids(self):
        base = {
            "action": "▶ 正在读取代码",
            "call_id": "a1",
            "actions": [],
            "actions_text": "",
            "plan": "A计划",
            "milestone": "A里程碑",
            "model": "执行模型：GPT-6.2 Sol",
            "worker_active": True,
            "worker_activity_unknown": False,
        }
        siblings = [{"dispatch_id": d, "status": "running", "title": d} for d in ("ctx_b", "ctx_c", "ctx_d", "ctx_e")]
        missing_bound = subworker_siblings.combine_bound_with_siblings(
            [{"dispatch_id": d, "title": d} for d in ("ctx_b", "ctx_c", "ctx_d", "ctx_e")],
            siblings,
            exclude_dispatches={"ctx_a"},
            bound_dispatch_id="ctx_a",
            bound_title="绑定A",
            bound_running=True,
            result=base,
        )
        self.assertEqual([c["dispatch_id"] for c in missing_bound], ["ctx_b", "ctx_c", "ctx_d", "ctx_e", "ctx_a"])
        dedup = subworker_siblings.combine_bound_with_siblings(
            [
                {"dispatch_id": "ctx_old", "title": "旧A"},
                {"dispatch_id": "ctx_b", "title": "B"},
                {"dispatch_id": "ctx_new", "title": "新A"},
            ],
            [{"dispatch_id": "ctx_b", "status": "running", "title": "B"}],
            exclude_dispatches={"ctx_old", "ctx_new"},
            bound_dispatch_id="ctx_new",
            bound_title="",
            bound_running=True,
            result=base,
        )
        self.assertEqual([c["dispatch_id"] for c in dedup], ["ctx_new", "ctx_b"])

    def test_completed_sibling_and_completed_descendant_does_not_double_wrap_plan(self):
        pages = {
            OWNER: _history(_spawn("ctx_a", "已完成兄弟"), _spawn("ctx_b", "当前工作器"), working=False),
            "sb": _history(
                _plan_tool([{"title": "B计划", "status": "in_progress"}]),
                _msg("B里程碑"),
                _spawn("ctx_c", "已完成后代"),
                _tool("read_file", "running", call_id="b1"),
                working=True,
            ),
        }
        records = {
            "ctx_a": {"status": "completed", "runId": "run_1", "taskId": "ta"},
            "ctx_b": {"sessionId": "sb", "runId": "run_1", "taskId": "tb"},
            "ctx_c": {"status": "completed", "runId": "run_1", "taskId": "tc"},
        }
        tasks = [
            {"id": "ta", "dispatchId": "ctx_a", "status": "completed", "spec": f"Ticket {TICKET}"},
            {"id": "tb", "dispatchId": "ctx_b", "spec": f"Ticket {TICKET}"},
            {"id": "tc", "dispatchId": "ctx_c", "status": "completed", "parentId": "tb"},
        ]
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, "dispatch:ctx_b")
        self.assertEqual(live["plan"].count("**子任务进度**"), 1)
        self.assertEqual(live["plan"].count("已完成后代"), 1)

    def test_terminal_bound_worker_preserves_sib_unknown_on_worker_show_timeout(self):
        pages = {OWNER: _history(_spawn("ctx_a", "已结束A"), _spawn("ctx_b", "超时兄弟B"), working=False)}
        tasks = [{"id": "ta", "dispatchId": "ctx_a", "status": "completed", "spec": f"Ticket {TICKET}"}]

        def cli(argv, **kwargs):
            if argv[1:4] == ["orchestration", "worker-show", "--dispatch"]:
                if argv[4] == "ctx_a":
                    return _cli_ok({"dispatch": {"status": "completed", "runId": "run_1", "taskId": "ta"}})
                raise subprocess.TimeoutExpired(argv, kwargs.get("timeout", 1.2))
            if argv[1:5] == ["orchestration", "task-list", "--run", "run_1"]:
                return _cli_ok({"tasks": tasks})
            raise AssertionError(argv[:6])

        def call_fn(m, p, timeout):
            return pages[OWNER] if m == "agentSession.history" else _options()

        with (
            patch.object(telemetry.subprocess, "run", side_effect=cli),
            patch.object(telemetry.orca_runtime, "call", side_effect=call_fn),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, "dispatch:ctx_a")
        self.assertTrue(live["worker_activity_unknown"])
        self.assertEqual(live["worker_terminal_state"], "completed")
        pages[OWNER] = _history(_spawn("ctx_a", "已结束A"), working=False)
        with (
            patch.object(telemetry.subprocess, "run", side_effect=cli),
            patch.object(telemetry.orca_runtime, "call", side_effect=call_fn),
        ):
            live_done = telemetry.inspect_live(OWNER, TICKET, "dispatch:ctx_a")
        self.assertFalse(live_done["worker_activity_unknown"])
        self.assertEqual(live_done["worker_terminal_state"], "completed")
