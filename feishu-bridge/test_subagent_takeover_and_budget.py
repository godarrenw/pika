"""Regression tests for subagent delegation markers, worker-show timeout budgets, and milestone fallback."""

from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import telemetry
from tools import pika_observability


OWNER = "11111111-1111-4111-8111-111111111111"
CHILD = "22222222-2222-4222-8222-222222222222"
WORKER = "dispatch:ctx_worker"
TICKET = "b" * 48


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


class SubagentTakeoverAndBudgetTests(unittest.TestCase):
    def test_parent_orca_worktree_list_keeps_parent_action_unlike_worker_start(self):
        records = {"ctx_sub": {"sessionId": "sub", "runId": "run_1", "taskId": "t_sub"}}
        tasks = [{"id": "t_sub", "dispatchId": "ctx_sub", "spec": f"Ticket {TICKET}"}]
        child_page = _history(_tool("apply_patch", "running", call_id="c1"), working=True)

        for detailed, expected_parent_action in ((False, "▶ 正在调用 orca 命令"), (True, "▶ 正在运行 orca worktree")):
            pages_worktree = {
                OWNER: _history(
                    _spawn("ctx_sub", "后台子任务"),
                    _tool("execute", "running", call_id="wt1", input={"cmd": "orca worktree list"}),
                    working=True,
                ),
                "sub": child_page,
            }
            with (
                patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
                patch.object(
                    telemetry.orca_runtime,
                    "call",
                    side_effect=lambda m, p, timeout, _p=pages_worktree: (
                        _p[p["sessionId"]] if m == "agentSession.history" else _options()
                    ),
                ),
            ):
                live = telemetry.inspect_live(OWNER, TICKET, detailed=detailed)
            self.assertEqual(live["action"], expected_parent_action)
            self.assertEqual(live["call_id"], "wt1")

        pages_spawn = {
            OWNER: _history(
                _spawn("ctx_sub", "后台子任务"),
                _tool(
                    "execute",
                    "running",
                    call_id="sp1",
                    input={"cmd": 'orca orchestration worker-start --task-title "第二个任务"'},
                ),
                working=True,
            ),
            "sub": child_page,
        }
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: (
                    pages_spawn[p["sessionId"]] if m == "agentSession.history" else _options()
                ),
            ),
        ):
            live_spawn = telemetry.inspect_live(OWNER, TICKET, detailed=True)
        self.assertEqual(live_spawn["call_id"], "c1")
        self.assertIn("修改", live_spawn["action"])

    def test_subworker_show_timeout_recomputes_budget_until_total_deadline_exhausted(self):
        clock = [500.0]
        queried: list[str] = []
        pages = {
            OWNER: _history(
                _spawn("ctx_old", "较早子任务"),
                _spawn("ctx_mid", "中间超时子任务"),
                _spawn("ctx_new", "最新超时子任务"),
                working=False,
            ),
            "old": _history(_plan_tool([{"title": "较早子任务仍在推进", "status": "in_progress"}]), working=True),
        }
        records = {"ctx_old": {"sessionId": "old", "runId": "run_1", "taskId": "t_old"}}
        tasks = [
            {"id": "t_old", "dispatchId": "ctx_old", "spec": f"Ticket {TICKET}"},
            {"id": "t_mid", "dispatchId": "ctx_mid", "spec": f"Ticket {TICKET}"},
            {"id": "t_new", "dispatchId": "ctx_new", "spec": f"Ticket {TICKET}"},
        ]

        def cli(argv, **kwargs):
            if argv[1:4] == ["orchestration", "worker-show", "--dispatch"]:
                did = argv[4]
                queried.append(did)
                if did in ("ctx_new", "ctx_mid"):
                    clock[0] += 1.2
                    raise subprocess.TimeoutExpired(argv, kwargs.get("timeout", 1.2))
                return _cli_ok({"dispatch": records[did]})
            if argv[1:5] == ["orchestration", "task-list", "--run", "run_1"]:
                return _cli_ok({"tasks": tasks})
            raise AssertionError(argv[:6])

        with (
            patch.object(telemetry.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(telemetry.subprocess, "run", side_effect=cli),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(queried, ["ctx_new", "ctx_mid", "ctx_old"])
        self.assertIn("较早子任务仍在推进", live["plan"])

        clock[0] = 600.0
        queried.clear()
        pages_exhausted = {
            OWNER: _history(
                _spawn("ctx_old", "较早子任务"),
                _spawn("ctx_w3", "超时3"),
                _spawn("ctx_w2", "超时2"),
                _spawn("ctx_w1", "超时1"),
                working=False,
            ),
        }

        def cli_exhausted(argv, **kwargs):
            if argv[1:4] == ["orchestration", "worker-show", "--dispatch"]:
                did = argv[4]
                queried.append(did)
                clock[0] += 1.5
                raise subprocess.TimeoutExpired(argv, kwargs.get("timeout", 1.5))
            if argv[1:5] == ["orchestration", "task-list", "--run", "run_1"]:
                return _cli_ok({"tasks": tasks})
            raise AssertionError(argv[:6])

        with (
            patch.object(telemetry.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(telemetry.subprocess, "run", side_effect=cli_exhausted),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: (
                    pages_exhausted[p["sessionId"]] if m == "agentSession.history" else _options()
                ),
            ),
        ):
            telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(queried, ["ctx_w1", "ctx_w2", "ctx_w3"])
        self.assertNotIn("ctx_old", queried)

    def test_running_bound_worker_with_plan_without_milestone_falls_back_to_owner_milestone(self):
        pages = {
            OWNER: _history(
                _plan_tool([{"title": "主控旧计划", "status": "in_progress"}]),
                _msg("主控里程碑"),
                _spawn(WORKER.removeprefix("dispatch:"), "执行任务"),
                working=False,
            ),
            CHILD: _history(
                _plan_tool([{"title": "子代理新计划", "status": "in_progress"}]),
                _tool("read_file", "running", call_id="c1"),
                working=True,
            ),
        }
        records = {WORKER.removeprefix("dispatch:"): {"sessionId": CHILD, "runId": "run_1", "taskId": "t1"}}
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, [])),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertIn("子代理新计划", live["plan"])
        self.assertNotIn("主控旧计划", live["plan"])
        self.assertEqual(live["milestone"], "主控里程碑")
