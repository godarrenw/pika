"""Unit tests for subagent plan/milestone takeover, budget isolation, and multi-worker aggregation."""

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
TICKET = "a" * 48
OTHER_TICKET = "b" * 48
WORKER = "dispatch:ctx_w1"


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


class SubagentTakeoverTests(unittest.TestCase):
    def test_nested_active_child_takes_over_milestone_and_delegation_action(self):
        base_items = [
            _plan_tool([{"title": "父级排查", "status": "in_progress"}]),
            _msg("父级已定位模块，等待子代理修改"),
            _spawn("ctx_c1", "修复实现", call_id="spawn_1"),
        ]
        child_page = _history(
            _plan_tool([{"title": "修改核心逻辑", "status": "in_progress"}]),
            _msg("子代理正在重构校验逻辑"),
            _tool(
                "apply_patch", "running", call_id="patch_c1", input={"patch": "*** Update File: progress_monitor.py"}
            ),
            working=True,
        )
        records = {
            "ctx_w1": {"sessionId": CHILD, "runId": "run_1", "taskId": "t_w1"},
            "ctx_c1": {"sessionId": "c1", "runId": "run_1", "taskId": "t_c1"},
        }
        tasks = [{"id": "t_c1", "dispatchId": "ctx_c1", "parentId": "t_w1"}]
        for label, extra in (
            ("completed_spawn", []),
            ("running_wait_agent", [_tool("wait_agent", "running", call_id="wait_1")]),
        ):
            pages = {CHILD: _history(*base_items, *extra, working=True), "c1": child_page}
            with (
                self.subTest(case=label),
                patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
                patch.object(
                    telemetry.orca_runtime,
                    "call",
                    side_effect=lambda m, p, timeout: (
                        pages[p["sessionId"]]
                        if m == "agentSession.history"
                        else _options("gpt-6.2-sol", "high")
                        if p["sessionId"] == "c1"
                        else _options()
                    ),
                ),
            ):
                live = telemetry.inspect_live(OWNER, TICKET, WORKER)
            self.assertEqual((live["action"], live["call_id"]), ("▶ 正在修改代码", "patch_c1"))
            self.assertEqual(live["milestone"], "子代理正在重构校验逻辑")
            self.assertIn("修改核心逻辑", live["plan"])
            self.assertIn("修改代码", live["actions_text"])
            self.assertIn("→", live["model"])

    def test_parent_non_delegation_action_wins_over_child_while_inheriting_milestone(self):
        pages = {
            CHILD: _history(
                _plan_tool([{"title": "父级自改", "status": "in_progress"}]),
                _spawn("ctx_c1", "辅助检索"),
                _tool("apply_patch", "running", call_id="parent_patch"),
                working=True,
            ),
            "c1": _history(
                _msg("子代理完成检索待合并"), _tool("grep_search", "running", call_id="child_grep"), working=True
            ),
        }
        records = {
            "ctx_w1": {"sessionId": CHILD, "runId": "run_1", "taskId": "t_w1"},
            "ctx_c1": {"sessionId": "c1", "runId": "run_1", "taskId": "t_c1"},
        }
        tasks = [{"id": "t_c1", "dispatchId": "ctx_c1", "parentId": "t_w1"}]
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertEqual((live["action"], live["call_id"]), ("▶ 正在修改代码", "parent_patch"))
        self.assertIn("父级自改", live["plan"])
        self.assertIn("**子任务进度**", live["plan"])
        self.assertEqual(live["milestone"], "子代理完成检索待合并")

    def test_waiting_parent_and_two_level_nested_subworkers_inherit_plan_and_milestone(self):
        pages = {
            OWNER: _history(
                _plan_tool([{"title": "协调大纲", "status": "in_progress"}]),
                _msg("主控等待二级推进"),
                _spawn("ctx_l1", "一级子代理"),
                working=False,
            ),
            "l1": _history(
                _plan_tool([{"title": "一级分析", "status": "in_progress"}]),
                _msg("一级已分派二级测试"),
                _spawn("ctx_l2", "二级测试"),
                working=False,
            ),
            "l2": _history(_tool("execute", "running", call_id="l2_run", input={"cmd": "pytest"}), working=True),
        }
        records = {
            "ctx_l1": {"sessionId": "l1", "runId": "run_1", "taskId": "t_l1"},
            "ctx_l2": {"sessionId": "l2", "runId": "run_1", "taskId": "t_l2"},
        }
        tasks = [
            {"id": "t_l1", "dispatchId": "ctx_l1", "spec": f"Handle {TICKET}"},
            {"id": "t_l2", "dispatchId": "ctx_l2", "parentId": "t_l1"},
        ]
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual((live["action"], live["call_id"]), ("▶ 正在运行单元测试", "l2_run"))
        self.assertEqual(live["milestone"], "一级已分派二级测试")
        self.assertIn("一级分析", live["plan"])
        self.assertIn("二级测试", live["plan"])

        pages["l2"] = _history(
            _plan_tool([{"title": "二级执行单测", "status": "in_progress"}]),
            _msg("二级已完成用例一"),
            _tool("execute", "running", call_id="l2_run2", input={"cmd": "pytest"}),
            working=True,
        )
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live2 = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(live2["milestone"], "二级已完成用例一")
        self.assertIn("二级执行单测", live2["plan"])

        # Bound worker waiting while active_child has no plan/milestone yet retains parent's plan & milestone,
        # and once nested child completes, idle worker retains **子任务进度** plus its own plan & milestone.
        pages[CHILD] = _history(
            _plan_tool([{"title": "Worker总计划", "status": "in_progress"}]),
            _msg("Worker等待子代理"),
            _spawn("ctx_c1", "嵌套子代理"),
            working=False,
        )
        pages["c1"] = _history(_tool("read_file", "running", call_id="c1_read"), working=True)
        records["ctx_w1"] = {"sessionId": CHILD, "runId": "run_1", "taskId": "t_w1"}
        records["ctx_c1"] = {"sessionId": "c1", "runId": "run_1", "taskId": "t_c1"}
        tasks_w = [{"id": "t_c1", "dispatchId": "ctx_c1", "parentId": "t_w1"}]
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks_w)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            waiting_live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertIn("Worker总计划", waiting_live["plan"])
        self.assertEqual(waiting_live["milestone"], "Worker等待子代理")

        records["ctx_c1"] = {"status": "completed", "runId": "run_1", "taskId": "t_c1"}
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks_w)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            idle_after_child = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertIn("**子任务进度**", idle_after_child["plan"])
        self.assertIn("Worker总计划", idle_after_child["plan"])
        self.assertEqual(idle_after_child["milestone"], "Worker等待子代理")

    def test_owner_waiting_and_intervening_turn_fallbacks_stay_ticket_scoped(self):
        pages = {
            OWNER: _history(
                _plan_tool([{"title": "主控分派阶段", "status": "in_progress"}]),
                _msg("主控已派工，等待子代理启动"),
                _spawn("ctx_sub", "子代理任务"),
                working=False,
            ),
            "sub": _history(_tool("read_file", "running", call_id="sub_read"), working=True),
        }
        records = {"ctx_sub": {"sessionId": "sub", "runId": "run_1", "taskId": "t_sub"}}
        tasks = [{"id": "t_sub", "dispatchId": "ctx_sub", "spec": f"Ticket {TICKET}"}]
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live_owner = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(live_owner["milestone"], "主控已派工，等待子代理启动")
        self.assertIn("主控分派阶段", live_owner["plan"])
        self.assertEqual(live_owner["action"], "▶ 正在读取文件")

        mixed_owner = {
            "page": {
                "working": False,
                "latestTurn": {"itemId": "turn2", "turn": {"userItemId": "u2"}},
                "items": [
                    {
                        "itemId": "u1",
                        "body": {"kind": "message", "role": "user", "blocks": [{"text": f"飞书收件 {TICKET}/0。"}]},
                    },
                    {"itemId": "turn1", "body": {"kind": "turn", "userItemId": "u1"}},
                    _plan_tool([{"title": "本票主控计划", "status": "in_progress"}], scope="turn1"),
                    _msg("本票主控里程碑", scope="turn1"),
                    _spawn("ctx_w1", "本票子任务", scope="turn1"),
                    {
                        "itemId": "u2",
                        "body": {
                            "kind": "message",
                            "role": "user",
                            "blocks": [{"text": f"飞书收件 {OTHER_TICKET}/0。"}],
                        },
                    },
                    _plan_tool([{"title": "他票计划绝不可见", "status": "in_progress"}], scope="turn2"),
                    _msg("他票里程碑绝不可见", scope="turn2"),
                ],
            }
        }
        pages[OWNER] = mixed_owner
        pages[CHILD] = _history(_tool("read_file", "running", call_id="w1_read"), working=True)
        records["ctx_w1"] = {"sessionId": CHILD, "runId": "run_1", "taskId": "t_w1"}
        tasks.append({"id": "t_w1", "dispatchId": "ctx_w1", "spec": f"Handle {TICKET}"})
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            bound_live = telemetry.inspect_live(OWNER, TICKET, WORKER)
            owner_live = telemetry.inspect_live(OWNER, TICKET)
        for snap in (bound_live, owner_live):
            self.assertEqual(snap["milestone"], "本票主控里程碑")
            self.assertIn("本票主控计划", snap["plan"])
            self.assertNotIn("他票", snap["plan"])
            self.assertNotIn("他票", snap["milestone"])


class BudgetIsolationAndMultiWorkerTests(unittest.TestCase):
    def test_budget_isolation_across_slow_options_owner_and_nested_levels(self):
        clock = [100.0]
        timeouts: list[tuple[str, float]] = []
        pages = {
            OWNER: _history(_spawn("ctx_l1", "一级任务"), working=False),
            "l1": _history(_spawn("ctx_l2", "二级任务"), working=False),
            "l2": _history(
                _plan_tool([{"title": "二级执行", "status": "in_progress"}]), _msg("二级里程碑"), working=True
            ),
        }
        records = {
            "ctx_l1": {"sessionId": "l1", "runId": "run_1", "taskId": "t_l1"},
            "ctx_l2": {"sessionId": "l2", "runId": "run_1", "taskId": "t_l2"},
        }
        tasks = [
            {"id": "t_l1", "dispatchId": "ctx_l1", "spec": f"Ticket {TICKET}"},
            {"id": "t_l2", "dispatchId": "ctx_l2", "parentId": "t_l1"},
        ]

        def rpc(method, params, timeout):
            sid = params["sessionId"]
            timeouts.append((f"{method}:{sid}", timeout))
            self.assertLessEqual(timeout, 1.5)
            if method == "agentSession.options" and sid == OWNER:
                clock[0] += 0.35
                return _options()
            if method == "agentSession.history":
                elapsed = 1.10 if sid == OWNER else (1.0 if sid == "l1" else 0.0)
                if elapsed > timeout:
                    clock[0] += timeout
                    raise TimeoutError(f"{method} timed out for {sid}")
                clock[0] += elapsed
                return pages[sid]
            return _options()

        with (
            patch.object(telemetry.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
        ):
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(live["milestone"], "二级里程碑")
        self.assertIn("二级执行", live["plan"])
        self.assertLessEqual(clock[0] - 100.0, telemetry._MAX_TOTAL_LOOKUP_SECONDS)
        self.assertLessEqual(dict(timeouts)[f"agentSession.options:{OWNER}"], telemetry._OPTIONS_LOOKUP_SECONDS + 1e-6)

        clock[0] = 200.0
        worker_timeouts: list[float] = []

        def slow_cli(argv, **kwargs):
            clock[0] += 1.3
            return _cli_ok({"dispatch": {"sessionId": CHILD}})

        def worker_rpc(method, params, timeout):
            worker_timeouts.append(timeout)
            self.assertLessEqual(timeout, 1.5)
            return (
                _history(_plan_tool([{"title": "子代理计划", "status": "in_progress"}]))
                if method == "agentSession.history"
                else _options()
            )

        with (
            patch.object(telemetry.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(telemetry.subprocess, "run", side_effect=slow_cli),
            patch.object(telemetry.orca_runtime, "call", side_effect=worker_rpc),
        ):
            worker_live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertGreaterEqual(worker_timeouts[0], telemetry._MIN_HISTORY_SECONDS - 1e-6)
        self.assertIn("子代理计划", worker_live["plan"])

        clock[0] = 300.0
        with patch.object(telemetry.time, "monotonic", side_effect=lambda: clock[0]):
            self.assertEqual(telemetry._phase_deadline(301.5, 1.2, total_deadline=304.0), 301.5)
            clock[0] = 303.7
            self.assertEqual(telemetry._phase_deadline(302.0, 1.2, total_deadline=304.0), 304.0)

    def test_multi_subworker_ranking_and_parallel_plan_milestone_aggregation(self):
        ranked = telemetry._active_subworker(
            [
                {
                    "title": "older",
                    "status": "running",
                    "action": "",
                    "plan": "p1",
                    "milestone": "",
                    "history_unavailable": False,
                },
                {
                    "title": "newer_blank",
                    "status": "running",
                    "action": "",
                    "plan": "",
                    "milestone": "",
                    "history_unavailable": True,
                },
            ]
        )
        self.assertEqual(ranked["title"], "older")

        pages = {
            OWNER: _history(
                _spawn("ctx_a", "并行任务A"), _spawn("ctx_b", "并行任务B /private/secret.txt"), working=False
            ),
            "a": _history(
                _plan_tool([{"title": "步骤A", "status": "done"}]),
                _msg("A 完成检索"),
                _tool("read_file", "completed", call_id="a1"),
                working=True,
            ),
            "b": _history(
                _plan_tool([{"title": "步骤B", "status": "in_progress"}]),
                _msg("B 正在修补"),
                _tool("apply_patch", "running", call_id="b1"),
                working=True,
            ),
        }
        records = {
            "ctx_a": {"sessionId": "a", "runId": "run_1", "taskId": "ta"},
            "ctx_b": {"sessionId": "b", "runId": "run_1", "taskId": "tb"},
        }
        tasks = [
            {"id": "ta", "dispatchId": "ctx_a", "spec": f"Ticket {TICKET}"},
            {"id": "tb", "dispatchId": "ctx_b", "spec": f"Ticket {TICKET}"},
        ]
        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(
                telemetry.orca_runtime,
                "call",
                side_effect=lambda m, p, timeout: pages[p["sessionId"]] if m == "agentSession.history" else _options(),
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertIn("**当前计划 · 并行任务B [已隐藏]**", live["plan"])
        self.assertIn("**当前计划 · 并行任务A**", live["plan"])
        self.assertNotIn("secret.txt", live["plan"])
        self.assertIn("- 并行任务B [已隐藏]：B 正在修补", live["milestone"])
        self.assertIn("- 并行任务A：A 完成检索", live["milestone"])

    def test_child_history_unavailable_marks_unknown_for_snapshot_preservation(self):
        records = {"ctx_sub": {"sessionId": "sub", "runId": "run_1", "taskId": "t_sub"}}
        tasks = [{"id": "t_sub", "dispatchId": "ctx_sub", "spec": f"Ticket {TICKET}"}]
        pages = {OWNER: _history(_spawn("ctx_sub", "超时的子任务"), working=False)}

        def rpc(method, params, timeout):
            if params["sessionId"] == "sub" and method == "agentSession.history":
                raise TimeoutError("sub history timeout")
            return pages[OWNER] if method == "agentSession.history" else _options()

        with (
            patch.object(telemetry.subprocess, "run", side_effect=_worker_cli(records, tasks)),
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
        ):
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertTrue(live["worker_activity_unknown"])
