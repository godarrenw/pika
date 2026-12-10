from contextlib import closing
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import progress
import telemetry
import triage
from tools import pika_observability


def setUpModule():
    directory = tempfile.TemporaryDirectory()
    unittest.addModuleCleanup(directory.cleanup)
    history_log = patch.object(
        telemetry, "_history_log", pika_observability.Observability("orca-telemetry", private_dir=directory.name)
    )
    history_log.start()
    unittest.addModuleCleanup(history_log.stop)


OWNER = "11111111-1111-4111-8111-111111111111"
CHILD = "22222222-2222-4222-8222-222222222222"
TICKET = "a" * 48
WORKER = "dispatch:ctx_example"


def tool(name, state="running", scope="turn", call_id=None, **fields):
    return {
        "turnScope": {"turnItemId": scope},
        "body": {
            "kind": "tool-call",
            "name": name,
            "state": state,
            "toolCallId": call_id,
            "input": {"command": "curl --header 'Authorization: Bearer secret' /Users/me/private.txt"},
            "output": "cookie=unlisted-secret",
            **fields,
        },
    }


def history(*tools, ticket=TICKET, working=True, turn=None):
    return {
        "page": {
            "working": working,
            "latestTurn": {"itemId": "turn", "turn": {"userItemId": "user", **(turn or {})}},
            "items": [{"itemId": "user", "body": {"blocks": [{"text": f"飞书收件 {ticket}/0。"}]}}] + list(tools),
        }
    }


def options(model, **fields):
    return {"current": {"model": model, **fields}}


def assistant_message(text, *, scope="turn", **body):
    return {
        "turnScope": {"turnItemId": scope},
        "body": {
            "kind": "message",
            "role": "assistant",
            "blocks": [{"type": "text", "text": text}],
            **body,
        },
    }


def cli_result(result):
    return subprocess.CompletedProcess([], 0, stdout=json.dumps({"ok": True, "result": result}))


def worker_cli(dispatches, tasks):
    def run(argv, **kwargs):
        if argv[1:4] == ["orchestration", "worker-show", "--dispatch"]:
            return cli_result({"dispatch": dispatches[argv[4]]})
        if argv[1:5] == ["orchestration", "task-list", "--run", "run_example"]:
            return cli_result({"tasks": tasks})
        raise AssertionError(argv[1:5])

    return run


def spawn(dispatch, title, *, scope="turn", model="gpt-6.2-sol", suffix="", **fields):
    return tool(
        "execute",
        "completed",
        scope=scope,
        **{
            "input": {
                "cmd": f'"${{ORCA_CLI_COMMAND:-orca}}" orchestration worker-start '
                f'--spec-file /private/secret --task-title "{title}" '
                f"--model {model} --effort high {suffix}"
            },
            "output": {
                "head": "Command exited with code 0\n"
                + json.dumps(
                    {
                        "ok": True,
                        "result": {"dispatchId": dispatch},
                    }
                )
            },
            **fields,
        },
    )


class TelemetryTest(unittest.TestCase):
    def test_model_fallbacks_are_only_public_in_model_context(self):
        cases = {
            "gemini-pro-orchestrator-neon": "Orchestrator (Neon)",
            "gemini-pro-orchestrator": "Orchestrator (Carbon)",
            " gemini-5-preview ": "gemini-5-preview",
            "group/6.5-pro": "group/6.5-pro",
            "unknown-model": "unknown-model",
            "deepseek-v4.1-flash": "deepseek-v4.1-flash",
            "qwen2.5-coder-32b": "qwen2.5-coder-32b",
        }
        for raw, label in cases.items():
            with self.subTest(model=raw):
                worker = telemetry._model_label({"model": raw, "effort": "high"}, {}, worker=True)
                self.assertEqual(worker, label + " (High)")
                chained = telemetry._chain_model_label("执行模型：Orchestrator (Neon) (Medium)", worker)
                for model in (chained, telemetry._model_label({"model": raw}, {}, worker=False)):
                    self.assertTrue(telemetry._valid_model_text(model))
                    self.assertIn(
                        model,
                        telemetry.format_live_detail(model, [], checked_str="17:33", quiet_text=telemetry.QUIET_TEXT),
                    )
        for raw in (
            "/Users/me/model",
            "relative/path.txt",
            "relative/config.pyc",
            "script.py",
            "openai/config.py3",
            "openai/credentials",
            "openai/local-config-2026",
            "m7w9s4qp-2ej6a8mz-rk53ucu",
            "token=secret",
            "abc..def",
            "0123456789",
            "ghp_" + "abcdef0123456789",
            "QmRt6yQhHw8JyP7wLu9KsZVx",
            "qmrt6yqhhw8jyp7wlu9kszvx",
            "a" * 65,
            "",
            "未知",
        ):
            with self.subTest(unsafe=raw):
                self.assertEqual(telemetry._safe_fallback_model_id(raw), "")
                if raw and raw != "未知":
                    self.assertFalse(telemetry._valid_model_text("执行模型：" + raw))
                if raw:
                    self.assertEqual(telemetry.mask_sensitive(raw), "[已隐藏]")

    def test_spawn_extraction_filters_and_keeps_latest_four(self):
        older = [spawn(f"ctx_child{i}", f"步骤 {i}") for i in range(6)]
        newer = spawn(
            "ctx_child6",
            "核对 /Users/me/private.md token=very-private",
            suffix="--retry-of ctx_child5",
            output="retry ctx_child5\nDispatch: ctx_child6",
        )
        wrong = [
            tool(
                "shell",
                input={"cmd": "orca orchestration worker-show --dispatch ctx_child1"},
                output="Dispatch: ctx_badshow",
            ),
            {**newer, "body": {**newer["body"], "name": "exit_plan_mode"}},
            tool(
                "shell",
                input={"cmd": "echo '# text' # note; orca orchestration worker-start"},
                output="Dispatch: ctx_comment",
            ),
            tool("shell", input={"cmd": "echo '&&' orca orchestration worker-start"}, output="Dispatch: ctx_quoted"),
            spawn("ctx_failed", "failed", exitCode=1),
            spawn("ctx_failed", "failed", output={"ok": False, "dispatchId": "ctx_failed"}),
            spawn("ctx_child6", "重复记录"),
        ]
        workers = telemetry._extract_spawned_workers([*older, newer, *wrong])
        self.assertEqual([w["dispatch_id"] for w in workers], ["ctx_child3", "ctx_child4", "ctx_child5", "ctx_child6"])
        title = telemetry._sanitize_subworker_title(workers[-1]["title"])
        self.assertIn("[已隐藏]", title)
        self.assertNotIn("private", title)
        chained = tool(
            "execute",
            input=json.dumps({"CommandLine": "echo ready && /opt/orca orchestration worker-start --spec '首行\n细节'"}),
            result={"dispatchId": "ctx_shell1", "taskId": "task_a"},
        )
        self.assertEqual(telemetry._extract_spawned_workers([chained])[0]["title"], "首行")
        self.assertEqual(telemetry._sanitize_subworker_title("修复 进度卡/模型 显示", 1), "修复 进度卡/模型 显示")
        for unsafe_path in (
            "核对 /etc/hosts",
            "读取 /home/alice/key",
            "核对：/etc/shadow",
            "检查[/home/alice/.ssh/id_rsa]",
            "同步 ftp://user@host/file",
            "/mnt",
            "/config.env",
            "/服务/凭证",
            "读取路径为/服务/凭证",
        ):
            self.assertEqual(telemetry._sanitize_subworker_title(unsafe_path, 1), "子任务 1")
        noisy = spawn(
            "ctx_after_noise",
            "噪点后回执",
            output='{"notice": "precheck"}\n{"ok": true, "result": {"dispatchId": "ctx_after_noise"}}',
        )
        self.assertEqual(telemetry._extract_spawned_workers([noisy])[0]["dispatch_id"], "ctx_after_noise")
        compound = tool(
            "execute",
            "completed",
            input={
                "cmd": "orca orchestration worker-show --dispatch ctx_other --json && "
                'orca orchestration worker-start --task-title "真任务" --json',
            },
            output=(
                '{"ok": true, "result": {"dispatchId": "ctx_other"}}\n'
                '{"ok": true, "result": {"dispatchId": "ctx_real"}}'
            ),
        )
        self.assertEqual([w["dispatch_id"] for w in telemetry._extract_spawned_workers([compound])], ["ctx_real"])
        echo_bare = tool(
            "execute",
            "completed",
            input={
                "cmd": 'echo \'{"dispatchId":"ctx_fake"}\' && orca orchestration worker-start --task-title "真任务" --json',
            },
            output='{"dispatchId":"ctx_fake"}\n{"ok":true,"result":{"dispatchId":"ctx_real"}}',
        )
        self.assertEqual([w["dispatch_id"] for w in telemetry._extract_spawned_workers([echo_bare])], ["ctx_real"])
        echo_canonical = tool(
            "execute",
            "completed",
            input={
                "cmd": 'echo \'{"ok":true,"result":{"dispatchId":"ctx_fake"}}\' && '
                'orca orchestration worker-start --task-title "真任务" --json',
            },
            output='{"ok":true,"result":{"dispatchId":"ctx_fake"}}\n{"ok":true,"result":{"dispatchId":"ctx_real"}}',
        )
        self.assertEqual([w["dispatch_id"] for w in telemetry._extract_spawned_workers([echo_canonical])], ["ctx_real"])
        post_send = tool(
            "execute",
            "completed",
            input={
                "cmd": 'orca orchestration worker-start --task-title "新任务" --json && '
                "orca orchestration send --to dispatch:ctx_new --body ok",
            },
            output='{"ok":true,"result":{"dispatchId":"ctx_new"}}',
        )
        self.assertEqual([w["dispatch_id"] for w in telemetry._extract_spawned_workers([post_send])], ["ctx_new"])
        text_failed = spawn("ctx_old", "失败文本", output="Command exited with code 1.\nDispatch: ctx_old")
        self.assertEqual(telemetry._extract_spawned_workers([text_failed]), [])
        heredoc_only = tool(
            "execute",
            "completed",
            input={
                "cmd": "cat <<'EOF'\norca orchestration worker-start --task-title \"假例子\"\nEOF\n",
            },
            output='{"ok": true, "result": {"dispatchId": "ctx_fake"}}',
        )
        self.assertEqual(telemetry._extract_spawned_workers([heredoc_only]), [])
        heredoc_plus_real = tool(
            "execute",
            "completed",
            input={
                "cmd": "cat <<'EOF'\norca orchestration worker-start --task-title \"假例子\"\nEOF\n"
                'orca orchestration worker-start --task-title "真任务"\n',
            },
            output='{"ok": true, "result": {"dispatchId": "ctx_after_heredoc"}}',
        )
        self.assertEqual(
            [w["dispatch_id"] for w in telemetry._extract_spawned_workers([heredoc_plus_real])], ["ctx_after_heredoc"]
        )
        chosen = telemetry._active_subworker(
            [
                {"title": "older", "status": "running", "action": "▶ 正在修改代码"},
                {"title": "newer", "status": "running", "action": ""},
            ]
        )
        self.assertEqual(chosen["title"], "older")

    def test_waiting_worker_follows_latest_child_before_spending_budget_on_completed_child(self):
        calls = []
        clock = 100.0
        records = {
            "ctx_example": {
                "dispatch": {"sessionId": CHILD, "runId": "run_example", "taskId": "task_parent"},
                "projection": {
                    "provider": {
                        "model": "gemini-pro-orchestrator-neon",
                        "effort": "medium",
                    }
                },
            },
            "ctx_finished": {
                "dispatch": {"runId": "run_example", "taskId": "task_finished"},
                "worker": {"state": "released"},
                "projection": {"outcome": "SUCCEEDED"},
            },
            "ctx_running": {"dispatch": {"sessionId": "active", "runId": "run_example", "taskId": "task_running"}},
        }

        def cli(*args, deadline):
            nonlocal clock
            if args[1] == "task-list":
                return {
                    "tasks": [
                        {"id": "task_finished", "dispatchId": "ctx_finished", "parentId": "task_parent"},
                        {"id": "task_running", "dispatchId": "ctx_running", "parentId": "task_parent"},
                    ],
                }
            calls.append(args[3])
            self.assertGreater(deadline, time.monotonic())
            if args[3] == "ctx_finished":
                clock = deadline
            return records[args[3]]

        def rpc(method, params, timeout):
            self.assertLessEqual(timeout, 1.5)
            session = params["sessionId"]
            if method == "agentSession.options":
                return {}
            if session == CHILD:
                return history(
                    spawn("ctx_finished", "准备数据", scope="earlier"),
                    spawn("ctx_running", "实现修复", scope="earlier"),
                    working=False,
                )
            self.assertEqual(session, "active")
            return history(tool("apply_patch", call_id="edit-live"), spawn("ctx_deeper", "不得下钻"))

        with (
            patch.object(telemetry.time, "monotonic", side_effect=lambda: clock),
            patch.object(telemetry, "_cli", side_effect=cli),
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertEqual(calls, ["ctx_example", "ctx_running", "ctx_finished"])
        self.assertEqual(live["model"], "执行模型：Orchestrator (Neon) → Codex GPT-6.2 Sol (High)")
        self.assertEqual((live["action"], live["call_id"]), ("▶ 正在修改代码", "edit-live"))
        self.assertIsNone(live["session_idle_seconds"])
        self.assertIn("- ✅ 准备数据（已完成）", live["plan"])
        self.assertIn("- 🔄 实现修复（Codex GPT-6.2 Sol (High)，正在修改代码）", live["plan"])

    def test_owner_turn_discovers_two_levels_while_working_or_waiting(self):
        for working in (True, False):
            for ticket in (TICKET, "other"):
                with self.subTest(working=working, ticket=ticket):
                    pages = {
                        OWNER: history(
                            spawn("ctx_first", "协调实现", model="gemini-pro-orchestrator-neon"),
                            spawn("ctx_unrelated", "其他任务", scope="older"),
                            ticket=ticket,
                            working=working,
                        ),
                        "first": history(spawn("ctx_second", "执行修改"), working=False),
                        "second": history(tool("apply_patch", call_id="live"), spawn("ctx_third", "超出深度")),
                    }

                    def rpc(method, params, timeout):
                        return pages[params["sessionId"]] if method == "agentSession.history" else {}

                    records = {
                        f"ctx_{name}": {"sessionId": name, "runId": "run_example", "taskId": name}
                        for name in ("first", "second")
                    }
                    tasks = [
                        {"id": "first", "dispatchId": "ctx_first", "spec": f"Handle {TICKET}."},
                        {"id": "second", "dispatchId": "ctx_second", "parentId": "first"},
                    ]
                    with (
                        patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
                        patch.object(telemetry.subprocess, "run", side_effect=worker_cli(records, tasks)) as cli,
                    ):
                        live = telemetry.inspect_live(OWNER, TICKET)
                    if ticket != TICKET:
                        cli.assert_not_called()
                        continue
                    shown = [call.args[0][4] for call in cli.call_args_list if call.args[0][2] == "worker-show"]
                    self.assertEqual(shown, ["ctx_first", "ctx_second"])
                    self.assertEqual(live["model"], "执行模型：Orchestrator (Neon) → Codex GPT-6.2 Sol (High)")
                    self.assertEqual(live["call_id"], "live")
                    self.assertIn("协调实现", live["plan"])
                    self.assertIn("执行修改", live["plan"])
                    self.assertIsNone(live["session_idle_seconds"])

    def test_owner_turn_keeps_tracking_active_worker_across_supplement_and_other_turns(self):
        other_ticket = "b" * 48
        for second_text in (f"飞书原任务收到补充，票据 {TICKET}", f"飞书收件 {other_ticket}/0。"):
            with self.subTest(second_text=second_text):
                owner_page = {
                    "page": {
                        "working": False,
                        "latestTurn": {
                            "itemId": "turn2",
                            "turn": {"userItemId": "u2", "completedAt": time.time() - 1200},
                        },
                        "items": [
                            {
                                "itemId": "u1",
                                "body": {
                                    "kind": "message",
                                    "role": "user",
                                    "blocks": [{"text": f"飞书收件 {TICKET}/0。"}],
                                },
                            },
                            {"itemId": "turn1", "body": {"kind": "turn", "userItemId": "u1"}},
                            spawn("ctx_w1", "原轮子任务", scope="turn1"),
                            {
                                "itemId": "u2",
                                "body": {"kind": "message", "role": "user", "blocks": [{"text": second_text}]},
                            },
                            tool("shell", "completed", scope="turn2", input={"cmd": "echo done"}),
                        ],
                    }
                }
                pages = {
                    OWNER: owner_page,
                    "w1": history(tool("apply_patch", call_id="live-w1")),
                }

                def rpc(method, params, timeout):
                    if method == "agentSession.options":
                        return (
                            options("gemini-4-hydrogen", effort="medium")
                            if params["sessionId"] == OWNER
                            else options("gpt-6.2-sol", effort="high")
                        )
                    return pages[params["sessionId"]]

                with (
                    patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
                    patch.object(
                        telemetry.subprocess,
                        "run",
                        side_effect=worker_cli(
                            {"ctx_w1": {"sessionId": "w1", "runId": "run_example", "taskId": "task_example"}},
                            [{"id": "task_example", "dispatchId": "ctx_w1", "spec": f"Handle {TICKET}."}],
                        ),
                    ),
                ):
                    live = telemetry.inspect_live(OWNER, TICKET)
                self.assertEqual(live["model"], "执行模型：Codex GPT-6.2 Sol (High)")
                self.assertEqual((live["action"], live["call_id"]), ("▶ 正在修改代码", "live-w1"))
                self.assertIsNone(live["session_idle_seconds"])
                self.assertIn("原轮子任务", live["plan"])

        for blocks in (
            [{"text": f"飞书收件 {other_ticket}/0。\n飞书原任务收到补充，票据 {TICKET}"}],
            [{"text": f"飞书收件 {other_ticket}/0。"}, {"text": f"飞书原任务收到补充，票据 {TICKET}"}],
        ):
            with self.subTest(blocks=blocks):
                spoofed_page = {
                    "page": {
                        "working": True,
                        "latestTurn": {"itemId": "turn2", "turn": {"userItemId": "u2"}},
                        "items": [
                            {"itemId": "u2", "body": {"kind": "message", "role": "user", "blocks": blocks}},
                            spawn("ctx_spoofed", "他票子任务", scope="turn2"),
                        ],
                    }
                }
                with (
                    patch.object(
                        telemetry.orca_runtime,
                        "call",
                        side_effect=lambda m, *a, **kw: (
                            options("gemini-4-hydrogen", effort="medium")
                            if m == "agentSession.options"
                            else spoofed_page
                        ),
                    ),
                    patch.object(telemetry, "_inspect_dispatch") as spoof_dispatch,
                ):
                    spoofed_live = telemetry.inspect_live(OWNER, TICKET)
                spoof_dispatch.assert_not_called()
                self.assertEqual(spoofed_live["plan"], "")

    def test_task_discovery_filters_parents_and_does_not_probe_terminal_tasks(self):
        with patch.object(
            telemetry,
            "_cli",
            return_value={
                "tasks": [
                    {"parent_id": "parent", "status": "succeeded", "task_title": "完成"},
                    {"parentId": "parent", "status": "failed", "title": "失败"},
                    {"parentId": "other", "status": "running", "dispatchId": "ctx_wrong"},
                    {"parentId": "parent", "status": "in_progress", "dispatchId": "ctx_active"},
                ]
            },
        ) as cli:
            deadline = time.monotonic() + 1
            spawned = telemetry._discover_child_tasks("run_parent", "parent", deadline)
            cli.assert_called_once_with(
                "orchestration", "task-list", "--run", "run_parent", "--full", deadline=deadline
            )
        with patch.object(telemetry, "_inspect_dispatch", return_value={}) as inspect:
            children, unknown = telemetry._inspect_subworkers(spawned, deadline, max_steps=1, include_plan=True)
        self.assertFalse(unknown)
        inspect.assert_called_once_with("ctx_active", deadline)
        self.assertEqual([child["status"] for child in children], ["done", "failed", "running"])

    def test_redacts_opt_paths_without_hiding_business_text(self):
        text = '核对 /opt/homebrew/secret.txt 与 "/opt/local/private folder/data.csv"，再优化 /optional 配置。'
        self.assertEqual(telemetry._redact_display(text), "核对 [已隐藏] 与 [已隐藏]，再优化 /optional 配置。")

    def test_legacy_inspect_keeps_tuple_and_ticket_scope(self):
        records = [options("gpt-6.2-sol"), history(tool("functions.exec_command"))]
        with patch("telemetry.orca_runtime.call", side_effect=records):
            self.assertEqual(telemetry.inspect(OWNER, TICKET), ("本窗口配置：GPT-6.2 Sol", "▶ 正在运行命令"))
        with patch("telemetry.orca_runtime.call", side_effect=records):
            self.assertEqual(telemetry.inspect(OWNER, "other"), ("本窗口配置：GPT-6.2 Sol", ""))
        self.assertEqual(telemetry.inspect(None, TICKET), ("", ""))

    def test_antigravity_plan_renders_and_redacts_only_sensitive_spans(self):
        steps = [
            {"status": "done", "title": '核对 "/Users/me/private folder/draft.md" 草稿'},
            {"status": "in_progress", "title": "同步 /Volumes/shared/report 和 /private/cache 文档"},
            {"status": "pending", "title": "清理 /tmp/data 与 ~/secret 后验收"},
            {"status": "skipped", "title": "跳过 Authorization: Bearer my-seed 后继续"},
            {"status": "failed", "title": "检查 api_key='any key' 与 cookie: sid=private; name=secret 后复查"},
            {"status": "pending", "title": "核对 " + "ab0c" * 9 + " 和 " + "长" * 65},
        ]
        command = tool("update_steps", "completed", call_id="local-call", input={"steps": steps})
        with patch("telemetry.orca_runtime.call", side_effect=[options("gemini-4-hydrogen"), history(command)]):
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(live["call_id"], "local-call")
        self.assertEqual(live["action"], "最近动作：已更新计划")
        lines = live["plan"].splitlines()
        self.assertEqual(
            lines[:6],
            [
                "**当前计划**",
                "- ✅ 核对 [已隐藏] 草稿",
                "- 🔄 同步 [已隐藏] 和 [已隐藏] 文档",
                "- ⬜ 清理 [已隐藏] 与 [已隐藏] 后验收",
                "- ⏭️ 跳过 [已隐藏] 后继续",
                "- ⚠️ 检查 [已隐藏] 与 [已隐藏] 后复查",
            ],
        )
        self.assertTrue(lines[6].startswith("- ⬜ 核对 [已隐藏] 和 长"))
        self.assertLessEqual(len(lines[6].removeprefix("- ⬜ ")), 60)
        self.assertNotIn("local-call", live["plan"])

    def test_codex_plan_prefers_latest_scoped_snapshot_and_preserves_full_eight_steps(self):
        codex_plan = [{"status": "completed", "step": f"检查 {index}"} for index in range(8)]
        first = tool("functions.update_plan", "completed", input=json.dumps({"plan": codex_plan}))
        updated = {
            "turnScope": {"turnItemId": "turn"},
            "body": {
                "kind": "plan",
                "steps": [
                    {
                        "status": "in_progress",
                        "step": "避免 <at id=all> 通知和 ![图](https://example.com/private) 外链",
                    },
                ],
            },
        }
        unrelated = tool("update_plan", "completed", scope="other", input={"plan": []})
        for items, expected in [
            ((first,), ["- ✅ 检查 " + str(index) for index in range(8)]),
            ((first, updated, unrelated), [r"- 🔄 避免 &lt;at id=all&gt; 通知和 \!\[图\]\([已隐藏] 外链"]),
        ]:
            with (
                self.subTest(items=items),
                patch(
                    "telemetry.orca_runtime.call",
                    side_effect=[
                        options("gpt-6.2-sol"),
                        history(*items),
                    ],
                ),
            ):
                self.assertEqual(telemetry.inspect_live(OWNER, TICKET)["plan"].splitlines()[1:], expected)
        with patch(
            "telemetry.orca_runtime.call",
            side_effect=[
                options("gpt-6.2-sol"),
                history(first, ticket="other"),
            ],
        ):
            self.assertEqual(telemetry.inspect_live(OWNER, TICKET)["plan"], "")

    def test_long_plan_preserves_head_active_step_and_tail_without_silent_loss(self):
        for active_indices, expected_indices in (
            ({0, 2}, range(8)),
            ({1}, range(8)),
            ({2}, range(8)),
            (set(), range(8)),
        ):
            with self.subTest(active_indices=active_indices):
                steps = [
                    {"step": f"检查 {index}", "status": "in_progress" if index in active_indices else "completed"}
                    for index in range(8)
                ]
                snapshot = tool("functions.update_plan", "completed", input={"plan": steps})
                lines = telemetry._latest_plan([snapshot], "turn").splitlines()[1:]
                self.assertEqual(
                    lines, [f"- {'🔄' if index in active_indices else '✅'} 检查 {index}" for index in expected_indices]
                )
        long_steps = [
            {"step": f"步骤 {index}", "status": "in_progress" if index == 8 else ("done" if index < 8 else "pending")}
            for index in range(16)
        ]
        long_snapshot = tool("update_steps", "completed", input={"steps": long_steps})
        long_lines = telemetry._latest_plan([long_snapshot], "turn").splitlines()[1:]
        self.assertLessEqual(len(long_lines), 12)
        self.assertEqual(long_lines[0], "- ✅ 步骤 0")
        self.assertIn("- 🔄 步骤 8", long_lines)
        self.assertEqual(long_lines[-1], "- ⬜ 步骤 15")
        self.assertTrue(any("已略过" in line for line in long_lines))

    def test_active_worker_plan_has_priority_and_missing_worker_plan_uses_parent(self):
        parent = tool("update_plan", input={"plan": [{"step": "主窗口", "status": "pending"}]})
        worker = tool("update_steps", input={"steps": [{"title": "子任务", "status": "done"}]})
        for records, expected in [
            ([history(worker), options("gemini-4-neon"), history(parent)], "- ✅ 子任务"),
            ([history(tool("read_file")), options("gemini-4-neon"), history(parent)], "- ⬜ 主窗口"),
        ]:
            with (
                self.subTest(expected=expected),
                patch("telemetry._worker_session", return_value=CHILD),
                patch("telemetry.orca_runtime.call", side_effect=records),
            ):
                live = telemetry.inspect_live(OWNER, TICKET, WORKER)
                self.assertEqual(live["plan"], "**当前计划**\n" + expected)
                self.assertEqual(live["model"], "执行模型：Gemini 4 Neon")

    def test_milestone_coexists_with_plan_and_actions_in_ticket_scope(self):
        visible = assistant_message("已检查 /Users/me/My\\ Project/draft.md 和 token=secret123，正在校对。\n第二行")
        plan = tool("update_plan", input={"plan": [{"step": "校对", "status": "in_progress"}]})
        read_call = tool(
            "read_file", "completed", call_id="c1", input={"path": "/tmp/example-checkout/windows.py"}, durationMs=1200
        )
        items = [
            assistant_message("已开始"),
            visible,
            assistant_message("就绪！"),
            assistant_message("待命（等待飞书投递）"),
            assistant_message("待命(等待飞书投递)"),
            assistant_message("NO_REPLY"),
            assistant_message("另一回合", scope="older"),
            assistant_message("隐藏消息", visibility="private"),
            read_call,
        ]
        for records in (items, [*items, plan]):
            with (
                self.subTest(has_plan=plan in records),
                patch(
                    "telemetry.orca_runtime.call",
                    side_effect=[
                        options("gpt-6.2-sol"),
                        history(*records),
                    ],
                ),
            ):
                live = telemetry.inspect_live(OWNER, TICKET)
                self.assertEqual(live["milestone"], "已检查 [已隐藏] 和 [已隐藏]，正在校对。")
                self.assertIn("读取 Python 文件", live["actions_text"])
                if plan in records:
                    self.assertEqual(live["plan"], "**当前计划**\n- 🔄 校对")
        with patch(
            "telemetry.orca_runtime.call",
            side_effect=[
                options("gpt-6.2-sol"),
                history(visible, ticket="other"),
            ],
        ):
            self.assertEqual(telemetry.inspect_live(OWNER, TICKET)["milestone"], "")

    def test_does_not_access_reasoning_or_thought_payloads(self):
        class ProtectedBody(dict):
            def get(self, key, default=None):
                if key not in ("kind", "role", "visibility", "hidden"):
                    raise AssertionError("accessed non-public body: " + key)
                return super().get(key, default)

        class ProtectedBlock(dict):
            def get(self, key, default=None):
                if key not in ("type", "kind", "visibility", "hidden"):
                    raise AssertionError("accessed non-public block: " + key)
                return super().get(key, default)

        state = history(
            {"body": ProtectedBody(kind="reasoning", role="assistant"), "turnScope": {"turnItemId": "turn"}},
            assistant_message(
                "", blocks=[ProtectedBlock(type="thought"), ProtectedBlock(type="text", kind="reasoning")]
            ),
            tool("execute", call_id="exec_distinct", input={"command": "python script.py"}),
        )
        with patch("telemetry.orca_runtime.call", side_effect=[options("gemini-4-hydrogen"), state]) as rpc:
            live = telemetry.inspect_live(OWNER, TICKET)
        self.assertEqual(
            (live["plan"], live["milestone"], live["action"], live["call_id"]),
            ("", "", "▶ 正在运行 python 脚本", "exec_distinct"),
        )
        self.assertEqual(
            [call.args[0] for call in rpc.call_args_list], ["agentSession.options", "agentSession.history"]
        )

    def test_worker_milestone_is_sanitized_and_limited(self):
        long = "正在校对" + "字" * 150
        for text, expected in [
            (long, long[:119] + "…"),
            ("核对 /Users/me/My Folder/private.txt 中的数据", ""),
            ("正在核对 Authorization opaque 后的流程", "正在核对 [已隐藏] 后的流程"),
            ("正在核对 Authorization key 后的流程", ""),
        ]:
            with (
                self.subTest(expected=expected),
                patch("telemetry._worker_session", return_value=CHILD),
                patch(
                    "telemetry.orca_runtime.call",
                    side_effect=[
                        history(assistant_message(text)),
                        options("gemini-4-neon"),
                    ],
                ),
            ):
                live = telemetry.inspect_live(None, TICKET, WORKER)
                self.assertEqual(live["model"], "执行模型：Gemini 4 Neon")
                self.assertEqual(live["milestone"], expected)

    def test_tool_names_and_latest_steps(self):
        mapped = {
            "execute": "运行命令",
            "run_command": "运行命令",
            "exec_command": "运行命令",
            "shell": "运行命令",
            "read_file": "读取文件",
            "write_file": "写入文件",
            "edit_file": "编辑文件",
            "apply_patch": "修改代码",
            "view_image": "读取图片",
            "search_web": "检索网络资料",
            "web_fetch": "检索网络资料",
            "invoke_subagent": "协调子代理",
            "grep_search": "检索资料",
            "find_by_name": "检索资料",
            "call_mcp_tool": "调用工具",
        }
        for name, label in mapped.items():
            with (
                self.subTest(tool=name),
                patch("telemetry.orca_runtime.call", side_effect=[options("gemini-4-hydrogen"), history(tool(name))]),
            ):
                self.assertEqual(telemetry.inspect(OWNER, TICKET)[1], "▶ 正在" + label)

        records = [
            options("gemini-4-hydrogen", effort="medium"),
            history(
                tool("read_file", "completed"),
                tool("write_file", "running", call_id="write"),
                tool("grep_search", "completed", scope="older"),
                tool("write_file", "completed", call_id="write"),
                tool("execute", "running"),
            ),
        ]
        with patch("telemetry.orca_runtime.call", side_effect=records):
            self.assertEqual(
                telemetry.inspect(OWNER, TICKET, max_steps=2),
                ("本窗口配置：Gemini 4 Hydrogen (Medium)", "▶ 正在运行命令"),
            )

    def test_running_parallel_step_stays_visible_after_newer_completions(self):
        with patch(
            "telemetry.orca_runtime.call",
            side_effect=[
                options("gemini-4-neon"),
                history(tool("execute"), tool("read_file", "completed"), tool("write_file", "completed")),
            ],
        ):
            self.assertEqual(telemetry.inspect(OWNER, TICKET, max_steps=2)[1], "▶ 正在运行命令")

    def test_latest_completion_replaces_earlier_actions_even_with_legacy_limit(self):
        records = [
            options("gemini-4-neon"),
            history(
                tool("shell", call_id="git", input={"cmd": "git status"}),
                tool("write_file", "completed"),
                tool("shell", "completed", call_id="git", input={"cmd": "git status"}),
                tool("read_file", "completed", scope="other"),
            ),
        ]
        for limit, expected in [(1, "最近动作：已运行 git 命令"), (3, "最近动作：已运行 git 命令"), (0, "")]:
            with self.subTest(limit=limit), patch("telemetry.orca_runtime.call", side_effect=records):
                self.assertEqual(telemetry.inspect(OWNER, TICKET, max_steps=limit)[1], expected)

    def test_input_features_produce_fixed_labels_without_payloads(self):
        examples = [
            (
                "execute",
                {"command": '/usr/bin/python3 "/Users/me/private script.py" --token key123'},
                "运行 python 脚本",
            ),
            ("functions__exec_command", {"cmd": "git diff -- /Volumes/team/private.py"}, "运行 git 命令"),
            ("run_command", {"CommandLine": "/opt/homebrew/bin/lark-cli --secret key123"}, "调用 lark-cli"),
            ("shell", json.dumps({"command": ["orca", "/private/tmp/name.txt"]}), "调用 orca 命令"),
            ("shell", {"cmd": "python3 -B -m unittest discover -p private.py"}, "运行单元测试"),
            ("shell", {"cmd": "pytest --key=key123"}, "运行单元测试"),
            ("shell", {"cmd": "curl 'https://example.com/?key=secret' git"}, "运行命令"),
            ("read_file", {"AbsolutePath": "/Users/me/photo.PNG"}, "读取图片"),
            ("read_file", {"path": "/Users/me/private.py"}, "读取 Python 文件"),
            ("read_file", {"file_path": "secret.docx"}, "读取文档"),
            ("read_file", {"filename": "/private/auth/.env"}, "读取配置"),
            ("view_image", {"path": "/Volumes/shared/secret"}, "读取图片"),
            ("write_file", {"TargetFile": "/private/new.py", "content": "key123"}, "写入脚本"),
            ("edit_file", {"filePath": "draft.md", "toolSummary": "编辑文档 token=key123"}, "编辑文档"),
            ("apply_patch", {"patch": "*** Update File: /private/key123"}, "修改代码"),
            ("web_fetch", {"url": "https://example.com/?key=secret"}, "检索网络资料"),
            ("invoke_subagent", {"prompt": "token key123"}, "协调子代理"),
        ]
        for name, inputs, label in examples:
            with (
                self.subTest(name=name, label=label),
                patch(
                    "telemetry.orca_runtime.call",
                    side_effect=[
                        options("gemini-4-neon"),
                        history(tool(name, input=inputs)),
                    ],
                ),
            ):
                model, action = telemetry.inspect(OWNER, TICKET)
                self.assertEqual(action, "▶ 正在" + label)
                self.assertEqual(
                    telemetry.format_live_detail(model, action, checked_str="17:33", quiet_text=telemetry.QUIET_TEXT),
                    "最近更新 17:33 · 本窗口配置：Gemini 4 Neon · ▶ 正在" + label,
                )

    def test_active_worker_uses_its_actual_model_and_history(self):
        with (
            patch(
                "telemetry.subprocess.run",
                return_value=cli_result(
                    {
                        "dispatch": {
                            "id": "ctx_example",
                            "status": "running",
                            "orcaSessionId": f"orca_session_id:{CHILD}",
                        }
                    }
                ),
            ) as cli,
            patch(
                "telemetry.orca_runtime.call",
                side_effect=[
                    history(
                        tool("read_file", "completed"),
                        tool("apply_patch", "in_progress"),
                        ticket="worker",
                        turn={"actualModel": "gpt-6.2-astra", "effort": "high"},
                    ),
                    options("group/6.2-astra-flash-fallback", effort="medium"),
                ],
            ) as api,
        ):
            self.assertEqual(
                telemetry.inspect(OWNER, TICKET, WORKER), ("执行模型：Codex GPT-6.2 Astra (High)", "▶ 正在修改代码")
            )
        self.assertEqual(
            cli.call_args.args[0][1:],
            ["orchestration", "worker-show", "--dispatch", "ctx_example", "--full", "--environment", "local", "--json"],
        )
        self.assertLessEqual(cli.call_args.kwargs["timeout"], 1.5)
        self.assertEqual(
            [call.args[0] for call in api.call_args_list], ["agentSession.history", "agentSession.options"]
        )
        for call in api.call_args_list:
            self.assertEqual(call.args[1]["sessionId"], CHILD)
            self.assertLessEqual(call.kwargs["timeout"], 1.5)

    def test_worker_resolves_exact_terminal_handle_when_dispatch_has_no_session(self):
        with (
            patch(
                "telemetry.subprocess.run",
                side_effect=[
                    cli_result({"dispatch": {"status": "running", "terminalHandle": "term_example"}}),
                    cli_result(
                        {
                            "agents": [
                                {"terminalHandle": "term_other", "orcaSessionId": OWNER},
                                {"terminalHandle": "term_example", "orcaSessionId": CHILD},
                            ]
                        }
                    ),
                ],
            ),
            patch(
                "telemetry.orca_runtime.call",
                side_effect=[
                    history(tool("execute")),
                    options("gemini-4-carbon", effort="medium"),
                ],
            ),
        ):
            self.assertEqual(
                telemetry.inspect(OWNER, TICKET, WORKER), ("执行模型：Gemini 4 Carbon (Medium)", "▶ 正在运行命令")
            )

    def test_worker_follows_newer_dispatches_within_same_budget(self):
        with (
            patch(
                "telemetry.subprocess.run",
                side_effect=[
                    cli_result({"dispatch": {"status": "completed", "sessionId": "old", "nextDispatchId": "ctx_next"}}),
                    cli_result({"worker": {"state": "done", "followUpDispatchId": "dispatch:ctx_latest"}}),
                    cli_result(
                        {
                            "latestDispatchId": "ctx_latest",
                            "dispatch": {
                                "status": "running",
                                "sessionId": CHILD,
                                "nextDispatchId": "ctx_example",
                            },
                        }
                    ),
                ],
            ) as cli,
            patch(
                "telemetry.orca_runtime.call",
                side_effect=[
                    history(tool("execute")),
                    options("gemini-4-neon", effort="medium"),
                ],
            ) as api,
        ):
            self.assertEqual(
                telemetry.inspect(OWNER, TICKET, WORKER), ("执行模型：Gemini 4 Neon (Medium)", "▶ 正在运行命令")
            )
        self.assertEqual(
            [request.args[0][4] for request in cli.call_args_list], ["ctx_example", "ctx_next", "ctx_latest"]
        )
        budgets = [request.kwargs["timeout"] for request in cli.call_args_list + api.call_args_list]
        self.assertLessEqual(budgets[0], 1.5)
        self.assertEqual(budgets, sorted(budgets, reverse=True))
        self.assertTrue(all(request.args[1]["sessionId"] == CHILD for request in api.call_args_list))

    def test_finished_dispatch_prefers_resolved_active_session_in_result(self):
        for resolved in ({"orcaSessionId": CHILD}, {"result": {"activeSessionId": CHILD}}):
            with (
                self.subTest(resolved=resolved),
                patch(
                    "telemetry.subprocess.run",
                    return_value=cli_result(
                        {
                            "dispatch": {"status": "completed", "orcaSessionId": "old-dispatch"},
                            "worker": {"state": "done", "sessionId": "old-worker"},
                            **resolved,
                        }
                    ),
                ),
                patch(
                    "telemetry.orca_runtime.call",
                    side_effect=[
                        history(tool("execute")),
                        options("gemini-4-carbon", effort="medium"),
                    ],
                ) as api,
            ):
                self.assertEqual(
                    telemetry.inspect(OWNER, TICKET, WORKER), ("执行模型：Gemini 4 Carbon (Medium)", "▶ 正在运行命令")
                )
                self.assertTrue(all(request.args[1]["sessionId"] == CHILD for request in api.call_args_list))

    def test_worker_history_is_enough_when_options_are_unavailable(self):
        with (
            patch("telemetry.subprocess.run", return_value=cli_result({"sessionId": CHILD})),
            patch(
                "telemetry.orca_runtime.call",
                side_effect=[
                    history(tool("execute"), turn={"actualModel": "gemini-4-neon", "effort": "high"}),
                    RuntimeError("unsupported options"),
                ],
            ),
        ):
            self.assertEqual(
                telemetry.inspect(OWNER, TICKET, WORKER), ("执行模型：Gemini 4 Neon (High)", "▶ 正在运行命令")
            )

    def test_delegated_worker_idle_or_settled_keeps_execution_model_and_never_uses_owner_window(self):
        for dispatch_fields, worker_calls, expected_model in [
            (
                {"sessionId": CHILD},
                [history(working=False), options("gemini-4-hydrogen", effort="medium")],
                "执行模型：Gemini 4 Hydrogen (Medium)",
            ),
            (
                {"processIncarnation": f"structured:{CHILD}", "status": "failed"},
                [history(working=False), options("gemini-4-hydrogen", effort="medium")],
                "执行模型：Gemini 4 Hydrogen (Medium)",
            ),
            (
                {"sessionId": CHILD},
                [RuntimeError("history unavailable"), options("gemini-4-hydrogen", effort="medium")],
                "执行模型：Gemini 4 Hydrogen (Medium)",
            ),
        ]:
            with (
                self.subTest(dispatch_fields=dispatch_fields),
                patch("telemetry.subprocess.run", return_value=cli_result({"dispatch": dispatch_fields})),
                patch("telemetry.orca_runtime.call", side_effect=worker_calls + [history(tool("run_command"))]),
            ):
                self.assertEqual(telemetry.inspect(OWNER, TICKET, WORKER), (expected_model, "▶ 正在运行命令"))

    def test_delegated_worker_unreadable_reports_unknown_without_owner_fallback(self):
        for cli, worker_calls in [
            (subprocess.TimeoutExpired("orca", 1.5), []),
            (cli_result({"dispatch": {"status": "completed"}}), []),
            (
                cli_result({"dispatch": {"sessionId": CHILD}}),
                [RuntimeError("history unavailable"), RuntimeError("options unavailable")],
            ),
            (
                cli_result({"dispatch": {"sessionId": CHILD}}),
                [history(working=False), options("/Users/me/model", effort="low")],
            ),
        ]:
            with (
                self.subTest(cli=repr(cli)),
                patch("telemetry.subprocess.run", side_effect=[cli]),
                patch("telemetry.orca_runtime.call", side_effect=worker_calls + [history(tool("run_command"))]),
            ):
                self.assertEqual(telemetry.inspect(OWNER, TICKET, WORKER), ("执行模型：未知", "▶ 正在运行命令"))

    def test_unavailable_bound_worker_does_not_turn_owner_silence_into_a_stall(self):
        owner_history = history(working=False, turn={"usage": {"outputTokens": 0}})
        with (
            patch.object(telemetry.subprocess, "run", side_effect=OSError("worker lookup unavailable")),
            patch.object(telemetry.orca_runtime, "call", return_value=owner_history),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertTrue(live["worker_activity_unknown"])
        self.assertFalse(live["worker_active"])
        self.assertFalse(live["silent_stall"])

    def test_unavailable_child_roster_defers_bound_worker_stall_detection(self):
        worker = {"sessionId": CHILD, "runId": "run_example", "taskId": "task_example"}
        empty_turn = history(working=False, turn={"usage": {"outputTokens": 0}})
        dispatch = cli_result({"dispatch": worker})
        for roster, unknown in ((OSError("offline"), True), (cli_result({"tasks": []}), False)):
            with (
                self.subTest(unknown=unknown),
                patch.object(telemetry.subprocess, "run", side_effect=[dispatch, roster]),
                patch.object(telemetry.orca_runtime, "call", return_value=empty_turn),
            ):
                live = telemetry.inspect_live(OWNER, TICKET, WORKER)
            self.assertEqual(live["worker_activity_unknown"], unknown)
            self.assertEqual(live["silent_stall"], not unknown)

    def test_queued_descendant_blocks_recovery_without_showing_a_running_action(self):
        child_history = history(working=False)
        child_history["page"]["queuedMessages"] = [{"messageId": "queued-example"}]
        pages = {
            CHILD: history(spawn("ctx_child", "Follow up"), working=False, turn={"usage": {"outputTokens": 0}}),
            "child": child_history,
            OWNER: history(working=False),
        }
        records = {
            "ctx_example": {"sessionId": CHILD, "runId": "run_example", "taskId": "parent"},
            "ctx_child": {"sessionId": "child", "runId": "run_example", "taskId": "child"},
        }
        tasks = [{"id": "child", "dispatchId": "ctx_child", "parentId": "parent"}]

        def rpc(method, params, timeout):
            return pages[params["sessionId"]] if method == "agentSession.history" else {}

        with (
            patch.object(telemetry.subprocess, "run", side_effect=worker_cli(records, tasks)),
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertTrue(live["worker_active"])
        self.assertFalse(live["worker_activity_unknown"])
        self.assertFalse(live["silent_stall"])
        self.assertEqual(live["action"], "")
        self.assertIn("等待中", live["plan"])

    def test_other_model_and_effort_labels(self):
        for model, effort, label in [
            ("gpt-6.2-sol", "medium", "Codex GPT-6.2 Sol (Medium)"),
            ("claude-opus-5-5", "medium", "Claude Opus 5.5 (Medium)"),
            ("gemini-4-carbon", "medium", "Gemini 4 Carbon (Medium)"),
        ]:
            with (
                self.subTest(model=model),
                patch(
                    "telemetry.orca_runtime.call", side_effect=[options(model, effort=effort), history(working=False)]
                ),
            ):
                self.assertEqual(telemetry.inspect(OWNER, TICKET), ("本窗口配置：" + label, ""))

    def test_mask_discards_untrusted_text_and_details(self):
        snippets = [
            'read "/Users/me/a directory/final.txt"',
            "/Volumes/scratch/result.csv",
            "/private/var/folders/token.txt",
            "/tmp/cache/db.sqlite",
            "~/work/README.md",
            "token=my-token key:my-key",
            'Cookie: "session=random"; name=value',
            "Authorization: Bearer opaque-token",
            "defaced0123456789" * 3,
            "git show --format='%B' -- secret.txt",
            "relative/path.txt",
            "单独文件名.txt",
            "▶ 正在运行命令 --data private-payload",
            "file:///Users/another/log.txt",
        ]
        for raw in snippets:
            with self.subTest(raw=raw):
                self.assertEqual(telemetry.mask_sensitive(raw), "[已隐藏]")
        with patch(
            "telemetry.orca_runtime.call",
            side_effect=[options("/Users/me/model", effort="high"), history(tool("mcp__private/path"))],
        ):
            self.assertEqual(telemetry.inspect(OWNER, TICKET), ("", "▶ 正在调用工具"))

    def test_format_live_detail(self):
        for steps in (
            ["✓ 已写入文件", "▶ 正在运行 python 脚本"],
            "✓ 已写入文件 · ▶ 正在运行 python 脚本",
            ["✓ 已写入文件 · ▶ 正在运行 python 脚本"],
        ):
            with self.subTest(steps=steps):
                self.assertEqual(
                    telemetry.format_live_detail(
                        "执行模型：Gemini 4 Neon (Medium)", steps, checked_str="17:33", quiet_text=telemetry.QUIET_TEXT
                    ),
                    "最近更新 17:33 · 执行模型：Gemini 4 Neon (Medium) · ▶ 正在运行 python 脚本",
                )
        self.assertEqual(
            telemetry.format_live_detail("执行模型：未知", "", checked_str="17:33", quiet_text=telemetry.QUIET_TEXT),
            "最近更新 17:33 · 执行模型：未知 · " + telemetry.QUIET_TEXT,
        )
        self.assertEqual(telemetry.mask_sensitive("最近更新 17:33 · 执行模型：未知"), "最近更新 17:33 · 执行模型：未知")
        self.assertEqual(telemetry.mask_sensitive("未知"), "[已隐藏]")
        self.assertEqual(
            telemetry.format_live_detail("", "", checked_str="09:05", quiet_text=telemetry.QUIET_TEXT),
            "最近更新 09:05 · " + telemetry.QUIET_TEXT,
        )
        result = telemetry.format_live_detail(
            "/Users/me", "cmd --secret foo", checked_str="/tmp/a", quiet_text="Cookie: secret"
        )
        self.assertEqual(result, "[已隐藏] · [已隐藏]")

    def test_is_worker_active_distinguishes_active_terminal_and_offline(self):
        cases = [
            ({"dispatch": {"status": "dispatched"}, "worker": {"state": "ready"}}, True),
            ({"dispatch": {"status": "running", "orcaSessionId": CHILD}}, True),
            ({"dispatch": {"status": "completed"}, "worker": {"state": "done"}}, False),
            ({"worker": {"state": "released"}, "projection": {"outcome": "succeeded"}}, False),
            ({"dispatch": {"status": "dispatched"}, "projection": {"liveness": {"verdict": "dead"}}}, False),
        ]
        cases.append(({"dispatch": {"status": "unrecognized"}}, None))
        for index, (payload, expected) in enumerate(cases):
            with self.subTest(case=index), patch.object(telemetry, "_cli", return_value=payload):
                self.assertEqual(telemetry.is_worker_active("dispatch:ctx_example"), expected)
        with patch.object(telemetry, "_cli", side_effect=OSError("offline")):
            self.assertIsNone(telemetry.is_worker_active("dispatch:ctx_example"))
        self.assertFalse(telemetry.is_worker_active("invalid"))

    def test_worker_auto_sniffing_surfaces_dispatch_plan_milestone_and_actions(self):
        pages = {
            OWNER: history(
                spawn("ctx_auto1", "重构进度卡", model="gemini-pro-orchestrator-neon"),
                working=False,
                turn={"usage": {"outputTokens": 0}},
            ),
            "auto1": history(
                tool(
                    "update_steps",
                    "completed",
                    input={
                        "steps": [
                            {"title": "修改 /tmp/example-checkout/feishu-bridge/progress.py", "status": "done"},
                            {"title": "验证 /tmp/example-checkout/feishu-bridge/windows.py", "status": "in_progress"},
                        ]
                    },
                ),
                tool(
                    "read_file",
                    "completed",
                    call_id="r1",
                    input={"path": "/tmp/example-checkout/feishu-bridge/windows.py"},
                    durationMs=1100,
                ),
                tool(
                    "execute",
                    "running",
                    call_id="r2",
                    input={"cmd": "pytest /tmp/example-checkout/feishu-bridge/test_windows.py"},
                ),
                assistant_message("已完成 progress.py 调整，正在跑 windows.py 单测。"),
            ),
        }

        calls = []

        def rpc(method, params, timeout):
            if method == "agentSession.options":
                return options("gemini-pro-orchestrator-neon", effort="medium")
            if params["sessionId"] == "auto1":
                calls.append("child history")
            return pages[params["sessionId"]]

        task = {"id": "task_example", "dispatch_id": "ctx_auto1", "spec": f"Complete Feishu ticket {TICKET}."}

        def orca_cli(argv, **kwargs):
            if argv[1:3] == ["orchestration", "worker-show"]:
                dispatch = argv[argv.index("--dispatch") + 1]
                if dispatch == "ctx_old":
                    return cli_result({"dispatch": {"id": dispatch, "status": "completed"}})
                self.assertEqual(dispatch, "ctx_auto1")
                return cli_result(
                    {
                        "dispatch": {
                            "id": dispatch,
                            "runId": "run_example",
                            "taskId": task["id"],
                            "orcaSessionId": "auto1",
                            "status": "running",
                        }
                    }
                )
            self.assertEqual(argv[1:6], ["orchestration", "task-list", "--run", "run_example", "--full"])
            calls.append("task-list")
            return cli_result({"tasks": [task]})

        def unavailable_task_list(argv, **kwargs):
            if argv[2] == "task-list":
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
            return orca_cli(argv, **kwargs)

        with (
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
            patch.object(telemetry.subprocess, "run", side_effect=orca_cli),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, detailed=True)
        self.assertEqual(live["discovered_worker"], "dispatch:ctx_auto1")
        self.assertLess(calls.index("task-list"), calls.index("child history"))
        self.assertIn("progress.py", live["plan"])
        self.assertIn("windows.py", live["plan"])
        self.assertNotIn("/tmp/example-checkout", live["plan"])
        self.assertIn("已完成 progress.py 调整", live["milestone"])
        self.assertIn("读取 windows.py", live["actions_text"])
        self.assertIn("运行 pytest", live["actions_text"])
        self.assertEqual(live["action"], "▶ 正在运行 pytest")

        calls.clear()
        with (
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
            patch.object(telemetry.subprocess, "run", side_effect=unavailable_task_list),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, detailed=True)
        self.assertNotIn("child history", calls)
        self.assertTrue(live["worker_activity_unknown"])
        self.assertFalse(live["silent_stall"])
        self.assertEqual((live["discovered_worker"], live["action"], live["plan"], live["milestone"]), ("", "", "", ""))

        for worker in (None, "dispatch:ctx_old"):
            calls.clear()
            with (
                self.subTest(worker=worker or "unbound"),
                patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
                patch.object(telemetry.subprocess, "run", side_effect=orca_cli),
                patch.dict(task, spec="An unrelated request"),
            ):
                live = telemetry.inspect_live(OWNER, TICKET, worker=worker, detailed=True)
            self.assertEqual(calls, ["task-list"])
            self.assertEqual(live["discovered_worker"], "")
            self.assertFalse(live["worker_activity_unknown"])
            self.assertTrue(live["silent_stall"])
            self.assertTrue(all(action["label"] == "运行命令" for action in live["actions"]))
            self.assertEqual((live["action"], live["plan"], live["milestone"]), ("", "", ""))

        with (
            patch.object(telemetry.orca_runtime, "call", side_effect=rpc),
            patch.object(telemetry.subprocess, "run", side_effect=orca_cli),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, worker="dispatch:ctx_old", detailed=True)
        self.assertEqual(live["terminal_worker"], "dispatch:ctx_old")
        self.assertEqual(live["worker_terminal_state"], "")
        self.assertEqual(live["discovered_worker"], "dispatch:ctx_auto1")

    def test_detailed_command_label_omits_literal_search_terms(self):
        self.assertEqual(telemetry._command_label("rg -F SamplePrivateValue", detailed=True), "运行 rg")

    def test_tiered_redaction_and_recent_actions_with_timing(self):
        now = 1_800_000_000.0
        with telemetry._CALL_TIMING_LOCK:
            telemetry._CALL_TIMING.clear()
        items = [
            tool(
                "read_file",
                "completed",
                call_id="t1",
                input={"path": "/tmp/example-checkout/windows.py"},
                startedAt=now - 10,
                completedAt=now - 8.8,
            ),
            tool("read_file", "completed", call_id="t2", input={"path": "/tmp/example-checkout/.env"}, durationMs=400),
            tool(
                "apply_patch",
                "completed",
                call_id="t3",
                input={"patch": "*** Update File: /tmp/example-checkout/progress.py\n@@"},
                durationMs=2200,
            ),
            tool(
                "execute",
                "completed",
                call_id="t4",
                input={"cmd": "cd /tmp/example-checkout && python3 -B -m pytest test_windows.py --token secret123"},
                durationMs=4100,
            ),
            tool(
                "execute",
                "completed",
                call_id="t5",
                input={"cmd": "curl -H 'Authorization: Bearer my-token' https://example.com/secret"},
                durationMs=800,
            ),
            tool(
                "execute",
                "failed",
                call_id="t6",
                input={"cmd": "git diff /tmp/example-checkout/bridge.py"},
                observedAt=int((now - 19) * 1000),
            ),
            tool(
                "execute",
                "running",
                call_id="t7",
                input={"cmd": "pytest /tmp/example-checkout/test_progress.py"},
                observedAt=int((now - 19) * 1000),
            ),
        ]
        # Poll running duration using time.time mock.
        with (
            patch("telemetry.time.time", return_value=now),
            patch(
                "telemetry.orca_runtime.call",
                side_effect=[
                    options("gemini-4-hydrogen"),
                    history(*items),
                    options("gemini-4-hydrogen"),
                    history(*items),
                ],
            ),
        ):
            public_live = telemetry.inspect_live(OWNER, TICKET, detailed=False)
            owner_live = telemetry.inspect_live(OWNER, TICKET, detailed=True)

        # Public mode stays strictly generic and keeps at most 5 recent actions.
        self.assertNotIn("windows.py", public_live["actions_text"])
        self.assertNotIn("progress.py", public_live["actions_text"])
        self.assertNotIn("test_progress.py", public_live["actions_text"])
        self.assertEqual(public_live["actions_text"].count("\n"), 5)
        self.assertIn("运行单元测试", public_live["actions_text"])
        self.assertIn("15s", public_live["actions_text"])

        # Owner detailed mode exposes basenames & safe command summaries while hiding secrets & full paths.
        self.assertNotIn("/tmp/example-checkout", owner_live["actions_text"])
        self.assertNotIn("secret123", owner_live["actions_text"])
        self.assertNotIn("my-token", owner_live["actions_text"])
        self.assertNotIn("example.com", owner_live["actions_text"])
        self.assertIn("- ✅ 修改 progress.py（2s）", owner_live["actions_text"])
        self.assertIn("- ✅ 运行 pytest（4s）", owner_live["actions_text"])
        self.assertIn("- ✅ 运行 curl（0.8s）", owner_live["actions_text"])
        self.assertIn("- ⚠️ 运行 git diff（失败）", owner_live["actions_text"])
        self.assertIn("- 🔄 运行 pytest（15s）", owner_live["actions_text"])
        self.assertEqual(owner_live["action"], "▶ 正在运行 pytest")
        detail = telemetry.format_live_detail(
            owner_live["model"],
            owner_live["action"],
            checked_str="12:00:00",
            quiet_text=telemetry.QUIET_TEXT,
            detailed=True,
        )
        self.assertIn("▶ 正在运行 pytest", detail)
        # Transitioning running call to completed records end - start from cache.
        completed_t7 = tool(
            "execute",
            "completed",
            call_id="t7",
            input={"cmd": "pytest /tmp/example-checkout/test_progress.py"},
            observedAt=int((now + 4) * 1000),
        )
        actions_after = telemetry._recent_actions([completed_t7], "turn", limit=5, detailed=True)
        self.assertEqual(actions_after[-1]["duration"], "23s")


class ProgressTitleTest(unittest.TestCase):
    def test_card_title_defaults_and_fits_in_header(self):
        for finished, heading in ((False, "任务进度"), (True, "已回复")):
            with self.subTest(finished=finished):
                self.assertEqual(
                    json.loads(progress.card("正文", finished, title=" \n "))["header"]["title"]["content"], heading
                )
                header = json.loads(progress.card("正文", finished, title=" Google Drive\n同步 "))["header"]
                self.assertEqual(header["title"]["content"], heading)
                self.assertEqual(header["subtitle"]["content"], "Google Drive 同步")
        header = json.loads(progress.card("正文", title="工作" * 40))["header"]
        self.assertEqual(header["title"]["content"], "任务进度")
        self.assertEqual(header["subtitle"]["content"], "工作" * 15 + "工…")

    def test_post_and_patch_pass_title_to_card_payload(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,state TEXT)")
            db.execute("INSERT INTO inbox VALUES (?, 'claimed')", (TICKET,))
            progress.prepare(db, TICKET, [("card", "进行中")])
            lark = Mock(side_effect=lambda *args: list(args))
            event = {"chat_type": "p2p", "message_id": "om_message"}
            with patch("progress.request", return_value={"message_id": "om_card"}) as request:
                self.assertEqual(
                    progress.post(db, TICKET, event, "card", lark, {}, title="同步", direct_client=False),
                    ("om_card", None),
                )
                first = json.loads(request.call_args.args[0][-1])
                self.assertEqual(first["header"]["title"]["content"], "任务进度 · 同步")
                progress.patch_card("om_card", "完成", lark, {}, finished=True, title="同步", direct_client=False)
                final = json.loads(json.loads(request.call_args.args[0][-1])["content"])
                self.assertEqual(final["header"]["title"]["content"], "已回复 · 同步")


class TriageTest(unittest.TestCase):
    def test_direct_pika_questions_override_other_mentions_and_social_rules(self):
        examples = [
            ("@Pika 你是在我看不到的一个群里发的文件吗？", False),
            ("@Pika 小飞机是怎么贴的？", False),
            ("@_user_1 小飞机是怎么贴的？", True),
            ("@_user_1 在吗", True),
        ]
        with patch("triage._model_decision") as api:
            for role in ("owner", "delegate", "topic_member"):
                for text, mentioned_pika in examples:
                    with self.subTest(role=role, text=text):
                        result = triage.classify(
                            text,
                            sender_role=role,
                            mentioned_pika=mentioned_pika,
                            mentions_other=True,
                            has_inflight=True,
                        )
                        self.assertEqual(result["decision"], "reply")
                        self.assertEqual(result["reason"], "直接@Pika提问，禁止静默丢弃")
        api.assert_not_called()

    def test_quick_rules_skip_api(self):
        examples = [
            ("Pika，帮忙核对", {}, "reply"),
            ("@小王，@Pika 请帮忙看一下", {"mentions_other": True}, "reply"),
            ("那上一个问题怎么处理？", {"sender_role": "owner"}, "reply"),
            ("继续核对", {"sender_role": "owner"}, "reply"),
            ("感觉充实度不够，有太多空白了", {"sender_role": "owner"}, "reply"),
            ("这里字体还可以再紧凑一点", {"sender_role": "delegate"}, "reply"),
            ("@小王 请核对 Pika 刚做的清单", {"mentions_other": True}, "absorb"),
            ("小王，能核对 Pika 的报告吗？", {"sender_role": "owner", "has_inflight": True}, "absorb"),
            ("@_user_1 谢谢啦！", {"mentions_other": True, "has_inflight": True}, "ignore"),
            ("收到，谢谢！", {"sender_role": "owner", "has_inflight": True}, "ignore"),
            ("吃饭了吗？", {"sender_role": "owner", "has_inflight": True}, "ignore"),
            ("[图片]", {"has_inflight": True}, "absorb"),
            ('{"file_key":"file_abc","file_name":"report.pdf"}', {"has_inflight": True}, "absorb"),
            ("飞书附件 · file", {"has_inflight": True}, "absorb"),
            ("补充：只看第一季度", {"has_inflight": True}, "absorb"),
            ("[图片] 这张图可以直接用吗？", {"has_inflight": True}, "reply"),
        ]
        with patch("triage._model_decision") as api:
            for text, flags, expected in examples:
                with self.subTest(text=text):
                    inputs = {"sender_role": "topic_member", **flags}
                    result = triage.classify(text, **inputs)
                    self.assertEqual((result["decision"], result["method"]), (expected, "rule"))
                    self.assertTrue(result["reason"])
        api.assert_not_called()

    def test_model_votes_and_never_answers_on_behalf_of_an_mentioned_person(self):
        for candidate, other, expected in [
            ("reply", False, "reply"),
            ("reply", True, "absorb"),
            ("absorb", True, "absorb"),
            ("ignore", True, "ignore"),
        ]:
            with (
                self.subTest(candidate=candidate, mentions_other=other),
                patch("triage._model_decision", return_value=candidate) as api,
            ):
                message = "@同事 轮到你接手" if other else "还差周三那一份"
                result = triage.classify(
                    message,
                    sender_role="topic_member",
                    mentions_other=other,
                    recent=[{"question": "整理交付清单", "message_id": "internal"}],
                    requester="owner",
                )
                self.assertEqual((result["decision"], result["method"]), (expected, "model"))
                self.assertEqual(api.call_args.args[0]["近期同话题"], [{"question": "整理交付清单"}])

    def test_deepseek_request_and_unavailable_or_invalid_response(self):
        receipt = {
            "id": "ds-unit-1",
            "model": "deepseek-flash",
            "choices": [{"message": {"content": "ignore"}}],
            "usage": {"prompt_tokens": 120, "prompt_cache_hit_tokens": 20, "completion_tokens": 5},
        }
        with tempfile.TemporaryDirectory() as td:
            usage_log = Path(td) / "direct_usage.jsonl"
            with (
                patch.dict(os.environ, {"PIKA_DEEPSEEK_USAGE_LOG": str(usage_log)}),
                patch("triage.windows.credential", return_value="unit-key"),
                patch("deepseek_client.urllib.request.build_opener") as factory,
            ):
                opener = factory.return_value
                opener.open.return_value = io.BytesIO(json.dumps(receipt).encode())
                result = triage.classify("@同事 今天你值班", sender_role="topic_member", mentions_other=True)
                self.assertEqual(result["decision"], "ignore")
                request = opener.open.call_args.args[0]
                self.assertEqual(request.full_url, "http://127.0.0.1:3425/v1/chat/completions")
                self.assertEqual(request.get_header("User-agent"), "pika-feishu/triage")
                self.assertEqual(json.loads(request.data)["model"], "deepseek/deepseek-flash")
                self.assertLessEqual(opener.open.call_args.kwargs["timeout"], 2.5)
                self.assertFalse(usage_log.exists())

                # Magpie unavailable -> direct fallback + local usage log
                opener.open.side_effect = [OSError("magpie down"), io.BytesIO(json.dumps(receipt).encode())]
                result = triage.classify("@同事 明天你值班", sender_role="topic_member", mentions_other=True)
                self.assertEqual(result["decision"], "ignore")
                fallback_req = opener.open.call_args_list[-1].args[0]
                self.assertEqual(fallback_req.full_url, "https://api.deepseek.com/chat/completions")
                self.assertEqual(fallback_req.get_header("Authorization"), "Bearer unit-key")
                self.assertEqual(json.loads(fallback_req.data)["model"], "deepseek-flash")
                self.assertTrue(usage_log.exists())
                logged = json.loads(usage_log.read_text(encoding="utf-8").splitlines()[0])
                self.assertEqual(logged["caller"], "pika-feishu/triage")
                self.assertEqual((logged["in"], logged["cache_read"], logged["out"]), (100, 20, 5))

                opener.open.side_effect = TimeoutError("deadline")
                for other in (True, False):
                    result = triage.classify("今天轮到你值班", sender_role="topic_member", mentions_other=other)
                    self.assertEqual((result["decision"], result["method"]), ("absorb", "fallback"))
                opener.open.side_effect = None
                opener.open.return_value = io.BytesIO(b'{"choices":[]}')
                result = triage.classify("还有另一份", sender_role="topic_member")
                self.assertEqual((result["decision"], result["method"]), ("absorb", "fallback"))

    def test_stalled_model_cannot_hold_up_classifier(self):
        entered = threading.Event()
        release = threading.Event()
        slots = threading.BoundedSemaphore(1)

        def stalled(_):
            entered.set()
            release.wait(2)
            return "reply"

        with (
            patch("triage.TIMEOUT", 0.05),
            patch("triage._MODEL_SLOTS", slots),
            patch("triage._ask_model", side_effect=stalled),
        ):
            try:
                result = triage.classify("再补一句", sender_role="topic_member")
                self.assertTrue(entered.is_set())
                self.assertEqual((result["decision"], result["method"]), ("absorb", "fallback"))
            finally:
                release.set()
                self.assertTrue(slots.acquire(timeout=2))


class WaveBTelemetryTriageHotpoolTests(unittest.TestCase):
    def test_only_latest_idle_output_for_the_ticket_reports_network_interruption(self):
        error = assistant_message("There was a network issue connecting to the server.")
        for page, expected in (
            (history(error, working=False, turn={"outcome": "failure"}), True),
            (history(error, working=False), False),
            (history(error, working=True), False),
            (history(error, ticket="other", working=False), False),
            (
                history(
                    assistant_message("  ⚠️ There was a network issue connecting to the server.  "),
                    working=False,
                    turn={"outcome": "failure"},
                ),
                True,
            ),
            (
                history(
                    assistant_message("There was a network issue connecting to the server. I fixed it."), working=False
                ),
                False,
            ),
            (history(assistant_message('"There was a network issue connecting to the server."'), working=False), False),
            (history(error, assistant_message("连接恢复，交付完成。"), working=False), False),
            (
                history(
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {"kind": "error", "message": "There was a network issue connecting to the server"},
                    },
                    working=False,
                ),
                True,
            ),
        ):
            with (
                self.subTest(expected=expected),
                patch.object(
                    telemetry,
                    "_read",
                    side_effect=lambda method, *args, **kwargs: (
                        page if method == "agentSession.history" else options("gemini-4-hydrogen")
                    ),
                ),
            ):
                self.assertEqual(bool(telemetry.inspect_live(OWNER, TICKET).get("network_interrupted")), expected)

    def test_idle_worker_network_failure_is_reported_when_owner_is_idle(self):
        error = assistant_message("There was a network issue connecting to the server.")

        def read(method, session, *args, **kwargs):
            if method == "agentSession.history":
                return (
                    history(error, working=False, turn={"outcome": "failure"})
                    if session == CHILD
                    else history(working=False)
                )
            return options("gemini-4-hydrogen")

        with (
            patch.object(telemetry, "_inspect_dispatch", return_value={"session": CHILD, "terminal_state": "failed"}),
            patch.object(telemetry, "_read", side_effect=read),
        ):
            self.assertTrue(telemetry.inspect_live(OWNER, TICKET, WORKER)["network_interrupted"])

    def test_telemetry_exposes_worker_terminal_state_and_idle_seconds(self):
        done_payload = {"dispatch": {"status": "failed"}, "worker": {"state": "failed"}}
        idle_page = {"page": {"working": False, "latestTurn": {"turn": {"completedAt": time.time() - 120}}}}
        with (
            patch("telemetry._cli", return_value=done_payload),
            patch(
                "telemetry._read",
                side_effect=lambda m, *a, **kw: idle_page if m == "agentSession.history" else {"current": {}},
            ),
        ):
            live = telemetry.inspect_live(OWNER, TICKET, WORKER)
        self.assertEqual(live["worker_terminal_state"], "failed")
        self.assertIsNotNone(live["session_idle_seconds"])
        self.assertGreaterEqual(live["session_idle_seconds"], 100.0)

    def test_triage_supplement_matches_common_correction_phrases(self):
        for phrase in (
            "不对，看第二张",
            "错了，改成昨天的数据",
            "改成柱状图",
            "算了，先不发",
            "等等，补个前提",
            "看第二张图",
            "补充下背景",
            "更正一下时间",
        ):
            with self.subTest(phrase=phrase):
                res = triage.classify(phrase, sender_role="topic_member", has_inflight=True)
                self.assertEqual((res["decision"], res["method"]), ("absorb", "rule"))

    def test_hotpool_cleans_stale_null_launch_and_retires_after_three_not_ready(self):
        import hotpool
        import tempfile

        with tempfile.TemporaryDirectory() as tmp, closing(sqlite3.connect(f"{tmp}/bridge.sqlite")) as db:
            hotpool.schema(db)
            self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0].lower(), "wal")
            self.assertEqual(db.execute("PRAGMA busy_timeout").fetchone()[0], 15000)

            # Stale NULL launch (>300s) is cleaned and slot=1 immediately replenished.
            stale_req = {"agent": "antigravity", "sessionOptions": {"model": "gemini-4-hydrogen", "effort": "medium"}}
            with db:
                db.execute(
                    "INSERT INTO warm_launch VALUES (1, ?, NULL, ?)", (json.dumps(stale_req), int(time.time()) - 400)
                )
            new_sid = "11111111-1111-4111-8111-111111111111"

            def fake_cli(*args):
                if args[:2] == ("worktree", "show"):
                    return {"botOwned": True, "worktree": {"id": "wt1", "path": str(hotpool.windows.HOME)}}
                if args[:2] == ("bot", "chats"):
                    return {"chats": [{"id": new_sid, "agent": "antigravity", "closed": False}]}
                return {}

            def fake_rpc(method, params):
                if method == "agent.launchReplay":
                    return {"outcome": {"kind": "structured", "sessionId": new_sid}}
                if method == "agentSession.history":
                    return {"page": {"working": False, "items": []}}
                if method == "agentSession.options":
                    return {"current": {"model": "gemini-4-hydrogen", "effort": "medium"}}
                return {}

            got = hotpool.replenish_one(db, cli_fn=fake_cli, runtime_fn=fake_rpc)
            self.assertEqual(got, new_sid)

            # 3 consecutive not-ready validations retire the warm window.
            for expected_state in ("ready", "ready", "retired"):
                self.assertIsNone(hotpool.acquire(db, cli_fn=fake_cli, runtime_fn=fake_rpc))
                state = db.execute("SELECT state FROM warm_windows WHERE session=?", (new_sid,)).fetchone()[0]
                self.assertEqual(state, expected_state)


if __name__ == "__main__":
    unittest.main()
