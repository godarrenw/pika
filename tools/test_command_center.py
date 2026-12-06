"""Contract fixtures for the installed Orca 1.4.287 --json renderer.

The envelope and field names follow the installed CLI/runtime code. Sample
workspace content, session IDs, and bot state are test data.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from copy import deepcopy
import errno
from io import StringIO
import json
from pathlib import Path
import stat
import subprocess
import tempfile
from threading import Barrier
import unittest
from unittest.mock import patch

if __package__:
    from . import command_center as cc
else:
    import command_center as cc


LOCAL_SESSION = "00000000-0000-4000-8000-000000000011"
REMOTE_SESSION = "00000000-0000-4000-8000-000000000012"
TERMINAL_SESSION = "00000000-0000-4000-8000-000000000013"
OTHER_SESSION = "00000000-0000-4000-8000-000000000014"
AMERICA = "00000000-0000-4000-8000-000000000015"
JAPAN = "00000000-0000-4000-8000-000000000016"
PRIVATE_PATH = "/tmp/test-owner/Private Projects/Pika"
RECEIPT = {
    "status": "accepted",
    "receipt": {"requestId": "accepted-request", "orcaSessionId": LOCAL_SESSION, "delivery": "admitted_queued"},
}

PS = {
    "worktrees": [
        {
            "worktreeId": "repo-1::/example/pika",
            "displayName": "Pika 指挥中心",
            "repo": "pika",
            "path": PRIVATE_PATH,
            "branch": "feat/command-center",
            "hostId": "local",
            "lastActivityAt": 1701000000000,
            "bot": "pika",
            "workspaceKind": "git",
            "isArchived": False,
            "agents": [
                {
                    "paneKey": "chat-pane-1",
                    "orcaSessionId": LOCAL_SESSION,
                    "address": "orca_session_id:" + LOCAL_SESSION,
                    "agentType": "codex",
                    "state": "working",
                    "updatedAt": 1701000000100,
                    "prompt": "Compare\n  telemetry traces for 飞书消息遥控",
                    "lastAssistantMessage": "已核验 " + PRIVATE_PATH + "/secrets.json",
                },
                {
                    "paneKey": "tab-2:leaf-2",
                    "orcaSessionId": TERMINAL_SESSION,
                    "address": "term_ab12",
                    "agentType": "claude",
                    "state": "done",
                    "updatedAt": 1701000000005,
                    "prompt": "编译桥接程序",
                    "lastAssistantMessage": "编译完成",
                },
            ],
        },
        {
            "worktreeId": "folder:workshop",
            "displayName": "数据分析",
            "repo": "Workshop",
            "path": "/remote/model lab",
            "branch": "",
            "hostId": "runtime:" + AMERICA,
            "workspaceKind": "folder-workspace",
            "agents": [
                {
                    "paneKey": "chat-pane-3",
                    "orcaSessionId": REMOTE_SESSION,
                    "address": "orca_session_id:" + REMOTE_SESSION,
                    "agentType": "codex",
                    "state": "done",
                    "updatedAt": 1701000000008,
                    "prompt": "GPU训练资源检查，日志稍后汇总",
                    "lastAssistantMessage": None,
                },
                {
                    "paneKey": "tab-4:leaf-4",
                    "hasLivePty": True,
                    "agentType": "codex",
                    "state": "waiting",
                    "prompt": "等待批准",
                    "lastAssistantMessage": None,
                },
            ],
        },
        {
            "worktreeId": "repo-2::/example/notes",
            "displayName": "Notes",
            "hostId": "local",
            "path": "/example/notes",
            "branch": "main",
            "agents": [],
        },
    ],
    "hostScope": {
        "hostIds": ["local", "runtime:" + AMERICA],
        "omittedHostIds": ["runtime:" + JAPAN, "ssh:test"],
        "omittedHostSelectors": [
            {"hostId": "runtime:" + JAPAN, "selector": "--environment japan"},
            {"hostId": "ssh:test", "selector": None},
        ],
    },
    "totalCount": 3,
    "truncated": False,
}
HOSTS = {
    "hosts": [
        {"kind": "local", "name": "this machine", "id": "local", "selector": "--host local", "platform": "darwin"},
        {"kind": "environment", "name": "America", "id": AMERICA, "selector": "--environment America"},
        {"kind": "environment", "name": "japan", "id": JAPAN, "selector": "--environment japan"},
    ]
}
ITEM_PAGE = {
    "botName": "pika",
    "items": [{"id": "item-1", "number": 1, "status": "in_progress", "title": "检查 " + PRIVATE_PATH}],
    "nextCursor": "page-2",
}
WORK = {
    "botName": "pika",
    "items": [
        {"id": "worker-1", "state": "working", "idle": False, "title": "回归测试", "dispatchId": "d1"},
        {"id": "worker-2", "state": "completed", "idle": False, "title": "归档", "dispatchId": "d2"},
    ],
    "workspaces": [{"id": "folder:workshop", "name": "数据分析", "agent": "agent idle"}],
}
ROSTER = {
    "bots": [{"name": "pika"}, {"name": "other", "server": {"name": "America", "on": "America"}}],
    "unreachable": [{"name": "japan"}],
}


def reply(argv, result):
    envelope = {"id": "local", "ok": True, "result": result, "_meta": {"runtimeId": "local"}}
    return subprocess.CompletedProcess(argv, 0, json.dumps(envelope), "")


class Fixture:
    def __init__(self):
        self.ps = deepcopy(PS)
        self.send = RECEIPT
        self.timed_out = set()
        self.barrier = None

    def run(self, argv, *, timeout, **kwargs):
        if argv[0] != "orca":
            if argv[-2] == "test-gpu-a":
                return subprocess.CompletedProcess(argv, 0, "0, RTX 4090, 450, 24576\n", "")
            if argv[-2] == "test-gpu-b":
                raise subprocess.TimeoutExpired(argv, timeout)
            return subprocess.CompletedProcess(argv, 0, "a800p,up,mix,2\n", "")
        if self.barrier and "--cursor=page-2" not in argv:
            self.barrier.wait(timeout=2)
        if any(tuple(argv[1 : 1 + len(command)]) == command for command in self.timed_out):
            raise subprocess.TimeoutExpired(argv, timeout)
        if argv[1:3] == ["worktree", "ps"]:
            return reply(argv, self.ps)
        if argv[1:4] == ["bot", "item", "list"]:
            if "--cursor=page-2" in argv:
                return reply(
                    argv,
                    {
                        "botName": "pika",
                        "items": [{"id": "item-2", "number": 2, "status": "waiting", "title": "等待结果"}],
                        "nextCursor": None,
                    },
                )
            return reply(argv, ITEM_PAGE)
        if argv[1:4] == ["bot", "work", "list"]:
            return reply(argv, WORK)
        if argv[1:3] == ["host", "list"]:
            return reply(argv, HOSTS)
        if argv[1:3] == ["bot", "list"]:
            return reply(argv, ROSTER)
        if argv[1:3] == ["agent", "send"]:
            return reply(argv, self.send)
        raise AssertionError(f"Unexpected subprocess: {argv}")


class CommandCenterTest(unittest.TestCase):
    def setUp(self):
        self.fixture = Fixture()
        patcher = patch.object(cc.subprocess, "run", side_effect=self.fixture.run)
        self.run_command = patcher.start()
        self.addCleanup(patcher.stop)

    def test_worktree_ps_maps_multiple_agents_and_handleless_rows(self):
        result = cc.read_worktrees("12h")
        self.run_command.assert_called_once()
        self.assertEqual(
            self.run_command.call_args.args[0],
            [
                "orca",
                "worktree",
                "ps",
                "--since",
                "12h",
                "--environment",
                "local",
                "--json",
            ],
        )
        self.assertEqual(len(result["workspaces"]), 3)
        self.assertEqual(result["total_count"], 3)
        chat, terminal, remote, pending = result["sessions"]
        self.assertEqual(
            (chat["workspace"], chat["path"], chat["branch"]), ("Pika 指挥中心", PRIVATE_PATH, "feat/command-center")
        )
        self.assertEqual((chat["agent_type"], chat["status"], chat["session_id"]), ("codex", "working", LOCAL_SESSION))
        self.assertEqual(chat["last_asked"], "Compare telemetry traces for 飞书消息遥控")
        self.assertIn("secrets.json", chat["last_said"])
        self.assertEqual((terminal["status"], terminal["session_handle"]), ("idle", "term_ab12"))
        self.assertEqual((remote["host_id"], remote["path"]), ("runtime:" + AMERICA, "/remote/model lab"))
        self.assertEqual((pending["status"], pending["session_id"]), ("waiting", None))

    def test_sitrep_concurrent_sources_and_compute_timeout(self):
        self.fixture.barrier = Barrier(5)
        self.fixture.timed_out = {("bot", "work", "list")}
        with patch.dict(cc.os.environ, PIKA_SLURM_HOST="test-cluster", PIKA_GPU_HOSTS="test-gpu-a,test-gpu-b"):
            result = cc.collect_sitrep(with_compute=True)
        self.assertEqual(result["errors"]["pika_work"]["code"], "timeout")
        self.assertEqual([item["number"] for item in result["items"]], [1, 2])
        self.assertEqual(len(result["sessions"]), 4)
        self.assertEqual(result["workers"], [])
        self.assertEqual(
            {node["name"]: node["status"] for node in result["orca_nodes"]},
            {"America": "reachable", "japan": "unreachable"},
        )
        cluster, gpu_a, gpu_b = result["compute"]
        self.assertEqual(cluster["partitions"][0]["state"], "mix")
        self.assertEqual(gpu_a["gpus"][0]["memory_used_mib"], "450")
        self.assertEqual((gpu_b["status"], gpu_b["reason"]), ("offline", "timeout"))
        compute_calls = [call for call in self.run_command.call_args_list if call.args[0][0] != "orca"]
        self.assertTrue(all(call.kwargs["timeout"] <= 6 for call in compute_calls))

    def test_sitrep_retains_workers_and_roster_when_ps_times_out(self):
        self.fixture.timed_out = {("worktree", "ps")}
        result = cc.collect_sitrep()
        self.assertEqual(result["errors"]["worktree_ps"]["code"], "timeout")
        self.assertEqual(result["workers"], WORK["items"])
        self.assertEqual(result["pika_workspaces"], WORK["workspaces"])
        self.assertEqual([row["status"] for row in result["orca_nodes"]], ["reachable", "unreachable"])
        self.assertIsNone(result["compute"])

    def test_sitrep_isolates_orca_error_envelopes(self):
        def run(argv, **kwargs):
            if argv[1:3] == ["worktree", "ps"]:
                return subprocess.CompletedProcess(
                    argv,
                    1,
                    json.dumps(
                        {
                            "id": "local",
                            "ok": False,
                            "error": {
                                "code": "runtime_access_denied",
                                "message": "EPERM",
                                "data": {"systemCode": "EPERM"},
                            },
                            "_meta": {"runtimeId": None},
                        }
                    ),
                    "",
                )
            return self.fixture.run(argv, **kwargs)

        self.run_command.side_effect = run
        result = cc.collect_sitrep()
        self.assertEqual(result["errors"]["worktree_ps"], {"code": "runtime_access_denied", "message": "EPERM"})
        self.assertEqual(result["workers"], WORK["items"])

    def test_sitrep_retains_first_item_page_on_second_page_timeout(self):
        def run(argv, **kwargs):
            if "--cursor=page-2" in argv:
                raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
            return self.fixture.run(argv, **kwargs)

        self.run_command.side_effect = run
        result = cc.collect_sitrep()
        self.assertEqual(result["items"], ITEM_PAGE["items"])
        self.assertEqual(result["errors"]["pika_items"]["code"], "timeout")
        self.assertIn("至少 1", cc.render_sitrep(result))

    def test_find_session_matches_chinese_english_and_paths(self):
        for query, identifier in [
            ("指挥中心", LOCAL_SESSION),
            ("COMMAND center", LOCAL_SESSION),
            ("private projects pika", LOCAL_SESSION),
            ("飞书遥控", LOCAL_SESSION),
            ("GPU 资源检查", REMOTE_SESSION),
            ("compile-unknown", None),
        ]:
            with self.subTest(query=query):
                result = cc.find_session(query)
                self.assertEqual(result["matches"][0]["session_id"] if result["matches"] else None, identifier)
        self.assertTrue(cc.find_session("GPU训练资源检查，日志稍后汇总")["exact_match"])
        self.assertFalse(cc.find_session("数据分析")["exact_match"])
        self.assertFalse(cc.find_session("Pika 指挥中心")["exact_match"])
        self.assertGreater(cc.find_session("遥控")["matches"][0]["confidence"], 0.5)

    def test_find_session_top_k_and_truncated_listing(self):
        self.fixture.ps["truncated"] = True
        result = cc.find_session("数据分析", top_k=1)
        self.assertEqual(len(result["matches"]), 1)
        self.assertFalse(result["exact_match"])
        self.assertTrue(result["truncated"])

    def test_public_summary_omits_free_form_content(self):
        self.fixture.ps["worktrees"][0]["displayName"] = PRIVATE_PATH
        self.fixture.ps["worktrees"][0]["agents"][0]["lastAssistantMessage"] = (
            PRIVATE_PATH + " [link](file:///tmp/sensitive) " + "长" * 1500
        )
        result = cc.collect_sitrep()
        self.assertIn(PRIVATE_PATH, cc.render_sitrep(result))
        public = cc.render_sitrep(result, public=True)
        self.assertIn("工作区 3", public)
        self.assertIn("在途 worker 1", public)
        for private in ("/Users", "Private Projects", "file:", "sensitive", "America", LOCAL_SESSION):
            self.assertNotIn(private, public)
        self.assertLessEqual(len(cc.render_sitrep(result)), 800)
        stdout = StringIO()
        with redirect_stdout(stdout):
            self.assertEqual(cc.main(["summary-for-feishu", "--public"]), 0)
        self.assertEqual(stdout.getvalue().strip(), public)

    def make_audit_path(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        return Path(folder.name) / ".pika-feishu" / "command_audit.jsonl"

    def audit_rows(self, path):
        return [json.loads(line) for line in path.read_text().splitlines()]

    def test_dispatch_requires_explicit_owner_and_audits_denials(self):
        path = self.make_audit_path()
        for actor in (None, "guest", "Owner", " owner "):
            result = cc.dispatch(LOCAL_SESSION, "private message", actor=actor, audit_path=path)
            self.assertEqual(result["code"], "owner_required")
        self.run_command.assert_not_called()
        self.assertEqual([row["status"] for row in self.audit_rows(path)], ["refused"] * 4)
        self.assertNotIn("private message", path.read_text())
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

    def test_dispatch_dry_run_canonicalizes_id_and_selects_remote(self):
        path = self.make_audit_path()
        result = cc.dispatch(
            "orca_session_id:" + REMOTE_SESSION.upper(), "检查日志", actor="owner", dry_run=True, audit_path=path
        )
        self.assertEqual(
            result["argv"],
            [
                "orca",
                "agent",
                "send",
                "orca_session_id:" + REMOTE_SESSION,
                "检查日志",
                "--environment",
                AMERICA,
                "--json",
            ],
        )
        self.run_command.assert_called_once()
        self.assertEqual(self.audit_rows(path)[0]["status"], "dry_run")
        self.assertEqual(self.audit_rows(path)[0]["environment"], AMERICA)

    def test_dispatch_refuses_unsafe_unknown_duplicate_and_terminal_targets(self):
        path = self.make_audit_path()
        for identifier, error in [
            ("--environment=other", "invalid_session_id"),
            (OTHER_SESSION, "session_not_found"),
            (TERMINAL_SESSION, "terminal_unsupported"),
        ]:
            result = cc.dispatch(identifier, "check", actor="owner", audit_path=path)
            self.assertEqual(result["code"], error)
        self.fixture.ps["worktrees"][1]["agents"][0]["orcaSessionId"] = LOCAL_SESSION
        result = cc.dispatch(LOCAL_SESSION, "check", actor="owner", audit_path=path)
        self.assertEqual(result["code"], "session_unverified")
        self.assertEqual(len(self.audit_rows(path)), 4)
        self.assertTrue(all(call.args[0][1:3] == ["worktree", "ps"] for call in self.run_command.call_args_list))

    def test_dispatch_sends_one_literal_argument_and_records_matching_receipt(self):
        path = self.make_audit_path()
        message = "--environment japan; $(echo unsafe)\n请检查输出"
        original_run = self.fixture.run

        def run(argv, **kwargs):
            if argv[1:3] == ["agent", "send"]:
                self.assertEqual([row["status"] for row in self.audit_rows(path)], ["sending"])
            return original_run(argv, **kwargs)

        self.run_command.side_effect = run
        result = cc.dispatch(LOCAL_SESSION, message, actor="owner", audit_path=path)
        self.assertEqual(result["receipt"], RECEIPT["receipt"])
        send_call = self.run_command.call_args
        self.assertEqual(
            send_call.args[0],
            [
                "orca",
                "agent",
                "send",
                "orca_session_id:" + LOCAL_SESSION,
                "--text=" + message,
                "--environment",
                "local",
                "--json",
            ],
        )
        self.assertNotIn("shell", send_call.kwargs)
        before, after = self.audit_rows(path)
        self.assertEqual((before["status"], after["status"]), ("sending", "accepted"))
        self.assertEqual(before["attempt_id"], after["attempt_id"])
        self.assertEqual(after["request_id"], "accepted-request")
        self.assertNotIn("请检查输出", path.read_text())

    def test_dispatch_timeout_reports_unknown_and_does_not_retry(self):
        path = self.make_audit_path()
        self.fixture.timed_out = {("agent", "send")}
        result = cc.dispatch(LOCAL_SESSION, "check", actor="owner", audit_path=path)
        self.assertEqual((result["status"], result["code"]), ("unknown", "timeout"))
        self.assertEqual(self.run_command.call_count, 2)
        self.assertEqual([row["status"] for row in self.audit_rows(path)], ["sending", "unknown"])

    def test_dispatch_requires_receipt_for_the_requested_session(self):
        path = self.make_audit_path()
        self.fixture.send = deepcopy(RECEIPT)
        self.fixture.send["receipt"]["orcaSessionId"] = REMOTE_SESSION
        result = cc.dispatch(LOCAL_SESSION, "check", actor="owner", audit_path=path)
        self.assertEqual((result["status"], result["code"]), ("unknown", "invalid_response"))
        self.assertEqual(self.audit_rows(path)[-1]["status"], "unknown")

    def test_dispatch_refuses_when_audit_cannot_be_written(self):
        path = self.make_audit_path()
        target = path.parent.parent / "existing"
        target.write_text("untouched")
        path.parent.mkdir()
        path.symlink_to(target)
        result = cc.dispatch(LOCAL_SESSION, "check", actor="owner", audit_path=path)
        self.assertEqual(result["status"], "audit_error")
        self.assertEqual(result["audit_stage"], "open")
        self.assertEqual(result["audit_errno"], errno.ELOOP)
        self.assertEqual(target.read_text(), "untouched")
        self.assertEqual(self.run_command.call_count, 1)

    def test_audit_error_reports_mkdir_and_write_failures(self):
        path = self.make_audit_path()
        for target, operation, stage, reason in (
            (Path, "mkdir", "mkdir", errno.EACCES),
            (cc.os, "fsync", "write", errno.ENOSPC),
        ):
            with self.subTest(stage=stage), patch.object(target, operation, side_effect=OSError(reason, "fixture")):
                result = cc.dispatch(LOCAL_SESSION, "check", actor="guest", audit_path=path)
            self.assertEqual((result["status"], result["code"]), ("audit_error", "audit_write_failed"))
            self.assertEqual((result["audit_stage"], result["audit_errno"]), (stage, reason))
            self.assertIn(f"{stage}, errno={reason}", result["message"])
        self.run_command.assert_not_called()

    def test_post_send_audit_error_keeps_orca_receipt(self):
        path = self.make_audit_path()
        with patch.object(cc.os, "fsync", side_effect=[None, OSError(errno.EIO, "fixture")]):
            result = cc.dispatch(LOCAL_SESSION, "check", actor="owner", audit_path=path)
        self.assertEqual(result["receipt"], RECEIPT["receipt"])
        self.assertEqual((result["audit_stage"], result["audit_errno"]), ("write", errno.EIO))
        self.assertIn(f"write, errno={errno.EIO}", result["audit_error"])

    def test_concurrent_dispatch_audit_rows_are_independent(self):
        path = self.make_audit_path()
        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(
                pool.map(
                    lambda _: cc.dispatch(LOCAL_SESSION, "check", actor="guest", audit_path=path),
                    range(12),
                )
            )
        self.assertEqual(len(results), 12)
        for result in results:
            self.assertEqual((result["status"], result["code"]), ("refused", "owner_required"), result)
        rows = self.audit_rows(path)
        self.assertEqual(len(rows), 12)
        self.assertEqual(len({row["attempt_id"] for row in rows}), 12)
        self.run_command.assert_not_called()

    def test_cli_json_and_owner_default(self):
        stdout = StringIO()
        with redirect_stdout(stdout):
            self.assertEqual(cc.main(["sitrep", "--since", "2w", "--json"]), 0)
        self.assertEqual(json.loads(stdout.getvalue())["since"], "2w")
        path = self.make_audit_path()
        stdout = StringIO()
        with patch.object(cc, "BOT_HOME", path.parent.parent), redirect_stdout(stdout):
            self.assertEqual(cc.main(["dispatch", "--session", LOCAL_SESSION, "--text", "check", "--json"]), 1)
        self.assertEqual(json.loads(stdout.getvalue())["code"], "owner_required")
        self.assertEqual(self.audit_rows(path)[0]["status"], "refused")


if __name__ == "__main__":
    unittest.main()
