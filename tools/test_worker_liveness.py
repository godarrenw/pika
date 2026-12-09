"""Regression tests for reused worker liveness checks in health_watchdog.workers()."""

from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from subprocess import CompletedProcess, TimeoutExpired
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import health_watchdog as watchdog


class WorkerLivenessTests(unittest.TestCase):
    def test_workers_skip_stuck_alert_when_reused_worker_has_fresh_worktree_activity(self):
        now = 1796360000
        old_start = (now - 8000) * 1000
        items = [
            {
                "id": "reused-by-id",
                "dispatchId": "ctx_reused_1",
                "title": "PR review round 2",
                "agent": "antigravity",
                "state": "working",
                "startedAt": old_start,
            },
            {
                "id": "reused-by-title",
                "dispatchId": "ctx_opaque_2",
                "title": "Fix godarrenw/pika#28 progress card",
                "agent": "antigravity",
                "state": "working",
                "startedAt": old_start,
            },
            {
                "id": "reused-by-main-agent",
                "dispatchId": "ctx_reused_3",
                "title": "PR review round 3",
                "agent": "antigravity",
                "state": "working",
                "startedAt": old_start,
            },
            {
                "id": "actually-stuck",
                "dispatchId": "ctx_stuck_4",
                "title": "Stale worker",
                "agent": "antigravity",
                "state": "working",
                "startedAt": old_start,
            },
            {
                "id": "done-in-worktree",
                "dispatchId": "ctx_done_5",
                "title": "Finished session",
                "agent": "antigravity",
                "state": "working",
                "startedAt": old_start,
            },
        ]
        worktrees = [
            {
                "worktreeId": "folder:pika",
                "agents": [
                    {
                        "orcaSessionId": "ctx_reused_1",
                        "state": "working",
                        "agentType": "antigravity",
                        "updatedAt": (now - 60) * 1000,
                    },
                    {
                        "orcaSessionId": "session-uuid-2",
                        "state": "working",
                        "agentType": "antigravity",
                        "taskTitle": "Fix godarrenw/pika#28 progress card",
                        "updatedAt": (now - 120) * 1000,
                    },
                    {
                        "orcaSessionId": "ctx_reused_3",
                        "state": "working",
                        "agentType": "antigravity",
                        "mainAgent": {"state": "working", "stateStartedAt": (now - 300) * 1000},
                    },
                    {
                        "orcaSessionId": "ctx_stuck_4",
                        "state": "working",
                        "agentType": "antigravity",
                        "updatedAt": (now - 7500) * 1000,
                    },
                    {
                        "orcaSessionId": "ctx_done_5",
                        "state": "done",
                        "agentType": "antigravity",
                        "updatedAt": (now - 10) * 1000,
                    },
                ],
            }
        ]

        recorded_calls = []

        def fake_run(*args, timeout=watchdog.TIMEOUT, env=None):
            recorded_calls.append(args)
            if args[:5] == ("orca", "bot", "work", "list", "--bot"):
                return CompletedProcess(args, 0, stdout=json.dumps({"ok": True, "result": {"items": items}}), stderr="")
            if args[:3] == ("orca", "worktree", "ps"):
                return CompletedProcess(
                    args, 0, stdout=json.dumps({"ok": True, "result": {"worktrees": worktrees}}), stderr=""
                )
            raise AssertionError(f"unexpected run call: {args}")

        with patch.object(watchdog, "run", side_effect=fake_run):
            result = watchdog.workers(now=now)
        self.assertEqual(
            recorded_calls,
            [
                ("orca", "bot", "work", "list", "--bot", "pika", "--json", "--environment", "local"),
                ("orca", "worktree", "ps", "--json", "--environment", "local"),
            ],
        )
        self.assertEqual(result.status, "failed")
        self.assertEqual(
            [issue.signature for issue in result.issues],
            ["stuck:actually-stuck", "stuck:done-in-worktree"],
        )

    def test_workers_fallback_to_stuck_when_worktree_ps_unavailable(self):
        now = 1796360000
        items = [{"id": "old", "state": "working", "startedAt": (now - 8000) * 1000}]
        recorded_calls = []

        def fake_run(*args, timeout=watchdog.TIMEOUT, env=None):
            recorded_calls.append(args)
            if args[:5] == ("orca", "bot", "work", "list", "--bot"):
                return CompletedProcess(args, 0, stdout=json.dumps({"ok": True, "result": {"items": items}}), stderr="")
            if args[:3] == ("orca", "worktree", "ps"):
                raise TimeoutExpired(args, timeout)
            raise AssertionError(f"unexpected run call: {args}")

        with patch.object(watchdog, "run", side_effect=fake_run):
            result = watchdog.workers(now=now)
        self.assertEqual(
            recorded_calls,
            [
                ("orca", "bot", "work", "list", "--bot", "pika", "--json", "--environment", "local"),
                ("orca", "worktree", "ps", "--json", "--environment", "local"),
            ],
        )
        self.assertEqual(result.status, "failed")
        self.assertEqual([issue.signature for issue in result.issues], ["stuck:old"])

    def test_workers_ignore_non_list_agents_in_worktree_ps_and_preserve_stuck_alerts(self):
        now = 1796360000
        old_start = (now - 8000) * 1000
        items = [
            {"id": "old-a", "dispatchId": "ctx_a", "state": "working", "startedAt": old_start},
            {"id": "old-b", "dispatchId": "ctx_b", "state": "working", "startedAt": old_start},
        ]

        def fake_run(*args, timeout=watchdog.TIMEOUT, env=None):
            if args[:5] == ("orca", "bot", "work", "list", "--bot"):
                return CompletedProcess(args, 0, stdout=json.dumps({"ok": True, "result": {"items": items}}), stderr="")
            if args[:3] == ("orca", "worktree", "ps"):
                return CompletedProcess(
                    args,
                    0,
                    stdout=json.dumps(
                        {
                            "ok": True,
                            "result": {
                                "worktrees": [
                                    {"worktreeId": "bad", "agents": 1},
                                    {
                                        "worktreeId": "good",
                                        "agents": [
                                            {
                                                "orcaSessionId": "ctx_b",
                                                "state": "working",
                                                "updatedAt": (now - 30) * 1000,
                                            }
                                        ],
                                    },
                                ]
                            },
                        }
                    ),
                    stderr="",
                )
            raise AssertionError(f"unexpected run call: {args}")

        with patch.object(watchdog, "run", side_effect=fake_run):
            result = watchdog.workers(now=now)
        self.assertEqual(result.status, "failed")
        self.assertEqual([issue.signature for issue in result.issues], ["stuck:old-a"])

    def test_workers_accept_activity_recorded_during_worktree_ps_probe_without_unknown_time(self):
        t0 = 1796360000
        t_after_probe = t0 + 5
        old_start = (t0 - 8000) * 1000
        items = [
            {
                "id": "updated-during-probe",
                "dispatchId": "ctx_during",
                "state": "working",
                "startedAt": old_start,
            },
            {
                "id": "future-after-probe",
                "dispatchId": "ctx_future",
                "state": "working",
                "startedAt": old_start,
            },
        ]
        worktrees = [
            {
                "worktreeId": "folder:pika",
                "agents": [
                    {
                        "orcaSessionId": "ctx_during",
                        "state": "working",
                        "updatedAt": (t0 + 3) * 1000,
                    },
                    {
                        "orcaSessionId": "ctx_future",
                        "state": "working",
                        "updatedAt": (t_after_probe + 10) * 1000,
                    },
                ],
            }
        ]

        def fake_run(*args, timeout=watchdog.TIMEOUT, env=None):
            if args[:5] == ("orca", "bot", "work", "list", "--bot"):
                return CompletedProcess(args, 0, stdout=json.dumps({"ok": True, "result": {"items": items}}), stderr="")
            if args[:3] == ("orca", "worktree", "ps"):
                return CompletedProcess(
                    args, 0, stdout=json.dumps({"ok": True, "result": {"worktrees": worktrees}}), stderr=""
                )
            raise AssertionError(f"unexpected run call: {args}")

        with (
            patch.object(watchdog, "run", side_effect=fake_run),
            patch("worker_liveness.time.time", side_effect=[t0, t_after_probe]),
        ):
            result = watchdog.workers(now=None)
        self.assertEqual(result.status, "failed")
        self.assertEqual([issue.signature for issue in result.issues], ["stuck:future-after-probe"])
