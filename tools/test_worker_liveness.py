"""Regression tests for reused worker liveness checks in health_watchdog.workers()."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from subprocess import TimeoutExpired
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

        def fake_orca(*args, local=False, timeout=watchdog.ORCA_TIMEOUT):
            if args[:3] == ("bot", "work", "list"):
                return {"items": items}
            if args[:2] == ("worktree", "ps"):
                return {"worktrees": worktrees}
            raise AssertionError(f"unexpected orca call: {args}")

        with patch.object(watchdog, "orca", side_effect=fake_orca) as orca:
            result = watchdog.workers(now=now)
        self.assertEqual(orca.call_count, 2)
        self.assertEqual(result.status, "failed")
        self.assertEqual(
            [issue.signature for issue in result.issues],
            ["stuck:actually-stuck", "stuck:done-in-worktree"],
        )

    def test_workers_fallback_to_stuck_when_worktree_ps_unavailable(self):
        now = 1796360000
        items = [{"id": "old", "state": "working", "startedAt": (now - 8000) * 1000}]

        def fake_orca(*args, local=False, timeout=watchdog.ORCA_TIMEOUT):
            if args[:3] == ("bot", "work", "list"):
                return {"items": items}
            if args[:2] == ("worktree", "ps"):
                raise TimeoutExpired(args, timeout)
            raise AssertionError(f"unexpected orca call: {args}")

        with patch.object(watchdog, "orca", side_effect=fake_orca):
            result = watchdog.workers(now=now)
        self.assertEqual(result.status, "failed")
        self.assertEqual([issue.signature for issue in result.issues], ["stuck:old"])
