import io
import json
from contextlib import ExitStack, redirect_stdout
from pathlib import Path
import shlex
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

if __package__:
    from . import run_patrol_cycle as cycle
else:
    import run_patrol_cycle as cycle


class CycleTests(unittest.TestCase):
    def setUp(self):
        resources = ExitStack()
        self.addCleanup(resources.close)
        root = Path(resources.enter_context(TemporaryDirectory()))
        self.sentinel_path = root / "nerve.sqlite"
        sentinel = cycle.event_watcher
        resources.enter_context(patch.object(sentinel, "DEFAULT_DB", self.sentinel_path))
        self.scan = resources.enter_context(patch.object(sentinel, "scan", side_effect=AssertionError))
        self.item = sentinel.event("orca_workers", "worker_finished", "w1", "执行者完成工作")
        with cycle.closing(sentinel.open_db(self.sentinel_path)) as db:
            sentinel._commit(db, "lark_brain_freshness", None, {"messages": 123}, [], 123, None)
            sentinel._commit(db, "orca_workers", None, {}, [self.item], 123, None)
        resources.enter_context(patch.object(cycle.health_watchdog, "ROOT", root))
        self.health = resources.enter_context(
            patch.object(
                cycle.health_watchdog,
                "inspect_all",
                return_value={"bridge": cycle.health_watchdog.Result("ok", "链路正常")},
            )
        )
        open_db = cycle.patrol_engine.open_db
        self.db_path = root / cycle.patrol_engine.DEFAULT_DB.name
        resources.enter_context(
            patch.object(
                cycle.patrol_engine,
                "open_db",
                side_effect=lambda path=None: open_db(path or self.db_path),
            )
        )
        self.collect = resources.enter_context(
            patch.object(
                cycle.patrol_engine,
                "collect_signals",
                side_effect=self.mock_signals,
            )
        )
        self.orca = resources.enter_context(
            patch.object(cycle.command_center, "_orca_json", side_effect=self.mock_orca)
        )
        self.events = resources.enter_context(patch.object(cycle, "event_signals", wraps=cycle.event_signals))
        self.projects = resources.enter_context(
            patch.object(
                cycle.project_state,
                "list_projects",
                return_value=[
                    {
                        "id": "test-lab",
                        "name": "Test Lab",
                        "status": "active",
                        "deadline": None,
                        "next_action": "核对进度",
                        "blockers": [],
                    }
                ],
            )
        )
        self.match = resources.enter_context(
            patch.object(
                cycle.playbooks,
                "match_playbooks",
                return_value=[
                    {
                        "id": "sample-cluster-guide",
                        "title": "集群运维",
                        "audience": "Pika 内部",
                        "content": "# 运维\n先查队列\n## 修订沉淀\n不进摘要的内容",
                    }
                ],
            )
        )
        self.usage_ledger = resources.enter_context(
            patch.object(
                cycle,
                "usage_ledger_signals",
                return_value={
                    "status": "ok",
                    "inserted_events": 0,
                    "today": {"calls": 12, "cost_usd": 1.25},
                    "latest_quota": {
                        "buckets": {"gemini-5h": {"remaining_pct": 95.0}, "gemini-weekly": {"remaining_pct": 90.0}}
                    },
                },
            )
        )

    @staticmethod
    def mock_signals(db, *, timeout):
        proposal = cycle.patrol_engine.register_proposal(
            db,
            source="ideashell_recall",
            title="会后待办 · Test HPC",
            summary="录音依据",
            draft_text="查 Slurm 队列",
            target_kind="feishu_dm",
            target_id="ou_test",
        )
        return {
            "status": "ok",
            "new_proposal_ids": [proposal["proposal_id"]],
            "sources": {
                "lark_brain_freshness": {"status": "ok", "data": {"newest": 123}},
                "lark_brain_catch_up": {
                    "status": "ok",
                    "last_seen": "123",
                    "changed": True,
                    "data": {"needs_attention": [{"text": "待跟进消息"}]},
                },
                "ideashell_recall": {"status": "ok", "data": [{"text": "查 Slurm 队列"}]},
                "orca_items": {
                    "status": "ok",
                    "data": [
                        {"number": 1, "title": "待定工作", "status": "needs_you"},
                        {"number": 2, "title": "完成工作", "status": "done"},
                        {"number": 3, "title": "取消工作", "status": "canceled"},
                    ],
                },
                "orca_work": {"status": "ok", "data": [{"id": "w1", "state": "working"}]},
            },
        }

    @staticmethod
    def mock_orca(*args, timeout):
        if args[:2] == ("worktree", "ps"):
            return {
                "worktrees": [
                    {"path": str(path), "agents": [{"state": "working", "prompt": "内部原始对话"}]}
                    for path in (cycle.CODE_ROOT / "project", cycle.CODE_ROOT.with_name("another-root") / "project")
                ]
            }
        return {"items": [{"number": 4, "title": "备用查询事项", "status": "working"}]}

    def test_aggregates_four_steps_and_limits_orca_query(self):
        report = cycle.run_cycle()
        self.assertEqual(report["status"], "ok")
        self.health.assert_called_once_with(cycle.health_watchdog.ROOT, heal=True)
        self.assertEqual(report["health"]["checks"]["bridge"]["summary"], "链路正常")
        sources = report["signals"]["sources"]
        self.assertEqual(sources["lark_brain_freshness"]["freshness"], {"newest": 123})
        self.assertEqual(sources["lark_brain_catch_up"]["records"], 1)
        self.assertEqual(sources["orca_work"]["workers"][0]["id"], "w1")
        (proposal,) = report["signals"]["new_proposals"]
        self.assertEqual(proposal["excerpt"], "查 Slurm 队列")
        self.assertEqual(report["signals"]["new_proposal_ids"], [proposal["proposal_id"]])
        (window,) = report["sitrep"]["windows"]
        self.assertEqual(window["path"], str(cycle.CODE_ROOT / "project"))
        self.assertEqual(report["sitrep"]["item_count"], 1)
        self.assertEqual(report["sitrep"]["items"][0]["number"], 1)
        self.orca.assert_called_once_with(
            "worktree",
            "ps",
            "--since",
            "7d",
            "--environment",
            "local",
            timeout=cycle.QUICK_TIMEOUT,
        )
        self.assertIn("Test HPC", self.match.call_args.args[0])
        self.assertEqual(report["playbooks"]["matches"][0]["summary"], "# 运维 先查队列")
        self.scan.assert_not_called()
        self.assertEqual(report["events"]["events"], [self.item])
        self.assertEqual(report["events"]["freshness"], {"messages": 123, "updated_at": 123})
        self.assertEqual(report["projects"]["active"][0]["next_action"], "核对进度")

    def test_single_module_failure_leaves_other_sections_available(self):
        for label, probe in (
            ("health", self.health),
            ("signals", self.collect),
            ("sitrep", self.orca),
            ("playbooks", self.match),
            ("projects", self.projects),
            ("events", self.events),
        ):
            with self.subTest(section=label):
                original = probe.side_effect
                try:
                    probe.side_effect = TimeoutError("private raw detail")
                    report = cycle.run_cycle()
                finally:
                    probe.side_effect = original
                self.assertEqual(report["status"], "degraded")
                for section in ("health", "signals", "sitrep", "playbooks", "projects", "events"):
                    self.assertEqual(report[section]["status"], "degraded" if section == label else "ok")
                self.assertNotIn("private raw detail", json.dumps(report))
                if label == "sitrep":
                    self.assertEqual(report["sitrep"]["item_count"], 1)
                if label == "signals":
                    self.assertEqual(report["sitrep"]["items"][0]["number"], 4)

    def test_cursor_survives_reopen_and_skips_individual_bad_events(self):
        self.assertEqual(cycle.event_signals()["events"], [self.item])
        self.assertEqual(cycle.event_signals()["events"], [])
        with cycle.closing(cycle.event_watcher.open_db(self.sentinel_path)) as db, db:
            db.execute("INSERT INTO sentinel_event_feed(fingerprint, payload) VALUES('broken', '{')")
            following = cycle.event_watcher.event(
                "orca_workers", "worker_failed", "w2", "失败", dispatch_id="dispatch:w2"
            )
            db.execute(
                "INSERT INTO sentinel_event_feed(fingerprint, payload) VALUES(?, ?)",
                (following["fingerprint"], json.dumps(following)),
            )
        page = cycle.event_signals()
        self.assertEqual(page["status"], "degraded")
        self.assertEqual(page["errors"], {"invalid_events": 1})
        self.assertEqual(page["events"], [{**following, "source_key": "worker:w2"}])
        self.assertFalse(cycle.event_signals()["action_needed"])
        self.scan.assert_not_called()

    def test_degraded_source_keeps_other_sources(self):
        def one_failed(db, *, timeout):
            result = self.mock_signals(db, timeout=timeout)
            result["status"] = "degraded"
            result["sources"]["orca_items"] = {"status": "degraded", "error": "TimeoutError"}
            return result

        self.collect.side_effect = one_failed
        report = cycle.run_cycle()
        self.assertEqual(report["signals"]["status"], "degraded")
        self.assertEqual(report["signals"]["sources"]["ideashell_recall"]["records"], 1)
        self.assertEqual(report["sitrep"]["items"][0]["number"], 4)

    def test_fault_stays_pending_until_delivery_ack_and_returning_fault_alerts(self):
        result = self.health.return_value
        fault = cycle.health_watchdog.problem("failed", "exited", "监听已退出。", "launchctl print demo")
        result["bridge"] = fault
        first = cycle.run_cycle()
        self.assertEqual(first["health"]["alert_text"], "- 监听已退出。 排查命令 `launchctl print demo`")
        health = first["health"]
        (pending,) = health["pending_alerts"]
        self.assertEqual(pending["signature"], "exited")
        self.assertEqual(cycle.run_cycle()["health"]["alert_text"], health["alert_text"])
        self.assertIn(health["ack_command"], cycle.render_text(first))
        with redirect_stdout(io.StringIO()) as out:
            cycle.health_watchdog.main(shlex.split(health["ack_command"])[2:])
        self.assertIn("已确认 1 条告警", out.getvalue())
        self.assertEqual(cycle.run_cycle()["health"]["pending_alerts"], [])
        result["bridge"] = cycle.health_watchdog.Result("healed", "已验证恢复")
        healed = cycle.run_cycle()
        self.assertEqual(healed["health"]["checks"]["bridge"]["status"], "healed")
        self.assertEqual(healed["health"]["alert_text"], "")
        self.assertNotIn("新故障", cycle.render_text(healed))
        result["bridge"] = fault
        self.assertEqual(cycle.run_cycle()["health"]["alert_text"], first["health"]["alert_text"])

    def test_lists_due_snoozed_ids_separately_even_when_collection_fails(self):
        patrol = cycle.patrol_engine
        now = int(time.time())
        with cycle.closing(patrol.open_db()) as db, db:
            due, later, pending = [
                patrol.register_proposal(
                    db, title=title, draft_text="讨论", target_kind="feishu_dm", target_id=patrol.OWNER_ID
                )["proposal_id"]
                for title in ("到期", "未到期", "待处理")
            ]
            db.executemany(
                "UPDATE proposals SET status='snoozed', snooze_until=? WHERE proposal_id=?",
                [(now, due), (now + 3600, later)],
            )
        self.collect.side_effect = TimeoutError
        with patch.object(cycle.time, "time", return_value=now):
            report = cycle.run_cycle()
        self.assertEqual(report["signals"]["due_snoozed_proposal_ids"], [due])
        rendered = cycle.render_text(report)
        self.assertIn(due, rendered)
        self.assertNotIn(later, rendered)
        self.assertNotIn(pending, rendered)

    def test_alert_state_failure_preserves_checks(self):
        with patch.object(cycle.health_watchdog.AlertState, "update", side_effect=OSError):
            report = cycle.run_cycle()
        self.assertEqual(report["health"]["alert_error"], "OSError")
        self.assertEqual(report["health"]["checks"]["bridge"]["status"], "ok")
        self.assertEqual(report["signals"]["status"], "ok")

    def test_cli_outputs_one_json_line_or_chinese_report(self):
        output = io.StringIO()
        with redirect_stdout(output):
            cycle.main(["--json", "--no-heal"])
        raw = output.getvalue()
        self.assertEqual(len(raw.splitlines()), 1)
        self.assertEqual(json.loads(raw)["status"], "ok")
        self.assertNotIn("内部原始对话", raw)
        self.health.assert_called_once_with(cycle.health_watchdog.ROOT, heal=False)
        output = io.StringIO()
        with redirect_stdout(output):
            cycle.main(["--heal"])
        self.assertIn("Pika 巡查 · 完成", output.getvalue())
        self.assertIn("战情 · 活跃窗口 1 · 在途事项 1", output.getvalue())
        self.assertEqual(self.health.call_args.kwargs, {"heal": True})


if __name__ == "__main__":
    unittest.main()
