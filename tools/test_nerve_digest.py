"""Exercise both CLIs against scripted local sources and isolated state databases."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from datetime import date
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import daily_digest as digest
import event_watcher as nerve
import health_watchdog as health
import patrol_engine as patrol


class NerveTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for patcher in (
            patch.object(nerve, "BRIDGE_DB", self.root / "missing-bridge.sqlite"),
            patch.object(nerve.jev_client, "decide", return_value=None),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.db = self.root / "nerve_state.sqlite"
        self.patrol_db = self.root / "patrol_state.sqlite"
        self.recordings = self.root / "data/state.db"
        self.recordings.parent.mkdir()
        with closing(sqlite3.connect(self.recordings)) as db:
            db.executescript("""
                CREATE TABLE processed(sha, human_title, doc_id, classification, ts_completed,
                                       ts_started, stage, source);
                CREATE TABLE actions(id, sha, kind, status, title);
            """)
        self.add_recording("old")
        self.freshness = {"messages": 1_700_000_000, "minutes": 1_700_001_000, "pocket": None}
        self.catchup = {"window": {"end": 1_700_008_000}, "needs_attention": [], "groups": []}
        self.workers = []
        self.results = {"orca_runtime": health.Result("ok", "正常")}
        self.minutes = []
        self.brain_calls = Mock(side_effect=self.brain_request)
        self.orca_call = Mock(side_effect=lambda *a, **kw: {"items": self.workers})
        self.health_checks = Mock(side_effect=lambda *a, **kw: self.results)
        for module, name, value in (
            (patrol, "_brain_request", self.brain_calls),
            (patrol, "IDEASHELL_ROOT", self.root),
            (nerve.command_center, "_orca_json", self.orca_call),
            (health, "inspect_all", self.health_checks),
            (nerve.project_state, "due_reminders", Mock(return_value=[])),
        ):
            patcher = patch.object(module, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def add_recording(self, sha, *, title=None, classification=None, source="ideashell", stage="done"):
        with closing(sqlite3.connect(self.recordings)) as db, db:
            db.execute(
                "INSERT INTO processed VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (sha, title, "doc-id", classification, None, 1_700_001_000, stage, source),
            )

    def brain_request(self, path, timeout, payload=None):
        return {"/freshness": self.freshness, "/catch-up": self.catchup, "/search": {"hits": self.minutes}}[path]

    def scan(self, now=1_700_002_000, **kwargs):
        return nerve.scan(db_path=self.db, proposal_db=self.patrol_db, now=now, **kwargs)

    def test_steady_scan_rechecks_message_overlap_without_health_recheck_or_proposal(self):
        empty = {"events": [], "action_needed": False}
        self.assertEqual(self.scan(propose=True), empty)
        original_scan = nerve.scan
        with (
            patch.object(
                nerve,
                "scan",
                side_effect=lambda **kwargs: original_scan(
                    db_path=self.db,
                    proposal_db=self.patrol_db,
                    now=1_700_002_000,
                    **kwargs,
                ),
            ),
            redirect_stdout(io.StringIO()) as out,
        ):
            nerve.main(["scan", "--propose", "--json"])
        self.assertEqual(json.loads(out.getvalue()), empty)
        self.assertEqual(
            [call.args[0] for call in self.brain_calls.call_args_list],
            ["/freshness", "/catch-up", "/freshness", "/catch-up"],
        )
        self.health_checks.assert_called_once()
        self.assertFalse(self.patrol_db.exists())
        self.assertEqual(self.orca_call.call_args.args[:3], ("bot", "work", "list"))

    def test_watermark_advance_filters_and_deduplicates_with_proposal(self):
        self.scan()
        self.freshness["messages"] += 20
        teacher = {"sender": "示例同事", "text": "实验方案讨论一下", "ts": self.freshness["messages"]}
        task = {"sender": "同事", "text": "请你明天前提交结果", "ts": self.freshness["messages"]}
        self.catchup["needs_attention"] = [
            teacher,
            task,
            {"sender": "同事", "text": "吃饭了吗", "ts": teacher["ts"]},
            {"sender": "示例同事", "text": "旧消息", "ts": teacher["ts"] - 6 * 3600 - 31},
        ]
        self.catchup["groups"] = [{"kind": "messages", "chat_name": "组群", "items": [dict(task, sender="")]}]
        result = self.scan(propose=True)
        self.assertTrue(result["action_needed"])
        self.assertEqual(len(result["events"]), 2)
        self.assertEqual(result["events"][0]["reasons"], ["重要联系人"])
        self.assertIn("明确交办", result["events"][1]["reasons"])
        self.assertIn("截止日", result["events"][1]["reasons"])
        self.assertTrue(all(item["proposal_id"] for item in result["events"]))
        self.freshness["messages"] += 10
        self.assertFalse(self.scan(propose=True)["action_needed"])
        self.freshness["messages"] -= 50
        self.assertFalse(self.scan()["action_needed"])
        self.assertEqual(sum(call.args[0] == "/catch-up" for call in self.brain_calls.call_args_list), 4)
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM emitted_events").fetchone()[0], 2)
        with closing(patrol.open_db(self.patrol_db)) as db:
            self.assertEqual(len(patrol.list_proposals(db, "pending")), 2)

    def test_backfill_without_global_advance_and_same_text_across_chats(self):
        stamp = self.freshness["messages"]
        body = "请你明天前提交结果"
        original = {"text": body, "ts": stamp, "message_id": "m1", "url": "https://example.com/m1"}
        one = {"kind": "messages", "chat_name": "实验群", "chat_id": "oc_lab", "items": [original]}
        self.catchup["groups"] = [one]
        self.assertFalse(self.scan()["action_needed"])
        identical = dict(original)
        older = {"text": body, "ts": stamp - 60, "url": "https://example.com/m2"}
        self.catchup["groups"].append(
            {"kind": "messages", "chat_id": "oc_other", "chat_name": "另一个群", "items": [identical, older]}
        )
        self.catchup["needs_attention"] = [dict(older, sender="示例同事", chat_name="另一个群")]
        observed = self.scan()["events"]
        self.assertEqual(len(observed), 2)
        self.assertEqual(len({event["fingerprint"] for event in observed}), 2)
        self.assertIn("重要联系人", observed[0]["reasons"])
        self.assertEqual(self.brain_calls.call_args.args[2], {"since": "1699978400", "include_summary": False})
        self.assertFalse(self.scan()["action_needed"])

    def test_readonly_scan_keeps_state_and_proposals_untouched(self):
        self.scan(readonly=True, heal=True, propose=True)
        self.assertFalse(self.db.exists())
        self.health_checks.assert_called_once_with(health.ROOT, heal=False)
        self.scan()
        before = self.db.read_bytes()
        self.workers = [{"id": "new-failure", "state": "failed"}]
        original_scan = nerve.scan
        with (
            patch.object(
                nerve,
                "scan",
                side_effect=lambda **kwargs: original_scan(
                    db_path=self.db,
                    proposal_db=self.patrol_db,
                    **kwargs,
                ),
            ),
            redirect_stdout(io.StringIO()) as out,
        ):
            nerve.main(["scan", "--readonly", "--propose", "--json"])
        preview = json.loads(out.getvalue())["events"]
        self.assertEqual([item["kind"] for item in preview], ["worker_failed"])
        self.assertEqual(self.db.read_bytes(), before)
        self.assertFalse(self.patrol_db.exists())
        self.assertEqual(self.scan(now=1_700_003_000)["events"], preview)
        self.assertFalse(self.scan(now=1_700_004_000)["action_needed"])

    def test_overlap_does_not_crowd_out_recent_messages_in_busy_chat(self):
        self.scan()
        previous = self.freshness["messages"]
        self.freshness["messages"] += 60
        group = {"kind": "messages", "chat_id": "oc_busy", "count": 51}
        old = {"text": "收到", "ts": previous - 100}
        fresh = {"text": "请你提交", "ts": previous + 60, "message_id": "fresh"}

        def brain_request(path, timeout, payload=None):
            if path == "/catch-up":
                items = [fresh] if payload["since"] == str(previous + 1) else [old] * 50
                return {**self.catchup, "groups": [dict(group, items=items)]}
            return self.brain_request(path, timeout, payload)

        self.brain_calls.side_effect = brain_request
        observed = self.scan()["events"]
        self.assertEqual([item["summary"] for item in observed], ["请你提交"])
        self.assertEqual(self.brain_calls.call_args.args[2], {"since": str(previous + 1), "include_summary": False})

    def test_failed_catchup_retries_same_watermark_and_other_source_commits(self):
        self.scan()
        self.freshness["messages"] += 30
        self.catchup["needs_attention"] = [
            {"sender": "示例同事", "text": "实验进展", "ts": self.freshness["messages"]},
        ]
        self.workers = [{"id": "worker-failed", "state": "failed"}]

        def offline_catchup(path, *args):
            if path == "/catch-up":
                raise TimeoutError
            return self.brain_request(path, *args)

        self.brain_calls.side_effect = offline_catchup
        degraded = self.scan()
        self.assertEqual(degraded["errors"], {"lark_brain_freshness": "TimeoutError"})
        self.assertEqual([item["kind"] for item in degraded["events"]], ["worker_failed"])
        self.brain_calls.side_effect = self.brain_request
        self.assertEqual([item["kind"] for item in self.scan()["events"]], ["lark_update"])

    def test_minutes_lookup_and_pocket_watermark(self):
        self.scan()
        self.freshness["minutes"] += 30
        self.freshness["pocket"] = 1_700_002_030
        self.minutes = [
            {"title": "示例同事组会", "text": "讨论事项", "obj_id": "minute-1", "ts": self.freshness["minutes"]}
        ]
        self.catchup["groups"] = [
            {
                "kind": "pocket",
                "items": [
                    {"text": "周五前提交书面意见", "id": "pocket-1", "ts": self.freshness["pocket"]},
                ],
            }
        ]
        self.assertCountEqual([item["channel"] for item in self.scan()["events"]], ["minutes", "pocket"])
        self.assertEqual(self.brain_calls.call_args.args[2]["query"].split()[0], "type:minutes")
        self.freshness["pocket"] += 20
        self.assertFalse(self.scan()["action_needed"])

    def test_worker_transitions_survive_temporarily_missing_row(self):
        self.workers = [{"id": "a", "state": "working"}, {"id": "old", "state": "failed"}]
        self.assertFalse(self.scan()["action_needed"])
        self.workers = []
        self.assertFalse(self.scan()["action_needed"])
        self.workers = [
            {"id": "a", "state": "finished"},
            {"id": "b", "state": "failed"},
            {"id": "already-done", "state": "finished"},
            {"id": "old", "state": "failed"},
        ]
        observed = self.scan()["events"]
        self.assertEqual(
            [(item["kind"], item["worker_id"]) for item in observed], [("worker_finished", "a"), ("worker_failed", "b")]
        )
        self.assertFalse(self.scan()["action_needed"])
        self.workers = [{"id": "b", "state": "working"}]
        self.scan()
        self.workers[0]["state"] = "failed"
        self.assertNotEqual(self.scan()["events"][0]["fingerprint"], observed[1]["fingerprint"])

    def test_worker_first_seen_finished_uses_last_successful_scan(self):
        start = 1_700_002_000
        self.workers = [{"id": "baseline", "state": "finished", "finishedAt": start * 1000}]
        self.assertFalse(self.scan(start)["action_needed"])
        self.assertFalse(self.scan(start + 10)["action_needed"])
        self.orca_call.side_effect = TimeoutError
        self.assertEqual(self.scan(start + 20)["errors"]["orca_workers"], "TimeoutError")
        self.orca_call.side_effect = lambda *args, **kwargs: {"items": self.workers}
        self.workers += [
            {"id": "old", "state": "finished", "finishedAt": (start + 9) * 1000},
            {"id": "same-time", "state": "finished", "finishedAt": (start + 10) * 1000},
            {"id": "new", "state": "finished", "completedAt": (start + 11) * 1000},
        ]
        observed = self.scan(start + 30)["events"]
        self.assertEqual([(item["kind"], item["worker_id"]) for item in observed], [("worker_finished", "new")])
        self.assertFalse(self.scan(start + 31)["action_needed"])

    def test_new_archived_recordings_and_candidate_actions(self):
        self.add_recording("transition", stage="classified", title="归档录音")
        self.scan()
        actions = [
            {"kind": kind, "title": f"{kind} {index}", "intent": "待核对"}
            for kind, count in (("research", 6), ("workspace", 9))
            for index in range(count)
        ]
        self.add_recording(
            "new",
            classification=json.dumps(
                {
                    "title": "归档妙记",
                    "project_hint": {"project_id": "test"},
                    "summary_polished": "长" * 200,
                    "topics": [None, {"actionable_followups": [False, *actions]}],
                }
            ),
        )
        self.add_recording("malformed", classification="{", title="解析失败")
        self.add_recording("pocket", source="pocket")
        self.add_recording("pending", stage="transcribed")
        with closing(sqlite3.connect(self.recordings)) as db, db:
            db.execute("UPDATE processed SET stage='archived' WHERE sha='transition'")
            db.executemany(
                "INSERT INTO actions VALUES (?, 'new', 'track', ?, ?)",
                [(1, "done", "已完成"), *[(n, "nagged", f"打开 {n}") for n in range(2, 12)]],
            )
        original = self.recordings.read_bytes()
        recordings = self.scan()["events"]
        by_sha = {item["sha"]: item for item in recordings}
        self.assertEqual(set(by_sha), {"malformed", "new", "transition"})
        self.assertEqual({item["kind"] for item in recordings}, {"new_recording"})
        self.assertEqual(by_sha["transition"]["title"], "归档录音")
        self.assertEqual(by_sha["malformed"]["candidate_actions"], [])
        item = by_sha["new"]
        self.assertEqual((item["title"], item["project_hint"], item["doc_id"]), ("归档妙记", "test", "doc-id"))
        self.assertEqual(len(item["summary_polished"]), 180)
        self.assertEqual(len(item["candidate_research"]), 5)
        self.assertEqual(item["candidate_research"][0], {"title": "research 0", "intent": "待核对"})
        self.assertEqual([a["kind"] for a in item["candidate_actions"]], ["workspace"] * 8 + ["track"] * 8)
        self.assertEqual(item["candidate_actions"][8]["title"], "打开 2")
        self.assertEqual(self.recordings.read_bytes(), original)
        self.assertFalse(self.scan()["action_needed"])

    def test_cold_start_is_silent_then_queues_new_events_for_retry_even_after_other_scan(self):
        base = 1_700_002_000
        old = {"sender": "示例同事", "text": "旧消息", "ts": base - 10}
        self.catchup["needs_attention"] = [old]
        self.workers = [{"id": "old-failure", "state": "failed"}]
        self.results["orca_runtime"] = health.Result("failed", "", [health.Issue("old", "旧故障")])
        with self.assertRaises(RuntimeError):
            self.scan(base, for_dispatch=True)
        baseline = self.scan(base, init_only=True)
        self.assertCountEqual(baseline["initialized_sources"], nerve.SOURCES)
        self.assertEqual(baseline["events"], [])
        self.assertFalse(self.scan(base + 10, for_dispatch=True)["events"])
        self.catchup["needs_attention"].append(dict(old, text="新消息", ts=base + 11))
        self.freshness["messages"] = base + 11
        new = self.scan(base + 12)["events"]
        self.assertEqual([item["summary"] for item in new], ["示例同事 · 新消息"])
        self.assertEqual(self.scan(base + 13, for_dispatch=True)["events"], new)
        self.assertEqual(self.scan(base + 14, for_dispatch=True)["events"], new)

    def test_incomplete_initialization_keeps_dispatch_disarmed(self):
        self.orca_call.side_effect = TimeoutError
        self.assertEqual(self.scan(init_only=True)["errors"], {"orca_workers": "TimeoutError"})
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM watermarks").fetchone()[0], 0)
        with self.assertRaises(RuntimeError):
            self.scan(for_dispatch=True)

    def test_health_new_fault_recovery_and_four_hour_cooldown(self):
        start = 1_700_002_000
        issue = health.Issue("runtime_down", "Orca 未运行")
        failed = health.Result("failed", "异常", [issue])
        self.results["orca_runtime"] = failed
        self.assertEqual(self.scan(start, heal=True)["events"][0]["kind"], "health_failure")
        self.health_checks.assert_called_once_with(health.ROOT, heal=True)
        self.assertFalse(self.scan(start + 301, heal=True)["action_needed"])
        self.results["orca_runtime"] = health.Result("ok", "正常")
        self.assertEqual(self.scan(start + 602, heal=True)["events"][0]["kind"], "health_recovery")
        self.results["orca_runtime"] = failed
        self.assertFalse(self.scan(start + 903, heal=True)["action_needed"])
        expired = start + health.COOLDOWN + 1
        self.assertEqual(self.scan(expired, heal=True)["events"][0]["kind"], "health_failure")
        self.assertFalse(self.scan(expired + health.COOLDOWN, heal=True)["action_needed"])


class DigestTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for patcher in (
            patch.object(nerve, "BRIDGE_DB", self.root / "missing-bridge.sqlite"),
            patch.object(nerve.jev_client, "decide", return_value=None),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.today = date(2026, 12, 4)
        self.send_db = self.root / "digest_state.sqlite"
        self.snapshot = {"date": self.today.isoformat(), "health": {"checked": True}}
        self.runner = Mock(return_value={"ok": True, "data": {"message_id": "om_digest"}})

    def test_help_skips_runtime_imports(self):
        for args in (["--help"], ["send", "--help"], ["generate", "--help"]):
            with self.subTest(args=args):
                result = subprocess.run(
                    [sys.executable, "-B", "-X", "importtime", digest.__file__, *args],
                    cwd=self.root,
                    capture_output=True,
                    text=True,
                    check=True,
                )
                self.assertIn("usage:", result.stdout)
                imports = {line.rpartition("|")[2].strip() for line in result.stderr.splitlines()}
                self.assertFalse(
                    imports
                    & {
                        "approval_cards",
                        "patrol_engine",
                        "project_state",
                        "health_watchdog",
                        "command_center",
                        "concurrent.futures",
                        "feishu_card",
                    }
                )

    def test_large_pending_queue_uses_digest_index_for_top_three(self):
        path = self.root / "patrol.sqlite"
        with closing(patrol.open_db(path)) as db:
            with db:
                db.executemany(
                    """INSERT INTO proposals(proposal_id, status, urgency, created_at)
                    VALUES (?, ?, ?, ?)""",
                    (
                        (f"p{i:05}", "dismissed" if i % 3 == 0 else "pending", "normal" if i % 7 else "high", i // 100)
                        for i in range(10000)
                    ),
                )
            plan = db.execute("EXPLAIN QUERY PLAN " + digest.PENDING_PROPOSALS_SQL, (3,)).fetchall()
            self.assertTrue(any("proposals_pending_digest" in row[3] for row in plan), plan)
            self.assertFalse(any("TEMP B-TREE" in row[3] for row in plan), plan)
        self.assertEqual([p["proposal_id"] for p in digest._pending(path)], ["p00007", "p00014", "p00028"])

    def test_both_card_slots_bound_markdown_and_put_decisions_first(self):
        long = "<&[实验]_" * 300
        snapshot = {
            **self.snapshot,
            "needs_you": [{"title": name + long, "kind": "提案", "detail": long} for name in ("甲", "乙", "丙", "丁")],
            "projects_and_sessions": {
                "projects": [{"title": long, "days_left": -2, "blocker": long}] * 8,
                "sessions": [{"workspace": long, "status": "working", "last_said": long}] * 10,
            },
            "health": {"issues": ["不可达" + long]},
        }
        for slot, label in (("morning", "早间"), ("evening", "晚间")):
            with self.subTest(slot=slot):
                card = digest.build_digest_card(snapshot, slot=slot)
                self.assertEqual(card["schema"], "2.0")
                self.assertEqual(card["config"], {"update_multi": True, "width_mode": "compact"})
                title = card["header"]["title"]["content"]
                self.assertIn(label, title)
                self.assertLessEqual(len(title), 16)
                subtitle = card["header"]["subtitle"]["content"]
                self.assertEqual(subtitle, self.today.isoformat())
                (body,) = card["body"]["elements"]
                self.assertEqual(body["tag"], "markdown")
                markdown = body["content"]
                self.assertTrue(markdown.startswith("**需要你决定**"))
                self.assertLessEqual(len(title + subtitle + markdown), 900)
                self.assertIn("逾期 2 天", markdown)
                self.assertIn("基础设施** · 不可达", markdown)
                self.assertNotIn("丁", markdown)
        healthy = digest.build_digest_card(self.snapshot)["body"]["elements"][0]["content"]
        self.assertIn("**基础设施** · 正常", healthy)

    def test_collects_orca_and_pending_and_skips_bad_project(self):
        project_dir = self.root / "projects"
        project_dir.mkdir()
        (project_dir / "bad.json").write_text("{", encoding="utf-8")
        (project_dir / "good.json").write_text(
            json.dumps(
                {
                    "id": "good",
                    "name": "实验",
                    "status": "waiting",
                    "deadline": "2026-12-07",
                    "owner": None,
                    "stakeholders": [],
                    "workspace_paths": [],
                    "milestones": [],
                    "artifacts": [],
                    "blockers": ["等样件"],
                    "next_action": None,
                    "updated_at": "2026-12-04T10:00:00+08:00",
                }
            ),
            encoding="utf-8",
        )
        db_path = self.root / "patrol.sqlite"
        with closing(patrol.open_db(db_path)) as db:
            for title in ("待拍板", "已处理"):
                proposal = patrol.register_proposal(
                    db, title=title, draft_text="草稿", target_kind="feishu_dm", target_id=patrol.OWNER_ID
                )
            patrol.mark_proposal_status(db, proposal["proposal_id"], "executed")
        sitrep = {
            "items": [{"title": f"决定 {i}", "status": "needs_you"} for i in range(5)],
            "workspaces": [{"workspace": "在做实验"}],
            "sessions": [{"workspace": "在做实验", "status": "working", "last_said": "样件已寄出"}],
            "errors": {},
        }
        with (
            patch.object(digest.command_center, "collect_sitrep", return_value=sitrep),
            patch.object(
                digest.health_watchdog, "inspect_all", return_value={"bridge": health.Result("ok", "正常")}
            ) as checks,
        ):
            snapshot = digest.collect_snapshot(today=self.today, project_dir=project_dir, patrol_db=db_path)
        checks.assert_called_once_with(health.ROOT, heal=False)
        self.assertEqual([row["title"] for row in snapshot["needs_you"]], ["决定 0", "决定 1", "待拍板"])
        body = digest.build_digest_card(snapshot)["body"]["elements"][0]["content"]
        self.assertIn("实验 · 剩 3 天 · 等样件", body)
        self.assertIn("样件已寄出", body)
        self.assertIn("部分项目记录暂未读到", body)

    def send(self, snapshot=None, **kwargs):
        return digest.send_digest(
            snapshot or self.snapshot, today=self.today, state_db=self.send_db, lark_runner=self.runner, **kwargs
        )

    def test_cli_dry_run_does_not_send_or_reserve(self):
        with (
            patch.object(digest, "collect_snapshot", return_value=self.snapshot),
            patch.object(digest, "_send_db") as connect,
            patch.object(digest.approval_cards, "_default_lark_runner") as send,
            redirect_stdout(io.StringIO()) as out,
        ):
            digest.main(["send", "--slot", "evening", "--dry-run"])
        preview = json.loads(out.getvalue())
        send.assert_not_called()
        connect.assert_not_called()
        self.assertEqual(preview["status"], "dry_run")
        self.assertEqual(preview["recipient"], patrol.OWNER_ID)
        self.assertEqual(preview["card"]["schema"], "2.0")

    def test_idempotency_is_per_date_and_slot_and_only_sends_to_owner(self):
        first = self.send()
        duplicate = self.send(snapshot={**self.snapshot, "needs_you": [{"title": "变更"}]})
        evening = self.send(slot="evening")
        self.assertEqual(first["status"], "sent")
        self.assertEqual(duplicate["status"], "already_sent")
        self.assertEqual(duplicate["message_id"], first["message_id"])
        self.assertEqual(duplicate["idempotency_key"], first["idempotency_key"])
        self.assertNotEqual(first["idempotency_key"], evening["idempotency_key"])
        self.assertNotEqual(first["idempotency_key"], digest.digest_key(date(2026, 12, 5), "morning"))
        self.assertEqual(self.runner.call_count, 2)
        for call in self.runner.call_args_list:
            (argv,) = call.args
            self.assertEqual(argv[:4], ["im", "+messages-send", "--user-id", patrol.OWNER_ID])
            self.assertEqual(argv[argv.index("--msg-type") + 1], "interactive")

    def test_retry_uses_reserved_content_and_key(self):
        self.runner.side_effect = [TimeoutError, {"ok": True, "data": {"message_id": "om_retry"}}]
        with self.assertRaises(TimeoutError):
            self.send()
        receipt = self.send(snapshot={**self.snapshot, "needs_you": [{"title": "新待办"}]})
        self.assertEqual(receipt["message_id"], "om_retry")
        self.assertEqual(self.runner.call_args_list[0], self.runner.call_args_list[1])

    def test_parallel_sends_share_one_delivery(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            requests = [pool.submit(self.send) for _ in range(2)]
            self.assertCountEqual([request.result()["status"] for request in requests], ["sent", "already_sent"])
        self.runner.assert_called_once()


if __name__ == "__main__":
    unittest.main()
