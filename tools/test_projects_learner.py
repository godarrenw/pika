from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from datetime import date, datetime
from functools import partial
from io import StringIO
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import (
        daily_digest as digest,
        experience_learner as learner,
        playbooks,
        project_state as projects,
        run_patrol_cycle as cycle,
    )
else:
    import daily_digest as digest
    import experience_learner as learner
    import playbooks
    import project_state as projects
    import run_patrol_cycle as cycle


class ScratchTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def cli(self, module, *args):
        return subprocess.run(
            [sys.executable, "-B", str(Path(module.__file__).resolve()), "--root", str(self.root), *args],
            capture_output=True,
            text=True,
            check=False,
        )


class ProjectTest(ScratchTest):
    def create_project(self, **fields):
        return projects.create_project("fixture", "内部项目", status="active", root=self.root, **fields)

    def test_create_read_update_delete(self):
        self.assertEqual(projects.list_projects(self.root), [])
        original = self.create_project(
            deadline="2026-12-18", milestones=[dict(title="提交", status="waiting", due=None)]
        )
        self.assertEqual(set(original), set(projects.FIELDS))
        self.assertEqual(projects.show_project("fixture", root=self.root), original)
        self.assertEqual(projects.list_projects(self.root), [original])
        with self.assertRaises(FileExistsError):
            self.create_project()

        updated = projects.update_project(
            "fixture",
            status="blocked",
            next_action="核对签字",
            add_blocker=["缺签字", "缺签字"],
            add_artifact="申请书=/work/team/grant/draft.pdf",
            root=self.root,
        )
        self.assertEqual(updated["status"], "blocked")
        self.assertEqual(updated["next_action"], "核对签字")
        self.assertEqual(updated["blockers"], ["缺签字"])
        self.assertEqual(updated["artifacts"][0]["path_or_url"], "/work/team/grant/draft.pdf")
        datetime.fromisoformat(updated["artifacts"][0]["updated_at"])
        revised = projects.update_project(
            "fixture",
            next_action=None,
            clear_blocker="缺签字",
            add_artifact="申请书=https://example.org/view?version=2",
            root=self.root,
        )
        self.assertIsNone(revised["next_action"])
        self.assertEqual(revised["blockers"], [])
        self.assertEqual(len(revised["artifacts"]), 1)
        self.assertTrue(revised["artifacts"][0]["path_or_url"].endswith("version=2"))
        self.assertEqual(projects.delete_project("fixture", root=self.root), revised)
        with self.assertRaises(FileNotFoundError):
            projects.show_project("fixture", root=self.root)

    def test_repeat_reads_and_noop_patch_skip_unchanged_projects(self):
        record = self.create_project()
        path = projects.project_path(self.root, record["id"])
        previous = path.stat().st_ino
        projects.list_projects(self.root)
        with patch.object(projects, "read_record", wraps=projects.read_record) as read:
            listed = projects.list_projects(self.root)
            listed[0]["blockers"].append("should stay local")
            self.assertEqual(projects.update_project("fixture", status="active", root=self.root), record)
            read.assert_not_called()
        self.assertEqual(path.stat().st_ino, previous)
        replacement = path.with_suffix(".replacement")
        replacement.write_text(json.dumps({**record, "status": "done"}))
        replacement.replace(path)
        self.assertEqual(projects.list_projects(self.root)[0]["status"], "done")

    def test_bad_fields_preserve_project(self):
        with self.assertRaises(ValueError):
            self.create_project(deadline="20261218")
        original = self.create_project()
        for options in (
            {"status": "paused"},
            {"add_artifact": "missing-delimiter"},
            {"add_artifact": "申请书=https://example.org/doc?session_id=synthetic"},
        ):
            with self.subTest(options=options), self.assertRaises(ValueError):
                projects.update_project("fixture", root=self.root, **options)
        self.assertEqual(projects.show_project("fixture", root=self.root), original)

    def test_atomic_failure_preserves_project_and_cleans_temporary_file(self):
        original = self.create_project()
        path = projects.project_path(self.root, "fixture")
        with patch.object(playbooks.os, "replace", side_effect=OSError("simulated failure")) as replace:
            with self.assertRaises(OSError):
                projects.update_project("fixture", status="done", root=self.root)
        replace.assert_called_once()
        temp, destination = replace.call_args.args
        self.assertEqual(temp.parent, path.parent)
        self.assertEqual(destination, path)
        self.assertFalse(temp.exists())
        self.assertEqual(projects.show_project("fixture", root=self.root), original)

    def test_concurrent_updates_keep_every_blocker(self):
        self.create_project()

        def update(index):
            projects.update_project("fixture", add_blocker=f"待核对 {index}", root=self.root)

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(update, range(12)))
        blockers = projects.show_project("fixture", root=self.root)["blockers"]
        self.assertEqual(set(blockers), {f"待核对 {index}" for index in range(12)})

    def test_rejects_path_traversal_and_symlink_records(self):
        self.create_project()
        for project_id in ("../outside", "/tmp/outside", "a/b", ".", r"a\b"):
            with self.subTest(project_id=project_id), self.assertRaises(ValueError):
                projects.show_project(project_id, root=self.root)
        outside = self.root / "outside.json"
        outside.write_text("untouched", encoding="utf-8")
        link = projects.project_path(self.root, "linked")
        link.symlink_to(outside)
        with self.assertRaises((OSError, ValueError)):
            projects.update_project("linked", status="done", root=self.root)
        with self.assertRaises((OSError, ValueError)):
            projects.delete_project("linked", root=self.root)
        self.assertEqual(outside.read_text(encoding="utf-8"), "untouched")
        self.assertEqual(len(projects.list_projects(self.root)), 1)

    def test_rejects_symlink_directory_and_lock_file(self):
        outside = self.root / "outside"
        outside.mkdir()
        memory = self.root / "memory"
        memory.symlink_to(outside, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.create_project()
        self.assertEqual(list(outside.iterdir()), [])
        memory.unlink()
        self.create_project()
        lock = projects.project_path(self.root, "fixture").with_suffix(".lock")
        lock.unlink()
        target = outside / "existing"
        target.write_text("untouched", encoding="utf-8")
        lock.symlink_to(target)
        with self.assertRaises(OSError):
            projects.update_project("fixture", status="done", root=self.root)
        self.assertEqual(target.read_text(encoding="utf-8"), "untouched")

    def test_public_dashboard_contains_only_counts(self):
        self.create_project(
            owner="私下负责人",
            stakeholders=["私下联系人"],
            workspace_paths=["/tmp/test-code/project"],
            deadline="2026-12-18",
            next_action="私下联系 test@example.org",
            blockers=["隐私卡点"],
            artifacts=[
                dict(label="内部材料", path_or_url="https://example.org/private", updated_at=projects.timestamp())
            ],
        )
        private = projects.dashboard(self.root)
        self.assertIn("内部项目", private)
        self.assertIn("隐私卡点", private)
        public = projects.dashboard(self.root, public=True)
        self.assertEqual(public, "项目看板 · 1 个项目\nactive 1 · waiting 0 · blocked 0 · done 0")
        cli = self.cli(projects, "dashboard", "--public")
        self.assertEqual(cli.returncode, 0, cli.stderr)
        self.assertEqual(cli.stdout.strip(), public)

    def test_project_cli_list_show_update(self):
        self.create_project()
        reply = self.cli(
            projects,
            "update",
            "fixture",
            "--status",
            "waiting",
            "--next-action",
            "补材料",
            "--add-blocker",
            "缺签字",
            "--add-artifact",
            "稿件=/tmp/pika.pdf",
        )
        self.assertEqual(reply.returncode, 0, reply.stderr)
        result = json.loads(reply.stdout)
        self.assertEqual(result["next_action"], "补材料")
        self.assertEqual(json.loads(self.cli(projects, "list", "--json").stdout), [result])
        self.assertEqual(json.loads(self.cli(projects, "show", "fixture").stdout), result)
        self.assertIn("fixture\twaiting", self.cli(projects, "list").stdout)

    def test_bad_project_files_do_not_hide_valid_records(self):
        record = self.create_project()
        directory = projects.project_path(self.root, "fixture").parent
        (directory / "a-truncated.json").write_bytes(b"{")
        (directory / "b-encoding.json").write_bytes(b"\xff")
        (directory / "c-incomplete.json").write_text('{"id": "c-incomplete", "name": "Broken"}')
        rows, errors = projects.load_projects_safe(self.root)
        self.assertEqual(rows, [record])
        self.assertEqual(
            errors,
            [
                {"file": "a-truncated.json", "error": "JSONDecodeError"},
                {"file": "b-encoding.json", "error": "UnicodeDecodeError"},
                {"file": "c-incomplete.json", "error": "ValueError"},
            ],
        )
        listed_errors = []
        self.assertEqual(projects.list_projects(self.root, errors=listed_errors), rows)
        self.assertEqual(listed_errors, errors)
        self.assertEqual(json.loads(self.cli(projects, "list", "--json").stdout), rows)
        load = projects.load_projects_safe
        with patch.object(projects, "load_projects_safe", side_effect=lambda *_: load(self.root)):
            patrol = cycle.project_signals()
        self.assertEqual(patrol["project_count"], 1)
        self.assertEqual([row["id"] for row in patrol["active"]], ["fixture"])


class DigestTest(ScratchTest):
    today = date(2026, 12, 4)

    def test_snapshot_skips_snoozed_items_before_limiting_and_reports_bad_projects(self):
        projects.create_project(
            "good", "实验", status="active", deadline="2026-12-07", blockers=["等样件"], root=self.root
        )
        directory = projects.project_path(self.root, "good").parent
        (directory / "bad.json").write_text('{"name": "无效项目", "blockers": ["假卡点"]}')
        now = 1800000000
        sitrep = {
            "items": [
                {"title": label, "status": "needs_you", **fields}
                for label, fields in (
                    ("暂缓一", {"snoozedUntil": now * 1000 + 1}),
                    ("暂缓二", {"snoozedUntil": now * 1000 + 60000}),
                    ("到期", {"snoozedUntil": now * 1000}),
                    ("已到期", {"snoozedUntil": now * 1000 - 1}),
                    ("未暂缓", {}),
                )
            ]
        }
        with (
            patch.object(digest.command_center, "collect_sitrep", return_value=sitrep),
            patch.object(digest, "_health", return_value={}),
            patch.object(digest.time, "time", return_value=now),
        ):
            snapshot = digest.collect_snapshot(
                today=self.today, project_dir=directory, patrol_db=self.root / "absent.sqlite"
            )
        self.assertEqual([row["title"] for row in snapshot["needs_you"]], ["到期", "已到期", "未暂缓"])
        self.assertEqual(
            snapshot["projects_and_sessions"]["projects"],
            [
                {"title": "实验", "days_left": 3, "blocker": "等样件"},
            ],
        )
        self.assertEqual(snapshot["errors"]["projects"], "1 个项目文件读取失败")

    def test_cli_dry_run_previews_reserved_card_and_status(self):
        path = self.root / "sends.sqlite"
        original = {"needs_you": [{"title": "保留的待办"}]}
        changed = {"needs_you": [{"title": "新待办"}]}
        runner = Mock(side_effect=[TimeoutError, {"ok": True, "data": {"message_id": "om_retry"}}])

        def send(snapshot, **options):
            return digest.send_digest(snapshot, today=self.today, state_db=path, lark_runner=runner, **options)

        self.assertEqual(send(original, dry_run=True)["status"], "dry_run")
        self.assertFalse(path.exists())
        with self.assertRaises(TimeoutError):
            send(original)
        (attempted,) = runner.call_args.args
        raw_body = attempted[attempted.index("--content") + 1]
        with (
            patch.object(digest, "_today", return_value=self.today),
            patch.object(digest, "send_digest", wraps=partial(digest.send_digest, state_db=path, lark_runner=runner)),
            patch.object(digest, "collect_snapshot") as collect,
            redirect_stdout(StringIO()) as output,
        ):
            digest.main(["send", "--dry-run"])
        collect.assert_not_called()
        preview = json.loads(output.getvalue())
        self.assertEqual(preview["status"], "retry_pending")
        self.assertEqual(preview["card"], json.loads(raw_body))
        self.assertEqual(send(changed, dry_run=True, slot="evening")["status"], "dry_run")
        self.assertEqual(runner.call_count, 1)
        sent = send(changed)
        self.assertEqual(sent["message_id"], "om_retry")
        self.assertEqual(runner.call_args_list[0], runner.call_args_list[1])
        delivered = send(changed, dry_run=True)
        self.assertEqual(delivered["status"], "already_sent")
        self.assertEqual(delivered["message_id"], "om_retry")
        self.assertEqual(delivered["card"], preview["card"])
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE digest_sends SET reserved_at=0, message_id=NULL")
        expired = send(changed, dry_run=True)
        self.assertEqual(expired["status"], "retry_expired")
        self.assertEqual(expired["card"], preview["card"])
        self.assertEqual(runner.call_count, 2)


class LearnerTest(ScratchTest):
    def distill(
        self,
        domain="sqlite",
        trigger="写入 SQLite 后开启事务",
        lesson="先提交前一笔写入，再执行 BEGIN IMMEDIATE。",
        **options,
    ):
        return learner.distill(domain, trigger, lesson, root=self.root, **options)

    def sample_playbook(self, body):
        directory = self.root / "memory" / "playbooks"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / "sqlite.md"
        path.write_text(
            "---\nid: sqlite\ntitle: SQLite 工作约定\nkeywords: [SQLite, 事务]\n"
            "audience: Pika 内部\nupdated: 2026-12-03\n---\n\n" + body,
            encoding="utf-8",
        )
        return path

    def test_normalization_and_similar_evidence_merge(self):
        first = self.distill(tags=["事务"], verified_steps=["先检查事务状态"], pitfalls=["任务会重试"])
        second = self.distill(
            "ＳＱＬｉｔｅ",
            "写入 sqlite 后开启事务时",
            "请先提交前一笔写入，再执行 begin immediate！",
            tags=["事务", "SQLite"],
            verified_steps=["先检查事务状态", "等待写入提交"],
            pitfalls=["已有事务需要提交"],
        )
        self.assertEqual(first["id"], second["id"])
        self.assertEqual(second["evidence_count"], 2)
        self.assertGreater(second["confidence"], first["confidence"])
        self.assertEqual(second["created_at"], first["created_at"])
        self.assertEqual(second["tags"], ["事务", "SQLite"])
        self.assertEqual(second["verified_steps"], ["先检查事务状态", "等待写入提交"])
        self.assertEqual(second["pitfalls"], ["任务会重试", "已有事务需要提交"])
        self.assertEqual(learner.list_lessons(self.root), [second])
        first_row, change = map(json.loads, learner.lessons_path(self.root).read_text().splitlines())
        self.assertEqual(first_row, first)
        self.assertEqual(change["update"], first["id"])
        self.assertNotIn("trigger", change["set"])
        draft = self.root / second["promoted_to"]
        self.assertEqual(draft.name, "SKILL.md")
        self.assertIn("等待写入提交", draft.read_text(encoding="utf-8"))

    def test_changes_in_values_or_negations_create_distinct_lessons(self):
        first = self.distill(lesson="连接超时设为 1.2 秒，保留可重试状态。")
        second = self.distill(lesson="连接超时设为 1.3 秒，保留可重试状态。")
        third = self.distill(lesson="连接超时设为 1.2 秒，不要保留可重试状态。")
        self.assertEqual(len({first["id"], second["id"], third["id"]}), 3)

    def test_cli_flags_booleans_and_negation_scope_block_merges(self):
        for index, (before, after) in enumerate(
            (
                ("运行 --heal 以检查监听状态", "运行 --no-heal 以检查监听状态"),
                ("运行 heal 以检查监听状态", "运行 --heal 以检查监听状态"),
                ("传入 --Heal 检查监听状态", "传入 --heal 检查监听状态"),
                ("设置 heal=true 后检查监听", "设置 heal=false 后检查监听"),
                ("先设置 heal=true，再设置 scan=false", "先设置 scan=true，再设置 heal=false"),
                ("禁止自愈，执行扫描", "执行自愈，禁止扫描"),
                ("用 no-heal 检查监听状态", "用 heal 检查监听状态"),
                *[
                    (f"{prefix}触发自愈，检查运行状态", "触发自愈，检查运行状态")
                    for prefix in ("不要", "禁止", "绝不", "别", "不")
                ],
                *[
                    (f"check the listener {prefix} heal automatically", "check the listener heal automatically")
                    for prefix in ("without", "never", "not")
                ],
            )
        ):
            with self.subTest(before=before, after=after):
                domain = f"example-{index}"
                first = self.distill(domain=domain, lesson=before)
                second = self.distill(domain=domain, lesson=after)
                self.assertNotEqual(first["id"], second["id"])
                self.assertEqual(self.distill(domain=domain, lesson=after)["id"], second["id"])

    def test_critical_tokens_in_trigger_steps_and_pitfalls_block_exact_match(self):
        for key in ("trigger", "verified_steps", "pitfalls", "tags"):
            with self.subTest(field=key):
                before, after = "运行 --no-heal", "运行 --heal"
                if key != "trigger":
                    before, after = [before], [after]
                first = self.distill(domain=key, **{key: before})
                second = self.distill(domain=key, **{key: after})
                self.assertNotEqual(first["id"], second["id"])
                self.assertEqual(self.distill(domain=key, **{key: after})["id"], second["id"])

    def test_cli_evidence_id_retries_do_not_increment_or_change_saved_lesson(self):
        evidence_id = "00000000-0000-4000-8000-000000000011"
        first = self.distill(evidence_id=evidence_id)
        path = learner.lessons_path(self.root)
        before = path.read_bytes()
        reply = self.cli(
            learner,
            "distill",
            "--domain",
            "network",
            "--trigger",
            "新措辞",
            "--lesson",
            "新经验内容",
            "--evidence-id",
            evidence_id,
        )
        self.assertEqual(reply.returncode, 0, reply.stderr)
        self.assertEqual(json.loads(reply.stdout), first)
        self.assertEqual(path.read_bytes(), before)
        self.assertIsNone(first["promoted_to"])
        second = self.distill(evidence_id="run-2")
        self.assertEqual(second["id"], first["id"])
        self.assertEqual(second["evidence_count"], 2)
        self.assertEqual(second["evidence_ids"], [evidence_id, "run-2"])
        self.assertTrue((self.root / second["promoted_to"]).is_file())

    def test_concurrent_evidence_retries_and_legacy_records(self):
        legacy = self.distill()
        path = learner.lessons_path(self.root)
        legacy.pop("evidence_ids")
        path.write_text(json.dumps(legacy) + "\n")
        self.assertEqual(learner.list_lessons(self.root)[0]["evidence_ids"], [])
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.distill(evidence_id="retry-1"), range(8)))
        (record,) = learner.list_lessons(self.root)
        self.assertTrue(all(result == record for result in results))
        self.assertEqual(record["evidence_count"], 2)
        self.assertEqual(record["evidence_ids"], ["retry-1"])

    def test_append_recovers_partial_tail_and_replays_across_processes(self):
        first = self.distill(evidence_id="a")
        path = learner.lessons_path(self.root)
        prefix = path.read_bytes()
        inode = path.stat().st_ino
        with path.open("ab") as stream:
            stream.write(b'{"update":')
        result = self.cli(
            learner,
            "distill",
            "--domain",
            first["domain"],
            "--lesson",
            first["lesson"],
            "--trigger",
            first["trigger"],
            "--evidence-id",
            "b",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(path.stat().st_ino, inode)
        self.assertTrue(path.read_bytes().startswith(prefix))
        (record,) = learner.list_lessons(self.root)
        self.assertEqual(record["evidence_ids"], ["a", "b"])
        record["evidence_ids"].clear()
        self.assertEqual(self.distill(evidence_id="b")["evidence_count"], 2)
        (quarantine,) = path.parent.glob("*.quarantine-*")
        self.assertEqual(quarantine.read_bytes(), b'{"update":')

    def test_credentials_are_rejected_in_all_fields_before_writing(self):
        baseline = dict(
            domain="network",
            trigger="本机请求",
            lesson="绕过代理",
            tags=["local"],
            verified_steps=["检查服务响应"],
            pitfalls=["避免把请求发到代理"],
        )
        for field, value in (
            ("domain", "token=synthetic"),
            ("trigger", "Authorization： Bearer synthetic-value"),
            ("lesson", "-----BEGIN OPENSSH PRIVATE KEY-----"),
            ("tags", ["Set-Cookie: sid=synthetic"]),
            ("verified_steps", ["https://name:synthetic@example.org"]),
            ("pitfalls", ["session_id%3Dsynthetic"]),
        ):
            with self.subTest(field=field):
                fields = {**baseline, field: value}
                with self.assertRaisesRegex(ValueError, "疑似凭证"):
                    learner.distill(**fields, root=self.root)
                self.assertFalse(learner.lessons_path(self.root).exists())

    def test_rejected_cli_input_is_not_echoed_or_saved(self):
        self.distill()
        before = learner.lessons_path(self.root).read_bytes()
        reply = self.cli(
            learner, "distill", "--domain", "sqlite", "--trigger", "写入", "--lesson", "api_key=synthetic-secret"
        )
        self.assertEqual(reply.returncode, 2)
        self.assertNotIn("synthetic-secret", reply.stdout + reply.stderr)
        self.assertEqual(learner.lessons_path(self.root).read_bytes(), before)

    def test_recall_ranks_chinese_english_tags_and_evidence(self):
        search = self.distill("network", "本机服务经由代理", "回环请求应直接访问", tags=["绕过代理", "localhost"])
        generic = self.distill("general", "日常诊断", "需要确认 localhost 的响应")
        self.distill("figures", "科研图排版", "输出 PNG 检查留白", tags=["PNG"])
        mixed = learner.recall("绕过代理 localhost", root=self.root)
        self.assertEqual(mixed[0]["id"], search["id"])
        self.assertIn(generic["id"], {record["id"] for record in mixed})
        self.assertEqual(learner.recall("localhost", domain="GENERAL", root=self.root), [generic])
        self.assertEqual(learner.recall("unrelated", root=self.root), [])
        revised = self.distill("general", "日常诊断", "需要确认 localhost 的响应")
        contender = self.distill("general", "日常核对", "仍需要确认 localhost 的响应")
        self.assertEqual(learner.recall("localhost", domain="general", top_k=1, root=self.root)[0]["id"], revised["id"])
        self.assertNotEqual(contender["id"], revised["id"])

    def test_prompt_and_json_cli_output(self):
        record = self.distill(tags=["SQLite"], verified_steps=["检查写入状态"], pitfalls=["保持事务边界"])
        prompt = self.cli(learner, "recall", "SQLite", "--format", "prompt")
        self.assertEqual(prompt.returncode, 0, prompt.stderr)
        self.assertTrue(prompt.stdout.startswith("## 相关历史经验\n"))
        for phrase in ("BEGIN IMMEDIATE", "检查写入状态", "保持事务边界"):
            self.assertIn(phrase, prompt.stdout)
        self.assertNotIn(record["id"], prompt.stdout)
        self.assertEqual(self.cli(learner, "recall", "missing", "--format", "prompt").stdout, "")
        self.assertEqual(json.loads(self.cli(learner, "recall", "SQLite", "--format", "json").stdout), [record])
        self.assertEqual(json.loads(self.cli(learner, "list").stdout), [record])

    def test_recall_ignores_incidental_chinese_characters(self):
        sqlite = self.distill()
        self.distill("network", "本机配置代理时", "核对本机服务的响应与内容")
        self.assertEqual(learner.recall("SQLite 写入与事务", root=self.root), [sqlite])

    def test_mature_playbook_promotion_uses_existing_section_and_is_idempotent(self):
        path = self.sample_playbook("# SQLite\n\n## 修订沉淀\n\n- 之前的做法\n\n## 其他\n\n保留正文\n")
        record = self.distill(verified_steps=["提交后开始事务"])
        before = path.read_bytes()
        with self.assertRaisesRegex(ValueError, "两次"):
            learner.promote(record["id"], target_playbook="sqlite", root=self.root)
        self.assertEqual(path.read_bytes(), before)
        self.distill()
        promoted = learner.promote(record["id"], target_playbook="sqlite", root=self.root)
        self.assertEqual(promoted["promoted_to"], "memory/playbooks/sqlite.md")
        self.assertEqual(learner.list_lessons(self.root), [promoted])
        text = path.read_text(encoding="utf-8")
        self.assertIn("之前的做法", text)
        self.assertIn("提交后开始事务", text)
        self.assertLess(text.index("BEGIN IMMEDIATE"), text.index("## 其他"))
        self.assertTrue(text.endswith("## 其他\n\n保留正文\n"))
        self.assertEqual(playbooks.parse(path, text)["id"], "sqlite")
        learner.promote(record["id"], target_playbook="sqlite", root=self.root)
        self.assertEqual(path.read_text(encoding="utf-8"), text)

    def test_force_promotion_creates_missing_section(self):
        path = self.sample_playbook("# SQLite\n\n原有正文\n")
        record = self.distill()
        reply = self.cli(learner, "promote", record["id"], "--target-playbook", "sqlite", "--force")
        self.assertEqual(reply.returncode, 0, reply.stderr)
        self.assertEqual(json.loads(reply.stdout)["promoted_to"], "memory/playbooks/sqlite.md")
        self.assertIn("原有正文\n\n## 修订沉淀\n\n", path.read_text(encoding="utf-8"))

    def test_force_promotion_can_generate_a_draft(self):
        record = self.distill()
        promoted = learner.promote(record["id"], force=True, root=self.root)
        self.assertEqual(promoted["evidence_count"], 1)
        path = self.root / promoted["promoted_to"]
        self.assertIn(f"name: {record['id']}", path.read_text(encoding="utf-8"))

    def test_rejects_traversal_and_symlinks_in_promotion(self):
        path = self.sample_playbook("# SQLite\n")
        record = self.distill()
        with self.assertRaises(ValueError):
            learner.promote(record["id"], target_playbook="../sqlite", force=True, root=self.root)
        outside = self.root / "outside.md"
        path.replace(outside)
        path.symlink_to(outside)
        before = outside.read_bytes()
        with self.assertRaises(OSError):
            learner.promote(record["id"], target_playbook="sqlite", force=True, root=self.root)
        self.assertEqual(outside.read_bytes(), before)
        self.assertEqual(learner.list_lessons(self.root), [record])

    def test_concurrent_distillation_preserves_evidence(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.distill(), range(8)))
        self.assertEqual(len({result["id"] for result in results}), 1)
        (record,) = learner.list_lessons(self.root)
        self.assertEqual(record["evidence_count"], 8)
        self.assertTrue((self.root / record["promoted_to"]).is_file())


class EmptyMemoryTest(ScratchTest):
    def test_public_checkout_starts_without_private_records(self):
        self.assertEqual(projects.list_projects(self.root), [])
        self.assertEqual(learner.list_lessons(self.root), [])
        self.assertEqual(playbooks.list_playbooks(self.root), [])
