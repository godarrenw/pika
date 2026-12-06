"""Verify metadata-only indexing and the compact workspace routing contract."""

from contextlib import closing
import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
from threading import Event
import time
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import workspace_atlas as atlas
else:
    import workspace_atlas as atlas


class WorkspaceAtlasTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = self.root / "atlas.sqlite"
        self.habits = self.root / "habits.json"
        self.code = self.root / "code"
        self.downloads = self.root / "Downloads"
        self.desktop = self.root / "Desktop"
        self.sample_alpha = self.code / "sample_alpha-next"
        self.sample_beta = self.code / "sample_beta-2026"
        self.review = self.sample_beta / "review"
        self.phd = self.code / "phd"
        self.acceptance = self.desktop / "资料验收"
        for path in (self.sample_alpha / ".git", self.review, self.phd, self.downloads, self.acceptance):
            path.mkdir(parents=True)
        (self.sample_alpha / ".git" / "HEAD").write_text("ref: refs/heads/current\n")
        self.attachment = self.downloads / "vibration-report.pdf"
        self.attachment.write_bytes(b"attachment")
        self.expired = self.downloads / "expired.pdf"
        self.expired.touch()
        old = time.time() - 15 * 86400
        os.utime(self.expired, (old, old))
        self.hidden_file = self.acceptance / ".验收报告.pdf.icloud"
        self.hidden_file.touch()
        self.model = Mock(side_effect=TimeoutError)
        self.repos = [
            self.repo("sample_alpha", self.sample_alpha, "git"),
            self.repo("review", self.review, "git"),
            self.repo("sample_beta", self.sample_beta, "folder"),
            self.repo("phd", self.phd, "git", hiddenAt=1000),
            self.repo("acceptance", self.acceptance, "folder"),
        ]
        self.worktrees = [
            self.tree(
                "sample_alpha",
                self.sample_alpha,
                "id:sample_alpha",
                "working",
                [
                    {"orcaSessionId": "session-1", "state": "idle", "conversationName": "样例误差复盘", "updatedAt": 5},
                ],
            ),
            self.tree("acceptance", self.acceptance, "id:acceptance", "inactive"),
            self.tree("review", self.review, "id:reviewer", "active", alias="reviewer"),
        ]
        self.enterContext(
            patch.object(
                atlas,
                "ALIASES",
                {
                    "sample_alpha-next": ("甲项目", "样例"),
                    "sample_beta-2026": ("乙项目", "ExampleOrg"),
                    "review": ("reviewer",),
                },
            )
        )
        locations = patch.multiple(atlas, PROJECTS=self.code, DOWNLOADS=self.downloads, DESKTOP=self.desktop)
        locations.start()
        self.addCleanup(locations.stop)
        self.orca = Mock(side_effect=self.run_orca)
        self.spotlight = Mock(return_value=[self.hidden_file])

    def repo(self, identifier, path, kind, **extra):
        return {"id": identifier, "displayName": path.name, "path": str(path), "kind": kind, **extra}

    def tree(self, identifier, path, selector, status, agents=None, alias=None):
        return {
            "repoId": identifier,
            "repo": path.name,
            "displayName": alias or path.name,
            "path": str(path),
            "address": {"worktree": selector, "environment": "local"},
            "workspaceKind": "git",
            "status": status,
            "hostId": "local",
            "agents": agents or [],
        }

    def run_orca(self, *argv):
        if argv[:2] == ("repo", "list"):
            return {"ok": True, "result": {"repos": self.repos}}
        if argv[:2] == ("worktree", "ps"):
            return {"worktrees": self.worktrees, "totalCount": len(self.worktrees)}
        raise AssertionError(argv)

    def refresh(self):
        return atlas.refresh_atlas(self.db, orca_runner=self.orca, spotlight_runner=self.spotlight)

    def resolve(self, query, **options):
        return atlas.resolve_work_packet(query, db_path=self.db, habits_path=self.habits, llm_fn=self.model, **options)

    def test_indexes_metadata_without_opening_downloads_or_desktop_files(self):
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "outside.txt").touch()
        (self.desktop / "link").symlink_to(outside, target_is_directory=True)
        self.spotlight.return_value += [outside / "outside.txt", self.desktop / "link" / "outside.txt"]
        original_open = Path.open

        def only_git_metadata(path, *args, **kwargs):
            if self.desktop in path.parents or self.downloads in path.parents:
                raise AssertionError(f"opened content at {path}")
            return original_open(path, *args, **kwargs)

        with patch.object(Path, "open", only_git_metadata):
            report = self.refresh()
        self.assertEqual(report["errors"], {})
        with closing(atlas._connect(self.db, write=True)) as db:
            for pragma, value in (
                ("journal_mode", "wal"),
                ("temp_store", 2),
                ("cache_size", -4000),
                ("synchronous", 1),
                ("busy_timeout", 5000),
            ):
                self.assertEqual(db.execute("PRAGMA " + pragma).fetchone()[0], value)
            self.assertEqual(
                db.execute("SELECT branch FROM projects WHERE path=?", (str(self.sample_alpha),)).fetchone()[0],
                "current",
            )
            rows = [
                tuple(row)
                for row in db.execute("SELECT name,suffix,icloud_dataless FROM files ORDER BY icloud_dataless")
            ]
        self.assertEqual(rows, [("vibration-report.pdf", ".pdf", 0), ("验收报告.pdf", ".pdf", 1)])
        self.model.assert_not_called()

    def test_authoritative_aliases_path_precedence_and_session_modes(self):
        self.refresh()
        self.assertEqual(self.resolve("甲项目这次新做一项修改")["launch_mode"], "new_child")
        self.assertEqual(self.resolve("继续样例误差复盘")["launch_mode"], "reuse_session")
        self.assertEqual(self.resolve(f"ExampleOrg {self.review}/draft.md")["repo_name"], "review")
        self.assertEqual(self.resolve("乙项目开始整理")["repo_name"], "sample_beta-2026")
        self.assertEqual(self.resolve("reviewer 再开一个改稿任务")["repo_name"], "review")

        packet = self.resolve("资料验收，并找桌面的验收报告.pdf")
        self.assertEqual(
            (packet["project_type"], packet["launch_mode"], packet["worktree_selector"]),
            ("folder", "reuse_existing_serial", "id:acceptance"),
        )
        self.assertEqual(packet["matched_files"], [str(self.acceptance / "验收报告.pdf")])
        self.assertEqual(packet["icloud_dataless_files"], packet["matched_files"])
        self.assertIsNone(self.resolve("今天吃什么"))
        self.model.assert_not_called()

    def test_configured_display_name_overrides_git_workspace_kind(self):
        self.refresh()
        query = "甲项目这次新做一项修改"
        self.assertEqual(self.resolve(query)["project_type"], "git")
        with patch.dict(os.environ, {"PIKA_FOLDER_WORKSPACES": "ＳＡＭＰＬＥ_alpha-next, Other Example"}):
            packet = self.resolve(query)
            self.assertEqual((packet["project_type"], packet["launch_mode"]), ("folder", "reuse_existing_serial"))
        self.assertEqual(self.resolve(query)["project_type"], "git")

    def test_fuzzy_downloads_match_offline_and_retention_is_rolling(self):
        self.refresh()
        packet = self.resolve("找 vibration-repot.pdf")
        self.assertEqual(packet["matched_files"], [str(self.attachment)])
        self.assertEqual(packet["repo_name"], "")
        self.assertIsNone(self.resolve("expired.pdf"))
        self.model.assert_not_called()

    def test_download_names_types_and_recency_without_model(self):
        names = (
            "设备_验收-报告_2026-12-03_v2.pdf",
            "差旅电子发票.pdf",
            "lab-slides.pptx",
            "test-reports-v4.docx",
            "历史发票.pdf",
        )
        for name in names:
            (self.downloads / name).touch()
        old = time.time() - 10 * 86400
        os.utime(self.downloads / names[-1], (old, old))
        self.refresh()
        for query, name in zip(("下载里的验收报告", "刚下的发票", "刚下的PPT", "下载里的 test report"), names):
            self.assertEqual(self.resolve(query)["matched_files"][0], str(self.downloads / name))
        self.model.assert_not_called()

    def test_snapshot_retry_uses_total_count_and_preserves_last_good_result(self):
        def partial(*argv):
            if argv[:2] == ("worktree", "ps") and argv[3] == "1000":
                return {"worktrees": [], "totalCount": 1001, "truncated": True}
            if argv[:2] == ("worktree", "ps"):
                self.assertEqual(argv[3], "1001")
                return {"worktrees": self.worktrees + [self.worktrees[0]] * 998, "totalCount": 1001}
            return self.run_orca(*argv)

        self.orca.side_effect = partial
        self.assertFalse(self.refresh()["errors"])
        self.assertEqual(self.resolve("样例误差复盘")["worktree_selector"], "id:sample_alpha")
        self.orca.reset_mock(side_effect=True)
        self.orca.side_effect = OSError
        self.assertEqual(self.refresh()["errors"], {"workspaces": "OSError"})
        self.orca.assert_called_once_with("worktree", "ps", "--limit", "1000", "--json")
        self.assertEqual(self.resolve("样例误差复盘")["worktree_selector"], "id:sample_alpha")

    def test_habits_validation_does_not_send_paths_or_overwrite_on_failure(self):
        self.refresh()
        self.model.side_effect = None
        self.model.return_value = {
            "habits": [
                {"keyword": "台架群", "candidate": 0, "confidence": 0.95},
                {"keyword": "坏路径", "candidate": 100, "confidence": 1},
                {"keyword": "低置信", "candidate": 0, "confidence": 0.2},
            ]
        }
        habits = atlas.refresh_workspace_habits(self.db, self.habits, llm_fn=self.model)
        self.assertEqual(
            habits, {"台架群": {"repo_name": "sample_alpha-next", "path": str(self.sample_alpha), "confidence": 0.95}}
        )
        args, kwargs = self.model.call_args
        self.assertNotIn(str(self.sample_alpha), args[0])
        self.assertEqual(kwargs["timeout"], 8)
        self.model.side_effect = TimeoutError
        self.assertIsNone(atlas.refresh_workspace_habits(self.db, self.habits, llm_fn=self.model))
        self.assertEqual(json.loads(self.habits.read_text()), habits)
        self.assertEqual(self.resolve("继续修改", chat_name="台架群")["repo_name"], "sample_alpha-next")

    def test_tier_one_selects_only_indexed_candidates_under_budget(self):
        self.refresh()
        self.model.side_effect = None

        def choose(prompt, **kwargs):
            self.assertEqual(kwargs, {"timeout": 2, "max_tokens": 350})
            catalog = json.loads(prompt.split("\n", 1)[1])
            self.assertNotIn("phd", catalog["projects"])
            self.assertNotIn(str(self.root), prompt)
            return {"project": catalog["projects"].index("sample_alpha-next"), "files": [0, 0, -1, 300]}

        self.model.side_effect = choose
        packet = self.resolve("下载里那个 PDF 放到对应项目")
        self.assertEqual(packet["reason"], "model")
        self.assertEqual(packet["matched_files"], [str(self.attachment)])
        self.assertLess(len(json.dumps(packet, ensure_ascii=False, separators=(",", ":"))), 900)
        self.model.assert_called_once()

    def test_packet_budget_drops_long_paths_without_altering_path_spelling(self):
        names = []
        now = time.time()
        for index in range(6):
            path = self.downloads / ("台架振动资料" + "测" * 54 + f"{index}.pdf")
            path.touch()
            os.utime(path, (now - index, now - index))
            names.append(path.name)
        self.refresh()
        packet = self.resolve("整理 " + " ".join(names))
        self.assertEqual(packet["matched_files"], [str(self.downloads / names[0])])

    def test_unchanged_refresh_writes_nothing_and_diffs_changed_rows(self):
        self.refresh()
        statements = []
        connect = atlas._connect

        def trace(path, **options):
            db = connect(path, **options)
            db.set_trace_callback(
                lambda sql: statements.append(sql) if sql.startswith(("INSERT", "DELETE", "UPDATE")) else None
            )
            return db

        with closing(connect(self.db)) as reader, patch.object(atlas, "_connect", trace):
            version = reader.execute("PRAGMA data_version").fetchone()[0]
            # Include the normally cached repo source and vary source ordering.
            self.repos.reverse()
            self.worktrees.reverse()
            with patch.object(atlas, "REPO_TTL", 0):
                self.assertFalse(self.refresh()["errors"])
            self.assertEqual(statements, [])
            self.assertEqual(reader.execute("PRAGMA data_version").fetchone()[0], version)

            self.attachment.unlink()
            replacement = self.downloads / "shipment.xlsx"
            replacement.touch()
            self.assertFalse(self.refresh()["errors"])
            self.assertEqual({row[0] for row in reader.execute("SELECT path FROM download_terms")}, {str(replacement)})
            self.assertEqual(sum(sql.startswith("DELETE FROM files ") for sql in statements), 1)
            self.assertEqual(sum(sql.startswith("INSERT OR REPLACE INTO files ") for sql in statements), 1)
            self.assertEqual(
                [row[0] for row in reader.execute("SELECT path FROM files WHERE source='desktop-spotlight'")],
                [str(self.acceptance / "验收报告.pdf")],
            )
            self.assertFalse(any("repos " in sql or "workspaces " in sql or "projects " in sql for sql in statements))

    def test_partial_sources_keep_snapshots_and_other_sources_advance(self):
        self.refresh()
        new_file = self.acceptance / "new.pdf"
        new_file.touch()
        shallow = self.desktop / "invoice.pdf"
        shallow.touch()

        def interrupted(root):
            yield new_file
            raise subprocess.TimeoutExpired("mdfind", 1)

        def partial(*argv):
            if argv[:2] == ("repo", "list"):
                return {"repos": self.repos[:1], "totalCount": len(self.repos)}
            raise subprocess.TimeoutExpired("orca", 1)

        self.orca.side_effect = partial
        self.spotlight.side_effect = interrupted
        with patch.object(atlas, "REPO_TTL", 0):
            errors = self.refresh()["errors"]
        self.assertEqual(
            errors, {"repos": "ValueError", "workspaces": "TimeoutExpired", "desktop-spotlight": "TimeoutExpired"}
        )
        with closing(atlas._connect(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM repos").fetchone()[0], len(self.repos))
            self.assertEqual(db.execute("SELECT count(*) FROM workspaces").fetchone()[0], 3)
            self.assertEqual(
                [row[0] for row in db.execute("SELECT path FROM files WHERE source='desktop-spotlight'")],
                [str(self.acceptance / "验收报告.pdf")],
            )
            self.assertEqual(
                [row[0] for row in db.execute("SELECT path FROM files WHERE source='desktop-shallow'")], [str(shallow)]
            )

    def test_habits_syncs_file_then_replaces_then_syncs_directory(self):
        operations = []
        sync, replace = os.fsync, os.replace
        opened = []
        make_temp = tempfile.NamedTemporaryFile

        def tracked_temp(**options):
            temp = make_temp(**options)
            opened.append(temp)
            return temp

        def tracked_sync(fd):
            operations.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
            sync(fd)

        def tracked_replace(src, dst):
            self.assertTrue(opened[0].closed)
            operations.append("replace")
            replace(src, dst)

        with patch.object(tempfile, "NamedTemporaryFile", tracked_temp), patch.object(os, "fsync", tracked_sync):
            with patch.object(os, "replace", tracked_replace):
                atlas._atomic_json(self.habits, {"old": 1})
        self.assertEqual(operations, ["file", "replace", "directory"])
        before = set(self.root.iterdir())
        with patch.object(os, "fsync", side_effect=OSError("disk error")), self.assertRaises(OSError):
            atlas._atomic_json(self.habits, {"new": 1})
        self.assertEqual(json.loads(self.habits.read_text()), {"old": 1})
        self.assertEqual(set(self.root.iterdir()), before)

    def test_scoring_27000_projects_visits_4000_sessions_once(self):
        class Sessions(list):
            passes = 0

            def __iter__(self):
                self.passes += 1
                return super().__iter__()

        repos = [
            dict(repo_id=str(i), repo_name=f"project-{i}", path=f"/src/project-{i}", hidden=0, project_type="git")
            for i in range(27_000)
        ]
        sessions = Sessions(
            dict(repo_id=str(i), path=f"/work/{i}", session_id=f"id-{i}", title=f"session-title-{i}")
            for i in range(4_000)
        )
        with closing(atlas._connect(self.db, write=True)):
            pass
        with patch.object(atlas, "_catalog", return_value=(repos, sessions)):
            packet = self.resolve("open project-26999")
        self.assertEqual(packet["repo_id"], "26999")
        self.assertEqual(sessions.passes, 1)

    def test_slow_source_is_deferred_and_reused(self):
        release = Event()

        def slow_source(root):
            if not release.wait(timeout=5):
                raise TimeoutError("Spotlight fixture timed out")
            return [self.hidden_file]

        self.spotlight.side_effect = slow_source
        with patch.object(atlas, "REFRESH_WAIT", 0):
            try:
                self.assertTrue(self.refresh()["pending"])
                self.assertTrue(self.refresh()["pending"])
                with atlas._pending_lock:
                    job = atlas._pending[self.db]
            finally:
                release.set()
            job.result(timeout=5)
        self.assertEqual(self.resolve("验收报告.pdf")["icloud_dataless_files"], [str(self.acceptance / "验收报告.pdf")])
        self.spotlight.assert_called_once()


if __name__ == "__main__":
    unittest.main()
