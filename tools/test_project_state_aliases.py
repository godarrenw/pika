from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

if __package__:
    from . import project_state as projects
else:
    import project_state as projects


class ProjectAliasesAndNotesTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_optional_aliases_notes_and_long_workspace_slugs(self):
        record = projects.create_project(
            "fixture",
            "内部项目",
            status="active",
            deadline="2026-12-10",
            workspace_paths=[
                "/tmp/work/synthetic-long-hyphenated-repo-name",
                "/tmp/work/synthetic_long_underscored_repo_name",
            ],
            root=self.root,
        )
        path = projects.project_path(self.root, "fixture")
        enriched = {
            **record,
            "aliases": ["合成项目", "fixture-alias"],
            "notes": "参考本地路径 /tmp/work/synthetic-long-hyphenated-repo-name/notes.md",
        }
        path.write_text(json.dumps(enriched, ensure_ascii=False), encoding="utf-8")
        errors = []
        due = projects.due_reminders(datetime(2026, 12, 8, 9, 0), root=self.root, errors=errors)
        self.assertEqual(errors, [])
        self.assertEqual(len(due), 1)
        self.assertEqual(due[0]["aliases"], ["合成项目", "fixture-alias"])
        self.assertEqual(due[0]["remind_date"], "2026-12-07")

        for bad_patch in (
            {"aliases": ["token=synthetic"]},
            {"notes": "session_id=synthetic"},
            {"workspace_paths": ["/tmp/work/sk-proj-synthetic12345678"]},
            {"workspace_paths": ["/tmp/work/backup-ghp_synthetic12345678901234"]},
            {"workspace_paths": ["/tmp/work/backup_sk-synthetic12345678901234"]},
            {"workspace_paths": ["/tmp/work/aB3dE5fG7hI9jK1lM3nO5pQ7r"]},
        ):
            with self.subTest(bad_patch=bad_patch):
                path.write_text(json.dumps({**enriched, **bad_patch}, ensure_ascii=False), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "疑似凭证"):
                    projects.load_project(path)
