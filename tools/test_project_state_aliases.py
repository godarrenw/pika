#!/usr/bin/env python3
"""Tests for optional metadata fields in project_state and project_deadlines."""

from datetime import date, datetime
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import event_watcher as nerve
import project_state as projects


class ProjectStateAliasesTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_optional_aliases_and_metadata_fields_validate_cleanly(self):
        record = projects.create_project(
            "fixture",
            "测试项目",
            status="active",
            deadline="2026-12-06",
            root=self.root,
        )
        record["aliases"] = ["测试别名", "demo-alias"]
        record["notes"] = "可选备注"
        path = projects.project_path(self.root, "fixture")
        path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")

        validated = projects.validate(json.loads(path.read_text(encoding="utf-8")), "fixture")
        self.assertEqual(validated["aliases"], ["测试别名", "demo-alias"])
        listed = projects.list_projects(self.root)
        self.assertEqual([row["id"] for row in listed], ["fixture"])
        self.assertEqual(listed[0]["aliases"], ["测试别名", "demo-alias"])
        due = projects.due_reminders(date(2026, 12, 4), self.root)
        self.assertEqual([row["id"] for row in due], ["fixture"])

        for bad_aliases in (None, "not-a-list", 123, [""], [42], ["sk-proj-secret12345678"]):
            bad_record = {**record, "aliases": bad_aliases}
            with self.subTest(aliases=bad_aliases), self.assertRaises(ValueError):
                projects.validate(bad_record, "fixture")

        missing_required = dict(record)
        missing_required.pop("status")
        with self.assertRaises(ValueError):
            projects.validate(missing_required, "fixture")

        with self.assertRaises(ValueError):
            projects.validate({**record, "id": "other-id"}, "fixture")

    def test_project_deadlines_accepts_aliases_and_isolates_corrupt_sibling(self):
        record = projects.create_project(
            "aliased",
            "带别名项目",
            status="active",
            deadline="2026-12-15",
            root=self.root,
        )
        record["aliases"] = ["别名一", "aliased-project"]
        record["custom_meta"] = {"source": "test"}
        path = projects.project_path(self.root, "aliased")
        path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")

        due = projects.due_reminders
        with patch.object(projects, "due_reminders", side_effect=lambda now, **kw: due(now, self.root, **kw)):
            keys, items, error = nerve._project_deadlines({}, datetime(2026, 12, 12, 9).timestamp(), False)
        self.assertIsNone(error)
        self.assertEqual(len(keys), 1)
        self.assertEqual(items[0]["project_id"], "aliased")

        (path.parent / "corrupt-sibling.json").write_bytes(b"{broken")
        with patch.object(projects, "due_reminders", side_effect=lambda now, **kw: due(now, self.root, **kw)):
            keys, items, error = nerve._project_deadlines({}, datetime(2026, 12, 12, 9).timestamp(), False)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["project_id"], "aliased")
        self.assertIsNotNone(error)
        self.assertIn("ProjectReadError", error)
        self.assertIn("corrupt-sibling.json: JSONDecodeError", error)

    def test_format_read_error_and_project_deadlines_redact_credential_filenames(self):
        formatted = projects.format_read_error(
            [
                {"file": "password=fixture-only.json", "error": "JSONDecodeError"},
                {"file": "normal.json", "error": "ValueError"},
            ]
        )
        self.assertEqual(formatted, "ProjectReadError (<redacted>: JSONDecodeError, normal.json: ValueError)")

        formatted_extra = projects.format_read_error(
            [
                {"file": "pwd=demo.json", "error": "JSONDecodeError"},
                {"file": "session_id=demo.json", "error": "OSError"},
                {"file": "normal.json", "error": "ValueError"},
            ]
        )
        self.assertEqual(
            formatted_extra,
            "ProjectReadError (<redacted>: JSONDecodeError, <redacted>: OSError, normal.json: ValueError)",
        )

        record = projects.create_project(
            "aliased",
            "带别名项目",
            status="active",
            deadline="2026-12-15",
            root=self.root,
        )
        path = projects.project_path(self.root, "aliased")
        path.write_text(json.dumps(record, ensure_ascii=False, indent=2), encoding="utf-8")
        (path.parent / "pwd=demo.json").write_bytes(b"{broken")
        (path.parent / "session_id=demo.json").write_bytes(b"{broken")
        (path.parent / "corrupt-sibling.json").write_bytes(b"{broken")

        due = projects.due_reminders
        with patch.object(projects, "due_reminders", side_effect=lambda now, **kw: due(now, self.root, **kw)):
            _, items, error = nerve._project_deadlines({}, datetime(2026, 12, 12, 9).timestamp(), False)
        self.assertEqual(len(items), 1)
        self.assertIsNotNone(error)
        self.assertIn("ProjectReadError", error)
        self.assertNotIn("pwd=demo.json", error)
        self.assertNotIn("session_id=demo.json", error)
        self.assertIn("corrupt-sibling.json: JSONDecodeError", error)
        self.assertEqual(error.count("<redacted>: JSONDecodeError"), 2)


if __name__ == "__main__":
    unittest.main()
