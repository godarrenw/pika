"""Tests for starter template, two-track workspace scaffold, and lossless promotion."""

from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import re
import tempfile
import unittest

if __package__:
    from . import state_files, workspace_starter, workspace_tracks
else:
    import state_files
    import workspace_starter
    import workspace_tracks


class WorkspaceTracksTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_starter_template_rendering_and_privacy_safety(self):
        rendered = workspace_starter.render_starter_template(track="project", workspace_name="Demo Project")
        self.assertIn("Demo Project", rendered)
        self.assertIn("project", rendered)
        self.assertIn("deliverables/", rendered)
        self.assertIn("ledger.json", rendered)
        self.assertNotRegex(rendered, r"(?:ou|oc|on)_[0-9a-f]{16,}")
        self.assertIsNone(re.search(r"/Users/[A-Za-z0-9_.-]+", rendered))

    def test_init_adhoc_workspace_layout(self):
        adhoc_dir = self.root / "adhoc"
        manifest = workspace_tracks.init_adhoc_workspace(adhoc_dir, name="quick-check", date_str="2026-12-10")
        self.assertEqual(manifest.track, "adhoc")
        self.assertFalse(manifest.git_initialized)
        self.assertTrue((adhoc_dir / "deliverables" / "2026-12-10").is_dir())
        self.assertTrue((adhoc_dir / "tmp").is_dir())
        self.assertTrue((adhoc_dir / "STARTER_RULES.md").is_file())
        self.assertFalse((adhoc_dir / "rules").exists())
        self.assertFalse((adhoc_dir / ".git").exists())

        ledger = json.loads((adhoc_dir / "ledger.json").read_text(encoding="utf-8"))
        self.assertEqual(ledger["track"], "adhoc")
        self.assertEqual(ledger["deliveries"], [])

    def test_init_project_workspace_creates_git_and_dqg_compatible_glossary(self):
        project_dir = self.root / "proj-alpha"
        manifest = workspace_tracks.init_project_workspace(
            project_dir,
            name="Project Alpha",
            cloud_mapping=workspace_tracks.CloudMapping(
                feishu_folder_token="fld_synthetic_123",
                gdrive_rel_path="Archive/Alpha",
            ),
            init_git=True,
            initial_commit=True,
        )
        self.assertEqual(manifest.track, "project")
        self.assertTrue(manifest.git_initialized)
        self.assertTrue((project_dir / ".git").is_dir())
        self.assertTrue((project_dir / "workspace").is_dir())
        self.assertTrue((project_dir / "deliverables").is_dir())
        self.assertTrue((project_dir / "rules" / "project_rules.json").is_file())

        glossary_path = project_dir / "rules" / "glossary.json"
        glossary_data = json.loads(glossary_path.read_text(encoding="utf-8"))
        self.assertEqual(glossary_data["version"], "1.0")
        self.assertEqual(glossary_data["entries"], [])
        if importlib.util.find_spec("doc_quality_gate") is not None:
            from doc_quality_gate.knowledge import TerminologyGlossary

            loaded = TerminologyGlossary.from_file(glossary_path)
            self.assertEqual(loaded.domain, "Project-Alpha")

    def test_promote_adhoc_to_project_is_lossless_and_tracks_cloud_mapping(self):
        adhoc_dir = self.root / "adhoc-work"
        workspace_tracks.init_adhoc_workspace(adhoc_dir, name="sensor-study", date_str="2026-12-10")

        notes = adhoc_dir / "notes" / "draft.md"
        notes.parent.mkdir(parents=True, exist_ok=True)
        notes.write_text("# Working notes\nSample finding 42.\n", encoding="utf-8")

        deliverable = adhoc_dir / "deliverables" / "2026-12-10" / "v1_summary" / "report.md"
        deliverable.parent.mkdir(parents=True, exist_ok=True)
        deliverable.write_text("# Final Summary\nConclusion first.\n", encoding="utf-8")
        expected_deliv_sha = hashlib.sha256(deliverable.read_bytes()).hexdigest()
        expected_note_sha = hashlib.sha256(notes.read_bytes()).hexdigest()

        (adhoc_dir / "tmp" / "scratch.tmp").write_text("temp scratch", encoding="utf-8")
        state_files.atomic_write_json(
            adhoc_dir / "preferences.json",
            {"tone": "concise", "audience": "engineering"},
        )
        ledger = json.loads((adhoc_dir / "ledger.json").read_text(encoding="utf-8"))
        ledger["deliveries"].append(
            {
                "delivery_id": "deliv-1",
                "title": "Sensor Summary",
                "version": "v1",
                "staged_dir": "deliverables/2026-12-10/v1_summary",
                "created_at": "2026-12-10T08:00:00Z",
            }
        )
        state_files.atomic_write_json(adhoc_dir / "ledger.json", ledger)

        project_dir = self.root / "project-sensor"
        report = workspace_tracks.promote_adhoc_to_project(
            adhoc_dir,
            project_dir,
            project_name="Sensor Diagnostics",
            cloud_mapping=workspace_tracks.CloudMapping(
                feishu_folder_token="fld_proj_999",
                feishu_path="Projects/Sensor-Diagnostics",
                gdrive_rel_path="PikaArchive/project/Sensor-Diagnostics",
            ),
            init_git=False,
        )

        self.assertEqual(report.ledger_entries_migrated, 1)
        self.assertTrue(report.preferences_migrated)
        self.assertIn("2026-12-10/v1_summary/report.md", report.deliverables_copied)
        self.assertIn("notes/draft.md", report.workspace_files_copied)
        self.assertFalse((project_dir / "workspace" / "imported_from_adhoc" / "tmp" / "scratch.tmp").exists())

        copied_deliv = project_dir / "deliverables" / "2026-12-10" / "v1_summary" / "report.md"
        copied_note = project_dir / "workspace" / "imported_from_adhoc" / "notes" / "draft.md"
        self.assertEqual(hashlib.sha256(copied_deliv.read_bytes()).hexdigest(), expected_deliv_sha)
        self.assertEqual(hashlib.sha256(copied_note.read_bytes()).hexdigest(), expected_note_sha)

        rules = json.loads((project_dir / "rules" / "project_rules.json").read_text(encoding="utf-8"))
        self.assertEqual(rules["preferences"], {"tone": "concise", "audience": "engineering"})
        self.assertEqual(rules["cloud_mapping"]["feishu_folder_token"], "fld_proj_999")

        target_ledger = json.loads((project_dir / "ledger.json").read_text(encoding="utf-8"))
        self.assertEqual(len(target_ledger["deliveries"]), 1)
        self.assertEqual(target_ledger["promotions"][0]["cloud_mapping"]["feishu_folder_token"], "fld_proj_999")

        source_manifest = workspace_tracks.load_workspace_manifest(adhoc_dir)
        self.assertEqual(source_manifest.promoted_to, str(project_dir.resolve()))

        with self.assertRaises(ValueError):
            workspace_tracks.promote_adhoc_to_project(adhoc_dir, project_dir, init_git=False)

    def test_cli_init_promote_inspect_roundtrip(self):
        adhoc_dir = self.root / "cli-adhoc"
        project_dir = self.root / "cli-proj"
        self.assertEqual(
            workspace_tracks.main(
                ["init", "--track", "adhoc", "--path", str(adhoc_dir), "--name", "cli-task", "--date", "2026-12-10"]
            ),
            0,
        )
        self.assertEqual(
            workspace_tracks.main(
                [
                    "promote",
                    "--source",
                    str(adhoc_dir),
                    "--target",
                    str(project_dir),
                    "--name",
                    "CLI Project",
                    "--no-git",
                ]
            ),
            0,
        )
        self.assertEqual(workspace_tracks.main(["inspect", "--path", str(project_dir), "--json"]), 0)


if __name__ == "__main__":
    unittest.main()
