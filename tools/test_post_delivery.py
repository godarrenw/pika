"""Tests for delivery staging, ledger accounting, and 4-step post-delivery pipeline."""

from __future__ import annotations

import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest

if __package__:
    from . import delivery_ledger as ledger_mod, post_delivery as post, workspace_tracks as tracks
else:
    import delivery_ledger as ledger_mod
    import post_delivery as post
    import workspace_tracks as tracks


class PostDeliveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_stage_deliverable_adhoc_vs_project_versioning_and_ledger(self):
        adhoc = self.root / "adhoc"
        tracks.init_adhoc_workspace(adhoc, name="daily-note", date_str="2026-12-10")
        rec_a = ledger_mod.stage_deliverable(
            adhoc,
            title="Daily Summary",
            summary="First daily output",
            content="结论：今日调研已完成。\n",
            deliverable_date="2026-12-10",
            gate_result={"decision": "PASS", "stopped_at": "layer2_gemini_decision"},
        )
        self.assertTrue(rec_a.staged_dir.startswith("deliverables/2026-12-10/v1_"))
        self.assertEqual(rec_a.version, "v1")
        self.assertTrue((adhoc / rec_a.staged_dir / rec_a.files[0].rel_path).is_file())

        proj = self.root / "project"
        tracks.init_project_workspace(
            proj,
            name="Sensor Study",
            cloud_mapping=tracks.CloudMapping(
                feishu_folder_token="fld_proj_101",
                gdrive_rel_path="Archive/SensorStudy",
            ),
            init_git=False,
        )
        extra_fig = self.root / "fig.png"
        extra_fig.write_bytes(b"\x89PNG\r\n\x1a\nimg")
        rec_1 = ledger_mod.stage_deliverable(
            proj,
            title="Monthly Report",
            summary="Version 1",
            content="# Monthly Report\n结论：关键指标正常。\n",
            source_files=(extra_fig,),
        )
        rec_2 = ledger_mod.stage_deliverable(
            proj,
            title="Monthly Report",
            summary="Version 2",
            content="# Monthly Report\n结论：补充附图说明。\n",
        )
        self.assertEqual(rec_1.version, "v1")
        self.assertEqual(rec_2.version, "v2")
        self.assertEqual(len(ledger_mod.list_deliveries(proj)), 2)

    def test_post_delivery_happy_path_dry_run_and_background_execution(self):
        proj = self.root / "proj-ok"
        tracks.init_project_workspace(
            proj,
            name="Demo Archive",
            cloud_mapping=tracks.CloudMapping(
                feishu_folder_token="fld_demo_202",
                gdrive_rel_path="Archive/Demo",
            ),
            init_git=False,
        )
        (proj / "workspace" / "helper_mod.py").write_text(
            '"""Clean module."""\n\n\ndef add(a: int, b: int) -> int:\n    return a + b\n',
            encoding="utf-8",
        )
        (proj / "tmp" / "scratch.txt").write_text("temporary buffer", encoding="utf-8")
        outside_file = self.root / "do_not_delete.txt"
        outside_file.write_text("keep me", encoding="utf-8")

        rec = ledger_mod.stage_deliverable(
            proj,
            title="Status Brief",
            summary="Clean executive update",
            content="结论：本周目标已按计划交付。\n\n下一步：开始下一阶段联调。\n",
        )
        gdrive = self.root / "gdrive"
        gdrive.mkdir()

        feishu_cmds: list[list[str]] = []

        def fake_lark(cmd, **_kwargs):
            feishu_cmds.append(list(cmd))
            return subprocess.CompletedProcess(
                cmd,
                0,
                stdout=json.dumps({"file_token": "file_tok_abc", "url": "https://example.invalid/file_tok_abc"}),
                stderr="",
            )

        dry = post.run_post_delivery(
            proj,
            rec.delivery_id,
            gdrive_root=gdrive,
            temp_paths=(outside_file,),
            corrections=(
                post.CorrectionRecord(
                    source_doc="Status Brief",
                    feedback_text="结论必须放在第一屏第一段。",
                    bad_example="背景铺垫三段后再给结论",
                    good_example="结论：本周目标已按计划交付。",
                ),
            ),
            dry_run=True,
            command_runner=fake_lark,
            ruff_runner=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""),
        )
        self.assertEqual(dry.status, "silent")
        self.assertIn("--dry-run", feishu_cmds[0])
        self.assertTrue((proj / "tmp" / "scratch.txt").is_file())
        self.assertFalse((gdrive / "Archive" / "Demo").exists())
        self.assertTrue(outside_file.is_file())

        feishu_cmds.clear()
        future = post.launch_post_delivery_background(
            proj,
            rec.delivery_id,
            gdrive_root=gdrive,
            temp_paths=(outside_file, proj),
            corrections=(
                post.CorrectionRecord(
                    source_doc="Status Brief",
                    feedback_text="结论必须放在第一屏第一段。",
                ),
                post.CorrectionRecord(
                    source_doc="Status Brief v2",
                    feedback_text="结论必须放在第一屏第一段。",
                ),
            ),
            command_runner=fake_lark,
            ruff_runner=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 0, stdout="", stderr=""),
        )
        report = future.result(timeout=5.0)
        self.assertEqual(report.status, "silent")
        self.assertIn("--as", feishu_cmds[0])
        self.assertEqual(feishu_cmds[0][feishu_cmds[0].index("--as") + 1], "bot")
        self.assertFalse((proj / "tmp" / "scratch.txt").exists())
        self.assertTrue(outside_file.is_file())
        self.assertTrue((proj / "deliverables").is_dir())
        rejected_temps = report.steps["cleanup_and_checks"].data["rejected_temp_paths"]
        self.assertIn(str(outside_file), rejected_temps)
        self.assertIn(str(proj), rejected_temps)

        mirrored = gdrive / "Archive" / "Demo" / rec.delivery_id / rec.files[0].rel_path
        self.assertTrue(mirrored.is_file())
        self.assertEqual(hashlib.sha256(mirrored.read_bytes()).hexdigest(), rec.files[0].sha256)

        stored_delivery = ledger_mod.get_delivery(proj, rec.delivery_id)
        self.assertIsNotNone(stored_delivery["post_delivery"])
        self.assertEqual(stored_delivery["post_delivery"]["feishu_drive"]["status"], "ok")

        cand_path = proj / "rules" / "candidate_rules.json"
        cand_data = json.loads(cand_path.read_text(encoding="utf-8"))
        self.assertEqual(cand_data["candidates"][0]["occurrences"], 2)
        if importlib.util.find_spec("doc_quality_gate") is not None:
            from doc_quality_gate.rules_lifecycle import RuleCandidateStore

            loaded_store = RuleCandidateStore.from_file(cand_path)
            self.assertEqual(loaded_store.candidates[0].occurrences, 2)

    def test_post_delivery_alerts_on_cloud_or_static_check_failure(self):
        proj = self.root / "proj-fail"
        tracks.init_project_workspace(
            proj,
            name="Alert Case",
            cloud_mapping=tracks.CloudMapping(feishu_folder_token="fld_alert_1"),
            init_git=False,
        )
        rec = ledger_mod.stage_deliverable(
            proj,
            title="Bad Draft",
            summary="Contains forbidden term",
            content="这里使用了兜底策略。\n",
        )
        report = post.run_post_delivery(
            proj,
            rec.delivery_id,
            gdrive_root=self.root / "missing-gdrive",
            command_runner=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 1, stdout="", stderr="auth error"),
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(report.status, "alert")
        self.assertIn("feishu_drive", report.alert_summary)
        self.assertIn("gdrive_mirror", report.alert_summary)
        self.assertIn("cleanup_and_checks", report.alert_summary)

        # Ruff failure inside workspace/ and require_feishu=True without token trigger alert.
        proj_ruff = self.root / "proj-ruff"
        tracks.init_project_workspace(proj_ruff, name="Ruff Fail", init_git=False)
        (proj_ruff / "workspace" / "broken.py").write_text("x = 1\n", encoding="utf-8")
        rec_ruff = ledger_mod.stage_deliverable(
            proj_ruff,
            title="Clean Doc",
            summary="Clean markdown",
            content="结论：说明清晰。\n",
        )
        gdrive_ok = self.root / "gdrive-ok"
        gdrive_ok.mkdir()
        alert_ruff = post.run_post_delivery(
            proj_ruff,
            rec_ruff.delivery_id,
            gdrive_root=gdrive_ok,
            require_feishu=True,
            ruff_runner=lambda cmd, **_kw: subprocess.CompletedProcess(cmd, 1, stdout="F401 unused import", stderr=""),
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(alert_ruff.status, "alert")
        self.assertIn("Missing Feishu archive folder token", alert_ruff.steps["feishu_drive"].detail)
        self.assertIn("F401 unused import", alert_ruff.steps["cleanup_and_checks"].detail)

    def test_cli_stage_list_and_post_delivery_dry_run(self):
        proj = self.root / "cli-proj"
        tracks.init_project_workspace(proj, name="CLI Demo", init_git=False)
        src_doc = self.root / "brief.md"
        src_doc.write_text("结论：CLI 测试通过。\n", encoding="utf-8")
        corr_file = self.root / "corrections.jsonl"
        corr_file.write_text(
            json.dumps({"source_doc": "brief.md", "feedback_text": "保留清晰版本号"}, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        self.assertEqual(
            ledger_mod.main(
                [
                    "stage",
                    "--workspace",
                    str(proj),
                    "--title",
                    "CLI Brief",
                    "--summary",
                    "CLI staged",
                    "--content-file",
                    str(src_doc),
                    "--json",
                ]
            ),
            0,
        )
        self.assertEqual(ledger_mod.main(["list", "--workspace", str(proj), "--json"]), 0)
        deliveries = ledger_mod.list_deliveries(proj)
        self.assertEqual(len(deliveries), 1)
        rc = post.main(
            [
                "run",
                "--workspace",
                str(proj),
                "--delivery-id",
                deliveries[0]["delivery_id"],
                "--gdrive-root",
                str(self.root / "gdrive-dry"),
                "--corrections-file",
                str(corr_file),
                "--dry-run",
                "--json",
            ]
        )
        self.assertEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
