"""Tests for the 3-layer outbound quality gate, three-band routing, and multimodal checks."""

from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

if __package__:
    from . import gemini_decision, outbound_gate as gate, state_files, workspace_tracks as tracks
else:
    import gemini_decision
    import outbound_gate as gate
    import state_files
    import workspace_tracks as tracks


def _all_passing_answers(questions: dict[str, dict]) -> dict[str, dict]:
    answers: dict[str, dict] = {}
    for qid, spec in questions.items():
        if spec["type"] == "noul":
            answers[qid] = {"type": "noul", "noul": 0.93, "confidence": 0.93}
        elif spec["type"] == "score":
            max_idx = len(spec["criteria"]) - 1
            probs = {
                str(i): (0.90 if i == max_idx else (0.10 if i == max_idx - 1 else 0.0)) for i in range(max_idx + 1)
            }
            answers[qid] = {
                "type": "score",
                "score": float(max_idx) - 0.10,
                "probabilities": probs,
                "confidence": 0.90,
            }
    return answers


class OutboundGateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_layer1_blocks_missing_empty_privacy_secrets_forbidden_and_card_table(self):
        called = False

        def never_called(_state, _questions):
            nonlocal called
            called = True
            return {"answers": {}}

        missing = self.root / "missing.png"
        empty = self.root / "empty.txt"
        empty.write_bytes(b"")

        r1 = gate.run_outbound_gate(
            gate.OutboundArtifact(content="Clean conclusion first.", file_paths=(missing, empty)),
            decide_fn=never_called,
        )
        self.assertEqual(r1.decision, "REJECT")
        self.assertEqual(r1.stopped_at, "layer1_deterministic")
        self.assertFalse(called)
        self.assertEqual({f.rule_id for f in r1.layer1.findings}, {"L1_MISSING_FILE", "L1_EMPTY_FILE"})

        fake_home = "/Users/exampleuser/secret/note.txt"
        fake_token = "sk-" + "1234567890abcdefghijklmnop"
        r2 = gate.run_outbound_gate(
            gate.OutboundArtifact(content=f"Read {fake_home} with {fake_token}"),
            decide_fn=never_called,
        )
        self.assertEqual(r2.decision, "REJECT")
        self.assertEqual(r2.stopped_at, "layer1_deterministic")
        self.assertNotIn(fake_token, str(r2.to_dict()))
        self.assertFalse(called)

        r3 = gate.run_outbound_gate(
            gate.OutboundArtifact(content="这里做了一个兜底设计。"),
            decide_fn=never_called,
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": "__missing_dqg__"},
        )
        self.assertEqual(r3.decision, "REJECT")
        self.assertEqual(r3.layer1.dqg_backend, "builtin_feishu_markdown")
        self.assertTrue(any(f.rule_id == "L1_FORBIDDEN_TERM" for f in r3.layer1.findings))
        self.assertFalse(called)

        wide_table = "| A | B | C | D |\n| --- | --- | --- | --- |\n| 1 | 2 | 3 | 4 |\n"
        r4 = gate.run_outbound_gate(
            gate.OutboundArtifact(content=wide_table, surface="card"),
            decide_fn=never_called,
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": "__missing_dqg__"},
        )
        self.assertEqual(r4.decision, "REJECT")
        self.assertTrue(any(f.rule_id == "L1_CARD_TABLE_OVERFLOW" for f in r4.layer1.findings))

        proj_dir = self.root / "glossary-proj"
        tracks.init_project_workspace(proj_dir, name="Glossary Test", init_git=False)
        state_files.atomic_write_json(
            proj_dir / "rules" / "glossary.json",
            {
                "version": "1.0",
                "domain": "glossary-test",
                "updated_at": "2026-12-10",
                "entries": [
                    {
                        "term": "CHINEKA",
                        "canonical": "中西卡（CHINEKA）",
                        "forbidden_variants": ["中希卡"],
                        "status": "active",
                    }
                ],
            },
        )
        r5 = gate.run_outbound_gate(
            gate.OutboundArtifact(content="本次提交中希卡联合申报材料。", workspace_dir=proj_dir),
            decide_fn=never_called,
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(r5.decision, "REJECT")
        self.assertTrue(any(f.rule_id == "TERM_FORBIDDEN_VARIANT" for f in r5.layer1.findings))

        def fake_dqg_cli(cmd, **_kwargs):
            return subprocess.CompletedProcess(
                cmd,
                1,
                stdout=json.dumps(
                    {"blocking_issues": [{"rule_id": "DQG_STYLE", "message": "CLI block", "quote": "bad"}]}
                ),
                stderr="",
            )

        r6 = gate.run_outbound_gate(
            gate.OutboundArtifact(content="Normal text"),
            decide_fn=never_called,
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": "dqg", "command_runner": fake_dqg_cli},
        )
        self.assertEqual(r6.decision, "REJECT")
        self.assertEqual(r6.layer1.dqg_backend, "cli")
        self.assertEqual(r6.layer1.findings[0].rule_id, "DQG_STYLE")

    def test_track_question_sets_and_three_band_routing(self):
        seen_adhoc: dict[str, dict] = {}
        seen_proj: dict[str, dict] = {}

        def adhoc_decide(_state, questions):
            seen_adhoc.update(questions)
            return {"answers": _all_passing_answers(questions)}

        res_adhoc = gate.run_outbound_gate(
            gate.OutboundArtifact(content="结论：今天已完成测试。", track="adhoc"),
            decide_fn=adhoc_decide,
        )
        self.assertEqual(res_adhoc.decision, "PASS")
        self.assertTrue(all(q["type"] == "noul" for q in seen_adhoc.values()))
        self.assertEqual(set(seen_adhoc), {"answers_request", "grounded_facts", "clean_readable_prose"})

        proj_dir = self.root / "proj"
        tracks.init_project_workspace(proj_dir, name="Diag Project", init_git=False)

        def proj_pass_decide(_state, questions):
            seen_proj.update(questions)
            return {"answers": _all_passing_answers(questions)}

        res_proj = gate.run_outbound_gate(
            gate.OutboundArtifact(content="结论：诊断报告已完成，请审阅。", workspace_dir=proj_dir),
            decide_fn=proj_pass_decide,
        )
        self.assertEqual(res_proj.decision, "PASS")
        self.assertEqual(res_proj.track, "project")
        self.assertIn("deliverable_completeness", seen_proj)
        self.assertEqual(seen_proj["deliverable_completeness"]["type"], "score")

        # High-confidence fail: REJECT on rework 0 and 1, ESCALATE on rework 2.
        def fail_decide(_state, questions):
            ans = _all_passing_answers(questions)
            ans["grounded_facts"] = {"type": "noul", "noul": 0.12, "confidence": 0.88}
            ans["deliverable_completeness"] = {
                "type": "score",
                "score": 0.45,
                "probabilities": {"0": 0.65, "1": 0.25, "2": 0.10, "3": 0.0},
                "confidence": 0.72,
            }
            return {"answers": ans}

        for rework in (0, 1):
            res_rej = gate.run_outbound_gate(
                gate.OutboundArtifact(content="初步草稿", track="project", rework_count=rework),
                decide_fn=fail_decide,
                dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
            )
            self.assertEqual(res_rej.decision, "REJECT")
            self.assertEqual(res_rej.stopped_at, "layer2_gemini_decision")
            self.assertTrue(any("grounded_facts" in msg for msg in res_rej.rework_feedback))
            self.assertTrue(any("deliverable_completeness" in msg for msg in res_rej.rework_feedback))

        res_max = gate.run_outbound_gate(
            gate.OutboundArtifact(content="初步草稿", track="project", rework_count=2),
            decide_fn=fail_decide,
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(res_max.decision, "ESCALATE")
        self.assertEqual(res_max.stopped_at, "layer3_escalation")
        assert res_max.escalation is not None
        self.assertIn("rework_limit_reached", res_max.escalation.escalation_reasons)

        # Gray zone triggers immediate escalation to Layer 3.
        def gray_decide(_state, questions):
            ans = _all_passing_answers(questions)
            ans["audience_readiness"] = {
                "type": "score",
                "score": 1.75,
                "probabilities": {"0": 0.05, "1": 0.35, "2": 0.40, "3": 0.20},
                "confidence": 0.40,
            }
            return {"answers": ans}

        res_gray = gate.run_outbound_gate(
            gate.OutboundArtifact(content="阶段总结正文。", track="project"),
            decide_fn=gray_decide,
        )
        self.assertEqual(res_gray.decision, "ESCALATE")
        self.assertEqual(res_gray.stopped_at, "layer3_escalation")
        assert res_gray.escalation is not None
        self.assertEqual(res_gray.escalation.recommended_reviewer, "heavy_model")
        self.assertIn("gray_zone_dispute", res_gray.escalation.escalation_reasons)

    def test_multimodal_attachments_high_risk_red_flags_and_api_fallback(self):
        png_path = self.root / "fig.png"
        png_path.write_bytes(b"\x89PNG\r\n\x1a\nfake-image")
        captured: dict[str, object] = {}

        def mm_decide(state, questions, *, media_parts=None, timeout=8.0):
            captured["media_parts"] = media_parts
            captured["questions"] = set(questions)
            return {"answers": _all_passing_answers(questions)}

        res_mm = gate.run_outbound_gate(
            gate.OutboundArtifact(
                content="结论：附图展示当前实验误差分布。",
                track="adhoc",
                media_paths=(png_path,),
            ),
            decide_fn=mm_decide,
        )
        self.assertEqual(res_mm.decision, "PASS")
        self.assertEqual(captured["media_parts"], [png_path])
        self.assertIn("visual_alignment", captured["questions"])

        res_risk = gate.run_outbound_gate(
            gate.OutboundArtifact(
                content="本次报价与预算总额按 12 万元提交。",
                track="project",
                action_tags=("external_send",),
            ),
            decide_fn=mm_decide,
        )
        self.assertEqual(res_risk.decision, "ESCALATE")
        assert res_risk.escalation is not None
        self.assertEqual(res_risk.escalation.recommended_reviewer, "human_owner")
        self.assertIn("🔴", res_risk.escalation.summary_markdown)
        self.assertTrue(any(f.kind == "high_risk" for f in res_risk.escalation.red_flags))

        res_down = gate.run_outbound_gate(
            gate.OutboundArtifact(content="结论：一切正常。", track="adhoc"),
            decide_fn=lambda _s, _q: None,
        )
        self.assertEqual(res_down.decision, "ESCALATE")
        assert res_down.escalation is not None
        self.assertTrue(any(f.kind == "api_unavailable" for f in res_down.escalation.red_flags))

    @unittest.skipUnless(
        os.environ.get("LIVE_GEMINI_DECISION_TEST") == "1" and bool(gemini_decision.resolve_google_api_key()),
        "Opt-in live gemini-decision-1 verification (set LIVE_GEMINI_DECISION_TEST=1 and GEMINI_API_KEY)",
    )
    def test_live_gemini_decision_real_starter_smoke(self):
        starter_doc = Path(__file__).resolve().parents[1] / "templates" / "workspace_starter.md"
        text = starter_doc.read_text(encoding="utf-8")
        res = gate.run_outbound_gate(
            gate.OutboundArtifact(content=text, track="project", title="workspace_starter.md"),
            timeout=10.0,
        )
        self.assertIn(res.decision, ("PASS", "REJECT", "ESCALATE"))
        self.assertTrue(res.layer1.ok)
        self.assertGreaterEqual(len(res.evaluations), 5)

    def test_cli_check_blocks_layer1_failure_with_nonzero_exit(self):
        rc = gate.main(["check", "--content", "包含禁用词兜底", "--track", "adhoc", "--json"])
        self.assertEqual(rc, 1)

    def test_coderabbit_gate_edge_cases_and_media_guard(self):
        with self.assertRaises(ValueError):
            gate.GateThresholds(score_pass_min=0.75, score_reject_max=0.80)
        with self.assertRaises(ValueError):
            gate.GateThresholds(noul_pass_min=0.50, noul_reject_max=0.50)
        with self.assertRaises(ValueError):
            gate.GateThresholds(max_rework_attempts=3)
        with self.assertRaises(ValueError):
            gate.OutboundArtifact(content="ok", rework_count=-1)

        # JSON boolean expect=False must invert noul probability; duplicate base IDs must raise.
        proj_dir = self.root / "proj-rules-edge"
        tracks.init_project_workspace(proj_dir, name="Rules Edge", init_git=False)
        rules_file = proj_dir / "rules" / "project_rules.json"
        rules = json.loads(rules_file.read_text(encoding="utf-8"))
        rules["noul_checks"] = [{"id": "has_jargon", "instructions": "Contains unexplained jargon?", "expect": False}]
        state_files.atomic_write_json(rules_file, rules)

        res_inv = gate.run_outbound_gate(
            gate.OutboundArtifact(content="结论：一切正常。", workspace_dir=proj_dir),
            decide_fn=lambda _s, qs: {
                "answers": {
                    **_all_passing_answers(qs),
                    "has_jargon": {"type": "noul", "noul": 0.95, "confidence": 0.95},
                }
            },
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(res_inv.decision, "REJECT")

        rules["noul_checks"].append({"id": "grounded_facts", "instructions": "override attempt", "expect": True})
        state_files.atomic_write_json(rules_file, rules)
        with self.assertRaises(ValueError):
            gate.run_outbound_gate(
                gate.OutboundArtifact(content="结论：正常。", workspace_dir=proj_dir),
                decide_fn=lambda _s, qs: {"answers": _all_passing_answers(qs)},
                dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
            )

        # REJECT + GRAY must escalate immediately instead of requesting rework.
        res_mixed = gate.run_outbound_gate(
            gate.OutboundArtifact(content="草稿内容。", track="adhoc", rework_count=0),
            decide_fn=lambda _s, _qs: {
                "answers": {
                    "answers_request": {"type": "noul", "noul": 0.10},
                    "grounded_facts": {"type": "noul", "noul": 0.55},
                    "clean_readable_prose": {"type": "noul", "noul": 0.92},
                }
            },
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(res_mixed.decision, "ESCALATE")
        assert res_mixed.escalation is not None
        self.assertIn("gray_zone_dispute", res_mixed.escalation.escalation_reasons)

        # Unsupported or oversized attachment must escalate and never pass visual_alignment.
        bad_media = self.root / "model.bin"
        bad_media.write_bytes(b"binary-data")
        res_media = gate.run_outbound_gate(
            gate.OutboundArtifact(content="附图说明。", track="adhoc", media_paths=(bad_media,)),
            decide_fn=lambda _s, qs: {"answers": _all_passing_answers(qs)},
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(res_media.decision, "ESCALATE")
        assert res_media.escalation is not None
        self.assertIn("model.bin", res_media.escalation.summary_markdown)

        # Card table inside fenced code block is ignored; unclosed bold does not leak secrets; CLI timeout falls back.
        fenced = "说明：\n\n```markdown\n| A | B | C | D |\n| --- | --- | --- | --- |\n| 1 | 2 | 3 | 4 |\n```\n"
        res_fenced = gate.run_outbound_gate(
            gate.OutboundArtifact(content=fenced, surface="card", track="adhoc"),
            decide_fn=lambda _s, qs: {"answers": _all_passing_answers(qs)},
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(res_fenced.decision, "PASS")

        secret_line = "**unclosed bold sk-" + "9999999999999999999999"
        res_bold = gate.run_outbound_gate(
            gate.OutboundArtifact(content=secret_line),
            decide_fn=lambda _s, qs: {"answers": _all_passing_answers(qs)},
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": ""},
        )
        self.assertEqual(res_bold.decision, "REJECT")
        self.assertNotIn("9999999999999999", str(res_bold.to_dict()))

        def timeout_cli(cmd, **_kw):
            raise subprocess.TimeoutExpired(cmd, 10.0)

        res_timeout = gate.run_outbound_gate(
            gate.OutboundArtifact(content="结论：一切正常。", track="adhoc"),
            decide_fn=lambda _s, qs: {"answers": _all_passing_answers(qs)},
            dqg_kwargs={"prefer_python_api": False, "dqg_bin": "dqg", "command_runner": timeout_cli},
        )
        self.assertEqual(res_timeout.decision, "PASS")
        self.assertEqual(res_timeout.layer1.dqg_backend, "builtin_feishu_markdown")


if __name__ == "__main__":
    unittest.main()
