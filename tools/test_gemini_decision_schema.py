"""Offline unit tests for gemini-decision-1 score rubric schema and parsing."""

from __future__ import annotations

import base64
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from . import gemini_decision, gemini_decision_schema as schema
else:
    import gemini_decision
    import gemini_decision_schema as schema


class GeminiDecisionScoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def test_build_score_question_bounds_and_validation(self):
        q2 = schema.build_score_question("Rate clarity", ["Poor", "Good"])
        self.assertEqual(q2, {"type": "score", "instructions": "Rate clarity", "criteria": ["Poor", "Good"]})

        levels_255 = [f"L{i}" for i in range(255)]
        q255 = schema.build_score_question("Fine rubric", levels_255)
        self.assertEqual(len(q255["criteria"]), 255)

        q_dict = schema.build_score_question("Dict criteria", {"0": "Low", "1": "Mid", "2": "High"})
        self.assertEqual(q_dict["criteria"], ["Low", "Mid", "High"])

        for bad_criteria in (["Only one"], [f"L{i}" for i in range(256)], ["ok", "  "], {"1": "a", "2": "b"}):
            with self.subTest(count=len(bad_criteria)):
                with self.assertRaises(ValueError):
                    schema.build_score_question("Rate", bad_criteria)

        with self.assertRaises(ValueError):
            schema.build_score_question("  ", ["Poor", "Good"])

    def test_sanitize_questions_handles_score_variants(self):
        cleaned = schema.sanitize_questions_for_gemini(
            {
                "valid_list": {"type": "score", "instructions": "score me", "criteria": ["bad", "ok", "great"], "x": 1},
                "valid_map": {"type": "score", "instructions": "map score", "criteria": {"0": "no", "1": "yes"}},
                "too_short": {"type": "score", "instructions": "one", "criteria": ["single"]},
                "non_contiguous": {"type": "score", "instructions": "gap", "criteria": {"0": "a", "2": "c"}},
                "empty_level": {"type": "score", "instructions": "blank", "criteria": ["a", ""]},
            }
        )
        self.assertEqual(
            cleaned,
            {
                "valid_list": {"type": "score", "instructions": "score me", "criteria": ["bad", "ok", "great"]},
                "valid_map": {"type": "score", "instructions": "map score", "criteria": ["no", "yes"]},
            },
        )

    def test_parse_score_answer_rest_dict_and_sdk_list_formats(self):
        rest_payload = {
            "confidence": 0.6956,
            "score": 2.6607,
            "probabilities": {"3": 0.6956, "1": 0.0290, "2": 0.2724, "0": 0.0030},
            "legend": {"2": "Good", "3": "Excellent", "0": "Poor", "1": "Fair"},
            "type": "score",
        }
        parsed = schema.parse_score_answer(rest_payload)
        self.assertIsNotNone(parsed)
        assert parsed is not None
        self.assertAlmostEqual(parsed.expected_score, 2.6607, places=4)
        self.assertEqual(parsed.max_level, 3)
        self.assertAlmostEqual(parsed.normalized_score, 2.6607 / 3.0, places=5)
        self.assertAlmostEqual(parsed.confidence, 0.6956, places=4)
        self.assertEqual(parsed.legend, {0: "Poor", 1: "Fair", 2: "Good", 3: "Excellent"})
        self.assertEqual(len(parsed.probabilities), 4)
        self.assertAlmostEqual(parsed.level_probabilities[0], 0.0030, places=4)
        self.assertAlmostEqual(parsed.level_probabilities[3], 0.6956, places=4)

        sdk_payload = {"probabilities": [0.1, 0.2, 0.7]}
        parsed_sdk = schema.parse_score_answer(sdk_payload, criteria=["Low", "Medium", "High"])
        self.assertIsNotNone(parsed_sdk)
        assert parsed_sdk is not None
        self.assertAlmostEqual(parsed_sdk.expected_score, 1.6, places=6)
        self.assertAlmostEqual(parsed_sdk.normalized_score, 0.8, places=6)
        self.assertAlmostEqual(parsed_sdk.confidence, 0.7, places=6)
        self.assertEqual(parsed_sdk.legend, {0: "Low", 1: "Medium", 2: "High"})

    def test_parse_score_answer_rejects_malformed_inputs(self):
        bad_cases = [
            {},
            {"probabilities": [1.0]},
            {"probabilities": [0.0, 0.0]},
            {"probabilities": [0.5, float("nan")]},
            {"probabilities": [True, 0.5]},
            {"probabilities": [0.2, 0.8], "score": 5.0},
            {"probabilities": {"-1": 0.5, "0": 0.5}},
            {"probabilities": {"abc": 1.0}},
        ]
        for idx, case in enumerate(bad_cases):
            with self.subTest(case=idx):
                self.assertIsNone(schema.parse_score_answer(case))

        self.assertIsNone(
            schema.parse_score_answer({"probabilities": [0.0, 1.0], "score": 1}, criteria=["a", "b", "c", "d"])
        )
        self.assertIsNone(
            schema.parse_score_answer({"probabilities": {"0": 0.5, "4": 0.5}}, criteria=["a", "b", "c", "d"])
        )
        self.assertIsNone(
            schema.parse_score_answer({"probabilities": [0.2, 0.8], "legend": {"2": "extra"}}, criteria=["a", "b"])
        )
        self.assertIsNone(schema.parse_score_answer({"probabilities": [0.2, 0.8], "score": 10**400}))
        with self.assertRaises(ValueError):
            schema.build_choice_question("Pick one", {"ok": "A", " ok ": "B"})

    def test_parse_decision_answers_mixed_types_and_decide_gemini_multimodal(self):
        img = self.root / "chart.png"
        img.write_bytes(b"\x89PNG\r\n\x1a\nchart")
        pdf = self.root / "appendix.pdf"
        pdf.write_bytes(b"%PDF-1.4\n%%EOF\n")

        questions = {
            "is_grounded": schema.build_noul_question("Are claims backed by evidence?"),
            "tone": schema.build_choice_question("Pick tone", {"formal": "Formal", "casual": "Casual"}),
            "completeness": schema.build_score_question(
                "Rate completeness", ["Missing", "Partial", "Mostly complete", "Complete"]
            ),
        }
        api_response = {
            "answers": {
                "is_grounded": {"type": "noul", "noul": 0.94, "confidence": 0.94},
                "tone": {
                    "type": "choice",
                    "choice": "formal",
                    "probabilities": {"formal": 0.88, "casual": 0.12},
                    "confidence": 0.88,
                },
                "completeness": {
                    "type": "score",
                    "score": 2.8,
                    "probabilities": {"0": 0.0, "1": 0.05, "2": 0.10, "3": 0.85},
                    "confidence": 0.85,
                },
            }
        }

        with patch.object(gemini_decision.urllib.request, "build_opener") as build_opener:
            build_opener.return_value.open.return_value = io.BytesIO(json.dumps(api_response).encode("utf-8"))
            resp = gemini_decision.decide_gemini(
                {"text": "See chart and appendix"},
                questions,
                media_parts=[img, pdf],
                api_key="synthetic-test-key",
            )

        self.assertIsNotNone(resp)
        assert resp is not None
        req = build_opener.return_value.open.call_args.args[0]
        sent = json.loads(req.data.decode("utf-8"))
        self.assertEqual(sent["questions"]["completeness"]["type"], "score")
        self.assertEqual(len(sent["questions"]["completeness"]["criteria"]), 4)
        self.assertEqual(sent["input"][1]["type"], "image")
        self.assertEqual(base64.b64decode(sent["input"][1]["data"]), b"\x89PNG\r\n\x1a\nchart")
        self.assertEqual(sent["input"][2]["type"], "document")

        parsed = gemini_decision.parse_decision_answers(resp, questions=questions)
        self.assertIsInstance(parsed["is_grounded"], schema.NoulAnswer)
        self.assertIsInstance(parsed["tone"], schema.ChoiceAnswer)
        self.assertIsInstance(parsed["completeness"], schema.ScoreAnswer)
        score_ans = parsed["completeness"]
        assert isinstance(score_ans, schema.ScoreAnswer)
        self.assertAlmostEqual(score_ans.expected_score, 2.8, places=4)
        self.assertAlmostEqual(score_ans.normalized_score, 2.8 / 3.0, places=4)


if __name__ == "__main__":
    unittest.main()
