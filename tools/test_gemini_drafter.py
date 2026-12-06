import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tools import gemini_drafter as drafts


class DraftTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name) / "samples.jsonl"
        patcher = patch.object(drafts, "STYLE_PATH", self.path)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_feedback_and_role_filter(self):
        for index in range(7):
            sample = drafts.record_style_feedback(
                "详见 /tmp/test/path 和 ou_abcdef", f"修改稿{index}", recipient_role="advisor"
            )
        drafts.record_style_feedback("客套", "学生专属例子", recipient_role="student")
        self.assertEqual(sample["before_text"], "详见 [路径] 和 [ID]")
        with self.path.open("a") as stream:
            stream.write("{\n")
        generator = Mock(return_value=" 老师，我先核对。 ")
        result = drafts.draft_outbound_message("老师问什么时候交", recipient_role="advisor", generator_fn=generator)
        self.assertEqual(result["text"], "老师，我先核对。")
        prompt = generator.call_args.args[0]
        for expected in ["修改稿2", "修改稿6", "老师称呼"]:
            self.assertIn(expected, prompt)
        for absent in ["修改稿1", "学生专属例子", "/tmp/test", "ou_abcdef"]:
            self.assertNotIn(absent, prompt)

    def test_rewrite(self):
        generator = Mock(return_value="周四见。")
        self.assertEqual(
            drafts.rewrite_for_feedback("安排周四会面", "味太冲", generator_fn=generator)["text"], "周四见。"
        )
        self.assertIn("味太冲", generator.call_args.args[0])
        generator.side_effect = TimeoutError()
        result = drafts.rewrite_for_feedback("保留原稿", "短点", generator_fn=generator)
        self.assertTrue(result["needs_review"])
        self.assertEqual(result["text"], "保留原稿")

    def test_missing_configuration(self):
        with patch.dict("os.environ", {}, clear=True), patch("urllib.request.urlopen") as network:
            result = drafts.draft_outbound_message("进展如何")
            network.assert_not_called()
        self.assertEqual((result["text"], result["source"]), ("", "fallback"))

    def test_magpie_uses_five_recent_edits_across_roles_and_falls_back(self):
        for index in range(6):
            drafts.record_style_feedback("原稿", f"改后{index}", recipient_role="student")
        with patch.dict("os.environ", {}, clear=True), patch.object(drafts.workspace_atlas, "_model") as model:
            model.return_value = {"text": "周四见。"}
            result = drafts.draft_outbound_message("确认周四见面")
            self.assertEqual((result["text"], result["source"]), ("周四见。", "magpie_short_draft"))
            self.assertIn("改后1", model.call_args.args[0])
            self.assertNotIn("改后0", model.call_args.args[0])
            model.side_effect = TimeoutError()
            self.assertTrue(drafts.draft_outbound_message("确认周四见面")["needs_review"])

    def test_api_thoughts_and_empty_results(self):
        response = {
            "candidates": [
                {
                    "finishReason": "STOP",
                    "content": {"parts": [{"thought": True, "text": "思考"}, {"text": "明天见。"}]},
                }
            ]
        }
        with (
            patch.dict("os.environ", {"GEMINI_API_KEY": "mock", "PIKA_GEMINI_MODEL": "gemini-test"}),
            patch("urllib.request.urlopen", return_value=io.BytesIO(json.dumps(response).encode())),
        ):
            result = drafts.draft_outbound_message("明天见")
        self.assertEqual((result["text"], result["source"]), ("明天见。", "gemini_api"))
        self.assertTrue(drafts.draft_outbound_message("安排", generator_fn=lambda _: " ")["needs_review"])
