"""Offline unit tests for inbox triage bare-emoji and ultra-short chatter pre-filter."""

from __future__ import annotations

import unittest
from unittest.mock import Mock

if __package__:
    from . import jev_client, triage_prefilter
else:
    import jev_client
    import triage_prefilter


class TriagePrefilterTests(unittest.TestCase):
    @staticmethod
    def _vote(choice: str = "actionable", conf: float = 0.9, noul: float = 0.8) -> dict:
        return {
            "answers": {
                "needs_owner_action": {"noul": noul},
                "category": {"choice": choice, "confidence": conf},
            }
        }

    def test_bare_emoji_and_ultra_short_chatter_filtered_while_directives_kept(self):
        for noise in (
            "[看]",
            "[捂脸]",
            "[强]",
            "[看][捂脸]",
            "@示例用户 [看]",
            "@_user_1 [强]",
            "👀",
            "😂😂",
            "@示例用户 👍",
            "抓紧来了",
            "去他办公室",
            "马上到",
            "在路上",
            "等一下",
        ):
            with self.subTest(noise=noise):
                self.assertTrue(triage_prefilter.is_low_info_ack(noise), msg=noise)
                decide = Mock(side_effect=AssertionError("unexpected model call"))
                res = jev_client.triage_inbox_message(
                    sender="示例同事",
                    chat_name="实验群",
                    text=noise,
                    reasons=["重要联系人"],
                    decide_fn=decide,
                )
                self.assertEqual((res["actionable"], res["category"], res["source"]), (False, "casual_ack", "rule"))

        for actionable in (
            "[图片]",
            "[文件]",
            "[语音]",
            "[发一下]",
            "[明早交]",
            "[周五之前]",
            "周五前交",
            "明早交",
            "发一下",
            "请确认",
            "去吗",
            "在吗",
            "来了？",
            "看附件",
        ):
            with self.subTest(actionable=actionable):
                self.assertFalse(triage_prefilter.is_low_info_ack(actionable), msg=actionable)
                res = jev_client.triage_inbox_message(
                    sender="示例同事",
                    chat_name="实验群",
                    text=actionable,
                    reasons=["截止日"] if "之前" in actionable or "前交" in actionable else ["重要联系人"],
                    decide_fn=lambda *_: self._vote("actionable"),
                )
                self.assertTrue(res["actionable"], msg=actionable)
                self.assertNotEqual(res["category"], "casual_ack", msg=actionable)

        with_media = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="实验群",
            text="[看]",
            reasons=["重要联系人"],
            media_parts=[{"mime_type": "image/png", "data": "abc"}],
            decide_fn=lambda *_: self._vote("actionable"),
        )
        self.assertTrue(with_media["actionable"])

        with_loop = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="实验群",
            text="抓紧来了",
            reasons=["重要联系人"],
            has_open_loop=True,
            decide_fn=lambda *_: self._vote("actionable"),
        )
        self.assertTrue(with_loop["actionable"])

        self.assertTrue(
            triage_prefilter.is_low_info_lark_event(
                {"kind": "lark_update", "summary": "抓紧来了"},
                lambda item: item["summary"],
            )
        )
        self.assertFalse(
            triage_prefilter.is_low_info_lark_event(
                {"kind": "lark_update", "summary": "抓紧来了", "has_open_loop": True},
                lambda item: item["summary"],
            )
        )


if __name__ == "__main__":
    unittest.main()
