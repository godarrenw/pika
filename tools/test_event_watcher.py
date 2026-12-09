"""Offline unit tests for event_watcher context window and multimodal forwarding."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import event_watcher as nerve, worker_delivery
else:
    import event_watcher as nerve
    import worker_delivery


class EventWatcherContextTests(unittest.TestCase):
    def setUp(self):
        nerve.clear_triage_cache()
        self.addCleanup(nerve.clear_triage_cache)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for patcher in (
            patch.object(nerve, "BRIDGE_DB", self.root / "missing-bridge.sqlite"),
            patch.object(worker_delivery, "BRIDGE_DB", self.root / "missing-bridge.sqlite"),
            patch.object(nerve, "RECENT_CONTEXT_LIMIT", 25),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_recent_context_limit_is_25(self):
        self.assertEqual(nerve.RECENT_CONTEXT_LIMIT, 25)

    def test_context_index_chronological_25_window_and_older_reply(self):
        base = 1_700_000_000
        # Interleave messages out of chronological order and add a second chat as noise.
        rows = [
            {"message_id": f"m_{i}", "sender": "同事", "text": f"消息{i}-" + ("x" * 150), "ts": base + i * 10}
            for i in range(34, -1, -1)
        ]
        rows[-1] = {"message_id": "m_0", "sender": "示例用户", "text": "最早的约定事项", "ts": base}
        rows.append(
            {
                "message_id": "m_target",
                "sender": "示例同事",
                "text": "这事怎么确认？",
                "ts": base + 350,
                "reply_to": "m_0",
            }
        )
        payload = {
            "groups": [
                {
                    "kind": "messages",
                    "chat_id": "oc_other",
                    "chat_name": "无关群",
                    "items": [{"text": "噪音", "ts": base}],
                },
                {"kind": "messages", "chat_id": "oc_target", "chat_name": "核心群", "items": rows},
            ],
            "needs_attention": [],
        }
        index = nerve._build_chat_context_index(payload)
        recent, reply_sender = nerve._recent_context_for(
            index,
            chat_key="oc_target",
            message_id="m_target",
            stamp=base + 350,
            sender_name="示例同事",
            body="这事怎么确认？",
            reply_to_id="m_0",
        )
        self.assertEqual(len(recent), 25)
        self.assertEqual(reply_sender, "示例用户")
        self.assertEqual(recent[0], "示例用户: 最早的约定事项")
        self.assertTrue(recent[1].startswith("同事: 消息11-"))
        self.assertTrue(recent[-1].startswith("同事: 消息34-"))
        # _build_chat_context_index truncates each body to 120 chars before prefixing sender.
        self.assertLessEqual(len(recent[-1]), len("同事: ") + 120)

    def test_brain_events_forwards_25_context_and_media_parts(self):
        base = 1_700_000_000
        rows = [
            {"message_id": f"hist_{i}", "sender": "同事", "text": f"历史背景{i}", "ts": base + i} for i in range(28)
        ]
        media = [{"type": "image", "mime_type": "image/png", "data": "AA=="}]
        rows.append(
            {
                "message_id": "target_img",
                "sender": "示例同事",
                "text": "请看图",
                "ts": base + 30,
                "media_parts": media,
            }
        )
        payload = {
            "groups": [{"kind": "messages", "chat_id": "oc_lab", "chat_name": "实验群", "items": rows}],
            "needs_attention": [],
        }
        decide = Mock(return_value={"actionable": True, "category": "actionable"})
        items = list(nerve._brain_events(payload, {"messages": base}, triage_fn=decide))
        self.assertEqual([item["message_id"] for item in items], ["target_img"])
        decide.assert_called_once()
        kwargs = decide.call_args.kwargs
        self.assertEqual(len(kwargs["recent_context"]), 25)
        self.assertEqual(kwargs["recent_context"][0], "同事: 历史背景3")
        self.assertEqual(kwargs["recent_context"][-1], "同事: 历史背景27")
        self.assertEqual(kwargs["media_parts"], media)


if __name__ == "__main__":
    unittest.main()
