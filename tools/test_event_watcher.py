"""Offline unit tests for event_watcher context window and multimodal forwarding."""

from __future__ import annotations

import json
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

    def test_collect_usage_ledger_emits_truncation_reason_in_diagnostic(self):
        emitted = []
        logger = Mock()
        logger.emit.side_effect = lambda event, **kw: emitted.append((event, kw)) or {"event": event, **kw}
        proc = Mock(
            stdout=json.dumps(
                {
                    "inserted_events": 100,
                    "magpie_pagination": {"truncated": True, "reason": "time_budget", "pages": 60},
                }
            )
        )
        token = nerve._WATCH_LOG.set(logger)
        try:
            with (
                patch.object(nerve.subprocess, "run", return_value=proc),
                patch.object(nerve.pika_observability, "format_json", return_value="{}"),
            ):
                nerve._collect_usage_ledger()
        finally:
            nerve._WATCH_LOG.reset(token)
        self.assertEqual([name for name, _ in emitted], ["maintenance.usage_ledger", "maintenance.usage_ledger.magpie"])
        self.assertEqual(emitted[0][1]["inputs"], {"error_type": None, "count": 100, "status_code": None})
        self.assertEqual(
            emitted[1][1]["inputs"],
            {"error_type": None, "count": 60, "status_code": None, "reason": "time_budget"},
        )

    def test_brain_events_respects_open_tracked_loop_for_short_chatter(self):
        base = 1700000000
        for chat_type in ("p2p", "group"):
            msg_id = f"msg_short_{chat_type}"
            payload = {
                "groups": [
                    {
                        "kind": "messages",
                        "chat_id": f"oc_loop_{chat_type}",
                        "chat_name": "项目群",
                        "items": [
                            {
                                "message_id": msg_id,
                                "sender": "示例同事",
                                "sender_id": "ou_colleague",
                                "chat_type": chat_type,
                                "text": "抓紧来了",
                                "ts": base + 5,
                                "chat_id": f"oc_loop_{chat_type}",
                                "chat_name": "项目群",
                            }
                        ],
                    }
                ]
            }
            with tempfile.TemporaryDirectory() as tmp:
                loops_db = Path(tmp) / "open_loops.sqlite"
                nerve._JEV_TRIAGE_CACHE.clear()
                # Without open loop, default triage_inbox_message filters short chatter without calling decide.
                with patch.object(
                    nerve.jev_client,
                    "decide",
                    return_value={
                        "answers": {
                            "needs_owner_action": {"noul": 0.8},
                            "category": {"choice": "actionable", "confidence": 0.9},
                        }
                    },
                ) as mock_decide:
                    items_no_loop = list(nerve._brain_events(payload, {"messages": base}, loops_db=loops_db))
                    self.assertEqual(items_no_loop, [])
                    mock_decide.assert_not_called()

                    # With an open loop in that chat, the same message is re-evaluated (cache key differs) and kept.
                    nerve.open_loops.add_loop(
                        loops_db,
                        kind="waiting_reply",
                        chat_id=f"oc_loop_{chat_type}",
                        chat_name="项目群",
                        target_person="王老师",
                        topic_summary="确认材料",
                        source_message_id="msg_root",
                        now=base,
                        remind_at=base + 3600,
                    )
                    items_with_loop = list(nerve._brain_events(payload, {"messages": base}, loops_db=loops_db))
                    mock_decide.assert_called_once()
                    self.assertEqual([item["message_id"] for item in items_with_loop], [msg_id])
                    self.assertTrue(items_with_loop[0].get("has_open_loop"))
                    self.assertEqual(items_with_loop[0].get("triage_category"), "actionable")

    def test_brain_events_preserves_media_parts_on_output_event(self):
        base = 1700000000
        media = [{"mime_type": "image/png", "data": "abc"}]
        payload = {
            "groups": [
                {
                    "kind": "messages",
                    "chat_id": "oc_media",
                    "chat_name": "私聊",
                    "items": [
                        {
                            "message_id": "msg_media",
                            "sender": "示例同事",
                            "sender_id": "ou_colleague",
                            "chat_type": "p2p",
                            "text": "[看]",
                            "ts": base + 5,
                            "chat_id": "oc_media",
                            "chat_name": "私聊",
                            "media_parts": media,
                        }
                    ],
                }
            ]
        }
        nerve._JEV_TRIAGE_CACHE.clear()
        decide = Mock(return_value={"actionable": True, "category": "actionable"})
        items = list(nerve._brain_events(payload, {"messages": base}, triage_fn=decide))
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].get("media_parts"), media)


if __name__ == "__main__":
    unittest.main()
