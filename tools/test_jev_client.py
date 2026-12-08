"""Offline unit tests for jev_client SystemOne decision gate."""

from __future__ import annotations

import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import urllib.error

if __package__:
    from . import jev_client
else:
    import jev_client


class JevClientTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)

    def test_failed_request_uses_sentinel_diagnostic_hook(self):
        path = Path(self.temp.name) / "sentinel.jsonl"

        def emit(event, **fields):
            path.write_text(json.dumps({"event": event, **fields}), encoding="utf-8")

        with (
            patch.dict(jev_client.os.environ, {"PIKA_DECISION_BACKEND": "jev"}),
            patch.object(jev_client, "diagnostic_hook", emit),
            patch.object(jev_client.urllib.request, "build_opener") as build,
        ):
            build.return_value.open.side_effect = TimeoutError()
            self.assertIsNone(jev_client.decide({}, {}))
        self.assertEqual(json.loads(path.read_text()), {"event": "jev.error", "error_type": "TimeoutError"})

    def test_low_info_ack_detector(self):
        for text in ("@示例用户 哦哦", "@示例用户收到", "收到！", "好的谢谢", "真不错", "哈哈哈", "@_user_1 👌", "..."):
            self.assertTrue(jev_client.is_low_info_ack(text), msg=text)
        for text in (
            "",
            "@示例用户",
            "@示例用户！",
            "@_user_1",
            "@示例同事",
            "@示例用户 你升级版具体干啥了，发个prompt",
            "收到，麻烦今天下午提交材料",
            "可以吗？",
            "看看 https://example.com",
            "@示例用户看看这张图",
            "ok@example.org",
        ):
            self.assertFalse(jev_client.is_low_info_ack(text), msg=text)

    @patch.object(jev_client.urllib.request, "build_opener")
    @patch.object(jev_client.urllib.request, "ProxyHandler")
    def test_decide_bypasses_proxy_and_fails_open(self, handler, build):
        opener = build.return_value
        opener.open.return_value = io.BytesIO(
            json.dumps({"model": "jev-1.14", "answers": {"ok": {"type": "noul", "noul": 0.1}}}).encode()
        )
        with patch.dict(jev_client.os.environ, {"PIKA_DECISION_BACKEND": "jev"}):
            res = jev_client.decide({"text": "hello"}, {"ok": {"type": "noul", "instructions": "test"}})
            self.assertEqual(res["answers"]["ok"]["noul"], 0.1)
            handler.assert_called_once_with({})
            build.assert_called_once_with(handler.return_value)
            req = opener.open.call_args.args[0]
            self.assertEqual(req.full_url, jev_client.SYSTEMONE_URL)
            self.assertEqual(opener.open.call_args.kwargs["timeout"], jev_client.DEFAULT_TIMEOUT)

            error_body = io.BytesIO(b"bad")
            opener.open.side_effect = urllib.error.HTTPError(jev_client.SYSTEMONE_URL, 502, "bad", {}, error_body)
            with patch("sys.stderr", new=io.StringIO()):
                self.assertIsNone(jev_client.decide({"text": "x"}, {}))
            self.assertTrue(error_body.closed)

            opener.open.side_effect = TimeoutError("timed out")
            with patch("sys.stderr", new=io.StringIO()):
                self.assertIsNone(jev_client.decide({"text": "x"}, {}))

    def test_triage_routes_rule_jev_and_fail_open(self):
        # 1. Deterministic ack skips Jev entirely
        called = []
        r1 = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="AI Cubers",
            text="@示例用户 哦哦",
            reasons=["重要联系人"],
            decide_fn=lambda s, q: called.append(1),
        )
        self.assertEqual((r1["actionable"], r1["source"]), (False, "rule"))
        self.assertEqual(called, [])

        # 2. Explicit deadline/assignment passes through without dropping
        r2 = jev_client.triage_inbox_message(
            sender="王老师",
            chat_name="项目群",
            text="周五前发我报告",
            reasons=["重要联系人", "截止日"],
            decide_fn=lambda s, q: {
                "answers": {
                    "needs_owner_action": {"noul": 0.05},
                    "category": {"choice": "casual_ack", "confidence": 0.99},
                }
            },
        )
        self.assertEqual((r2["actionable"], r2["source"]), (True, "rule"))

        # 3. Jev drops casual_ack & @Pika bot task, keeps actionable
        r3 = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="AI Cubers",
            text="这个方案挺有意思啊",
            reasons=["重要联系人"],
            decide_fn=lambda s, q: {
                "answers": {
                    "needs_owner_action": {"noul": 0.1},
                    "category": {"choice": "casual_ack", "confidence": 0.92},
                }
            },
        )
        self.assertEqual((r3["actionable"], r3["source"]), (False, "jev"))

        r4 = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="AI Cubers",
            text="@Pika 帮我查一下日志",
            reasons=["重要联系人"],
            decide_fn=lambda s, q: {
                "answers": {
                    "needs_owner_action": {"noul": 0.3},
                    "category": {"choice": "already_bot_task", "confidence": 0.85},
                }
            },
        )
        self.assertEqual((r4["actionable"], r4["source"], r4["category"]), (False, "jev", "already_bot_task"))

        r5 = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="AI Cubers",
            text="@示例用户 发个prompt，我转发给我的bot",
            reasons=["重要联系人"],
            decide_fn=lambda s, q: {
                "answers": {
                    "needs_owner_action": {"noul": 0.91},
                    "category": {"choice": "actionable", "confidence": 1.0},
                }
            },
        )
        self.assertEqual((r5["actionable"], r5["source"]), (True, "jev"))

        # 4. Fail-open on backend failure
        r6 = jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="AI Cubers",
            text="讨论一下下周安排",
            reasons=["重要联系人"],
            decide_fn=lambda s, q: None,
        )
        self.assertEqual((r6["actionable"], r6["source"]), (True, "fallback"))

    def test_bot_delegation_preserves_owner_action(self):
        dual = "@Pika 查日志 @示例用户 看方案"
        for text, bot_handled, noul, actionable, reasons in (
            ("@Pika 查日志", False, 0.75, True, []),
            ("@Pika 查日志", False, 0.45, True, []),
            (dual, False, 0.2, True, ["直接点名"]),
            (dual, True, 0.2, False, ["直接点名"]),
            (dual, True, 0.5, True, ["直接点名"]),
        ):
            with self.subTest(text=text, bot_handled=bot_handled, noul=noul):
                decision = jev_client.triage_inbox_message(
                    sender="同事",
                    chat_name="实验群",
                    text=text,
                    reasons=reasons,
                    bot_handled=bot_handled,
                    decide_fn=lambda state, questions: {
                        "answers": {
                            "needs_owner_action": {"noul": noul},
                            "category": {"choice": "already_bot_task", "confidence": 0.95},
                        }
                    },
                )
                self.assertEqual(decision["actionable"], actionable)

    def test_pika_boundary_and_group_assignment_fast_path(self):
        for text, chat_type, noul, actionable, source in (
            ("@Pika 请提交进展", "group", 0.2, False, "jev"),
            ("@Pika请整理结果", "group", 0.2, False, "jev"),
            ("@Pika请整理结果", "group", 0.45, True, "jev"),
            ("@Pika请整理结果", "group", None, True, "fallback"),
            ("@Pika 查日志，@示例用户 请提交进展", "group", 0.2, True, "rule"),
            ("@Pika 请提交进展", "p2p", 0.2, True, "rule"),
            ("@PikaExtra 请提交进展", "group", 0.2, False, "rule"),
        ):
            with self.subTest(text=text, chat_type=chat_type, noul=noul):
                decide = Mock(
                    return_value=None
                    if noul is None
                    else {
                        "answers": {
                            "needs_owner_action": {"noul": noul},
                            "category": {"choice": "already_bot_task", "confidence": 0.95},
                        }
                    }
                )
                result = jev_client.triage_inbox_message(
                    sender="同事",
                    chat_name="实验群",
                    text=text,
                    reasons=["明确交办"],
                    chat_type=chat_type,
                    decide_fn=decide,
                )
                self.assertEqual((result["actionable"], result["source"]), (actionable, source))
                self.assertEqual(decide.call_count, 0 if source == "rule" else 1)

    def test_owner_mention_after_chinese_survives_low_bot_task_vote(self):
        for reason, source in (("重要联系人", "jev"), ("明确交办", "rule")):
            with self.subTest(reason=reason):
                decide = Mock(
                    return_value={
                        "answers": {
                            "needs_owner_action": {"noul": 0.1},
                            "category": {"choice": "already_bot_task", "confidence": 0.95},
                        }
                    }
                )
                result = jev_client.triage_inbox_message(
                    sender="同事",
                    chat_name="实验群",
                    text="@Pika整理纪要，另请@示例用户提交进展",
                    reasons=[reason],
                    chat_type="group",
                    decide_fn=decide,
                )
                self.assertEqual((result["actionable"], result["source"]), (True, source))
                self.assertEqual(decide.call_count, 1 if source == "jev" else 0)

    def test_triage_retains_message_with_invalid_systemone_answers(self):
        for needs, category in (
            (["bad"], {"choice": "casual_ack", "confidence": 1}),
            ({"noul": 0}, "casual_ack"),
            ({"noul": -1}, {"choice": "casual_ack", "confidence": 0.99}),
            ({"noul": 0}, {"choice": "casual_ack", "confidence": "inf"}),
            ({"noul": False}, {"choice": "casual_ack", "confidence": 1}),
            ({"noul": 0}, {"choice": ["casual_ack"], "confidence": 1}),
        ):
            with self.subTest(needs=needs, category=category):
                result = jev_client.triage_inbox_message(
                    sender="示例同事",
                    chat_name="实验群",
                    text="看看这张图",
                    reasons=["重要联系人"],
                    decide_fn=lambda *_: {"answers": {"needs_owner_action": needs, "category": category}},
                )
                self.assertEqual((result["actionable"], result["source"]), (True, "fallback"))

    @staticmethod
    def vote(category, confidence=0.95, noul=0.1):
        return {
            "answers": {
                "needs_owner_action": {"noul": noul},
                "category": {"choice": category, "confidence": confidence},
            }
        }

    def triage(self, text, *, decide=None, reasons=("重要联系人",), **kwargs):
        return jev_client.triage_inbox_message(
            sender="示例同事",
            chat_name="实验群",
            text=text,
            reasons=reasons,
            decide_fn=decide if decide is not None else Mock(return_value=None),
            **kwargs,
        )

    def test_tier_one_filters_other_bots_before_assignment(self):
        with patch.dict(jev_client.os.environ, {"PIKA_KNOWN_BOTS": " ,  MyHelper, "}):
            cases = (
                [
                    (text, {})
                    for text in (
                        "@samplebot 把刚才这个同步一下",
                        "@samplebot请提交进展",
                        "@bot 查一下",
                        "@agent 跑一下",
                        "@my_bot 查日志",
                        "@orca-agent 查日志",
                        "@设备机器人查日志",
                        "@豆包帮我查一下",
                        "@MyHelper 查日志",
                    )
                ]
                + [
                    ("请提交结果", {"mentions": (metadata,)})
                    for metadata in (
                        {"name": "排程", "is_bot": True},
                        {"type": "bot"},
                        {"id": "cli_xxx"},
                        {"open_id": "ou_bot123"},
                        {"sender_type": "APP"},
                        "samplebot",
                    )
                ]
                + [("请提交结果", {"sender_type": "bot"})]
            )
            for text, options in cases:
                with self.subTest(text=text, options=options):
                    decide = Mock()
                    result = self.triage(text, decide=decide, reasons=["明确交办"], **options)
                    self.assertEqual(result, {"actionable": False, "category": "already_bot_task", "source": "rule"})
                    decide.assert_not_called()
        use_jev = Mock(return_value=self.vote("already_bot_task", 0.65, 0.44))
        self.assertFalse(self.triage("请让自动化工具查下", decide=use_jev)["actionable"])
        use_jev.assert_called_once()
        self.assertTrue(self.triage("@samplebot 查一下 @示例用户 看下", decide=use_jev)["actionable"])
        self.assertTrue(self.triage("发到 foo@bot.com", reasons=["明确交办"])["actionable"])
        result = self.triage(
            "@samplebot 查一下 @_user_1",
            mentions=[
                {
                    "key": "@_user_1",
                    "id": next(iter(jev_client.OWNER_IDS)),
                }
            ],
            decide=use_jev,
        )
        self.assertTrue(result["actionable"])

    def test_tier_one_directed_to_other_and_broadcasts(self):
        for text in ("@张三 你看一下那个服务器", "@示例组员 请明天前提交PPT", "@PikaExtra 看看"):
            with self.subTest(text=text):
                decide = Mock(return_value=self.vote("already_bot_task"))
                result = self.triage(text, decide=decide, reasons=["明确交办"])
                self.assertEqual(result, {"actionable": False, "category": "directed_to_other", "source": "rule"})
                decide.assert_not_called()
        for text, mentions in (
            ("@所有人 请明天前提交", []),
            ("@_all 请明天前提交", [{"key": "@_all", "id": "all"}]),
            ("@_user_9 请明天前提交", []),
        ):
            self.assertEqual(self.triage(text, reasons=["截止日"], mentions=mentions)["category"], "explicit_rule")

    def test_context_and_replies_route_to_jev(self):
        context = [" ", "示例用户： 我来联系设备组", "x" * 200]
        for choice, keep in (("directed_to_other", False), ("actionable", True)):
            decide = Mock(return_value=self.vote(choice))
            result = self.triage("@张三 请提交结果", decide=decide, reasons=["明确交办"], recent_context=context)
            self.assertEqual(result["actionable"], keep)
            self.assertEqual(decide.call_args.args[0]["recent_context"], [context[1], "x" * 160])
        self.assertEqual(self.triage("@张三 请提交结果", recent_context=context)["category"], "directed_to_other")
        self.assertEqual(
            self.triage("@张三 请提交结果", recent_context=context, reasons=["明确交办"])["category"], "fallback"
        )
        decide = Mock(return_value=self.vote("directed_to_other"))
        result = self.triage("请提交结果", reasons=["明确交办"], reply_to_sender=" 张三 ", decide=decide)
        self.assertFalse(result["actionable"])
        self.assertEqual(decide.call_args.args[0]["reply_to_sender"], "张三")

    def test_group_remarks_drop_while_direct_questions_stay(self):
        for text, conf, noul in (
            ("大家以后都这么用吧", 0.31, 0.07),
            ("这玩意儿咋运转起来我都想不明白", 0.47, 0.10),
            ("一晚上起来一堆session空壳", 0.84, 0.20),
            ("我问他有什么能让你的能力提升 100 倍？", 0.60, 0.15),
        ):
            with self.subTest(text=text):
                result = self.triage(text, decide=Mock(return_value=self.vote("casual_ack", conf, noul)))
                self.assertEqual(
                    (result["actionable"], result["category"], result["source"]), (False, "casual_ack", "jev")
                )
        low_noul = self.triage(
            "这玩意儿咋运转起来我都想不明白", decide=Mock(return_value=self.vote("maybe_relevant", 0.62, 0.12))
        )
        self.assertEqual(
            (low_noul["actionable"], low_noul["category"], low_noul["source"]), (False, "casual_ack", "jev")
        )
        work_issue = self.triage("服务器好像挂了", decide=Mock(return_value=self.vote("maybe_relevant", 0.75, 0.20)))
        self.assertEqual(
            (work_issue["actionable"], work_issue["category"], work_issue["source"]), (True, "maybe_relevant", "jev")
        )
        self.assertTrue(self.triage("你看一下？", decide=Mock(return_value=self.vote("casual_ack")))["actionable"])

    def test_maybe_relevant_is_kept_and_upgraded_for_owner_or_dm(self):
        for text, chat_type, reasons, expected in (
            ("设备还有兼容问题吗？", "group", (), "maybe_relevant"),
            ("设备还有兼容问题吗？", "p2p", (), "actionable"),
            ("@示例用户 设备还有兼容问题吗？", "group", (), "actionable"),
            ("设备还有兼容问题吗？", "group", ["直接点名"], "actionable"),
        ):
            decide = Mock(return_value=self.vote("maybe_relevant"))
            result = self.triage(text, chat_type=chat_type, reasons=reasons, decide=decide)
            self.assertEqual((result["actionable"], result["category"]), (True, expected))
            self.assertEqual(tuple(decide.call_args.args[1]["category"]["criteria"]), jev_client.VALID_CATEGORIES)
            self.assertNotIn("levels", decide.call_args.args[1]["needs_owner_action"])
            self.assertNotIn("levels", decide.call_args.args[1]["category"])

    def test_context_limit_defaults_to_25_and_honors_env_override(self):
        messages = [f"同事: msg-{i}" for i in range(30)]
        with patch.dict(jev_client.os.environ, {}, clear=False):
            jev_client.os.environ.pop("PIKA_INBOX_CONTEXT_LIMIT", None)
            self.assertEqual(jev_client._context_limit(), 25)
            normalized = jev_client._normalize_recent_context(messages)
            self.assertEqual(len(normalized), 25)
            self.assertEqual(normalized[0], "同事: msg-5")
            self.assertEqual(normalized[-1], "同事: msg-29")
        for raw, expected_len in (("12", 12), ("bad", 25), ("0", 25), ("-3", 25)):
            with patch.dict(jev_client.os.environ, {"PIKA_INBOX_CONTEXT_LIMIT": raw}):
                self.assertEqual(len(jev_client._normalize_recent_context(messages)), expected_len)

    def test_resolved_delivery_and_commentary_calibration(self):
        delivery_vote = {
            "backend": "gemini",
            "answers": {
                "needs_owner_action": {"noul": 0.14},
                "is_resolved_delivery": {"noul": 0.96},
                "category": {"choice": "resolved_delivery", "confidence": 0.93},
            },
        }
        dropped = self.triage(
            "sk-synthetic000000000000000000000000",
            chat_type="p2p",
            reasons=["重要联系人", "私聊提问"],
            decide=Mock(return_value=delivery_vote),
        )
        self.assertEqual(
            (dropped["actionable"], dropped["category"], dropped["source"]),
            (False, "resolved_delivery", "gemini"),
        )
        self.assertAlmostEqual(dropped["is_resolved_delivery"], 0.96)

        kept_question = self.triage(
            "Key 发你了，这样配对吗？",
            chat_type="p2p",
            reasons=["重要联系人", "私聊提问"],
            decide=Mock(return_value=delivery_vote),
        )
        self.assertTrue(kept_question["actionable"])

        banter_vote = {
            "backend": "gemini",
            "answers": {
                "needs_owner_action": {"noul": 0.22},
                "is_resolved_delivery": {"noul": 0.31},
                "category": {
                    "choice": "casual_ack",
                    "confidence": 0.59,
                    "probabilities": {"casual_ack": 0.59, "resolved_delivery": 0.28, "actionable": 0.11},
                },
            },
        }
        banter = self.triage(
            "要给我省钱了",
            chat_type="p2p",
            reasons=["重要联系人", "私聊提问"],
            decide=Mock(return_value=banter_vote),
        )
        self.assertEqual((banter["actionable"], banter["category"], banter["source"]), (False, "casual_ack", "gemini"))

        for vote in (
            banter_vote,
            delivery_vote,
            {
                "backend": "gemini",
                "answers": {
                    "needs_owner_action": {"noul": 0.14},
                    "is_resolved_delivery": {"noul": 0.96},
                    "category": {"choice": "casual_ack", "confidence": 0.80},
                },
            },
        ):
            res = self.triage(
                "给我发一下最新版本",
                chat_type="p2p",
                reasons=["重要联系人", "私聊提问"],
                decide=Mock(return_value=vote),
            )
            self.assertTrue(res["actionable"])

        for fulfilled_text in ("https://example.com/release", "已确认，没问题", "已完成，结果在附件"):
            fulfilled = self.triage(
                fulfilled_text,
                chat_type="p2p",
                reasons=["重要联系人", "私聊提问"],
                decide=Mock(return_value=delivery_vote),
            )
            self.assertFalse(fulfilled["actionable"])


if __name__ == "__main__":
    unittest.main()
