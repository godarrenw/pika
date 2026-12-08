import json
import unittest
from unittest.mock import patch

import telemetry
import upstream_errors


TICKET = "b" * 48
OWNER_CHAT = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
NETWORK_BANNER = upstream_errors.ANTIGRAVITY_NETWORK_BANNER
PLAN_MODEL_BANNER = upstream_errors.ANTIGRAVITY_PLAN_MODEL_BANNER
LOCATION_BANNER = upstream_errors.ANTIGRAVITY_LOCATION_BANNER


def _prompt(user="核对任务进度"):
    return f"飞书收件 {TICKET}/0。\n" + json.dumps({"content": user}, ensure_ascii=False)


def _inspect_page(items, *, working=False, turn_fields=None):
    turn = {
        "userItemId": "user",
        "state": "completed",
        "outcome": "failure",
        **(turn_fields or {}),
    }
    page = {
        "working": working,
        "latestTurn": {"itemId": "turn", "turn": turn},
        "items": items,
    }
    with (
        patch.object(telemetry, "_read_history", return_value=page),
        patch.object(telemetry, "_current_options", return_value={}),
    ):
        return telemetry.inspect_live(OWNER_CHAT, TICKET)


class UpstreamStatusErrorTelemetryTest(unittest.TestCase):
    def test_status_error_banners_with_turn_scope(self):
        cases = (
            ("network_full", NETWORK_BANNER),
            ("network_wrapped", "⚠ There was a network issue\n\tconnecting to the server, please try again."),
            ("plan_model_full", PLAN_MODEL_BANNER),
            ("plan_model_short", "⚠ failed to construct executor: plan model not specified"),
            ("location_full", LOCATION_BANNER),
            ("location_short", "FAILED_PRECONDITION (code 400): User location is not supported"),
        )
        for label, text in cases:
            for turn_fields in (
                {"outcome": "failure"},
                {"outcome": {"status": "failure"}},
                {"state": "failed", "outcome": None},
                {"state": "completed", "outcome": None},
            ):
                with self.subTest(case=label, turn_fields=str(turn_fields)):
                    items = [
                        {
                            "itemId": "user",
                            "body": {
                                "kind": "message",
                                "role": "user",
                                "blocks": [{"type": "text", "text": _prompt()}],
                            },
                        },
                        {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", **turn_fields}},
                        {
                            "turnScope": {"turnItemId": "turn"},
                            "body": {"kind": "status", "tone": "error", "text": text},
                        },
                    ]
                    res = _inspect_page(items, turn_fields=turn_fields)
                    self.assertTrue(res["upstream_network_error"])
                    self.assertFalse(res["silent_stall"])
                    self.assertEqual(res["recovery_reason"], "network_error")
                    self.assertEqual(res["upstream_failure_key"], OWNER_CHAT + "/turn")

    def test_status_error_banners_in_blocks_and_with_generic_failure_fact(self):
        items_blocks = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {
                    "kind": "status",
                    "tone": "error",
                    "blocks": [{"type": "text", "text": PLAN_MODEL_BANNER}],
                },
            },
        ]
        self.assertTrue(_inspect_page(items_blocks)["upstream_network_error"])

        items_with_fact = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {
                    "kind": "status",
                    "tone": "error",
                    "text": NETWORK_BANNER,
                    "failure": {"kind": "providerError"},
                },
            },
        ]
        self.assertTrue(_inspect_page(items_with_fact)["upstream_network_error"])

    def test_trailing_unscoped_status_errors_after_turn_or_user(self):
        for label, banner in (
            ("network_trailing", NETWORK_BANNER),
            ("plan_model_trailing", PLAN_MODEL_BANNER),
            ("location_trailing", LOCATION_BANNER),
        ):
            with self.subTest(case=label, anchor="turn"):
                items = [
                    {
                        "itemId": "user",
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
                    },
                    {
                        "itemId": "turn",
                        "body": {"kind": "turn", "userItemId": "user", "state": "completed", "outcome": "failure"},
                    },
                    {"body": {"kind": "status", "tone": "error", "text": banner}},
                ]
                res = _inspect_page(items)
                self.assertTrue(res["upstream_network_error"])
                self.assertFalse(res["silent_stall"])
                self.assertEqual(res["upstream_failure_key"], OWNER_CHAT + "/turn")

            with self.subTest(case=label, anchor="user_only"):
                items = [
                    {
                        "itemId": "user",
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
                    },
                    {
                        "turnScope": {"turnItemId": "turn"},
                        "body": {
                            "kind": "message",
                            "role": "assistant",
                            "blocks": [{"type": "text", "text": "部分输出"}],
                        },
                    },
                    {"body": {"kind": "status", "tone": "error", "text": banner}},
                ]
                res = _inspect_page(items)
                self.assertTrue(res["upstream_network_error"])

    def test_assistant_plan_model_banner_and_user_quote_guards(self):
        def inspect_msg(answer, user="核对任务进度", outcome="success"):
            items = [
                {
                    "itemId": "user",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt(user)}]},
                },
                {
                    "turnScope": {"turnItemId": "turn"},
                    "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": answer}]},
                },
            ]
            return _inspect_page(items, turn_fields={"outcome": outcome})

        self.assertTrue(inspect_msg(PLAN_MODEL_BANNER, outcome="failure")["upstream_network_error"])
        self.assertTrue(inspect_msg(PLAN_MODEL_BANNER, outcome="success")["upstream_network_error"])
        self.assertFalse(inspect_msg(PLAN_MODEL_BANNER[2:], outcome="failure")["upstream_network_error"])
        self.assertFalse(
            inspect_msg(PLAN_MODEL_BANNER, user=f"解释这条报错：\n{PLAN_MODEL_BANNER}")["upstream_network_error"]
        )
        self.assertFalse(
            inspect_msg(
                "This error means plan model not specified happened.",
                user="Explain failed to construct executor: plan model not specified",
            )["upstream_network_error"]
        )

    def test_older_turn_and_truncated_unscoped_status_errors_do_not_leak(self):
        scoped_older = [
            {
                "itemId": "u0",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "旧问题"}]},
            },
            {"itemId": "t0", "body": {"kind": "turn", "userItemId": "u0", "outcome": "failure"}},
            {"turnScope": {"turnItemId": "t0"}, "body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "outcome": "success"}},
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": "已完成"}]},
            },
        ]
        self.assertFalse(_inspect_page(scoped_older, turn_fields={"outcome": "success"})["upstream_network_error"])

        unscoped_older = [
            {
                "itemId": "u0",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "旧问题"}]},
            },
            {"itemId": "t0", "body": {"kind": "turn", "userItemId": "u0", "outcome": "failure"}},
            {"body": {"kind": "status", "tone": "error", "text": PLAN_MODEL_BANNER}},
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "outcome": "success"}},
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": "已完成"}]},
            },
        ]
        self.assertFalse(_inspect_page(unscoped_older, turn_fields={"outcome": "success"})["upstream_network_error"])

        # Newer turn failed with no status item of its own must not inherit an older unscoped status error.
        unscoped_older_before_clean_failure = [
            {
                "itemId": "u0",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "旧问题"}]},
            },
            {"itemId": "t0", "body": {"kind": "turn", "userItemId": "u0", "outcome": "failure"}},
            {"body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "outcome": "failure"}},
        ]
        self.assertFalse(_inspect_page(unscoped_older_before_clean_failure)["upstream_network_error"])

        # Truncated history with no anchor for latestTurn must not claim a stray unscoped status error.
        truncated = [
            {"body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
        ]
        self.assertFalse(_inspect_page(truncated)["upstream_network_error"])

    def test_non_recoverable_recovered_cancelled_and_subagent_status_ignored(self):
        zero_usage = {"used": {"kind": "estimate", "usage": {"inputTokens": 1000, "outputTokens": 0}}}
        for label, text in (
            ("bare_executor", "⚠ failed to construct executor"),
            ("quota", "⚠ Quota exceeded"),
            ("empty", ""),
        ):
            with self.subTest(non_recoverable=label):
                items = [
                    {
                        "itemId": "user",
                        "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
                    },
                    {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "outcome": "failure"}},
                    {"body": {"kind": "status", "tone": "error", "text": text}},
                ]
                res = _inspect_page(items, turn_fields={"outcome": "failure", "contextUsage": zero_usage})
                self.assertFalse(res["upstream_network_error"])
                self.assertFalse(res["silent_stall"])

        recovered_success = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"turnScope": {"turnItemId": "turn"}, "body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
            {
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": "已恢复并完成"}]},
            },
        ]
        self.assertFalse(_inspect_page(recovered_success, turn_fields={"outcome": "success"})["upstream_network_error"])

        cancelled = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"turnScope": {"turnItemId": "turn"}, "body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER}},
        ]
        self.assertFalse(_inspect_page(cancelled, turn_fields={"outcome": "cancelled"})["upstream_network_error"])

        subagent_error = [
            {
                "itemId": "user",
                "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": _prompt()}]},
            },
            {"itemId": "turn", "body": {"kind": "turn", "userItemId": "user", "outcome": "failure"}},
            {
                "agentId": "sub-1",
                "turnScope": {"turnItemId": "turn"},
                "body": {"kind": "status", "tone": "error", "text": NETWORK_BANNER},
            },
        ]
        self.assertFalse(_inspect_page(subagent_error)["upstream_network_error"])
