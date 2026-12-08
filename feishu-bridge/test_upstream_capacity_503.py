import json
import sys
from pathlib import Path
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import telemetry

OWNER_CHAT = "chat-503-test"
TICKET = "ticket-503"


def _history(answer="", user="请继续处理", turn_fields=None):
    turn_id = "turn"
    user_id = "user-item"
    prompt = f"飞书收件 {TICKET}/0。\n" + json.dumps({"content": user}, ensure_ascii=False)
    items = [
        {"itemId": user_id, "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": prompt}]}},
        {
            "itemId": "assistant-item",
            "turnScope": {"turnItemId": turn_id},
            "body": {"kind": "message", "role": "assistant", "blocks": [{"type": "text", "text": answer}]},
        },
    ]
    turn = {"state": "completed", "outcome": "success", "turnId": "provider-turn", "userItemId": user_id}
    if turn_fields:
        turn.update(turn_fields)
    return {"sessionId": OWNER_CHAT, "working": False, "latestTurn": {"itemId": turn_id, "turn": turn}, "items": items}


class Capacity503RecoveryTest(unittest.TestCase):
    def inspect(self, answer="", *, user="请继续处理", turn_fields=None):
        with (
            patch.object(telemetry, "_read_history", return_value=_history(answer, user, turn_fields)),
            patch.object(telemetry, "_current_options", return_value={}),
        ):
            return telemetry.inspect_live(OWNER_CHAT, TICKET)

    def test_capacity_503_unavailable_banner_and_structured_error_trigger_recovery(self):
        banner = (
            "⚠ Our servers are experiencing high traffic right now, please try again in a minute. "
            "(UNAVAILABLE (code 503): No capacity available for model gemini-4-hydrogen)"
        )
        wrapped = banner.replace("high traffic", "high\n\ttraffic")
        for turn in (
            {"state": "completed", "outcome": "success", "turnId": "provider-turn"},
            {"state": "completed", "outcome": "failure", "turnId": "provider-turn"},
            {"state": "completed", "turnId": "provider-turn"},
        ):
            res = self.inspect(wrapped, turn_fields=turn)
            self.assertEqual(res["upstream_failure_key"], OWNER_CHAT + "/turn")
            self.assertTrue(res["upstream_network_error"])
            self.assertEqual(res["recovery_reason"], "network_error")
            self.assertFalse(
                self.inspect(banner, user=f"请回答如下内容：\n{wrapped}", turn_fields=turn)["upstream_network_error"]
            )
        structured = self.inspect(
            "",
            turn_fields={
                "state": "failed",
                "outcome": {"kind": "failure"},
                "error": {"code": "UNAVAILABLE", "httpStatus": 503, "message": "No capacity available for model x"},
            },
        )
        self.assertTrue(structured["upstream_network_error"])
        self.assertEqual(structured["recovery_reason"], "network_error")
