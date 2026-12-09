"""Unit tests for opt-in per-group open @Pika activation (PIKA_OPEN_MENTION_CHAT_IDS)."""

import contextlib
import io
import json
import sqlite3
import subprocess
import time
import unittest
from unittest.mock import patch

import bridge
import bridge_settings


def _event(**overrides):
    base = {
        "type": bridge.EVENT,
        "chat_type": "group",
        "chat_id": "oc_opengroup1",
        "message_id": "om_open1",
        "message_type": "text",
        "sender_type": "user",
        "sender_id": "ou_member_1",
        "content": "@Pika 请看下这个问题",
        "mentions": [{"id": "ou_bot_test", "key": "@_user_1"}],
        "create_time": str(time.time_ns() // 1_000_000),
    }
    base.update(overrides)
    return base


class OpenMentionGroupsTests(unittest.TestCase):
    def test_parse_chat_id_set_filters_invalid_entries(self):
        self.assertEqual(bridge_settings.parse_chat_id_set(None), frozenset())
        self.assertEqual(bridge_settings.parse_chat_id_set(""), frozenset())
        parsed = bridge_settings.parse_chat_id_set(
            " oc_opengroup1 , invalid_id, ../oc_bad, oc_group2, , oc_bad! , oc_bad_id , ou_user1 "
        )
        self.assertEqual(parsed, frozenset({"oc_opengroup1", "oc_group2"}))

    def test_can_activate_topic_precedence_and_validation(self):
        with patch.multiple(
            bridge,
            BOT="ou_bot_test",
            OWNER="ou_owner_test",
            DELEGATE="ou_delegate_test",
            AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
            OPEN_MENTION_GROUPS=frozenset({"oc_opengroup1", "oc_autogroup"}),
        ):
            # Open-mention group: any user with non-empty sender_id who mentions BOT.
            self.assertTrue(bridge.can_activate_topic(_event()))
            self.assertFalse(bridge.can_activate_topic(_event(mentions=[])))
            self.assertFalse(bridge.can_activate_topic(_event(sender_type="bot")))
            self.assertFalse(bridge.can_activate_topic(_event(sender_type=None)))
            self.assertFalse(bridge.can_activate_topic(_event(sender_id="")))

            # AUTO_TOPIC_GROUPS always takes precedence and stays strictly OWNER-only.
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_autogroup", sender_id="ou_member_1")))
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_autogroup", sender_id="ou_delegate_test")))
            self.assertTrue(
                bridge.can_activate_topic(_event(chat_id="oc_autogroup", sender_id="ou_owner_test", mentions=[]))
            )

            # Unlisted ordinary group keeps OWNER/DELEGATE-only activation.
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_ordinarygroup", sender_id="ou_member_1")))
            self.assertTrue(bridge.can_activate_topic(_event(chat_id="oc_ordinarygroup", sender_id="ou_delegate_test")))
            self.assertTrue(bridge.can_activate_topic(_event(chat_id="oc_ordinarygroup", sender_id="ou_owner_test")))

    def test_subscribe_filter_accepts_open_mention_and_rejects_unmentioned_or_unlisted(self):
        now = time.time_ns() // 1_000_000
        with patch.multiple(
            bridge,
            BOT="ou_bot_test",
            OWNER="ou_owner_test",
            DELEGATE="ou_delegate_test",
            AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
            OPEN_MENTION_GROUPS=frozenset({"oc_opengroup1", "oc_autogroup"}),
        ):
            accepted = _event(create_time=str(now))
            rejected = [
                _event(message_id="om_unmentioned", mentions=[], create_time=str(now)),
                _event(message_id="om_botsender", sender_type="bot", create_time=str(now)),
                _event(message_id="om_ordinary", chat_id="oc_ordinarygroup", create_time=str(now)),
                _event(message_id="om_autononowner", chat_id="oc_autogroup", create_time=str(now)),
            ]
            jq_filter = bridge.subscribe_filter(now - 1, True)
            out = subprocess.check_output(
                ["/usr/bin/jq", "-c", jq_filter],
                input="\n".join(map(json.dumps, [accepted, *rejected])),
                text=True,
                timeout=10,
            )
            self.assertEqual(list(map(json.loads, out.splitlines())), [accepted])

    def test_record_live_acknowledge_and_role_boundaries(self):
        now = time.time_ns() // 1_000_000
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        with (
            patch.multiple(
                bridge,
                BOT="ou_bot_test",
                OWNER="ou_owner_test",
                DELEGATE="ou_delegate_test",
                AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
                OPEN_MENTION_GROUPS=frozenset({"oc_opengroup1"}),
            ),
            patch.object(bridge, "config", return_value=cfg),
            contextlib.closing(sqlite3.connect(":memory:")) as db,
        ):
            db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            mention_event = _event(create_time=str(now))
            self.assertTrue(bridge.record_live(db, mention_event, bridge.JOINED, now - 1, True))

            # Unmentioned main-chat message from non-owner is still rejected.
            unmentioned = _event(message_id="om_open2", mentions=[], create_time=str(now))
            self.assertFalse(bridge.record_live(db, unmentioned, bridge.JOINED, now - 1, True))

            # Control/slash commands from non-owner are still rejected.
            slash_attempt = _event(message_id="om_open3", content="@_user_1 /status", create_time=str(now))
            self.assertFalse(bridge.record_live(db, slash_attempt, bridge.JOINED, now - 1, True))

            # Typing reaction is sent for accepted open-mention message.
            with patch.object(bridge, "react", return_value=True) as mock_react:
                bridge.acknowledge(db, mention_event, cfg)
                mock_react.assert_called_once()
                self.assertEqual(mock_react.call_args.args[:2], ("om_open1", "Typing"))

            # Topic is activated and requester_role remains topic_member.
            topics = db.execute("SELECT chat, alias FROM active_topics").fetchall()
            self.assertEqual(topics, [("oc_opengroup1", "om_open1")])
            identity = bridge.resolve_sender_identity("ou_member_1", mention_event)
            self.assertEqual(identity["requester_role"], "topic_member")

            ticket = db.execute("SELECT ticket FROM inbox WHERE mid='om_open1'").fetchone()[0]
            with contextlib.redirect_stdout(io.StringIO()) as out:
                bridge.act(db, ticket, False)
                self.assertEqual(json.loads(out.getvalue())["requester_role"], "topic_member")
                for destination in ("owner-reply", "group-result", "choice", "follow", "recall"):
                    with patch("sys.stdin", io.StringIO("test")), self.assertRaisesRegex(ValueError, "仅可在原话题"):
                        bridge.act(db, ticket, True, destination=destination)
