"""Unit tests for opt-in per-group open auto-topic mode (PIKA_OPEN_AUTO_TOPIC_CHAT_IDS)."""

import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch

import bridge
import bridge_settings


def _event(**overrides):
    base = {
        "type": bridge.EVENT,
        "chat_type": "group",
        "chat_id": "oc_openauto1",
        "message_id": "om_autoopen1",
        "message_type": "text",
        "sender_type": "user",
        "sender_id": "ou_member_1",
        "content": "请帮我看下这个问题",
        "mentions": [],
        "create_time": str(time.time_ns() // 1_000_000),
    }
    base.update(overrides)
    return base


class OpenAutoTopicGroupsTests(unittest.TestCase):
    def test_parse_chat_id_set_reads_env_style_values(self):
        parsed = bridge_settings.parse_chat_id_set("oc_openauto1, invalid, oc_openauto2")
        self.assertEqual(parsed, frozenset({"oc_openauto1", "oc_openauto2"}))

    def test_can_activate_topic_and_accepts_precedence_and_validation(self):
        with patch.multiple(
            bridge,
            BOT="ou_bot_test",
            OWNER="ou_owner_test",
            DELEGATE="ou_delegate_test",
            AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
            OPEN_AUTO_TOPIC_GROUPS=frozenset({"oc_openauto1", "oc_autogroup"}),
            OPEN_MENTION_GROUPS=frozenset({"oc_opengroup1", "oc_openauto1"}),
        ):
            # Open auto-topic group: any valid user with non-empty sender_id without @Pika.
            self.assertTrue(bridge.can_activate_topic(_event()))
            self.assertTrue(bridge.accepts(_event(), bridge.JOINED))
            self.assertFalse(bridge.can_activate_topic(_event(sender_type="bot")))
            self.assertFalse(bridge.accepts(_event(sender_type="bot"), bridge.JOINED))
            self.assertFalse(bridge.can_activate_topic(_event(sender_type=None)))
            self.assertFalse(bridge.can_activate_topic(_event(sender_id="")))
            self.assertFalse(bridge.accepts(_event(sender_id=""), bridge.JOINED))
            self.assertFalse(bridge.accepts(_event(content="   "), bridge.JOINED))

            # AUTO_TOPIC_GROUPS always takes precedence and stays strictly OWNER-only.
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_autogroup", sender_id="ou_member_1")))
            self.assertFalse(bridge.accepts(_event(chat_id="oc_autogroup", sender_id="ou_member_1"), bridge.JOINED))
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_autogroup", sender_id="ou_delegate_test")))
            self.assertTrue(bridge.can_activate_topic(_event(chat_id="oc_autogroup", sender_id="ou_owner_test")))

            # OPEN_MENTION_GROUPS still requires @Pika.
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_opengroup1")))
            self.assertTrue(
                bridge.can_activate_topic(
                    _event(chat_id="oc_opengroup1", mentions=[{"id": "ou_bot_test", "key": "@_user_1"}])
                )
            )

            # Unlisted ordinary group keeps OWNER/DELEGATE + @Pika activation.
            self.assertFalse(bridge.can_activate_topic(_event(chat_id="oc_ordinarygroup", sender_id="ou_member_1")))
            self.assertFalse(
                bridge.can_activate_topic(_event(chat_id="oc_ordinarygroup", sender_id="ou_delegate_test"))
            )
            self.assertTrue(
                bridge.can_activate_topic(
                    _event(
                        chat_id="oc_ordinarygroup",
                        sender_id="ou_delegate_test",
                        mentions=[{"id": "ou_bot_test", "key": "@_user_1"}],
                    )
                )
            )

    def test_subscribe_filter_accepts_open_auto_and_enforces_precedence(self):
        now = time.time_ns() // 1_000_000
        with patch.multiple(
            bridge,
            BOT="ou_bot_test",
            OWNER="ou_owner_test",
            DELEGATE="ou_delegate_test",
            AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
            OPEN_AUTO_TOPIC_GROUPS=frozenset({"oc_openauto1", "oc_autogroup"}),
            OPEN_MENTION_GROUPS=frozenset({"oc_opengroup1"}),
        ):
            accepted_auto_open = _event(message_id="om_autoopenok", create_time=str(now))
            accepted_auto_owner = _event(
                message_id="om_autoownerok", chat_id="oc_autogroup", sender_id="ou_owner_test", create_time=str(now)
            )
            rejected = [
                _event(message_id="om_botsender", sender_type="bot", create_time=str(now)),
                _event(message_id="om_ordinary", chat_id="oc_ordinarygroup", create_time=str(now)),
                _event(message_id="om_openmentionnomention", chat_id="oc_opengroup1", create_time=str(now)),
                _event(message_id="om_autononowner", chat_id="oc_autogroup", create_time=str(now)),
            ]
            jq_filter = bridge.subscribe_filter(now - 1, True)
            out = subprocess.check_output(
                ["/usr/bin/jq", "-c", jq_filter],
                input="\n".join(map(json.dumps, [accepted_auto_open, accepted_auto_owner, *rejected])),
                text=True,
                timeout=10,
            )
            self.assertEqual(list(map(json.loads, out.splitlines())), [accepted_auto_open, accepted_auto_owner])

    def test_record_live_security_boundaries_and_role_isolation(self):
        now = time.time_ns() // 1_000_000
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.multiple(
                bridge,
                PRIVATE=Path(tmp),
                CONFIG=Path(tmp) / "bridge.json",
                BOT="ou_bot_test",
                OWNER="ou_owner_test",
                DELEGATE="ou_delegate_test",
                OWNER_DM_CHAT="oc_ownerdm",
                AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
                OPEN_AUTO_TOPIC_GROUPS=frozenset({"oc_openauto1"}),
            ),
            patch.object(bridge, "config", return_value=cfg),
            contextlib.closing(bridge.open_bridge()) as db,
        ):
            root_event = _event(create_time=str(now))
            self.assertTrue(bridge.record_live(db, root_event, bridge.JOINED, now - 1, True))

            # Control/slash commands from non-owner are still rejected.
            slash_attempt = _event(message_id="om_autoslash", content="/status", create_time=str(now))
            self.assertFalse(bridge.record_live(db, slash_attempt, bridge.JOINED, now - 1, True))

            # Topic is activated and requester_role remains topic_member.
            topics = db.execute("SELECT chat, alias FROM active_topics").fetchall()
            self.assertEqual(topics, [("oc_openauto1", "om_autoopen1")])
            identity = bridge.resolve_sender_identity("ou_member_1", root_event)
            self.assertEqual(identity["requester_role"], "topic_member")

            # progress_scope stays None (external group semantics, no detailed owner cards).
            self.assertIsNone(bridge.progress_scope(root_event))
            self.assertIsNone(bridge.progress_scope(_event(sender_id="ou_owner_test")))

            # Unsupported-attachment owner notices stay locked to OWNER in DM/AUTO_TOPIC_GROUPS.
            self.assertFalse(bridge.unsupported_message(_event(message_type="sticker"), cfg))
            self.assertFalse(bridge.unsupported_message(_event(message_type="sticker", sender_id="ou_owner_test"), cfg))

            # Owner-only reaction/totem/menu gates reject non-owner.
            self.assertFalse(
                bridge.handle_reaction_shortcut(
                    db,
                    {"user_id": "ou_member_1", "message_id": "om_autoopen1", "reaction_type": {"emoji_type": "OK"}},
                    cfg,
                )
            )
            self.assertFalse(
                bridge.handle_totem(
                    db,
                    {"user_id": "ou_member_1", "message_id": "om_autoopen1", "reaction_type": {"emoji_type": "OK"}},
                    cfg,
                )
            )
            self.assertFalse(
                bridge.handle_bot_menu(db, {"operator_open_id": "ou_member_1", "event_key": "menu_status"}, cfg)
            )

            ticket = db.execute("SELECT ticket FROM inbox WHERE mid='om_autoopen1'").fetchone()[0]
            with contextlib.redirect_stdout(io.StringIO()) as out:
                bridge.act(db, ticket, False)
                self.assertEqual(json.loads(out.getvalue())["requester_role"], "topic_member")
                for destination in ("owner-reply", "group-result", "choice", "follow", "recall"):
                    with patch("sys.stdin", io.StringIO("test")), self.assertRaisesRegex(ValueError, "仅可在原话题"):
                        bridge.act(db, ticket, True, destination=destination)
                with self.assertRaisesRegex(ValueError, "禁止静默结束"):
                    bridge.act(db, ticket, True, destination="dismiss")

    def test_accept_message_triggers_immediate_typing_ack_for_open_auto_topic(self):
        now = time.time_ns() // 1_000_000
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        submitted = []
        fake_client = MagicMock()
        fake_client.add_reaction.return_value = {"reaction_id": "rxn_openauto_1"}

        class _FakeAcks:
            def submit(self, fn):
                submitted.append(fn)

        class _FakeWake:
            def set(self):
                pass

        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.multiple(
                bridge,
                PRIVATE=Path(tmp),
                CONFIG=Path(tmp) / "bridge.json",
                BOT="ou_bot_test",
                OWNER="ou_owner_test",
                DELEGATE="ou_delegate_test",
                AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
                OPEN_AUTO_TOPIC_GROUPS=frozenset({"oc_openauto1"}),
                _acks=_FakeAcks(),
            ),
            patch.object(bridge, "config", return_value=cfg),
            patch.object(bridge, "health"),
            patch.object(bridge.feishu_direct, "get_default_client", return_value=fake_client),
            contextlib.closing(bridge.open_bridge()) as db,
        ):
            bridge.accept_message(db, _event(create_time=str(now)), now - 1, _FakeWake(), received_ms=now)
            self.assertEqual(len(submitted), 1)
            submitted[0]()
            fake_client.add_reaction.assert_called_once_with("om_autoopen1", "Typing")
            self.assertEqual(
                db.execute("SELECT confirmed FROM receipts WHERE mid=?", ("om_autoopen1",)).fetchone(), (1,)
            )
            self.assertEqual(
                db.execute(
                    "SELECT state FROM reaction_receipts WHERE mid=? AND emoji=?", ("om_autoopen1", "Typing")
                ).fetchone(),
                ("confirmed",),
            )

            # Unmentioned root message directed elsewhere must not trigger immediate Typing ack.
            submitted.clear()
            directed_root = _event(
                message_id="om_autodirected1",
                content="@_user_1 今天你值班",
                mentions=[{"id": "ou_colleague", "key": "@_user_1"}],
                create_time=str(now + 1),
            )
            bridge.accept_message(db, directed_root, now - 1, _FakeWake(), received_ms=now + 1)
            self.assertEqual(submitted, [])

    def test_unmentioned_followup_and_root_directed_elsewhere_triage_gating(self):
        now = time.time_ns() // 1_000_000
        cfg = {"group": bridge.JOINED, "owner_dm": True}
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.multiple(
                bridge,
                PRIVATE=Path(tmp),
                CONFIG=Path(tmp) / "bridge.json",
                BOT="ou_bot_test",
                OWNER="ou_owner_test",
                DELEGATE="ou_delegate_test",
                AUTO_TOPIC_GROUPS=frozenset({"oc_autogroup"}),
                OPEN_AUTO_TOPIC_GROUPS=frozenset({"oc_openauto1"}),
            ),
            patch.object(bridge, "config", return_value=cfg),
            contextlib.closing(bridge.open_bridge()) as db,
        ):
            root = _event(message_id="om_root1", content="帮我看下这段日志", create_time=str(now))
            self.assertTrue(bridge.record_live(db, root, bridge.JOINED, now - 1, True))
            # Mark root done so follow-up is not absorbed as a supplement to an inflight task.
            db.execute("UPDATE inbox SET state='done' WHERE mid='om_root1'")

            # Short conversational unmentioned follow-up in the same topic must NOT be triaged/dropped.
            followup = _event(
                message_id="om_follow1",
                root_id="om_root1",
                content="好的",
                create_time=str(now + 1),
            )
            self.assertTrue(bridge.record_live(db, followup, bridge.JOINED, now - 1, True))
            follow_ticket = db.execute("SELECT ticket FROM inbox WHERE mid='om_follow1'").fetchone()[0]

            with (
                patch.object(
                    bridge.triage, "classify", side_effect=AssertionError("should not triage open auto reply")
                ),
                patch.object(bridge, "hand_to_chat") as send,
                patch.object(bridge, "acknowledge"),
                patch.object(bridge.windows, "route", return_value="marker_1"),
                patch.object(bridge.windows, "materialize", return_value="session_1"),
            ):
                processed = bridge.deliver(db, cfg)
            self.assertEqual(processed, 1)
            send.assert_called_once()
            _, delivered_ticket, delivered_session, delivered_prompt = send.call_args.args
            self.assertEqual(delivered_ticket, follow_ticket)
            self.assertEqual(delivered_session, "session_1")
            self.assertIn("好的", delivered_prompt)
            preclaim_row = db.execute(
                "SELECT payload FROM preclaim_dispatch WHERE ticket=?", (follow_ticket,)
            ).fetchone()
            preclaim_payload = json.loads(preclaim_row[0])
            self.assertEqual(preclaim_payload["ticket"], follow_ticket)
            self.assertEqual(preclaim_payload["text"], "好的")
            self.assertEqual(preclaim_payload["requester_role"], "topic_member")

            # Follow-up directed elsewhere (@other) should still be triaged and not forced to reply.
            directed_other = _event(
                message_id="om_other1",
                root_id="om_root1",
                content="@_user_1 今天你值班",
                mentions=[{"id": "ou_colleague", "key": "@_user_1"}],
                create_time=str(now + 2),
            )
            self.assertTrue(bridge.record_live(db, directed_other, bridge.JOINED, now - 1, True))
            with (
                patch.object(bridge.triage, "classify", wraps=bridge.triage.classify) as classify,
                patch.object(bridge.triage, "_model_decision", return_value="ignore"),
                patch.object(bridge, "hand_to_chat") as send_other,
                patch.object(bridge, "acknowledge"),
                patch.object(bridge, "finish_typing"),
            ):
                bridge.deliver(db, cfg)
            classify.assert_called_once()
            self.assertTrue(classify.call_args.kwargs["mentions_other"])
            send_other.assert_not_called()

            # Unmentioned root message directed at someone else must also route into triage.
            root_directed_other = _event(
                message_id="om_rootother1",
                content="@_user_1 麻烦你确认下",
                mentions=[{"id": "ou_colleague", "key": "@_user_1"}],
                create_time=str(now + 3),
            )
            self.assertTrue(bridge.record_live(db, root_directed_other, bridge.JOINED, now - 1, True))
            with (
                patch.object(bridge.triage, "classify", wraps=bridge.triage.classify) as classify_root_other,
                patch.object(bridge.triage, "_model_decision", return_value="ignore"),
                patch.object(bridge, "hand_to_chat") as send_root_other,
                patch.object(bridge, "acknowledge"),
                patch.object(bridge, "finish_typing"),
            ):
                processed_root_other = bridge.deliver(db, cfg)
            self.assertEqual(processed_root_other, 1)
            classify_root_other.assert_called_once()
            self.assertTrue(classify_root_other.call_args.kwargs["mentions_other"])
            self.assertFalse(classify_root_other.call_args.kwargs["mentioned_pika"])
            send_root_other.assert_not_called()
            self.assertEqual(
                db.execute("SELECT state, attempts FROM inbox WHERE mid='om_rootother1'").fetchone(),
                ("done", 0),
            )

            # Root message explicitly mentioning Pika still replies directly even if another user is also mentioned.
            root_mentioned_pika = _event(
                message_id="om_rootpika1",
                content="@_user_1 @_user_2 Pika 帮我看下",
                mentions=[{"id": "ou_colleague", "key": "@_user_1"}, {"id": "ou_bot_test", "key": "@_user_2"}],
                create_time=str(now + 4),
            )
            self.assertTrue(bridge.record_live(db, root_mentioned_pika, bridge.JOINED, now - 1, True))
            pika_ticket = db.execute("SELECT ticket FROM inbox WHERE mid='om_rootpika1'").fetchone()[0]
            with (
                patch.object(
                    bridge.triage, "classify", side_effect=AssertionError("should not triage when Pika is mentioned")
                ),
                patch.object(bridge, "hand_to_chat") as send_pika,
                patch.object(bridge, "acknowledge"),
                patch.object(bridge.windows, "route", return_value="marker_2"),
                patch.object(bridge.windows, "materialize", return_value="session_2"),
            ):
                processed_pika = bridge.deliver(db, cfg)
            self.assertEqual(processed_pika, 1)
            send_pika.assert_called_once()
            self.assertEqual(send_pika.call_args.args[1], pika_ticket)

            # Stray literal @ with no real Feishu mention must NOT be treated as directed elsewhere.
            stray_at = _event(
                message_id="om_strayat1",
                content="@不是之前改的",
                mentions=[],
                create_time=str(now + 5),
            )
            self.assertTrue(bridge.record_live(db, stray_at, bridge.JOINED, now - 1, True))
            stray_ticket = db.execute("SELECT ticket FROM inbox WHERE mid='om_strayat1'").fetchone()[0]
            with (
                patch.object(
                    bridge.triage, "classify", side_effect=AssertionError("stray literal @ must not route to triage")
                ),
                patch.object(bridge, "hand_to_chat") as send_stray,
                patch.object(bridge, "acknowledge"),
                patch.object(bridge.windows, "route", return_value="marker_3"),
                patch.object(bridge.windows, "materialize", return_value="session_3"),
            ):
                processed_stray = bridge.deliver(db, cfg)
            self.assertEqual(processed_stray, 1)
            send_stray.assert_called_once()
            self.assertEqual(send_stray.call_args.args[1], stray_ticket)

            # Colleague mention that also explicitly asks Pika must NOT be silently dropped.
            ask_pika_with_mention = _event(
                message_id="om_askpika1",
                content="@_user_1 要 pika 帮你排一下吗",
                mentions=[{"id": "ou_colleague", "key": "@_user_1"}],
                create_time=str(now + 6),
            )
            self.assertTrue(bridge.record_live(db, ask_pika_with_mention, bridge.JOINED, now - 1, True))
            ask_ticket = db.execute("SELECT ticket FROM inbox WHERE mid='om_askpika1'").fetchone()[0]
            with (
                patch.object(
                    bridge.triage, "classify", side_effect=AssertionError("explicit bot request must not be dropped")
                ),
                patch.object(bridge, "hand_to_chat") as send_ask,
                patch.object(bridge, "acknowledge"),
                patch.object(bridge.windows, "route", return_value="marker_4"),
                patch.object(bridge.windows, "materialize", return_value="session_4"),
            ):
                processed_ask = bridge.deliver(db, cfg)
            self.assertEqual(processed_ask, 1)
            send_ask.assert_called_once()
            self.assertEqual(send_ask.call_args.args[1], ask_ticket)
