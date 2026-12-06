from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bridge
import doc_comments
import feishu_direct


BEIJING = timezone(timedelta(hours=8))


def _ms(year, month, day, hour, minute=0):
    return int(datetime(year, month, day, hour, minute, tzinfo=BEIJING).timestamp() * 1000)


class DocCommentOrcaDispatchTest(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.stack.enter_context(patch.dict("os.environ", {"HOME": str(self.private)}))
        self.stack.enter_context(patch.object(bridge.windows, "HOME", self.private.resolve()))
        self.db = self.stack.enter_context(closing(bridge.open_bridge()))

    def _notice(
        self,
        *,
        file_token="doc_tok_001",
        file_type="docx",
        comment_id="c1",
        reply_id="r1",
        quote="第一段原文",
        text="请把这里改得更精炼",
        author=None,
        create_time=None,
        doc_title="",
        replies=None,
        mention=True,
    ):
        author_id = author or bridge.OWNER
        mentions = [bridge.BOT] if mention else []
        thread_replies = (
            list(replies)
            if replies is not None
            else [
                {
                    "reply_id": reply_id,
                    "user_id": {"open_id": author_id},
                    "content": {"elements": [{"type": "text_run", "text_run": {"text": text}}]},
                    "mentions": [{"open_id": m} for m in mentions],
                }
            ]
        )
        event = {
            "file_type": file_type,
            "file_token": file_token,
            "comment_id": comment_id,
            "reply_id": reply_id,
            "user_id": {"open_id": author_id},
            "content": text,
            "mentions": mentions,
            "quote": quote,
            "reply_list": {"replies": thread_replies},
        }
        if doc_title:
            event["doc_title"] = doc_title
        if create_time is not None:
            event["create_time"] = str(create_time)
        return {
            "header": {"event_type": feishu_direct.DOC_COMMENT_EVENT},
            "event": event,
        }

    def test_same_doc_same_day_reuses_single_orca_session_and_defaults_to_hy_medium(self):
        t1 = _ms(2026, 12, 5, 10, 0)
        t2 = _ms(2026, 12, 5, 18, 30)
        p1 = self._notice(
            comment_id="c1",
            reply_id="r1",
            quote="第一段选区",
            text="请精简第一段",
            create_time=t1,
            doc_title="项目方案",
        )
        p2 = self._notice(
            comment_id="c2",
            reply_id="r2",
            quote="第三段选区",
            text="请补充第三段数据",
            create_time=t2,
            doc_title="项目方案",
        )

        created = []
        launches = []

        def fake_cli(*args):
            if args[:2] == ("bot", "chats"):
                return {"chats": []}
            if args[:2] == ("worktree", "show"):
                return {"botOwned": True, "worktree": {"id": "wt-pika", "path": str(bridge.windows.HOME)}}
            if args[:2] == ("chat", "rename"):
                return {"ok": True}
            return {}

        def fake_orca_call(method, params=None, **kwargs):
            if method == "agent.launchReplay":
                sid = f"00000000-0000-4000-8000-{len(launches) + 1:012d}"
                launches.append((params["agent"], params["sessionOptions"], sid))
                created.append((params["prompt"]["text"], sid))
                return {"outcome": {"kind": "structured", "sessionId": sid}}
            if method == "agentSession.history":
                return {
                    "page": {
                        "working": False,
                        "queuedMessages": [],
                        "actionablePromptIds": [],
                        "latestTurn": {
                            "itemId": "t0",
                            "turn": {
                                "turnId": "p0",
                                "state": "completed",
                                "outcome": "success",
                                "contextUsage": {
                                    "window": {"tokens": 1048576},
                                    "used": {
                                        "kind": "estimate",
                                        "usage": {
                                            "inputTokens": 12000,
                                            "cacheReadInputTokens": 0,
                                            "cacheCreationInputTokens": 0,
                                            "outputTokens": 0,
                                        },
                                    },
                                },
                            },
                        },
                        "items": [],
                    }
                }
            raise AssertionError(f"unexpected orca_runtime.call: {method}")

        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "pool_database", return_value=None),
            patch.object(bridge.windows, "quick_window_available", return_value=False),
            patch.object(bridge.windows, "cli", side_effect=fake_cli),
            patch.object(bridge.windows.orca_runtime, "call", side_effect=fake_orca_call),
            patch.object(bridge.windows, "materialize", wraps=bridge.windows.materialize) as mat,
            patch.object(bridge.windows, "send", side_effect=lambda s, p: {"orcaSessionId": s}) as send,
        ):
            r1 = bridge.dispatch_doc_comment_to_orca(self.db, p1)
            r2 = bridge.dispatch_doc_comment_to_orca(self.db, p2)

        self.assertEqual(r1["marker"], "doc:docx:doc_tok_001:2026-12-05")
        self.assertEqual(r2["marker"], r1["marker"])
        self.assertEqual(r1["session"], "00000000-0000-4000-8000-000000000001")
        self.assertEqual(r2["session"], r1["session"])
        self.assertEqual(mat.call_count, 2)
        self.assertEqual(len(launches), 1)
        self.assertEqual(launches[0][:2], ("antigravity", {"model": "gemini-4-hydrogen", "effort": "medium"}))
        self.assertEqual(send.call_count, 2)

        prompt1 = send.call_args_list[0].args[1]
        prompt2 = send.call_args_list[1].args[1]
        for prompt, cid, rid, quote in (
            (prompt1, "c1", "r1", "第一段选区"),
            (prompt2, "c2", "r2", "第三段选区"),
        ):
            self.assertIn(f"comment_id={cid}", prompt)
            self.assertIn(f"reply_id={rid}", prompt)
            self.assertIn(quote, prompt)
            self.assertIn("lark-doc", prompt)
            self.assertIn(
                f"reply-doc-comment --file-token doc_tok_001 --file-type docx --comment-id {cid} --reply-id {rid}",
                prompt,
            )

    def test_cross_day_0400_beijing_opens_new_window(self):
        before_4am = _ms(2026, 12, 5, 3, 59)  # belongs to 2026-12-04
        after_4am = _ms(2026, 12, 5, 4, 1)  # belongs to 2026-12-05
        p1 = self._notice(comment_id="c1", reply_id="r1", create_time=before_4am)
        p2 = self._notice(comment_id="c2", reply_id="r2", create_time=after_4am)

        sessions = []

        def fake_materialize(db, marker, *, agent=None, model=None, effort=None):
            sid = f"00000000-0000-4000-8000-{len(sessions) + 1:012d}"
            sessions.append((marker, sid))
            return bridge.windows.bind_window(db, marker, sid, None)

        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize),
            patch.object(bridge.windows, "send", return_value={"orcaSessionId": "ok"}),
        ):
            r1 = bridge.dispatch_doc_comment_to_orca(self.db, p1)
            r2 = bridge.dispatch_doc_comment_to_orca(self.db, p2)

        self.assertEqual(r1["marker"], "doc:docx:doc_tok_001:2026-12-04")
        self.assertEqual(r2["marker"], "doc:docx:doc_tok_001:2026-12-05")
        self.assertNotEqual(r1["session"], r2["session"])

    def test_different_documents_same_day_are_isolated(self):
        ts = _ms(2026, 12, 5, 11, 0)
        p1 = self._notice(file_token="doc_A", comment_id="c1", reply_id="r1", create_time=ts)
        p2 = self._notice(file_token="doc_B", comment_id="c1", reply_id="r1", create_time=ts)

        count = 0

        def fake_materialize(db, marker, *, agent=None, model=None, effort=None):
            nonlocal count
            count += 1
            return bridge.windows.bind_window(db, marker, f"00000000-0000-4000-8000-{count:012d}", None)

        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize),
            patch.object(bridge.windows, "send", return_value={"orcaSessionId": "ok"}),
        ):
            r1 = bridge.dispatch_doc_comment_to_orca(self.db, p1)
            r2 = bridge.dispatch_doc_comment_to_orca(self.db, p2)

        self.assertEqual(r1["marker"], "doc:docx:doc_A:2026-12-05")
        self.assertEqual(r2["marker"], "doc:docx:doc_B:2026-12-05")
        self.assertNotEqual(r1["session"], r2["session"])

    def test_inline_model_override_applies_on_new_window(self):
        ts = _ms(2026, 12, 5, 12, 0)
        p1 = self._notice(comment_id="c1", reply_id="r1", text="/neon high 重写这一节", create_time=ts)
        targets = []

        neon_sid = "00000000-0000-4000-8000-000000000099"

        def fake_materialize(db, marker, *, agent=None, model=None, effort=None):
            targets.append((agent, model, effort))
            return bridge.windows.bind_window(db, marker, neon_sid, None)

        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize),
            patch.object(bridge.windows, "send", return_value={"orcaSessionId": neon_sid}) as send,
        ):
            res = bridge.dispatch_doc_comment_to_orca(self.db, p1)

        self.assertEqual(res["session"], neon_sid)
        self.assertEqual(targets, [("antigravity", "gemini-4-neon", "high")])
        self.assertIn("重写这一节", send.call_args.args[1])

    def test_non_owner_comment_is_blocked_without_window_or_send(self):
        ts = _ms(2026, 12, 5, 14, 0)
        for non_owner in (bridge.DELEGATE, "ou_guest"):
            payload = self._notice(author=non_owner, create_time=ts)
            with (
                patch.object(bridge.windows, "open_window_for_target") as open_win,
                patch.object(bridge.windows, "send") as send,
            ):
                self.assertIsNone(bridge.dispatch_doc_comment_to_orca(self.db, payload))
                open_win.assert_not_called()
                send.assert_not_called()

    def test_process_auxiliary_routes_doc_comments_to_orca_not_flash(self):
        ts = _ms(2026, 12, 5, 15, 0)
        payload = self._notice(comment_id="c9", reply_id="r9", create_time=ts)
        with (
            patch.object(bridge.inbox_cards, "_flash", side_effect=AssertionError("must not call _flash")),
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(
                bridge.windows,
                "materialize",
                side_effect=lambda db, m, **kw: bridge.windows.bind_window(
                    db, m, "00000000-0000-4000-8000-000000000010", None
                ),
            ),
            patch.object(
                bridge.windows, "send", return_value={"orcaSessionId": "00000000-0000-4000-8000-000000000010"}
            ) as send,
        ):
            self.assertTrue(bridge.process_auxiliary(feishu_direct.DOC_COMMENT_EVENT, payload))
        send.assert_called_once()

    def test_reply_doc_comment_cli_is_idempotent_and_updates_store(self):
        reply_file = self.private / "reply.txt"
        reply_file.write_text("已完成修改：精简了第一段表述。", encoding="utf-8")

        store = doc_comments.DocCommentStore(self.private / "doc_comments.sqlite")
        event = {
            "file_type": "docx",
            "file_token": "doc_tok_001",
            "comment_id": "c1",
            "reply_id": "r1",
            "author_open_id": bridge.OWNER,
            "mentions": [bridge.BOT],
        }
        self.assertEqual(store.claim(event, bot_open_id=bridge.BOT, owner_open_id=bridge.OWNER), "owner")
        self.assertEqual(store.state(event), "claimed")

        argv = [
            "bridge.py",
            "reply-doc-comment",
            "--file-token",
            "doc_tok_001",
            "--file-type",
            "docx",
            "--comment-id",
            "c1",
            "--reply-id",
            "r1",
            "--text-file",
            str(reply_file),
        ]
        with (
            patch.object(feishu_direct, "get_default_client", return_value=object()),
            patch.object(
                doc_comments,
                "reply_to_doc_comment",
                return_value={"state": "sent", "transport": "direct", "reply_id": "r_bot"},
            ) as reply_mock,
            patch("sys.argv", argv),
            patch("sys.stdout", new_callable=io.StringIO) as out1,
        ):
            bridge.main()

        self.assertEqual(json.loads(out1.getvalue())["state"], "sent")
        reply_mock.assert_called_once()
        self.assertEqual(store.state(event), "sent")

        # Second invocation must be idempotent and not call reply_to_doc_comment again.
        with (
            patch.object(doc_comments, "reply_to_doc_comment") as reply_again,
            patch("sys.argv", argv),
            patch("sys.stdout", new_callable=io.StringIO) as out2,
        ):
            bridge.main()
        reply_again.assert_not_called()
        payload2 = json.loads(out2.getvalue())
        self.assertEqual(payload2["state"], "sent")
        self.assertTrue(payload2.get("duplicate"))

    def test_orca_send_failure_remains_uncertain_across_restart(self):
        ts = _ms(2026, 12, 5, 16, 0)
        payload = self._notice(comment_id="c_err", reply_id="r_err", create_time=ts)
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(
                bridge.windows,
                "materialize",
                side_effect=lambda db, m, **kw: bridge.windows.bind_window(
                    db, m, "00000000-0000-4000-8000-000000000011", None
                ),
            ),
            patch.object(bridge.windows, "send", side_effect=RuntimeError("orca down")),
        ):
            with self.assertRaises(RuntimeError):
                bridge.dispatch_doc_comment_to_orca(self.db, payload)

        store = doc_comments.DocCommentStore(self.private / "doc_comment_dispatch.sqlite")
        event = doc_comments.parse_doc_comment_event(payload)
        self.assertEqual(store.state(event), "unknown")
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "send") as send,
        ):
            bridge.recover_doc_comments(self.db)
            self.assertIsNone(bridge.dispatch_doc_comment_to_orca(self.db, payload))
        send.assert_not_called()

    def test_pre_outbox_thread_activation_survives_upgrade(self):
        prior = self._notice(reply_id="first")
        store = doc_comments.DocCommentStore(self.private / "doc_comments.sqlite")
        store.claim(doc_comments.parse_doc_comment_event(prior), bot_open_id=bridge.BOT, owner_open_id=bridge.OWNER)
        followup = self._notice(reply_id="next", mention=False)
        turns = followup["event"]["reply_list"]["replies"]
        turns[:0] = prior["event"]["reply_list"]["replies"]
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "open_window_for_target", return_value={"session": "test"}),
            patch.object(bridge.windows, "send", return_value={"ok": True}) as send,
        ):
            self.assertTrue(bridge.dispatch_doc_comment_to_orca(self.db, followup))
        send.assert_called_once()

    def test_unknown_doc_reply_never_reposts_via_cli_or_after_restart(self):
        kwargs = dict(file_token="token", file_type="docx", comment_id="c1", reply_id="r1", text="answer")
        with (
            patch.object(feishu_direct, "get_default_client", return_value=object()),
            patch.object(
                doc_comments, "reply_to_doc_comment", return_value={"state": "unknown", "transport": "direct"}
            ) as send,
        ):
            self.assertEqual(bridge.reply_doc_comment_cli(**kwargs)["state"], "unknown")
            bridge.recover_doc_comments(self.db)
            self.assertEqual(bridge.reply_doc_comment_cli(**kwargs), {"state": "unknown", "duplicate": True})
        send.assert_called_once()

    def test_interrupted_reply_reconciles_using_persisted_marker(self):
        event = doc_comments.parse_doc_comment_event(self._notice())
        store = doc_comments.DocCommentStore(self.private / "doc_comments.sqlite")
        op_id = doc_comments._op_id(doc_comments._event_key(event))
        client = Mock()
        client._request_json.side_effect = SystemExit
        with self.assertRaises(SystemExit):
            bridge._dispatch_doc_reply(store, event, "answer", client)
        method, _, sent_body = client._request_json.call_args.args
        text = sent_body["content"]["elements"][0]["text_run"]["text"]
        self.assertEqual(method, "POST")
        self.assertTrue(text.endswith(doc_comments.operation_marker(op_id)))
        with store.connection() as conn:
            self.assertEqual(conn.execute("SELECT op_id,state FROM doc_comment_events").fetchone(), (op_id, "sending"))

        reply = {"reply_id": "sent-id", "user_id": bridge.BOT, "content": sent_body["content"]}
        detail = {"reply_list": {"replies": [reply]}}
        with (
            patch.object(feishu_direct, "get_default_client", return_value=client),
            patch.object(doc_comments, "fetch_comment_detail", side_effect=[None, detail]) as read,
        ):
            bridge.recover_doc_comments(self.db)
            with store.connection() as conn:
                self.assertEqual(conn.execute("SELECT state FROM doc_comment_events").fetchone(), ("uncertain",))
            self.assertEqual(
                bridge._dispatch_doc_reply(store, event, "changed", client), {"state": "sent", "duplicate": True}
            )
            self.assertEqual(read.call_count, 2)
        client._request_json.assert_called_once()

    def test_saved_reply_resumes_once_after_restart(self):
        event = doc_comments.parse_doc_comment_event(self._notice())
        intent = {key: event[key] for key in ("file_token", "file_type", "comment_id")}
        intent["text"] = "answer"
        store = doc_comments.DocCommentStore(self.private / "doc_comments.sqlite")
        store.enqueue(event, intent, bot_open_id=bridge.BOT, owner_open_id=bridge.OWNER)
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(doc_comments, "reply_to_doc_comment", return_value={"state": "sent"}) as send,
        ):
            bridge.recover_doc_comments(self.db)
            bridge.recover_doc_comments(self.db)
        send.assert_called_once_with(
            event["file_token"],
            event["file_type"],
            event["comment_id"],
            "answer",
            op_id=doc_comments._op_id(doc_comments._event_key(event)),
            direct_client=None,
        )
        self.assertEqual(store.state(event), "sent")

    def test_redelivery_resumes_saved_job_after_preparation_failure(self):
        payload = self._notice()
        reply = {"session": "test"}
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "open_window_for_target", side_effect=[RuntimeError("busy"), reply]),
            patch.object(bridge.windows, "send", return_value={"ok": True}) as send,
        ):
            with self.assertRaisesRegex(RuntimeError, "busy"):
                bridge.dispatch_doc_comment_to_orca(self.db, payload)
            self.assertTrue(bridge.dispatch_doc_comment_to_orca(self.db, payload))
            self.assertIsNone(bridge.dispatch_doc_comment_to_orca(self.db, payload))
        send.assert_called_once()

    def test_recovery_continues_after_one_unavailable_room(self):
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "open_window_for_target", side_effect=RuntimeError("offline")),
        ):
            for token in ("a", "b"):
                with self.assertRaisesRegex(RuntimeError, "offline"):
                    bridge.dispatch_doc_comment_to_orca(self.db, self._notice(file_token=token))
        with (
            patch.object(
                bridge.windows, "open_window_for_target", side_effect=[RuntimeError("busy"), {"session": "second"}]
            ),
            patch.object(bridge.windows, "send", return_value={"ok": True}) as send,
            patch("sys.stderr", new_callable=io.StringIO) as error,
        ):
            bridge.recover_doc_comments(self.db)
        self.assertIn("deferred", error.getvalue())
        self.assertEqual(send.call_args.args[0], "second")

    def test_persisted_orca_job_recovers_before_send(self):
        event = self._notice()
        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "open_window_for_target", side_effect=RuntimeError("offline")),
        ):
            with self.assertRaisesRegex(RuntimeError, "offline"):
                bridge.dispatch_doc_comment_to_orca(self.db, event)
        with (
            patch.object(bridge.windows, "open_window_for_target", return_value={"session": "test"}),
            patch.object(bridge.windows, "send", return_value={"ok": True}) as send,
        ):
            bridge.recover_doc_comments(self.db)
            bridge.recover_doc_comments(self.db)
        send.assert_called_once()

    def test_reused_doc_comment_session_auto_compacts_over_threshold(self):
        t1 = _ms(2026, 12, 5, 10, 0)
        t2 = _ms(2026, 12, 5, 14, 0)
        p1 = self._notice(
            comment_id="c1", reply_id="r1", quote="第一段", text="修改第一段", create_time=t1, doc_title="方案"
        )
        p2 = self._notice(
            comment_id="c2", reply_id="r2", quote="第二段", text="修改第二段", create_time=t2, doc_title="方案"
        )
        sid = "00000000-0000-4000-8000-000000000099"
        sent = []
        history_calls = [
            {
                "page": {
                    "working": False,
                    "queuedMessages": [],
                    "actionablePromptIds": [],
                    "latestTurn": {
                        "itemId": "t1",
                        "turn": {
                            "turnId": "p1",
                            "state": "completed",
                            "contextUsage": {
                                "window": {"tokens": 1048576},
                                "used": {
                                    "kind": "estimate",
                                    "usage": {
                                        "inputTokens": 195000,
                                        "cacheReadInputTokens": 0,
                                        "cacheCreationInputTokens": 0,
                                        "outputTokens": 0,
                                    },
                                },
                            },
                        },
                    },
                    "items": [],
                }
            },
            {
                "page": {
                    "working": False,
                    "queuedMessages": [],
                    "actionablePromptIds": [],
                    "latestTurn": {
                        "itemId": "t2",
                        "turn": {
                            "turnId": "p2",
                            "userItemId": "u2",
                            "state": "completed",
                            "contextUsage": {
                                "window": {"tokens": 1048576},
                                "used": {
                                    "kind": "estimate",
                                    "usage": {
                                        "inputTokens": 30000,
                                        "cacheReadInputTokens": 0,
                                        "cacheCreationInputTokens": 0,
                                        "outputTokens": 0,
                                    },
                                },
                            },
                        },
                    },
                    "items": [
                        {
                            "itemId": "u2",
                            "body": {
                                "kind": "message",
                                "role": "user",
                                "blocks": [{"type": "text", "text": "/compact"}],
                            },
                        }
                    ],
                }
            },
        ]

        def fake_cli(*args):
            if args[:2] == ("bot", "chats"):
                return {"chats": []}
            if args[:2] == ("worktree", "show"):
                return {"botOwned": True, "worktree": {"id": "wt-pika", "path": str(bridge.windows.HOME)}}
            return {}

        def fake_rpc(method, params=None, **kwargs):
            if method == "agent.launchReplay":
                return {"outcome": {"kind": "structured", "sessionId": sid}}
            if method == "agentSession.history":
                return history_calls.pop(0)
            raise AssertionError(f"unexpected orca_runtime.call: {method}")

        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "pool_database", return_value=None),
            patch.object(bridge.windows, "quick_window_available", return_value=False),
            patch.object(bridge.windows, "cli", side_effect=fake_cli),
            patch.object(bridge.windows.orca_runtime, "call", side_effect=fake_rpc),
            patch.object(bridge.windows, "COMPACT_POLL_INTERVAL_SECONDS", 0.0),
            patch.object(bridge.windows, "send", side_effect=lambda s, p: sent.append((s, p)) or {"orcaSessionId": s}),
        ):
            bridge.dispatch_doc_comment_to_orca(self.db, p1)
            bridge.dispatch_doc_comment_to_orca(self.db, p2)

        self.assertEqual(len(sent), 3)
        self.assertEqual(sent[0][0], sid)
        self.assertIn("修改第一段", sent[0][1])
        self.assertEqual(sent[1], (sid, "/compact"))
        self.assertEqual(sent[2][0], sid)
        self.assertIn("修改第二段", sent[2][1])


if __name__ == "__main__":
    unittest.main()
