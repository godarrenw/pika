"""Tests for temporary '收到' ack sending and withdrawal on Feishu doc comments."""

from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bridge
import doc_comment_acks
import doc_comments
import feishu_direct


BEIJING = timezone(timedelta(hours=8))


def _ms(year, month, day, hour, minute=0):
    return int(datetime(year, month, day, hour, minute, tzinfo=BEIJING).timestamp() * 1000)


class DocCommentAckTest(unittest.TestCase):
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
        mention=True,
    ):
        author_id = author or bridge.OWNER
        mentions = [bridge.BOT] if mention else []
        event = {
            "file_type": file_type,
            "file_token": file_token,
            "comment_id": comment_id,
            "reply_id": reply_id,
            "user_id": {"open_id": author_id},
            "content": text,
            "mentions": mentions,
            "quote": quote,
            "reply_list": {
                "replies": [
                    {
                        "reply_id": reply_id,
                        "user_id": {"open_id": author_id},
                        "content": {"elements": [{"type": "text_run", "text_run": {"text": text}}]},
                        "mentions": [{"open_id": m} for m in mentions],
                    }
                ]
            },
        }
        if create_time is not None:
            event["create_time"] = str(create_time)
        return {"header": {"event_type": feishu_direct.DOC_COMMENT_EVENT}, "event": event}

    def test_doc_comment_sends_ack_persists_id_and_withdraws_on_formal_reply(self):
        payload = self._notice(comment_id="c_ack", reply_id="r_ack", create_time=_ms(2026, 12, 5, 10, 0))
        event = doc_comments.parse_doc_comment_event(payload)
        calls = []

        class FakeClient:
            def _request_json(self, method, path, body=None, *, timeout=8.0):
                calls.append((method, path, body))
                if method == "POST":
                    return {"reply_id": "r_ack_bot"}
                if method == "DELETE":
                    return {}
                raise AssertionError(f"unexpected {method}")

        client = FakeClient()
        with (
            patch.object(feishu_direct, "get_default_client", return_value=client),
            patch.object(bridge.windows, "open_window_for_target", return_value={"session": "s_ack"}),
            patch.object(bridge.windows, "send", return_value={"ok": True}),
        ):
            res = bridge.dispatch_doc_comment_to_orca(self.db, payload)
        self.assertIsNotNone(res)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "POST")
        self.assertEqual(calls[0][2]["content"]["elements"][0]["text_run"]["text"], "收到")

        jobs = doc_comments.DocCommentStore(self.private / "doc_comment_dispatch.sqlite")
        ack = doc_comment_acks.get_ack(jobs, event)
        self.assertEqual(ack["ack_reply_id"], "r_ack_bot")
        self.assertEqual(ack["ack_state"], "sent")

        with patch.object(feishu_direct, "get_default_client", return_value=client):
            receipt = bridge.reply_doc_comment_cli(
                file_token="doc_tok_001",
                file_type="docx",
                comment_id="c_ack",
                reply_id="r_ack",
                text="已完成修改",
            )
        self.assertEqual(receipt["state"], "sent")
        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[1][0], "POST")
        self.assertEqual(calls[2][0], "DELETE")
        self.assertIn("/comments/c_ack/replies/r_ack_bot?file_type=docx", calls[2][1])
        self.assertEqual(doc_comment_acks.get_ack(jobs, event)["ack_state"], "deleted")

        with patch.object(feishu_direct, "get_default_client", return_value=client):
            dup = bridge.reply_doc_comment_cli(
                file_token="doc_tok_001",
                file_type="docx",
                comment_id="c_ack",
                reply_id="r_ack",
                text="已完成修改",
            )
        self.assertTrue(dup.get("duplicate"))
        self.assertEqual(len(calls), 3)

    def test_doc_comment_ack_withdrawal_tolerates_missing_comment_after_doc_edit(self):
        payload = self._notice(comment_id="c_gone", reply_id="r_gone", create_time=_ms(2026, 12, 5, 11, 0))
        event = doc_comments.parse_doc_comment_event(payload)

        class MissingDeleteClient:
            def __init__(self):
                self.deleted_paths = []

            def _request_json(self, method, path, body=None, *, timeout=8.0):
                if method == "POST":
                    if body["content"]["elements"][0]["text_run"]["text"] == "收到":
                        return {"reply_id": "r_ack_gone"}
                    return {"reply_id": "r_formal"}
                if method == "DELETE":
                    self.deleted_paths.append(path)
                    raise feishu_direct.DirectFeishuError("http=404", code=1069002, http_status=404)
                raise AssertionError(f"unexpected {method}")

        client = MissingDeleteClient()
        with (
            patch.object(feishu_direct, "get_default_client", return_value=client),
            patch.object(bridge.windows, "open_window_for_target", return_value={"session": "s_gone"}),
            patch.object(bridge.windows, "send", return_value={"ok": True}),
        ):
            bridge.dispatch_doc_comment_to_orca(self.db, payload)

        with patch.object(feishu_direct, "get_default_client", return_value=client):
            receipt = bridge.reply_doc_comment_cli(
                file_token="doc_tok_001",
                file_type="docx",
                comment_id="c_gone",
                reply_id="r_gone",
                text="已替换整段内容",
            )
        self.assertEqual(receipt["state"], "sent")
        self.assertEqual(receipt["reply_id"], "r_formal")
        self.assertEqual(len(client.deleted_paths), 1)
        self.assertIn("/replies/r_ack_gone", client.deleted_paths[0])
        self.assertNotIn("r_formal", client.deleted_paths[0])
        jobs = doc_comments.DocCommentStore(self.private / "doc_comment_dispatch.sqlite")
        self.assertEqual(doc_comment_acks.get_ack(jobs, event)["ack_state"], "missing")

    def test_ack_reply_does_not_self_trigger_or_confuse_recorded_reply(self):
        owner_payload = self._notice(comment_id="c_idem", reply_id="r_idem", create_time=_ms(2026, 12, 5, 12, 0))
        owner_event = doc_comments.parse_doc_comment_event(owner_payload)
        op_id = doc_comments._op_id(doc_comments._event_key(owner_event))

        bot_ack_payload = self._notice(
            comment_id="c_idem",
            reply_id="r_ack_self",
            text="收到",
            author=bridge.BOT,
            mention=True,
        )
        self.assertIsNone(bridge.dispatch_doc_comment_to_orca(self.db, bot_ack_payload))
        store = doc_comments.DocCommentStore(self.private / "doc_comments.sqlite")
        self.assertIsNone(
            store.claim(
                doc_comments.parse_doc_comment_event(bot_ack_payload),
                bot_open_id=bridge.BOT,
                owner_open_id=bridge.OWNER,
            )
        )

        detail_with_only_ack = {
            "comment_id": "c_idem",
            "reply_list": {
                "replies": [
                    {
                        "reply_id": "r_ack_self",
                        "user_id": {"open_id": bridge.BOT},
                        "content": {"elements": [{"type": "text_run", "text_run": {"text": "收到"}}]},
                    }
                ]
            },
        }
        self.assertIsNone(doc_comments.recorded_reply(detail_with_only_ack, op_id, bridge.BOT))

        post_calls = []

        class AckOnceClient:
            def _request_json(self, method, path, body=None, *, timeout=8.0):
                post_calls.append(body)
                return {"reply_id": f"r_ack_{len(post_calls)}"}

        with (
            patch.object(feishu_direct, "get_default_client", return_value=AckOnceClient()),
            patch.object(bridge.windows, "open_window_for_target", return_value={"session": "s_idem"}),
            patch.object(bridge.windows, "send", side_effect=[RuntimeError("orca down"), {"ok": True}]),
        ):
            with self.assertRaises(RuntimeError):
                bridge.dispatch_doc_comment_to_orca(self.db, owner_payload)
            jobs = doc_comments.DocCommentStore(self.private / "doc_comment_dispatch.sqlite")
            with jobs.connection() as conn:
                conn.execute("UPDATE doc_comment_events SET state='pending', outcome=NULL WHERE op_id=?", (op_id,))
            bridge.recover_doc_comments(self.db)
        self.assertEqual(len(post_calls), 1)


if __name__ == "__main__":
    unittest.main()
