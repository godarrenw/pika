import json
import sqlite3
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import doc_comments as comments


POLICY = dict(bot_open_id="ou_bot", owner_open_id="ou_owner", allowed_open_ids=("ou_teacher",))


def reply(identity="ou_owner", number="r1", mention=True):
    elements = [{"type": "text_run", "text_run": {"text": "请解释 @Pika"}}]
    if mention:
        elements.append({"type": "person", "person": {"user_id": "ou_bot"}})
    return dict(user_id={"open_id": identity}, reply_id=number, content={"elements": elements})


def item(*replies):
    return dict(comment_id="c1", is_whole=False, quote="选中的原文", reply_list={"replies": replies})


def entries(*replies):
    return list(comments.parse_comment_list({"data": {"items": [item(*replies)]}}, file_token="abc", file_type="docx"))


class Parsing(unittest.TestCase):
    def test_fetch_sparse_notification_and_paginate(self):
        pages = [
            {"items": [dict(comment_id="c1", quote="原文")]},
            {"items": [reply()], "has_more": True, "page_token": "next&"},
            {"items": [reply("ou_other", "r2")]},
        ]
        for transport in ("direct", "cli"):
            client = Mock()
            client._request_json.side_effect = pages
            cli = Mock(side_effect=[{"code": 0, "data": page} for page in pages])
            detail = comments.fetch_comment_detail(
                "abc", "docx", "c1", direct_client=client if transport == "direct" else None, lark_runner=cli
            )
            event = comments.parse_doc_comment_event(
                dict(
                    comment_id="c1",
                    reply_id="r2",
                    notice_meta=dict(
                        file_type="docx",
                        file_token="abc",
                        notice_type="add_reply",
                        from_user_id={"open_id": "ou_other"},
                    ),
                ),
                comment_detail=detail,
            )
            self.assertEqual((event["quoted_text"], event["comment_text"]), ("原文", "请解释 @Pika"))
            if transport == "direct":
                self.assertIn("page_token=next%26", client._request_json.call_args.args[1])
            else:
                self.assertIn('"page_token": "next&"', cli.call_args.args[0][-1])

    def test_hydrated_notice(self):
        for event_type in comments.EVENT_TYPES:
            notice = SimpleNamespace(
                header=SimpleNamespace(event_type=event_type),
                event=dict(
                    notice_meta=dict(
                        file_type="docx",
                        file_token="abc",
                        notice_type="add_reply",
                        from_user_id={"open_id": "ou_other"},
                    ),
                    reply_id="r2",
                    comment_id="c1",
                ),
            )
            detail = item(reply(), reply("ou_other", "r2", False))
            event = comments.parse_doc_comment_event(notice, comment_detail=detail)
            self.assertEqual(event, entries(reply(), reply("ou_other", "r2", False))[1])
            self.assertEqual(event["mentions"], [])
            payload = comments.build_comment_prompt_payload(event, doc_title="标题", doc_excerpt="段落")
            self.assertEqual(
                (payload["quoted_text"], payload["doc_title"], payload["doc_excerpt"], payload["request"]),
                ("选中的原文", "标题", "段落", "请解释 @Pika"),
            )
            self.assertFalse(payload["allow_private_sources"])
            self.assertEqual(payload["thread_context"][0]["author_open_id"], "ou_owner")
            for change in ({"comment_id": "wrong"}, {"reply_list": {"replies": [reply("ou_bot", "r2")]}}):
                self.assertIsNone(comments.parse_doc_comment_event(notice, comment_detail=dict(detail, **change)))

    def test_whole_comment(self):
        for kind in comments.FILE_TYPES:
            detail = dict(item(reply()), is_whole=True, quote="", reply_list=json.dumps({"replies": [reply()]}))
            (event,) = comments.parse_comment_list([detail], file_type=kind, file_token="token")
            self.assertTrue(event["is_whole_doc"])
            self.assertEqual(event["quoted_text"], "")

    def test_notification_metadata(self):
        notice = dict(
            comment_id="c1",
            reply_id="r1",
            is_mentioned=True,
            notice_meta=dict(
                from_user_id={"open_id": "ou_owner"},
                to_user_id={"open_id": "ou_bot"},
                file_type="docx",
                file_token="abc",
                notice_type="add_comment",
            ),
        )
        self.assertEqual(comments.parse_doc_comment_event(notice)["mentions"], ["ou_bot"])
        for flag in ("true", False):
            self.assertEqual(comments.parse_doc_comment_event(dict(notice, is_mentioned=flag))["mentions"], [])
        for invalid in (dict(event=notice, header={"event_type": "other"}), {}, dict(notice, file_token="../x")):
            self.assertIsNone(comments.parse_doc_comment_event(invalid))

    def test_two_level_access(self):
        for author, mention, active, expected in (
            ("ou_owner", True, False, "owner"),
            ("ou_teacher", True, False, "document_public"),
            ("ou_owner", False, False, None),
            ("ou_other", True, False, None),
            ("ou_other", False, True, "document_public"),
            ("ou_bot", True, True, None),
            ("", True, True, None),
        ):
            with self.subTest(author=author, mention=mention, active=active):
                (event,) = entries(reply(author, mention=mention))
                self.assertEqual(comments.comment_access_scope(event, thread_activated=active, **POLICY), expected)
                self.assertEqual(
                    comments.should_handle_doc_comment(event, thread_activated=active, **POLICY), bool(expected)
                )


class Claims(unittest.TestCase):
    def test_atomic_restart_and_thread_scope(self):
        earlier, activation, follow = entries(
            reply("ou_other", "r0"), reply("ou_teacher"), reply("ou_other", "r2", False)
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.db"
            store = comments.DocCommentStore(path)
            with ThreadPoolExecutor(6) as workers:
                results = list(workers.map(lambda unused: store.claim(activation, **POLICY), range(12)))
            self.assertEqual(results.count("document_public"), 1)
            reopened = comments.DocCommentStore(path)
            self.assertIsNone(reopened.claim(earlier, **POLICY))
            for key in ("file_token", "comment_id"):
                self.assertIsNone(reopened.claim(dict(follow, **{key: "different"}), **POLICY))
            self.assertEqual(reopened.claim(follow, **POLICY), "document_public")
            self.assertTrue(reopened.finish(follow, "unknown"))
            self.assertFalse(reopened.finish(follow, "sent"))
            self.assertIsNone(reopened.claim(follow, **POLICY))
            with closing(sqlite3.connect(path)) as conn:
                self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone(), ("wal",))


class Delivery(unittest.TestCase):
    def test_direct_post(self):
        client = Mock()
        client._request_json.return_value = {"reply_id": "new"}
        receipt = comments.reply_to_doc_comment("abc", "sheet", "c1", "<&>" + "测" * 6000, direct_client=client)
        self.assertEqual(receipt["reply_id"], "new")
        method, path, body = client._request_json.call_args.args
        self.assertEqual((method, path), ("POST", "/open-apis/drive/v1/files/abc/comments/c1/replies?file_type=sheet"))
        text = body["content"]["elements"][0]["text_run"]["text"]
        self.assertTrue(text.startswith("&lt;&amp;&gt;"))
        self.assertTrue(text.endswith("…"))
        self.assertLessEqual(len(text), 4000)

    def test_cli_fallback_and_receipts(self):
        for receipt, state in (
            ({"code": 0, "data": {"reply_id": "new"}}, "sent"),
            ({"ok": True, "data": {"reply_id": "new"}}, "sent"),
            ({"code": 1061001}, "rejected"),
            ({"ok": True}, "unknown"),
        ):
            runner = Mock(return_value=receipt)
            result = comments.reply_to_doc_comment(
                "abc", "bitable", "c1", "答复", direct_client=object(), lark_runner=runner
            )
            self.assertEqual(result["state"], state)
            (argv,) = runner.call_args.args
            self.assertEqual(argv[3], "/open-apis/drive/v1/files/abc/comments/c1/replies")
            self.assertEqual(json.loads(argv[argv.index("--params") + 1]), {"file_type": "bitable"})
            self.assertEqual(argv[argv.index("--as") + 1], "bot")

    def test_timeout_never_replays(self):
        runner, client = Mock(), Mock()
        client._request_json.side_effect = TimeoutError()
        result = comments.reply_to_doc_comment("abc", "doc", "c1", "答复", direct_client=client, lark_runner=runner)
        self.assertEqual(result, dict(state="unknown", transport="direct", diagnostic="TimeoutError"))
        runner.assert_not_called()
        with self.assertRaises(ValueError):
            comments.reply_to_doc_comment("../abc", "doc", "c1", "答复", lark_runner=runner)
        runner.assert_not_called()
