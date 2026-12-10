import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bridge
import doc_comment_access
import doc_comments
import feishu_direct


def _ms(year, month, day, hour, minute=0):
    tz = timezone(timedelta(hours=8))
    return int(datetime(year, month, day, hour, minute, tzinfo=tz).timestamp() * 1000)


class DocCommentAccessBoundaryTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.private = Path(self._tmp.name) / ".pika-feishu"
        self.private.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.private / "bridge.sqlite")
        self._patch = patch.multiple(bridge, PRIVATE=self.private)
        self._patch.start()
        self._home_patch = patch.object(bridge.windows, "HOME", Path(self._tmp.name))
        self._home_patch.start()

    def tearDown(self):
        self._home_patch.stop()
        self._patch.stop()
        self.db.close()
        self._tmp.cleanup()

    def _notice(
        self,
        *,
        author,
        comment_id="c1",
        reply_id="r1",
        text="@Pika 请看这一段",
        mention=True,
        create_time=None,
        doc_title="",
    ):
        mentions = [bridge.BOT] if mention else []
        event = {
            "notice_meta": {
                "file_type": "docx",
                "file_token": "doc_tok_access",
                "notice_type": "add_comment",
                "from_user_id": {"open_id": author},
                "to_user_id": {"open_id": bridge.BOT},
            },
            "file_type": "docx",
            "file_token": "doc_tok_access",
            "comment_id": comment_id,
            "reply_id": reply_id,
            "user_id": {"open_id": author},
            "content": text,
            "mentions": mentions,
            "quote": "选中的正文",
            "is_whole": False,
            "is_mentioned": mention,
            "reply_list": {
                "replies": [
                    {
                        "reply_id": reply_id,
                        "user_id": {"open_id": author},
                        "content": {"elements": [{"type": "text_run", "text_run": {"text": text}}]},
                        "mentions": [{"open_id": m} for m in mentions],
                    }
                ]
            },
        }
        if doc_title:
            event["doc_title"] = doc_title
        if create_time is not None:
            event["create_time"] = str(create_time)
        return {"header": {"event_type": feishu_direct.DOC_COMMENT_EVENT}, "event": event}

    def test_delegate_mention_triggers_document_public_and_blocks_owner_privileges(self):
        ts = _ms(2026, 12, 10, 10, 0)
        payload = self._notice(author=bridge.DELEGATE, text="@Pika /neon 请总结这一段", mention=True, create_time=ts)
        targets = []
        public_sid = "00000000-0000-4000-8000-000000000088"

        def fake_materialize(db, marker, *, agent=None, model=None, effort=None):
            targets.append((agent, model, effort))
            return bridge.windows.bind_window(db, marker, public_sid, None)

        with (
            patch.object(feishu_direct, "get_default_client", return_value=None),
            patch.object(bridge.windows, "materialize", side_effect=fake_materialize),
            patch.object(bridge.windows, "send", return_value={"orcaSessionId": public_sid}) as send,
        ):
            res = bridge.dispatch_doc_comment_to_orca(self.db, payload)

        self.assertEqual(res["marker"], "doc:docx:doc_tok_access:public:2026-12-10")
        self.assertEqual(res["session"], public_sid)
        self.assertEqual(targets, [("antigravity", "gemini-4-hydrogen", "medium")])
        prompt_sent = send.call_args.args[1]
        self.assertIn("document_public", prompt_sent)
        self.assertIn("/Volumes/D/code/WORKSPACE_INDEX.md", prompt_sent)
        self.assertIn("文献/网页/代码调研", prompt_sent)
        self.assertIn("按批注要求直接修改当前文档", prompt_sent)
        self.assertNotIn("仅限当前文档正文与该批注楼层上下文", prompt_sent)
        self.assertIn("MEMORY.md", prompt_sent)
        self.assertIn("私人飞书数据", prompt_sent)
        self.assertIn("无关的他人隐私", prompt_sent)
        self.assertIn("owner 专属系统控制操作", prompt_sent)
        self.assertNotIn("主人本次批注", prompt_sent)
        jobs = doc_comments.DocCommentStore(self.private / "doc_comment_dispatch.sqlite")
        with jobs.connection() as conn:
            row = conn.execute(
                "SELECT access_scope FROM doc_comment_events WHERE comment_id='c1' AND reply_id='r1'"
            ).fetchone()
        self.assertEqual(row, ("document_public",))

    def test_delegate_without_mention_is_ignored_and_stranger_with_mention_is_blocked(self):
        ts = _ms(2026, 12, 10, 10, 5)
        for payload in (
            self._notice(
                author=bridge.DELEGATE, comment_id="c2", reply_id="r2", text="普通评论", mention=False, create_time=ts
            ),
            self._notice(
                author="ou_stranger", comment_id="c3", reply_id="r3", text="@Pika 你好", mention=True, create_time=ts
            ),
        ):
            with (
                patch.object(feishu_direct, "get_default_client", return_value=None),
                patch.object(bridge.windows, "open_window_for_target") as open_win,
                patch.object(bridge.windows, "send") as send,
            ):
                self.assertIsNone(bridge.dispatch_doc_comment_to_orca(self.db, payload))
                open_win.assert_not_called()
                send.assert_not_called()

    def test_handle_doc_comment_allows_delegate_in_public_scope_and_blocks_stranger(self):
        detail = {
            "comment_id": "c4",
            "quote": "文档选区",
            "reply_list": {
                "replies": [
                    {
                        "reply_id": "r4",
                        "user_id": {"open_id": bridge.DELEGATE},
                        "content": {"elements": [{"type": "text_run", "text_run": {"text": "请解释"}}]},
                    }
                ]
            },
        }
        delegate_payload = {
            "header": {"event_type": feishu_direct.DOC_COMMENT_EVENT},
            "event": {
                "file_type": "docx",
                "file_token": "doc_tok_access",
                "comment_id": "c4",
                "reply_id": "r4",
                "user_id": bridge.DELEGATE,
                "content": "请解释",
                "mentions": [bridge.BOT],
            },
        }
        stranger_payload = dict(
            delegate_payload,
            event=dict(delegate_payload["event"], user_id="ou_stranger", reply_id="r5"),
        )
        answer = Mock(return_value="公开回复")
        with (
            patch.object(feishu_direct, "get_default_client", return_value=Mock()),
            patch.object(bridge.doc_comments, "fetch_comment_detail", return_value=detail) as fetch,
            patch.object(bridge.doc_comments, "reply_to_doc_comment", return_value={"state": "sent"}) as send,
        ):
            self.assertIsNone(bridge.handle_doc_comment(stranger_payload, answer))
            fetch.assert_not_called()
            self.assertEqual(bridge.handle_doc_comment(delegate_payload, answer), {"state": "sent"})
            self.assertFalse(answer.call_args.args[0]["allow_private_sources"])
            send.assert_called_once()

    def test_format_prompt_keeps_strict_boundary_for_non_delegate_public_commenter(self):
        event = {
            "file_type": "docx",
            "file_token": "doc_tok_access",
            "comment_id": "c5",
            "reply_id": "r5",
            "author_open_id": "ou_other_member",
            "quoted_text": "选区",
            "comment_text": "请解释这一段",
        }
        prompt = doc_comment_access.format_prompt(
            event,
            bridge_path=Path("/tmp/bridge.py"),
            owner_open_id=bridge.OWNER,
            delegate_open_id=bridge.DELEGATE,
            scope="document_public",
        )
        self.assertIn("仅限当前文档正文与该批注楼层上下文", prompt)
        self.assertNotIn("WORKSPACE_INDEX.md", prompt)
        self.assertIn("授权成员本次批注：请解释这一段", prompt)
