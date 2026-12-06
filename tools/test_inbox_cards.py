"""Inbox behavior under an injected clock and offline Feishu and model doubles."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import subprocess
from threading import local
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import event_watcher, inbox_cards as inbox, run_patrol_cycle as patrol
else:
    import event_watcher
    import inbox_cards as inbox
    import run_patrol_cycle as patrol


def stamp(clock):
    return datetime.fromisoformat("2026-12-05T" + clock + ":00+08:00").timestamp()


def card_buttons(payload):
    buttons = []
    for element in payload["body"]["elements"]:
        if element["tag"] == "button":
            buttons.append(element)
        elif element["tag"] == "column_set":
            buttons.extend(column["elements"][0] for column in element["columns"])
    return buttons


class InboxTests(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.db = inbox.open_db(root / "nerve.sqlite")
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        for patcher in (
            patch.object(inbox.patrol_engine, "BRAIN_ARCHIVE_MESSAGES", root / "archive"),
            patch.object(inbox.approval_cards, "_default_lark_runner", side_effect=AssertionError("Unexpected send")),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.network = patch.object(inbox.subprocess, "run", side_effect=AssertionError("Unexpected subprocess"))
        self.network.start()
        self.addCleanup(self.network.stop)
        self.brain = patch.object(
            inbox.patrol_engine, "_brain_request", side_effect=AssertionError("Unexpected Brain request")
        )
        self.brain.start()
        self.addCleanup(self.brain.stop)
        self.now = stamp("10:00")
        self.language = Mock(side_effect=TimeoutError)
        self.feishu = Mock(side_effect=self.receipt)
        self.probe = Mock(return_value=False)
        self.sent = 0

    def receipt(self, args):
        if args[1] == "+messages-send":
            self.sent += 1
            return {"ok": True, "data": {"message_id": f"om_{self.sent}", "chat_id": inbox.INBOX_CHAT_ID}}
        return {"ok": True, "data": {}}

    @staticmethod
    def chat(fingerprint="chat1", **details):
        return {
            "kind": "lark_update",
            "fingerprint": fingerprint,
            "summary": "整理实验材料",
            "chat_id": "oc_original",
            "chat_name": "项目群",
            "topic_id": "topic",
            "sender": "示例同事",
            "url": "https://example.test/message",
            **details,
        }

    @staticmethod
    def deadline(**details):
        return {
            "kind": "deadline_reminder",
            "fingerprint": "deadline1",
            "summary": "项目准备",
            "project_id": "test-lab",
            "project_name": "Test Lab",
            "deadline": "2026-12-10",
            **details,
        }

    def ingest(self, *events, **kwargs):
        return inbox.ingest_events(
            self.db, events, now=kwargs.pop("now", self.now), llm_fn=self.language, lark_runner=self.feishu, **kwargs
        )

    def tick(self, now=None, **kwargs):
        return inbox.tick(
            self.db,
            now=self.now if now is None else now,
            lark_runner=self.feishu,
            probe_fn=kwargs.pop("probe_fn", self.probe),
            **kwargs,
        )

    def get(self, key):
        return inbox.get_card_by_message(self.db, key)

    def last_payload(self):
        args = self.feishu.call_args.args[0]
        if "--content" in args:
            return json.loads(args[args.index("--content") + 1])
        return json.loads(json.loads(args[args.index("--data") + 1])["content"])

    def test_only_four_event_classes_are_accepted(self):
        rejected = [
            dict(self.chat(), channel="minutes"),
            dict(self.chat(), sender_id=inbox.OWNER_ID),
            dict(self.chat(), chat_id=inbox.INBOX_CHAT_ID),
            dict(self.chat(), chat_id=None),
            {"kind": "worker_finished"},
            {"kind": "health_recovery"},
            {"kind": "ideashell_recording", "sha": "no-candidate"},
        ]
        self.assertEqual(self.ingest(*rejected), [])
        self.language.assert_not_called()
        samples = {
            "lark:oc_original:topic": self.chat(),
            "ideashell:sha": {
                "kind": "ideashell_recording",
                "sha": "sha",
                "title": "阶段会议",
                "candidate_research": [{"title": "查资料"}],
            },
            "deadline:test-lab:2026-12-10": self.deadline(),
            "worker:test": {"kind": "worker_failed", "dispatch_id": "dispatch:test"},
            "health:bridge:exited": {"kind": "health_failure", "signature": "bridge:exited"},
        }
        ids = self.ingest(*samples.values())
        self.assertEqual([self.get(card_id)["source_key"] for card_id in ids], list(samples))
        self.assertEqual(self.tick()["posted"], 4)
        self.assertEqual(self.get(ids[1])["title"], "📥 会议候选 · 阶段会议")
        self.assertEqual(self.get(ids[2])["title"], "⏰ 准备提醒 · Test Lab")
        self.assertEqual(
            inbox.source_key(dict(self.chat(), topic_id=None, sender_id="ou_feng")), "lark:oc_original:ou_feng"
        )

    def test_debounce_merges_and_updates_original_card(self):
        (card_id,) = self.ingest(self.chat())
        self.assertEqual(self.get(card_id)["status"], "pending_debounce")
        self.assertEqual(self.tick(self.now + 239)["posted"], 0)
        self.assertEqual(self.ingest(self.chat("chat2", summary="补交实验截图"), now=self.now + 150), [card_id])
        self.assertEqual(self.tick(self.now + 240)["posted"], 1)
        row = self.get("om_1")
        self.assertEqual(row["card_id"], card_id)
        self.assertIn("补交实验截图", row["summary"])
        self.language.side_effect = None
        self.language.return_value = "**事由** · 最新要求"
        self.ingest(self.chat("chat3"), now=self.now + 300)
        self.assertEqual(self.feishu.call_args.args[0][:5], ["im", "messages", "patch", "--message-id", "om_1"])
        self.assertEqual(self.last_payload()["body"]["elements"][0]["content"], "**事由** · 最新要求")
        self.assertEqual(self.get(card_id)["summary"], "**事由** · 最新要求")
        self.assertEqual(len(json.loads(self.get(card_id)["events_json"])), 3)
        self.assertEqual(self.ingest(self.chat("chat3")), [])
        self.assertEqual(self.sent, 1)

    def test_quiet_boundaries_and_health_bypass(self):
        evening = stamp("23:30")
        card_ids = self.ingest(
            self.deadline(),
            self.chat(),
            {"kind": "worker_failed", "worker_id": "w"},
            {"kind": "health_failure", "signature": "infra"},
            now=evening,
        )
        self.assertEqual(
            [self.get(key)["status"] for key in card_ids],
            ["pending_quiet", "pending_quiet", "pending_quiet", "pending_debounce"],
        )
        self.assertEqual(self.tick(evening)["posted"], 1)
        morning = stamp("08:30") + 86400
        self.assertEqual(self.tick(morning - 1)["posted"], 0)
        self.assertEqual(self.tick(morning)["posted"], 3)
        self.assertEqual(self.get(card_ids[-1])["message_id"], "om_1")

    def test_configurable_quiet_window_preserves_unelapsed_debounce(self):
        quiet = (inbox.clock_time(10, 1), inbox.clock_time(10, 2))
        (card_id,) = self.ingest(self.chat(), quiet_hours=quiet)
        self.tick(self.now + 60, quiet_hours=quiet)
        self.assertEqual(self.get(card_id)["status"], "pending_quiet")
        self.assertEqual(self.tick(self.now + 120, quiet_hours=quiet)["posted"], 0)
        self.assertEqual(self.get(card_id)["status"], "pending_debounce")

    def test_payload_has_three_nonce_bound_actions(self):
        (key,) = self.ingest(self.deadline(card_kind="send_draft"))
        self.tick()
        data = self.last_payload()
        self.assertEqual(data["schema"], "2.0")
        self.assertEqual(data["config"], {"update_multi": True, "width_mode": "compact"})
        self.assertEqual(data["header"]["template"], "blue")
        _, hr_el, main, row_el, hint_el = data["body"]["elements"]
        self.assertEqual(hr_el["tag"], "hr")
        self.assertEqual(hint_el["text_size"], "notation")
        self.assertIn("在本卡片下评论补充要求或追问", hint_el["content"])
        self.assertIn("直接发出将按草稿目标发送", hint_el["content"])
        self.assertEqual(row_el["tag"], "column_set")
        self.assertEqual(row_el["flex_mode"], "bisect")
        self.assertEqual(len(row_el["columns"]), 2)
        snooze, dismiss = [col["elements"][0] for col in row_el["columns"]]
        self.assertEqual(main["tag"], "button")
        self.assertEqual(main["type"], "primary_filled")
        self.assertEqual(
            [button["text"]["content"] for button in (main, snooze, dismiss)], ["直接发出", "稍后 2h", "忽略"]
        )
        for action, button in zip(("send_draft", "snooze", "dismiss"), (main, snooze, dismiss)):
            self.assertEqual(button["width"], "fill")
            self.assertEqual(
                button["behaviors"][0]["value"],
                {
                    "type": "inbox_card",
                    "card_id": key,
                    "action": action,
                    "nonce": self.get(key)["nonce"],
                    "revision": self.get(key)["revision"],
                },
            )

    def test_maybe_relevant_title_header_hint_and_summary(self):
        reference = self.chat(summary="示例同事 · 设备有兼容问题吗？", triage_category="maybe_relevant")
        (card_id,) = self.ingest(reference)
        self.tick(self.now + inbox.CHAT_DEBOUNCE_SEC)
        card = self.get(card_id)
        subject = "示例同事 · 设备有兼容问题吗？"
        self.assertEqual(card["title"], f"💡 未点名 · 供参考 · {subject}")
        payload = self.last_payload()
        self.assertEqual(payload["header"]["title"]["content"], "💡 未点名 · 供参考")
        self.assertEqual(payload["header"]["template"], "wathet")
        self.assertEqual(payload["header"]["subtitle"]["content"], subject)
        self.assertIn("群内未明确点名，疑似与你相关，由你决定是否介入", payload["body"]["elements"][-1]["content"])
        self.assertEqual(
            [button["text"]["content"] for button in card_buttons(payload)], ["接手处理", "稍后 2h", "忽略"]
        )

        model = Mock(return_value="**要点** · 讨论设备兼容性")
        llm_summary = inbox._summarize([reference], [], model)
        self.assertTrue(llm_summary.startswith("**说明**"))
        self.assertTrue(llm_summary.endswith("群内未点名，扫一眼决定是否需要介入。"))
        for summary in (card["summary"], llm_summary):
            self.assertIn("群内未明确点名，疑似与你相关，由你决定是否介入。", summary)
            self.assertIn("群内未点名，扫一眼决定是否需要介入", summary)
            self.assertNotIn("核对交办内容和回复期限", summary)
        self.assertIn("不要编造交办要求或回复期限", model.call_args.args[0])

    def test_actionable_merge_upgrades_card_and_trailing_reference_preserves_priority(self):
        reference = self.chat(summary="设备兼容问题", triage_category="maybe_relevant")
        (card_id,) = self.ingest(reference)
        self.tick(self.now + inbox.CHAT_DEBOUNCE_SEC)
        action = self.chat(
            "action",
            summary="@示例用户 请提交设备测试结果",
            reasons=["直接点名", "明确交办"],
            triage_category="actionable",
        )
        self.assertEqual(self.ingest(action, now=self.now + inbox.CHAT_DEBOUNCE_SEC + 1), [card_id])
        self.assertEqual(self.get(card_id)["title"], "📥 待确认 · @示例用户 请提交设备测试结果")
        self.assertEqual(self.last_payload()["header"]["title"]["content"], "待确认")
        self.assertEqual(self.last_payload()["header"]["template"], "blue")
        trailing_reference = dict(reference, fingerprint="reference-2", summary="第二台也有这个问题吗？")
        ack = self.chat("ack", summary="收到")
        self.assertEqual(inbox._card_title([reference, action, trailing_reference, ack]), inbox._title(action))
        self.assertTrue(inbox._is_maybe_relevant_card([reference, ack]))

    def test_lark_update_suggests_checking_assignment_only_with_assignment_evidence(self):
        for reasons in (["重要联系人", "明确交办"], ["截止日"], ["重要联系人"], ["直接点名"], ["私聊提问"]):
            with self.subTest(reasons=reasons):
                events = [self.chat(reasons=reasons)]
                model = Mock(return_value=None)
                summary = inbox._summarize(events, [], model)
                has_assignment = bool({"明确交办", "截止日"} & set(reasons))
                assignment_action = "打开原会话核对交办内容和回复期限。"
                reply_action = "打开原会话查看上下文并决定是否回复。"
                self.assertIn(assignment_action if has_assignment else reply_action, summary)
                self.assertNotIn(reply_action if has_assignment else assignment_action, summary)
                if not has_assignment:
                    self.assertIn("未命中明确交办或截止日时，不要编造交办要求或回复期限。", model.call_args.args[0])

    def test_fenced_model_summary_and_long_alert_title(self):
        title = "lark-brain 的 docs 同步已超过 2 小时未更新"
        self.language.side_effect = None
        self.language.return_value = f"```markdown\n## 要点\n{title}\n### 建议\n核对同步状态\n```"
        (key,) = self.ingest(dict(kind="health_failure", signature="sync-stale", title=title))
        self.tick()
        summary = "**要点**\n" + title + "\n**建议**\n核对同步状态"
        self.assertEqual(self.get(key)["summary"], summary)
        prompt = self.language.call_args.args[0]
        for rule in ("2–4 行", "禁止代码块围栏", "# 或 ##", "重复卡片标题"):
            self.assertIn(rule, prompt)
        payload = self.last_payload()
        self.assertEqual(
            payload["header"],
            {
                "title": {"tag": "plain_text", "content": "巡检异常"},
                "template": "orange",
            },
        )
        self.assertEqual(payload["body"]["elements"][0]["content"], summary)
        self.assertEqual(card_buttons(payload)[0]["text"]["content"], "接手处理")

    def test_draft_edit_copy_and_unavailable_generation(self):
        (key,) = self.ingest(self.deadline(card_kind="send_draft", draft_text="请看一下材料。"))
        self.tick()
        card = self.get(key)

        def actions(payload):
            return [button["behaviors"][0]["value"]["action"] for button in card_buttons(payload)]

        self.assertEqual(
            actions(inbox.build_card(card)),
            ["send_draft", "draft_edit", "draft_copy", "draft_rewrite", "snooze", "dismiss"],
        )
        elements = self.last_payload()["body"]["elements"]
        self.assertIn("请看一下材料。", elements[0]["content"])
        row, other = [element for element in elements if element["tag"] == "column_set"]
        self.assertEqual(row["flex_mode"], "trisect")
        self.assertEqual(other["flex_mode"], "bisect")
        buttons = [column["elements"][0] for column in row["columns"]]
        self.assertEqual([button["text"]["content"] for button in buttons], ["改字", "复制", "换口吻"])
        self.assertTrue(all(button["width"] == "fill" for button in buttons))
        card["events_json"] = json.dumps([dict(card_kind="send_draft", needs_review=True)])
        self.assertEqual(actions(inbox.build_card(card)), ["draft_edit", "snooze", "dismiss"])

    def test_focus_holds_once_releases_text_digest_and_allows_p0(self):
        with TemporaryDirectory() as directory:
            db_path = Path(directory) / "nerve_state.sqlite"
            loops_db = db_path.with_name(inbox.LOOPS_DB.name)
            inbox.open_loops.handle_focus_command(loops_db, "/focus 1m", now=self.now)
            self.ingest(self.deadline(), {"kind": "health_failure", "signature": "outage", "priority": "p0"})
            report = self.tick(loops_db=loops_db)
            self.assertEqual((report["posted"], report["focus_held"]), (1, 1))
            self.assertEqual(self.tick(loops_db=loops_db)["focus_held"], 0)
            digest_runner = Mock(return_value={"ok": True, "data": {"message_id": "om_digest"}})
            for offset in (60, 120):
                event_watcher._loop_cycle(db_path, now=self.now + offset, lark_runner=digest_runner)
            digest_runner.assert_called_once()
            args = digest_runner.call_args.args[0]
            self.assertIn(inbox.OWNER_ID, args)
            self.assertIn("项目准备", args[-1])
            self.assertFalse(inbox.open_loops.pending_actions(loops_db))

    def test_tick_repairs_posted_card_once(self):
        (key,) = self.ingest(self.deadline())
        self.tick()
        with self.db:
            self.db.execute(
                "UPDATE inbox_cards SET summary=? WHERE card_id=?", ("```markdown\n## 项目\n准备\n```", key)
            )
        self.feishu.reset_mock()
        self.tick()
        self.tick()
        self.assertEqual(self.get(key)["summary"], "**项目**\n准备")
        self.assertEqual(self.feishu.call_count, 1)

    def test_snooze_patches_and_restores_after_quiet_hours(self):
        now = stamp("22:00")
        (key,) = self.ingest(self.deadline(), now=now)
        self.tick(now)
        nonce = self.get(key)["nonce"]
        result = inbox.mark_card_status(self.db, key, "snoozed", now=now, expected_nonce=nonce, lark_runner=self.feishu)
        self.assertEqual(result["snooze_until"], now + 7200)
        self.assertEqual(len(self.last_payload()["body"]["elements"]), 1)
        self.assertIsNone(
            inbox.mark_card_status(self.db, key, "dismissed", expected_nonce=nonce, lark_runner=self.feishu)
        )
        self.assertEqual(self.tick(now + 7200)["restored"], 0)
        self.assertEqual(self.tick(stamp("08:30") + 86400)["restored"], 1)
        self.assertEqual(len(card_buttons(self.last_payload())), 3)
        self.assertNotEqual(self.get(key)["nonce"], nonce)
        self.assertEqual(self.sent, 1)

    def test_snoozed_event_merges_and_expired_card_does_not_reopen_on_replay(self):
        (key,) = self.ingest(self.deadline())
        self.tick()
        inbox.mark_card_status(
            self.db,
            key,
            "snoozed",
            now=self.now,
            snooze_until=self.now + 2 * inbox.EXPIRE_SECONDS,
            lark_runner=self.feishu,
        )
        self.assertEqual(self.ingest(self.deadline(fingerprint="new"), now=self.now + 10), [key])
        self.assertEqual(self.get(key)["status"], "snoozed")
        self.assertEqual(self.tick(self.now + inbox.EXPIRE_SECONDS + 9)["expired"], 0)
        self.assertEqual(self.tick(self.now + inbox.EXPIRE_SECONDS + 10)["expired"], 1)
        self.assertEqual(self.last_payload()["header"]["title"]["content"], "已过期归档")
        self.assertEqual(self.last_payload()["header"]["template"], "grey")
        self.assertEqual(len(self.last_payload()["body"]["elements"]), 1)
        self.assertEqual(self.ingest(self.deadline()), [])
        (new_key,) = self.ingest(self.deadline(fingerprint="later"))
        self.assertNotEqual(new_key, key)

    def test_self_resolution_before_and_after_post(self):
        first, second = self.ingest(self.chat(), self.chat("second", topic_id="other"))
        self.assertEqual(self.tick(self.now + 240, probe_fn=lambda card: card["card_id"] == first)["self_resolved"], 1)
        self.assertEqual(self.get(first)["status"], "self_resolved")
        self.assertIsNone(self.get(first)["message_id"])
        self.probe.side_effect = TimeoutError
        self.assertEqual(self.tick()["self_resolved"], 0)
        result = inbox.check_self_resolved(
            self.db, probe_fn=lambda card: True, lark_runner=self.feishu, now=self.now + 300
        )
        self.assertEqual(result, [second])
        self.assertEqual(self.last_payload()["header"]["template"], "green")
        self.assertEqual(self.last_payload()["header"]["title"]["content"], "已自行处理")
        self.assertEqual(len(self.last_payload()["body"]["elements"]), 1)

    def test_default_owner_probe_checks_chat_sender_and_strict_timestamp(self):
        (key,) = self.ingest(self.chat(message_ts=self.now - 30))
        stamp_after = (self.now - 1) * 1000
        rows = [
            {"ts": stamp_after, "chat_id": "oc_other", "sender_id": inbox.OWNER_ID, "root_id": "topic"},
            {"ts": stamp_after, "chat_id": "oc_original", "sender_id": "ou_someone", "root_id": "topic"},
            {"ts": self.now - 30, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID, "root_id": "topic"},
            {"ts": stamp_after, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID, "root_id": "other-topic"},
            {"ts": stamp_after, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID},
        ]
        response = {"filters": {"chat_id": "oc_original"}, "messages": rows}
        with patch.object(inbox.patrol_engine, "_brain_request", return_value=response) as request:
            self.assertEqual(inbox.check_self_resolved(self.db, now=self.now), [])
            rows.append({"ts": stamp_after, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID, "root_id": "topic"})
            self.assertEqual(inbox.check_self_resolved(self.db, now=self.now), [key])
        self.assertEqual(request.call_args.args[:2], ("/messages", 2))
        self.assertEqual(request.call_args.args[2]["sender"], "示例用户")
        self.assertEqual(request.call_args.args[2]["chat_id"], "oc_original")

    def test_owner_reply_must_follow_latest_merged_assignment(self):
        (key,) = self.ingest(self.chat(message_ts=self.now - 30, message_id="om_first"))
        self.ingest(self.chat("new", message_ts=self.now + 100, message_id="om_new"), now=self.now + 120)
        rows = [{"ts": self.now + 80, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID, "root_id": "topic"}]
        response = {"filters": {"chat_id": "oc_original"}, "messages": rows}
        with patch.object(inbox.patrol_engine, "_brain_request", return_value=response):
            self.assertEqual(self.tick(self.now + 240, probe_fn=None)["posted"], 1)
            self.assertEqual(self.get(key)["status"], "active")
            rows.append(
                {
                    "ts": self.now + 230,
                    "chat_id": "oc_original",
                    "sender_id": inbox.OWNER_ID,
                    "thread_id": "other-topic",
                }
            )
            self.assertEqual(self.tick(self.now + 300, probe_fn=None)["self_resolved"], 0)
            rows.append(
                {"ts": self.now + 250, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID, "reply_to": "om_new"}
            )
            self.assertEqual(self.tick(self.now + 300, probe_fn=None)["self_resolved"], 1)

    def test_private_chat_can_resolve_without_topic_links_but_unknown_group_cannot(self):
        private, group = self.ingest(
            self.chat("private", chat_id="oc_private", chat_type="p2p", topic_id=None, message_ts=self.now - 10),
            self.chat("group", topic_id=None, message_ts=self.now - 10),
        )
        rows = [
            {"ts": self.now, "chat_id": chat_id, "sender_id": inbox.OWNER_ID, "reply_to": "om_unknown"}
            for chat_id in ("oc_private", "oc_original")
        ]
        with patch.object(
            inbox.patrol_engine,
            "_brain_request",
            side_effect=lambda endpoint, timeout, payload: {
                "filters": {"chat_id": payload["chat_id"]},
                "messages": rows,
            },
        ):
            resolved = inbox.check_self_resolved(self.db, lark_runner=self.feishu, now=self.now)
        self.assertEqual(resolved, [private])
        self.assertEqual(self.get(group)["status"], "pending_debounce")

    def test_group_direct_reply_to_original_resolves(self):
        (key,) = self.ingest(self.chat(topic_id=None, message_ts=self.now - 10, message_id="om_source"))
        response = {
            "filters": {"chat_id": "oc_original"},
            "messages": [
                {"ts": self.now, "chat_id": "oc_original", "sender_id": inbox.OWNER_ID, "reply_to": "om_source"},
            ],
        }
        with patch.object(inbox.patrol_engine, "_brain_request", return_value=response):
            self.assertEqual(inbox.check_self_resolved(self.db, now=self.now), [key])

    def test_brain_chat_mapping_rejects_ambiguous_names(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "meta.db"
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("CREATE TABLE entity (id, type, name)")
                db.execute("INSERT INTO entity VALUES ('chat:oc_original', 'chat', '项目群')")
                db.commit()
                with patch.object(inbox, "BRAIN_META", path):
                    self.assertEqual(inbox._brain_chat_name("oc_original"), "项目群")
                    db.execute("INSERT INTO entity VALUES ('chat:oc_other', 'chat', '另一项目群')")
                    db.commit()
                    self.assertIsNone(inbox._brain_chat_name("oc_original"))
                    self.assertIsNone(inbox._brain_chat_name("oc_original", "项目群"))

    def test_failed_delivery_retries_with_same_identity_and_pending_patch_recovers(self):
        (key,) = self.ingest(self.deadline())
        self.feishu.side_effect = [
            {"ok": False},
            {"ok": True, "data": {"message_id": "om_retry"}},
            {"ok": True},
            RuntimeError,
            {"ok": True},
        ]
        self.assertEqual(self.tick()["delivery_errors"], [key])
        first_args = self.feishu.call_args.args[0]
        self.assertEqual(self.get(key)["status"], "pending_debounce")
        self.assertEqual(self.tick(self.now + 60)["posted"], 1)
        self.assertEqual(self.feishu.call_args_list[1].args[0], first_args)
        updated = inbox.mark_card_status(self.db, key, "dismissed", lark_runner=self.feishu)
        self.assertEqual(updated["status"], "dismissed")
        self.assertEqual(updated["patch_pending"], 1)
        self.assertEqual(self.tick(self.now + 120)["delivery_errors"], [])
        self.assertEqual(self.get(key)["patch_pending"], 0)

    def test_ambiguous_delivery_retries_within_window_and_stops_beyond_window(self):
        (key,) = self.ingest(self.deadline())
        self.feishu.side_effect = TimeoutError
        self.assertEqual(self.tick()["delivery_errors"], [key])
        # Within the 55-minute idempotency window, awaiting_receipt safely retries with the same key.
        self.assertEqual(self.tick(self.now + 60)["delivery_errors"], [key])
        self.assertEqual(self.feishu.call_count, 2)
        self.assertEqual(self.feishu.call_args_list[0].args[0], self.feishu.call_args_list[1].args[0])
        result = self.tick(self.now + inbox.SEND_RETRY_WINDOW)
        self.assertEqual(result["delivery_unconfirmed"], [key])
        self.assertEqual(result["delivery_errors"], [])
        self.assertEqual(self.get(key)["status"], "delivery_unconfirmed")
        self.assertEqual(self.feishu.call_count, 2)

    def test_gateway_failure_keeps_reconciling_the_same_send(self):
        (key,) = self.ingest(self.deadline())
        payload = {"ok": False, "error": {"type": "api_error", "http_status": 503}}
        failure = subprocess.CalledProcessError(1, ["lark-cli"], output=json.dumps(payload))
        self.feishu.side_effect = [failure, payload, {"ok": True, "data": {"message_id": "om_retry"}}]
        self.assertEqual(self.tick()["delivery_errors"], [key])
        self.assertEqual(self.get(key)["delivery_note"], "awaiting_receipt")
        self.assertEqual(self.tick(self.now + 60)["delivery_errors"], [key])
        self.assertEqual(self.get(key)["delivery_note"], "awaiting_receipt")
        self.assertEqual(self.tick(self.now + 120)["posted"], 1)
        sent = [call.args[0] for call in self.feishu.call_args_list if call.args[0][1] == "+messages-send"]
        self.assertEqual(sent, [sent[0]] * 3)

    def test_overnight_timeout_transitions_once_and_preserves_reconciliation_record(self):
        start = stamp("23:25")
        (key,) = self.ingest(self.deadline(), now=start)
        self.feishu.side_effect = TimeoutError
        self.assertEqual(self.tick(start)["delivery_errors"], [key])
        self.tick(stamp("23:30"))
        self.assertEqual(self.get(key)["status"], "pending_quiet")
        morning = stamp("08:30") + 24 * 3600
        self.assertEqual(self.tick(morning)["delivery_unconfirmed"], [key])
        self.assertEqual(self.tick(morning + 60)["delivery_unconfirmed"], [])
        self.assertEqual(self.get(key)["send_reserved_at"], start)
        self.assertIn("55 minutes", self.get(key)["delivery_note"])
        self.assertEqual(self.ingest(self.deadline(), now=morning), [])
        self.feishu.assert_called_once()

    def test_stale_pending_card_with_no_send_reservation_expires(self):
        start = stamp("23:30")
        (key,) = self.ingest(self.deadline(), now=start)
        self.assertEqual(self.tick(start + inbox.EXPIRE_SECONDS)["expired"], 1)
        self.assertEqual(self.get(key)["status"], "expired")
        self.feishu.assert_not_called()

    def test_same_kind_draft_merge_replaces_button_and_rejects_stale_claim(self):
        (key,) = self.ingest(self.deadline(card_kind="send_draft", draft_text="旧稿"))
        self.tick()
        old = self.get(key)
        self.ingest(
            self.deadline(fingerprint="new-draft", card_kind="send_draft", draft_text="新稿"), now=self.now + 60
        )
        new = self.get(key)
        self.assertEqual(new["revision"], old["revision"] + 1)
        self.assertNotEqual(new["nonce"], old["nonce"])
        button = card_buttons(self.last_payload())[0]
        token = button["behaviors"][0]["value"]
        self.assertEqual((token["nonce"], token["revision"]), (new["nonce"], new["revision"]))
        for nonce, revision in (
            (old["nonce"], None),
            (new["nonce"], old["revision"]),
            (old["nonce"], new["revision"]),
            (None, new["revision"]),
        ):
            with self.subTest(nonce=nonce, revision=revision):
                self.assertIsNone(
                    inbox.mark_card_status(
                        self.db,
                        key,
                        "sending",
                        expected_nonce=nonce,
                        expected_revision=revision,
                        lark_runner=self.feishu,
                    )
                )
        claimed = inbox.mark_card_status(
            self.db,
            key,
            "sending",
            expected_nonce=new["nonce"],
            expected_revision=new["revision"],
            lark_runner=self.feishu,
        )
        self.assertEqual(claimed["status"], "sending")

    def test_takeover_rechecks_version_after_refresh(self):
        (key,) = self.ingest(self.deadline())
        self.tick()
        initial = self.get(key)

        def refresh(card):
            self.ingest(self.deadline(fingerprint="new"), now=self.now + 60)
            return []

        self.assertIsNone(
            inbox.build_takeover_context(
                self.db,
                key,
                expected_nonce=initial["nonce"],
                expected_revision=initial["revision"],
                refresh_fn=refresh,
                lark_runner=self.feishu,
                request_id="stale",
            )
        )
        current = self.get(key)
        refresh_current = Mock(return_value=[])
        self.assertIsNone(
            inbox.build_takeover_context(
                self.db,
                key,
                expected_nonce=current["nonce"],
                expected_revision=initial["revision"],
                refresh_fn=refresh_current,
                lark_runner=self.feishu,
            )
        )
        refresh_current.assert_not_called()
        self.assertEqual(self.get(key)["status"], "active")
        self.assertEqual(inbox.pending_takeovers(self.db, "stale"), [])
        accepted = inbox.build_takeover_context(
            self.db,
            key,
            expected_nonce=current["nonce"],
            expected_revision=current["revision"],
            refresh_fn=refresh_current,
            lark_runner=self.feishu,
        )
        self.assertEqual([event["fingerprint"] for event in accepted["events"]], ["deadline1", "new"])

    def test_comment_fast_path_and_classifier_fallback(self):
        row = {"summary": "整理材料"}
        for text in ("开干", "做吧", "去查原文", "帮我写", "直接发", "用 neon", "改代码", "切换模型"):
            with self.subTest(text=text):
                self.assertEqual(
                    inbox.classify_card_comment(row, text, llm_fn=self.language)["decision"], "escalate_to_orca"
                )
        self.language.assert_not_called()
        self.assertEqual(
            inbox.classify_card_comment(row, "什么时候", llm_fn=self.language)["decision"], "escalate_to_orca"
        )
        self.language.assert_called_once()
        self.assertEqual(self.language.call_args.kwargs, {"timeout": 2.5})
        result = inbox.classify_card_comment(
            row,
            "什么时候",
            llm_fn=lambda *args, **kwargs: (
                '```json\n{"decision":"light_discuss","reply":"周五","updated_summary":"周五交","reason":"时间追问"}\n```'
            ),
        )
        self.assertEqual(
            result, {"decision": "light_discuss", "reply": "周五", "updated_summary": "周五交", "reason": "时间追问"}
        )
        light = Mock(return_value={"decision": "light_discuss", "reply": "先保留现状"})
        self.assertEqual(
            inbox.classify_card_comment(row, "暂不开干，也不用 neon", llm_fn=light)["decision"], "light_discuss"
        )
        light.assert_called_once()

    def test_comment_patch_and_takeover_context_claim_once(self):
        (key,) = self.ingest(self.chat(message_id="om_source"))
        self.tick(self.now + 240)
        row = inbox.record_card_comment(self.db, key, "改成周四", updated_summary="周四前整理", lark_runner=self.feishu)
        self.assertEqual(row["summary"], "周四前整理")
        self.assertIn("周四前整理", self.last_payload()["body"]["elements"][0]["content"])
        row = inbox.record_card_comment(self.db, key, "只要图片", lark_runner=self.feishu)
        self.assertIn("只要图片", row["summary"])
        self.ingest(self.chat("update", message_id="om_new"), now=self.now + 300)
        refresh = Mock(return_value=[{"message_id": "om_new"}, {"message_id": "om_latest", "text": "已给材料"}])
        self.assertIsNone(inbox.build_takeover_context(self.db, key, expected_nonce="stale", refresh_fn=refresh))
        refresh.assert_not_called()
        context = inbox.build_takeover_context(
            self.db,
            key,
            trigger_comment="开干",
            refresh_fn=refresh,
            expected_nonce=self.get(key)["nonce"],
            lark_runner=self.feishu,
        )
        self.assertEqual([entry["text"] for entry in context["comments"]], ["改成周四", "只要图片"])
        self.assertEqual([entry["fingerprint"] for entry in context["events"]], ["chat1", "update"])
        self.assertEqual(context["latest_messages"], [{"message_id": "om_latest", "text": "已给材料"}])
        self.assertEqual(context["trigger_comment"], "开干")
        self.assertEqual(self.get(key)["status"], "handed_off")
        self.assertIsNone(inbox.build_takeover_context(self.db, key, refresh_fn=refresh))
        refresh.assert_called_once()

    def test_takeover_continues_when_refresh_fails_and_sent_is_supported(self):
        key, other = self.ingest(self.deadline(), self.deadline(project_id="next"))
        self.tick()
        result = inbox.build_takeover_context(
            self.db, key, refresh_fn=Mock(side_effect=OSError), lark_runner=self.feishu
        )
        self.assertEqual(result["latest_messages"], [])
        self.assertEqual(self.get(key)["status"], "handed_off")
        result = inbox.mark_card_status(self.db, other, "sent", lark_runner=self.feishu)
        self.assertEqual(result["status"], "sent")
        self.assertEqual(self.last_payload()["header"]["title"]["content"], "已发出")

    def test_flash_uses_magpie_first_and_surge_fallback_with_usage_log(self):
        import io
        import os

        payload = {
            "id": "ds-inbox-1",
            "model": "deepseek-flash",
            "choices": [{"message": {"content": " 摘要 "}}],
            "usage": {"prompt_tokens": 80, "prompt_cache_hit_tokens": 10, "completion_tokens": 12},
        }
        with TemporaryDirectory() as td:
            usage_log = Path(td) / "direct.jsonl"
            with (
                patch.dict(os.environ, {"PIKA_DEEPSEEK_USAGE_LOG": str(usage_log), "PIKA_MAGPIE_CALLER_KEY": "stub"}),
                patch.object(inbox, "_credential", return_value="test-secret"),
                patch.object(inbox.deepseek_client, "_OPENERS", local()),
                patch.object(inbox.deepseek_client.urllib.request, "build_opener") as build,
            ):
                opener = build.return_value
                opener.open.return_value = io.BytesIO(json.dumps(payload).encode())
                self.assertEqual(inbox._flash("一条消息\n两行", timeout=4), "摘要")
                req = opener.open.call_args.args[0]
                self.assertEqual(req.full_url, "http://127.0.0.1:3425/v1/chat/completions")
                self.assertEqual(req.get_header("User-agent"), "pika-feishu/inbox_cards")
                body = json.loads(req.data)
                self.assertEqual(
                    (body["model"], body["temperature"], body["thinking"]),
                    ("deepseek/deepseek-flash", 0, {"type": "disabled"}),
                )
                self.assertEqual(body["messages"][-1]["content"], "一条消息\n两行")

                # Magpie unavailable -> Surge proxy fallback + local usage log
                opener.open.side_effect = [OSError("down"), io.BytesIO(json.dumps(payload).encode())]
                self.assertEqual(inbox._flash("一条消息\n两行", timeout=4), "摘要")
                fallback_req = opener.open.call_args_list[-1].args[0]
                self.assertEqual(fallback_req.full_url, "https://api.deepseek.com/chat/completions")
                self.assertEqual(fallback_req.get_header("Authorization"), "Bearer test-secret")
                proxy_handler = build.call_args_list[-1].args[0]
                self.assertEqual(proxy_handler.proxies, {"https": "http://127.0.0.1:6152"})
                self.assertTrue(usage_log.exists())
                logged = json.loads(usage_log.read_text(encoding="utf-8").splitlines()[0])
                self.assertEqual(logged["caller"], "pika-feishu/inbox_cards")
                self.assertEqual((logged["in"], logged["cache_read"], logged["out"]), (70, 10, 12))

    def test_patrol_reports_persisted_counts_and_keys_without_writes(self):
        with TemporaryDirectory() as folder:
            path = Path(folder) / "nerve.sqlite"
            self.assertEqual(patrol.inbox_signals(path)["source_keys"], [])
            self.assertFalse(path.exists())
            with closing(inbox.open_db(path)) as db:
                inbox.ingest_events(db, [self.deadline()], now=self.now, llm_fn=self.language)
                inbox.tick(db, now=self.now, lark_runner=self.feishu, probe_fn=self.probe)
                inbox.ingest_events(db, [self.chat()], now=stamp("23:30"), llm_fn=self.language)
            result = patrol.inbox_signals(path)
            self.assertEqual((result["active"], result["pending_quiet"]), (1, 1))
            self.assertEqual(result["source_keys"], ["deadline:test-lab:2026-12-10", "lark:oc_original:topic"])
            self.assertEqual({row["message_id"] for row in result["cards"]}, {"om_1", None})

    def test_excluded_chats_do_not_create_cards_while_inbox_delivery_stays_intact(self):
        excluded = (
            self.chat(chat_id="oc_testfeed", chat_name="测试订阅群", fingerprint="f1"),
            self.chat(chat_id="oc_testinbox", chat_name="情报匣", fingerprint="f2"),
            self.chat(chat_id="oc_testcommand", chat_name="指挥舱", fingerprint="f3"),
            self.chat(chat_id="oc_testdm", chat_name="Pika", fingerprint="f4"),
            self.chat(chat_id="oc_unknown_id", chat_name="测试订阅群", fingerprint="f5"),
        )
        for ev in excluded:
            self.assertIsNone(inbox.source_key(ev))
        self.assertEqual(self.ingest(*excluded), [])
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox_cards").fetchone()[0], 0)

        (normal_id,) = self.ingest(self.chat())
        inbox.tick(self.db, now=self.now + 300, lark_runner=self.feishu, probe_fn=self.probe)
        self.assertEqual(self.get(normal_id)["status"], "active")
        self.assertIn(inbox.INBOX_CHAT_ID, self.feishu.call_args.args[0])

    def test_bot_p2p_excluded_while_human_p2p_creates_card(self):
        bot_dm_1 = self.chat(
            chat_id="oc_bot_dm1", chat_name="Tibo", chat_type="p2p", sender_id="cli_tibo", fingerprint="b1"
        )
        bot_dm_2 = self.chat(chat_id="oc_bot_dm2", chat_name="Hermes", reason="p2p", is_bot=True, fingerprint="b2")
        human_dm = self.chat(
            chat_id="oc_human_dm",
            chat_name="示老师",
            chat_type="p2p",
            p2p_target_type="user",
            sender_id="ou_feng",
            sender="示老师",
            topic_id=None,
            fingerprint="h1",
        )
        self.assertIsNone(inbox.source_key(bot_dm_1))
        self.assertIsNone(inbox.source_key(bot_dm_2))
        self.assertEqual(inbox.source_key(human_dm), "lark:oc_human_dm:ou_feng")
        (card_id,) = self.ingest(bot_dm_1, bot_dm_2, human_dm)
        self.assertEqual(self.get(card_id)["chat_id"], "oc_human_dm")

    def test_lark_brain_five_subsources_merge_into_single_summary_card(self):
        sources = ("messages", "docs", "calendar", "minutes", "index_built_at")
        events = [
            {
                "kind": "health_failure",
                "check_name": "lark_brain",
                "signature": f"lark_brain:stale:{source}",
                "fingerprint": f"health-{source}",
                "summary": f"{source} 同步超时",
            }
            for source in sources
        ]
        for split_at in (len(events), 2):
            with self.subTest(split_at=split_at):
                (card_id,) = self.ingest(*events[:split_at])
                if split_at < len(events):
                    self.assertEqual(self.ingest(*events[split_at:], now=self.now + 60), [card_id])
                (row,) = self.db.execute("SELECT * FROM inbox_cards")
                self.assertEqual(row["source_key"], "health:lark_brain")
                self.assertIn("5 项异常", row["title"])
                for source in sources:
                    self.assertIn(source, row["summary"])
                self.assertEqual(
                    inbox.resolve_recovered_health_cards(
                        self.db, ["lark_brain"], now=self.now + 120, lark_runner=self.feishu
                    ),
                    [card_id],
                )
                self.assertEqual(self.get(card_id)["status"], "recovered")
                with self.db:
                    self.db.execute("DELETE FROM inbox_cards")

    def test_same_chat_same_speaker_missing_sender_id_and_short_messages_merge_within_3m(self):
        (flat,) = self.ingest(self.chat("flat", topic_id=None, sender_id="ou_feng", message_ts=self.now))
        name_only = self.chat("name", topic_id=None, message_ts=self.now + 181)
        self.assertEqual(self.ingest(name_only, now=self.now + 181), [flat])
        self.assertEqual(len(json.loads(self.get(flat)["events_json"])), 2)
        (other_flat,) = self.ingest(self.chat("other-flat", topic_id=None, sender_id="ou_other"))
        self.assertNotEqual(other_flat, flat)

        chat = "oc_topic"
        root = self.chat(
            "root", chat_id=chat, topic_id="topic", message_id="om_root", sender_id="ou_feng", message_ts=self.now
        )
        (card_id,) = self.ingest(root)
        short = self.chat(
            "short",
            chat_id="chat:" + chat,
            topic_id=None,
            message_ts=self.now + 180,
            summary="示例同事 · 项目群 ·  补发   截图",
        )
        followup = self.chat(
            "followup",
            chat_id=chat,
            topic_id=None,
            sender_id="ou_feng",
            message_ts=self.now + 360,
            message_id="om_followup",
        )
        reply = self.chat(
            "reply", chat_id=chat, topic_id=None, root_id="om_followup", sender_id="ou_feng", message_ts=self.now + 400
        )
        self.assertEqual(self.ingest(short, followup, reply, now=self.now + 400), [card_id])
        self.assertEqual(
            [e["fingerprint"] for e in json.loads(self.get(card_id)["events_json"])],
            ["root", "short", "followup", "reply"],
        )
        (different_topic,) = self.ingest(
            self.chat("other-topic", chat_id=chat, topic_id="other", sender_id="ou_feng", message_ts=self.now + 401)
        )
        (different_sender,) = self.ingest(
            self.chat("other-sender", chat_id=chat, topic_id=None, sender_id="ou_other", message_ts=self.now + 401)
        )
        (late,) = self.ingest(
            self.chat("late", chat_id=chat, topic_id=None, sender_id="ou_feng", message_ts=self.now + 582)
        )
        self.assertEqual(len({card_id, different_topic, different_sender, late}), 4)
        self.assertEqual(self.ingest(followup, now=self.now + 600), [])

        (recent,) = self.ingest(self.chat("recent", chat_id="oc_recent", topic_id="recent", message_ts=self.now + 120))
        older = self.chat("older", chat_id="oc_recent", topic_id="older", message_ts=self.now + 60)
        tail = self.chat("tail", chat_id="oc_recent", topic_id=None, message_ts=self.now + 130)
        _, updated = self.ingest(older, tail, now=self.now + 140)
        self.assertEqual(updated, recent)
        newest = self.chat("newest", chat_id="oc_recent", topic_id="newest", message_ts=self.now + 150)
        later = self.chat("later", chat_id="oc_recent", topic_id=None, message_ts=self.now + 160)
        (newest_card,) = self.ingest(newest, later, now=self.now + 170)
        self.assertEqual(
            [e["fingerprint"] for e in json.loads(self.get(newest_card)["events_json"])], ["newest", "later"]
        )

    def test_standalone_low_info_lark_update_suppressed_without_open_card(self):
        punct = self.chat("punct", summary="示例同事 · 。。。", message_ts=self.now + 90)
        ack = self.chat("ack", topic_id=None, summary="项目群 · 示例同事 · @示例用户 哦哦", message_ts=self.now + 120)
        self.assertEqual(self.ingest(punct, ack), [])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM inbox_cards").fetchone()[0], 0)
        self.language.assert_not_called()

        (card_id,) = self.ingest(self.chat("original", message_id="om_original", message_ts=self.now))
        title = self.get(card_id)["title"]
        self.assertEqual(self.ingest(punct, ack, now=self.now + 120), [card_id])
        self.assertEqual(self.get(card_id)["title"], title)
        self.assertEqual(len(json.loads(self.get(card_id)["events_json"])), 3)
        response = {
            "filters": {"chat_id": "oc_original"},
            "messages": [
                {"sender_id": inbox.OWNER_ID, "ts": self.now + 60, "chat_id": "oc_original", "reply_to": "om_original"},
            ],
        }
        with patch.object(inbox.patrol_engine, "_brain_request", return_value=response):
            self.assertEqual(inbox.check_self_resolved(self.db, now=self.now + 121), [card_id])
        self.assertEqual(self.get(card_id)["status"], "self_resolved")

    def test_health_failure_merges_by_service_and_resolves_on_recovery(self):
        ev1 = {
            "kind": "health_failure",
            "check_name": "lark_brain",
            "signature": "lark_brain:stale:minutes",
            "fingerprint": "fp_lb_1",
            "summary": "lark-brain 的 minutes 同步已超过 2 小时未更新。",
        }
        ev2 = {
            "kind": "health_failure",
            "check_name": "lark_brain",
            "signature": "lark_brain:stale:calendar",
            "fingerprint": "fp_lb_2",
            "summary": "lark-brain 的 calendar 同步已超过 2 小时未更新。",
        }
        (card_id,) = self.ingest(ev1)
        self.assertEqual(self.get(card_id)["source_key"], "health:lark_brain")
        self.assertEqual(self.tick()["posted"], 1)
        self.assertEqual(self.ingest(ev2, now=self.now + 30), [card_id])
        row = self.get(card_id)
        self.assertIn("minutes", row["summary"])
        self.assertIn("calendar", row["summary"])
        self.assertIn("2 项异常", row["title"])
        self.assertEqual(self.feishu.call_args.args[0][:5], ["im", "messages", "patch", "--message-id", "om_1"])

        # Legacy per-subitem cards (including handed_off) also resolve on recovery.
        with inbox.patrol_engine.write_transaction(self.db):
            self.db.execute(
                """INSERT INTO inbox_cards
                   (card_id, source_key, kind, card_kind, status, nonce, title, summary,
                    events_json, first_seen_at, due_at, updated_at, message_id)
                   VALUES (?, ?, 'health_failure', 'takeover', 'handed_off', 'n1', '⚠️ 待处理 · docs',
                           'docs stale', '[]', ?, ?, ?, 'om_legacy_1')""",
                ("legacy_docs", "health:lark_brain:stale:docs", self.now, self.now, self.now),
            )
            self.db.execute(
                """INSERT INTO inbox_cards
                   (card_id, source_key, kind, card_kind, status, nonce, title, summary,
                    events_json, first_seen_at, due_at, updated_at, message_id)
                   VALUES (?, ?, 'health_failure', 'takeover', 'active', 'n2', '⚠️ 待处理 · no_ready',
                           'bridge no_ready', '[]', ?, ?, ?, 'om_legacy_2')""",
                ("legacy_bridge", "health:feishu_bridge:no_ready", self.now, self.now, self.now),
            )
        resolved = inbox.resolve_recovered_health_cards(
            self.db, ["lark_brain", "feishu_bridge"], now=self.now + 60, lark_runner=self.feishu
        )
        self.assertEqual(set(resolved), {card_id, "legacy_docs", "legacy_bridge"})
        for cid in (card_id, "legacy_docs", "legacy_bridge"):
            updated = self.get(cid)
            self.assertEqual(updated["status"], "recovered")
            self.assertEqual(updated["patch_pending"], 0)
            payload = inbox.build_card(updated)
            self.assertEqual(payload["header"]["template"], "green")
            self.assertEqual(payload["header"]["title"]["content"], "✅ 已恢复")
            self.assertEqual([e["tag"] for e in payload["body"]["elements"]], ["markdown"])

    def test_health_auto_repair_ignored_and_escalated_card_shows_attempts_and_reason(self):
        auto_repair = {
            "kind": "health_auto_repair",
            "check_name": "lark_brain",
            "fingerprint": "fp_auto_1",
            "summary": "docs stale",
        }
        self.assertEqual(self.ingest(auto_repair), [])
        self.assertEqual(self.db.execute("SELECT count(*) FROM inbox_cards").fetchone()[0], 0)

        escalated = {
            "kind": "health_failure",
            "check_name": "lark_brain",
            "signature": "lark_brain:need_user_authorization",
            "fingerprint": "fp_esc_1",
            "summary": "lark-brain 用户身份授权失效。",
            "command": "lark-cli auth login --profile=test_brain",
            "attempted_actions": ["已执行 lark-cli auth status 核验身份状态"],
            "escalation_reason": "需要主人本人重新授权或完成登录（token 失效 / OAuth 授权）。",
        }
        (cid,) = self.ingest(escalated)
        self.tick()
        summary = self.get(cid)["summary"]
        self.assertIn("已尝试动作", summary)
        self.assertIn("已执行 lark-cli auth status 核验身份状态", summary)
        self.assertIn("需主人介入原因", summary)
        self.assertIn("重新授权", summary)

        # Even if LLM summarizes without those headings, deterministic sections are preserved
        self.language.side_effect = None
        self.language.return_value = "**要点**：授权过期\n**建议**：重新登录"
        (cid2,) = self.ingest(
            dict(
                escalated,
                check_name="sentinel",
                signature="sentinel:disk_permission",
                fingerprint="fp_esc_2",
                attempted_actions=["已检查磁盘权限"],
                escalation_reason="需要主人放行 macOS 磁盘权限。",
            ),
            now=self.now + 10,
        )
        self.tick(self.now + 10)
        summary2 = self.get(cid2)["summary"]
        self.assertIn("**已尝试动作**", summary2)
        self.assertIn("已检查磁盘权限", summary2)
        self.assertIn("**需主人介入原因**", summary2)
        self.assertIn("macOS 磁盘权限", summary2)

    def test_brain_owner_id_url_thread_grouping_and_ack_title_protection(self):
        # Owner from lark-brain app scope is always rejected
        own = self.chat(sender="旁人昵称", sender_id=inbox.BRAIN_OWNER_ID, topic_id=None)
        self.assertIsNone(inbox.source_key(own))

        # URL open_thread_id groups messages even without explicit thread_id field
        url_thread = "https://applink.feishu.cn/client/thread/open?open_chat_id=oc_original&open_thread_id=omt_thread77"
        first = self.chat(
            "fp1", sender="示例同事", topic_id=None, url=url_thread, summary="示例同事 · 发个 prompt 给我的 bot"
        )
        second = self.chat("fp2", sender="示例同事", topic_id=None, url=url_thread, summary="示例同事 · @示例用户 哦哦")
        self.assertEqual(inbox.source_key(first), "lark:oc_original:omt_thread77")
        (cid1,) = self.ingest(first, now=self.now)
        (cid2,) = self.ingest(second, now=self.now + 30)
        self.assertEqual(cid1, cid2)
        self.assertIn("发个 prompt", self.get(cid1)["title"])
        self.assertNotIn("哦哦", self.get(cid1)["title"])

    def test_flat_group_self_resolves_for_brain_owner_reply(self):
        flat = self.chat(
            sender="示例同事",
            sender_id="ou_feng",
            topic_id=None,
            message_ts=self.now - 10,
            message_id="om_source",
            summary="@Pika 整理实验材料",
        )
        (cid,) = self.ingest(flat, now=self.now)
        self.tick(self.now + 240, probe_fn=lambda _: False)
        reply = {"ts": self.now + 20, "chat_id": "oc_original", "sender_id": inbox.BRAIN_OWNER_ID}
        response = {"filters": {"chat_id": "chat:oc_original"}, "messages": []}
        with patch.object(inbox.patrol_engine, "_brain_request", return_value=response):
            for text in (
                "老师我已经把安装教程发您了",
                "王老师好",
                "老师好",
                "@Pika 王老师好",
                "王老师好，刚才问过示老师了",
                "@王老师 刚才问过示老师了",
                "刚才和示例同事讨论过了",
                "示老师说不用改",
                "示老师已经发了",
                "示老师刚说不用改",
                "示老师好像说不用改",
                "示老师已经改好了",
                "示老师 刚说不用改",
                "示老师，刚说不用改",
                "示老师，好像说不用改",
                "示老师 刚才说不用改",
                "示老师，已经改好了",
            ):
                with self.subTest(text=text):
                    response["messages"] = [dict(reply, text=text)]
                    self.assertEqual(inbox.check_self_resolved(self.db, now=self.now + 250), [])
            for field in ("parent_id", "reply_to", "topic_id", "thread_id", "root_id", "thread_root_id", "url"):
                target = "https://applink.feishu.cn/?open_thread_id=omt_other" if field == "url" else "om_other"
                for text in ("王老师好", "示老师好"):
                    with self.subTest(field=field, text=text):
                        response["messages"] = [dict(reply, text=text, **{field: target})]
                        self.assertEqual(inbox.check_self_resolved(self.db, now=self.now + 250), [])
            card = self.get(cid)
            for text in (
                "示例同事您好",
                "示老師好",
                "示老师好",
                "示老师好，收到",
                "示老师，已经发您了",
                "「示老师，已经发您了",
                "@示例同事 收到",
                "@示老师 已处理",
                "示老师我已经把安装教程发您了",
                "另请@示例同事 看下",
            ):
                with self.subTest(text=text):
                    addressed = dict(reply, text=text, reply_meta_verified=True)
                    self.assertTrue(inbox._owner_replied_in_rows(card, [addressed], self.now))
                    self.assertFalse(
                        inbox._owner_replied_in_rows(card, [dict(addressed, reply_meta_verified=False)], self.now)
                    )
            name_only = {**reply, "sender": "示例用户", "text": "示老师我已经发您了", "reply_to": "om_source"}
            name_only.pop("sender_id")
            self.assertFalse(inbox._is_owner_row(name_only))
            self.assertFalse(inbox._owner_replied_in_rows(card, [name_only], self.now))
            response["messages"] = [
                dict(reply, text="示老师我已经发您了", reply_meta_verified=False, reply_to="om_source")
            ]
            self.assertEqual(inbox.check_self_resolved(self.db, lark_runner=self.feishu, now=self.now + 260), [cid])
        self.assertEqual(self.get(cid)["status"], "self_resolved")

    def test_flat_group_direct_address_closes_card(self):
        for index, text in enumerate(("示老师，已经发您了", "示老师，收到", "示老师好", "示老师好，收到")):
            with self.subTest(text=text):
                chat_id = f"oc_direct_{index}"
                event = self.chat(
                    f"direct_{index}",
                    chat_id=chat_id,
                    topic_id=None,
                    message_id=f"om_source_{index}",
                    message_ts=self.now - 10,
                )
                (cid,) = self.ingest(event)
                response = {
                    "filters": {"chat_id": f"chat:{chat_id}"},
                    "messages": [
                        {
                            "ts": self.now + 20,
                            "chat_id": chat_id,
                            "sender_id": inbox.BRAIN_OWNER_ID,
                            "text": text,
                            "reply_meta_verified": True,
                        }
                    ],
                }
                with patch.object(inbox.patrol_engine, "_brain_request", return_value=response):
                    self.assertEqual(inbox.check_self_resolved(self.db, now=self.now + 250), [cid])
                self.assertEqual(self.get(cid)["status"], "self_resolved")

    def test_same_named_group_and_unscoped_rows_cannot_close_card(self):
        self.ingest(self.chat(chat_id="oc_group_a", chat_name="同名项目群", message_ts=self.now - 10))
        row = dict(ts=self.now, sender_id=inbox.OWNER_ID, root_id="topic", chat_name="同名项目群")
        for filters, message in (
            ({"chat_id": "oc_group_a"}, dict(row, chat_id="oc_group_b")),
            ({"chat_id": "oc_group_a"}, row),
            ({"chat_id": "oc_group_b"}, dict(row, chat_id="oc_group_a")),
        ):
            with (
                self.subTest(filters=filters, message=message),
                patch.object(
                    inbox.patrol_engine,
                    "_brain_request",
                    return_value={"filters": filters, "messages": [message]},
                ),
            ):
                self.assertEqual(inbox.check_self_resolved(self.db, lark_runner=self.feishu, now=self.now), [])


if __name__ == "__main__":
    unittest.main()
