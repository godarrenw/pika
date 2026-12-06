import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, nullcontext
from datetime import datetime
from pathlib import Path
from threading import Barrier
from unittest.mock import patch

from tools import open_loops as loops


def ts(value):
    return datetime.fromisoformat(value).replace(tzinfo=loops.TZ).timestamp()


def draft_notice(i):
    loop_id = f"{i:064x}"
    summary = "请审阅会议纪要并确认交付截止时间。"
    return dict(
        event_id=loop_id + ":nudged",
        loop_id=loop_id,
        action="overdue_draft_card",
        topic_summary=summary,
        chat_id=f"oc_{i:032x}",
        source_message_id=f"om_{i:032x}",
        target_person="合作方",
        summary=summary,
        destination="inbox",
        format="draft_card",
        buttons=["📤 直接发出", "✏️ 原地改字", "📋 复制纯文本"],
    )


class OpenLoopTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.db = Path(temporary.name) / "state.sqlite"
        self.start = ts("2026-12-04T10:00")

    def add(self, kind="waiting_reply"):
        return loops.add_loop(
            self.db,
            kind=kind,
            chat_id="chat",
            source_message_id="message",
            topic_summary="等审阅",
            now=self.start,
            remind_at=self.start + 1,
        )

    def test_reminders(self):
        estimate = loops.estimate_remind_at
        self.assertEqual(estimate("会前确认", now=self.start), self.start + 7200)
        self.assertEqual(estimate("方案", now=self.start, target_person="合作方"), ts("2026-12-08T10:00"))
        self.assertEqual(estimate("答复", now=self.start, target_person="导师"), ts("2026-12-07T10:00"))
        self.assertEqual(estimate("作业", now=self.start, target_person="学生"), ts("2026-12-05T08:45"))
        self.assertEqual(estimate("今天确认", now=ts("2026-12-04T21:00")), ts("2026-12-05T08:45"))
        self.assertEqual(estimate("合同", now=self.start, deadline_ts=self.start + 8 * 3600), self.start + 4 * 3600)
        self.assertEqual(estimate("抽查", now=self.start, llm_fn=lambda _: 5), self.start + 5 * 3600)
        for model in (None, lambda _: None):
            self.assertEqual(estimate("抽查", now=self.start, llm_fn=model), ts("2026-12-05T08:45"))

    def test_promise_language(self):
        for text in ["我晚点发你", "周三前改好", "明天上午发", "我帮你问一下"]:
            self.assertEqual(loops.detect_owner_promise(text, now=self.start)["kind"], "my_promise")
        self.assertEqual(
            loops.detect_owner_promise("周三前改好", now=self.start)["deadline_ts"], ts("2026-12-09T18:00")
        )
        for text in ["我晚点发你吗", "我帮你问一下？", "能不能明天发", "我昨天发了", "你明天发给我", "好的"]:
            self.assertIsNone(loops.detect_owner_promise(text))

    def test_reply_after_nudge_and_ack(self):
        self.assertEqual(self.add(), self.add())

        def evaluate(evidence, after):
            return loops.evaluate_loops(self.db, now=self.start + after, brain_query_fn=lambda _: evidence)

        self.assertFalse(evaluate({"replied": False}, 0))
        self.assertFalse(evaluate({"available": False}, 1))
        self.assertFalse(evaluate({}, 1))
        (card,) = evaluate({"replied": False}, 1)
        self.assertEqual((card["action"], len(card["buttons"])), ("overdue_draft_card", 3))
        self.assertFalse(evaluate({"replied": False}, 2))
        (notification,) = evaluate({"replied": True, "summary": "老师确认周二见"}, 3)
        self.assertEqual(notification["format"], "text")
        self.assertEqual(notification["action"], "light_notify")
        self.assertEqual(loops.pending_actions(self.db), [notification])
        loops.acknowledge_action(self.db, notification["event_id"])
        self.assertEqual(loops.pending_actions(self.db), [])

    def test_promise_resolution(self):
        self.add("my_promise")
        (notice,) = loops.evaluate_loops(
            self.db, brain_query_fn=lambda _: {"replied": True, "fulfilled": False}, now=self.start + 5
        )
        self.assertEqual((notice["action"], notice["destination"]), ("promise_nudge", "owner_dm"))
        self.assertEqual(loops.evaluate_loops(self.db, brain_query_fn=lambda _: {"fulfilled": True}), [])
        self.assertFalse(loops.pending_actions(self.db))
        with loops._connection(self.db) as conn:
            self.assertEqual(conn.execute("SELECT status FROM open_loops").fetchone()[0], "closed")
            for key, expected in [("journal_mode", "wal"), ("busy_timeout", 5000), ("synchronous", 1)]:
                self.assertEqual(conn.execute("PRAGMA " + key).fetchone()[0], expected)

    def test_concurrent_evaluation_no_lock_during_lookup(self):
        self.add()
        barrier = Barrier(2, timeout=5)

        def query(_):
            loops.set_focus_shield(self.db, until_ts=self.start, reason="probe")
            barrier.wait()
            return {"replied": True}

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: loops.evaluate_loops(self.db, brain_query_fn=query), range(2)))
        self.assertEqual(sorted(map(len, results)), [0, 1])

    def test_verified_reply_wins_when_another_evaluation_queues_the_nudge(self):
        self.add()

        def query(_):
            (draft,) = loops.evaluate_loops(self.db, now=self.start + 2, brain_query_fn=lambda _: {"replied": False})
            self.assertEqual(draft["action"], "overdue_draft_card")
            return {"replied": True}

        (notification,) = loops.evaluate_loops(self.db, now=self.start + 1, brain_query_fn=query)
        self.assertEqual(notification["action"], "light_notify")
        self.assertEqual(loops.pending_actions(self.db), [notification])

    def test_focus_digest(self):
        loops.set_focus_shield(self.db, until_ts=120, reason="写论文")

        def queue(event, **kwargs):
            return loops.enqueue_held_notice(self.db, event, now=100, **kwargs)

        self.assertTrue(loops.is_focus_active(self.db, now=100))
        self.assertFalse(queue({"priority": "p0"}))
        self.assertFalse(queue({"event_type": "outage"}, urgent_whitelist={"outage"}))
        self.assertFalse(queue({"summary": "其他人"}, scope="other"))
        for summary in ["审阅", "审阅", "合同"]:
            self.assertTrue(queue({"event_id": summary, "summary": summary}))
        loops.set_focus_shield(self.db, until_ts=150)
        self.assertFalse(loops.flush_expired_focus(self.db, now=121))
        (digest,) = loops.flush_expired_focus(self.db, now=150)
        self.assertEqual(digest["summary"], "审阅\n合同")
        self.assertFalse(loops.flush_expired_focus(self.db, now=151))
        self.assertEqual(loops.pending_actions(self.db), [digest])

    def test_focus_command(self):
        result = loops.handle_focus_command(self.db, "/focus 2h 写论文", now=self.start)
        self.assertEqual(result["until_ts"], self.start + 7200)
        self.assertEqual(result["reason"], "写论文")
        with self.assertRaises(ValueError):
            loops.handle_focus_command(self.db, "/focus -5")

    def test_legacy_focus_migration_retries_and_preserves_digest_order(self):
        held = [
            {"event_id": "z", "summary": "old"},
            {"summary": "anonymous"},
            {"summary": "anonymous"},
            {"event_id": 1},
            {"event_id": "1"},
        ]
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executescript("""CREATE TABLE focus_shield(scope TEXT PRIMARY KEY, until_ts REAL NOT NULL,
                reason TEXT NOT NULL, held_events_json TEXT NOT NULL);
                CREATE TABLE open_loops(loop_id TEXT PRIMARY KEY, remind_at REAL, updated_at REAL, status TEXT);
                INSERT INTO open_loops VALUES ('old',50,40,'open');""")
            db.executemany(
                "INSERT INTO focus_shield VALUES (?,50,'',?)", [("first", json.dumps(held)), ("other", "corrupt")]
            )
        with self.assertRaises(ValueError):
            loops.is_focus_active(self.db, scope="first", now=25)
        with closing(sqlite3.connect(self.db)) as db, db:
            self.assertFalse(db.execute("SELECT 1 FROM sqlite_master WHERE name='focus_shield_events'").fetchone())
            db.execute("UPDATE focus_shield SET held_events_json='[]' WHERE scope='other'")
        again = {"event_id": "z", "summary": "retry"}
        with ThreadPoolExecutor(max_workers=4) as pool:
            self.assertTrue(
                all(pool.map(lambda _: loops.enqueue_held_notice(self.db, again, scope="first", now=25), range(8)))
            )
        self.assertTrue(loops.enqueue_held_notice(self.db, again, scope="other", now=25))
        last = {"event_id": "a", "summary": "last"}
        self.assertTrue(loops.enqueue_held_notice(self.db, last, scope="first", now=25))
        first, other = loops.flush_expired_focus(self.db, now=50)
        self.assertEqual(first["events"], [*held, last])
        self.assertEqual(other["events"], [again])
        with loops._connection(self.db) as db:
            self.assertEqual(db.execute("SELECT next_check_at FROM open_loops").fetchone()[0], 50)
            self.assertEqual(db.execute("SELECT count(*) FROM focus_shield_events").fetchone()[0], 0)

    def test_partial_loop_indexes_service_bounded_time_queries(self):
        self.add()
        with loops._connection(self.db) as db:
            for index, column, statuses in (
                ("open_loops_due", "next_check_at", "'open','nudged'"),
                ("open_loops_history", "updated_at", "'closed','replied','expired'"),
            ):
                query = (
                    f"SELECT loop_id FROM open_loops WHERE status IN ({statuses}) AND {column}<=? "
                    f"ORDER BY {column},loop_id LIMIT 10"
                )
                plan = " ".join(row[3] for row in db.execute("EXPLAIN QUERY PLAN " + query, (self.start,)))
                self.assertIn("SEARCH open_loops USING INDEX " + index, plan)
                self.assertNotIn("TEMP B-TREE", plan)

    def test_focus_enqueue_work_at_100x_queue_size(self):
        loops.set_focus_shield(self.db, until_ts=50)
        with loops._connection(self.db) as db, patch.object(loops, "_connection", return_value=nullcontext(db)):
            steps = []
            for start, stop in ((0, 100), (100, 10_000)):
                notices = map(draft_notice, range(start, stop))
                with loops._write(db):
                    db.executemany(
                        "INSERT INTO focus_shield_events(scope,event_id,payload) VALUES ('owner',?,?)",
                        ((notice["event_id"], json.dumps(notice)) for notice in notices),
                    )
                count = 0

                def progress():
                    nonlocal count
                    count += 1
                    return 0

                db.set_progress_handler(progress, 1)
                try:
                    self.assertTrue(loops.enqueue_held_notice(self.db, draft_notice(10_000 + stop), now=25))
                finally:
                    db.set_progress_handler(None, 0)
                steps.append(count)
            self.assertLessEqual(steps[1], steps[0] + 5)
            self.assertEqual(db.execute("SELECT count(*) FROM focus_shield_events").fetchone()[0], 10_002)

    def test_lookup_failure_retries(self):
        self.add()

        def unavailable(_):
            raise TimeoutError()

        self.assertFalse(loops.evaluate_loops(self.db, brain_query_fn=unavailable))
        (notice,) = loops.evaluate_loops(self.db, brain_query_fn=lambda _: {"replied": True}, now=self.start)
        self.assertEqual(notice["action"], "light_notify")

    def test_excluded_chats_skipped_on_add_and_evaluate(self):
        for i, cid in enumerate(
            (
                "oc_testfeed",
                "oc_testinbox",
                "oc_testcommand",
                "oc_testdm",
            )
        ):
            self.assertIsNone(
                loops.add_loop(
                    self.db,
                    kind="waiting_reply",
                    chat_id=cid,
                    source_message_id=f"om_{i}",
                    topic_summary="跟进",
                    now=self.start,
                )
            )
        self.assertIsNone(
            loops.add_loop(
                self.db,
                kind="waiting_reply",
                chat_id="oc_other",
                chat_name="测试订阅群",
                source_message_id="om_feed",
                topic_summary="跟进",
                now=self.start,
            )
        )
        with loops._connection(self.db) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM open_loops").fetchone()[0], 0)
            conn.execute(
                "INSERT INTO open_loops VALUES (?,?,?,?,?,?,?,?,?,?, 'open',?,?)",
                (
                    "legacy_excluded",
                    "waiting_reply",
                    "oc_testdm",
                    "Pika",
                    "",
                    "旧数据",
                    "om_old",
                    self.start,
                    self.start,
                    "normal",
                    "{}",
                    self.start,
                ),
            )
        queried = []
        self.assertEqual(
            loops.evaluate_loops(
                self.db,
                brain_query_fn=lambda row: queried.append(row["loop_id"]) or {"replied": False},
                now=self.start + 3600,
            ),
            [],
        )
        self.assertEqual(queried, [])

    def test_bot_p2p_excluded_but_human_p2p_added(self):
        self.assertIsNone(
            loops.add_loop(
                self.db,
                kind="waiting_reply",
                chat_id="oc_bot_dm",
                chat_name="任意Bot",
                source_message_id="om_bot",
                topic_summary="跟进",
                context={"chat_type": "p2p", "is_bot": True},
                now=self.start,
            )
        )
        human_id = loops.add_loop(
            self.db,
            kind="waiting_reply",
            chat_id="oc_human_dm",
            chat_name="示老师",
            source_message_id="om_human",
            topic_summary="等示老师回复",
            context={"chat_type": "p2p", "p2p_target_type": "user", "sender_id": "ou_feng"},
            now=self.start,
        )
        self.assertIsNotNone(human_id)

    def test_explicit_watch_allowed_on_excluded_owner_chats(self):
        loop_id = loops.add_loop(
            self.db,
            kind="waiting_reply",
            chat_id="oc_testdm",
            source_message_id="om_watch_dm",
            topic_summary="跟进私聊消息",
            remind_at=self.start + 1,
            now=self.start,
            allow_excluded=True,
            context={"explicit_watch": True},
        )
        self.assertIsNotNone(loop_id)
        cards = loops.evaluate_loops(
            self.db,
            brain_query_fn=lambda _: {"replied": False},
            now=self.start + 5,
        )
        self.assertEqual(len(cards), 1)
        self.assertEqual(cards[0]["loop_id"], loop_id)
