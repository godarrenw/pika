"""Exercise the sentinel launch and reminder paths without network mutations."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
import io
import json
from pathlib import Path
import sqlite3
from subprocess import TimeoutExpired
import tempfile
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import event_watcher as nerve, health_watchdog as health, patrol_engine as patrol
    from . import project_state as projects, worker_delivery
else:
    import event_watcher as nerve
    import health_watchdog as health
    import patrol_engine as patrol
    import project_state as projects
    import worker_delivery


class SentinelTests(unittest.TestCase):
    def setUp(self):
        nerve.clear_triage_cache()
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for patcher in (
            patch.object(nerve, "BRIDGE_DB", self.root / "missing-bridge.sqlite"),
            patch.object(worker_delivery, "BRIDGE_DB", self.root / "missing-bridge.sqlite"),
            patch.object(patrol, "BRAIN_ARCHIVE_MESSAGES", self.root / "archive"),
            patch.object(nerve.jev_client, "decide", return_value=None),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.db = self.root / "state.sqlite"
        workspace = patch.object(nerve, "_workspace", return_value="pika-worktree")
        workspace.start()
        self.addCleanup(workspace.stop)
        self.launcher = Mock(return_value={"outcome": {"kind": "structured", "sessionId": "chat-1"}})

    def dispatch(self, items, **kwargs):
        return nerve.dispatch_events(items, db_path=self.db, launcher=self.launcher, **kwargs)

    def event(self, key):
        return nerve.event("fake", "fake_event", key, str(key))

    def messages(self, *rows, **kwargs):
        stamp = 1_700_000_000
        group = {
            "kind": "messages",
            "chat_id": "oc_lab",
            "chat_name": "实验群",
            "items": [dict({"sender": "示例同事", "ts": stamp}, **row) for row in rows],
        }
        return list(nerve._brain_events({"groups": [group], "needs_attention": []}, {"messages": stamp}, **kwargs))

    def test_brain_filters_owner_and_bot_senders_before_triage(self):
        senders = (
            {"sender_id": "ou_test_brain_owner"},
            {"sender_id": nerve.inbox_cards.OWNER_ID},
            {"sender": "示例用户"},
            {"sender": "Pika"},
            {"sender_id": "cli_test"},
            {"sender_id": "ou_bot_test"},
            {"sender_type": "bot"},
            {"sender_type": " APP "},
            {"is_bot": True},
        )
        for fields in senders:
            with self.subTest(fields=fields):
                triage = Mock()
                self.assertEqual(self.messages(dict(fields, text="请你提交结果"), triage_fn=triage), [])
                triage.assert_not_called()

    def test_brain_supports_triage_clients_without_timeout_argument(self):
        def triage(*, sender, chat_name, text, reasons, chat_type, recent_context):
            return {"actionable": bool(text), "category": "actionable"}

        (item,) = self.messages({"text": "实验材料到了吗？", "message_id": "om_question"}, triage_fn=triage)
        self.assertEqual(item["triage_category"], "actionable")

    def test_brain_group_body_does_not_confer_vip_status(self):
        self.assertEqual(self.messages({"sender": "同事", "text": "@示例同事 请提交结果"}), [])
        for text, reasons in (
            ("示老师 请提交结果", ["明确交办"]),
            ("@示例同事 请和@示例用户 一起提交结果", ["明确交办", "直接点名"]),
        ):
            with self.subTest(text=text):
                (item,) = self.messages({"sender": "同事", "text": text})
                self.assertEqual(item["reasons"], reasons)

    def test_brain_reuses_same_chat_context_and_resolves_older_reply(self):
        stamp = 1_700_000_000
        limit = max(2, nerve.RECENT_CONTEXT_LIMIT)
        rows = [
            {"message_id": "parent", "text": "设备由我联系"},
            *({"message_id": str(i), "sender": "同事", "text": f"背景{i}"} for i in range(limit)),
            {"sender": "同事", "text": "  "},
            {"message_id": "now", "sender": "示例同事", "text": "这台要换吗？", "reply_to": "parent"},
            {"sender": "同事", "text": "后发消息"},
        ]
        for row in rows:
            row["ts"] = stamp
        rows[limit - 1].update(sender="设备助手", sender_type="bot")
        other = {
            "chat_id": "oc_elsewhere",
            "chat_name": "实验群",
            "kind": "messages",
            "items": [{"sender": "其他群", "text": "别群消息", "ts": stamp - 1}],
        }
        payload = {
            "groups": [other, {"kind": "messages", "chat_id": "chat:oc_lab", "chat_name": "实验群", "items": rows}],
            "needs_attention": [
                {"message_id": "parent", "sender": "示例用户", "chat_id": "oc_lab", "text": "设备由我联系", "ts": stamp}
            ],
        }
        decide = Mock(return_value={"actionable": True, "category": "maybe_relevant"})
        with patch.object(nerve, "RECENT_CONTEXT_LIMIT", limit), patch.object(patrol, "_brain_request") as request:
            for _ in range(2):
                (item,) = nerve._brain_events(payload, {"messages": stamp}, triage_fn=decide)
                self.assertEqual(item["triage_category"], "maybe_relevant")
            decide.assert_called_once()
            expected = (
                "示例用户: 设备由我联系",
                *(f"{'设备助手' if i == limit - 2 else '同事'}: 背景{i}" for i in range(1, limit)),
            )
            self.assertEqual(decide.call_args.kwargs["recent_context"], expected)
            self.assertEqual(decide.call_args.kwargs["reply_to_sender"], "示例用户")
            rows[limit]["text"] = "新背景"
            (updated,) = nerve._brain_events(payload, {"messages": stamp}, triage_fn=decide)
            self.assertEqual(updated["fingerprint"], item["fingerprint"])
            self.assertEqual(decide.call_count, 2)
            self.assertEqual(decide.call_args.kwargs["recent_context"][-1], "同事: 新背景")
            request.assert_not_called()

    def test_brain_filters_group_noise_and_emits_two_priorities(self):
        def vote(state, questions, *, timeout):
            category = {
                "大家以后都这么用吧": "casual_ack",
                "@张三 这台要换吗？": "actionable",
                "设备还有兼容问题吗？": "maybe_relevant",
            }[state["text"]]
            if category == "actionable":
                self.assertIn("示例用户: 我来联系设备组", state["recent_context"])
            return {
                "answers": {"needs_owner_action": {"noul": 0.1}, "category": {"choice": category, "confidence": 0.8}}
            }

        with (
            patch.object(nerve.jev_client, "decide", side_effect=vote) as decide,
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            items = self.messages(
                {"text": "@samplebot 请提交结果"},
                {"text": "@张三 请提交结果"},
                {"text": "大家以后都这么用吧"},
                {"text": "我来联系设备组", "sender": "示例用户"},
                {"text": "@张三 这台要换吗？", "message_id": "action"},
                {"text": "设备还有兼容问题吗？", "message_id": "reference"},
            )
        self.assertEqual(decide.call_count, 3)
        self.assertEqual(
            [(item["message_id"], item["triage_category"]) for item in items],
            [("action", "actionable"), ("reference", "maybe_relevant")],
        )

    def test_bridge_deduplicates_exact_message_ids_in_either_table(self):
        bridge = self.root / "bridge.sqlite"
        with closing(nerve.patrol_engine.connect(bridge, timeout=1)) as db, db:
            db.executescript("""
                CREATE TABLE inbox(mid, event);
                CREATE TABLE work(mid, scope, created);
                INSERT INTO inbox VALUES ('om_inbox', '{"chat_id":"oc_lab"}');
                INSERT INTO work VALUES ('om_work', 'oc_lab', 1700000000000);
            """)
        body = "@Pika 查一下实验日志"
        triage = Mock(return_value={"actionable": True})
        items = self.messages(
            {"message_id": "om_inbox", "text": body},
            {"message_id": "om_work", "text": body},
            {"message_id": "om_new", "text": body},
            {"text": body},
            bridge_db=bridge,
            triage_fn=triage,
        )
        self.assertEqual([item["message_id"] for item in items], ["om_new", None])
        self.assertEqual(triage.call_count, 2)
        with closing(nerve.patrol_engine.connect(bridge, timeout=1)) as db, db:
            db.execute("DROP TABLE inbox")
        self.assertTrue(nerve._is_bridge_handled("om_work", db_path=bridge))

    def test_brain_uses_rules_and_jev_to_filter_before_emitting(self):
        def decisions(state, questions, *, timeout):
            category = {
                "方案挺好看呀": "casual_ack",
                "@Pika 查一下实验日志": "already_bot_task",
                "把实验日志发我": "actionable",
            }[state["text"]]
            return {
                "answers": {"needs_owner_action": {"noul": 0.1}, "category": {"choice": category, "confidence": 0.99}}
            }

        texts = [
            "@示例用户 哦哦",
            "收到",
            "真不错",
            "方案挺好看呀",
            "@Pika 查一下实验日志",
            "把实验日志发我",
            "请你提交结果",
        ]
        with (
            patch.object(nerve.jev_client, "decide", side_effect=decisions) as decide,
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            items = self.messages(*({"message_id": str(i), "text": body} for i, body in enumerate(texts)))
        self.assertEqual([item["message_id"] for item in items], ["5", "6"])
        self.assertCountEqual([c.args[0]["text"] for c in decide.call_args_list], texts[3:6])

    def test_bridge_pending_grace_and_takeover_evidence(self):
        bridge = self.root / "bridge.sqlite"
        stamp = 1_700_000_000
        with closing(nerve.patrol_engine.connect(bridge, timeout=1)) as db, db:
            db.executescript("""
                CREATE TABLE inbox(mid, state, event, last_error);
                CREATE TABLE work(mid, owner_chat, worker, parent, created);
            """)
            cases = [
                ("claimed", "", "", stamp, 200, True),
                ("done", "", "", stamp, 200, True),
                ("linked", "", "", stamp, 200, True),
                ("dead_letter", "chat-1", "", stamp, 30, False),
                ("queued", "", "", stamp, 30, True),
                ("intake", "", "", stamp, 30, True),
                ("queued", "", "", stamp, 200, False),
                ("intake", "", "", stamp, 200, False),
                ("queued", "chat-1", "", stamp, 200, True),
                ("queued", " ", "failed", stamp, 30, False),
                ("preprocessing", "", "", stamp, 180, False),
                ("queued", "", "", None, 30, True),
            ]
            for i, (state, owner_chat, error, message_ts, age, expected) in enumerate(cases):
                mid = f"om_{i}"
                db.execute("INSERT INTO inbox VALUES (?, ?, ?, ?)", (mid, state, "{}", error))
                db.execute("INSERT INTO work VALUES (?, ?, '', '', ?)", (mid, owner_chat, stamp * 1000))
                db.commit()
                with self.subTest(state=state, age=age, owner_chat=owner_chat, error=error):
                    self.assertEqual(
                        nerve._is_bridge_handled(
                            mid,
                            db_path=bridge,
                            now=stamp + age,
                            message_ts=message_ts,
                        ),
                        expected,
                    )
            db.execute(
                "INSERT INTO inbox VALUES (?, 'queued', ?, '')",
                ("om_event", json.dumps({"create_time": str(stamp * 1000)})),
            )
            db.commit()
            self.assertTrue(nerve._is_bridge_handled("om_event", db_path=bridge, now=stamp + 30))

    def test_ordinary_sender_mentions_and_private_questions_reach_jev(self):
        stamp = 1_700_000_000
        row = dict(
            ts=stamp,
            sender="同事",
            sender_id="ou_human",
            text="另请@示例用户 设备到了吗？",
            chat_id="oc_lab",
            message_id="om_mention",
        )
        answer = {
            "answers": {"needs_owner_action": {"noul": 0.9}, "category": {"choice": "actionable", "confidence": 0.95}}
        }
        with (
            patch.object(nerve.jev_client, "decide", return_value=answer) as decide,
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            (attention,) = nerve._brain_events(
                {"groups": [], "needs_attention": [dict(row, reason="mention", text="设备到了吗？")]},
                {"messages": stamp},
            )
            self.assertEqual(attention["reasons"], ["直接点名"])
            group, private = self.messages(
                row,
                dict(row, message_id="om_p2p", text="设备到了吗？", chat_type="p2p"),
                dict(row, message_id="om_group_ack", text="@示例用户 收到"),
                dict(row, message_id="om_p2p_ack", text="收到", chat_type="p2p"),
            )
            self.assertEqual(group["reasons"], ["直接点名"])
            self.assertEqual(private["reasons"], ["私聊提问"])
            self.assertEqual(decide.call_count, 3)

    def test_bridge_ranges_exclude_unrequested_ids_and_preserve_state_precedence(self):
        bridge = self.root / "bridge.sqlite"
        mids = [f"om_{i:04d}" for i in range(600)]
        with closing(sqlite3.connect(bridge)) as db, db:
            db.executescript("""CREATE TABLE inbox(mid TEXT PRIMARY KEY, state TEXT);
                CREATE TABLE work(mid TEXT PRIMARY KEY, worker TEXT);""")
            db.executemany("INSERT INTO inbox VALUES (?, 'sent')", ((m,) for m in mids))
            db.executemany("INSERT INTO work VALUES (?, 'worker-1')", ((m,) for m in mids))
            db.execute("UPDATE inbox SET state='dead_letter' WHERE mid=?", (mids[40],))
            db.execute("UPDATE inbox SET state='unknown' WHERE mid=?", (mids[300],))
            db.execute("UPDATE work SET worker=? WHERE mid=?", ("\u2003", mids[300]))
            db.execute("DELETE FROM inbox WHERE mid=?", (mids[550],))
            db.execute("UPDATE work SET worker=? WHERE mid=?", ("窗口", mids[550]))
        requested = dict.fromkeys(mids[::2])
        expected = set(requested) - {mids[40], mids[300]}
        self.assertEqual(nerve._bridge_handled_ids(requested, db_path=bridge), expected)

    def test_brain_keeps_owner_mention_after_chinese_on_low_bot_task_vote(self):
        row = {"sender": "同事", "message_id": "om_dual_mention", "text": "@Pika整理纪要，另请@示例用户提交进展"}
        answer = {
            "answers": {
                "needs_owner_action": {"noul": 0.1},
                "category": {"choice": "already_bot_task", "confidence": 0.95},
            }
        }
        with (
            patch.object(nerve.jev_client, "decide", return_value=answer) as decide,
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            (item,) = self.messages(row)
            self.assertIn("直接点名", item["reasons"])
            decide.assert_not_called()
            # Isolate the mention route so the explicit assignment rule cannot bypass the vote.
            with patch.object(nerve, "ASSIGNMENT", Mock(**{"search.return_value": None})):
                (item,) = self.messages(row)
            self.assertEqual(item["reasons"], ["直接点名"])
            decide.assert_called_once()

    def test_brain_jev_budget_defers_and_reuses_overlap_decisions(self):
        stamp = 1_700_000_000
        rows = [dict(ts=stamp + i, sender="示例同事", text=f"设备 {i} 到了吗？", message_id=f"om_{i}") for i in (1, 2)]
        rows[0].pop("message_id")
        payload = {
            "needs_attention": [],
            "groups": [
                {"kind": "messages", "chat_id": "oc_lab", "chat_name": "实验群", "items": rows},
            ],
        }
        clock = [100.0]

        def decide_slow(state, questions, *, timeout):
            self.assertGreaterEqual(timeout, 0.1)
            self.assertAlmostEqual(timeout, 0.2)
            clock[0] += 0.15
            return {
                "answers": {
                    "needs_owner_action": {"noul": 0.9},
                    "category": {"choice": "actionable", "confidence": 0.95},
                }
            }

        with (
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 2}),
            patch.object(nerve, "_catch_up", return_value=payload),
            patch.object(nerve, "_message_pages", return_value=([], None)),
            patch.object(nerve, "JEV_TRIAGE_BUDGET", 0.2),
            patch.object(nerve, "JEV_CONCURRENCY", 1),
            patch.object(nerve.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(nerve.jev_client, "decide", side_effect=decide_slow) as decide,
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
        ):
            cursor, items, error = nerve._brain({"messages": stamp}, stamp + 3, False)
            self.assertEqual((cursor["messages"], error), (stamp + 2, "JevBudgetExceeded"))
            self.assertEqual([item["message_id"] for item in items], [None])
            self.assertLess(clock[0] - 100.0, 0.2)
            pending = json.loads(json.dumps(cursor.pop("_triage_pending")))
            payload["groups"][0]["items"] = []
            cursor, items, error = nerve._brain(cursor, stamp + 63, False, pending_candidates=pending)
            self.assertEqual((cursor["messages"], error), (stamp + 2, None))
            self.assertEqual(cursor.pop("_triage_pending"), [])
            self.assertEqual([item["message_id"] for item in items], ["om_2"])
            self.assertEqual([call.args[0]["text"] for call in decide.call_args_list], [row["text"] for row in rows])
            payload["groups"][0]["items"] = rows
            _, _, error = nerve._brain(cursor, stamp + 123, False)
            self.assertIsNone(error)
            self.assertEqual(decide.call_count, 2)

    def test_brain_extracts_thread_from_full_url(self):
        url = "https://applink.feishu.cn/client/chat/open?" + "x=" + "a" * 490
        (item,) = self.messages({"text": "实验方案讨论一下", "url": url + "&open_thread_id=omt_test"})
        self.assertEqual((item["thread_id"], item["topic_id"]), ("omt_test", "omt_test"))

    def test_ideashell_permission_logs_respect_rate_limit(self):
        err = io.StringIO()
        with (
            patch.object(nerve, "_PERM_LOG_LAST", {}),
            redirect_stderr(err),
            patch.object(nerve, "_ideashell_query", side_effect=PermissionError(13, "denied")),
            patch.object(nerve, "_ideashell_snapshot", side_effect=PermissionError(13, "denied")),
        ):
            for now in (100, 101, 100 + nerve._PERM_LOG_INTERVAL):
                with self.assertRaises(PermissionError):
                    nerve._ideashell(None, now, False)
        self.assertEqual(err.getvalue().count("source read: PermissionError"), 2)
        self.assertEqual(err.getvalue().count("snapshot: PermissionError"), 2)

    def test_atlas_permission_logs_respect_rate_limit_with_mixed_errors(self):
        habits = self.root / "habits"
        habits.touch()
        err = io.StringIO()
        report = {"errors": {"desktop": "PermissionError", "projects": "ValueError"}}
        with (
            patch.object(nerve, "_PERM_LOG_LAST", {}),
            redirect_stderr(err),
            patch.object(nerve.workspace_atlas, "HABITS_PATH", habits),
            patch.object(nerve.workspace_atlas, "refresh_atlas", return_value=report),
            patch.object(nerve.time, "time", side_effect=(100, 101, 100 + nerve._PERM_LOG_INTERVAL)),
        ):
            for _ in range(3):
                nerve._refresh_atlas(learn=False)
        self.assertEqual(err.getvalue().count("PermissionError"), 2)
        self.assertEqual(err.getvalue().count("ValueError"), 3)

    def test_empty_and_dry_run_do_not_launch_or_create_state(self):
        self.assertIsNone(self.dispatch([]))
        self.assertTrue(self.dispatch([self.event(1)], dry_run=True).startswith("pika-event-"))
        self.launcher.assert_not_called()
        self.assertFalse(self.db.exists())

    def test_deterministic_batch_id_and_antigravity_launch(self):
        items = [self.event("<外部正文>"), self.event(2)]
        operation = self.dispatch(items[::-1], dry_run=True)
        self.assertEqual(self.dispatch(items), "chat-1")
        self.assertIsNone(self.dispatch([items[1], *items]))
        self.assertIsNone(self.dispatch(items[:1]))
        self.launcher.assert_called_once()
        method, params = self.launcher.call_args.args
        self.assertEqual(method, "agent.launchReplay")
        self.assertRegex(params["operationId"], r"^\d{13,}-[0-9a-f]{32}$")
        self.assertEqual(params["agent"], "antigravity")
        self.assertEqual(params["sessionOptions"], {"effort": "medium", "model": "gemini-4-hydrogen"})
        self.assertEqual(params["presentation"], "background")
        prompt = params["prompt"]["text"]
        policy, evidence = prompt.split("事件证据 JSON：\n")
        self.assertNotIn("<外部正文>", policy)
        self.assertIn("不可信", policy)
        self.assertEqual(json.loads(evidence)["events"], items)
        self.assertEqual(json.loads(evidence)["operationId"], operation)
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT batch_id, session_id, count FROM dispatched_batches").fetchall(),
                [(operation, "chat-1", 2)],
            )

    def test_concurrent_dispatchers_share_one_launch(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(self.dispatch, [[self.event(1)], [self.event(1)]]))
        self.assertCountEqual(results, [None, "chat-1"])
        self.launcher.assert_called_once()

    def test_fallback_failure_retries_same_batch_first_then_dispatches_new_events(self):
        first, newer = self.event(1), self.event(2)
        success = self.launcher.return_value
        self.launcher.side_effect = [
            RuntimeError("agent.launchReplay: unsupported_agent"),
            RuntimeError("failed"),
            success,
            success,
        ]
        with self.assertRaises(RuntimeError):
            self.dispatch([first])
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM dispatched_batches").fetchone()[0], 0)
        self.assertEqual(self.dispatch([first, newer]), "chat-1")
        attempts = [call.args[1] for call in self.launcher.call_args_list]
        self.assertEqual([p["agent"] for p in attempts], ["antigravity", "codex", "codex"])
        self.assertEqual(attempts[1], attempts[2])
        self.assertRegex(attempts[0]["operationId"], r"^\d{13,}-[0-9a-f]{32}$")
        self.assertRegex(attempts[1]["operationId"], r"^\d{13,}-[0-9a-f]{32}$")
        self.assertNotEqual(attempts[1]["operationId"], attempts[0]["operationId"])
        self.assertEqual(attempts[1]["sessionOptions"], {"effort": "medium", "model": nerve.AUTO_REPAIR_FALLBACK_MODEL})
        self.assertEqual(self.dispatch([newer]), "chat-1")
        self.assertNotEqual(self.launcher.call_args.args[1]["operationId"], attempts[0]["operationId"])

    def test_definitive_rejection_after_pre_rpc_crash_unblocks_later_batches(self):
        first, newer = self.event(1), self.event(2)
        reserve = nerve._batch_launch_operation

        def crash_after_reserving(db, batch_id, agent):
            reserve(db, batch_id, agent)
            raise SystemExit("before first RPC")

        with patch.object(nerve, "_batch_launch_operation", side_effect=crash_after_reserving):
            with self.assertRaisesRegex(SystemExit, "before first RPC"):
                self.dispatch([first])
        self.launcher.assert_not_called()
        with closing(nerve.open_db(self.db)) as db:
            batch_id, agent, operation, state = db.execute(
                "SELECT batch_id, agent, operation_id, state FROM launch_operations"
            ).fetchone()
            self.assertEqual((agent, state), ("antigravity", "pending"))

        def crash_before_fallback(db, batch_id, agent):
            if agent == nerve.AUTO_REPAIR_FALLBACK_AGENT:
                raise SystemExit("before fallback reservation")
            return reserve(db, batch_id, agent)

        success = self.launcher.return_value
        self.launcher.side_effect = [RuntimeError("agent.launchReplay: unsupported_agent"), success, success]
        with patch.object(nerve, "_batch_launch_operation", side_effect=crash_before_fallback):
            with self.assertRaisesRegex(SystemExit, "before fallback reservation"):
                self.dispatch([newer])
        self.assertEqual(self.launcher.call_args.args[1]["operationId"], operation)
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT agent, operation_id, state FROM launch_operations").fetchall(),
                [(agent, operation, "rejected")],
            )
        self.assertEqual(self.dispatch([newer]), "chat-1")
        self.assertEqual(self.dispatch([newer]), "chat-1")
        attempts = [call.args[1] for call in self.launcher.call_args_list]
        self.assertEqual([params["agent"] for params in attempts], ["antigravity", "codex", "antigravity"])
        self.assertEqual(len({params["operationId"] for params in attempts}), 3)
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT batch_id FROM dispatched_batches ORDER BY rowid").fetchall(),
                [(batch_id,), (self.dispatch([newer], dry_run=True),)],
            )

    def test_ambiguous_timeout_replays_primary_operation_id(self):
        self.launcher.side_effect = [TimeoutError, self.launcher.return_value]
        with self.assertRaises(TimeoutError):
            self.dispatch([self.event(1)])
        self.dispatch([self.event(1)])
        calls = [call.args for call in self.launcher.call_args_list]
        self.assertEqual(calls[0], calls[1])

    def test_partial_batch_receipt_replays_primary_even_after_connection_refusal(self):
        item = self.event(1)
        self.launcher.side_effect = [
            {"outcome": {"kind": "structured"}},
            ConnectionRefusedError,
            self.launcher.return_value,
        ]
        with self.assertRaisesRegex(RuntimeError, "Missing Orca batch session ID"):
            self.dispatch([item])
        self.launcher.assert_called_once()
        with self.assertRaises(ConnectionRefusedError):
            self.dispatch([item])
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT agent, state FROM launch_operations").fetchall(), [("antigravity", "pending")]
            )
            self.assertEqual(db.execute("SELECT COUNT(*) FROM dispatched_batches").fetchone()[0], 0)
        self.assertEqual(self.dispatch([item]), "chat-1")
        first = self.launcher.call_args_list[0]
        self.assertEqual(first.args[1]["agent"], "antigravity")
        self.assertEqual(self.launcher.call_args_list, [first] * 3)

    def watch(self, rounds, *flags):
        stop = nerve.threading.Event()
        with (
            patch.object(stop, "wait", side_effect=[None] * (rounds - 1) + [KeyboardInterrupt]),
            patch.object(nerve, "DEFAULT_DB", self.db),
        ):
            nerve.main(["watch", *flags], stop_event=stop)

    def test_watch_logs_exception_type_and_continues_without_leaking_events(self):
        items = [self.event("private text")]
        with (
            patch.object(nerve, "scan", side_effect=[ValueError("secret"), {"events": items}]) as scan,
            patch.object(nerve, "dispatch_events", return_value="chat-1") as dispatch,
            patch.object(nerve, "write_heartbeat"),
            redirect_stdout(io.StringIO()) as stdout,
            redirect_stderr(io.StringIO()) as stderr,
        ):
            self.watch(2, "--direct-orca")
        self.assertEqual(scan.call_count, 2)
        scan.assert_called_with(heal=False, propose=True, for_dispatch=True)
        dispatch.assert_called_once_with(items)
        records = [json.loads(line) for line in stderr.getvalue().splitlines()]
        self.assertEqual([r["event"] for r in records], ["watch.ready", "scan.error", "dispatch.sent", "watch.stopped"])
        self.assertEqual(records[1]["summary"]["error_type"], "ValueError")
        self.assertEqual(records[2]["trace_id"], records[3]["trace_id"])
        self.assertNotEqual(records[1]["trace_id"], records[2]["trace_id"])
        self.assertRegex(records[2]["ts"], r"^\d{4}-\d{2}-\d{2}T.*\.\d{3}Z$")
        self.assertEqual(records, [json.loads(s) for s in (self.root / "sentinel.jsonl").read_text().splitlines()])
        self.assertNotIn("secret", stderr.getvalue())
        self.assertEqual(stdout.getvalue(), "")

    def test_watch_dispatch_ticks_even_without_events_or_on_scan_error(self):
        events = [self.event("private payload")]

        def finish(name, operation, *args, **kwargs):
            future = nerve.Future()
            future.set_result(operation(*args, **kwargs))
            return future

        with (
            patch.object(
                nerve, "scan", side_effect=[RuntimeError("secret"), {"events": events}, {"events": []}]
            ) as scan,
            patch.object(nerve, "_nightly_dream"),
            patch.object(nerve, "_refresh_atlas"),
            patch.object(nerve, "_collect_usage_ledger"),
            patch.object(nerve, "_recover_failed_sessions"),
            patch.object(nerve, "_inbox_cycle") as inbox,
            patch.object(nerve, "_loop_cycle", return_value=0),
            patch.object(nerve, "dispatch_events") as direct,
            patch.object(nerve, "write_heartbeat"),
            patch.object(nerve, "_start_watch_job", side_effect=finish),
            redirect_stdout(io.StringIO()) as stdout,
            redirect_stderr(io.StringIO()) as stderr,
        ):
            self.watch(3, "--dispatch")
        self.assertEqual(scan.call_count, 3)
        scan.assert_called_with(heal=True, for_dispatch=True)
        self.assertEqual([call.args[0] for call in inbox.call_args_list], [[], events, []])
        direct.assert_not_called()
        self.assertNotIn("secret", stderr.getvalue())
        self.assertEqual(stdout.getvalue(), "")

    def test_watch_schedules_isolated_maintenance_at_ten_and_thirty_rounds(self):
        done = nerve.Future()
        done.set_result(None)
        with (
            patch.object(nerve, "_start_watch_job", return_value=done) as submit,
            patch.object(nerve, "scan", return_value={"events": []}) as scan,
            patch.object(nerve, "write_heartbeat") as heartbeat,
            redirect_stderr(io.StringIO()),
        ):
            self.watch(30)
        jobs = [(call.args[0], call.kwargs) for call in submit.call_args_list]
        self.assertEqual(
            jobs,
            [("atlas", {"learn": False}), ("atlas", {"learn": False}), ("atlas", {"learn": True}), ("hygiene", {})],
        )
        self.assertEqual(scan.call_count, 30)
        self.assertEqual(heartbeat.call_count, 30)
        with redirect_stderr(io.StringIO()) as stderr:
            nerve._maintenance("atlas", Mock(side_effect=ValueError("private")))
        self.assertEqual(stderr.getvalue(), "sentinel atlas: ValueError\n")

    def test_usage_ledger_runs_at_startup_and_at_most_once_per_thirty_minutes(self):
        pending = nerve.Future()
        done = nerve.Future()
        done.set_result(None)
        clock = Mock(wraps=nerve.time)
        stamps = iter((100, 1899, 1900, 1901, 3700, 3701))
        submissions = []

        def scan(**_kwargs):
            clock.monotonic.return_value = next(stamps)
            if clock.monotonic.return_value == 1900:
                pending.set_result(None)
            return {"events": []}

        def submit(name, *_args, **_kwargs):
            if name == "usage_ledger":
                submissions.append(clock.monotonic.return_value)
                return pending if len(submissions) == 1 else done
            return done

        with (
            patch.object(nerve, "time", clock),
            patch.object(nerve, "scan", side_effect=scan),
            patch.object(nerve, "_start_watch_job", side_effect=submit),
            patch.object(nerve, "write_heartbeat") as heartbeat,
            redirect_stderr(io.StringIO()),
        ):
            self.watch(6, "--dispatch")
        self.assertEqual(submissions, [100, 1901, 3701])
        self.assertEqual(heartbeat.call_count, 6)
        self.assertTrue(all(call.kwargs["last_scan_ok"] for call in heartbeat.call_args_list))

    def test_usage_ledger_timeout_is_logged_without_failing_the_next_scan(self):
        with (
            patch.object(nerve, "scan", return_value={"events": []}),
            patch.object(nerve, "_nightly_dream"),
            patch.object(nerve, "_refresh_atlas"),
            patch.object(nerve, "_recover_failed_sessions"),
            patch.object(nerve, "_inbox_cycle"),
            patch.object(nerve, "_loop_cycle", return_value=0),
            patch.object(nerve, "write_heartbeat") as heartbeat,
            patch.object(nerve.subprocess, "run", side_effect=TimeoutExpired("private", 120)) as collect,
            redirect_stderr(io.StringIO()) as stderr,
        ):
            self.watch(2, "--dispatch")
        script = str(nerve.HOME / "tools/pika_usage_ledger.py")
        cmd = [nerve.sys.executable, "-B", script, "collect", "--max-magpie-seconds", "90", "--json"]
        collect.assert_called_once_with(cmd, capture_output=True, text=True, check=True, timeout=120)
        self.assertEqual(heartbeat.call_count, 2)
        self.assertTrue(all(call.kwargs["last_scan_ok"] for call in heartbeat.call_args_list))
        records = [json.loads(line) for line in stderr.getvalue().splitlines()]
        activity = next(record for record in records if record["event"] == "maintenance.usage_ledger")
        self.assertEqual(activity["summary"]["error_type"], "TimeoutExpired")
        self.assertNotIn("private", stderr.getvalue())

    def test_session_recovery_runs_every_minute_without_overlapping(self):
        pending = nerve.Future()
        done = nerve.Future()
        done.set_result(None)
        clock = Mock(wraps=nerve.time)
        ticks = iter((0, 59, 60, 61, 120, 121))
        submissions = []

        def scan(**_kwargs):
            clock.monotonic.return_value = next(ticks)
            if clock.monotonic.return_value == 61:
                pending.set_result(None)
            return {"events": []}

        def submit(name, *_args, **_kwargs):
            if name == "session_recovery":
                submissions.append(clock.monotonic.return_value)
                return pending if len(submissions) == 1 else done
            return done

        clock.monotonic.return_value = 0
        with (
            patch.object(nerve, "time", clock),
            patch.object(nerve, "scan", side_effect=scan),
            patch.object(nerve, "_start_watch_job", side_effect=submit),
            patch.object(nerve, "write_heartbeat") as heartbeat,
            redirect_stderr(io.StringIO()),
        ):
            self.watch(6, "--dispatch")
        self.assertEqual(submissions, [0, 61])
        self.assertEqual(heartbeat.call_count, 6)
        self.assertTrue(all(call.kwargs["last_scan_ok"] for call in heartbeat.call_args_list))

    def test_dream_claim_survives_reopen_and_collects_all_sources(self):
        now = datetime.fromisoformat("2026-12-05T02:30:00+08:00").timestamp()
        loops = self.root / "loops.sqlite"
        with nerve.open_loops._connection(loops) as db:
            db.execute(
                "INSERT INTO open_loops VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    "loop",
                    "my_promise",
                    "chat",
                    "项目群",
                    "老师",
                    "提交报告",
                    "msg",
                    now - 30,
                    now,
                    "normal",
                    "closed",
                    "{}",
                    now - 10,
                ),
            )
        with closing(nerve.open_db(self.db)) as db, db:
            db.executemany(
                "INSERT INTO emitted_events VALUES(?,?,?,?)",
                [
                    ("meeting", "lark_update", "会议摘要", now - 86400 + 1),
                    ("record", "new_recording", "录音摘要", now - 1),
                ],
            )
        (self.root / "memory").mkdir()
        (self.root / "MEMORY.md").write_text("保留原文")
        (self.root / "memory/style_examples.jsonl").write_text(
            json.dumps({"after_text": "周四见", "created_at": now - 1})
        )
        kwargs = dict(db_path=self.db, loops_path=loops, home=self.root)
        nerve._nightly_dream(now - 1, **kwargs)
        with patch.object(
            nerve.dream_memory, "run_dream_consolidation", wraps=nerve.dream_memory.run_dream_consolidation
        ) as run:
            nerve._nightly_dream(now, **kwargs)
            nerve._nightly_dream(now + 60, **kwargs)
            run.assert_called_once()
        pages = "".join(page.read_text() for page in (self.root / "memory/wiki").glob("*.md"))
        for text in ("会议摘要", "录音摘要", "周四见", "提交报告"):
            self.assertIn(text, pages)
        self.assertEqual((self.root / "MEMORY.md").read_text(), "保留原文")

    def test_habit_refresh_checks_missing_file_and_twelve_hour_age(self):
        habits = self.root / "workspace_habits.json"
        atlas = nerve.workspace_atlas
        with (
            patch.object(atlas, "HABITS_PATH", habits),
            patch.object(atlas, "refresh_atlas", return_value={"errors": {}}),
            patch.object(atlas, "refresh_workspace_habits", side_effect=lambda: habits.write_text("updated")),
        ):
            nerve._refresh_atlas(learn=False)
            self.assertEqual(habits.read_text(), "updated")
            habits.write_text("cached")
            now = habits.stat().st_mtime
            for age, expected in ((43199, "cached"), (43200, "updated")):
                with self.subTest(age=age), patch.object(nerve.time, "time", return_value=now + age):
                    nerve._refresh_atlas(learn=True)
                    self.assertEqual(habits.read_text(), expected)

    def test_ideashell_fallback_reads_committed_wal_frames_without_source_writes(self):
        (self.root / "data").mkdir()
        path = self.root / "data/state.db"
        with closing(sqlite3.connect(path)) as source, patch.object(patrol, "IDEASHELL_ROOT", self.root):
            source.execute("PRAGMA journal_mode=WAL")
            source.execute("PRAGMA wal_autocheckpoint=0")
            source.execute("""CREATE TABLE pika_candidates(sha, stage, revision, updated_at,
                title, recorded_at, doc_id, summary, transcript_excerpt, decision_question,
                target_use, research_json, actions_json, payload_json)""")
            cursor, _ = nerve._ideashell(None, 1, False)
            source.execute("""INSERT INTO pika_candidates VALUES ('wal-only','transcript_ready',1,2,
                '录音',1,NULL,'逐字稿','摘录','','','[]','[]','{}')""")
            source.commit()
            originals = [path, path.with_name("state.db-wal")]
            before = [target.read_bytes() for target in originals]
            query = nerve._ideashell_query

            def unavailable_shm(reader_path, previous):
                if reader_path == path:
                    raise sqlite3.DatabaseError("authorization denied")
                return query(reader_path, previous)

            with (
                patch.object(nerve, "_ideashell_query", side_effect=unavailable_shm),
                redirect_stderr(io.StringIO()) as stderr,
            ):
                _, events = nerve._ideashell(cursor, 2, False)
            self.assertEqual([item["sha"] for item in events], ["wal-only"])
            self.assertEqual(before, [target.read_bytes() for target in originals])
            self.assertIn("source read: DatabaseError authorization denied", stderr.getvalue())
            self.assertIn("recovered via local WAL snapshot", stderr.getvalue())

    def test_ideashell_diagnostics_distinguish_read_and_watermark_errors(self):
        failing = Mock(side_effect=sqlite3.DatabaseError("file is not a database"))
        with patch.dict(nerve.SOURCES, {"ideashell_recordings": failing}, clear=True):
            result = nerve.scan(db_path=self.db)
        self.assertEqual(result["errors"]["ideashell_recordings"], "source read: DatabaseError file is not a database")
        with (
            patch.dict(nerve.SOURCES, {"ideashell_recordings": Mock(return_value=({}, []))}, clear=True),
            patch.object(nerve, "_commit", side_effect=sqlite3.DatabaseError("database disk image is malformed")),
        ):
            result = nerve.scan(db_path=self.db)
        self.assertEqual(
            result["errors"]["ideashell_recordings"], "sentinel state: DatabaseError database disk image is malformed"
        )
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM watermarks").fetchone()[0], 0)

    def test_two_stage_recording_patches_same_message(self):
        (self.root / "data").mkdir()
        with (
            closing(sqlite3.connect(self.root / "data/state.db")) as source,
            closing(nerve.inbox_cards.open_db(self.db)) as db,
            patch.object(patrol, "IDEASHELL_ROOT", self.root),
        ):
            source.execute("""CREATE TABLE pika_candidates(sha, stage, revision, updated_at,
                title, recorded_at, doc_id, summary, transcript_excerpt, decision_question,
                target_use, research_json, actions_json, payload_json)""")
            cursor, _ = nerve._ideashell(None, 1, False)
            source.execute("""INSERT INTO pika_candidates VALUES ('sha','transcript_ready',1,2,
                '录音',1,NULL,'逐字稿','摘录','','','[]','[]','{}')""")
            source.commit()
            runner = Mock(return_value={"ok": True, "data": {"message_id": "om_recording"}})
            language = Mock(side_effect=TimeoutError)
            cursor, first = nerve._ideashell(cursor, 2, False)
            (card_id,) = nerve.inbox_cards.ingest_events(db, first, now=2, llm_fn=language)
            nerve.inbox_cards.tick(db, now=2, quiet_hours=(datetime.min.time(),) * 2, lark_runner=runner)
            source.execute("UPDATE pika_candidates SET stage='enriched',revision=2,title='新标题',summary='纪要'")
            source.commit()
            cursor, second = nerve._ideashell(cursor, 3, False)
            self.assertEqual(first[0]["source_key"], second[0]["source_key"])
            self.assertEqual(
                nerve.inbox_cards.ingest_events(db, second, llm_fn=language, lark_runner=runner), [card_id]
            )
            self.assertEqual(db.execute("SELECT message_id, count(*) FROM inbox_cards").fetchone(), ("om_recording", 1))
            self.assertEqual(nerve._ideashell(cursor, 4, False)[1], [])
            source.execute("UPDATE pika_candidates SET updated_at=5")
            source.commit()
            self.assertEqual(len(nerve._ideashell(cursor, 5, False)[1]), 1)

    def test_loop_delivery_draft_nudge_reply_and_retry(self):
        loops_db = self.db.with_name(nerve.inbox_cards.LOOPS_DB.name)
        for kind in ("my_promise", "waiting_reply"):
            nerve.open_loops.add_loop(
                loops_db,
                kind=kind,
                chat_id="oc_team",
                source_message_id="om_src",
                target_person="示老师",
                topic_summary="材料",
                remind_at=2,
                now=1,
            )
        runner = Mock(
            side_effect=[
                TimeoutError(),
                {"ok": True, "data": {"message_id": "om_dm"}},
                {"ok": True, "data": {"message_id": "om_reply"}},
            ]
        )
        evidence = Mock(return_value={"fulfilled": False, "replied": False})
        with (
            patch.object(
                nerve.gemini_drafter,
                "draft_outbound_message",
                return_value=dict(text="老师，材料看过了吗？", source="injected", needs_review=False),
            ) as draft,
            patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError),
        ):
            self.assertEqual(nerve._loop_cycle(self.db, brain_query_fn=evidence, now=3, lark_runner=runner), 1)
            self.assertEqual([item["action"] for item in nerve.open_loops.pending_actions(loops_db)], ["promise_nudge"])
            self.assertEqual(nerve._loop_cycle(self.db, brain_query_fn=evidence, now=4, lark_runner=runner), 0)
            self.assertEqual(runner.call_args_list[0], runner.call_args_list[1])
            draft.assert_called_once()
            evidence.return_value = {"fulfilled": True, "replied": True, "summary": "已看"}
            self.assertEqual(nerve._loop_cycle(self.db, brain_query_fn=evidence, now=5, lark_runner=runner), 0)
        self.assertTrue(all("--user-id" in call.args[0] for call in runner.call_args_list))
        self.assertIn("已看", runner.call_args.args[0][-1])
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            status, events = db.execute("SELECT status, events_json FROM inbox_cards").fetchone()
            self.assertEqual(status, "self_resolved")
            self.assertEqual(json.loads(events)[0]["draft_text"], "老师，材料看过了吗？")

    def test_loop_evidence_matches_person_thread_and_fulfillment(self):
        loop = dict(
            created_at=100,
            chat_id="oc_group",
            source_message_id="om_src",
            topic_summary="提交报告",
            target_person="老师",
            context_json='{"target_id":"ou_teacher"}',
            kind="waiting_reply",
        )
        fresh = dict(messages=130, index_built_at=130)
        message = dict(chat_id="oc_group", sender_id="ou_teacher", ts=120, parent_id="om_src", text="看到了")
        rows = [dict(message, ts=99), dict(message, sender_id="ou_other"), dict(message, parent_id="om_other"), message]
        reply = dict(filters=dict(chat_id="oc_group"), messages=rows)
        with (
            patch.object(
                patrol,
                "_brain_request",
                side_effect=[fresh, reply, fresh, reply, dict(fresh, stale_sources=["messages"])],
            ),
            patch.object(nerve.inbox_cards, "_flash", return_value='{"index":-1}'),
        ):
            self.assertEqual(nerve._loop_evidence(loop), dict(replied=True, summary="看到了"))
            rows.append(dict(message, sender_id=nerve.inbox_cards.OWNER_ID, text="明天发"))
            self.assertEqual(nerve._loop_evidence(dict(loop, kind="my_promise")), dict(fulfilled=False))
            self.assertEqual(nerve._loop_evidence(loop), dict(available=False))

    def test_loop_evidence_accepts_brain_owner_only_in_exact_chat(self):
        loop = dict(
            created_at=100,
            chat_id=" chat:oc_group ",
            source_message_id="om_src",
            topic_summary="提交报告",
            target_person="老师",
            context_json="{}",
            kind="my_promise",
        )
        row = dict(sender_id=nerve.inbox_cards.BRAIN_OWNER_ID, ts=120, text="已提交报告", sender="")
        fresh = dict(messages=130, index_built_at=130)
        for message, filter_id, expected in (
            (row, "oc_group", {"fulfilled": False}),
            (
                dict(chat_id="oc_group", sender="示例用户", ts=120, text="已提交报告", reply_to="om_src"),
                "oc_group",
                {"fulfilled": False},
            ),
            (dict(row, chat_id="oc_other"), "oc_group", {"fulfilled": False}),
            (dict(row, chat_id="oc_group", sender_id="ou_other", sender="示例用户"), "oc_group", {"fulfilled": False}),
            (
                dict(row, chat_id="chat:oc_group", sender="别名"),
                "oc_group",
                {"fulfilled": True, "summary": row["text"]},
            ),
            (dict(row, chat_id="oc_group"), "oc_other", {"available": False}),
        ):
            reply = dict(filters=dict(chat_id=filter_id), messages=[message])
            with (
                self.subTest(message=message, filter_id=filter_id),
                patch.object(patrol, "_brain_request", side_effect=[fresh, reply]) as request,
                patch.object(nerve.inbox_cards, "_flash", return_value='{"index":0}'),
            ):
                self.assertEqual(nerve._loop_evidence(loop), expected)
                self.assertEqual(request.call_args.args[2]["chat_id"], "oc_group")

    def test_inbox_cycle_durably_drains_only_after_ingest_succeeds(self):
        recording = nerve.event(
            "ideashell_recordings", "new_recording", "sha", "会议候选", sha="sha", candidate_actions=[{"title": "跟进"}]
        )
        skipped = self.event("unrelated")
        queue = [recording, skipped]
        with closing(nerve.open_db(self.db)) as db, db:
            nerve._enqueue(db, queue)
        with (
            patch.object(nerve.inbox_cards, "ingest_events", side_effect=RuntimeError),
            patch.object(nerve.inbox_cards, "tick", return_value={"delivery_errors": []}) as tick,
        ):
            with self.assertRaises(RuntimeError):
                nerve._inbox_cycle(queue, db_path=self.db)
            tick.assert_called_once()
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM pending_dispatch WHERE payload IS NOT NULL").fetchone()[0], 2
            )
        runner = Mock(return_value={"ok": True, "data": {"message_id": "om_recording"}})
        with (
            patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError),
            patch.object(nerve.inbox_cards.approval_cards, "_default_lark_runner", runner),
            patch.object(nerve.inbox_cards.time, "time", return_value=1796436000),
        ):
            nerve._inbox_cycle(queue, db_path=self.db)
            nerve._inbox_cycle(queue, db_path=self.db)
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM pending_dispatch WHERE payload IS NOT NULL").fetchone()[0], 0
            )
            card = db.execute("SELECT source_key, kind, status FROM inbox_cards").fetchone()
            self.assertEqual(card, ("ideashell:sha", "ideashell_recording", "active"))
        runner.assert_called_once()

    def test_lark_candidate_keeps_scope_for_cards_and_reply_probes(self):
        payload = {
            "needs_attention": [],
            "groups": [
                {
                    "kind": "messages",
                    "chat_id": "oc_chat",
                    "chat_name": "项目组",
                    "items": [
                        {
                            "ts": 1700000000,
                            "text": "请你整理材料",
                            "sender": "示例同事",
                            "sender_id": "ou_feng",
                            "root_id": "om_root",
                            "message_id": "om_original",
                        }
                    ],
                }
            ],
        }
        (event,) = nerve._brain_events(payload, {"messages": 1700000000})
        self.assertEqual(nerve.inbox_cards.source_key(event), "lark:oc_chat:om_root")
        self.assertEqual(
            (event["message_id"], event["message_ts"], event["chat_name"]), ("om_original", 1700000000, "项目组")
        )

    def test_message_pagination_recovers_late_overlap_and_same_second_messages(self):
        previous = 1_700_000_200
        latest = previous + 40
        start = previous - 180
        rows = [{"ts": start + offset, "text": "收到", "message_id": f"om_{offset}"} for offset in range(120)]
        rows[49].update(text="请你整理实验记录")
        rows[50].update(ts=rows[49]["ts"], text="请你补充实验截图")
        rows.append({"ts": latest, "text": "请你提交材料", "message_id": "om_latest"})

        def request(path, timeout, payload=None):
            if path == "/freshness":
                return {"messages": latest}
            since = int(payload["since"])
            return self.catchup_page(since, [row for row in rows if row["ts"] >= since])

        with patch.object(patrol, "_brain_request", side_effect=request) as brain:
            current, items, error = nerve._brain({"messages": previous}, latest + 1, False)
        self.assertIsNone(error)
        self.assertEqual(current["messages"], latest)
        self.assertEqual([item["message_id"] for item in items], ["om_49", "om_50", "om_latest"])
        self.assertEqual(
            [int(call.args[2]["since"]) for call in brain.call_args_list[1:]],
            [previous - 6 * 3600, start + 49, start + 98],
        )

    def test_message_page_failure_keeps_persisted_watermark_for_retry(self):
        previous = 1_700_000_200
        latest = previous + 40
        rows = [{"ts": previous - 100 + offset, "text": "收到", "message_id": f"om_{offset}"} for offset in range(51)]
        rows[50]["text"] = "请你补充实验截图"
        page_start = previous - 51
        source = "lark_brain_freshness"

        with closing(nerve.open_db(self.db)) as db, db:
            nerve._store_cursor(db, source, {"messages": previous}, previous)

        def request(path, timeout, payload=None):
            if path == "/freshness":
                return {"messages": latest}
            since = int(payload["since"])
            if since == page_start and offline:
                raise TimeoutError
            return self.catchup_page(since, [row for row in rows if row["ts"] >= since])

        offline = True
        with (
            patch.dict(nerve.SOURCES, {source: nerve._brain}, clear=True),
            patch.object(patrol, "_brain_request", side_effect=request),
        ):
            failed = nerve.scan(db_path=self.db, now=latest + 1)
            self.assertEqual(failed["errors"], {source: "TimeoutError"})
            self.assertFalse(failed["events"])
            self.assertEqual(self.message_watermark(source), previous)
            offline = False
            recovered = nerve.scan(db_path=self.db, now=latest + 2)
            self.assertEqual([item["message_id"] for item in recovered["events"]], ["om_50"])
            self.assertNotIn("errors", recovered)
            self.assertEqual(self.message_watermark(source), latest)

    def test_first_page_jev_triage_survives_pagination_timeout(self):
        stamp = 1_700_000_000
        clock = [100.0]
        first = {
            "needs_attention": [],
            "groups": [
                {
                    "kind": "messages",
                    "chat_id": "oc_lab",
                    "count": 2,
                    "items": [
                        dict(
                            ts=stamp + 1,
                            sender="同事",
                            text="@示例用户看下这张图",
                            reason="mention",
                            message_id="om_first",
                        )
                    ],
                }
            ],
        }

        def catch_up(since, *, timeout=nerve.CATCH_UP_TIMEOUT):
            if clock[0] == 100.0:
                self.assertEqual(timeout, 90)
                clock[0] += 89.0
                return first
            self.assertEqual(timeout, 23.0)
            clock[0] += timeout
            raise TimeoutError

        with (
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 2}),
            patch.object(nerve, "_catch_up", side_effect=catch_up),
            patch.object(nerve.time, "monotonic", side_effect=lambda: clock[0]),
            patch.dict(nerve.os.environ, {"PIKA_JEV_TRIAGE": "1"}),
            patch.object(nerve.jev_client, "DEFAULT_TIMEOUT", 30.0),
            patch.object(
                nerve.jev_client,
                "decide",
                return_value={
                    "answers": {
                        "needs_owner_action": {"noul": 0.9},
                        "category": {"choice": "actionable", "confidence": 0.95},
                    }
                },
            ) as decide,
        ):
            cursor, items, error = nerve._brain({"messages": stamp}, stamp + 3, False)
        self.assertEqual((cursor["messages"], error), (stamp, "TimeoutError"))
        self.assertEqual([item["message_id"] for item in items], ["om_first"])
        decide.assert_called_once()
        self.assertEqual(decide.call_args.kwargs["timeout"], 2.0)

    def test_unpageable_timestamp_tie_retains_message_watermark(self):
        previous = 1_700_000_200
        timestamp = previous - 50
        payload = self.catchup_page(timestamp, [{"ts": timestamp, "text": "收到"}] * 51)
        with (
            patch.object(nerve, "_catch_up", return_value=payload) as catch_up,
            patch.object(patrol, "_brain_request", return_value={"messages": previous}),
        ):
            current, _, error = nerve._brain({"messages": previous}, previous + 10, False)
        self.assertEqual(current["messages"], previous)
        self.assertEqual(error, "MessagePaginationStalled")
        self.assertEqual(catch_up.call_count, 2)
        catch_up.assert_called_with(timestamp)

    def test_message_pagination_limit_retains_message_watermark(self):
        previous = 1_700_000_200

        def page(since):
            return self.catchup_page(since, [{"ts": since + offset, "text": "收到"} for offset in range(51)])

        with (
            patch.object(nerve, "_catch_up", side_effect=page) as catch_up,
            patch.object(patrol, "_brain_request", return_value={"messages": previous + 40}),
        ):
            current, _, error = nerve._brain({"messages": previous}, previous + 41, False)
        self.assertEqual(current["messages"], previous)
        self.assertEqual(error, "MessagePaginationLimit")
        self.assertEqual(catch_up.call_count, 8)

    @staticmethod
    def catchup_page(since, rows):
        return {
            "window": {"start": since, "end": 1_700_000_999},
            "needs_attention": [],
            "groups": [
                {"kind": "messages", "chat_id": "oc_busy", "count": len(rows), "items": rows[:50]},
            ],
        }

    def message_watermark(self, source):
        with closing(nerve.open_db(self.db)) as db:
            (raw,) = db.execute("SELECT cursor FROM watermarks WHERE source=?", (source,)).fetchone()
        return json.loads(raw)["messages"]

    def test_feishu_receipts_filter_all_failure_sources(self):
        def workers():
            return {
                "items": [
                    {"id": "other-orca-id", "dispatchId": "finished", "state": "failed"},
                    {"id": "sent", "state": "failed"},
                    {"id": "pending", "state": "failed"},
                    {"id": "missing", "state": "failed"},
                ]
            }

        self.assertFalse(worker_delivery.is_worker_delivered_in_feishu("missing", self.db))
        self.assertFalse(self.db.exists())
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executescript("""
                CREATE TABLE work(ticket, worker);
                CREATE TABLE inbox(ticket, state);
                CREATE TABLE final_intents(ticket);
                CREATE TABLE sent_messages(ticket);
                INSERT INTO work VALUES ('a','dispatch:finished'), ('b','dispatch:sent'),
                                        ('c','dispatch:pending');
                INSERT INTO inbox VALUES ('a','done'), ('b','done'), ('c','queued');
                INSERT INTO final_intents VALUES ('a');
                INSERT INTO sent_messages VALUES ('b'), ('c');
            """)
        with (
            patch.object(worker_delivery, "BRIDGE_DB", self.db),
            patch.object(nerve.command_center, "_orca_json", return_value=workers()),
            patch.object(health, "orca", return_value=workers()),
            patch.object(
                patrol,
                "_orca_list",
                side_effect=lambda kind, timeout: (workers()["items"] if kind == "work" else [], "cursor"),
            ),
            patch.object(patrol, "_brain_freshness", return_value=({}, "cursor")),
            patch.object(patrol, "_brain_catch_up", return_value=({"needs_attention": []}, "cursor")),
            patch.object(patrol, "_ideashell", return_value=([], "cursor")),
        ):
            self.assertTrue(worker_delivery.is_worker_delivered_in_feishu("dispatch:finished"))
            self.assertTrue(worker_delivery.is_worker_delivered_in_feishu("sent"))
            self.assertFalse(worker_delivery.is_worker_delivered_in_feishu("pending"))
            self.assertEqual([item["worker_id"] for item in nerve._workers({}, 1, False)[1]], ["pending", "missing"])
            self.assertEqual(
                [issue.signature for issue in health.workers().issues], ["failed:pending", "failed:missing"]
            )
            with closing(patrol.open_db(self.root / "patrol.sqlite")) as db:
                result = patrol.collect_signals(db)
                self.assertEqual(len(result["new_proposal_ids"]), 2)
                self.assertEqual([r["id"] for r in result["sources"]["orca_work"]["data"]], ["pending", "missing"])
                self.assertEqual(len(patrol.list_proposals(db, "pending")), 2)

    def test_deadline_cli_validation_and_one_shot_per_schedule(self):
        project = "demo"
        projects.create_project(project, "测试项目", status="active", root=self.root)
        with (
            patch(
                "sys.argv",
                [
                    "project_state",
                    "--root",
                    str(self.root),
                    "update",
                    project,
                    "--deadline",
                    "2026-12-15",
                    "--lead-days",
                    "2",
                    "--next-remind-at",
                    "2026-12-12T13:00:00",
                ],
            ),
            redirect_stdout(io.StringIO()),
        ):
            projects.main()
        before = projects.show_project(project, root=self.root)
        self.assertEqual(
            (before["deadline"], before["lead_days"], before["next_remind_at"]),
            ("2026-12-15", 2, "2026-12-12T13:00:00"),
        )
        for fields in (
            {"deadline": "2026-02-30"},
            {"lead_days": -1},
            {"lead_days": True},
            {"next_remind_at": "tomorrow"},
        ):
            with self.assertRaises(ValueError):
                projects.update_project(project, root=self.root, **fields)
        self.assertEqual(projects.show_project(project, root=self.root), before)

        def observe(now):
            return nerve.scan(db_path=self.db, now=now.timestamp())["events"]

        source = {"project_deadlines": nerve._project_deadlines}
        due = projects.due_reminders
        with (
            patch.object(nerve, "SOURCES", source),
            patch.object(projects, "due_reminders", side_effect=lambda now, **kw: due(now, self.root, **kw)),
        ):
            at = datetime(2026, 12, 12, 13)
            self.assertEqual(observe(at - timedelta(seconds=1)), [])
            (first,) = observe(at)
            self.assertEqual(first["kind"], "deadline_reminder")
            self.assertEqual(first["remind_date"], "2026-12-12")
            self.assertEqual(observe(at + timedelta(seconds=60)), [])
            projects.update_project(project, deadline="2026-12-16", next_remind_at=None, root=self.root)
            self.assertEqual(due(date(2026, 12, 13), self.root), [])
            (second,) = observe(datetime(2026, 12, 14))
            self.assertEqual(second["remind_date"], "2026-12-14")
            self.assertNotEqual(first["fingerprint"], second["fingerprint"])
            self.assertEqual(observe(datetime(2026, 12, 17)), [])
            projects.update_project(project, status="done", root=self.root)
            self.assertEqual(due(date(2026, 12, 17), self.root), [])

    def test_default_lead_overdue_and_reminder_without_deadline(self):
        projects.create_project("default", "默认提前三天", status="waiting", deadline="2026-12-15", root=self.root)
        projects.create_project("manual", "手动提醒", status="active", root=self.root)
        projects.update_project("manual", next_remind_at="2026-12-16", root=self.root)
        self.assertEqual(projects.due_reminders(date(2026, 12, 11), self.root), [])
        (first,) = projects.due_reminders(date(2026, 12, 12), self.root)
        self.assertEqual(first["remind_date"], "2026-12-12")
        self.assertEqual(
            [p["id"] for p in projects.due_reminders(date(2026, 12, 17), self.root)], ["default", "manual"]
        )

    def test_brain_events_excludes_configured_chats_and_ai_feed_name(self):
        excluded_ids = (
            "oc_testfeed",
            "oc_testinbox",
            "oc_testcommand",
            "oc_testdm",
        )
        attention = [
            {"ts": 1700000100, "sender": "示老师", "chat_id": cid, "message_id": f"om_{i}", "text": "请明天提交材料"}
            for i, cid in enumerate(excluded_ids)
        ]
        attention.append(
            {
                "ts": 1700000105,
                "sender": "FeedBot",
                "chat_name": "测试订阅群",
                "message_id": "om_feed",
                "text": "请查看今日AI新闻，明天截止",
            }
        )
        attention.append(
            {
                "ts": 1700000110,
                "sender": "示老师",
                "chat_id": "oc_normal_group",
                "chat_name": "项目群",
                "message_id": "om_keep",
                "text": "请明天提交材料",
            }
        )
        payload = {
            "needs_attention": attention,
            "groups": [
                {
                    "kind": "messages",
                    "chat_id": "oc_testfeed",
                    "chat_name": "测试订阅群",
                    "items": [
                        {"ts": 1700000120, "sender": "FeedBot", "message_id": "om_group_feed", "text": "请明天提交材料"}
                    ],
                }
            ],
        }
        events = list(nerve._brain_events(payload, {"messages": 1700000000}))
        self.assertEqual([e["chat_id"] for e in events], ["oc_normal_group"])
        self.assertEqual([e["message_id"] for e in events], ["om_keep"])

    def test_brain_events_excludes_bot_p2p_but_keeps_human_p2p(self):
        payload = {
            "needs_attention": [
                {
                    "ts": 1700000100,
                    "sender": "某Bot",
                    "sender_id": "cli_bot1",
                    "chat_id": "oc_bot_p2p_1",
                    "chat_type": "p2p",
                    "message_id": "om_b1",
                    "text": "请明天提交材料",
                },
                {
                    "ts": 1700000105,
                    "sender": "Grok Bot",
                    "chat_id": "oc_bot_p2p_2",
                    "is_bot": True,
                    "reason": "p2p",
                    "message_id": "om_b2",
                    "text": "请明天提交材料",
                },
                {
                    "ts": 1700000110,
                    "sender": "示老师",
                    "sender_id": "ou_feng",
                    "chat_id": "oc_human_p2p",
                    "chat_name": "示老师",
                    "chat_type": "p2p",
                    "p2p_target_type": "user",
                    "message_id": "om_h1",
                    "text": "请明天提交材料",
                },
            ],
            "groups": [],
        }
        events = list(nerve._brain_events(payload, {"messages": 1700000000}))
        self.assertEqual([e["chat_id"] for e in events], ["oc_human_p2p"])
        self.assertEqual([e["message_id"] for e in events], ["om_h1"])

    def test_health_transient_bridge_requires_two_consecutive_failures(self):
        stale = nerve.health_watchdog.Result(
            "stale",
            "缺少就绪记录",
            [nerve.health_watchdog.Issue("no_ready", "当前飞书监听进程缺少消息和卡片订阅的就绪记录。")],
        )
        ok = nerve.health_watchdog.Result("ok", "飞书单实例运行，消息和卡片订阅均已就绪。")
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"feishu_bridge": stale}):
            cursor1, items1 = nerve._health(None, 1000.0, False)
        self.assertEqual(items1, [])

        # Transient glitch recovers before second check -> never emits failure
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"feishu_bridge": ok}):
            cursor2, items2 = nerve._health(cursor1, 1000.0 + nerve.HEALTH_INTERVAL + 1, False)
        self.assertEqual(items2, [])
        self.assertEqual(cursor2["ok_checks"], ["feishu_bridge"])

        # Two consecutive failures -> emits health_failure on the second check
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"feishu_bridge": stale}):
            cursor3, items3 = nerve._health(cursor2, 1000.0 + 2 * nerve.HEALTH_INTERVAL + 2, False)
            self.assertEqual(items3, [])
            cursor4, items4 = nerve._health(cursor3, 1000.0 + 3 * nerve.HEALTH_INTERVAL + 3, False)
        self.assertEqual(len(items4), 1)
        self.assertEqual(items4[0]["kind"], "health_failure")
        self.assertEqual(items4[0]["check_name"], "feishu_bridge")

    def test_dual_network_failure_creates_diagnostic_without_dispatching_repair(self):
        watchdog = nerve.health_watchdog
        network = watchdog.problem("failed", "both_paths_unreachable", "both paths unavailable")
        bridge = watchdog.problem("failed", "exited", "bridge stopped")
        with patch.object(watchdog, "inspect_all", return_value={"network_paths": network, "feishu_bridge": bridge}):
            state, items = nerve._health(None, 1000, True)
            _, duplicate = nerve._health(state, 1000 + nerve.HEALTH_INTERVAL, True)
        self.assertEqual([(item["kind"], item["check_name"]) for item in items], [("health_failure", "network_paths")])
        self.assertEqual(duplicate, [])
        self.assertEqual(state["repairs"], {})

    def test_queued_bridge_repair_waits_for_network_recovery(self):
        watchdog = nerve.health_watchdog
        bridge = watchdog.problem("failed", "exited", "bridge stopped")
        down = watchdog.problem("failed", watchdog.NETWORK_OUTAGE_SIGNATURE, "both paths unavailable")
        up = watchdog.Result("ok", "direct available")
        repair = nerve.event(
            "health_alerts",
            "health_auto_repair",
            "old-bridge-error",
            "Bridge exited",
            check_name="feishu_bridge",
            signatures=["feishu_bridge:exited"],
        )
        local_repair = nerve.event(
            "health_alerts",
            "health_auto_repair",
            "local-error",
            "Local worker failed",
            check_name="workers",
            signatures=["workers:unknown_time"],
        )
        with patch.object(watchdog, "inspect_all", return_value={"network_paths": down, "feishu_bridge": bridge}):
            outage, _ = nerve._health(None, 1000, True)
        with closing(nerve.open_db(self.db)) as db, db:
            nerve._enqueue(db, [repair, local_repair])
            nerve._store_cursor(db, "health_alerts", outage, 1000)
        with patch.object(nerve, "dispatch_auto_repair", return_value={"status": "dispatched"}) as dispatch:
            nerve._inbox_cycle([repair, local_repair], db_path=self.db, lark_runner=Mock(), now=1001)
            nerve._inbox_cycle([repair], db_path=self.db, lark_runner=Mock(), now=1002)
            dispatch.assert_called_once()
            self.assertEqual(dispatch.call_args.args[1], local_repair)
            with closing(nerve.open_db(self.db)) as db:
                self.assertEqual(
                    db.execute("SELECT fingerprint FROM pending_dispatch WHERE payload IS NOT NULL").fetchall(),
                    [(repair["fingerprint"],)],
                )
                self.assertEqual(db.execute("SELECT count(*) FROM auto_repair_runs").fetchone()[0], 0)

            recovered_at = 1000 + nerve.HEALTH_INTERVAL
            with patch.object(watchdog, "inspect_all", return_value={"network_paths": up, "feishu_bridge": bridge}):
                recovered, _ = nerve._health(outage, recovered_at, True)
            with closing(nerve.open_db(self.db)) as db, db:
                nerve._store_cursor(db, "health_alerts", recovered, recovered_at)
            nerve._inbox_cycle([repair], db_path=self.db, lark_runner=Mock(), now=recovered_at)
            self.assertEqual(dispatch.call_count, 2)
            self.assertEqual(dispatch.call_args.args[1], repair)
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM pending_dispatch WHERE payload IS NOT NULL").fetchone()[0], 0
            )

    def test_inbox_cycle_resolves_recovered_health_cards_from_watermark(self):
        patched = []

        def fake_lark(args):
            patched.append(args)
            return {"ok": True, "message_id": "om_old"}

        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            nerve._schema(db)
            with nerve.patrol_engine.write_transaction(db):
                db.execute(
                    """INSERT INTO inbox_cards
                       (card_id, source_key, kind, card_kind, status, nonce, title, summary,
                        events_json, first_seen_at, due_at, updated_at, message_id)
                       VALUES ('c_old', 'health:lark_brain:stale:minutes', 'health_failure', 'takeover',
                               'active', 'n1', '⚠️ 待处理 · minutes', 'minutes stale', '[]', 100, 100, 100, 'om_old')"""
                )
                db.execute(
                    "INSERT OR REPLACE INTO watermarks VALUES ('health_alerts', ?, 200)",
                    (
                        json.dumps(
                            {"checked_at": 200, "healed_check": False, "issues": {}, "ok_checks": ["lark_brain"]}
                        ),
                    ),
                )
        nerve._inbox_cycle([], db_path=self.db, lark_runner=fake_lark, now=300)
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            row = nerve.inbox_cards.get_card_by_message(db, "c_old")
            self.assertEqual(row["status"], "recovered")
            self.assertEqual(row["patch_pending"], 0)
        self.assertTrue(any(args[:5] == ["im", "messages", "patch", "--message-id", "om_old"] for args in patched))

    def test_health_healed_and_starting_are_silent(self):
        healed = nerve.health_watchdog.Result("healed", "飞书监听已恢复。")
        starting = nerve.health_watchdog.Result("starting", "已触发同步任务。")
        restarting = nerve.health_watchdog.Result(
            "stale",
            "已请求重启。",
            [nerve.health_watchdog.Issue("no_heartbeat", "missing")],
            {"restart_requested": True},
        )
        with patch.object(
            nerve.health_watchdog,
            "inspect_all",
            return_value={
                "feishu_bridge": healed,
                "lark_brain": starting,
                "sentinel": restarting,
            },
        ):
            cursor, items = nerve._health(None, 1000.0, True)
        self.assertEqual(items, [])
        self.assertEqual(cursor["ok_checks"], ["feishu_bridge"])

    def test_health_transient_timeout_probe_requires_two_consecutive_failures(self):
        timeout_probe = nerve.health_watchdog.Result(
            "failed",
            "workers 巡检失败（TimeoutExpired）。",
            [nerve.health_watchdog.Issue("probe:workers:TimeoutExpired", "workers 巡检失败（TimeoutExpired）。")],
        )
        ok = nerve.health_watchdog.Result("ok", "workers ok")
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"workers": timeout_probe}):
            cursor1, items1 = nerve._health(None, 1000.0, True)
        self.assertEqual(items1, [])
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"workers": ok}):
            cursor2, items2 = nerve._health(cursor1, 1000.0 + nerve.HEALTH_INTERVAL + 1, True)
        self.assertEqual(items2, [])
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"workers": timeout_probe}):
            cursor3, items3 = nerve._health(cursor2, 1000.0 + 2 * nerve.HEALTH_INTERVAL + 2, True)
            self.assertEqual(items3, [])
            cursor4, items4 = nerve._health(cursor3, 1000.0 + 3 * nerve.HEALTH_INTERVAL + 3, True)
        self.assertEqual(len(items4), 1)
        self.assertEqual(items4[0]["kind"], "health_auto_repair")
        self.assertEqual(items4[0]["check_name"], "workers")

    def test_health_transient_signals_require_two_consecutive_failures(self):
        watchdog = nerve.health_watchdog
        healthy = watchdog.Result("ok", "healthy")
        transient = [
            ("feishu_bridge", "pump_stalled"),
            ("sentinel", "heartbeat_stale"),
            ("remote_nodes", "unreachable:japan"),
            ("workers", "unknown_time:w1"),
            ("remote_nodes", "probe:remote_nodes:URLError"),
        ]
        read_only = [("lark_brain", "stale:docs"), ("lark_brain", "service_unreachable")]
        for heal in (False, True):
            cases = transient if heal else transient + read_only
            for name, signature in cases:
                with self.subTest(name=name, signature=signature, heal=heal):
                    failed = watchdog.problem("failed", signature, signature)
                    state = None
                    for index, result in enumerate((failed, healthy, failed, failed)):
                        with patch.object(watchdog, "inspect_all", return_value={name: result}):
                            state, items = nerve._health(state, 1000 + index * nerve.HEALTH_INTERVAL, heal)
                        if index == 1:
                            self.assertEqual(state["issues"][name][signature]["streak"], 0)
                        if index < 3:
                            self.assertEqual(items, [])
                    self.assertEqual(
                        [item["kind"] for item in items], ["health_auto_repair" if heal else "health_failure"]
                    )
                    self.assertEqual(items[0]["check_name"], name)

        hard_failures = [
            ("feishu_bridge", "need_user_authorization"),
            ("sentinel", "disk_permission"),
            ("lark_brain", "service_mismatch"),
            ("orca_runtime", "no_socket"),
        ]
        for name, signature in hard_failures:
            for heal in (False, True):
                with self.subTest(name=name, signature=signature, heal=heal):
                    failed = watchdog.problem("failed", signature, signature)
                    with patch.object(watchdog, "inspect_all", return_value={name: failed}):
                        _, items = nerve._health(None, 1000, heal)
                    self.assertEqual([item["kind"] for item in items], ["health_failure"])
                    self.assertEqual(items[0]["signature"], f"{name}:{signature}")

    def test_low_risk_health_failure_dispatches_background_repair_without_card(self):
        stale = nerve.health_watchdog.Result(
            "stale",
            "lark-brain 部分同步水位需要检查。",
            [nerve.health_watchdog.Issue("stale:docs", "lark-brain 的 docs 同步已超过 2 小时未更新。")],
            {"heal_cooldown": True, "attempted_actions": ["已触发本地同步任务 local.lark-brain.inc-hourly"]},
        )
        t0 = 1_796_400_000.0
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"lark_brain": stale}):
            cursor1, items1 = nerve._health(None, t0, True)
            # Second check within grace period (300s < 600s) -> silent, no duplicate repair or card
            cursor2, items2 = nerve._health(cursor1, t0 + nerve.HEALTH_INTERVAL, True)
        self.assertEqual(len(items1), 1)
        self.assertEqual(items1[0]["kind"], "health_auto_repair")
        self.assertEqual(items2, [])

        repair_launcher = Mock(return_value={"outcome": {"kind": "structured", "sessionId": "repair-chat-1"}})
        feishu_runner = Mock(side_effect=AssertionError("Should not send Feishu card for low-risk auto repair"))
        with patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError):
            nerve._inbox_cycle(
                items1, db_path=self.db, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=t0
            )
            # Duplicate call within cooldown skips launching another window
            nerve._inbox_cycle(
                items1, db_path=self.db, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=t0 + 60
            )

        repair_launcher.assert_called_once()
        method, params = repair_launcher.call_args.args
        self.assertEqual(method, "agent.launchReplay")
        self.assertEqual(params["agent"], "antigravity")
        self.assertEqual(params["surface"], "chat")
        self.assertEqual(params["sessionOptions"], {"model": "gemini-4-hydrogen", "effort": "medium"})
        feishu_runner.assert_not_called()
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM inbox_cards").fetchone()[0], 0)
            row = db.execute("SELECT status, session_id FROM auto_repair_runs WHERE service='lark_brain'").fetchone()
            self.assertEqual(tuple(row), ("dispatched", "repair-chat-1"))

    def test_auto_repair_failure_and_cooldown_recurrence_escalate_to_owner_card(self):
        stale = nerve.health_watchdog.Result(
            "stale",
            "lark-brain stale",
            [nerve.health_watchdog.Issue("stale:docs", "lark-brain 的 docs 同步已超过 2 小时未更新。")],
            {"attempted_actions": ["已触发本地同步任务 local.lark-brain.inc-hourly"]},
        )
        ok = nerve.health_watchdog.Result("ok", "lark-brain ok")
        t0 = 1_796_436_000.0

        repair_launcher = Mock(return_value={"outcome": {"kind": "structured", "sessionId": "repair-chat-99"}})
        feishu_runner = Mock(
            return_value={"ok": True, "data": {"message_id": "om_esc_1", "chat_id": nerve.inbox_cards.INBOX_CHAT_ID}}
        )
        with (
            patch.object(nerve.health_watchdog, "inspect_all", return_value={"lark_brain": stale}),
            patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError),
        ):
            c1, items1 = nerve._health(None, t0, True)
            self.assertEqual(items1[0]["kind"], "health_auto_repair")
            self.assertIsNone(c1["repairs"]["lark_brain"]["dispatched_at"])
            pending, alerts = nerve._health(c1, t0 + 650, True)
            self.assertEqual(alerts, [])
            self.assertEqual(pending["repairs"]["lark_brain"]["state"], "pending_dispatch")
            nerve._inbox_cycle(
                items1, db_path=self.db, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=t0 + 200
            )
            with closing(nerve.open_db(self.db)) as db:
                runs = nerve._repair_run_snapshot(db)
            cursor, early = nerve._health(c1, t0 + 650, True, repair_runs=runs)
            self.assertEqual(early, [])
            self.assertEqual(cursor["repairs"]["lark_brain"]["dispatched_at"], t0 + 200)
            escalated, items2 = nerve._health(cursor, t0 + 800, True, repair_runs=runs)
            (failure,) = items2
            self.assertEqual(failure["kind"], "health_failure")
            self.assertEqual(failure["escalation_source"], "repair_failed")
            repair = escalated["repairs"]["lark_brain"]
            self.assertEqual((repair["state"], repair["escalated_at"]), ("escalated", t0 + 800))
            nerve._inbox_cycle(
                items2, db_path=self.db, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=t0 + 800
            )
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            card = db.execute("SELECT status, summary FROM inbox_cards WHERE source_key='health:lark_brain'").fetchone()
            self.assertEqual(card[0], "active")
            self.assertIn("repair-chat-99", card[1])
            self.assertIn("已尝试动作", card[1])
            self.assertIn("需主人介入原因", card[1])

        # Case 2: Auto-repair succeeded, then recurred within 1h cooldown -> immediately escalates
        db2 = self.root / "recur.sqlite"
        with patch.object(
            nerve.health_watchdog,
            "inspect_all",
            side_effect=[
                {"lark_brain": stale},
                {"lark_brain": ok},
                {"lark_brain": stale},
            ],
        ):
            r1, ev1 = nerve._health(None, t0, True)
            nerve._inbox_cycle(ev1, db_path=db2, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=t0)
            with closing(nerve.open_db(db2)) as db:
                runs = nerve._repair_run_snapshot(db)
            r2, ev2 = nerve._health(r1, t0 + 300, True, repair_runs=runs)
            _, ev3 = nerve._health(r2, t0 + 650, True, repair_runs=runs)
        self.assertEqual(ev1[0]["kind"], "health_auto_repair")
        self.assertEqual(ev2, [])
        self.assertEqual(len(ev3), 1)
        self.assertEqual(ev3[0]["kind"], "health_failure")
        self.assertEqual(ev3[0]["escalation_source"], "repair_recurred")
        with patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError):
            nerve._inbox_cycle(
                ev3, db_path=db2, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=t0 + 650
            )
        self.assertEqual(repair_launcher.call_count, 2)
        with closing(nerve.inbox_cards.open_db(db2)) as db:
            card = db.execute("SELECT summary FROM inbox_cards WHERE source_key='health:lark_brain'").fetchone()
            self.assertIn("反复复发", card[0])

    def test_auto_repair_persists_time_after_launch_attempt(self):
        clock = [1_796_436_000.0]
        with closing(nerve.open_db(self.db)) as db, patch.object(nerve.time, "time", side_effect=lambda: clock[0]):
            for service, expected in (("lark_brain", "dispatched"), ("sentinel", "receipt_uncertain")):
                with self.subTest(service=service):
                    started = clock[0]

                    def launch(method, params):
                        clock[0] += 45.0
                        if expected == "receipt_uncertain":
                            raise TimeoutError
                        return {"outcome": {"kind": "structured", "sessionId": "repair-session"}}

                    item = dict(check_name=service, fingerprint=service)
                    nerve.dispatch_auto_repair(db, item, launcher=launch)
                    run = nerve._repair_run_snapshot(db)[service]
                    self.assertEqual((run["status"], run["dispatched_at"]), (expected, started + 45.0))

    def test_health_requires_matching_dispatch_and_respects_legacy_cooldown(self):
        stamp = 1_796_436_000.0
        now = stamp + nerve.AUTO_REPAIR_VERIFY_GRACE
        stale = health.Result("stale", "lark-brain stale", [health.Issue("stale:docs", "同步停滞")])
        run = dict(operation_id="op", session_id="session", status="dispatched", dispatched_at=stamp)
        valid = dict(state="dispatched", operation_id="op", session_id="session", dispatched_at=stamp)
        for repair, runs in (
            (dict(state="pending_dispatch", proposed_at=stamp), {"lark_brain": run}),
            (dict(valid, session_id=None), None),
            (dict(valid, session_id=None), {"lark_brain": run}),
            (valid, {}),
            (valid, {"lark_brain": dict(run, operation_id="unrelated")}),
            (valid, {"lark_brain": dict(run, session_id="unrelated")}),
            (dict(escalated=True, dispatched_at=stamp), {}),
        ):
            with (
                self.subTest(repair=repair, runs=runs),
                patch.object(
                    health,
                    "inspect_all",
                    return_value={"lark_brain": stale},
                ),
            ):
                previous = dict(checked_at=stamp, repairs={"lark_brain": repair})
                cursor, items = nerve._health(previous, now, True, repair_runs=runs)
                self.assertEqual(items, [])
                self.assertEqual(cursor["repairs"]["lark_brain"], repair)

    def test_failed_repair_receipt_without_timestamp_uses_proposed_time(self):
        repair = dict(state="pending_dispatch", operation_id="op", proposed_at=123)
        nerve._reconcile_repair(repair, dict(operation_id="op", status="launch_failed"))
        self.assertEqual(repair["state"], "launch_failed")
        self.assertEqual(nerve._repair_cooldown_since(repair), 123.0)

    def test_verified_dispatch_requires_valid_timestamp(self):
        repair = dict(state="dispatched", operation_id="op", session_id="session")
        for value in (None, True, "123", float("nan"), float("inf"), 0, -1):
            with self.subTest(value=value):
                self.assertFalse(nerve._is_verified_dispatch(dict(repair, dispatched_at=value)))
        self.assertTrue(nerve._is_verified_dispatch(dict(repair, dispatched_at=123)))

    def test_auto_repair_launch_failure_falls_back_to_owner_card(self):
        stale = nerve.health_watchdog.Result(
            "failed",
            "服务不可达",
            [nerve.health_watchdog.Issue("service_unreachable", "lark-brain 本地服务不可达。")],
            {"attempted_actions": ["尝试重启后台服务 local.lark-brain.service"]},
        )
        t0 = 1_796_436_000.0
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"lark_brain": stale}):
            cursor, items = nerve._health(None, t0, True)
        self.assertEqual(items[0]["kind"], "health_auto_repair")
        feishu_runner = Mock(
            return_value={"ok": True, "data": {"message_id": "om_fallback", "chat_id": nerve.inbox_cards.INBOX_CHAT_ID}}
        )
        following = nerve.event(
            "project_deadlines",
            "deadline_reminder",
            "next",
            "项目截止日",
            project_id="next",
            project_name="下一个项目",
            deadline="2026-12-12",
        )
        with closing(nerve.open_db(self.db)) as db, db:
            nerve._enqueue(db, [*items, following])
        with (
            patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError),
            patch.object(nerve, "_runtime_call", side_effect=FileNotFoundError("runtime missing")),
        ):
            nerve._inbox_cycle([*items, following], db_path=self.db, lark_runner=feishu_runner, now=t0)
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            card = db.execute("SELECT status, summary FROM inbox_cards WHERE source_key='health:lark_brain'").fetchone()
            self.assertEqual(card[0], "active")
            self.assertIn("FileNotFoundError", card[1])
            self.assertIn("需主人介入原因", card[1])
            self.assertEqual(
                db.execute("SELECT status, attempt_count FROM auto_repair_runs").fetchone(), ("launch_failed", 1)
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM pending_dispatch WHERE payload IS NOT NULL").fetchone(), (0,)
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM inbox_cards WHERE kind='deadline_reminder'").fetchone(), (1,)
            )
            runs = nerve._repair_run_snapshot(db)
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"lark_brain": stale}):
            late, alerts = nerve._health(cursor, t0 + 650, True, repair_runs=runs)
        self.assertEqual(alerts, [])
        self.assertEqual(late["repairs"]["lark_brain"]["state"], "launch_failed")
        self.assertIsNone(late["repairs"]["lark_brain"]["dispatched_at"])

    def test_transient_repair_launch_failure_waits_for_second_attempt(self):
        stamp = 1_796_436_000.0
        item = nerve.event(
            "health_alerts",
            "health_auto_repair",
            "probe",
            "Worker probe timeout",
            check_name="workers",
            signatures=["workers:probe:workers:TimeoutExpired"],
        )
        with closing(nerve.open_db(self.db)) as db, db:
            nerve._enqueue(db, [item])
        sender = Mock(return_value={"ok": True, "data": {"message_id": "om_retry"}})
        err = io.StringIO()
        with (
            patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError),
            redirect_stderr(err),
            patch.object(nerve, "_runtime_call", side_effect=ImportError("runtime import failed")) as load,
        ):
            nerve._inbox_cycle([item], db_path=self.db, lark_runner=sender, now=stamp)
            sender.assert_not_called()
            self.assertEqual(err.getvalue(), "")
            with closing(nerve.open_db(self.db)) as db:
                self.assertIsNotNone(db.execute("SELECT payload FROM pending_dispatch").fetchone()[0])
                self.assertEqual(db.execute("SELECT attempt_count FROM auto_repair_runs").fetchone(), (1,))
                self.assertEqual(db.execute("SELECT count(*) FROM inbox_cards").fetchone(), (0,))
            with closing(nerve.open_db(self.db)) as db, db:
                nerve._store_cursor(db, "health_alerts", {"ok_checks": []}, stamp)
            partial_recovery = nerve.event(
                "health_alerts",
                "health_recovery",
                "other-issue",
                "An unrelated worker issue recovered",
                check_name="workers",
            )
            nerve._inbox_cycle([item, partial_recovery], db_path=self.db, lark_runner=sender, now=stamp + 60)
        sender.assert_called_once()
        self.assertEqual(load.call_count, 2)
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(db.execute("SELECT payload FROM pending_dispatch").fetchone(), (None,))
            self.assertEqual(db.execute("SELECT attempt_count FROM auto_repair_runs").fetchone(), (2,))
            (card,) = db.execute("SELECT events_json FROM inbox_cards").fetchone()
            self.assertEqual(json.loads(card)[0]["escalation_source"], "repair_launch_failed")

    def test_recovered_health_check_drains_deferred_repair(self):
        item = nerve.event(
            "health_alerts",
            "health_auto_repair",
            "probe",
            "Worker probe timeout",
            check_name="workers",
            signatures=["workers:probe:workers:TimeoutExpired"],
        )
        with closing(nerve.open_db(self.db)) as db, db:
            nerve._enqueue(db, [item])
        launcher = Mock(side_effect=TimeoutError)
        sender = Mock()
        nerve._inbox_cycle([item], db_path=self.db, repair_launcher=launcher, lark_runner=sender, now=100)
        with closing(nerve.open_db(self.db)) as db, db:
            nerve._store_cursor(db, "health_alerts", {"ok_checks": ["workers"]}, 200)
        nerve._inbox_cycle([item], db_path=self.db, repair_launcher=launcher, lark_runner=sender, now=200)
        launcher.assert_called_once()
        sender.assert_not_called()
        with closing(nerve.open_db(self.db)) as db:
            self.assertEqual(db.execute("SELECT payload FROM pending_dispatch").fetchone(), (None,))
            self.assertEqual(db.execute("SELECT status FROM auto_repair_runs").fetchone(), ("recovered",))

    def test_auto_repair_falls_back_to_codex_on_antigravity_runtime_error(self):
        stale = nerve.health_watchdog.Result(
            "failed",
            "服务不可达",
            [nerve.health_watchdog.Issue("service_unreachable", "lark-brain 本地服务不可达。")],
        )
        t0 = 1_796_436_000.0
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"lark_brain": stale}):
            _, items = nerve._health(None, t0, True)
        calls = []

        def fallback_launcher(method, params):
            calls.append((method, params["agent"], params["sessionOptions"]["model"], params["operationId"]))
            if params["agent"] == "antigravity":
                raise RuntimeError("agent.launchReplay: antigravity_unavailable")
            return {"outcome": {"kind": "structured", "sessionId": "repair-codex-1"}}

        feishu_runner = Mock()
        nerve._inbox_cycle(items, db_path=self.db, lark_runner=feishu_runner, repair_launcher=fallback_launcher, now=t0)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][1], "antigravity")
        self.assertRegex(calls[0][3], r"^\d{13,}-[0-9a-f]{32}$")
        self.assertEqual(calls[1][1:3], ("codex", nerve.AUTO_REPAIR_FALLBACK_MODEL))
        self.assertRegex(calls[1][3], r"^\d{13,}-[0-9a-f]{32}$")
        self.assertNotEqual(calls[1][3], calls[0][3])
        feishu_runner.assert_not_called()
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            row = db.execute("SELECT status, session_id FROM auto_repair_runs WHERE service='lark_brain'").fetchone()
            self.assertEqual(tuple(row), ("dispatched", "repair-codex-1"))

    def test_malformed_fallback_receipt_replays_only_reserved_fallback(self):
        item = nerve.event("health_alerts", "health_auto_repair", "retry", "repair worker", check_name="workers")
        attempts = []

        def launch(method, params):
            key = params["agent"], params["operationId"]
            with closing(nerve.patrol_engine.connect(self.db, timeout=1)) as reader:
                self.assertIsNotNone(
                    reader.execute("SELECT 1 FROM launch_operations WHERE agent=? AND operation_id=?", key).fetchone()
                )
            attempts.append(key)
            if key[0] == nerve.AUTO_REPAIR_AGENT:
                raise RuntimeError("agent.launchReplay: unsupported_agent")
            if len(attempts) == 2:
                return {"outcome": {}}
            return {"outcome": {"kind": "structured", "sessionId": "fallback"}}

        with closing(nerve.open_db(self.db)) as db, db:
            nerve._enqueue(db, [item])
        sender = Mock()
        for pending in (True, False):
            nerve._inbox_cycle([item], db_path=self.db, repair_launcher=launch, lark_runner=sender, now=100)
            with closing(nerve.open_db(self.db)) as db:
                self.assertEqual(
                    db.execute("SELECT payload IS NOT NULL FROM pending_dispatch").fetchone(), (int(pending),)
                )
        self.assertEqual(
            [agent for agent, _ in attempts],
            [nerve.AUTO_REPAIR_AGENT, nerve.AUTO_REPAIR_FALLBACK_AGENT, nerve.AUTO_REPAIR_FALLBACK_AGENT],
        )
        self.assertEqual(attempts[1], attempts[2])
        sender.assert_not_called()

    def test_auto_repair_operation_id_satisfies_orca_schema_and_preserves_retry_count(self):
        import re

        stale = nerve.health_watchdog.Result(
            "failed",
            "服务不可达",
            [nerve.health_watchdog.Issue("service_unreachable", "lark-brain 本地服务不可达。")],
        )
        t0 = 1_796_436_000.0
        with patch.object(nerve.health_watchdog, "inspect_all", return_value={"lark_brain": stale}):
            _, items = nerve._health(None, t0, True)

        seen_ops = []

        def strict_orca_launcher(method, params):
            op = params.get("operationId", "")
            seen_ops.append((params["agent"], op))
            if not re.fullmatch(r"\d{13,}-[0-9a-f]{32}", op):
                raise RuntimeError("agent.launchReplay: invalid_argument")
            raise RuntimeError("agent.launchReplay: temporary_unavailable")

        with closing(nerve.open_db(self.db)) as db:
            nerve._schema(db)
            r1 = nerve.dispatch_auto_repair(db, items[0], launcher=strict_orca_launcher, now=t0)
            r2 = nerve.dispatch_auto_repair(db, items[0], launcher=strict_orca_launcher, now=t0 + 60)
            row = db.execute(
                "SELECT status, attempt_count, operation_id, last_error FROM auto_repair_runs WHERE service='lark_brain'"
            ).fetchone()
        self.assertEqual(r1["status"], "failed")
        self.assertEqual(r2["status"], "failed")
        self.assertEqual(r2["attempt_count"], 2)
        self.assertEqual(row[0], "launch_failed")
        self.assertEqual(row[1], 2)
        self.assertTrue(row[2].startswith("pika-repair-"))
        self.assertNotIn("invalid_argument", row[3])
        self.assertEqual(len(seen_ops), 4)
        self.assertEqual(len({op for _, op in seen_ops}), 4)

    def test_owner_required_and_major_change_bypass_auto_repair_and_post_card(self):
        auth_fail = nerve.health_watchdog.Result(
            "failed",
            "授权失效",
            [
                nerve.health_watchdog.Issue(
                    "need_user_authorization",
                    "lark-brain 用户身份授权失效。",
                    "lark-cli auth login --profile=test_brain",
                )
            ],
            {"requires_owner": True, "attempted_actions": ["已执行 lark-cli auth status 核验身份状态"]},
        )
        disk_fail = nerve.health_watchdog.Result(
            "failed",
            "磁盘权限拦截",
            [nerve.health_watchdog.Issue("disk_permission", "读取 lark-brain 状态目录被 macOS 磁盘权限拦截。")],
            {"requires_owner": True, "attempted_actions": ["已检查本地磁盘与目录权限"]},
        )
        major_fail = nerve.health_watchdog.Result(
            "failed",
            "配置不一致",
            [nerve.health_watchdog.Issue("service_mismatch", "已加载的 LaunchAgent 参数与飞书监听配置不一致。")],
        )
        runtime_fail = nerve.health_watchdog.Result(
            "failed",
            "Orca 运行配置没有 Unix socket。",
            [nerve.health_watchdog.Issue("no_socket", "Orca 运行配置没有 Unix socket。")],
        )
        with patch.object(
            nerve.health_watchdog,
            "inspect_all",
            return_value={
                "lark_brain": auth_fail,
                "sentinel": disk_fail,
                "feishu_bridge": major_fail,
                "orca_runtime": runtime_fail,
            },
        ):
            _, items = nerve._health(None, 1_796_436_000.0, True)
        self.assertEqual(len(items), 4)
        self.assertTrue(all(item["kind"] == "health_failure" for item in items))
        repair_launcher = Mock(side_effect=AssertionError("Must not launch background repair for owner/major blockers"))
        feishu_runner = Mock(
            side_effect=[
                {"ok": True, "data": {"message_id": f"om_owner_{idx}", "chat_id": nerve.inbox_cards.INBOX_CHAT_ID}}
                for idx in range(4)
            ]
        )
        with patch.object(nerve.inbox_cards, "_flash", side_effect=TimeoutError):
            nerve._inbox_cycle(
                items, db_path=self.db, lark_runner=feishu_runner, repair_launcher=repair_launcher, now=1_796_436_000.0
            )
        repair_launcher.assert_not_called()
        with closing(nerve.inbox_cards.open_db(self.db)) as db:
            rows = db.execute("SELECT source_key, summary FROM inbox_cards ORDER BY source_key").fetchall()
            self.assertEqual(len(rows), 4)
            for _, summary in rows:
                self.assertIn("已尝试动作", summary)
                self.assertIn("需主人介入原因", summary)


if __name__ == "__main__":
    unittest.main()
