import contextlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import bridge
import windows
from test_bridge import EVENT

WORKSPACE = {"botOwned": True, "worktree": {"id": "folder:pika-test", "path": str(windows.HOME)}}


class WindowTests(unittest.TestCase):
    def setUp(self):
        reaction = patch.object(bridge, "react", return_value=True)
        reaction.start()
        self.addCleanup(reaction.stop)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "inbox"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(lambda: self.db.close())
        self.db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
        self.chats = {}
        self.sent = []
        self.labels = {}

        def cli(*args):
            if args[:2] == ("automations", "show"):
                return {"automation": {}}
            if args[:2] == ("bot", "chats"):
                return {"chats": [{"id": k, "lastAsked": v} for k, v in self.chats.items()]}
            if args[:2] == ("chat", "rename"):
                self.labels[args[3]] = args[-1]
                return {}
            if args[:2] == ("worktree", "show"):
                return WORKSPACE
            self.fail(args)

        def rpc(method, params, **kwargs):
            if method == "agent.launchReplay":
                s = str(uuid.uuid4())
                self.chats[s] = params["prompt"]["text"]
                return {"outcome": {"kind": "structured", "sessionId": s}}
            if method == "agentSession.options":
                return {"current": {"model": "gemini-4-hydrogen", "effort": "medium"}}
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
            self.fail(method)

        def send(s, prompt):
            self.sent.append(s)
            self.chats[s] = prompt

        for obj, key, fn in [(windows, "cli", cli), (windows, "send", send), (windows.orca_runtime, "call", rpc)]:
            p = patch.object(obj, key, side_effect=fn)
            p.start()
            self.addCleanup(p.stop)
        self.cfg = {"group": bridge.JOINED, "owner_dm": True}
        p = patch.object(bridge, "config", return_value=self.cfg)
        p.start()
        self.addCleanup(p.stop)
        p = patch.object(windows, "choose", return_value=None)
        p.start()
        self.addCleanup(p.stop)

    def test_bind_window_replenishes_without_codex_fallback(self):
        windows.schema(self.db)
        with self.db:
            self.db.execute("INSERT INTO rooms VALUES ('marker','group/room',0,NULL,'任务')")
        session = str(uuid.uuid4())
        with patch.object(windows.hotpool, "replenish_async") as replenish:
            self.assertEqual(windows.bind_window(self.db, "marker", session, self.path), session)
        self.assertEqual(self.db.execute("SELECT session FROM rooms WHERE marker='marker'").fetchone(), (session,))
        replenish.assert_called_once_with(self.path, allow_codex_fallback=False)

    def receive(self, num, stamp, **kw):
        event = dict(EVENT, create_time=str(stamp), message_id="om_test" + str(num))
        event.update(kw)
        with patch("bridge.time.time_ns", return_value=stamp * 1000000):
            self.assertTrue(bridge.record_live(self.db, event, bridge.JOINED, stamp - 1000, True))
            self.assertFalse(bridge.record_live(self.db, event, bridge.JOINED, stamp - 1000, True))
        bridge.deliver(self.db, self.cfg)
        return self.db.execute(
            "SELECT ticket,marker,method,session FROM routes JOIN rooms USING(marker) JOIN inbox USING(ticket) WHERE mid=?",
            (event["message_id"],),
        ).fetchone()

    def test_days_validation_private_and_restart(self):
        cut = 1796241600000  # 2026-12-03 04:00 CST
        self.assertNotEqual(windows.day(cut - 1), windows.day(cut))
        a = self.receive(1, cut - 1000)
        self.db.close()
        self.db = sqlite3.connect(self.path)
        with patch("windows.choose", side_effect=AssertionError("each top-level mention activates its own topic")):
            b = self.receive(2, cut)
            self.assertNotEqual(a[3], b[3])
            self.assertNotEqual(self.receive(3, cut + 1)[3], b[3])
        c = self.receive(4, cut + 2, chat_id="oc_second")
        with patch("windows.choose", return_value=c[3]):
            self.assertNotIn(self.receive(5, cut + 3)[3], [a[3], b[3], c[3]])
        with patch("windows.choose", side_effect=AssertionError):
            d = self.receive(6, cut + 4, content="请开个新窗口，处理同一件事")
            self.assertNotIn(d[3], [a[3], b[3], c[3]])
            dm = self.receive(7, cut + 5, chat_type="p2p", mentions=[], chat_id="oc_dm")
            self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (dm[0],))
        with patch("windows.choose", return_value=dm[3]) as selector:
            resumed = self.receive(8, cut + 6, chat_type="p2p", mentions=[], chat_id="oc_dm")
            self.assertEqual(resumed[2:], ("model", dm[3]))
            selector.assert_called_once()
        with patch.dict(os.environ, {"ORCA_AGENT_SESSION_ID": c[3]}), self.assertRaises(ValueError):
            bridge.act(self.db, d[0], False)
        with patch.dict(os.environ, {"ORCA_AGENT_SESSION_ID": d[3]}), contextlib.redirect_stdout(io.StringIO()) as out:
            bridge.act(self.db, d[0], False)
        self.assertEqual(json.loads(out.getvalue())["recent"], [])

    def routed(self, ticket, stamp, *, content="事项", chat_type="p2p", chat_id="oc_dm", **fields):
        event = dict(
            EVENT,
            chat_type=chat_type,
            chat_id=chat_id,
            content=content,
            create_time=str(stamp),
            message_id="om_" + ticket,
        )
        event.update(fields)
        with self.db:
            self.db.execute("INSERT INTO inbox VALUES (?,?,?,'done')", (ticket, event["message_id"], json.dumps(event)))
        marker = windows.route(self.db, ticket, event, owner_id=bridge.OWNER)
        session = windows.materialize(self.db, marker)
        method = self.db.execute("SELECT method FROM routes WHERE ticket=?", (ticket,)).fetchone()[0]
        return marker, session, method

    def test_dm_selector_can_open_or_resume_and_titles_are_readable(self):
        stamp = 1796241600000
        first, session, _ = self.routed("first", stamp, content="\n  @Pika  Google Drive 同步")
        self.assertEqual(self.labels[session], "飞书私聊 · Google Drive 同步")
        with patch("windows.choose", side_effect=["NEW", session]) as selector:
            new, new_session, method = self.routed("new", stamp + 1, content="@_user_1  Lark Brain 打包")
            self.assertEqual(method, "model")
            self.assertNotEqual(new, first)
            self.assertEqual(self.labels[new_session], "飞书私聊 · Lark Brain 打包")
            follow = self.routed("follow", stamp + 2, content="再同步一次")
            self.assertEqual(follow, (first, session, "model"))
        self.assertEqual([item["id"] for item in selector.call_args.args[1]], [new_session, session])
        self.assertEqual(windows.ticket_marker(self.db, "follow"), first)
        self.assertIsNone(windows.ticket_marker(self.db, "missing"))
        self.assertEqual(
            windows.list_room_windows(self.db, "p2p/oc_dm"),
            [
                {
                    "marker": first,
                    "session": session,
                    "title": "飞书私聊 · Google Drive 同步",
                    "last_created": stamp + 2,
                    "brief": "再同步一次",
                },
                {
                    "marker": new,
                    "session": new_session,
                    "title": "飞书私聊 · Lark Brain 打包",
                    "last_created": stamp + 1,
                    "brief": "@_user_1 Lark Brain 打包",
                },
            ],
        )

    def test_dm_anchor_uses_messages_and_optional_tables_across_days(self):
        cut = 1796241600000
        first, session, _ = self.routed("source", cut - 1000)
        with patch("windows.choose", return_value="NEW"):
            self.routed("newer", cut - 500)
        with patch("windows.choose") as selector:
            self.assertEqual(self.routed("message_reply", cut, reply_to="om_source"), (first, session, "reply-anchor"))
            for offset, (table, column) in enumerate(
                (("progress_posts", "mid"), ("progress_cards", "card"), ("choices", "card")), 1
            ):
                ref = "om_" + table
                with self.db:
                    self.db.execute(f"CREATE TABLE {table}(ticket TEXT, {column} TEXT)")
                    self.db.execute(f"INSERT INTO {table} VALUES ('source',?)", (ref,))
                self.assertEqual(self.routed(table, cut + offset, root_id=ref), (first, session, "reply-anchor"))
            marker, _, method = self.routed("explicit", cut + 4, content="另开窗口", reply_to="om_source")
            self.assertEqual(method, "explicit-new")
            self.assertNotEqual(marker, first)
        selector.assert_not_called()

    def test_group_anchor_keeps_scope_and_respects_private_sessions(self):
        cut = 1796241600000
        origin, session, _ = self.routed("source", cut - 1000, chat_type="group")
        with patch("windows.choose") as selector:
            self.assertEqual(
                self.routed("follow", cut, chat_type="group", reply_to="om_source"), (origin, session, "reply-anchor")
            )
        selector.assert_not_called()
        with self.db:
            self.db.execute("INSERT INTO private_sessions VALUES (?)", (session,))
        for ticket, chat in (("private", "oc_dm"), ("other_room", "oc_elsewhere")):
            marker, _, method = self.routed(ticket, cut + 1, chat_type="group", chat_id=chat, reply_to="om_source")
            self.assertNotEqual(marker, origin)
            self.assertNotEqual(method, "reply-anchor")

    def test_dm_selector_failure_reuses_same_workday_and_hot_chat_window(self):
        cut = 1796241600000
        first, _, _ = self.routed("first", cut - 1000)
        with patch("windows.choose", return_value="NEW"):
            newest, session, _ = self.routed("newest", cut - 500)
        with patch(
            "windows.choose", side_effect=[None, RuntimeError("unavailable"), RuntimeError("unavailable")]
        ) as selector:
            self.assertEqual(self.routed("same_day", cut - 1), (newest, session, "fallback"))
            # Crossing 04:00 within 30 minutes protects the active hot chat window.
            self.assertEqual(self.routed("hot_cross", cut, content="继续"), (newest, session, "fallback"))
            # Crossing 04:00 on a later day with no activity in the last 30 minutes opens a new window.
            new, _, method = self.routed("next_day", cut + 86_400_000, content=" @Pika  ")
            self.assertEqual(method, "fallback")
            self.assertNotIn(new, [first, newest])
        self.assertEqual(selector.call_count, 3)
        self.assertEqual(windows.list_room_windows(self.db, "p2p/oc_dm", limit=1)[0]["title"], "飞书私聊")

    def test_dm_selector_gets_only_eight_recent_candidates(self):
        stamp = 1796241600000
        sessions = []
        for index in range(10):
            _, session, _ = self.routed(f"open_{index}", stamp + index, content="另开窗口")
            sessions.append(session)
        with patch("windows.choose", return_value=sessions[-2]) as selector:
            self.assertEqual(self.routed("pick", stamp + 10)[1], sessions[-2])
        self.assertEqual([option["id"] for option in selector.call_args.args[1]], sessions[-8:][::-1])

    def test_target_window_bypasses_template_and_replays_saved_options(self):
        stamp = 1796241600000
        marker, session = "target", str(uuid.uuid4())
        windows.schema(self.db)
        with self.db:
            self.db.execute("INSERT INTO rooms VALUES (?,?,?,NULL,?)", (marker, "p2p/oc_dm", stamp, "模型切换"))
        with (
            patch.object(windows, "quick_window_available") as quick,
            patch.object(windows.hotpool, "acquire") as warm,
            patch.object(
                windows.orca_runtime,
                "call",
                side_effect=[
                    RuntimeError("receipt missing"),
                    {"outcome": {"kind": "structured", "sessionId": session}},
                ],
            ) as rpc,
        ):
            with self.assertRaisesRegex(RuntimeError, "receipt missing"):
                windows.materialize(self.db, marker, agent="antigravity", model="gemini-4-neon", effort="high")
            self.assertEqual(windows.materialize(self.db, marker), session)
        quick.assert_not_called()
        warm.assert_not_called()
        self.assertEqual(rpc.call_args_list[0], rpc.call_args_list[1])
        params = rpc.call_args.args[1]
        self.assertEqual(params["agent"], "antigravity")
        self.assertEqual(params["sessionOptions"], {"model": "gemini-4-neon", "effort": "high"})
        self.assertEqual(self.labels[session], "飞书私聊 · 模型切换")

    def test_top_level_activation_and_followups_share_window_until_private_lock(self):
        stamp = 1796241600000
        with (
            patch("windows.choose", side_effect=AssertionError("topic must not invoke the selector")),
            patch.object(bridge, "acknowledge"),
            patch.object(bridge, "verify_identity"),
            patch.object(bridge.progress, "request", return_value={"message_id": "om_private"}),
        ):
            first = self.receive(1, stamp, content="@Pika 查论文")
            second = self.receive(2, stamp + 1, root_id="om_test1", mentions=[], content="北京几点了？")
            self.assertEqual(second[1:], first[1:])
            self.assertNotEqual(first[0], second[0])
            with (
                patch.dict(os.environ, {"ORCA_AGENT_SESSION_ID": first[3]}),
                patch("sys.stdin", io.StringIO("私密资料")),
            ):
                bridge.act(self.db, first[0], True, private=True)
                bridge.act(self.db, first[0], True, destination="owner-reply")
            follow = self.receive(
                3, stamp + 2, root_id="om_test1", sender_id=bridge.DELEGATE, mentions=[], content="请查一下进展？"
            )
        self.assertEqual(follow[3], first[3])
        self.assertTrue(windows.is_private_ticket(self.db, first[0]))
        self.assertEqual(self.db.execute("SELECT session FROM private_sessions").fetchall(), [])

    def test_explicit_new(self):
        for s in (
            "@Pika 请开一个新窗口，继续验收",
            "这次另开一个窗口",
            "新开一窗",
            "另起一个话题",
            "请开新",
            "新开",
            "新话题",
            "这是个新的对话",
            "新话题，帮我看下别的",
        ):
            self.assertTrue(windows.explicit_new(s), s)
        for s in ("不要另开一个窗口", "不用开新窗口", "你说的“开新窗口”是什么意思", "新话题怎么样？"):
            self.assertFalse(windows.explicit_new(s), s)

    def test_dm_same_topic_reuses_window_and_totem_while_explicit_new_isolates(self):
        from emoji_totems import TotemStore

        stamp = 1796241600000
        store = TotemStore(Path(self.temp.name) / "totems.sqlite")
        with patch.object(bridge, "PRIVATE", Path(self.temp.name)):
            first, session, _ = self.routed("dm1", stamp, content="在 feishu-bridge 修复进度卡误报")
            first_totem = store.assign(first)
            bridge.release_task_totem(self.db, "dm1")
            with patch("windows.choose", return_value=session):
                follow, follow_session, method = self.routed("dm2", stamp + 1000, content="顺便把私聊窗口复用也改一下")
            self.assertEqual((follow, follow_session, method), (first, session, "model"))
            self.assertEqual(store.assign(follow), first_totem)
            for idx, phrase in enumerate(("新开", "新话题", "这是个新的对话"), 3):
                with patch("windows.choose", side_effect=AssertionError("explicit new must not call selector")):
                    opened, new_session, new_method = self.routed(f"dm{idx}", stamp + idx * 1000, content=phrase)
                self.assertEqual(new_method, "explicit-new")
                self.assertNotEqual(opened, first)
                self.assertNotEqual(new_session, session)
                self.assertNotEqual(store.assign(opened), first_totem)

    def test_group_topic_has_one_current_window_across_senders_and_days(self):
        cut = 1796241600000
        with (
            patch("windows.choose", side_effect=AssertionError("topic must not invoke the selector")),
            patch.object(bridge.triage, "classify", return_value={"decision": "reply"}),
            patch.object(bridge, "acknowledge"),
        ):
            first = self.receive(1, cut - 1, root_id="om_topic", thread_id="omt_topic")
            self.assertIsNotNone(first)
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (first[0],))
            member = self.receive(
                2, cut + 5, sender_id="ou_member", mentions=[], thread_id="omt_topic", content="请开个新窗口"
            )
            self.assertEqual(member[1:], first[1:])
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (member[0],))
            delegate = self.receive(3, cut + 6, sender_id=bridge.DELEGATE, mentions=[], root_id="om_topic")
            self.assertEqual(delegate[1:], first[1:])
            second = self.receive(4, cut + 4, root_id="om_topic", content="请开个新窗口")
            self.assertEqual(second[2], "explicit-new")
            self.assertNotEqual(second[3], first[3])
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket IN (?,?)", (delegate[0], second[0]))
            follow = self.receive(5, cut + 7, sender_id="ou_member", mentions=[], root_id="om_topic")
            self.assertEqual((follow[1], follow[3]), (second[1], second[3]))
            self.assertEqual(self.db.execute("SELECT count(*) FROM rooms").fetchone(), (2,))

    def test_pending_quick_launch_resumes_same_run(self):
        mark = "sample"
        session = str(uuid.uuid4())
        run = str(uuid.uuid4())
        windows.schema(self.db)
        self.db.execute("INSERT INTO rooms VALUES (?,?,?,NULL,?)", (mark, "p2p/example", 1796241601000, "test"))
        self.db.commit()

        def quick_cli(*args):
            if args[:2] == ("bot", "chats"):
                return {"chats": [{"id": s} for s in self.chats]}
            if args[:2] == ("automations", "run"):
                return {"runId": run}
            if args[:2] == ("automations", "runs"):
                return {"runs": [{"id": run, "chatSessionId": session, "trigger": "manual", "status": "completed"}]}
            if args[:2] == ("chat", "rename"):
                return {}
            self.fail(args)

        with (
            patch.object(windows, "quick_window_available", return_value=True),
            patch.object(windows, "cli", side_effect=quick_cli) as cli,
        ):
            with self.assertRaises(RuntimeError):
                windows.materialize(self.db, mark)
            self.chats[session] = "NO_REPLY"
            expiry = self.db.execute("SELECT lease_until FROM window_launch_leases WHERE marker=?", (mark,)).fetchone()[
                0
            ]
            with patch.object(windows.time, "time_ns", return_value=expiry):
                self.assertEqual(windows.materialize(self.db, mark), session)
            self.assertEqual(
                self.db.execute("SELECT uncertain FROM window_launch_leases WHERE marker=?", (mark,)).fetchone(), (0,)
            )
            self.assertEqual(sum(c.args[:2] == ("automations", "run") for c in cli.call_args_list), 1)

    def test_expired_quick_launch_releases_room_but_preserves_original_and_joined_requests(self):
        room, stamp = "p2p/" + bridge.OWNER_DM_CHAT, 1796241600000
        start = stamp * 1_000_000
        expiry = start + windows.QUICK_LAUNCH_LEASE_SECONDS * 1_000_000_000
        regular_cli = windows.cli.side_effect

        def crash_cli(*args):
            if args[:2] == ("automations", "run"):
                raise SystemExit("process lost the launch receipt")
            return regular_cli(*args)

        def open_window(db, marker):
            return windows.open_window_for_target(db, room=room, title="新话题", stamp=stamp, marker=marker)

        with (
            patch.object(windows.time, "time_ns", return_value=start) as clock,
            patch.object(windows, "quick_window_available", return_value=True) as quick,
            patch.object(windows, "cli", side_effect=crash_cli) as cli,
        ):
            with self.assertRaises(SystemExit):
                open_window(self.db, "original")
            with contextlib.closing(sqlite3.connect(self.path)) as recovered:
                self.assertEqual(
                    recovered.execute(
                        "SELECT lease_until,uncertain FROM window_launch_leases WHERE marker='original'"
                    ).fetchone(),
                    (expiry, 0),
                )
                clock.return_value = expiry - 1
                with self.assertRaisesRegex(RuntimeError, "receipt missing"):
                    open_window(recovered, "joined")
                self.assertEqual(
                    recovered.execute(
                        "SELECT marker FROM room_launch_requests WHERE request_marker='joined'"
                    ).fetchone(),
                    ("original",),
                )

                clock.return_value = expiry
                quick.return_value = False
                event = dict(
                    EVENT,
                    chat_type="p2p",
                    chat_id=bridge.OWNER_DM_CHAT,
                    sender_id=bridge.OWNER,
                    content="/new",
                    create_time=str(stamp),
                    mentions=[],
                )
                with patch.object(bridge, "notice") as notice, patch.object(bridge, "complete_shortcut") as complete:
                    self.assertTrue(bridge.serve_shortcut(recovered, "independent", event))
                notice.assert_called_once()
                complete.assert_called_once()
                fresh_marker = bridge.progress.digest("control-new:independent")[:24]
                (fresh_session,) = recovered.execute(
                    "SELECT session FROM rooms WHERE marker=?", (fresh_marker,)
                ).fetchone()
                self.assertEqual(
                    open_window(recovered, fresh_marker), {"marker": fresh_marker, "session": fresh_session}
                )
                for marker in ("original", "joined"):
                    with self.subTest(marker=marker), self.assertRaises(windows.WindowLaunchUncertain):
                        open_window(recovered, marker)
                self.assertEqual(
                    recovered.execute("SELECT uncertain FROM window_launch_leases WHERE marker='original'").fetchone(),
                    (1,),
                )
                self.assertEqual(
                    recovered.execute("SELECT run FROM quick_launches WHERE marker='original'").fetchone(), (None,)
                )
            self.assertEqual(sum(call.args[:2] == ("automations", "run") for call in cli.call_args_list), 1)
            self.assertEqual(list(self.chats), [fresh_session])

    def test_legacy_unfinished_room_reservation_expires_before_any_launch(self):
        room, stamp = "p2p/oc_dm", 1796241600000
        windows.schema(self.db)
        with self.db:
            self.db.execute("""CREATE TABLE room_launch_intents(
                room TEXT PRIMARY KEY, marker TEXT NOT NULL, finished_at INTEGER)""")
            self.db.execute("INSERT INTO room_launch_intents VALUES (?, 'legacy', NULL)", (room,))
            self.db.execute("INSERT INTO rooms VALUES ('legacy', ?, ?, NULL, '新话题')", (room, stamp))
        opened = windows.open_window_for_target(self.db, room=room, title="新话题", stamp=stamp, marker="fresh")
        self.assertEqual(opened["marker"], "fresh")
        with self.assertRaises(windows.WindowLaunchUncertain):
            windows.open_window_for_target(self.db, room=room, title="新话题", stamp=stamp, marker="legacy")
        self.assertEqual(list(self.chats), [opened["session"]])

    def test_failed_initializer_falls_back_once(self):
        mark, run, session = "sample", str(uuid.uuid4()), str(uuid.uuid4())
        windows.schema(self.db)
        self.db.execute("INSERT INTO rooms VALUES (?,?,?,NULL,?)", (mark, "group/test", 1796241601000, "test"))
        self.db.commit()

        def cli(*args):
            if args[:2] == ("bot", "chats"):
                return {"chats": []}
            if args[:2] == ("automations", "run"):
                return {"runId": run}
            if args[:2] == ("automations", "runs"):
                return {"runs": [{"id": run, "trigger": "manual", "status": "failed"}]}
            if args[:2] == ("worktree", "show"):
                return WORKSPACE
            if args[:2] == ("chat", "rename"):
                return {}
            self.fail(args)

        def rpc(method, params):
            self.assertEqual(method, "agent.launchReplay")
            self.assertEqual(params["agent"], "antigravity")
            self.assertEqual(params["target"], {"kind": "existing", "worktree": "folder:pika-test"})
            self.assertEqual(params["sessionOptions"], {"model": "gemini-4-hydrogen", "effort": "medium"})
            self.assertEqual(
                params["operationId"],
                self.db.execute("SELECT operation FROM fallback_launches WHERE marker=?", (mark,)).fetchone()[0],
            )
            return {"outcome": {"kind": "structured", "sessionId": session}}

        with (
            patch.object(windows, "quick_window_available", return_value=True),
            patch.object(windows, "cli", side_effect=cli),
            patch.object(windows.orca_runtime, "call", side_effect=rpc) as calls,
        ):
            self.assertEqual(windows.materialize(self.db, mark), session)
            self.assertEqual(windows.materialize(self.db, mark), session)
            calls.assert_called_once()

    def test_antigravity_launch_failure_falls_back_to_codex(self):
        mark, session = "agfail", str(uuid.uuid4())
        windows.schema(self.db)
        self.db.execute("INSERT INTO rooms VALUES (?,?,?,NULL,?)", (mark, "group/test", 1796241601000, "test"))
        self.db.commit()
        seen = []

        def rpc(method, params):
            self.assertEqual(method, "agent.launchReplay")
            seen.append((params["agent"], params["operationId"], params["sessionOptions"]))
            if params["agent"] == "antigravity":
                raise RuntimeError("agent.launchReplay: antigravity_unavailable")
            return {"outcome": {"kind": "structured", "sessionId": session}}

        with (
            patch.object(windows, "quick_window_available", return_value=False),
            patch.object(windows.orca_runtime, "call", side_effect=rpc),
        ):
            self.assertEqual(windows.materialize(self.db, mark), session)
        op = self.db.execute("SELECT operation FROM fallback_launches WHERE marker=?", (mark,)).fetchone()[0]
        self.assertEqual(seen[0], ("antigravity", op, {"model": "gemini-4-hydrogen", "effort": "medium"}))
        self.assertEqual(seen[1][0], "codex")
        self.assertRegex(seen[1][1], r"^\d{13,}-[0-9a-f]{32}$")
        self.assertNotEqual(seen[1][1], op)
        self.assertEqual(seen[1][2], {"model": windows.FALLBACK_MODEL, "effort": "medium"})

    def test_quick_template_requires_antigravity_hydrogen_medium_without_fast(self):
        options = {"effort": "medium"}
        launch = {"model": "gemini-4-hydrogen", "options": options}
        setup = {"agent": "antigravity", "launch": launch}
        spec = {
            "enabled": False,
            "prompt": windows.INIT_PROMPT,
            "bot": {"botId": windows.PIKA_ID, "runsIn": "new", "resultsTo": "none", "agentSetup": setup},
        }
        with patch.object(windows, "cli", return_value={"automation": spec}):
            for prompt in (windows.INIT_PROMPT, windows.LEGACY_INIT_PROMPT):
                with self.subTest(prompt=prompt):
                    spec["prompt"] = prompt
                    self.assertTrue(windows.quick_window_available())
            options["serviceTier"] = "priority"
            self.assertFalse(windows.quick_window_available())
            del options["serviceTier"]
            options["fastMode"] = True
            self.assertFalse(windows.quick_window_available())
            del options["fastMode"]
            options["effort"] = "high"
            self.assertFalse(windows.quick_window_available())
            options["effort"] = "medium"
            setup["agent"] = "codex"
            self.assertFalse(windows.quick_window_available())

    def test_existing_fallback_intent_replays_the_original_effort(self):
        mark = "legacy"
        session = str(uuid.uuid4())
        windows.schema(self.db)
        self.db.execute("INSERT INTO rooms VALUES (?,?,?,NULL,?)", (mark, "group/test", 1796241601000, "test"))
        self.db.execute("CREATE TABLE launches(marker TEXT PRIMARY KEY)")
        self.db.execute("INSERT INTO launches VALUES (?)", (mark,))
        self.db.execute("CREATE TABLE fallback_launches(marker TEXT PRIMARY KEY,operation TEXT NOT NULL)")
        operation = windows.orca_runtime.operation_id()
        self.db.execute("INSERT INTO fallback_launches VALUES (?,?)", (mark, operation))
        self.db.commit()
        with patch.object(
            windows.orca_runtime,
            "call",
            return_value={
                "outcome": {"kind": "structured", "sessionId": session},
            },
        ) as rpc:
            self.assertEqual(windows.materialize(self.db, mark), session)
        args = rpc.call_args.args[1]
        self.assertEqual(args["operationId"], operation)
        self.assertEqual(args["sessionOptions"]["effort"], "low")

    def test_inherited_effort_waits_for_idle_before_delivery(self):
        stamp = 1796241601000
        old = self.receive(1, stamp, chat_type="p2p", chat_id="oc_dm", mentions=[])
        self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (old[0],))
        options = {
            "current": {
                "model": windows.QUICK_MODEL,
                "effort": "low",
                "defaulted": ["effort"],
                "acceptedInputSources": {},
            }
        }
        busy = {"page": {"working": True, "fence": 2}}
        idle = {"page": {"working": False, "queuedMessages": [], "actionablePromptIds": [], "fence": 3}}
        with (
            patch.object(windows.orca_runtime, "call", side_effect=[options, busy, options, idle, options]),
            patch.object(windows.orca_runtime, "set_option") as migrate,
        ):
            follow = self.receive(2, stamp + 1, chat_type="p2p", chat_id="oc_dm", mentions=[])
            self.assertEqual(old[3], follow[3])
            self.assertEqual(self.sent, [old[3]])
            migrate.assert_not_called()
            bridge.deliver(self.db, self.cfg)
            self.assertEqual(self.sent, [old[3], old[3]])
            migrate.assert_called_once_with(old[3], "effort", "medium", fence=3)

    def test_effort_override_wins_over_inherited_snapshot(self):
        bridge.choices.schema(self.db)
        current = {"model": "gemini-4-hydrogen", "effort": "low", "defaulted": ["effort"], "acceptedInputSources": {}}
        inherited = {"current": current}
        saved = {"current": dict(current, defaulted=[], acceptedInputSources={"effort": "saved"})}
        idle = {"page": {"working": False, "fence": 3}}
        with (
            patch.object(windows.orca_runtime, "call", side_effect=[inherited, idle, saved, saved]),
            patch.object(windows.orca_runtime, "set_option") as migrate,
        ):
            bridge.hand_to_chat(self.db, "first", "session", "first prompt")
            bridge.hand_to_chat(self.db, "second", "session", "second prompt")
            self.assertEqual(self.sent, ["session", "session"])
            self.assertEqual(self.chats["session"], "飞书收件 second/0。second prompt")
            migrate.assert_not_called()

    def test_legacy_codex_window_is_preserved_without_modifying_options(self):
        stamp = 1796241601000
        old = self.receive(1, stamp, chat_type="p2p", chat_id="oc_dm", mentions=[])
        self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (old[0],))
        options = {"current": {"model": "group/6.2-sol-flash-fallback", "effort": "high", "serviceTier": "priority"}}
        with (
            patch.object(windows.orca_runtime, "call", return_value=options),
            patch.object(windows.orca_runtime, "set_option") as migrate,
        ):
            follow = self.receive(2, stamp + 1, chat_type="p2p", chat_id="oc_dm", mentions=[])
            self.assertEqual(old[3], follow[3])
            self.assertEqual(self.sent, [old[3], old[3]])
            migrate.assert_not_called()

    def test_simultaneous_first_messages(self):
        from concurrent.futures import ThreadPoolExecutor
        import threading

        barrier = threading.Barrier(2)
        stamp = 1796241602000

        def insert(n):
            with contextlib.closing(sqlite3.connect(self.path)) as db:
                event = dict(EVENT, create_time=str(stamp), message_id="om_concurrent" + str(n))
                barrier.wait()
                return bridge.record_live(db, event, bridge.JOINED, stamp - 1000)

        with patch("bridge.time.time_ns", return_value=stamp * 1000000), ThreadPoolExecutor(2) as pool:
            self.assertEqual(list(pool.map(insert, [1, 2])), [True, True])
        with patch("windows.choose", side_effect=lambda _, opts, *args: opts[0]["id"]):
            bridge.deliver(self.db, self.cfg)
        self.assertEqual(len(self.sent), 2)
        self.assertEqual(len(set(self.sent)), 2)
        self.assertEqual(len(self.chats), 2)

    def test_reconcile_after_lost_receipts(self):
        a = self.receive(1, 1796241601000)
        # Simulate crash after Orca accepted each external operation.
        for reply in ("待命（等待飞书投递）", "就绪"):
            with self.subTest(reply=reply):
                self.chats[a[3]] = f"飞书窗口 {windows.day(1796241601000)} · {a[1]}。仅回复「{reply}」。"
                with self.db:
                    self.db.execute("UPDATE rooms SET session=NULL")
                self.assertEqual(windows.materialize(self.db, a[1]), a[3])
        self.chats[a[3]] = "飞书收件 " + a[0] + "/0。已接收"
        with self.db:
            self.db.execute("UPDATE inbox SET state='queued'")
        bridge.deliver(self.db, self.cfg)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(len(self.chats), 1)

    def test_sent_messages_anchor_routes_back_to_original_window(self):
        cut = 1796241600000
        origin, session, _ = self.routed("origin", cut - 1000)
        with self.db:
            self.db.execute("""CREATE TABLE IF NOT EXISTS sent_messages(
                message_id TEXT PRIMARY KEY,ticket TEXT,source_mid TEXT,destination TEXT,chat_id TEXT)""")
            self.db.execute(
                "INSERT INTO sent_messages VALUES (?,?,?,?,?)",
                ("om_pika_final_1", "origin", "om_origin", "reply", "oc_dm"),
            )
        with patch("windows.choose", side_effect=AssertionError("sent_messages anchor must bypass selector")):
            marker, routed_session, method = self.routed("followup", cut + 7_200_000, reply_to="om_pika_final_1")
        self.assertEqual((marker, routed_session, method), (origin, session, "reply-anchor"))

    def test_cross_0400_hot_chat_protects_against_model_new(self):
        cut = 1796241600000  # 04:00:00 Beijing
        origin, session, _ = self.routed("late_night", cut - 120_000)  # 03:58:00
        with patch("windows.choose", return_value="NEW"):
            marker, routed_session, method = self.routed("after_four", cut + 60_000)  # 04:01:00
        self.assertEqual((marker, routed_session, method), (origin, session, "hot-chat"))

    def test_stale_quick_launch_is_skipped_without_losing_replay_protection(self):
        cut = 1796241600000
        with self.db:
            windows.schema(self.db)
            self.db.execute("CREATE TABLE IF NOT EXISTS launches(marker TEXT PRIMARY KEY)")
            self.db.execute("CREATE TABLE IF NOT EXISTS quick_launches(marker TEXT PRIMARY KEY,run TEXT)")
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,NULL,?)", ("poison_marker", "p2p/oc_dm", cut - 300_000, "stuck")
            )
            self.db.execute(
                "INSERT INTO routes VALUES (?,?,?,?,?)",
                ("poison_ticket", "poison_marker", "first", cut - 300_000, "stuck"),
            )
            self.db.execute("INSERT INTO launches VALUES ('poison_marker')")
            self.db.execute("INSERT INTO quick_launches VALUES ('poison_marker', NULL)")
        marker, session, method = self.routed("fresh_ticket", cut)
        self.assertNotEqual(marker, "poison_marker")
        self.assertTrue(session)
        with self.assertRaises(windows.WindowLaunchUncertain):
            windows.materialize(self.db, "poison_marker")
        self.assertEqual(
            self.db.execute("SELECT uncertain FROM window_launch_leases WHERE marker='poison_marker'").fetchone(), (1,)
        )

    def test_mark_private_ticket_scope_keeps_group_session_usable(self):
        cut = 1796241600000
        origin, session, _ = self.routed("pub1", cut, chat_type="group", chat_id="oc_g1")
        with self.db:
            windows.mark_private(self.db, "pub1", scope="ticket")
        self.assertTrue(windows.is_private_ticket(self.db, "pub1"))
        self.assertEqual(self.db.execute("SELECT session FROM private_sessions").fetchall(), [])
        with patch("windows.choose", return_value=session):
            marker2, session2, _ = self.routed("pub2", cut + 1000, chat_type="group", chat_id="oc_g1")
        self.assertEqual((marker2, session2), (origin, session))

    def test_extract_context_usage_supports_estimate_and_report_shapes(self):
        estimate_page = {
            "latestTurn": {
                "itemId": "turn-1",
                "turn": {
                    "turnId": "p1",
                    "contextUsage": {
                        "window": {"tokens": 1048576},
                        "used": {
                            "kind": "estimate",
                            "usage": {
                                "inputTokens": 120000,
                                "cacheReadInputTokens": 45000,
                                "cacheCreationInputTokens": 20000,
                                "outputTokens": 0,
                            },
                        },
                    },
                },
            }
        }
        self.assertEqual(
            windows.extract_context_usage(estimate_page),
            {"used_tokens": 185000, "window_tokens": 1048576, "output_tokens": 0, "turn_key": "turn-1/p1"},
        )
        report_page = {
            "latestTurn": {
                "itemId": "turn-2",
                "turn": {
                    "turnId": "p2",
                    "contextUsage": {
                        "used": {"kind": "report", "usedTokens": 190000, "windowTokens": 250000},
                    },
                },
            }
        }
        self.assertEqual(
            windows.extract_context_usage(report_page),
            {"used_tokens": 190000, "window_tokens": 250000, "output_tokens": None, "turn_key": "turn-2/p2"},
        )
        self.assertEqual(
            windows.extract_context_usage({}),
            {"used_tokens": None, "window_tokens": None, "output_tokens": None, "turn_key": ""},
        )

    def test_needs_compaction_thresholds_and_env_overrides(self):
        self.assertFalse(windows.needs_compaction({"used_tokens": 179999, "window_tokens": 1048576}))
        self.assertTrue(windows.needs_compaction({"used_tokens": 180000, "window_tokens": 1048576}))
        self.assertFalse(windows.needs_compaction({"used_tokens": 139999, "window_tokens": 200000}))
        self.assertTrue(windows.needs_compaction({"used_tokens": 140000, "window_tokens": 200000}))
        with patch.dict(os.environ, {"PIKA_COMPACT_TOKEN_THRESHOLD": "100000", "PIKA_COMPACT_WINDOW_RATIO": "0.5"}):
            self.assertTrue(windows.needs_compaction({"used_tokens": 100000, "window_tokens": 1000000}))
            self.assertTrue(windows.needs_compaction({"used_tokens": 50000, "window_tokens": 100000}))
        with patch.dict(os.environ, {"PIKA_AUTO_COMPACT": "0"}):
            res = windows.maybe_compact_session(
                "sess-disabled",
                history={
                    "working": False,
                    "latestTurn": {
                        "itemId": "t1",
                        "turn": {
                            "contextUsage": {
                                "window": {"tokens": 200000},
                                "used": {"kind": "report", "usedTokens": 195000},
                            }
                        },
                    },
                },
            )
            self.assertEqual(res, {"action": "skipped", "reason": "disabled"})

    def test_reused_window_over_threshold_compacts_then_delivers_to_same_session(self):
        stamp = 1796241600000
        sent_messages = []

        def record_send(session, prompt, *args, **kwargs):
            sent_messages.append((session, prompt))
            self.chats[session] = prompt
            return {"orcaSessionId": session}

        with patch.object(windows, "send", side_effect=record_send):
            first = self.receive(1, stamp, chat_type="p2p", chat_id="oc_dm", mentions=[], content="初始任务")
            self.assertEqual(len(sent_messages), 1)
            session = first[3]
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (first[0],))

            history_pages = [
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
                                            "inputTokens": 150000,
                                            "cacheReadInputTokens": 40000,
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
                        "working": True,
                        "queuedMessages": [],
                        "actionablePromptIds": [],
                        "latestTurn": {"itemId": "t1", "turn": {"turnId": "p1", "state": "completed"}},
                    }
                },
                {
                    "page": {
                        "working": False,
                        "queuedMessages": [],
                        "actionablePromptIds": [],
                        "latestTurn": {
                            "itemId": "t-compact",
                            "turn": {
                                "turnId": "p-compact",
                                "userItemId": "u-compact",
                                "state": "completed",
                                "contextUsage": {
                                    "window": {"tokens": 1048576},
                                    "used": {
                                        "kind": "estimate",
                                        "usage": {
                                            "inputTokens": 28000,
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
                                "itemId": "u-compact",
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

            def rpc_with_high_usage(method, params, **kwargs):
                if method == "agentSession.options":
                    return {"current": {"model": "gemini-4-hydrogen", "effort": "medium"}}
                if method == "agentSession.history":
                    return history_pages.pop(0)
                self.fail(method)

            with (
                patch("windows.choose", return_value=session),
                patch.object(windows.orca_runtime, "call", side_effect=rpc_with_high_usage),
                patch.object(windows, "COMPACT_POLL_INTERVAL_SECONDS", 0.0),
            ):
                second = self.receive(
                    2, stamp + 1000, chat_type="p2p", chat_id="oc_dm", mentions=[], content="继续跟进"
                )

        self.assertEqual(second[3], session)
        self.assertEqual(len(sent_messages), 3)
        self.assertEqual(sent_messages[1], (session, "/compact"))
        self.assertEqual(sent_messages[2][0], session)
        self.assertIn(second[0], sent_messages[2][1])
        self.assertEqual(
            self.db.execute("SELECT outcome FROM session_compactions WHERE session=?", (session,)).fetchone(),
            ("compacted",),
        )

    def test_busy_and_already_compacted_windows_skip_compaction(self):
        high_cu = {"window": {"tokens": 1048576}, "used": {"kind": "report", "usedTokens": 210000}}
        busy_pages = [
            {"working": True, "latestTurn": {"itemId": "t1", "turn": {"contextUsage": high_cu}}},
            {
                "working": False,
                "queuedMessages": [{"messageId": "q1"}],
                "latestTurn": {"itemId": "t1", "turn": {"contextUsage": high_cu}},
            },
            {
                "working": False,
                "actionablePromptIds": ["p1"],
                "latestTurn": {"itemId": "t1", "turn": {"contextUsage": high_cu}},
            },
            {"working": False, "latestTurn": {"itemId": "t1", "turn": {"state": "running", "contextUsage": high_cu}}},
        ]
        for index, page in enumerate(busy_pages):
            with self.subTest(case=index):
                res = windows.maybe_compact_session(
                    "sess-busy", db=self.db, history=page, send_fn=lambda *a: self.fail("should not send")
                )
                self.assertEqual(res, {"action": "skipped", "reason": "busy"})
        already_compact = {
            "working": False,
            "queuedMessages": [],
            "actionablePromptIds": [],
            "latestTurn": {"itemId": "tc", "turn": {"userItemId": "uc", "state": "completed", "contextUsage": high_cu}},
            "items": [
                {
                    "itemId": "uc",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ],
        }
        res = windows.maybe_compact_session(
            "sess-already", db=self.db, history=already_compact, send_fn=lambda *a: self.fail("should not send")
        )
        self.assertEqual(res, {"action": "skipped", "reason": "already_compacted_turn"})

    def test_same_turn_and_cooldown_prevent_repeated_compaction(self):
        session = str(uuid.uuid4())
        high_cu = {"window": {"tokens": 1048576}, "used": {"kind": "report", "usedTokens": 195000}}
        turn1 = {
            "working": False,
            "queuedMessages": [],
            "actionablePromptIds": [],
            "latestTurn": {
                "itemId": "item-1",
                "turn": {"turnId": "turn-1", "state": "completed", "contextUsage": high_cu},
            },
            "items": [],
        }
        compact_done = {
            "working": False,
            "queuedMessages": [],
            "actionablePromptIds": [],
            "latestTurn": {
                "itemId": "item-c",
                "turn": {"turnId": "turn-c", "userItemId": "uc", "state": "completed", "contextUsage": high_cu},
            },
            "items": [
                {
                    "itemId": "uc",
                    "body": {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": "/compact"}]},
                }
            ],
        }
        turn2 = {
            "working": False,
            "queuedMessages": [],
            "actionablePromptIds": [],
            "latestTurn": {
                "itemId": "item-2",
                "turn": {"turnId": "turn-2", "state": "completed", "contextUsage": high_cu},
            },
            "items": [],
        }
        sends = []

        def fake_send(s, text):
            sends.append((s, text))
            return {"orcaSessionId": s}

        first = windows.maybe_compact_session(
            session,
            db=self.db,
            history=turn1,
            cooldown_seconds=300,
            poll_interval=0,
            read_history=lambda s: compact_done,
            send_fn=fake_send,
        )
        self.assertEqual(first["action"], "compacted")
        self.assertEqual(len(sends), 1)

        same_turn = windows.maybe_compact_session(
            session,
            db=self.db,
            history=turn1,
            cooldown_seconds=0,
            poll_interval=0,
            read_history=lambda s: compact_done,
            send_fn=fake_send,
        )
        self.assertEqual(same_turn["reason"], "same_turn_guard")
        self.assertEqual(len(sends), 1)

        within_cooldown = windows.maybe_compact_session(
            session,
            db=self.db,
            history=turn2,
            cooldown_seconds=300,
            poll_interval=0,
            read_history=lambda s: compact_done,
            send_fn=fake_send,
        )
        self.assertEqual(within_cooldown["reason"], "cooldown")
        self.assertEqual(len(sends), 1)

        forced = windows.compact_session(
            session,
            db=self.db,
            before_page=turn2,
            force=True,
            poll_interval=0,
            read_history=lambda s: compact_done,
            send_fn=fake_send,
        )
        self.assertEqual(forced["action"], "compacted")
        self.assertEqual(len(sends), 2)

    def test_compact_timeout_and_send_failure_degrade_safely(self):
        high_cu = {"window": {"tokens": 1048576}, "used": {"kind": "report", "usedTokens": 195000}}
        idle_high = {
            "working": False,
            "queuedMessages": [],
            "actionablePromptIds": [],
            "latestTurn": {
                "itemId": "item-1",
                "turn": {"turnId": "turn-1", "state": "completed", "contextUsage": high_cu},
            },
            "items": [],
        }
        still_working = {"working": True, "latestTurn": {"itemId": "item-c", "turn": {"state": "running"}}}

        now = 0.0

        def sleep(seconds):
            nonlocal now
            now += seconds

        clock = SimpleNamespace(monotonic=lambda: now, time=lambda: now, sleep=sleep)
        with contextlib.redirect_stderr(io.StringIO()), patch.object(windows, "time", clock):
            timed_out = windows.maybe_compact_session(
                "sess-timeout",
                db=self.db,
                history=idle_high,
                wait_timeout=0.02,
                poll_interval=0.005,
                read_history=lambda s: still_working,
                send_fn=lambda s, p: {"orcaSessionId": s},
            )
            failed_send = windows.maybe_compact_session(
                "sess-err",
                db=self.db,
                history=idle_high,
                send_fn=lambda s, p: (_ for _ in ()).throw(RuntimeError("send error")),
            )
            missing_history = windows.maybe_compact_session(
                "sess-missing",
                db=self.db,
                read_history=lambda s: (_ for _ in ()).throw(TimeoutError("rpc timeout")),
            )
        self.assertEqual(timed_out["action"], "timeout")
        self.assertEqual(failed_send["action"], "failed")
        self.assertEqual(failed_send["reason"], "send_error")
        self.assertEqual(missing_history, {"action": "skipped", "reason": "history_unavailable"})

    def test_refreshed_history_must_still_exceed_compaction_watermark(self):
        def history(tokens, turn_id):
            return {
                "working": False,
                "hasOlder": True,
                "latestTurn": {
                    "itemId": turn_id,
                    "turn": {
                        "userItemId": "user",
                        "contextUsage": {
                            "window": {"tokens": 1048576},
                            "used": {"kind": "report", "usedTokens": tokens},
                        },
                    },
                },
                "items": [],
            }

        result = windows.maybe_compact_session(
            "sess-refresh",
            history=history(195_000, "old"),
            read_history=lambda _: history(30_000, "fresh"),
            send_fn=lambda *args: self.fail("must not send /compact below the watermark"),
        )
        self.assertEqual(result["reason"], "below_threshold")
        self.assertEqual(result["used_tokens"], 30_000)
