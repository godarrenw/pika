"""Isolated database and Orca contract tests for Feishu's fast paths."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, call, patch
import uuid

import bridge
import choices
import conversation
import fastpath
import hotpool
import orca_runtime
import progress
import windows

NOW = 1796241601000
TICKET = "a" * 48
ROOM = "oc_group"
ROOT = "om_thread"
CARD = "om_card"
SENDER = "ou_requester"
SESSION = str(uuid.uuid4())


def user_item(item_id, text):
    return {"itemId": item_id, "body": {"kind": "message", "role": "user", "blocks": [{"kind": "text", "text": text}]}}


class DatabaseTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "bridge.sqlite"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)

    def connect(self):
        return closing(sqlite3.connect(self.path))


class HotPoolTest(DatabaseTest):
    def setUp(self):
        super().setUp()
        hotpool.schema(self.db)
        self.chats = [{"id": SESSION}]
        self.options = {"model": windows.QUICK_MODEL, "effort": windows.QUICK_EFFORT}
        self.page = {
            "working": False,
            "queuedMessages": [],
            "hasOlder": False,
            "items": [user_item("init", windows.INIT_PROMPT)],
        }
        self.launches = []
        self.cli = Mock(side_effect=self.orca_cli)
        self.runtime = Mock(side_effect=self.orca_runtime)

    def orca_cli(self, *args):
        if args[:2] == ("bot", "chats"):
            return {"chats": self.chats}
        if args[:2] == ("worktree", "show"):
            return {"botOwned": True, "worktree": {"id": "pika", "path": str(windows.HOME)}}
        if args[:2] == ("chat", "rename"):
            return {}
        self.fail(args)

    def orca_runtime(self, method, params):
        if method == "agent.launchReplay":
            self.launches.append(params)
            self.options = dict(params["sessionOptions"])
            return {"outcome": {"kind": "structured", "sessionId": SESSION}}
        if method == "agentSession.history":
            return {"page": self.page}
        if method == "agentSession.options":
            return {"current": self.options}
        self.fail(method)

    def ready(self, age=0):
        with self.db:
            self.db.execute(
                "INSERT INTO warm_windows VALUES (?,?,?,?,?,'ready')",
                (SESSION, windows.QUICK_AGENT, windows.QUICK_MODEL, windows.QUICK_EFFORT, int(time.time()) - age),
            )

    def acquire(self, db=None, label="新任务"):
        return hotpool.acquire(db or self.db, label, self.cli, runtime_fn=self.runtime)

    def replenish(self, **kwargs):
        return hotpool.replenish_one(self.db, cli_fn=self.cli, runtime_fn=self.runtime, **kwargs)

    def test_atomic_claim_is_committed_before_orca_validation(self):
        self.ready()
        validating = threading.Event()
        release = threading.Event()

        def cli(*args):
            if args[:2] == ("bot", "chats"):
                validating.set()
                self.assertTrue(release.wait(3))
            return self.orca_cli(*args)

        def claim():
            with self.connect() as db:
                return hotpool.acquire(db, "新任务", cli, runtime_fn=self.runtime)

        with ThreadPoolExecutor(max_workers=3) as workers:
            first = workers.submit(claim)
            try:
                self.assertTrue(validating.wait(3))
                contenders = [workers.submit(claim) for _ in range(2)]
                self.assertEqual([future.result(2) for future in contenders], [None, None])
            finally:
                release.set()
            self.assertEqual(first.result(2), SESSION)
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "claimed")

    def test_rename_and_claim_only_once(self):
        self.ready()
        self.assertEqual(self.acquire(), SESSION)
        self.cli.assert_called_with("chat", "rename", "--session", SESSION, "--name", "新任务")
        self.assertIsNone(self.acquire())

    def test_default_checks_use_socket_first_and_rename_to_topic_title(self):
        self.ready()
        windows.schema(self.db)
        with self.db:
            self.db.execute("INSERT INTO rooms VALUES ('marker','group/room',?,NULL,'讨论课程交付')", (NOW,))
        title = "飞书 · 讨论课程交付"
        operations = Mock()
        operations.rpc.side_effect = lambda method, params, timeout: self.orca_runtime(method, params)
        operations.cli.side_effect = lambda *args, timeout: self.orca_cli(*args)
        with (
            patch.object(windows, "pool_database", return_value=self.path),
            patch.object(hotpool, "replenish_async") as replenish,
            patch.object(hotpool.orca_runtime, "call", operations.rpc),
            patch.object(hotpool, "_local_cli", operations.cli),
        ):
            self.assertEqual(windows.materialize(self.db, "marker"), SESSION)
        self.assertEqual(self.db.execute("SELECT session FROM rooms").fetchone()[0], SESSION)
        replenish.assert_called_once_with(self.path, allow_codex_fallback=False)
        self.assertEqual(
            operations.mock_calls,
            [
                call.rpc("agentSession.options", {"sessionId": SESSION}, timeout=3.0),
                call.cli("bot", "chats", "--bot", "pika", "--all", timeout=5.0),
                call.rpc("agentSession.history", {"sessionId": SESSION, "direction": "tail", "limit": 5}, timeout=3.0),
                call.cli("chat", "rename", "--session", SESSION, "--name", title, timeout=5.0),
            ],
        )

    def test_empty_and_confirmed_invalid_windows_fall_back(self):
        self.assertIsNone(self.acquire())
        self.cli.assert_not_called()
        for chats, overrides, list_calls in (
            ([{"id": SESSION, "closed": True}], {}, 1),
            ([{"id": SESSION, "agent": "codex"}], {}, 1),
            ([], {}, 1),
            ([{"id": SESSION}], {"model": "wrong"}, 0),
            ([{"id": SESSION}], {"effort": "high"}, 0),
            ([{"id": SESSION}], {"serviceTier": "fast"}, 0),
        ):
            with self.subTest(chats=chats, overrides=overrides):
                self.db.execute("DELETE FROM warm_windows")
                self.ready()
                self.chats = chats
                self.options = {"model": windows.QUICK_MODEL, "effort": windows.QUICK_EFFORT, **overrides}
                self.cli.reset_mock()
                self.assertIsNone(self.acquire())
                self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "retired")
                self.assertEqual(self.cli.call_count, list_calls)

    def test_temporary_socket_list_and_rename_errors_release_claim(self):
        self.ready()
        self.runtime.side_effect = TimeoutError()
        self.assertIsNone(self.acquire())
        self.cli.assert_not_called()
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "ready")
        self.runtime.side_effect = self.orca_runtime

        self.cli.side_effect = subprocess.TimeoutExpired("orca", 5.0)
        self.assertIsNone(self.acquire())
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "ready")

        self.cli.side_effect = [{"chats": self.chats}, subprocess.TimeoutExpired("orca", 5.0)]
        self.assertIsNone(self.acquire())
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "ready")
        self.cli.side_effect = self.orca_cli
        self.assertEqual(self.acquire(), SESSION)

    def test_unresolved_runtime_identity_requires_confirmation_from_chat_list(self):
        self.ready()
        self.runtime.side_effect = RuntimeError("agentSession.options: agent_session_identity_required")
        self.assertIsNone(self.acquire())
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "ready")
        self.chats = []
        self.assertIsNone(self.acquire())
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "retired")

    def test_user_activity_excludes_a_warm_window(self):
        initial = self.page.copy()
        for changes in (
            {"working": True},
            {"queuedMessages": [{"text": "稍后跑测试"}]},
            {"items": [user_item("manual", "跑测试")], "hasOlder": True},
            {"items": initial["items"] + [user_item("manual", windows.INIT_PROMPT)]},
            {"latestTurn": {"turn": {"userItemId": "manual"}}},
        ):
            with self.subTest(changes=changes):
                self.db.execute("DELETE FROM warm_windows")
                self.ready()
                self.page = dict(initial, **changes)
                self.cli.reset_mock()
                self.assertIsNone(self.acquire())
                self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "retired")
                self.cli.assert_called_once_with("bot", "chats", "--bot", "pika", "--all")

    def test_both_init_prompts_allow_warm_window_acquisition(self):
        for prompt in (windows.INIT_PROMPT, windows.LEGACY_INIT_PROMPT):
            with self.subTest(prompt=prompt):
                self.db.execute("DELETE FROM warm_windows")
                self.ready()
                self.page["items"] = [user_item("init", prompt)]
                self.assertEqual(self.acquire(), SESSION)

    def test_inconclusive_or_timed_out_history_preserves_ready(self):
        initial = self.page.copy()
        for changes in ({"items": [], "hasOlder": True}, {"hasOlder": True}, {"working": None}):
            with self.subTest(changes=changes):
                self.db.execute("DELETE FROM warm_windows")
                self.db.execute("DELETE FROM warm_window_probes")
                self.ready()
                self.page = dict(initial, **changes)
                self.assertIsNone(self.acquire())
                self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "ready")
        self.page = initial
        self.runtime.side_effect = [{"current": self.options}, TimeoutError()]
        self.assertIsNone(self.acquire())
        self.assertEqual(self.db.execute("SELECT state FROM warm_windows").fetchone()[0], "ready")
        self.runtime.side_effect = self.orca_runtime
        self.assertEqual(self.acquire(), SESSION)

    def test_expired_window_and_claimed_preservation(self):
        self.ready(age=hotpool.MAX_AGE_SEC + 2)
        self.assertIsNone(self.acquire())
        self.assertEqual(hotpool.prune_stale(self.db), 1)
        with self.db:
            self.db.execute("UPDATE warm_windows SET state='claimed'")
        self.assertEqual(hotpool.prune_stale(self.db), 0)

    def test_native_initializer_and_pool_capacity(self):
        self.assertEqual(self.replenish(), SESSION)
        self.assertIsNone(self.replenish())
        self.assertEqual(len(self.launches), 1)
        (launch,) = self.launches
        self.assertEqual(launch["agent"], "antigravity")
        self.assertEqual(launch["sessionOptions"], {"model": "gemini-4-hydrogen", "effort": "medium"})
        self.assertEqual(launch["prompt"]["text"], windows.INIT_PROMPT)
        self.assertIn("待命（等待飞书投递）", launch["prompt"]["text"])
        self.assertEqual(self.acquire(), SESSION)

    def test_fallback_requires_opt_in(self):
        def maybe_launch(method, params):
            if method == "agent.launchReplay" and params["agent"] == "antigravity":
                raise RuntimeError("agent.launchReplay: unsupported_agent")
            return self.orca_runtime(method, params)

        self.runtime.side_effect = maybe_launch
        self.assertIsNone(self.replenish())
        self.assertEqual(self.launches, [])
        self.assertEqual(self.replenish(allow_codex_fallback=True), SESSION)
        self.assertEqual(self.launches[0]["agent"], "codex")
        self.assertEqual(self.launches[0]["sessionOptions"]["model"], windows.FALLBACK_MODEL)

    def test_uncertain_launch_replays_exact_request(self):
        self.runtime.side_effect = TimeoutError
        self.assertIsNone(self.replenish(allow_codex_fallback=True))
        previous = self.runtime.call_args.args
        self.runtime.side_effect = RuntimeError("agent.launchReplay: agent_session_operation_unknown")
        self.assertIsNone(self.replenish(allow_codex_fallback=True))
        self.runtime.side_effect = self.orca_runtime
        self.assertEqual(self.replenish(allow_codex_fallback=True), SESSION)
        self.assertEqual([call.args for call in self.runtime.call_args_list[:3]], [previous] * 3)

    def test_async_waits_for_readiness_and_deduplicates(self):
        initializing = threading.Event()
        release = threading.Event()
        history_calls = []

        def runtime(method, params):
            if method == "agentSession.history":
                history_calls.append(params)
                if len(history_calls) == 1:
                    initializing.set()
                    self.assertTrue(release.wait(3))
                    return {"page": {"working": True}}
            return self.orca_runtime(method, params)

        options = {"cli_fn": self.cli, "runtime_fn": runtime}
        first = hotpool.replenish_async(self.path, **options)
        try:
            self.assertTrue(initializing.wait(3))
            self.assertIs(first, hotpool.replenish_async(self.path, **options))
            self.assertIsNone(self.replenish())
            self.assertIsNone(self.acquire())
        finally:
            release.set()
            first.join(3)
        self.assertFalse(first.is_alive())
        self.assertEqual(len(history_calls), 2)
        self.assertEqual(len(self.launches), 1)
        self.assertEqual(self.acquire(), SESSION)

    def test_async_rechecks_if_last_window_is_claimed_before_worker_exits(self):
        self.ready()
        full = threading.Event()
        release = threading.Event()
        replacement = str(uuid.uuid4())
        original = hotpool.replenish_one

        def replenish(db, **kwargs):
            result = original(db, **kwargs)
            if not full.is_set():
                full.set()
                release.wait(3)
            return result

        def runtime(method, params):
            if method == "agent.launchReplay":
                return {"outcome": {"kind": "structured", "sessionId": replacement}}
            return self.orca_runtime(method, params)

        options = {"cli_fn": self.cli, "runtime_fn": runtime}
        with patch.object(hotpool, "replenish_one", side_effect=replenish) as run:
            thread = hotpool.replenish_async(self.path, **options)
            try:
                self.assertTrue(full.wait(3))
                self.assertEqual(self.acquire(), SESSION)
                self.assertIs(hotpool.replenish_async(self.path, **options), thread)
            finally:
                release.set()
                thread.join(3)
            self.assertFalse(thread.is_alive())
            self.assertEqual(run.call_count, 2)
        self.assertEqual(
            dict(self.db.execute("SELECT session,state FROM warm_windows")), {SESSION: "claimed", replacement: "ready"}
        )


class OrcaRuntimeTest(unittest.TestCase):
    def test_keepalives_share_one_rpc_deadline(self):
        config = json.dumps(
            {"transports": [{"kind": "unix", "endpoint": "/tmp/test"}], "authToken": "test", "runtimeId": "runtime"}
        )
        stream = Mock()
        client = Mock()
        client.__enter__ = Mock(return_value=client)
        client.__exit__ = Mock(return_value=False)
        replies = Mock()
        replies.__enter__ = Mock(return_value=stream)
        replies.__exit__ = Mock(return_value=False)
        client.makefile.return_value = replies
        ticks = [0]

        def readline():
            ticks[0] += 2
            return '{"_keepalive":true}\n'

        stream.readline.side_effect = readline
        with (
            patch.object(orca_runtime.Path, "read_text", return_value=config),
            patch.object(orca_runtime.socket, "socket", return_value=client),
            patch.object(orca_runtime.time, "monotonic", side_effect=lambda: ticks[0]),
        ):
            with self.assertRaises(TimeoutError):
                orca_runtime.call("test", {}, timeout=6)
        self.assertEqual(stream.readline.call_count, 3)
        self.assertEqual(client.settimeout.call_args_list[-3:], [call(6), call(4), call(2)])


class FastPathTest(DatabaseTest):
    def setUp(self):
        super().setUp()
        self.event = {
            "type": bridge.EVENT,
            "message_type": "text",
            "sender_type": "user",
            "chat_type": "group",
            "chat_id": ROOM,
            "message_id": "om_source",
            "sender_id": SENDER,
            "content": "继续核对",
            "create_time": str(NOW),
            "root_id": ROOT,
            "_verified_topic": ROOT,
        }
        self.db.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY,mid TEXT UNIQUE,event TEXT,state TEXT)")
        conversation.schema(self.db)
        progress.schema(self.db)
        choices.schema(self.db)
        windows.schema(self.db)
        self.db.execute(
            "INSERT INTO inbox VALUES (?,?,?,'queued')", (TICKET, self.event["message_id"], json.dumps(self.event))
        )
        self.db.commit()

    def claim(self, db=None, **kwargs):
        return fastpath.preclaim_ticket(db or self.db, TICKET, self.event, bridge.OWNER_SCOPE, **kwargs)

    def action(self, command, **overrides):
        return dict(action=command, ticket=TICKET, sender_id=SENDER, chat_id=ROOM, root_id=ROOT, **overrides)

    def card(self, command="refresh", **overrides):
        event = dict(
            type="card.action.trigger",
            timestamp=str(NOW),
            operator_id=SENDER,
            host="im_message",
            action_tag="button",
            chat_id=ROOM,
            message_id=CARD,
            action_value=json.dumps({"ticket": TICKET, "action": command}),
        )
        return dict(event, **overrides)

    def handle(self, payload, **kwargs):
        return fastpath.handle_instant_action(self.db, payload, now_ms=NOW, **kwargs)

    def add_progress(self):
        with self.db:
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,?,?,?,?,NULL)",
                (TICKET, "card", "私有 /Users/someone/research.txt", NOW // 1000, CARD),
            )

    def add_choice(self, nonce, card, options, *, state="await_choice", selected=None):
        ticket = "ticket_" + nonce
        scope = json.dumps(["group", ROOM, ROOT])
        with self.db:
            self.db.execute("INSERT INTO work(ticket,mid,scope) VALUES (?,?,?)", (ticket, ROOT + nonce, scope))
            self.db.execute("INSERT INTO inbox VALUES (?,?,?,?)", (ticket, ROOT + nonce, "{}", state))
            self.db.execute(
                "INSERT INTO choices VALUES (?,?,?,?,?,?,?)",
                (nonce, ticket, ROOM, card, "选哪个", json.dumps(options), selected),
            )

    def select_choice(self, content, **overrides):
        event = dict(self.event, content=content, **overrides)
        scope = json.dumps(["group", ROOM, ROOT])
        receipt = Mock()
        selected = choices.text_selection(self.db, event, scope, ROOT, receipt)
        self.assertEqual(receipt.call_count, int(selected))
        return selected

    def test_choice_reply_targets_one_open_card_and_number_takes_priority(self):
        self.add_choice("one", "om_one", ["2", "B"])
        self.add_choice("two", "om_two", ["C", "D"])
        self.assertFalse(self.select_choice("2"))
        self.assertTrue(self.select_choice("2", reply_to="om_one"))
        self.assertEqual(dict(self.db.execute("SELECT nonce,selected FROM choices")), {"one": 1, "two": None})
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (TICKET,)).fetchone(), ("linked",))

    def test_closed_choice_reply_does_not_select_a_new_card(self):
        self.add_choice("selected", "om_old", ["A", "B"], state="done", selected=1)
        self.add_choice("closed", "om_closed", ["A", "B"], state="done")
        self.add_choice("new", "om_new", ["C", "D"])
        for reply in ("om_old", "om_closed"):
            self.assertFalse(self.select_choice("1", reply_to=reply))
        self.assertIsNone(self.db.execute("SELECT selected FROM choices WHERE nonce='new'").fetchone()[0])
        self.assertTrue(self.select_choice("D", reply_to="om_unrelated"))

    def test_only_a_matching_card_can_read_a_recorded_choice_without_writing(self):
        self.add_choice("one", CARD, ["A", "B"], state="done", selected=1)
        self.add_choice("open", "om_open", ["C", "D"])
        retry = self.card(action_value='{"choice":"one","index":0}')
        changes = self.db.total_changes
        card = choices.resolved_card_for_click(self.db, retry, SENDER)
        self.assertEqual(card["body"]["elements"][-1]["text"]["content"], "已选择：B（正在继续处理）")
        for overrides in (
            {"operator_id": "ou_foreign"},
            {"chat_id": "oc_foreign"},
            {"message_id": "om_foreign"},
            {"action_value": '{"choice":"foreign","index":1}'},
            {"message_id": "om_open", "action_value": '{"choice":"open","index":1}'},
        ):
            self.assertIsNone(choices.resolved_card_for_click(self.db, dict(retry, **overrides), SENDER))
        self.assertEqual(self.db.total_changes, changes)

    def test_preclaim_payload_and_existing_claim_rejects_duplicate(self):
        quote = {"message_id": "om_quote", "available": False}
        scope = json.dumps(["group", ROOM, ROOT])
        with self.db:
            self.db.execute(
                "INSERT INTO work(ticket,mid,scope,created,question,parent) VALUES (?,?,?,?,?,?)",
                ("supplement", "om_supp", scope, NOW, "补充", TICKET),
            )
            self.db.execute("INSERT INTO supplement_quotes VALUES (?,?)", ("supplement", json.dumps(quote)))
            self.db.execute("INSERT INTO rooms VALUES (?,?,?,?,?)", ("m", ROOM, NOW, SESSION, "标题"))
            for i in range(5):
                mid = f"om_done{i}"
                self.db.execute("INSERT INTO inbox VALUES (?,?,?,'done')", (mid, mid, "{}"))
                self.db.execute("INSERT INTO routes VALUES (?,?,?,?,?)", (mid, "m", "test", i, ""))
                self.db.execute("INSERT INTO history VALUES (?,?,?,?,?)", (scope, mid, i, "问", "答"))
            self.db.execute("INSERT INTO routes VALUES (?,?,?,?,?)", (TICKET, "m", "test", NOW, ""))
            self.db.execute(
                "INSERT INTO choices VALUES (?,?,?,?,?,?,?)",
                ("choice", TICKET, ROOM, "om_choice", "选哪个", '["B","A"]', 1),
            )
        media = {"images": 1}
        result = self.claim(quoted=quote, media_summary=media)
        self.assertEqual(result["ticket"], TICKET)
        self.assertEqual(result["sender"], SENDER)
        self.assertEqual(result["room"], ROOM)
        self.assertEqual(result["content"], self.event["content"])
        self.assertIs(result["quoted_message"], quote)
        self.assertIs(result["media"], media)
        self.assertTrue(result["ambient_topic_comment"])
        self.assertEqual(
            result["recent"],
            [{"message_id": f"om_done{i}", "created": i, "question": "问", "answer": "答"} for i in range(2, 5)],
        )
        self.assertEqual(result["confirmed_choices"], [{"question": "选哪个", "selected": "A"}])
        self.assertEqual(result["supplements"], [{"message_id": "om_supp", "text": "补充", "quoted_message": quote}])
        self.assertEqual(
            self.db.execute("SELECT owner_chat FROM work WHERE ticket=?", (TICKET,)).fetchone()[0], SESSION
        )
        self.assertIsNone(self.claim())
        with (
            patch.object(bridge, "config", return_value={"group": ROOM}),
            patch.dict("os.environ", {"ORCA_AGENT_SESSION_ID": SESSION}),
            self.assertRaisesRegex(ValueError, "事件已领取"),
        ):
            bridge.act(self.db, TICKET, False)

    def test_preclaim_race_and_rollback(self):
        with patch.object(conversation, "additions", side_effect=ValueError("bad supplement")):
            with self.assertRaisesRegex(ValueError, "bad supplement"):
                self.claim()
        self.assertEqual(self.db.execute("SELECT state FROM inbox").fetchone()[0], "queued")
        self.assertIsNone(self.db.execute("SELECT 1 FROM work").fetchone())

        barrier = threading.Barrier(2)

        def claim():
            with self.connect() as db:
                barrier.wait(2)
                return self.claim(db)

        with ThreadPoolExecutor(max_workers=2) as workers:
            results = [workers.submit(claim) for _ in range(2)]
            self.assertEqual(sum(result.result(3) is not None for result in results), 1)
        self.assertEqual(self.db.execute("SELECT count(*) FROM work").fetchone()[0], 1)

    def test_prompt_includes_validated_ticket_and_payload(self):
        payload = self.claim(quoted={"content": "中文引用"})
        prompt = fastpath.build_preclaimed_prompt(payload, "/test/automation-prompt.txt")
        self.assertIn("本票据已由桥接预领取，无需再执行 bridge.py claim", prompt)
        self.assertIn("bridge.py reply/update/choice/send-image/send-file/publish-doc", prompt)
        self.assertIn("/test/automation-prompt.txt", prompt)
        self.assertIn("/test/prompt_modules/group.md", prompt)
        self.assertNotIn("prompt_modules/dispatch.md", prompt)
        self.assertEqual(json.loads(prompt.splitlines()[-1]), payload)

    def test_preclaim_and_prompt_identify_the_current_sender(self):
        cases = [
            (bridge.OWNER, "owner", "示例用户", "请直接称呼「你」"),
            (bridge.DELEGATE, "delegate", "授权成员", "请直接称呼「你」"),
            ("ou_guest", "topic_member", "小王", "群成员（小王），请按实际发送人称呼"),
        ]
        for index, (sender, role, name, hint) in enumerate(cases, 1):
            with self.subTest(role=role):
                ticket = str(index) * 48
                event = dict(self.event, sender_id=sender, sender_name="小王", message_id=f"om_sender{index}")
                with self.db:
                    self.db.execute(
                        "INSERT INTO inbox VALUES (?,?,?,'queued')", (ticket, event["message_id"], json.dumps(event))
                    )
                payload = fastpath.preclaim_ticket(self.db, ticket, event, bridge.OWNER_SCOPE)
                self.assertEqual(
                    (payload["requester_role"], payload["sender_name"], payload["sender_address_hint"]),
                    (role, name, hint),
                )
                lines = fastpath.build_preclaimed_prompt(payload, "/test/automation-prompt.txt").splitlines()
                self.assertIn(f"当前消息实际发送人：{name}（角色：{role}；称呼指引：{hint}）", lines[-2])
                self.assertNotIn("prompt_modules/", lines[-2])
                self.assertEqual(json.loads(lines[-1]), payload)

    def test_prompt_module_hints_follow_the_current_request(self):
        payload = {"ticket": TICKET, "chat_type": "p2p", "content": "几点了"}
        quick = fastpath.build_preclaimed_prompt(payload, "/test/automation-prompt.txt")
        self.assertNotIn("prompt_modules/", quick)
        long = fastpath.build_preclaimed_prompt(dict(payload, content="排查服务失败"), "/test/automation-prompt.txt")
        self.assertIn("prompt_modules/dispatch.md", long)
        self.assertIn("prompt_modules/qa.md", long)
        self.assertNotIn("prompt_modules/delivery.md", long)
        media = fastpath.build_preclaimed_prompt(dict(payload, media={"type": "image"}), "/test/automation-prompt.txt")
        self.assertIn("prompt_modules/delivery.md", media)
        self.assertNotIn("prompt_modules/group.md", media)

    def test_short_task_title_cleans_mentions_prefixes_and_sensitive_text(self):
        examples = {
            "@Pika 帮我 Google Drive 同步\nhttps://example.test/private": "Google Drive 同步",
            "@_user_1 麻烦你，Lark Brain 打包": "Lark Brain 打包",
            "Pika呀， 请你 申报书高亮修改 /Users/someone/private.docx": "申报书高亮修改",
            "你看一下：核对 token=private-key sk-verySecretKey": "核对",
            "帮我核对/Users/someone/My\\ Notes.txt": "核对",
            "请你看看 /": "看看",
            " @Pika  请你 https://example.test/only": "",
            "": "",
        }
        for source, expected in examples.items():
            with self.subTest(source=source):
                self.assertEqual(fastpath.short_task_title(source), expected)
        self.assertEqual(fastpath.short_task_title("核对申报书日期", limit=4), "核对申报")

    def add_dm_window(self, marker, session, title, stamp, brief):
        with self.db:
            self.db.execute(
                "INSERT INTO rooms VALUES (?,?,?,?,?)", (marker, "p2p/" + bridge.OWNER_DM_CHAT, stamp, session, title)
            )
            self.db.execute("INSERT INTO routes VALUES (?,?,?,?,?)", (marker, marker, "model", stamp, brief))

    def test_owner_status_shows_execution_models_and_private_topics(self):
        self.claim()
        worker_session, notification = "worker-window", "notify-window"
        with self.db:
            self.db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (SESSION, TICKET))
            self.db.execute("INSERT INTO inbox VALUES ('delegated','om_delegated','{}','claimed')")
            self.db.execute(
                """INSERT INTO work(ticket,mid,created,question,owner_chat,worker)
                VALUES ('delegated','om_delegated',?,?,?,'dispatch:target')""",
                (NOW + 1, "核对委派任务", notification),
            )
            self.db.execute("INSERT INTO inbox VALUES ('unresolved','om_unresolved','{}','sent')")
            self.db.execute(
                """INSERT INTO work(ticket,mid,created,question,owner_chat,worker)
                VALUES ('unresolved','om_unresolved',?,?,?,'dispatch:pending')""",
                (NOW + 2, "排查未连接任务", notification),
            )
        self.add_dm_window("dm", SESSION, "飞书私聊 · Google Drive", NOW, "同步进度")

        def options(method, params, *, timeout):
            self.assertEqual(method, "agentSession.options")
            self.assertLessEqual(timeout, 0.18)
            model = {SESSION: windows.QUICK_MODEL, worker_session: "gemini-4-neon"}[params["sessionId"]]
            return {"current": {"model": model, "effort": "medium"}}

        payload = {"content": "/status", "sender_id": bridge.OWNER, "chat_id": bridge.OWNER_DM_CHAT}
        cli = Mock(return_value={"items": []})
        with (
            patch.object(
                fastpath.telemetry,
                "_worker_session",
                side_effect=lambda w, d: worker_session if w == "dispatch:target" else "",
            ),
            patch.object(orca_runtime, "call", side_effect=options) as rpc,
        ):
            result = self.handle(payload, orca_cli=cli)
        self.assertIn("3 项在途", result)
        self.assertIn("继续核对 · 处理中 · Gemini 4 Hydrogen (Medium)", result)
        self.assertIn("核对委派任务 · 处理中 · Gemini 4 Neon (Medium)", result)
        self.assertIn("排查未连接任务 · 已投递 · 模型待核对", result)
        self.assertIn("飞书私聊 · Google Drive（Gemini 4 Hydrogen (Medium)）", result)
        self.assertCountEqual([args.args[1]["sessionId"] for args in rpc.call_args_list], [worker_session, SESSION])

    def test_dm_topics_lists_titles_models_times_and_sanitizes_summary(self):
        self.add_dm_window("older", SESSION, "Lark Brain", NOW - 60_000, "整理语料")
        self.add_dm_window(
            "newer", "newer-session", "飞书私聊 · Google Drive", NOW, "同步完成 /Users/owner/private.txt"
        )
        model = Mock(side_effect=lambda s: "Gemini 4 Neon / Medium" if s == "newer-session" else None)
        result = fastpath.render_dm_topics(self.db, limit=2, session_model_fn=model)
        lines = result.splitlines()
        self.assertEqual(lines[1], "1. 飞书私聊 · Google Drive（Gemini 4 Neon / Medium） · 12-03 04:00 · 同步完成")
        self.assertEqual(lines[2], "2. 飞书私聊 · Lark Brain（模型待核对） · 12-03 03:59 · 整理语料")
        self.assertIn("引用对应消息或进度卡", lines[-1])
        self.assertIn("另开窗口", lines[-1])
        model.side_effect = None
        model.return_value = ""
        payload = {"content": "/topics", "sender_id": bridge.OWNER, "chat_id": bridge.OWNER_DM_CHAT}
        self.assertIn("Google Drive", self.handle(payload, session_model_fn=model))
        self.assertIn("无权", self.handle(dict(payload, sender_id=SENDER), session_model_fn=model))
        self.assertIn("无权", self.handle(dict(payload, chat_id=ROOM), session_model_fn=model))

    def test_card_json_and_permission_bound_to_operator_room_and_card(self):
        card = json.loads(fastpath.build_progress_card_with_actions("核对中", TICKET))
        self.assertTrue(card["config"]["update_multi"])
        self.assertEqual(card["schema"], "2.0")
        markdown, *buttons = card["body"]["elements"]
        self.assertEqual(markdown, {"tag": "markdown", "content": "核对中"})
        self.assertEqual([button["text"]["content"] for button in buttons], ["刷新状态", "查看详情"])
        self.assertEqual(buttons[0]["value"], {"action": "refresh", "ticket": TICKET})
        done = json.loads(fastpath.build_progress_card_with_actions("完成", TICKET, finished=True))
        self.assertEqual([element["tag"] for element in done["body"]["elements"]], ["markdown"])
        self.claim()
        self.add_progress()
        cli = Mock(side_effect=AssertionError("group actions should not read unrelated Orca metadata"))
        owner_card = self.card(operator_id=bridge.OWNER)
        result = self.handle(owner_card, orca_cli=cli)
        self.assertIn("处理中", result)
        self.assertNotIn("/Users", result)
        owner_detail = self.card("detail", operator_id=bridge.OWNER)
        self.assertIn("已确认 1 条进度回执", self.handle(owner_detail, orca_cli=cli))

        for overrides in (
            {"operator_id": SENDER},
            {"operator_id": "ou_stranger"},
            {"message_id": "om_wrong"},
            {"chat_id": "oc_wrong"},
        ):
            self.assertIn("无权", self.handle(dict(owner_card, **overrides), orca_cli=cli))
        self.assertIsNone(self.handle(dict(owner_card, timestamp=str(NOW - 300001)), orca_cli=cli))
        cli.assert_not_called()
        with self.db:
            self.db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (TICKET,))
        self.assertIn("已结束", self.handle(owner_detail))

    def test_card_actions_fall_back_to_legacy_elements(self):
        with patch.object(fastpath.progress, "card", return_value='{"elements":[{"tag":"div"}]}'):
            card = json.loads(fastpath.build_progress_card_with_actions("核对中", TICKET))
        self.assertEqual([element["tag"] for element in card["elements"]], ["div", "action"])
        self.assertEqual(len(card["elements"][1]["actions"]), 2)

    def test_nudge_and_pause_are_ticket_scoped_durable_and_idempotent(self):
        self.claim()
        self.assertIn("无权", self.handle(dict(self.action("pause"), sender_id="ou_foreign")))
        self.assertIn("无权", self.handle(dict(self.action("pause"), root_id="om_other")))
        self.assertEqual(self.handle(self.action("nudge")), "已登记催办。")
        self.assertEqual(self.handle(self.action("nudge")), "已登记催办。")
        self.assertEqual(
            fastpath.handle_instant_action(self.db, self.action("pause"), now_ms=NOW + 1), "已登记暂停请求。"
        )
        self.assertEqual(self.handle(self.action("nudge")), "已登记暂停请求。")
        self.assertEqual(self.db.execute("SELECT * FROM fastpath_controls").fetchall(), [(TICKET, "pause", NOW + 1)])
        self.assertEqual(self.db.execute("SELECT state FROM inbox").fetchone()[0], "claimed")

    def test_owner_dm_status_uses_orca_lists_and_filters_output(self):
        self.claim()
        cli = Mock(side_effect=[{"items": [{"title": "/private/one"}]}, {"items": [{"path": "/private/two"}]}])
        payload = {"content": "/status", "sender_id": bridge.OWNER, "chat_id": bridge.OWNER_DM_CHAT}
        started = time.monotonic()
        result = self.handle(payload, orca_cli=cli)
        self.assertLess(time.monotonic() - started, 1)
        self.assertIn("1 项在途", result)
        self.assertIn("Orca 待办 1 项", result)
        self.assertIn("Orca 执行记录 1 项", result)
        self.assertNotIn("/private", result)
        self.assertEqual(
            [call.args[:3] for call in cli.call_args_list], [("bot", "item", "list"), ("bot", "work", "list")]
        )

    def test_owner_detail_scopes_orca_to_the_assigned_chat_and_worker(self):
        self.claim()
        with self.db:
            self.db.execute(
                "UPDATE work SET owner_chat=?,worker=? WHERE ticket=?", (SESSION, "dispatch:target", TICKET)
            )
        cli = Mock(
            side_effect=[
                {"items": [{}], "nextCursor": "opaque"},
                {"items": [{"dispatchId": "target"}, {"dispatchId": "foreign"}]},
            ]
        )
        payload = dict(self.action("detail"), sender_id=bridge.OWNER, chat_id=bridge.OWNER_DM_CHAT)
        result = self.handle(payload, orca_cli=cli)
        self.assertIn("Orca 待办 至少 1 项", result)
        self.assertIn("Orca 执行记录 1 项", result)
        self.assertEqual(cli.call_args_list[0].args[-2:], ("--chat", SESSION))

    def test_orca_timeout_returns_local_summary_within_budget(self):
        self.claim()
        with self.db:
            self.db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (SESSION, TICKET))
        self.add_dm_window("dm", SESSION, "服务排查", NOW, "核对连接")
        payload = {"content": "/status", "sender_id": bridge.OWNER, "chat_id": bridge.OWNER_DM_CHAT}

        def timeout(argv, *args, timeout, **kwargs):
            time.sleep(timeout)
            raise subprocess.TimeoutExpired(argv, timeout)

        started = time.monotonic()
        with (
            patch.object(fastpath.subprocess, "run", side_effect=timeout),
            patch.object(orca_runtime, "call", side_effect=timeout) as rpc,
        ):
            result = self.handle(payload)
        self.assertIn("1 项在途", result)
        self.assertIn("飞书私聊 · 服务排查（模型待核对）", result)
        rpc.assert_called_once()
        self.assertLess(time.monotonic() - started, 1)

    def test_sqlite_lock_returns_unavailable_with_bounded_wait(self):
        self.claim()
        original_timeout = self.db.execute("PRAGMA busy_timeout").fetchone()[0]
        statements = []
        self.db.set_trace_callback(statements.append)
        with self.connect() as other:
            other.execute("BEGIN IMMEDIATE")
            self.assertIn("暂不可用", self.handle(self.action("pause")))
            other.rollback()
        self.assertEqual(
            statements,
            [
                "PRAGMA busy_timeout",
                "PRAGMA busy_timeout=500",
                "BEGIN IMMEDIATE",
                f"PRAGMA busy_timeout={original_timeout}",
            ],
        )
        self.assertEqual(self.db.execute("PRAGMA busy_timeout").fetchone(), (original_timeout,))


if __name__ == "__main__":
    unittest.main()
