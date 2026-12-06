"""Tests with private SQLite files and faked HTTP, CLI, and outbound transports."""

from contextlib import closing, redirect_stdout
from concurrent.futures import ThreadPoolExecutor
import io
import json
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
from threading import Barrier, Event
import time
import unittest
from unittest.mock import Mock, patch
from urllib.error import URLError

try:
    from . import approval_cards as cards, patrol_engine as patrol
except ImportError:
    import approval_cards as cards
    import patrol_engine as patrol


class PatrolTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "state.sqlite"
        self.db = patrol.open_db(self.path)
        self.addCleanup(self.db.close)
        self.proposal_input = dict(
            title="确认下次评审",
            summary="会上约定补发评审议程。",
            draft_text="大家好，明天确认下次评审的议程。",
            target_kind="feishu_group",
            target_id="oc_team",
        )

    def proposal(self, **overrides):
        return patrol.register_proposal(self.db, **dict(self.proposal_input, **overrides))

    def test_fingerprint_dedupes_as_status_changes(self):
        first = self.proposal()
        self.assertTrue(patrol.mark_proposal_status(self.db, first["proposal_id"], "dismissed", note="已处理"))
        second = self.proposal(summary="新的取证时间")
        self.assertEqual(first["proposal_id"], second["proposal_id"])
        self.assertEqual(second["status"], "dismissed")
        self.assertEqual(second["note"], "已处理")
        self.assertEqual(len(patrol.list_proposals(self.db, "pending")), 0)
        self.assertNotEqual(first["proposal_id"], self.proposal(draft_text="新议程")["proposal_id"])
        self.assertNotEqual(first["proposal_id"], self.proposal(target_id="oc_other")["proposal_id"])

    def test_item_and_change_key_reuse_id_across_rewording(self):
        first = self.proposal(item_id="task", change_key="scope")
        patrol.mark_proposal_status(self.db, first["proposal_id"], "dismissed")
        second = self.proposal(
            item_id="task", change_key="scope", title="改过的标题", draft_text="新措辞", source="new_source"
        )
        self.assertEqual(second["proposal_id"], first["proposal_id"])
        self.assertEqual(second["status"], "dismissed")
        self.assertEqual(second["draft_text"], first["draft_text"])
        for other in (
            self.proposal(item_id="task2", change_key="scope"),
            self.proposal(item_id="task", change_key="deadline"),
        ):
            self.assertNotEqual(other["proposal_id"], first["proposal_id"])

    def test_register_truncates_oversized_card_safely_within_28kb(self):
        base = self.proposal(draft_text="字", summary="提要")
        card = cards.build_approval_card(base)
        self.assertEqual(card["body"]["elements"][3]["content"], "**待发草稿**\n字")
        oversized = self.proposal(draft_text="字" * 12000, summary="提要")
        card, oversized_body = cards._card_payload(oversized)
        self.assertLessEqual(len(oversized_body.encode("utf-8")), 28_000)
        self.assertIn("内容过长已截断", card["body"]["elements"][3]["content"])
        self.assertEqual(len(patrol.list_proposals(self.db)), 2)

    def test_propose_cli_stable_keys_and_safe_truncation(self):
        base = [
            "--db",
            str(self.path),
            "propose",
            "--title",
            "标题",
            "--target-kind",
            "feishu_dm",
            "--target-id",
            patrol.OWNER_ID,
            "--item-id",
            "task",
            "--change-key",
            "one",
        ]
        rows = []
        for draft in ("一个版本", "新措辞"):
            with redirect_stdout(io.StringIO()) as out:
                patrol.main([*base, "--draft", draft])
            rows.append(json.loads(out.getvalue()))
        self.assertEqual(rows[0]["proposal_id"], rows[1]["proposal_id"])
        with redirect_stdout(io.StringIO()) as out:
            patrol.main([*base, "--item-id", "task-big", "--draft", "字" * 10000])
        big = json.loads(out.getvalue())
        self.assertEqual(big["status"], "pending")
        _, body = cards._card_payload(dict(big, nonce="n1"))
        self.assertLessEqual(len(body.encode("utf-8")), 28_000)

    def test_existing_base_schema_migrates(self):
        path = self.path.with_name("legacy.sqlite")
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""CREATE TABLE proposals(
                proposal_id TEXT PRIMARY KEY, fingerprint TEXT UNIQUE, source TEXT,
                title TEXT, summary TEXT, draft_text TEXT, target_kind TEXT, target_id TEXT,
                urgency TEXT, status TEXT, card_message_id TEXT, created_at INTEGER,
                updated_at INTEGER)""")
            db.execute("INSERT INTO proposals(proposal_id, status) VALUES ('legacy', 'pending')")
        with closing(patrol.open_db(path)) as db:
            self.assertIn("snooze_until", patrol.get_proposal(db, "legacy"))
            self.assertEqual(patrol.list_proposals(db, "pending")[0]["proposal_id"], "legacy")

    def test_due_query_uses_snoozed_index_with_large_history(self):
        with self.db:
            self.db.executemany(
                "INSERT INTO proposals(proposal_id, status, snooze_until) VALUES (?, ?, ?)",
                ((str(i), "snoozed" if i % 8 == 0 else "dismissed", i) for i in range(10000)),
            )
        query = """SELECT proposal_id FROM proposals WHERE status='snoozed'
            AND snooze_until <= ? ORDER BY snooze_until, proposal_id"""
        self.assertEqual(self.db.execute(query, (16,)).fetchall(), [("0",), ("8",), ("16",)])
        plan = self.db.execute("EXPLAIN QUERY PLAN " + query, (16,)).fetchall()
        self.assertTrue(any("SEARCH" in row[3] and "proposals_snoozed_due" in row[3] for row in plan), plan)

    @patch.object(patrol.urllib.request, "build_opener")
    @patch.object(patrol.urllib.request, "ProxyHandler")
    def test_brain_requests_explicitly_disable_proxies(self, handler, build):
        opener = build.return_value
        opener.open.side_effect = [
            io.BytesIO(b'{"newest":123}'),
            io.BytesIO(b'{"window":{"end":24000},"needs_attention":[]}'),
        ]
        self.assertEqual(patrol._brain_freshness(2), ({"newest": 123}, "123"))
        self.assertEqual(patrol._brain_catch_up("22000", 2)[1], "24000")
        self.assertEqual(handler.call_count, 2)
        handler.assert_called_with({})
        build.assert_called_with(handler.return_value)
        freshness_call, catchup_call = opener.open.call_args_list
        self.assertEqual(freshness_call.args[0].full_url, "http://127.0.0.1:8460/freshness")
        request = catchup_call.args[0]
        self.assertEqual(request.full_url, "http://127.0.0.1:8460/catch-up")
        self.assertEqual(request.get_method(), "POST")
        self.assertEqual(json.loads(request.data), {"since": "400"})
        self.assertEqual(catchup_call.kwargs["timeout"], 2)

    @patch.object(patrol, "_brain_request", side_effect=URLError("offline"))
    @patch.object(patrol, "_command", side_effect=subprocess.TimeoutExpired("orca", 1))
    def test_all_unavailable_sources_degrade(self, command, brain):
        with patch.object(patrol, "IDEASHELL_ROOT", self.path.parent / "missing"):
            result = patrol.collect_signals(self.db, timeout=1)
        self.assertEqual(result["status"], "degraded")
        self.assertEqual(len(result["sources"]), 5)
        self.assertTrue(all(r["status"] == "degraded" for r in result["sources"].values()))
        self.assertEqual(self.db.execute("SELECT count(*) FROM patrol_watermarks").fetchone()[0], 0)
        self.assertEqual(command.call_count, 2)
        self.assertEqual(brain.call_count, 2)

    def test_sources_run_concurrently_and_fail_independently(self):
        barrier = Barrier(5)
        idea = {"id": 7, "kind": "todo", "text": "提交议程", "project_id": "评审"}
        sources = {
            "_brain_freshness": ({"newest": 120}, "120"),
            "_brain_catch_up": ({"needs_attention": ["bad row"]}, "120"),
            "_ideashell": ([idea], "2026-12-04"),
        }

        def source(name):
            def fetch(*args):
                barrier.wait(timeout=3)
                return sources[name]

            return fetch

        def orca(kind, timeout):
            barrier.wait(timeout=3)
            if kind == "item":
                raise subprocess.CalledProcessError(1, "orca")
            return [{"id": "work-1", "state": "failed", "title": "准备资料"}], "digest"

        with (
            patch.multiple(patrol, **{name: source(name) for name in sources}),
            patch.object(patrol, "_orca_list", side_effect=orca),
        ):
            first = patrol.collect_signals(self.db)
            second = patrol.collect_signals(self.db)
        self.assertEqual(len(first["new_proposal_ids"]), 2)
        self.assertEqual(second["new_proposal_ids"], [])
        self.assertEqual(first["sources"]["orca_items"]["status"], "degraded")
        self.assertEqual(first["sources"]["lark_brain_catch_up"]["status"], "degraded")
        self.assertEqual(first["sources"]["ideashell_recall"]["status"], "ok")
        self.assertEqual(self.db.execute("SELECT count(*) FROM patrol_watermarks").fetchone()[0], 3)

    @patch.object(patrol, "_command")
    def test_ideashell_invocation_and_orca_pagination(self, command):
        root = self.path.parent
        executable = root / ".venv/bin/python"
        executable.parent.mkdir(parents=True)
        executable.touch()
        command.side_effect = [
            {"facts": [{"kind": "decision"}]},
            {"ok": True, "result": {"items": [{"id": "first"}], "nextCursor": "p2"}},
            {"ok": True, "result": {"items": [{"id": "second"}]}},
            {"ok": True, "result": {"items": [{"state": "working"}, {"state": "failed"}, {"state": "completed"}]}},
        ]
        with patch.object(patrol, "IDEASHELL_ROOT", root):
            self.assertEqual(patrol._ideashell("2026-01-08", 2)[0], [{"kind": "decision"}])
        args, kwargs = command.call_args
        self.assertEqual(args[0][:4], [str(executable), "-m", "src.pipeline", "recall"])
        self.assertIn("2026-01-06", args[0])
        self.assertEqual(kwargs, {"cwd": root, "timeout": 2})
        self.assertEqual([row["id"] for row in patrol._orca_list("item", 3)[0]], ["first", "second"])
        self.assertEqual(command.call_args.args[0][-2:], ["--cursor", "p2"])
        self.assertEqual([row["state"] for row in patrol._orca_list("work", 3)[0]], ["working", "failed"])
        for call in command.call_args_list[1:]:
            argv = call.args[0]
            self.assertEqual(argv[argv.index("--environment") + 1], "local")

    @patch.object(patrol, "_brain_request")
    @patch.object(patrol, "_ideashell", return_value=([], "2026-12-04"))
    @patch.object(patrol, "_orca_list", return_value=([], "empty"))
    def test_catchup_watermark_and_message_dedupe(self, _, __, request):
        signal = {"text": "收到后回复", "sender": "同事", "url": "https://example.com/m", "ts": 29000}
        responses = {
            "/freshness": iter([{"newest": 29000}, {"newest": 29500}, {"newest": 29700}]),
            "/catch-up": iter(
                [
                    {"window": {"end": 30000}, "needs_attention": [signal]},
                    {"window": {"end": 30100}, "needs_attention": [signal]},
                    {"window": {"end": 0}, "needs_attention": []},
                ]
            ),
        }
        request.side_effect = lambda path, *args: next(responses[path])
        self.assertEqual(len(patrol.collect_signals(self.db)["new_proposal_ids"]), 1)
        self.assertEqual(patrol.collect_signals(self.db)["new_proposal_ids"], [])
        catchup_calls = [call for call in request.call_args_list if call.args[0] == "/catch-up"]
        self.assertEqual(catchup_calls[1].args[2], {"since": "8400"})
        self.assertEqual(patrol.collect_signals(self.db)["status"], "degraded")
        self.assertEqual(
            dict(self.db.execute("SELECT source, last_seen FROM patrol_watermarks"))["lark_brain_catch_up"], "30100"
        )
        self.assertEqual(patrol.list_proposals(self.db)[0]["target_id"], patrol.OWNER_ID)


class ApprovalTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "state.sqlite"
        self.db = patrol.open_db(self.path)
        self.addCleanup(self.db.close)
        self.proposal = patrol.register_proposal(
            self.db,
            title="确认评审",
            summary="会后有一项待跟进。",
            draft_text="请大家确认议程。",
            target_kind="feishu_group",
            target_id="oc_review",
        )
        self.proposal_id = self.proposal["proposal_id"]
        self.runner = Mock(
            return_value={"ok": True, "data": {"message_id": "om_approval1", "chat_id": cards.OWNER_CHAT_ID}}
        )

    def current(self):
        return patrol.get_proposal(self.db, self.proposal_id)

    def send(self, **options):
        return cards.send_approval_card(self.db, self.proposal_id, lark_runner=self.runner, **options)

    def callback(self, action, **options):
        row = self.current()
        return dict(
            {
                "type": "card.action.trigger",
                "host": "im_message",
                "action_tag": "button",
                "operator_id": cards.OWNER_ID,
                "timestamp": str(time.time_ns() // 1_000_000),
                "message_id": row["card_message_id"],
                "chat_id": cards.OWNER_CHAT_ID,
                "action_value": json.dumps({"proposal_id": self.proposal_id, "action": action, "nonce": row["nonce"]}),
            },
            **options,
        )

    def test_preview_and_dry_run(self):
        preview = self.send(dry_run=True)
        self.assertEqual(preview, cards.build_approval_card(self.proposal))
        self.assertEqual(self.current(), self.proposal)
        self.runner.assert_not_called()
        elements = preview["body"]["elements"]
        self.assertNotIn("oc_review", elements[0]["text"]["content"])
        self.assertIn("指定飞书群聊", elements[0]["text"]["content"])
        self.assertIn(self.proposal["summary"], elements[1]["text"]["content"])
        self.assertEqual(elements[2]["tag"], "hr")
        self.assertIn(self.proposal["draft_text"], elements[3]["text"]["content"])
        hint, main, row = elements[4:]
        self.assertEqual(hint["text_size"], "notation")
        self.assertIn("按上方目标执行", hint["content"])
        self.assertEqual(main["tag"], "button")
        self.assertEqual(main["type"], "primary_filled")
        self.assertEqual(row["flex_mode"], "trisect")
        self.assertEqual(len(row["columns"]), 3)
        buttons = [main, *(col["elements"][0] for col in row["columns"])]
        self.assertTrue(all(button["width"] == "fill" for button in buttons))
        self.assertEqual([b["text"]["content"] for b in buttons], list(cards.BUTTONS.values()))
        values = [b["behaviors"][0]["value"] for b in buttons]
        self.assertEqual([v["action"] for v in values], list(cards.BUTTONS))
        self.assertTrue(
            all(v["proposal_id"] == self.proposal_id and v["nonce"] == self.proposal["nonce"] for v in values)
        )

    def test_send_is_pinned_and_idempotent(self):
        with self.assertRaises(ValueError):
            self.send(owner_id="ou_someone")
        self.assertEqual(self.send(), "om_approval1")
        self.assertEqual(self.send(), "om_approval1")
        self.runner.assert_called_once()
        (args,) = self.runner.call_args.args
        self.assertEqual(args[:4], ["im", "+messages-send", "--user-id", cards.OWNER_ID])
        self.assertIn("--idempotency-key", args)
        self.assertEqual(json.loads(args[-1]), cards.build_approval_card(self.proposal))

    def test_send_retry_uses_same_card_and_key(self):
        self.runner.side_effect = [TimeoutError(), self.runner.return_value]
        with self.assertRaises(TimeoutError):
            self.send()
        self.assertIsNone(self.current()["card_message_id"])
        self.assertIsNotNone(self.current()["card_reserved_at"])
        self.assertEqual(self.send(), "om_approval1")
        self.assertEqual(self.runner.call_args_list[0], self.runner.call_args_list[1])

    def test_expired_send_reservation_blocks_another_send(self):
        self.runner.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            self.send()
        with patch.object(cards.time, "time", return_value=self.current()["card_reserved_at"] + 3301):
            with self.assertRaisesRegex(RuntimeError, "去重窗口"):
                self.send()
        self.assertEqual(self.runner.call_count, 1)

    def test_only_owner_and_matching_card_can_click(self):
        self.send()
        executor = Mock()
        for changes in [
            {"operator_id": "ou_intruder"},
            {"message_id": "om_other"},
            {"chat_id": "oc_other"},
            {"host": "im_top_notice"},
            {"action_tag": "select"},
            {"timestamp": str(time.time_ns() // 1_000_000 - 301_000)},
            {"action_value": "{"},
            {
                "action_value": json.dumps(
                    {"proposal_id": "missing", "action": "approve", "nonce": self.current()["nonce"]}
                )
            },
            {"action_value": json.dumps({"proposal_id": self.proposal_id, "action": "approve", "nonce": "invalid"})},
        ]:
            with self.subTest(changes=changes):
                self.assertIsNone(
                    cards.handle_approval_callback(self.db, self.callback("approve", **changes), executor=executor)
                )
        executor.assert_not_called()
        self.assertEqual(self.current()["status"], "pending")

    def test_approve_dry_run_then_execute_and_replay(self):
        self.send()
        event = self.callback("approve")
        executor = Mock()
        card = cards.handle_approval_callback(self.db, event, executor=executor, dry_run=True)
        self.assertIn("仅预演", card["body"]["elements"][0]["text"]["content"])
        executor.assert_not_called()
        self.assertEqual(self.current()["status"], "pending")

        card = cards.handle_approval_callback(self.db, event, executor=executor)
        executor.assert_called_once()
        self.assertEqual(executor.call_args.args[0]["draft_text"], self.proposal["draft_text"])
        self.assertEqual(self.current()["status"], "executed")
        self.assertEqual(card["header"]["template"], "green")
        self.assertFalse(any(el["tag"] == "button" for el in card["body"]["elements"]))
        snapshot = self.current()
        self.assertEqual(cards.handle_approval_callback(self.db, event, executor=executor), card)
        self.assertEqual(self.current(), snapshot)
        for changes in (
            {"operator_id": "ou_intruder"},
            {"message_id": "om_other"},
            {"chat_id": "oc_other"},
            {"action_value": json.dumps({"proposal_id": self.proposal_id, "action": "approve", "nonce": "invalid"})},
        ):
            with self.subTest(changes=changes):
                self.assertIsNone(cards.handle_approval_callback(self.db, dict(event, **changes), executor=executor))
        self.assertEqual(executor.call_count, 1)

    def test_two_connections_cannot_execute_same_click(self):
        self.send()
        callback = self.callback("approve")
        started, finish = Event(), Event()

        def execute(proposal):
            started.set()
            if not finish.wait(3):
                raise TimeoutError()

        def click():
            with closing(patrol.open_db(self.path)) as db:
                return cards.handle_approval_callback(db, callback, executor=execute)

        with ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(click)
            try:
                self.assertTrue(started.wait(3))
                self.assertEqual(self.current()["status"], "executing")
                replay = Mock()
                card = cards.handle_approval_callback(self.db, callback, executor=replay)
                self.assertIn("正在执行", card["body"]["elements"][-1]["content"])
                replay.assert_not_called()
            finally:
                finish.set()
            self.assertIsNotNone(job.result(timeout=3))
        self.assertEqual(self.current()["status"], "executed")

    def test_execution_error_blocks_replay(self):
        self.send()
        event = self.callback("approve")
        executor = Mock(side_effect=TimeoutError)
        card = cards.handle_approval_callback(self.db, event, executor=executor)
        self.assertEqual(self.current()["status"], "execution_uncertain")
        self.assertIn("待核对", card["body"]["elements"][-1]["content"])
        self.assertEqual(cards.handle_approval_callback(self.db, event, executor=executor), card)
        executor.assert_called_once()

    def test_default_executor_routes_approved_snapshot_only(self):
        self.send()
        event = self.callback("approve", target_id="oc_spoofed", draft_text="伪造消息")
        with patch.object(cards, "_default_lark_runner", self.runner):
            card = cards.handle_approval_callback(self.db, event)
        self.assertEqual(card["header"]["template"], "green")
        (args,) = self.runner.call_args.args
        self.assertEqual(args[:4], ["im", "+messages-send", "--chat-id", "oc_review"])
        self.assertEqual(args[-1], "--text=" + self.proposal["draft_text"])
        dm = dict(self.proposal, target_kind="feishu_dm", target_id="ou_owner")
        self.assertEqual(cards._action_command(dm), ("--user-id", "ou_owner"))
        item = dict(self.proposal, target_kind="orca_item", target_id="42")
        command = cards._action_command(item)
        with patch.object(patrol, "_command", return_value={"ok": True}) as run:
            cards._execute(item, command)
        run.assert_called_once_with(
            ["orca", "bot", "item", "comment", "--id", "42", "--text=" + item["draft_text"], "--json"], timeout=8
        )

    def test_revise_prompts_owner_and_blocks_approval(self):
        self.send()
        self.assertIsNone(cards.find_revising_proposal(self.db, "om_approval1"))
        executor = Mock()
        card = cards.handle_approval_callback(self.db, self.callback("revise"), executor=executor)
        self.assertEqual(self.current()["status"], "revising")
        self.assertIn("直接回复", card["body"]["elements"][-1]["content"])
        self.assertEqual(cards.handle_approval_callback(self.db, self.callback("approve"), executor=executor), card)
        self.assertEqual(cards.find_revising_proposal(self.db, "om_approval1"), self.current())
        self.assertIsNone(cards.find_revising_proposal(self.db, "om_wrong"))
        executor.assert_not_called()

    def test_snooze_reissues_with_fresh_nonce_and_card(self):
        self.send()
        event = self.callback("snooze")
        card = cards.handle_approval_callback(self.db, event)
        self.assertEqual(cards.handle_approval_callback(self.db, event), card)
        snoozed = self.current()
        self.assertEqual(snoozed["status"], "snoozed")
        self.assertEqual(snoozed["snooze_until"] - snoozed["updated_at"], 7200)
        self.assertIsNone(self.send())
        self.runner.return_value["data"]["message_id"] = "om_approval2"
        with patch.object(cards.time, "time", return_value=snoozed["snooze_until"]):
            self.assertEqual(self.send(), "om_approval2")
        refreshed = self.current()
        self.assertEqual(refreshed["status"], "pending")
        self.assertIsNone(refreshed["snooze_until"])
        self.assertNotEqual(snoozed["nonce"], refreshed["nonce"])
        self.assertIsNone(cards.handle_approval_callback(self.db, event))
        self.assertEqual(self.send(), "om_approval2")
        self.assertEqual(self.runner.call_count, 2)

    def test_dismiss_discards_and_blocks_send(self):
        self.send()
        card = cards.handle_approval_callback(self.db, self.callback("dismiss"))
        self.assertIn("已忽略", card["body"]["elements"][-1]["content"])
        self.assertEqual(self.current()["status"], "dismissed")
        self.assertIsNone(self.send())
        self.runner.assert_called_once()

    def test_unsupported_route_never_reaches_default_executor(self):
        proposal = patrol.register_proposal(
            self.db, title="未知操作", draft_text="bad", target_kind="command", target_id="other"
        )
        self.proposal_id = proposal["proposal_id"]
        self.send()
        with patch.object(cards, "_execute") as execute:
            card = cards.handle_approval_callback(self.db, self.callback("approve"))
        self.assertIn("未知动作", card["body"]["elements"][0]["text"]["content"])
        self.assertEqual(self.current()["status"], "pending")
        execute.assert_not_called()

    def test_patrol_once_collects_and_sends_unsent_cards_only(self):
        collection = {"status": "ok", "sources": {}, "new_proposal_ids": [self.proposal_id]}
        with patch.object(patrol, "collect_signals", return_value=collection):
            first = cards.patrol_once(self.db, lark_runner=self.runner)
            second = cards.patrol_once(self.db, lark_runner=self.runner)
        self.assertEqual(first["cards"], {self.proposal_id: "om_approval1"})
        self.assertEqual(second["cards"], {})
        self.runner.assert_called_once()

    def test_patrol_dry_run_uses_real_watermark_but_keeps_real_state(self):
        self.db.execute("INSERT INTO patrol_watermarks VALUES ('ideashell_recall', '2026-12-03', 0)")
        self.db.commit()
        before = self.path.read_bytes()
        idea = {"id": 7, "kind": "todo", "text": "提交议程"}
        with (
            patch.object(patrol, "_brain_freshness", return_value=({}, "1")),
            patch.object(patrol, "_brain_catch_up", return_value=({"needs_attention": []}, "1")),
            patch.object(patrol, "_orca_list", return_value=([], "empty")),
            patch.object(patrol, "_ideashell", return_value=([idea], "2026-12-04")) as recall,
        ):
            preview = cards.patrol_once(self.db, dry_run=True, lark_runner=self.runner)
            recall.assert_called_once_with("2026-12-03", 5)
            self.runner.assert_not_called()
            self.assertEqual(len(preview["new_proposal_ids"]), 1)
            self.assertIn(preview["new_proposal_ids"][0], preview["cards"])
            self.assertEqual(self.path.read_bytes(), before)
            self.assertEqual(len(patrol.list_proposals(self.db)), 1)
            with patch.object(cards, "send_approval_card", return_value="om_sent"):
                live = cards.patrol_once(self.db)
            self.assertEqual(len(live["new_proposal_ids"]), 1)
            self.assertEqual(len(patrol.list_proposals(self.db)), 2)

    def test_patrol_cli_dry_run_does_not_create_database(self):
        missing = self.path.with_name("missing.sqlite")
        with (
            patch.object(
                patrol,
                "collect_signals",
                return_value={
                    "status": "ok",
                    "new_proposal_ids": [],
                    "sources": {},
                },
            ),
            redirect_stdout(io.StringIO()) as out,
        ):
            cards.main(["--db", str(missing), "patrol", "--dry-run"])
        self.assertEqual(json.loads(out.getvalue())["cards"], {})
        self.assertFalse(missing.exists())

    def test_excluded_chats_filtered_from_catch_up_candidates(self):
        self.assertTrue(patrol.is_excluded_chat("oc_testfeed"))
        self.assertTrue(patrol.is_excluded_chat("chat:oc_testinbox"))
        self.assertTrue(patrol.is_excluded_chat("oc_testcommand"))
        self.assertTrue(patrol.is_excluded_chat("oc_testdm"))
        self.assertTrue(patrol.is_excluded_chat(None, "测试订阅群"))
        self.assertFalse(patrol.is_excluded_chat("oc_normal_group", "项目群"))

        payload = {
            "needs_attention": [
                {"chat_id": "oc_testfeed", "sender": "Feed", "text": "AI 新闻", "url": "u1"},
                {"chat_id": "oc_testinbox", "sender": "Bot", "text": "情报匣消息", "url": "u2"},
                {
                    "chat_id": "oc_testcommand",
                    "sender": "示例用户",
                    "text": "指挥舱消息",
                    "url": "u3",
                },
                {"chat_id": "oc_testdm", "sender": "Pika", "text": "私聊消息", "url": "u4"},
                {"chat_name": "测试订阅群", "sender": "Feed", "text": "兜底匹配", "url": "u5"},
                {"chat_id": "oc_normal_group", "sender": "示老师", "text": "请处理", "url": "u6"},
            ]
        }
        drafts = list(patrol._candidates("lark_brain_catch_up", payload))
        self.assertEqual([d["item_id"] for d in drafts], ["u6"])

    def test_bot_p2p_excluded_but_human_p2p_preserved(self):
        with TemporaryDirectory() as archive_dir:
            root = Path(archive_dir)
            (root / "oc_bot_dm").mkdir()
            (root / "oc_bot_dm" / "chat.meta.json").write_text(
                json.dumps(
                    {
                        "chat_id": "oc_bot_dm",
                        "name": "任务助手",
                        "chat_mode": "p2p",
                        "p2p_target_type": "bot",
                        "p2p_target_id": "ou_bot123",
                    }
                ),
                encoding="utf-8",
            )
            (root / "oc_human_dm").mkdir()
            (root / "oc_human_dm" / "chat.meta.json").write_text(
                json.dumps(
                    {
                        "chat_id": "oc_human_dm",
                        "name": "示例联系人",
                        "chat_mode": "p2p",
                        "p2p_target_type": "user",
                        "p2p_target_id": "ou_human123",
                    }
                ),
                encoding="utf-8",
            )

            with patch.object(patrol, "BRAIN_ARCHIVE_MESSAGES", root):
                patrol._BOT_P2P_CACHE["expires"] = 0.0
                self.assertTrue(patrol.is_excluded_chat("oc_bot_dm"))
                self.assertTrue(patrol.is_excluded_chat(None, "任务助手", reason="p2p"))
                self.assertTrue(patrol.is_excluded_chat("oc_any", "某Bot", chat_type="p2p", is_bot=True))
                self.assertTrue(patrol.is_excluded_chat("oc_any", "某应用", chat_mode="p2p", sender_id="cli_abc"))
                self.assertTrue(patrol.is_excluded_chat("oc_any", "某Bot", p2p_target_type="bot"))

                self.assertFalse(
                    patrol.is_excluded_chat("oc_human_dm", "示例联系人", chat_type="p2p", sender_id="ou_human123")
                )
                self.assertFalse(patrol.is_excluded_chat(None, "示例联系人", reason="p2p"))

                payload = {
                    "needs_attention": [
                        {
                            "chat_id": "oc_bot_dm",
                            "sender": "任务助手",
                            "text": "任务提醒",
                            "url": "u_bot1",
                            "reason": "p2p",
                        },
                        {
                            "chat_id": None,
                            "chat_name": "任务助手",
                            "sender": "任务助手",
                            "text": "无chat_id的bot私聊",
                            "url": "u_bot2",
                            "reason": "p2p",
                        },
                        {
                            "chat_id": "oc_other_bot",
                            "sender": "新Bot",
                            "sender_id": "cli_newbot",
                            "chat_type": "p2p",
                            "text": "新bot私聊",
                            "url": "u_bot3",
                        },
                        {
                            "chat_id": "oc_human_dm",
                            "chat_name": "示例联系人",
                            "sender": "示例联系人",
                            "sender_id": "ou_human123",
                            "chat_type": "p2p",
                            "text": "老师，材料已发",
                            "url": "u_human1",
                        },
                        {
                            "chat_id": None,
                            "chat_name": "示例联系人",
                            "sender": "示例联系人",
                            "text": "请问什么时候讨论",
                            "url": "u_human2",
                            "reason": "p2p",
                        },
                    ]
                }
                drafts = list(patrol._candidates("lark_brain_catch_up", payload))
                self.assertEqual([d["item_id"] for d in drafts], ["u_human1", "u_human2"])


if __name__ == "__main__":
    unittest.main()
