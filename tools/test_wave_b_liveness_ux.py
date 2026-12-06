"""Wave B 1/4 regression tests: WAL, zero-lock I/O, optimistic cards, Card 2.0, throttling, sentinel & bridge health."""

from contextlib import closing
from datetime import datetime
import fcntl
import json
from pathlib import Path
import plistlib
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import threading
import time
import unittest
from unittest.mock import Mock, patch

import approval_cards as approval
import event_watcher as nerve
import health_watchdog as watchdog
import inbox_cards as inbox
import patrol_engine as patrol


def stamp(clock):
    return datetime.fromisoformat("2026-12-05T" + clock + ":00+08:00").timestamp()


class WalAndZeroLockTests(unittest.TestCase):
    def test_all_production_sqlite_openers_enable_wal_and_busy_timeout(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            for name, opener in (
                ("patrol.sqlite", patrol.open_db),
                ("inbox.sqlite", inbox.open_db),
                ("nerve.sqlite", nerve.open_db),
            ):
                with self.subTest(db=name), closing(opener(root / name)) as db:
                    mode = db.execute("PRAGMA journal_mode").fetchone()[0]
                    sync = db.execute("PRAGMA synchronous").fetchone()[0]
                    busy = db.execute("PRAGMA busy_timeout").fetchone()[0]
                    self.assertEqual(mode.lower(), "wal")
                    self.assertEqual(sync, 1)  # NORMAL
                    self.assertGreaterEqual(busy, 5000)

            with watchdog._state_db(root / "watchdog.sqlite") as db:
                self.assertEqual(db.execute("PRAGMA journal_mode").fetchone()[0].lower(), "wal")
                self.assertEqual(db.execute("PRAGMA synchronous").fetchone()[0], 1)
                self.assertGreaterEqual(db.execute("PRAGMA busy_timeout").fetchone()[0], 5000)

    def test_inbox_post_and_patch_hold_no_sqlite_write_lock_during_external_io(self):
        with TemporaryDirectory() as folder:
            db_path = Path(folder) / "nerve_state.sqlite"
            now = stamp("10:00")
            with closing(inbox.open_db(db_path)) as db:
                (card_id,) = inbox.ingest_events(
                    db,
                    [
                        {
                            "kind": "deadline_reminder",
                            "fingerprint": "d1",
                            "project_id": "p1",
                            "project_name": "P1",
                            "deadline": "2026-12-10",
                        }
                    ],
                    now=now,
                    llm_fn=Mock(side_effect=TimeoutError),
                )

                concurrent_write_ok = []

                def lark_during_io(args):
                    # Verify a separate connection can immediately acquire a write lock while I/O runs.
                    with closing(sqlite3.connect(db_path, timeout=0.2)) as other:
                        other.execute("BEGIN IMMEDIATE")
                        other.execute("INSERT OR REPLACE INTO inbox_takeovers VALUES ('probe', '{}')")
                        other.commit()
                    concurrent_write_ok.append(args[1])
                    if args[1] == "+messages-send":
                        return {"ok": True, "data": {"message_id": "om_nolock1", "chat_id": inbox.INBOX_CHAT_ID}}
                    return {"ok": True, "data": {}}

                res = inbox.tick(db, now=now, lark_runner=lark_during_io, probe_fn=lambda _: False)
                self.assertEqual(res["posted"], 1)
                inbox.mark_card_status(db, card_id, "snoozed", now=now + 10, lark_runner=lark_during_io)
                self.assertEqual(concurrent_write_ok, ["+messages-send", "messages"])

    def test_approval_send_holds_no_sqlite_write_lock_during_external_io(self):
        with TemporaryDirectory() as folder:
            db_path = Path(folder) / "patrol_state.sqlite"
            with closing(patrol.open_db(db_path)) as db:
                prop = patrol.register_proposal(
                    db, title="测试", draft_text="内容", target_kind="feishu_dm", target_id=patrol.OWNER_ID
                )
                write_ok = False

                def runner(args):
                    nonlocal write_ok
                    with closing(sqlite3.connect(db_path, timeout=0.2)) as other:
                        other.execute("BEGIN IMMEDIATE")
                        other.execute("INSERT OR REPLACE INTO patrol_watermarks VALUES ('probe', '1', 1)")
                        other.commit()
                    write_ok = True
                    return {"ok": True, "data": {"message_id": "om_appr_nolock", "chat_id": approval.OWNER_CHAT_ID}}

                mid = approval.send_approval_card(db, prop["proposal_id"], lark_runner=runner)
                self.assertEqual(mid, "om_appr_nolock")
                self.assertTrue(write_ok)

    def test_event_watcher_commit_unnests_nerve_and_patrol_write_transactions(self):
        with TemporaryDirectory() as folder:
            nerve_path = Path(folder) / "nerve_state.sqlite"
            patrol_path = Path(folder) / "patrol_state.sqlite"
            nerve_writable_during_proposal = False
            orig_proposal = nerve._proposal

            def wrapped_proposal(item, path):
                nonlocal nerve_writable_during_proposal
                # nerve_state must already be unlocked when _proposal writes patrol_state.
                with closing(sqlite3.connect(nerve_path, timeout=0.2)) as other:
                    other.execute("BEGIN IMMEDIATE")
                    other.execute("INSERT OR REPLACE INTO fallback_batches VALUES ('probe')")
                    other.commit()
                nerve_writable_during_proposal = True
                return orig_proposal(item, path)

            item = nerve.event("lark_brain_freshness", "lark_update", "id1", "示老师交办", reasons=["重要联系人"])
            with (
                closing(nerve.open_db(nerve_path)) as db,
                patch.object(nerve, "_proposal", side_effect=wrapped_proposal),
            ):
                emitted = nerve._commit(db, "lark_brain_freshness", None, {"messages": 100}, [item], 1000, patrol_path)
            self.assertTrue(nerve_writable_during_proposal)
            self.assertEqual(len(emitted), 1)
            self.assertIn("proposal_id", emitted[0])


class InboxOptimisticAndLivenessTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.now = stamp("10:00")
        self.sent = 0
        self.feishu = Mock(side_effect=self._receipt)
        self.llm = Mock(side_effect=TimeoutError)

    def _receipt(self, args):
        if args[1] == "+messages-send":
            self.sent += 1
            return {"ok": True, "data": {"message_id": f"om_b{self.sent}", "chat_id": inbox.INBOX_CHAT_ID}}
        return {"ok": True, "data": {}}

    def _deadline(self, idx=1, **extra):
        return {
            "kind": "deadline_reminder",
            "fingerprint": f"dl_{idx}",
            "project_id": f"proj_{idx}",
            "project_name": f"项目{idx}",
            "deadline": "2026-12-10",
            "summary": f"准备材料 {idx}",
            **extra,
        }

    def test_awaiting_receipt_recovers_after_short_network_blip(self):
        (cid,) = inbox.ingest_events(self.db, [self._deadline()], now=self.now, llm_fn=self.llm)
        self.feishu.side_effect = [
            TimeoutError(),
            {"ok": True, "data": {"message_id": "om_ok", "chat_id": inbox.INBOX_CHAT_ID}},
            {"ok": True},
        ]
        r1 = inbox.tick(self.db, now=self.now, lark_runner=self.feishu, probe_fn=lambda _: False)
        self.assertEqual(r1["delivery_errors"], [cid])
        self.assertEqual(inbox.get_card_by_message(self.db, cid)["delivery_note"], "awaiting_receipt")
        r2 = inbox.tick(self.db, now=self.now + 60, lark_runner=self.feishu, probe_fn=lambda _: False)
        self.assertEqual(r2["posted"], 1)
        self.assertEqual(r2["delivery_errors"], [])
        row = inbox.get_card_by_message(self.db, cid)
        self.assertEqual(row["status"], "active")
        self.assertEqual(row["message_id"], "om_ok")

    def test_stuck_sending_and_handing_off_auto_recover_in_tick(self):
        c1, c2 = inbox.ingest_events(
            self.db,
            [self._deadline(1, card_kind="send_draft"), self._deadline(2)],
            now=self.now,
            llm_fn=self.llm,
        )
        inbox.tick(self.db, now=self.now, lark_runner=self.feishu, probe_fn=lambda _: False)
        begun_send = inbox.begin_send_draft_optimistic(self.db, c1, now=self.now + 10)
        begun_take = inbox.begin_takeover_optimistic(self.db, c2, now=self.now + 10)
        self.assertEqual(begun_send["card"]["status"], "sending")
        self.assertEqual(begun_send["card_payload"]["header"]["template"], "indigo")
        self.assertEqual(begun_take["card"]["status"], "handing_off")
        self.assertEqual(begun_take["card_payload"]["header"]["template"], "indigo")
        # Not yet stuck at +129s
        r_early = inbox.tick(self.db, now=self.now + 129, lark_runner=self.feishu, probe_fn=lambda _: False)
        self.assertEqual(r_early["recovered_stuck"], 0)
        # Stuck at +130s (>= 120s since updated_at=now+10)
        r_stuck = inbox.tick(self.db, now=self.now + 130, lark_runner=self.feishu, probe_fn=lambda _: False)
        self.assertEqual(r_stuck["recovered_stuck"], 2)
        row1 = inbox.get_card_by_message(self.db, c1)
        row2 = inbox.get_card_by_message(self.db, c2)
        self.assertEqual(row1["status"], "send_uncertain")
        self.assertEqual(inbox.build_card(row1)["header"]["template"], "orange")
        # send_uncertain card has an actionable Orca check button
        check_button = inbox.build_card(row1)["body"]["elements"][-1]
        self.assertEqual((check_button["tag"], check_button["width"]), ("button", "fill"))
        self.assertEqual(check_button["behaviors"][0]["value"]["action"], "takeover")
        self.assertEqual(row2["status"], "active")
        self.assertNotEqual(row2["nonce"], begun_take["nonce"])
        self.assertIn("交接超时", row2["delivery_note"])

    def test_optimistic_takeover_finish_rollback_and_pending_takeovers_both_prefixes(self):
        c1, c2 = inbox.ingest_events(self.db, [self._deadline(1), self._deadline(2)], now=self.now, llm_fn=self.llm)
        inbox.tick(self.db, now=self.now, lark_runner=self.feishu, probe_fn=lambda _: False)

        # Takeover + rollback
        b1 = inbox.begin_takeover_optimistic(self.db, c1, now=self.now + 5)
        rb = inbox.rollback_takeover(self.db, c1, "网络超时", expected_nonce=b1["nonce"], lark_runner=self.feishu)
        self.assertEqual(rb["card"]["status"], "active")
        self.assertIn("网络超时", rb["card_payload"]["body"]["elements"][0]["content"])

        # Takeover + finish with brain error -> records latest_messages_error
        b1_retry = inbox.begin_takeover_optimistic(self.db, c1, expected_nonce=rb["card"]["nonce"], now=self.now + 10)
        fin1 = inbox.finish_takeover(
            self.db,
            c1,
            expected_nonce=b1_retry["nonce"],
            refresh_fn=Mock(side_effect=OSError("down")),
            request_id=f"button:{c1}",
            lark_runner=self.feishu,
        )
        self.assertEqual(fin1["card"]["status"], "handed_off")
        self.assertIn("latest_messages_error", fin1["context"])

        # Comment-triggered takeover is also returned by pending_takeovers(db)
        inbox.build_takeover_context(
            self.db,
            c2,
            trigger_comment="开干",
            refresh_fn=lambda _: [],
            request_id="comment:om_c2",
            lark_runner=self.feishu,
        )
        pending = dict(inbox.pending_takeovers(self.db))
        self.assertEqual(set(pending), {f"button:{c1}", "comment:om_c2"})
        # Legacy 2-arg finish_takeover deletes the takeover record
        inbox.finish_takeover(self.db, "comment:om_c2")
        self.assertEqual(set(dict(inbox.pending_takeovers(self.db))), {f"button:{c1}"})

    def test_optimistic_send_draft_finish_and_rollback(self):
        c1, c2 = inbox.ingest_events(
            self.db,
            [self._deadline(1, card_kind="send_draft"), self._deadline(2, card_kind="send_draft")],
            now=self.now,
            llm_fn=self.llm,
        )
        inbox.tick(self.db, now=self.now, lark_runner=self.feishu, probe_fn=lambda _: False)

        b1 = inbox.begin_send_draft_optimistic(self.db, c1, now=self.now + 5)
        rb = inbox.rollback_send_draft(self.db, c1, "权限不足", expected_nonce=b1["nonce"], lark_runner=self.feishu)
        self.assertEqual(rb["card"]["status"], "active")
        self.assertIn("权限不足", rb["card_payload"]["body"]["elements"][0]["content"])

        b2 = inbox.begin_send_draft_optimistic(self.db, c2, now=self.now + 5)
        done = inbox.finish_send_draft(self.db, c2, sent=True, expected_nonce=b2["nonce"], lark_runner=self.feishu)
        self.assertEqual(done["card"]["status"], "sent")
        self.assertEqual(done["card_payload"]["header"]["template"], "green")

    def test_morning_quiet_release_throttles_to_three_per_tick(self):
        night = stamp("23:35")
        events = [self._deadline(i) for i in range(1, 6)]
        inbox.ingest_events(self.db, events, now=night, llm_fn=self.llm)
        morning = stamp("08:30") + 86400
        r1 = inbox.tick(self.db, now=morning, lark_runner=self.feishu, probe_fn=lambda _: False)
        self.assertEqual(r1["posted"], 3)
        self.assertEqual(r1["throttled"], 2)
        r2 = inbox.tick(self.db, now=morning + 60, lark_runner=self.feishu, probe_fn=lambda _: False)
        self.assertEqual(r2["posted"], 2)
        self.assertEqual(r2["throttled"], 0)

    def test_batched_self_resolved_and_parallel_summarize_and_28kb_cap(self):
        # 3 cards in the same chat -> only 1 lark-brain /messages RPC
        events = [
            {
                "kind": "lark_update",
                "fingerprint": f"f{i}",
                "chat_id": "oc_shared",
                "chat_name": "共享群",
                "topic_id": f"t{i}",
                "sender": "示例同事",
                "summary": f"事项 {i}",
                "message_ts": self.now - 10,
            }
            for i in range(3)
        ]
        active_threads = set()
        barrier = threading.Barrier(3, timeout=2)

        def parallel_llm(prompt, *, timeout):
            active_threads.add(threading.get_ident())
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                pass
            return "摘要"

        inbox.ingest_events(self.db, events, now=self.now, llm_fn=parallel_llm)
        self.assertGreaterEqual(len(active_threads), 2)

        brain_reply = {
            "filters": {"chat_id": "oc_shared"},
            "messages": [
                {"ts": self.now, "chat_id": "oc_shared", "sender_id": inbox.OWNER_ID, "root_id": "t0"},
                {"ts": self.now, "chat_id": "oc_shared", "sender_id": inbox.OWNER_ID, "root_id": "t2"},
            ],
        }
        with patch.object(inbox.patrol_engine, "_brain_request", return_value=brain_reply) as req:
            resolved = inbox.check_self_resolved(self.db, now=self.now + 5)
        self.assertEqual(len(resolved), 2)
        req.assert_called_once()  # Batched!

        huge_card = {
            "card_id": "huge",
            "status": "active",
            "card_kind": "takeover",
            "title": "大卡片",
            "summary": "中" * 15000,
            "nonce": "n",
            "revision": 1,
        }
        built = inbox.build_card(huge_card)
        payload = json.dumps(built, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.assertLessEqual(len(payload), 28_000)
        self.assertIn("内容过长已截断", built["body"]["elements"][0]["content"])


class ApprovalOptimisticAndUiTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        patrol.schema(self.db)
        self.prop = patrol.register_proposal(
            self.db,
            title="发送周报",
            summary="建议今天发给项目群。",
            draft_text="各位好，本周进展如下。",
            target_kind="feishu_group",
            target_id="oc_proj1",
        )
        self.runner = Mock(
            return_value={"ok": True, "data": {"message_id": "om_a1", "chat_id": approval.OWNER_CHAT_ID}}
        )

    def _click(self, action="approve"):
        row = patrol.get_proposal(self.db, self.prop["proposal_id"])
        return {
            "type": "card.action.trigger",
            "host": "im_message",
            "action_tag": "button",
            "operator_id": approval.OWNER_ID,
            "timestamp": str(time.time_ns() // 1_000_000),
            "message_id": row["card_message_id"],
            "chat_id": approval.OWNER_CHAT_ID,
            "action_value": json.dumps({"proposal_id": row["proposal_id"], "action": action, "nonce": row["nonce"]}),
        }

    def test_optimistic_approval_execute_reject_rollback_and_uncertain(self):
        approval.send_approval_card(self.db, self.prop["proposal_id"], lark_runner=self.runner)
        # 1. Begin -> indigo executing card, then explicit rejection rolls back to pending
        begun = approval.begin_approval_optimistic(self.db, self._click("approve"))
        self.assertEqual(begun["status"], "executing")
        self.assertEqual(begun["card"]["header"]["template"], "indigo")
        self.assertIsNotNone(begun["pending_execution"])
        res_rej = approval.finish_approval_async(
            self.db,
            begun["pending_execution"],
            executor=Mock(side_effect=approval.ExplicitRejectionError("机器人不在群内")),
        )
        self.assertTrue(res_rej["rolled_back"])
        self.assertEqual(res_rej["status"], "pending")
        self.assertEqual(res_rej["card"]["header"]["template"], "blue")
        self.assertIn("机器人不在群内", json.dumps(res_rej["card"], ensure_ascii=False))

        # 2. Retry with new nonce -> timeout -> execution_uncertain orange card
        begun2 = approval.begin_approval_optimistic(self.db, self._click("approve"))
        res_unc = approval.finish_approval_async(
            self.db,
            begun2["pending_execution"],
            executor=Mock(side_effect=TimeoutError()),
        )
        self.assertEqual(res_unc["status"], "execution_uncertain")
        self.assertEqual(res_unc["card"]["header"]["template"], "orange")
        self.assertIn("TimeoutError", json.dumps(res_unc["card"], ensure_ascii=False))

    def test_reconcile_stuck_executing_and_color_palette(self):
        approval.send_approval_card(self.db, self.prop["proposal_id"], lark_runner=self.runner)
        approval.begin_approval_optimistic(self.db, self._click("approve"))
        now = int(time.time())
        self.db.execute("UPDATE proposals SET updated_at=? WHERE proposal_id=?", (now - 180, self.prop["proposal_id"]))
        self.db.commit()
        reconciled = approval.reconcile_stuck_executing(self.db, max_age_sec=120, now=now)
        self.assertEqual(reconciled, [self.prop["proposal_id"]])
        self.assertEqual(patrol.get_proposal(self.db, self.prop["proposal_id"])["status"], "execution_uncertain")

        expected_colors = {
            "pending": "blue",
            "executing": "indigo",
            "revising": "turquoise",
            "snoozed": "wathet",
            "executed": "green",
            "execution_uncertain": "orange",
            "dismissed": "grey",
        }
        for st, color in expected_colors.items():
            card = approval.build_approval_card(dict(self.prop, status=st))
            self.assertEqual(card["header"]["template"], color, st)

    def test_delayed_approval_does_not_send_after_reconciliation(self):
        approval.send_approval_card(self.db, self.prop["proposal_id"], lark_runner=self.runner)
        click = self._click("approve")
        begun = approval.begin_approval_optimistic(self.db, click)
        duplicate = approval.begin_approval_optimistic(self.db, click)
        self.assertTrue(duplicate["duplicate"])
        self.assertIsNone(duplicate["pending_execution"])
        approval.reconcile_stuck_executing(self.db, now=int(time.time()) + 121)
        execute = Mock()
        result = approval.finish_approval_async(self.db, begun["pending_execution"], executor=execute)
        self.assertEqual(result["status"], "execution_uncertain")
        execute.assert_not_called()

    def test_approval_preview_cleans_fenced_markdown_and_long_title(self):
        title = "请确认是否向指定的联系人发送这一份修订后的材料"
        card = approval.build_approval_card(
            dict(
                self.prop,
                title=title,
                summary="```md\n## 议程\n待确认\n```",
                draft_text="```\n#### 草稿说明\n会议改到三点",
            )
        )
        self.assertEqual(card["config"], {"update_multi": True, "width_mode": "compact"})
        self.assertEqual(card["header"]["title"]["content"], "需要你确认")
        self.assertEqual(card["header"]["subtitle"]["content"], title)
        summary, draft = [
            el["content"] for el in card["body"]["elements"] if el["tag"] == "markdown" and "text_size" not in el
        ]
        self.assertEqual(summary, "**Pika 说明**\n**议程**\n待确认")
        self.assertEqual(draft, "**待发草稿**\n**草稿说明**\n会议改到三点")


class SentinelBudgetAndWatchdogTests(unittest.TestCase):
    def test_event_watcher_brain_budget_caps_pagination(self):
        previous = 1_700_000_000
        truncated_page = {
            "window": {"start": previous - patrol.BRAIN_OVERLAP, "end": previous + 100},
            "needs_attention": [],
            "groups": [
                {"kind": "messages", "chat_id": "oc_busy", "count": 50, "items": [{"ts": previous + 10, "text": "hi"}]}
            ],
        }
        calls = 0
        fake_now = [1000.0]

        def slow_catch_up(since, timeout=nerve.CATCH_UP_TIMEOUT):
            nonlocal calls
            calls += 1
            fake_now[0] += 130.0  # Simulate first call consuming > 120s budget
            return truncated_page

        with (
            patch.object(patrol, "_brain_request", return_value={"messages": previous + 50}),
            patch.object(nerve, "_catch_up", side_effect=slow_catch_up),
            patch.object(nerve.time, "monotonic", side_effect=lambda: fake_now[0]),
        ):
            _, _, err = nerve._brain({"messages": previous}, previous + 60, False)
        self.assertEqual(calls, 1)
        self.assertEqual(err, "BrainBudgetExceeded")

    def test_sentinel_heartbeat_write_and_watchdog_check(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            hb_path = root / ".pika-feishu/sentinel.heartbeat"
            now = 1_700_000_500.0
            payload = nerve.write_heartbeat(hb_path, last_scan_ok=True, scan_ms=42.7, errors={}, now=now)
            self.assertEqual(payload["scan_ms"], 43)
            self.assertTrue(hb_path.is_file())

            running = subprocess.CompletedProcess([], 0, stdout=f"state = running\npid = {payload['pid']}\n", stderr="")
            with patch.object(watchdog, "run", return_value=running):
                ok = watchdog.sentinel(root, now=now + 30)
                self.assertEqual(ok.status, "ok")
                stale = watchdog.sentinel(root, now=now + 200)
                self.assertEqual(stale.status, "stale")
                self.assertEqual(stale.issues[0].signature, "heartbeat_stale")

            exited = subprocess.CompletedProcess([], 0, stdout="state = exited\n", stderr="")
            with patch.object(watchdog, "run", return_value=exited):
                fail = watchdog.sentinel(root, now=now)
                self.assertEqual(fail.status, "failed")
                self.assertEqual(fail.issues[0].signature, "exited")

    def test_bridge_health_json_avoids_64kb_log_truncation_and_heals_stalled_pump(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            private = root / ".pika-feishu"
            bridge_dir = root / "feishu-bridge"
            private.mkdir()
            bridge_dir.mkdir()
            program = bridge_dir / "bridge.py"
            program.write_text("#!/usr/bin/env python3\n")
            self.enterContext(patch.dict("os.environ", PIKA_LAUNCHAGENTS_DIR=str(bridge_dir)))
            with (bridge_dir / "local.pika.feishu.plist").open("wb") as fh:
                plistlib.dump({"ProgramArguments": ["/usr/bin/python3", str(program), "listen"]}, fh)
            (private / "listener.log").write_text("noise line\n" * 10000, encoding="utf-8")
            lock_path = private / "listener.lock"
            lock_path.write_text("")
            now = 1_700_001_000.0
            health_path = private / "bridge_health.json"
            health_path.write_text(
                json.dumps(
                    {
                        "pid": 4321,
                        "ready_keys": ["im.message.receive_v1", "card.action.trigger"],
                        "pump_heartbeat_ts": now - 10,
                        "progress_heartbeat_ts": now - 10,
                        "last_event_ts": now - 5,
                    }
                ),
                encoding="utf-8",
            )
            launchctl_ok = subprocess.CompletedProcess(
                [],
                0,
                stdout=f"state = running\npid = 4321\narguments = {{\n\t/usr/bin/python3\n\t{program}\n\tlisten\n}}\n",
                stderr="",
            )
            with lock_path.open("wb") as lock_fh:
                fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                with (
                    patch.object(watchdog, "run", return_value=launchctl_ok),
                    patch.object(watchdog, "listener_inventory", return_value={4321: 3600}),
                    patch.object(watchdog.time, "time", return_value=now),
                ):
                    res = watchdog.feishu_bridge(root, heal=False)
                    self.assertEqual(res.status, "ok")
                    self.assertEqual(res.details["health_source"], "bridge_health.json")

                # Now stall pump_heartbeat_ts > 300s -> triggers kickstart -k with cooldown protection
                health_path.write_text(
                    json.dumps(
                        {
                            "pid": 4321,
                            "ready_keys": ["im.message.receive_v1", "card.action.trigger"],
                            "pump_heartbeat_ts": now - 400,
                            "progress_heartbeat_ts": now,
                            "last_event_ts": now - 400,
                        }
                    ),
                    encoding="utf-8",
                )
                kick_calls = []

                def fake_run(*args, **kwargs):
                    if args[:2] == ("launchctl", "kickstart"):
                        kick_calls.append(args)
                        # Simulate recovery after kickstart -k
                        health_path.write_text(
                            json.dumps(
                                {
                                    "pid": 4321,
                                    "ready_keys": ["im.message.receive_v1", "card.action.trigger"],
                                    "pump_heartbeat_ts": now,
                                    "progress_heartbeat_ts": now,
                                    "last_event_ts": now,
                                }
                            ),
                            encoding="utf-8",
                        )
                        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")
                    return launchctl_ok

                with (
                    patch.object(watchdog, "run", side_effect=fake_run),
                    patch.object(watchdog, "listener_inventory", return_value={4321: 3600}),
                    patch.object(watchdog.time, "time", return_value=now),
                ):
                    healed = watchdog.feishu_bridge(root, heal=True)
                    self.assertEqual(healed.status, "healed")
                    self.assertEqual(len(kick_calls), 1)
                    self.assertIn("-k", kick_calls[0])

                    # Stall again within cooldown -> must NOT kickstart -k a second time
                    health_path.write_text(
                        json.dumps(
                            {
                                "pid": 4321,
                                "ready_keys": ["im.message.receive_v1", "card.action.trigger"],
                                "pump_heartbeat_ts": now - 400,
                                "progress_heartbeat_ts": now,
                            }
                        ),
                        encoding="utf-8",
                    )
                    cooled = watchdog.feishu_bridge(root, heal=True)
                    self.assertEqual(cooled.status, "stale")
                    self.assertTrue(cooled.details.get("heal_cooldown"))
                    self.assertEqual(len(kick_calls), 1)


if __name__ == "__main__":
    unittest.main()
