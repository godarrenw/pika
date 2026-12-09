"""Regression tests for godarrenw/pika#28: idle-session orphan reconciliation."""

from __future__ import annotations

import contextlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import bridge
import progress
import progress_monitor
import progress_reconcile


SESSION = "11111111-1111-4111-8111-111111111111"
OTHER_SESSION = "22222222-2222-4222-8222-222222222222"
T1, T2, T3 = "1" * 48, "2" * 48, "3" * 48
GROUP_CHAT = "oc_testgroupalpha"


def _event(
    mid: str, *, chat_type: str = "p2p", chat_id: str | None = None, root_id: str = "", content: str = "任务"
) -> dict:
    ev: dict = {
        "type": bridge.EVENT,
        "message_type": "text",
        "sender_type": "user",
        "chat_type": chat_type,
        "chat_id": chat_id or bridge.OWNER_DM_CHAT,
        "sender_id": bridge.OWNER,
        "message_id": mid,
        "root_id": root_id,
        "create_time": "1800000000000",
        "content": content,
        "mentions": [],
    }
    if chat_type == "group":
        ev["_active_topic"] = True
    return ev


def _make_activity(snapshot: dict):
    def activity(_ticket: str) -> dict:
        return dict(snapshot)

    activity.cache = {}  # type: ignore[attr-defined]
    return activity


class IdleOrphanReconciliationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.private = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.stack.enter_context(
            patch.multiple(
                bridge, PRIVATE=self.private, _DEFAULT_PRIVATE=self.private, CONFIG=self.private / "bridge.json"
            )
        )
        self.stack.enter_context(patch.dict("os.environ", {"HOME": str(self.private)}))
        self.stack.enter_context(
            patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True})
        )
        self.stack.enter_context(patch.object(bridge, "verify_identity"))
        self.stack.enter_context(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.stack.enter_context(patch.object(bridge.task_goal, "ask_magpie", side_effect=lambda _, fb: fb))
        self.finish_typing = self.stack.enter_context(patch.object(bridge, "finish_typing"))
        self.db = self.stack.enter_context(contextlib.closing(bridge.open_bridge()))

    def _seed(
        self,
        ticket: str,
        event: dict,
        *,
        state: str = "claimed",
        owner_chat: str = SESSION,
        worker: str | None = None,
        created: int = 1800000000000,
        card_mid: str | None = None,
        ping_at: float = 1800000050.0,
    ) -> None:
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)",
                (ticket, event["message_id"], json.dumps(event), state),
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)
            self.db.execute(
                "UPDATE work SET owner_chat=?, worker=?, created=? WHERE ticket=?",
                (owner_chat, worker, created, ticket),
            )
            if card_mid is not None:
                bridge.progress.schema(self.db)
                bridge.progress_columns(self.db)
                self.db.execute(
                    "INSERT INTO progress_cards(ticket,mode,card,stage,ping_at,task_summary) VALUES (?,'card',?,?,?,?)",
                    (ticket, card_mid, progress.FIRST_CARD_TEXT, ping_at, event["content"]),
                )

    def _patch_collector(self) -> tuple[list[dict], object]:
        patched: list[dict] = []

        def fake_cli(argv: list[str], _env: dict, **_kw: object) -> bytes:
            if "patch" in argv:
                patched.append(json.loads(json.loads(argv[argv.index("--data") + 1])["content"]))
            return b'{"ok":true,"data":{"message_id":"om_unexpected"}}'

        return patched, fake_cli

    def _run_quiet(self, snapshot: dict, *, now: float, fake_cli: object | None = None) -> None:
        cli = fake_cli or (lambda *_a, **_kw: b'{"ok":true,"data":{}}')
        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=cli),
            patch.object(progress_monitor.time, "time", return_value=now),
        ):
            bridge.quiet_updates(self.db, _make_activity(snapshot))

    def test_burst_asset_and_newer_done_thread_reply_reconciles_green_immediately(self) -> None:
        ev1 = _event("om_root1", chat_type="group", chat_id=GROUP_CHAT, content="先出图")
        self._seed(T1, ev1, card_mid="om_card1", ping_at=1800000070.0, created=1800000000000)
        self._seed(
            T2,
            _event("om_reply2", chat_type="group", chat_id=GROUP_CHAT, root_id="om_root1", content="补图"),
            state="done",
            created=1800000001000,
        )
        with self.db:
            bridge.sent_schema(self.db)
            self.db.execute(
                "INSERT INTO sent_messages VALUES ('om_img1',?,?, 'send-image', ?)", (T1, "om_root1", GROUP_CHAT)
            )
            self.db.execute("CREATE TABLE IF NOT EXISTS notices(ticket TEXT, digest TEXT, PRIMARY KEY(ticket,digest))")
            self.db.execute("INSERT INTO notices VALUES (?, 'd1')", (T1,))
        patched, fake_cli = self._patch_collector()
        self._run_quiet(
            {"session_idle_seconds": 5.0, "session_has_pending_work": False}, now=1800000010.0, fake_cli=fake_cli
        )
        self.assertEqual(len(patched), 1)
        self.assertEqual(patched[0]["header"]["template"], "green")
        self.assertIn(progress_reconcile.STAGE_ASSET_AND_SUPERSEDED, json.dumps(patched[0], ensure_ascii=False))
        self.assertEqual(
            self.db.execute("SELECT state,event FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("done", "{}")
        )
        self.assertIsNone(self.db.execute("SELECT 1 FROM notices WHERE ticket=?", (T1,)).fetchone())
        self.finish_typing.assert_called_once_with(self.db, T1)

    def test_superseded_without_asset_and_uncarded_orphans_reconcile(self) -> None:
        self._seed(
            T1, _event("om_dm1", content="第一问"), card_mid="om_cardsup", ping_at=1800000070.0, created=1800000000000
        )
        self._seed(T2, _event("om_dm2", content="第二问"), state="done", created=1800000002000)
        patched, fake_cli = self._patch_collector()
        self._run_quiet(
            {"session_idle_seconds": 1.0, "session_has_pending_work": False}, now=1800000010.0, fake_cli=fake_cli
        )
        self.assertEqual(len(patched), 1)
        self.assertEqual(patched[0]["header"]["template"], "green")
        self.assertIn(progress_reconcile.STAGE_SUPERSEDED, json.dumps(patched[0], ensure_ascii=False))
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("done",))

        self._seed(T3, _event("om_dm3", content="未建卡旧问"), state="claimed", created=1800000001000)
        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=AssertionError("must not send card")),
            patch.object(progress_monitor.time, "time", return_value=1800000020.0),
        ):
            bridge.automatic_first_cards(
                self.db, _make_activity({"session_idle_seconds": 1.0, "session_has_pending_work": False})
            )
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T3,)).fetchone(), ("done",))
        self.assertIsNone(self.db.execute("SELECT 1 FROM progress_posts WHERE ticket=?", (T3,)).fetchone())

        uncarded = "4" * 48
        self._seed(uncarded, _event("om_dm4", content="未建卡单图"), state="claimed", created=1800000000000)
        with self.db:
            bridge.progress.schema(self.db)
            sql_post = "INSERT INTO progress_posts VALUES (?,'send-image-u1','图片',?,?,NULL)"
            self.db.execute(sql_post, (uncarded, 1800000005, "om_imguncarded"))
        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=AssertionError("must not send card")),
            patch.object(progress_monitor.time, "time", return_value=1800000040.0),
        ):
            bridge.automatic_first_cards(
                self.db, _make_activity({"session_idle_seconds": 0.0, "session_has_pending_work": False})
            )
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (uncarded,)).fetchone(), ("done",))

    def test_single_ticket_asset_grace_zero_idle_fallback_and_progress_dest_ignored(self) -> None:
        self._seed(
            T1, _event("om_single", content="画一张图"), card_mid="om_cardimg", ping_at=0.0, created=1800000000000
        )
        with self.db:
            bridge.sent_schema(self.db)
            sql_sent = "INSERT INTO sent_messages VALUES ('om_float',?,?, 'progress', ?)"
            self.db.execute(sql_sent, (T1, "om_single", bridge.OWNER_DM_CHAT))
            sql_img = "INSERT INTO progress_posts VALUES (?,'send-image-k1','图片',?,?,NULL)"
            self.db.execute(sql_img, (T1, 1800000005, "om_imgpost"))
        patched, fake_cli = self._patch_collector()
        self._run_quiet(
            {"session_idle_seconds": 10.0, "session_has_pending_work": False}, now=1800000015.0, fake_cli=fake_cli
        )
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("claimed",))
        self.assertEqual(len(patched), 1)
        self.assertEqual(patched[0]["header"]["template"], "blue")
        self._run_quiet(
            {"session_idle_seconds": 0.0, "session_has_pending_work": False}, now=1800000040.0, fake_cli=fake_cli
        )
        self.assertEqual(patched[-1]["header"]["template"], "green")
        self.assertIn(progress_reconcile.STAGE_ASSET_IDLE, json.dumps(patched[-1], ensure_ascii=False))
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("done",))

        self._seed(T2, _event("om_floatonly", content="仅浮标"), card_mid="om_c2", ping_at=0.0, created=1800000000000)
        with self.db:
            self.db.execute(
                "INSERT INTO sent_messages VALUES ('om_f2',?,?, 'progress', ?)",
                (T2, "om_floatonly", bridge.OWNER_DM_CHAT),
            )
        self._run_quiet(
            {"session_idle_seconds": 120.0, "session_has_pending_work": False}, now=1800000120.0, fake_cli=fake_cli
        )
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T2,)).fetchone(), ("claimed",))

    def test_reconciliation_safety_guards_and_bound_worker_grace(self) -> None:
        guards = (
            ("working", {"session_idle_seconds": None, "session_has_pending_work": True}, None, None),
            ("queued", {"session_idle_seconds": 40.0, "session_has_pending_work": True}, None, None),
            ("bg_active", {"session_idle_seconds": 40.0, "worker_active": True}, None, None),
            ("unknown", {"session_idle_seconds": 40.0, "worker_activity_unknown": True}, None, None),
            ("net_err", {"session_idle_seconds": 40.0, "upstream_network_error": True}, None, None),
            ("silent_stall", {"session_idle_seconds": 40.0, "silent_stall": True}, None, None),
            ("pending_recovery", {"session_idle_seconds": 40.0}, "recovery", None),
            ("unseen_supplement", {"session_idle_seconds": 40.0}, "supplement", None),
            ("other_thread", {"session_idle_seconds": 40.0}, "other_thread", None),
            ("other_session", {"session_idle_seconds": 40.0}, "other_session", None),
            ("malformed_scope", {"session_idle_seconds": 40.0}, "malformed_scope", None),
            ("bound_worker_under_60s", {"session_idle_seconds": 20.0}, "bound_worker", "dispatch:ctx_w1"),
        )
        for label, live_snap, mode, worker_ref in guards:
            with self.subTest(guard=label):
                tables = ("inbox", "work", "thread_roots", "progress_cards", "progress_posts", "upstream_recoveries")
                with self.db:
                    for table in tables:
                        if bridge.windows._has_table(self.db, table):
                            self.db.execute(f"DELETE FROM {table}")
                ev1 = _event("om_g1", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread1", content="主任务")
                self.assertTrue(bridge.accepts(ev1, bridge.JOINED, True, True))
                self._seed(T1, ev1, card_mid="om_gc1", worker=worker_ref, ping_at=0.0)
                if mode == "other_thread":
                    ev2 = _event(
                        "om_g2other", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread2", content="别话题"
                    )
                    self._seed(T2, ev2, state="done", created=1800000002000)
                elif mode == "other_session":
                    ev2 = _event("om_g2", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread1", content="他窗")
                    self._seed(T2, ev2, state="done", owner_chat=OTHER_SESSION, created=1800000002000)
                else:
                    ev2 = _event("om_g2", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread1", content="后续")
                    self._seed(T2, ev2, state="done", created=1800000002000)
                if mode == "malformed_scope":
                    with self.db:
                        self.db.execute("UPDATE work SET scope='not-json' WHERE ticket=?", (T2,))
                if mode == "recovery":
                    progress_monitor.recovery_schema(self.db)
                    with self.db:
                        self.db.execute(
                            "INSERT INTO upstream_recoveries(ticket,stage,next_retry_at,updated_at) VALUES (?,'retry_scheduled',9999999999,0)",
                            (T1,),
                        )
                if mode == "supplement":
                    with self.db:
                        self.db.execute(
                            "INSERT INTO work(ticket,mid,scope,created,question,owner_chat,parent,seen) VALUES (?,?,?,?,?,?,?,0)",
                            (
                                T3,
                                "om_sup",
                                json.dumps(["group", GROUP_CHAT, "om_thread1"]),
                                1800000003000,
                                "补充",
                                SESSION,
                                T1,
                            ),
                        )
                self._run_quiet(live_snap, now=1800000100.0)
                self.assertEqual(
                    self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("claimed",)
                )

        # Positive control + bound-worker asset grace (60s) + abnormal terminal precedence.
        with self.db:
            for table in ("inbox", "work", "progress_cards"):
                self.db.execute(f"DELETE FROM {table}")
        ev_ctrl = _event("om_ctrl1", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread1", content="控制组")
        self._seed(T1, ev_ctrl, card_mid="om_gcctrl", worker="dispatch:ctx_w1", created=1800000000000, ping_at=0.0)
        with self.db:
            sql_w = "INSERT INTO progress_posts VALUES (?,'send-image-w1','图片',?,?,NULL)"
            self.db.execute(sql_w, (T1, 1800000005, "om_imgworker"))
        patched, fake_cli = self._patch_collector()
        self._run_quiet({"session_idle_seconds": 45.0}, now=1800000050.0, fake_cli=fake_cli)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("claimed",))
        self._run_quiet({"session_idle_seconds": 65.0}, now=1800000070.0, fake_cli=fake_cli)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("done",))
        self.assertEqual(patched[-1]["header"]["template"], "green")

        with self.db:
            for table in ("inbox", "work", "progress_cards"):
                self.db.execute(f"DELETE FROM {table}")
        self._seed(T1, _event("om_ab1", content="异常"), card_mid="om_abcard", ping_at=0.0)
        self._seed(T2, _event("om_ab2", content="后续"), state="done", created=1800000002000)
        self._run_quiet(
            {"worker_terminal_state": "failed", "session_idle_seconds": 40.0}, now=1800000100.0, fake_cli=fake_cli
        )
        self.assertEqual(patched[-1]["header"]["template"], "orange")
        self.assertIn("处理已中断", json.dumps(patched[-1], ensure_ascii=False))

    def test_marker_shortcut_requires_valid_scopes_on_both_sides(self) -> None:
        bridge.windows.schema(self.db)
        bridge.progress.schema(self.db)
        ev_a = _event("om_mka", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thrA", content="票据A")
        ev_b = _event("om_mkb", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thrB", content="票据B")
        invalid_cases = (
            ("a_null_scope", None, json.dumps(["group", GROUP_CHAT, "om_thrB"])),
            ("a_bad_json", "not-json", json.dumps(["group", GROUP_CHAT, "om_thrB"])),
            ("b_bad_json", json.dumps(["group", GROUP_CHAT, "om_thrA"]), "not-json"),
            (
                "diff_threads_same_marker",
                json.dumps(["group", GROUP_CHAT, "om_thrA"]),
                json.dumps(["group", GROUP_CHAT, "om_thrB"]),
            ),
        )
        for label, scope_a, scope_b in invalid_cases:
            with self.subTest(case=label):
                with self.db:
                    for tbl in ("inbox", "work", "progress_cards", "routes"):
                        self.db.execute(f"DELETE FROM {tbl}")
                self._seed(T1, ev_a, card_mid="om_cmka", ping_at=0.0, created=1800000000000)
                self._seed(T2, ev_b, state="done", created=1800000002000)
                with self.db:
                    self.db.execute("UPDATE work SET scope=? WHERE ticket=?", (scope_a, T1))
                    self.db.execute("UPDATE work SET scope=? WHERE ticket=?", (scope_b, T2))
                    for tk, brief in ((T1, "A"), (T2, "B")):
                        sql = "INSERT INTO routes(ticket,marker,method,created,brief) VALUES (?,'mk_shared','new',1,?)"
                        self.db.execute(sql, (tk, brief))
                self._run_quiet({"session_idle_seconds": 40.0}, now=1800000100.0)
                self.assertEqual(
                    self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("claimed",)
                )

        with self.db:
            self.db.execute(
                "UPDATE work SET scope=? WHERE ticket=?", (json.dumps(["group", GROUP_CHAT, "om_thrA"]), T2)
            )
        patched, fake_cli = self._patch_collector()
        self._run_quiet({"session_idle_seconds": 40.0}, now=1800000100.0, fake_cli=fake_cli)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("done",))
        self.assertEqual(patched[-1]["header"]["template"], "green")
        self.assertIn(progress_reconcile.STAGE_SUPERSEDED, json.dumps(patched[-1], ensure_ascii=False))

        # Confirmed-asset branch also fails closed when scope is NULL/invalid, across carded & uncarded paths.
        ev3 = _event("om_mkc", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thrC", content="附件图")
        self._seed(T3, ev3, card_mid="om_cmkc", ping_at=0.0, created=1800000003000)
        with self.db:
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,'send-image-inv','图片',?,?,NULL)", (T3, 1800000005, "om_imginv")
            )
        for bad_scope in (None, "not-json"):
            with self.subTest(asset_invalid_scope=str(bad_scope)):
                with self.db:
                    self.db.execute("UPDATE work SET scope=? WHERE ticket=?", (bad_scope, T3))
                self.assertFalse(
                    progress_reconcile.reconcile_uncarded_orphan(bridge, self.db, T3, {"session_idle_seconds": 40.0})
                )
                self._run_quiet({"session_idle_seconds": 40.0}, now=1800000100.0)
                row = self.db.execute("SELECT state,event FROM inbox WHERE ticket=?", (T3,)).fetchone()
                self.assertEqual((row[0], json.loads(row[1])["message_id"]), ("claimed", "om_mkc"))
        with self.db:
            self.db.execute(
                "UPDATE work SET scope=? WHERE ticket=?", (json.dumps(["group", GROUP_CHAT, "om_thrC"]), T3)
            )
        self._run_quiet({"session_idle_seconds": 40.0}, now=1800000100.0, fake_cli=fake_cli)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T3,)).fetchone(), ("done",))
        self.assertIn(progress_reconcile.STAGE_ASSET_IDLE, json.dumps(patched[-1], ensure_ascii=False))

    def test_close_orphan_inbox_and_supplement_link_mutually_exclusive(self) -> None:
        ev1 = _event("om_par1", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thrrace", content="父任务")
        ev2 = _event("om_don2", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thrrace", content="后续")
        self._seed(T1, ev1, card_mid="om_cpar", ping_at=0.0, created=1800000000000)
        self._seed(T2, ev2, state="done", created=1800000001000)
        self.assertIsNotNone(
            progress_reconcile.find_orphan_reconciliation(bridge, self.db, T1, {"session_idle_seconds": 40.0})
        )

        # Concurrent unread supplement arriving after decision check blocks closing UPDATE atomically.
        orig_find = progress_reconcile.find_orphan_reconciliation

        def inject_unseen_child(*args: object, **kwargs: object) -> object:
            decision = orig_find(*args, **kwargs)  # type: ignore[arg-type]
            self.assertIsNotNone(decision)
            sup_row = (
                T3,
                "om_suprace",
                json.dumps(["group", GROUP_CHAT, "om_thrrace"]),
                1800000002000,
                "补充",
                SESSION,
                T1,
            )
            with self.db:
                self.db.execute(
                    "INSERT INTO work(ticket,mid,scope,created,question,owner_chat,parent,seen) VALUES (?,?,?,?,?,?,?,0)",
                    sup_row,
                )
            return decision

        with patch.object(progress_reconcile, "find_orphan_reconciliation", side_effect=inject_unseen_child):
            self.assertFalse(
                progress_reconcile.reconcile_orphan_ticket(bridge, self.db, T1, ev1, {"session_idle_seconds": 40.0})
            )
        row_t1 = self.db.execute("SELECT state,event FROM inbox WHERE ticket=?", (T1,)).fetchone()
        self.assertEqual(row_t1[0], "claimed")
        self.assertEqual(json.loads(row_t1[1])["message_id"], "om_par1")

        # Race on conversation.forward: if parent closes concurrently before BEGIN IMMEDIATE, linking rolls back.
        with self.db:
            self.db.execute("DELETE FROM work WHERE ticket=?", (T3,))
        sup_ev = _event("om_supfwd", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thrrace", content="补充继续")
        sup_ev["create_time"] = "1800000003000"
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)",
                (T3, "om_supfwd", json.dumps(sup_ev), "queued"),
            )
            bridge.conversation.register(self.db, T3, sup_ev, bridge.OWNER_SCOPE)
            loc = bridge.conversation.location(self.db, sup_ev, bridge.OWNER_SCOPE)
        bridge.windows.schema(self.db)
        bridge.choices.schema(self.db)
        self.db.commit()

        def close_from_other_conn() -> None:
            with contextlib.closing(bridge.open_bridge()) as conn2, conn2:
                self.assertTrue(progress_reconcile._close_orphan_inbox(bridge, conn2, T1))

        with self.assertRaises(ValueError):
            bridge.conversation.forward(self.db, T3, sup_ev, loc, "om_par1", None, close_from_other_conn)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("done",))
        self.assertIsNone(self.db.execute("SELECT parent FROM work WHERE ticket=?", (T3,)).fetchone()[0])
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T3,)).fetchone(), ("queued",))

        # Runtime link_supplement path also refuses a closed parent.
        with patch.object(bridge, "_runtime_wake", object()):
            self.assertFalse(bridge.link_supplement(self.db, T3, sup_ev, related=True))
        self.assertIsNone(self.db.execute("SELECT parent FROM work WHERE ticket=?", (T3,)).fetchone()[0])

    def test_uncarded_bound_worker_blocks_failed_terminal_and_allows_completed(self) -> None:
        ev_fail = _event("om_ufail", content="未建卡失败worker")
        self._seed(T1, ev_fail, state="claimed", worker="dispatch:ctx_wf", created=1800000000000)
        bridge.progress.schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,'send-image-uf','图片',?,?,NULL)",
                (T1, 1800000005, "om_imguf"),
            )
        sent: list[list[str]] = []

        def record_cli(argv: list[str], _env: dict, **_kw: object) -> bytes:
            sent.append(argv)
            return b'{"ok":true,"data":{"message_id":"om_firstfail"}}'

        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=record_cli),
            patch.object(progress_monitor.time, "time", return_value=1800000070.0),
        ):
            bridge.automatic_first_cards(
                self.db,
                _make_activity({"worker_terminal_state": "failed", "session_idle_seconds": 65.0}),
            )
        self.assertEqual(len(sent), 1)
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T1,)).fetchone(), ("claimed",))

        self._seed(T2, _event("om_uok", content="未建卡正常完成"), state="claimed", worker="dispatch:ctx_wok")
        with self.db:
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,'send-image-uo','图片',?,?,NULL)",
                (T2, 1800000005, "om_imguo"),
            )
        with (
            patch.object(bridge.feishu_direct, "cli_check_output", side_effect=AssertionError("must not send card")),
            patch.object(progress_monitor.time, "time", return_value=1800000070.0),
        ):
            bridge.automatic_first_cards(
                self.db,
                _make_activity({"worker_terminal_state": "completed", "session_idle_seconds": 65.0}),
            )
        self.assertEqual(self.db.execute("SELECT state FROM inbox WHERE ticket=?", (T2,)).fetchone(), ("done",))


if __name__ == "__main__":
    unittest.main()
