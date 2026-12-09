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
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,'send-image-u1','图片',?,?,NULL)",
                (uncarded, 1800000005, "om_imguncarded"),
            )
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
            self.db.execute(
                "INSERT INTO sent_messages VALUES ('om_float',?,?, 'progress', ?)",
                (T1, "om_single", bridge.OWNER_DM_CHAT),
            )
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,'send-image-k1','图片',?,?,NULL)",
                (T1, 1800000005, "om_imgpost"),
            )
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
                with self.db:
                    for table in (
                        "inbox",
                        "work",
                        "thread_roots",
                        "progress_cards",
                        "progress_posts",
                        "upstream_recoveries",
                    ):
                        if bridge.windows._has_table(self.db, table):
                            self.db.execute(f"DELETE FROM {table}")
                ev1 = _event("om_g1", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread1", content="主任务")
                self.assertTrue(bridge.accepts(ev1, bridge.JOINED, True, True))
                self._seed(T1, ev1, card_mid="om_gc1", worker=worker_ref, ping_at=0.0)
                if mode == "other_thread":
                    ev2 = _event(
                        "om_g2other", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread2", content="别的话题"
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
            self.db.execute("DELETE FROM inbox")
            self.db.execute("DELETE FROM work")
            self.db.execute("DELETE FROM progress_cards")
        ev_ctrl = _event("om_ctrl1", chat_type="group", chat_id=GROUP_CHAT, root_id="om_thread1", content="控制组")
        self._seed(T1, ev_ctrl, card_mid="om_gcctrl", worker="dispatch:ctx_w1", created=1800000000000, ping_at=0.0)
        with self.db:
            self.db.execute(
                "INSERT INTO progress_posts VALUES (?,'send-image-w1','图片',?,?,NULL)",
                (T1, 1800000005, "om_imgworker"),
            )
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


if __name__ == "__main__":
    unittest.main()
