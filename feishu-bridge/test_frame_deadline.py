"""Regression tests for frame intake deadline under SQLite write-lock contention."""

from concurrent.futures import TimeoutError as FutureTimeout
import contextlib
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import bridge


class FrameDeadlineContentionTest(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.enter = self.stack.enter_context
        self.root = Path(self.enter(tempfile.TemporaryDirectory()))
        self.enter(patch.object(bridge, "PRIVATE", self.root))
        self.enter(patch.object(bridge, "CONFIG", self.root / "bridge.json"))
        self.enter(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.enter(patch.object(bridge, "verify_identity"))
        self.stack.callback(bridge._store.close)
        bridge.CONFIG.write_text(json.dumps({"group": bridge.JOINED, "owner_dm": True}))
        self.event = dict(
            type=bridge.EVENT,
            sender_type="user",
            sender_id=bridge.OWNER,
            chat_type="group",
            chat_id="oc_first",
            message_type="text",
            message_id="om_first",
            mentions=[{"id": bridge.BOT}],
            content="/status",
            create_time=str(time.time_ns() // 1_000_000),
        )

    def test_frame_deadline_tolerates_transient_write_lock_contention(self):
        self.assertGreaterEqual(bridge._FRAME_DEADLINE, 0.25)
        self.assertLessEqual(bridge._FRAME_DEADLINE, 0.5)
        now = [100.0]
        self.enter(patch.object(bridge.time, "monotonic", side_effect=lambda: now[0]))
        self.enter(patch.object(bridge.bridge_store.time, "monotonic", side_effect=lambda: now[0]))

        with contextlib.closing(bridge.open_bridge()) as db:
            # Warm the main thread's resident connection before introducing lock contention.
            with bridge.resident_bridge():
                pass
            self.enter(patch.object(bridge, "_acks", Mock()))
            wake = threading.Event()
            start = int(self.event["create_time"]) - 1000
            orig_execute = bridge.bridge_store.Connection.execute

            for label, fn in (
                ("message", lambda: bridge.receive_message_frame(self.event, start, wake)),
                (
                    "aux",
                    lambda: bridge.accept_aux_frame(
                        bridge.feishu_direct.REACTION_EVENT,
                        {
                            "event_id": "evt_reaction_1",
                            "message_id": "om_first",
                            "reaction_type": {"emoji_type": "THUMBSUP"},
                        },
                    ),
                ),
            ):
                with self.subTest(frame=label):
                    locked = threading.Event()
                    contending = threading.Event()
                    recorded = {}
                    start_mono = now[0]

                    def hold_write_lock():
                        with contextlib.closing(bridge.open_bridge()) as writer:
                            writer.execute("BEGIN IMMEDIATE")
                            locked.set()
                            try:
                                contending.wait(2)
                            finally:
                                writer.rollback()

                    def spy_execute(conn, *args, **kwargs):
                        sql = args[0].lstrip().upper() if args and isinstance(args[0], str) else ""
                        if (
                            threading.current_thread() is threading.main_thread()
                            and sql.startswith(("BEGIN IMMEDIATE", "INSERT", "UPDATE", "DELETE"))
                            and not contending.is_set()
                        ):
                            saved_deadline = conn.deadline
                            recorded["deadline"] = saved_deadline
                            recorded["initial_ms"] = bridge.bridge_store.remaining_ms(saved_deadline)
                            # Probe with busy_timeout=0 while the holder still holds the lock to prove
                            # the write genuinely hits SQLite lock contention before waiting.
                            conn.deadline = None
                            sqlite3.Connection.execute(conn, "PRAGMA busy_timeout=0")
                            try:
                                try:
                                    orig_execute(conn, *args, **kwargs)
                                except sqlite3.OperationalError as exc:
                                    if not bridge.bridge_store.is_lock_error(exc):
                                        raise
                                    recorded["contended"] = True
                                else:
                                    raise AssertionError(f"Expected write-lock contention for {label}")
                            finally:
                                conn.deadline = saved_deadline
                            now[0] += 0.08
                            recorded["after_wait_ms"] = bridge.bridge_store.remaining_ms(saved_deadline)
                            contending.set()
                        return orig_execute(conn, *args, **kwargs)

                    holder = threading.Thread(target=hold_write_lock, daemon=True)
                    holder.start()
                    try:
                        self.assertTrue(locked.wait(2))
                        with patch.object(bridge.bridge_store.Connection, "execute", spy_execute):
                            fn()
                    finally:
                        contending.set()
                        holder.join(timeout=2)
                    self.assertFalse(holder.is_alive())
                    self.assertTrue(recorded.get("contended"))
                    self.assertAlmostEqual(recorded["deadline"], start_mono + bridge._FRAME_DEADLINE)
                    self.assertAlmostEqual(recorded["initial_ms"], round(bridge._FRAME_DEADLINE * 1000), delta=1)
                    self.assertAlmostEqual(
                        recorded["after_wait_ms"], round((bridge._FRAME_DEADLINE - 0.08) * 1000), delta=1
                    )

            self.assertEqual(db.execute("SELECT mid,state FROM inbox").fetchall(), [("om_first", "intake")])
            self.assertEqual(
                db.execute("SELECT kind,id,state FROM intake_frames WHERE id=?", ("evt_reaction_1",)).fetchall(),
                [(bridge.feishu_direct.REACTION_EVENT, "evt_reaction_1", "pending")],
            )

    def test_receive_native_card_frame_keeps_ack_deadline(self):
        now = [200.0]
        self.enter(patch.object(bridge.time, "monotonic", side_effect=lambda: now[0]))
        future = Mock()
        future.result.side_effect = FutureTimeout()
        future.cancel.return_value = True
        with (
            bridge.listener_lifecycle() as runtime,
            patch.object(runtime.card_intake, "submit", return_value=future) as submit,
        ):
            with self.assertRaises(bridge.IntakeBusy):
                bridge.receive_native_card_frame({}, 0, threading.Event(), Mock())
        self.assertAlmostEqual(submit.call_args.kwargs["deadline"], now[0] + bridge.card_callbacks._ACK_SECONDS)
        self.assertAlmostEqual(future.result.call_args.kwargs["timeout"], bridge.card_callbacks._ACK_SECONDS)
