"""Regression tests for frame intake deadline under SQLite write-lock contention."""

import contextlib
import json
from pathlib import Path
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
        with contextlib.closing(bridge.open_bridge()) as db:
            self.enter(patch.object(bridge, "_acks", Mock()))
            wake = threading.Event()
            start = int(self.event["create_time"]) - 1000

            def hold_write_lock(locked_event, release_event):
                with contextlib.closing(bridge.open_bridge()) as writer:
                    writer.execute("BEGIN IMMEDIATE")
                    locked_event.set()
                    release_event.wait(2)
                    writer.rollback()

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
                    release = threading.Event()
                    holder = threading.Thread(target=hold_write_lock, args=(locked, release), daemon=True)
                    holder.start()
                    self.assertTrue(locked.wait(2))
                    timer = threading.Timer(0.08, release.set)
                    timer.start()
                    try:
                        fn()
                    finally:
                        release.set()
                        timer.cancel()
                        holder.join(timeout=2)
                    self.assertFalse(holder.is_alive())

            self.assertEqual(db.execute("SELECT mid,state FROM inbox").fetchall(), [("om_first", "intake")])
            self.assertEqual(
                db.execute("SELECT kind,id,state FROM intake_frames WHERE id=?", ("evt_reaction_1",)).fetchall(),
                [(bridge.feishu_direct.REACTION_EVENT, "evt_reaction_1", "pending")],
            )
