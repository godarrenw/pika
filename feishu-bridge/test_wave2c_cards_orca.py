"""Exercise the callback, health file, and Orca read/launch hot paths in isolation."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

import bridge
import card_callbacks
import control_status
import fastpath
import hotpool
import orca_runtime
import progress_monitor
import telemetry
from tools import pika_observability, state_files
import windows


TICKET_A, TICKET_B = "a" * 48, "b" * 48


def p95(samples):
    return sorted(samples)[(95 * len(samples) + 99) // 100 - 1]


class Wave2CCardsOrcaTest(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.private = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.object(bridge, "PRIVATE", self.private))
        stack.enter_context(patch.object(bridge, "_health", dict(ready_keys=[], warnings=[])))
        stack.enter_context(patch.object(orca_runtime, "snapshots", orca_runtime.SnapshotCache()))
        stack.enter_context(
            patch.object(
                telemetry, "_history_log", pika_observability.Observability("orca-telemetry", private_dir=self.private)
            )
        )
        stack.callback(card_callbacks.flush_ack_logs)
        self.db = stack.enter_context(closing(bridge.open_bridge()))
        self.path = self.private / "bridge.sqlite"
        self.wake = threading.Event()

    def seed_cards(self):
        with self.db:
            for ticket, mid in ((TICKET_A, "om_a"), (TICKET_B, "om_b")):
                origin = dict(
                    chat_type="p2p",
                    chat_id=bridge.OWNER_DM_CHAT,
                    sender_id=bridge.OWNER,
                    message_id=mid,
                    content="核对版本",
                )
                self.db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (ticket, mid, json.dumps(origin)),
                )
                self.db.execute(
                    "INSERT INTO progress_cards(ticket,mode,card,stage) VALUES (?,'card',?,'处理中')", (ticket, mid)
                )
                self.db.execute(
                    "INSERT INTO progress_posts(ticket,kind,body,reserved,mid) VALUES (?,'card','',0,?)", (ticket, mid)
                )

    def event(self, ticket, number):
        return dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            operator_id=bridge.OWNER,
            chat_id=bridge.OWNER_DM_CHAT,
            message_id="om_a" if ticket == TICKET_A else "om_b",
            timestamp=str(time.time_ns() // 1_000_000),
            event_id=f"event_{number}",
            action_value={"action": "refresh", "ticket": ticket},
        )

    def ack(self, event, completions):
        return card_callbacks.receive_native_card(bridge, event, 0, self.wake, completions.append)

    def test_busy_writer_ack_is_under_50ms_and_reuses_connection(self):
        self.seed_cards()
        self.db.execute("PRAGMA user_version=0")  # A stale migration must not run on the ACK thread.
        self.db.execute("BEGIN IMMEDIATE")
        completions = []
        elapsed = []
        with patch.object(card_callbacks, "_connect_existing", wraps=card_callbacks._connect_existing) as opened:
            for idx in range(40):
                started = time.perf_counter()
                with self.assertRaises(sqlite3.OperationalError):
                    self.ack(self.event(TICKET_A, idx), completions)
                elapsed.append((time.perf_counter() - started) * 1000)
            opened.assert_called_once_with(self.path, 0)
        self.db.rollback()
        self.assertEqual(completions, [])
        self.assertLess(p95(elapsed), 50)
        self.assertLess(max(elapsed), 50)
        print(f"busy writer ACK p95={p95(elapsed):.3f}ms max={max(elapsed):.3f}ms n={len(elapsed)}")

    def test_busy_ticket_guard_defers_before_queueing(self):
        self.seed_cards()
        completions = []
        with bridge.ticket_guard(self.db, TICKET_A):
            started = time.perf_counter()
            self.assertEqual(self.ack(self.event(TICKET_A, 0), completions), card_callbacks._PROGRESS_BUSY)
            elapsed = (time.perf_counter() - started) * 1000
        self.assertEqual(completions, [])
        self.assertLess(elapsed, 50)

    def test_four_slow_clicks_on_a_leave_a_worker_for_b(self):
        self.seed_cards()
        started_a, completed_b, release_a = (threading.Event() for _ in range(3))
        a_guard_free = []
        completions = []

        def remote_patch(mid, *_args, **_kwargs):
            if mid == "om_a":
                with closing(sqlite3.connect(self.path, timeout=0)) as conn:
                    with bridge.ticket_guard(conn, TICKET_A, blocking=False) as free:
                        a_guard_free.append(free)
                        conn.execute("BEGIN IMMEDIATE")
                        conn.rollback()
                started_a.set()
                release_a.wait(3)
            else:
                completed_b.set()

        with (
            ThreadPoolExecutor(max_workers=4) as workers,
            patch.object(bridge, "_callbacks", workers),
            patch.object(bridge.progress, "patch_card", side_effect=remote_patch) as patch_card,
            patch.object(bridge, "progress_context", return_value={}),
            patch.object(bridge, "environment", return_value={}),
        ):
            try:
                self.assertEqual(self.ack(self.event(TICKET_A, 0), completions)["toast"]["type"], "info")
                first = completions.pop()()
                self.assertTrue(started_a.wait(1))
                for idx in range(1, 4):
                    self.assertEqual(self.ack(self.event(TICKET_A, idx), completions), card_callbacks._PROGRESS_BUSY)
                self.assertEqual(completions, [])
                started = time.perf_counter()
                self.ack(self.event(TICKET_B, 4), completions)
                second = completions.pop()()
                self.assertTrue(completed_b.wait(1))
                elapsed = (time.perf_counter() - started) * 1000
                second.result(1)
                self.assertFalse(first.done())
                self.assertEqual(a_guard_free, [True])
                print(f"ticket B reached remote patch in {elapsed:.3f}ms while A was blocked")
            finally:
                release_a.set()
        self.assertEqual(patch_card.call_count, 2)
        self.assertEqual(self.db.execute("SELECT expires_at FROM progress_card_operations").fetchall(), [(0,), (0,)])

    def test_refresh_requeues_final_patch_if_ticket_finishes_during_remote_io(self):
        self.seed_cards()
        queue = []

        def remote_patch(*_args, **_kwargs):
            with self.db:
                self.db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (TICKET_A,))
                progress_monitor.stage_finish(self.db, TICKET_A, "完成", "green")
                self.db.execute("UPDATE progress_cards SET finish_pending=0 WHERE ticket=?", (TICKET_A,))

        with (
            patch.object(bridge._callbacks, "submit", side_effect=lambda run: run()),
            patch.object(bridge.progress, "patch_card", side_effect=remote_patch),
            patch.object(bridge, "progress_context", return_value={}),
            patch.object(bridge, "environment", return_value={}),
        ):
            self.ack(self.event(TICKET_A, 0), queue)
            queue.pop()()
        self.assertEqual(
            self.db.execute("SELECT finish_pending,version FROM progress_cards WHERE ticket=?", (TICKET_A,)).fetchone(),
            (1, 2),
        )
        self.assertIsNone(self.db.execute("SELECT 1 FROM progress_live WHERE ticket=?", (TICKET_A,)).fetchone())
        card_callbacks._ack_logs.submit(lambda: None).result(5)
        logs = [json.loads(line) for line in (self.private / "card-callbacks.jsonl").read_text().splitlines()]
        self.assertEqual({row["event"] for row in logs}, {"card.ack", "card.progress"})
        self.assertEqual(len({row["trace_id"] for row in logs}), 1)

    def test_orca_snapshot_cache_avoids_two_status_calls(self):
        def slow_cli(*_args, **_kwargs):
            time.sleep(0.0715)
            return SimpleNamespace(stdout=json.dumps({"ok": True, "result": {"items": []}}))

        with patch.object(fastpath.subprocess, "run", side_effect=slow_cli) as spawn:
            started = time.perf_counter()
            status = fastpath._orca_status(None, (None, None), time.monotonic() + 1)
            cold = (time.perf_counter() - started) * 1000
            elapsed = []
            for _ in range(100):
                started = time.perf_counter()
                self.assertEqual(fastpath._orca_status(None, (None, None), time.monotonic() + 1), status)
                elapsed.append((time.perf_counter() - started) * 1000)
            self.assertEqual(len(status), 2)
            self.assertEqual(spawn.call_count, 2)
            self.assertEqual(control_status._items("test-orca"), [])
            self.assertEqual(control_status._items("test-orca"), [])
            self.assertEqual(spawn.call_count, 3)
        self.assertLess(p95(elapsed), 2)
        print(f"Orca snapshot cold={cold:.3f}ms hit p95={p95(elapsed):.3f}ms n={len(elapsed)}")

    def test_snapshot_single_flight_ttl_and_error_retry(self):
        cache = orca_runtime.SnapshotCache()
        entered = threading.Event()
        release = threading.Event()
        samples = []

        def load():
            samples.append("read")
            entered.set()
            self.assertTrue(release.wait(2))
            return "fresh"

        with ThreadPoolExecutor(max_workers=8) as pool:
            jobs = [
                pool.submit(cache.read, ("pika", "local", "item", "session-a"), time.monotonic() + 2, load)
                for _ in range(8)
            ]
            try:
                self.assertTrue(entered.wait(1))
                with self.assertRaises(TimeoutError):
                    cache.read(("pika", "local", "item", "session-a"), time.monotonic() + 0.01, load)
            finally:
                release.set()
            self.assertEqual([job.result(2) for job in jobs], ["fresh"] * 8)
        self.assertEqual(samples, ["read"])
        key = ("pika", "local", "item", "session-a")
        with patch.object(orca_runtime.time, "monotonic", return_value=time.monotonic() + 2.1):
            with self.assertRaises(ValueError):
                cache.read(key, time.monotonic() + 1, lambda: json.loads("broken"))
            self.assertEqual(cache.read(key, time.monotonic() + 1, lambda: "refreshed"), "refreshed")

    def seed_pool(self):
        hotpool.schema(self.db)
        with self.db:
            self.db.executemany(
                "INSERT INTO warm_windows VALUES (?,?,?,?,?,'ready')",
                [
                    (
                        str(uuid.uuid4()),
                        windows.QUICK_AGENT,
                        windows.QUICK_MODEL,
                        windows.QUICK_EFFORT,
                        int(time.time()),
                    )
                    for _ in range(20)
                ],
            )

    def open_twenty(self, opener, *, explicit=False):
        barrier = threading.Barrier(20)

        def request(index):
            with closing(sqlite3.connect(self.path)) as conn:
                barrier.wait(4)
                options = {"marker": f"click-{index}"} if explicit else {}
                return opener(conn, room="p2p/test-room", title="新话题", stamp=10, **options)

        with ThreadPoolExecutor(max_workers=20) as pool:
            return list(pool.map(request, range(20)))

    def test_twenty_overlapping_room_requests_consume_one_warm_window(self):
        self.seed_pool()

        def validate(*_args):
            time.sleep(0.08)
            return "claimed"

        with (
            patch.object(windows, "pool_database", return_value=self.path),
            patch.object(hotpool, "_validate", side_effect=validate) as claim,
            patch.object(hotpool, "_local_cli", return_value={}),
            patch.object(hotpool, "replenish_async"),
        ):
            results = self.open_twenty(windows.open_window_for_target)
            self.assertEqual(len({result["session"] for result in results}), 1)
            self.assertEqual(len({result["marker"] for result in results}), 1)
            self.assertEqual(claim.call_count, 1)
            self.assertEqual(self.db.execute("SELECT count(*) FROM warm_window_claims").fetchone(), (0,))
            self.assertEqual(
                self.db.execute("SELECT state,count(*) FROM warm_windows GROUP BY state").fetchall(), [("ready", 19)]
            )
            print(f"20 concurrent room requests bound 1 session, warm claims attempted={claim.call_count}")
            other = windows.open_window_for_target(self.db, room="p2p/test-room", title="新实务", stamp=11)
            self.assertNotEqual(other["session"], results[0]["session"])

    def test_distinct_progress_new_markers_share_warm_launch_and_remain_replayable(self):
        self.seed_pool()

        def validate(*_args):
            time.sleep(0.08)
            return "claimed"

        with (
            patch.object(windows, "pool_database", return_value=self.path),
            patch.object(hotpool, "_validate", side_effect=validate) as claim,
            patch.object(hotpool, "_local_cli", return_value={}),
            patch.object(hotpool, "replenish_async"),
        ):
            results = self.open_twenty(windows.open_window_for_target, explicit=True)
            for idx, expected in enumerate(results):
                actual = windows.open_window_for_target(
                    self.db, room="p2p/test-room", title="新话题", stamp=10, marker=f"click-{idx}"
                )
                self.assertEqual(actual, expected)
            self.assertEqual(len({result["session"] for result in results}), 1)
            self.assertEqual(claim.call_count, 1)

    def test_health_coalesces_monitor_and_pump_steady_state(self):
        write = progress_monitor.write_bridge_health
        stamp = 0.0
        with (
            patch.object(progress_monitor.time, "monotonic", side_effect=lambda: stamp),
            patch.object(state_files, "atomic_write_json", wraps=state_files.atomic_write_json) as replace,
        ):
            for second in range(60):
                stamp = float(second)
                if second % 4 == 0:
                    write(bridge, pump_heartbeat_ts=100 + stamp)
                if second % 3 == 0:
                    write(bridge, progress_heartbeat_ts=100 + stamp)
                    write(bridge, progress_heartbeat_ts=100.1 + stamp)
            self.assertEqual(replace.call_count, 4)
            self.assertEqual(bridge._health["progress_heartbeat_ts"], 157.1)
            print(f"steady health file writes per simulated minute={replace.call_count}")
            write(bridge, ready="native")
            payload = json.loads((self.private / "bridge_health.json").read_text())
            self.assertEqual(payload["ready_keys"], ["native"])
            self.assertEqual(payload["pump_heartbeat_ts"], 156.0)
            self.assertEqual(payload["progress_heartbeat_ts"], 157.1)
            self.assertEqual(replace.call_count, 5)

    def test_monitor_restarts_and_logs_wal_checkpoint_fields(self):
        with (
            patch.object(progress_monitor, "_monitor_progress", side_effect=[RuntimeError(), KeyboardInterrupt]),
            patch.object(progress_monitor.time, "sleep", return_value=None),
        ):
            with self.assertRaises(KeyboardInterrupt):
                progress_monitor.monitor_progress(bridge)
        progress_monitor.maintain_bridge(bridge, self.db, {}, time.monotonic())
        rows = [json.loads(line) for line in (self.private / "bridge-progress.jsonl").read_text().splitlines()]
        self.assertEqual((rows[0]["event"], rows[0]["outcome"]), ("progress.monitor", "restarting"))
        self.assertEqual(rows[1]["event"], "sqlite.wal_checkpoint")
        self.assertEqual(rows[1]["summary"]["database"], "bridge.sqlite")
        self.assertTrue({"busy", "mx_frame", "backfilled", "wal_bytes"} <= rows[1]["summary"].keys())

    def test_history_failures_emit_sanitized_warning(self):
        with patch.object(telemetry, "_read", side_effect=OSError("secret message")):
            self.assertEqual(telemetry._read_history("session-a", time.monotonic() + 1, 10, ticket=TICKET_A), {})
        line = (self.private / "orca-telemetry.jsonl").read_text()
        row = json.loads(line)
        self.assertEqual((row["event"], row["level"], row["ticket"]), ("orca.history", "WARNING", TICKET_A))
        self.assertEqual(row["summary"], {"error_type": "OSError"})
        self.assertNotIn("secret message", line)
