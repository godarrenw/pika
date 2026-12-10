"""Offline checks for the bridge's entry point, receipt boundaries and resident pump."""

import argparse
import contextlib
from concurrent.futures import Future, ThreadPoolExecutor
import json
import os
import re
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

import bridge
import bridge_cli


class BridgeCoreTest(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.enter = self.stack.enter_context
        self.root = Path(self.enter(tempfile.TemporaryDirectory()))
        self.stack.callback(bridge.card_callbacks.flush_ack_logs)
        self.enter(patch.object(bridge, "PRIVATE", self.root))
        self.enter(patch.object(bridge, "CONFIG", self.root / "bridge.json"))
        self.enter(patch.object(bridge.feishu_direct, "get_default_client", return_value=None))
        self.enter(patch.object(bridge, "verify_identity"))
        self.stack.callback(bridge._store.close)
        self.cfg = {"group": bridge.JOINED, "owner_dm": True}
        bridge.CONFIG.write_text(json.dumps(self.cfg))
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

    def database(self):
        return self.enter(contextlib.closing(bridge.open_bridge()))

    def test_cold_cli_help_matches_legacy_argparse(self):
        parser = argparse.ArgumentParser(prog="bridge.py")
        sub = parser.add_subparsers(dest="cmd", required=True)
        commands = (
            "configure bind-url bind-from-panel set-group status listen clear-typing all-joined reply-bundle "
            "reply-doc-comment send-image send-file publish-doc claim reply private owner-reply private-receipt "
            "update group-result recall attach updates preference follow choice dismiss"
        )
        for name in commands.split():
            sub.add_parser(name)
        expected = parser.format_help()
        script = """
import runpy, sys
class BlockRuntime:
    def find_spec(self, fullname, *args):
        if fullname in ('bridge', 'bridge_settings', 'sqlite3', 'feishu_direct', 'lark_oapi'):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockRuntime())
sys.argv = [sys.argv[1], '--help']
runpy.run_path(sys.argv[0], run_name='__main__')
"""
        command = [sys.executable, "-B", "-c", script, bridge_cli.__file__]
        proc = subprocess.run(command, cwd=self.root, capture_output=True, text=True, timeout=5, check=True)
        self.assertEqual(proc.stdout, expected)

    def test_legacy_entry_dispatches_through_one_runtime_module(self):
        # Invalid bind input exercises real CLI dispatch without opening live state.
        script = """
import runpy, sys
runtime = []
def profile(frame, event, arg):
    if event == 'call' and frame.f_code.co_name in ('run_command', 'open_bridge'):
        runtime.append((frame.f_code.co_name, frame.f_globals))
sys.setprofile(profile)
sys.argv = [sys.argv[1], 'bind-from-panel']
try:
    runpy.run_path(sys.argv[0], run_name='__main__')
except SystemExit as exc:
    assert exc.code == 1
sys.setprofile(None)
bridge = sys.modules['bridge']
assert len(runtime) == 1 and runtime[0][0] == 'run_command'
assert runtime[0][1] is bridge.__dict__
assert bridge.fastpath is sys.modules['fastpath']
"""
        env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(bridge.BASE), str(bridge.BASE.parent))))
        result = subprocess.run(
            [sys.executable, "-B", "-c", script, bridge.__file__],
            input="",
            text=True,
            cwd=self.root,
            env=env,
            capture_output=True,
            timeout=10,
            check=True,
        )
        self.assertIn("未绑定", result.stderr)

    def test_status_uses_only_cli_and_matches_the_runtime_selector(self):
        # Load the CLI from an isolated install root and reject runtime/SDK imports.
        entry = self.root / "bin" / "bridge_cli.py"
        entry.parent.mkdir()
        source = Path(bridge_cli.__file__).parent
        for name in ("bridge_cli.py", "bridge_settings.py"):
            (entry.parent / name).write_bytes((source / name).read_bytes())
        tools = self.root / "tools"
        tools.mkdir()
        loader = "pika_deploy_config.py"
        (tools / loader).write_bytes((source.parent / "tools" / loader).read_bytes())
        script = """
from pathlib import Path
import runpy, sys
class BlockRuntime:
    def find_spec(self, fullname, *args):
        if fullname in ('bridge', 'sqlite3', 'feishu_direct', 'lark_oapi', 'control_status'):
            raise AssertionError(fullname)
sys.meta_path.insert(0, BlockRuntime())
sys.argv = [sys.argv[1], 'status']
sys.path.insert(0, str(Path(sys.argv[0]).parent))
runpy.run_path(sys.argv[0], run_name='__main__')
"""
        status = subprocess.check_output([sys.executable, "-B", "-c", script, str(entry)], cwd=self.root, timeout=10)
        self.assertEqual(
            json.loads(status),
            {
                "transport": "orca-agent-send",
                "selector": bridge.windows.MODEL,
                "bound": False,
                "private_mode": False,
                "group_configured": False,
                "all_joined": False,
                "owner_dm": False,
            },
        )

    def test_listener_writes_correlated_receipts_and_captures_thread_errors(self):
        def fixture_listener(db, *, allow_cli_fallback=False):
            bridge.receive_message_frame(self.event, 0, threading.Event())

            def fail():
                raise ValueError("sensitive fixture text")

            thread = threading.Thread(target=fail)
            thread.start()
            thread.join()

        with patch.object(bridge, "listen", side_effect=fixture_listener), patch.object(bridge, "_acks"):
            bridge.run_command(argparse.Namespace(cmd="listen"))
        raw = (self.root / "bridge.jsonl").read_text()
        records = {r["event"]: r for r in map(json.loads, raw.splitlines())}
        self.assertEqual(records["message"]["trace_id"], self.event["message_id"])
        self.assertEqual(records["thread.exception"]["outcome"], "error")
        self.assertNotIn("sensitive fixture text", raw)

    def test_config_read_cache_and_atomic_replacement(self):
        with patch("bridge_store.json.load", wraps=json.load) as load:
            bridge.config()["group"] = "mutated"
            self.assertEqual(bridge.config(), self.cfg)
            self.assertEqual(load.call_count, 1)
            bridge.update_config(group="oc_second")
            self.assertEqual(bridge.config()["group"], "oc_second")
            self.assertEqual(load.call_count, 2)

    def test_current_schema_reads_during_writer_and_future_version_is_rejected(self):
        db = self.database()
        db.execute("BEGIN IMMEDIATE")
        with contextlib.closing(bridge.open_bridge(busy_timeout=0.035)) as other:
            self.assertEqual(other.execute("PRAGMA synchronous").fetchone(), (2,))
        db.rollback()
        db.execute("PRAGMA user_version=20990101")
        with self.assertRaisesRegex(ValueError, "downgrade"):
            bridge.open_bridge()
        self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (20990101,))

    def test_progress_actions_migration_and_same_version_reopen_preserve_data(self):
        db = self.database()
        db.execute("ALTER TABLE progress_cards DROP COLUMN actions_text")
        db.execute("ALTER TABLE progress_cards DROP COLUMN translation_pending")
        db.execute("INSERT INTO progress_cards(ticket,mode,finish_color) VALUES ('legacy','card','green')")
        db.execute("INSERT INTO progress_live(ticket,plan_text) VALUES ('legacy','Pending plan')")
        db.execute("PRAGMA user_version=20261211")
        db.commit()
        migrated = self.database()
        self.assertEqual(migrated.execute("PRAGMA user_version").fetchone(), (20261212,))
        self.assertEqual(
            migrated.execute("SELECT translation_pending FROM progress_cards WHERE ticket='legacy'").fetchone(), (1,)
        )
        migrated.execute(
            "INSERT INTO progress_cards(ticket,mode,actions_text,translation_pending) VALUES (?,?,?,?)",
            ("ticket-example", "card", "Reviewed the draft", 1),
        )
        migrated.commit()
        reopened = self.database()
        self.assertEqual(
            reopened.execute(
                "SELECT actions_text,translation_pending FROM progress_cards WHERE ticket='ticket-example'"
            ).fetchone(),
            ("Reviewed the draft", 1),
        )

    def test_concurrent_first_open_preserves_schema_and_all_transactions(self):
        start = threading.Barrier(8)

        def write(i):
            start.wait(2)
            with contextlib.closing(bridge.open_bridge(busy_timeout=2)) as db, db:
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,?)", (str(i), f"om_{i}", "{}", "done")
                )

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(write, range(8)))
        db = self.database()
        self.assertEqual(db.execute("SELECT count(*) FROM inbox").fetchone(), (8,))

    def test_open_and_lock_share_a_deadline_and_workers_reuse_connections(self):
        self.database().execute("BEGIN IMMEDIATE")
        deadline = 10.125
        with patch.object(bridge.bridge_store.time, "monotonic", return_value=10) as clock:
            with bridge.resident_bridge(deadline=deadline) as first, bridge.resident_bridge() as nested:
                self.assertIsNot(nested, first)
                # Read SQLite's installed timeout without triggering the bridge's per-statement update.
                self.assertEqual(sqlite3.Connection.execute(first, "PRAGMA busy_timeout").fetchone(), (125,))
            with bridge.resident_bridge(deadline=deadline) as second:
                self.assertIs(second, first)
                clock.return_value = deadline - 0.0015  # SQLite accepts whole milliseconds.
                with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                    second.execute("BEGIN IMMEDIATE")
                self.assertEqual(sqlite3.Connection.execute(second, "PRAGMA busy_timeout").fetchone(), (1,))

    def test_message_is_durable_at_return_and_busy_frame_can_be_retried(self):
        db = self.database()
        self.enter(patch.object(bridge, "_acks", Mock()))
        wake = threading.Event()
        start = int(self.event["create_time"]) - 1000
        db.execute("BEGIN IMMEDIATE")
        with self.assertRaises(sqlite3.OperationalError):
            bridge.receive_message_frame(self.event, start, wake)
        db.rollback()
        for _ in range(2):
            bridge.receive_message_frame(self.event, start, wake)
            self.assertEqual(db.execute("SELECT mid,state FROM inbox").fetchall(), [("om_first", "intake")])

    def test_native_card_starts_ack_before_opening_db_and_replays_durable_response(self):
        db = self.database()
        ticket = "a" * 48
        origin = dict(self.event, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT)
        with db:
            db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (ticket, origin["message_id"], json.dumps(origin)),
            )
            db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage) VALUES (?,'card',?,'处理中')", (ticket, "om_card")
            )
            db.execute(
                "INSERT INTO progress_posts(ticket,kind,body,reserved,mid) VALUES (?,'card','',0,'om_card')", (ticket,)
            )
        event = dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            operator_id=bridge.OWNER,
            chat_id=origin["chat_id"],
            message_id="om_card",
            timestamp=self.event["create_time"],
            event_id="native-card",
            action_value={"action": "refresh", "ticket": ticket},
        )
        callbacks = bridge.card_callbacks
        order, completions = [], []
        run, connect = callbacks.receive_native_card, callbacks._connect_existing

        def receive(*args):
            order.append("ack")
            return run(*args)

        def open_database(*args):
            order.append("sqlite")
            return connect(*args)

        runner = Mock()
        runner.after_response.side_effect = completions.append
        with (
            patch.object(bridge.feishu_direct, "NativeFeishuWSRunner", return_value=runner) as build,
            patch.object(bridge, "release_cli_bus"),
            patch.object(callbacks, "receive_native_card", side_effect=receive),
            patch.object(callbacks, "_connect_existing", side_effect=open_database),
            patch.object(callbacks, "_run_progress", return_value=True) as process,
            bridge.listener_lifecycle(),
        ):
            bridge.listen_native(object(), 0, threading.Event(), {})
            handler = build.call_args.kwargs["on_card_action"]
            db.execute("BEGIN IMMEDIATE")
            started = time.monotonic()
            with self.assertRaises(sqlite3.OperationalError):
                handler(event)
            self.assertLess(time.monotonic() - started, 0.045)
            db.rollback()
            self.assertEqual(order, ["ack", "sqlite"])
            response = handler(event)
            self.assertEqual(response["toast"]["type"], "info")
            self.assertEqual(handler(event), response)
            self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("ready",))
            process.assert_not_called()
            self.assertEqual(len(completions), 1)
            completions[0]()
        process.assert_called_once()
        self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("done",))

    def test_real_monitor_exits_on_sigterm(self):
        script = """
import os, signal, sys, threading
from pathlib import Path
import bridge
bridge.PRIVATE = Path(sys.argv[1])
polled = threading.Event()
bridge.quiet_updates = lambda *args, **kwargs: polled.set()
with bridge.listener_lifecycle() as runtime:
    bridge.start_listener_thread(bridge.monitor_progress, bridge._progress_wake)
    assert polled.wait(2)
    os.kill(os.getpid(), signal.SIGTERM)
    assert runtime.stop.wait(2)
assert not runtime.threads
"""
        env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(bridge.BASE), str(bridge.BASE.parent))))
        result = subprocess.run(
            [sys.executable, "-B", "-c", script, str(self.root)],
            cwd=self.root,
            env=env,
            capture_output=True,
            text=True,
            timeout=6,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_native_card_signals_retry_while_storage_is_still_waiting(self):
        self.database()
        event = dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            message_id="om_blocked",
            timestamp=self.event["create_time"],
            event_id="blocked",
        )
        entered, release = threading.Event(), threading.Event()

        def blocked_write(conn, kind, payload):
            self.assertEqual(conn.execute("PRAGMA synchronous").fetchone(), (2,))
            entered.set()
            if not release.wait(2):
                raise TimeoutError

        with bridge.listener_lifecycle(), patch.object(bridge, "persist_frame", side_effect=blocked_write):
            try:
                with self.assertRaises(bridge.IntakeBusy):
                    bridge.receive_native_card_frame(event, 0, threading.Event(), Mock())
                self.assertTrue(entered.is_set())
            finally:
                release.set()

    def test_native_card_cancels_queued_intake_when_deadline_expires(self):
        future = Future()
        with bridge.listener_lifecycle() as runtime, patch.object(runtime.card_intake, "submit", return_value=future):
            with self.assertRaises(bridge.IntakeBusy):
                bridge.receive_native_card_frame({}, 0, threading.Event(), Mock())
            self.assertTrue(future.cancelled())

    def test_old_progress_stop_resumes_saved_reservation_and_incomplete_stop(self):
        db = self.database()
        ticket = "a" * 48
        origin = dict(self.event, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT)
        with db:
            db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (ticket, origin["message_id"], json.dumps(origin)),
            )
            bridge.conversation.register(db, ticket, origin, bridge.OWNER_SCOPE)
            db.execute("UPDATE work SET owner_chat='session' WHERE ticket=?", (ticket,))
            db.execute(
                "INSERT INTO progress_cards(ticket,mode,card,stage) VALUES (?,'card','om_card','处理中')", (ticket,)
            )
            db.execute(
                """INSERT INTO progress_posts(ticket,kind,body,reserved,mid)
                VALUES (?,'card','',0,'om_card')""",
                (ticket,),
            )
        event = dict(
            type=bridge.CARD_EVENT,
            host="im_message",
            action_tag="button",
            operator_id=bridge.OWNER,
            chat_id=origin["chat_id"],
            message_id="om_card",
            timestamp=self.event["create_time"],
            event_id="accepted-stop",
            action_value={"action": "progress_stop", "ticket": ticket},
        )
        wake, gates = threading.Event(), []
        # Simulate losing the in-memory worker and WebSocket before either can run.
        with patch.object(bridge._callbacks, "submit", return_value=Future()):
            response = bridge.receive_card_frame(event, 0, wake, gates.append, native_intake=True)
        self.assertEqual(response, bridge.card_callbacks._PROGRESS_STOP_ACK)
        state, action = db.execute("SELECT state,action FROM intake_frames").fetchone()
        self.assertEqual(state, "ready")
        self.assertEqual(
            json.loads(action)["version"], db.execute("SELECT version FROM progress_card_operations").fetchone()[0]
        )
        self.assertEqual(len(gates), 1)

        later = time.time() + 900
        with (
            patch.object(bridge.time, "time", return_value=later),
            patch.object(bridge, "flush_finish"),
            patch.object(bridge, "schedule_typing_cleanup"),
            patch.object(bridge, "release_task_totem"),
            patch.object(bridge.windows, "send", side_effect=[OSError("interrupted"), {}]) as stop,
            patch.object(bridge, "stopping", return_value=True),
        ):
            bridge.recover_card_frames(db, int(later * 1000), wake)
            bridge.drain_auxiliary()
            self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))
            self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("retry",))
            bridge.recover_card_frames(db, int(later * 1000), wake)
            bridge.drain_auxiliary()
            self.assertEqual(stop.call_count, 2)
            self.assertEqual(stop.call_args.args[0], "session")
        self.assertEqual(db.execute("SELECT state,action FROM intake_frames").fetchone(), ("done", None))
        self.assertEqual(db.execute("SELECT expires_at FROM progress_card_operations").fetchone(), (0,))

    def test_upgrade_recovers_legacy_dispatching_stop_after_lease_expiry(self):
        db = self.database()
        later = time.time()
        stamp = later - 900
        for index, (lease, state) in enumerate(((stamp + 300, "dispatching"), (None, "retry")), start=1):
            ticket = str(index) * 48
            origin = dict(self.event, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT, message_id=f"om_origin{index}")
            card_mid = f"om_card{index}"
            event = dict(
                type=bridge.CARD_EVENT,
                host="im_message",
                action_tag="button",
                operator_id=bridge.OWNER,
                chat_id=origin["chat_id"],
                message_id=card_mid,
                timestamp=str(int(stamp * 1000)),
                event_id=f"legacy-stop-{index}",
                action_value=json.dumps({"action": "progress_stop", "ticket": ticket}),
            )
            with db:
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (ticket, origin["message_id"], json.dumps(origin)),
                )
                db.execute(
                    "INSERT INTO progress_cards(ticket,mode,card,stage) VALUES (?,'card',?,'处理中')",
                    (ticket, card_mid),
                )
                db.execute(
                    """INSERT INTO progress_posts(ticket,kind,body,reserved,mid)
                    VALUES (?,'card','',0,?)""",
                    (ticket, card_mid),
                )
                db.execute(
                    """INSERT INTO intake_frames(kind,id,payload,state,stamp,response)
                    VALUES (?,?,?,?,?,?)""",
                    (
                        bridge.CARD_EVENT,
                        event["event_id"],
                        json.dumps(event),
                        state,
                        stamp,
                        json.dumps(bridge.card_callbacks._PROGRESS_STOP_ACK),
                    ),
                )
                if lease is not None:
                    bridge.card_callbacks.progress_operation_schema(db)
                    db.execute("INSERT INTO progress_card_operations VALUES (?,4,?)", (ticket, lease))
            with db:
                bridge.expire_frames(db, later)
            self.assertEqual(
                db.execute("SELECT state,action FROM intake_frames WHERE id=?", (event["event_id"],)).fetchone(),
                (state, None),
            )
        with (
            patch.object(bridge.time, "time", return_value=later),
            patch.object(bridge, "flush_finish"),
            patch.object(bridge, "schedule_typing_cleanup"),
            patch.object(bridge, "release_task_totem"),
        ):
            bridge.recover_card_frames(db, int(later * 1000), threading.Event())
            rows = db.execute("SELECT id,state,action FROM intake_frames ORDER BY id").fetchall()
            self.assertEqual(
                [(state, json.loads(action)["version"]) for _, state, action in rows], [("retry", 4), ("retry", 1)]
            )
            for key, _, _ in rows:
                bridge.run_progress_stop_frame(db, key)
        self.assertEqual(db.execute("SELECT state FROM inbox ORDER BY ticket").fetchall(), [("done",), ("done",)])
        self.assertEqual(
            db.execute("SELECT state,action FROM intake_frames ORDER BY id").fetchall(),
            [("done", None), ("done", None)],
        )

    def test_native_required_by_default_and_cli_opt_in_is_recorded(self):
        db = self.database()
        with (
            patch.object(bridge.feishu_direct, "load_bot_credentials", return_value=None),
            patch.object(bridge, "launch_auxiliary") as launch,
            patch.object(bridge, "start_listener_thread"),
            patch.object(bridge, "owned_consumer") as consume,
        ):
            with self.assertRaisesRegex(ValueError, "native SDK WebSocket is required"):
                bridge.listen_locked(db)
            launch.assert_not_called()
            consume.return_value.__enter__.return_value.stdout = []
            with self.assertRaisesRegex(RuntimeError, "飞书事件连接已退出"):
                bridge.listen_locked(db, allow_cli_fallback=True)
            self.addCleanup(setattr, bridge, "_runtime_wake", None)
            launch.assert_called_once()
        health = json.loads((self.root / "bridge_health.json").read_text())
        self.assertEqual((health["event_transport"], health["pre_ack_durability"]), ("cli", False))

    def test_native_startup_stops_if_sdk_never_reports_ready(self):
        stopped = threading.Event()
        runner = Mock()
        runner.start.side_effect = lambda: self.assertTrue(stopped.wait(2))
        runner.stop.side_effect = stopped.set
        with (
            patch.object(bridge.feishu_direct, "NativeFeishuWSRunner", return_value=runner),
            patch.object(bridge, "release_cli_bus"),
            patch.object(bridge, "_NATIVE_START_TIMEOUT", 0.01),
        ):
            bridge.listen_native(object(), 0, threading.Event(), {})
        self.assertTrue(stopped.is_set())

    def test_aux_pending_reaction_replays_and_exhausted_frames_free_capacity(self):
        db = self.database()
        kind = bridge.feishu_direct.REACTION_EVENT
        payload = {"event_id": "reaction-one"}
        bridge.persist_frame(db, kind, payload)
        with patch.object(bridge, "handle_totem", side_effect=[OSError("offline"), True]) as action:
            self.assertFalse(bridge.process_auxiliary(kind, payload))
            self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("pending",))
            self.assertTrue(bridge.process_auxiliary(kind, payload))
            self.assertFalse(bridge.process_auxiliary(kind, payload))
            self.assertEqual(action.call_count, 2)
        with (
            patch.object(bridge, "_FRAME_BACKLOG", 2),
            patch.object(bridge, "_AUX_MAX_ATTEMPTS", 2),
            patch.object(bridge, "stopping", return_value=True),
            patch.object(bridge, "process_auxiliary", side_effect=OSError("poison")),
        ):
            for event_id in ("poison-one", "poison-two"):
                bridge.persist_frame(db, kind, {"event_id": event_id, "content": "private event body"})
            with self.assertRaises(bridge.IntakeBusy):
                bridge.persist_frame(db, bridge.CARD_EVENT, {"event_id": "new-card"})
            bridge.drain_auxiliary()
            self.assertEqual(
                db.execute(
                    "SELECT DISTINCT attempts,state,last_error FROM intake_frames WHERE id LIKE 'poison-%'"
                ).fetchall(),
                [(1, "pending", "OSError")],
            )
            with db:
                db.execute("UPDATE intake_frames SET retry_at=0")
            bridge.drain_auxiliary()
            self.assertEqual(
                db.execute(
                    "SELECT DISTINCT attempts,state,last_error FROM intake_frames WHERE id LIKE 'poison-%'"
                ).fetchall(),
                [(2, "dead_letter", "OSError")],
            )
            rows = db.execute("SELECT payload,stamp FROM intake_frames WHERE id LIKE 'poison-%'").fetchall()
            for raw, _ in rows:
                self.assertEqual(json.loads(raw), {"dead_letter": True, "error": "OSError", "attempts": 2})
            recent, old = max(stamp for _, stamp in rows), min(stamp for _, stamp in rows)
            retention = 7 * 86400
            with patch.object(bridge.time, "time", return_value=old + retention - 1):
                bridge.persist_frame(db, bridge.CARD_EVENT, {"event_id": "new-card"})
                self.assertEqual(
                    db.execute("SELECT count(*) FROM intake_frames WHERE state='dead_letter'").fetchone(), (2,)
                )
            with db:
                bridge.expire_frames(db, recent + retention + 1)
            self.assertEqual(
                db.execute("SELECT count(*) FROM intake_frames WHERE state='dead_letter'").fetchone(), (0,)
            )

    def test_idle_auxiliary_consumer_scrubs_and_expires_dead_letters(self):
        db = self.database()
        kind = bridge.feishu_direct.REACTION_EVENT
        start = 1_000_000
        bridge.persist_frame(db, kind, {"event_id": "new", "content": "private new body"})
        with db:
            db.execute("UPDATE intake_frames SET stamp=? WHERE id='new'", (start,))
            db.execute(
                """INSERT INTO intake_frames(kind,id,payload,state,stamp,last_error,attempts)
                VALUES (?,'legacy',?,'dead_letter',?,'ValueError',3)""",
                (kind, '{"content":"private legacy body"}', start),
            )
        with (
            patch.object(bridge.time, "time", return_value=start) as wall,
            patch.object(bridge.time, "monotonic", return_value=0) as monotonic,
            patch.object(bridge, "_AUX_MAX_ATTEMPTS", 1),
            patch.object(bridge, "process_auxiliary", side_effect=OSError),
        ):
            self.assertTrue(bridge.drain_auxiliary_frame(db))
            (new_payload,) = db.execute("SELECT payload FROM intake_frames WHERE id='new'").fetchone()

            def idle(timeout):
                self.assertEqual(timeout, 4)
                rows = dict(db.execute("SELECT id,payload FROM intake_frames"))
                self.assertEqual(
                    json.loads(rows["legacy"]), {"dead_letter": True, "error": "ValueError", "attempts": 3}
                )
                self.assertEqual(rows["new"], new_payload)
                elapsed = 7 * 86400 + 1
                wall.return_value = start + elapsed
                monotonic.return_value = elapsed

            with (
                patch.object(bridge, "stopping", side_effect=[False, True]),
                patch.object(bridge._aux_wake, "wait", side_effect=idle) as wait,
            ):
                bridge.drain_auxiliary()
            wait.assert_called_once_with(4)
        self.assertEqual(db.execute("SELECT count(*) FROM intake_frames").fetchone(), (0,))

    def withdrawal_with_worker(self):
        db = self.database()
        ticket = "a" * 48
        mid = self.event["message_id"]
        origin = dict(self.event, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT)
        store = bridge.emoji_totems.TotemStore(self.root / "totems.sqlite")
        self.assertTrue(store.assign("topic"))
        self.assertTrue(store.collect("topic", origin["chat_id"], mid, origin["content"]))
        with db:
            db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')", (ticket, mid, json.dumps(origin))
            )
            db.execute("INSERT INTO routes(ticket,marker) VALUES (?,'topic')", (ticket,))
            db.execute("INSERT INTO work(ticket,worker) VALUES (?,'dispatch:worker-id')", (ticket,))
        kind = bridge.feishu_direct.REACTION_EVENT
        event = dict(
            event_id="withdrawal", user_id=bridge.OWNER, message_id=mid, reaction_type={"emoji_type": "CrossMark"}
        )
        return db, ticket, store, kind, event

    def test_totem_withdrawal_replays_worker_stop_after_commit(self):
        db, ticket, store, kind, event = self.withdrawal_with_worker()
        mid = event["message_id"]

        def stop_worker(*args):
            self.assertTrue(store.has_source(mid))
            self.assertEqual(db.execute("SELECT ticket FROM routes").fetchone(), (ticket,))
            return {
                "dispatchId": "worker-id",
                "state": "stopped",
                "processAction": "closed_agent_terminal",
                "helpers": [],
            }

        with (
            patch.object(bridge, "finish_progress", side_effect=[OSError("post-commit"), None]),
            patch.object(bridge, "schedule_typing_cleanup"),
            patch.object(bridge.windows, "cli", side_effect=stop_worker) as cli,
            patch.object(bridge, "config", return_value=self.cfg),
        ):
            with self.assertRaisesRegex(OSError, "post-commit"):
                bridge.process_auxiliary(kind, event, propagate=True)
            self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))
            self.assertEqual(db.execute("SELECT worker FROM pending_interrupts").fetchone(), ("dispatch:worker-id",))
            cli.assert_not_called()
            self.assertTrue(bridge.process_auxiliary(kind, event, propagate=True))
            cli.assert_called_once_with("orchestration", "worker-stop", "--dispatch", "worker-id")
        self.assertIsNone(db.execute("SELECT ticket FROM pending_interrupts").fetchone())
        self.assertIsNone(db.execute("SELECT ticket FROM routes").fetchone())
        self.assertFalse(store.has_source(mid))

    def test_totem_withdrawal_keeps_state_until_worker_stop_is_confirmed(self):
        db, ticket, store, kind, event = self.withdrawal_with_worker()
        mid = event["message_id"]
        unconfirmed = {
            "dispatchId": "worker-id",
            "state": "stop_unknown",
            "processAction": "closed_agent_terminal",
            "helpers": [],
        }
        confirmed = dict(unconfirmed, state="stopped")

        with (
            patch.object(bridge, "finish_progress"),
            patch.object(bridge, "schedule_typing_cleanup"),
            patch.object(bridge.windows, "cli", side_effect=[unconfirmed, confirmed]) as cli,
            patch.object(bridge, "config", return_value=self.cfg),
        ):
            with self.assertRaisesRegex(RuntimeError, "worker stop unconfirmed for worker-id"):
                bridge.process_auxiliary(kind, event, propagate=True)
            self.assertEqual(
                db.execute("SELECT ticket,worker FROM pending_interrupts").fetchone(), (ticket, "dispatch:worker-id")
            )
            self.assertEqual(db.execute("SELECT marker FROM routes WHERE ticket=?", (ticket,)).fetchone(), ("topic",))
            self.assertTrue(store.has_source(mid))
            cli.assert_called_once_with("orchestration", "worker-stop", "--dispatch", "worker-id")
            self.assertTrue(bridge.process_auxiliary(kind, event, propagate=True))
            self.assertEqual(cli.call_count, 2)
            cli.assert_called_with("orchestration", "worker-stop", "--dispatch", "worker-id")
        self.assertIsNone(db.execute("SELECT ticket FROM pending_interrupts").fetchone())
        self.assertIsNone(db.execute("SELECT ticket FROM routes").fetchone())
        self.assertFalse(store.has_source(mid))

    def test_totem_withdrawal_replays_after_ticket_stops_before_route_delete(self):
        db = self.database()
        ticket = "a" * 48
        mid = self.event["message_id"]
        origin = dict(self.event, chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT)
        store = bridge.emoji_totems.TotemStore(self.root / "totems.sqlite")
        self.assertTrue(store.assign("topic"))
        self.assertTrue(store.collect("topic", origin["chat_id"], mid, origin["content"]))
        with db:
            db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')", (ticket, mid, json.dumps(origin))
            )
            db.execute("INSERT INTO routes(ticket,marker) VALUES (?,'topic')", (ticket,))
            db.execute("""CREATE TRIGGER crash_before_route_delete BEFORE DELETE ON routes
                BEGIN SELECT RAISE(ABORT,'interrupted withdrawal'); END""")
        kind = bridge.feishu_direct.REACTION_EVENT
        payload = dict(
            event_id="withdrawal", user_id=bridge.OWNER, message_id=mid, reaction_type={"emoji_type": "CrossMark"}
        )
        with (
            patch.object(bridge, "finish_progress"),
            patch.object(bridge, "schedule_typing_cleanup"),
            patch.object(bridge, "config", return_value=self.cfg),
        ):
            with self.assertRaisesRegex(sqlite3.IntegrityError, "interrupted withdrawal"):
                bridge.process_auxiliary(kind, payload, propagate=True)
            self.assertTrue(store.has_source(mid))
            self.assertEqual(db.execute("SELECT state FROM inbox").fetchone(), ("done",))
            self.assertEqual(db.execute("SELECT ticket FROM routes").fetchone(), (ticket,))
            self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("pending",))
            with db:
                db.execute("DROP TRIGGER crash_before_route_delete")
            self.assertTrue(bridge.process_auxiliary(kind, payload, propagate=True))
        self.assertFalse(store.has_source(mid))
        self.assertIsNone(db.execute("SELECT ticket FROM routes").fetchone())
        self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("done",))

    def test_ambiguous_direct_reaction_reconciles_without_a_second_post(self):
        db = self.database()
        operations = []

        def transport(method, path, **kwargs):
            operations.append(method)
            if method == "POST":
                raise TimeoutError("lost reply")
            return 200, json.dumps(
                {
                    "code": 0,
                    "data": {
                        "items": [
                            {
                                "reaction_id": "reaction-id",
                                "operator": {"operator_type": "app", "operator_id": bridge.APP},
                                "reaction_type": {"emoji_type": "Typing"},
                            }
                        ]
                    },
                }
            ).encode()

        creds = bridge.feishu_direct.BotCredentials(bridge.APP, "fixture")
        client = bridge.feishu_direct.DirectFeishuClient(creds, transport=transport)
        with (
            patch.object(client, "get_tenant_access_token", return_value="test-token"),
            patch.object(bridge.feishu_direct, "get_default_client", return_value=client),
            patch.object(bridge.feishu_direct, "cli_check_output") as cli,
        ):
            self.assertFalse(bridge.react("om_first", "Typing", db=db))
            self.assertEqual(db.execute("SELECT state FROM reaction_receipts").fetchone(), ("uncertain",))
            with contextlib.closing(bridge.open_bridge()) as reopened:
                self.assertTrue(bridge.react("om_first", "Typing", db=reopened))
                self.assertEqual(reopened.execute("SELECT state FROM reaction_receipts").fetchone(), ("confirmed",))
            cli.assert_not_called()
        self.assertEqual(operations, ["POST", "GET"])

    def test_empty_reaction_lookup_does_not_resend_typing_ack(self):
        db = self.database()
        event = dict(self.event, content="ordinary message")
        self.assertTrue(bridge.record_live(db, event, bridge.JOINED, 0))
        with (
            patch.object(bridge, "_send_reaction", return_value="uncertain") as send,
            patch.object(bridge, "lookup_bot_reaction", return_value=None) as lookup,
        ):
            bridge.acknowledge(db, event, self.cfg)
            bridge.acknowledge(db, event, self.cfg)
            send.assert_called_once_with(event["message_id"], "Typing")
            lookup.assert_called_once_with(event["message_id"], "Typing")
        self.assertEqual(db.execute("SELECT state FROM reaction_receipts").fetchone(), ("uncertain",))

    def test_failed_quote_refetch_preserves_saved_dispatch_and_supplement_quotes(self):
        db = self.database()
        bridge.preclaim_schema(db)
        quote = dict(
            message_id="om_quote",
            available=True,
            content="original quote",
            media={"attachments": [{"path": str(self.root / "missing")}]},
        )
        payload = {"quoted": quote, "quoted_message": quote}
        saved_payload, saved_quote = json.dumps(payload), json.dumps(quote)
        event = dict(self.event, reply_to="om_quote")
        supplement = dict(event, message_id="om_supplement")
        with db:
            for ticket, source in (("parent", event), ("supplement", supplement)):
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (ticket, source["message_id"], json.dumps(source)),
                )
                bridge.conversation.register(db, ticket, source, bridge.OWNER_SCOPE)
            db.execute("UPDATE work SET parent='parent' WHERE ticket='supplement'")
            db.execute("INSERT INTO supplement_quotes VALUES ('supplement',?)", (saved_quote,))
            db.execute("INSERT INTO preclaim_dispatch(ticket,payload) VALUES ('parent',?)", (saved_payload,))
        for result in (None, {"message_id": "om_quote", "available": False}, quote):
            with self.subTest(result=result), patch.object(bridge, "quoted_message", return_value=result):
                with self.assertRaisesRegex(OSError, "Feishu quoted media refetch failed"):
                    bridge.refresh_dispatch_media(db, "parent", event, payload)
                with self.assertRaisesRegex(OSError, "Feishu quoted media refetch failed"):
                    bridge.supplements_for_dispatch(db, "parent")
                self.assertEqual(db.execute("SELECT payload FROM preclaim_dispatch").fetchone(), (saved_payload,))
                self.assertEqual(db.execute("SELECT quote FROM supplement_quotes").fetchone(), (saved_quote,))

    def test_quote_download_failure_preserves_dispatch_and_supplement_quotes(self):
        db = self.database()
        bridge.preclaim_schema(db)
        quote = dict(
            message_id="om_quote",
            available=True,
            media={"attachments": [{"path": str(self.root / "missing"), "key": "saved"}]},
        )
        payload = {"quoted": quote, "quoted_message": quote}
        saved_payload, saved_quote = json.dumps(payload), json.dumps(quote)
        event = dict(self.event, reply_to="om_quote")
        supplement = dict(event, message_id="om_supplement")
        with db:
            for ticket, source in (("parent", event), ("supplement", supplement)):
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (ticket, source["message_id"], json.dumps(source)),
                )
                bridge.conversation.register(db, ticket, source, bridge.OWNER_SCOPE)
            db.execute("UPDATE work SET parent='parent' WHERE ticket='supplement'")
            db.execute("INSERT INTO supplement_quotes VALUES ('supplement',?)", (saved_quote,))
            db.execute("INSERT INTO preclaim_dispatch(ticket,payload) VALUES ('parent',?)", (saved_payload,))
        lookup = json.dumps(
            {
                "data": {
                    "messages": [
                        {"message_id": "om_quote", "chat_id": event["chat_id"], "msg_type": "file", "content": {}}
                    ]
                }
            }
        )
        failed_media = {"attachments": [], "warning": "file 下载失败"}
        changes = db.total_changes
        with (
            patch.object(bridge.feishu_direct, "cli_check_output", return_value=lookup),
            patch.object(bridge.media, "extract_media_event", return_value=failed_media) as download,
        ):
            with self.assertRaisesRegex(OSError, "Feishu quoted media refetch failed"):
                bridge.refresh_dispatch_media(db, "parent", event, payload)
            with self.assertRaisesRegex(OSError, "Feishu quoted media refetch failed"):
                bridge.supplements_for_dispatch(db, "parent")
            self.assertEqual(download.call_count, 2)
        self.assertEqual(db.total_changes, changes)
        self.assertEqual(db.execute("SELECT payload FROM preclaim_dispatch").fetchone(), (saved_payload,))
        self.assertEqual(db.execute("SELECT quote FROM supplement_quotes").fetchone(), (saved_quote,))

    def test_restored_dispatch_and_supplement_refresh_missing_paths(self):
        db = self.database()
        bridge.conversation.schema(db)
        bridge.preclaim_schema(db)
        stale = {"attachments": [{"path": str(self.root / "old-location")}]}
        replacement = self.root / "working-copy"
        replacement.write_bytes(b"media")
        fresh = {"attachments": [{"path": str(replacement)}]}
        origin = dict(self.event, message_type="file", _media=stale)
        supplement = dict(origin, message_id="om_supplement")
        payload = {"media": stale, "supplements": [{"media": stale}]}
        with db:
            for ticket, event in (("parent", origin), ("supplement", supplement)):
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                    (ticket, event["message_id"], json.dumps(event)),
                )
                bridge.conversation.register(db, ticket, event, bridge.OWNER_SCOPE)
            db.execute("UPDATE work SET parent='parent' WHERE ticket='supplement'")
            db.execute("INSERT INTO supplement_sources VALUES ('supplement',?,?)", (bridge.OWNER, json.dumps(stale)))
            db.execute("INSERT INTO preclaim_dispatch(ticket,payload) VALUES ('parent',?)", (json.dumps(payload),))
        with patch.object(bridge.media, "extract_media_event", return_value=fresh) as download:
            bridge.refresh_dispatch_media(db, "parent", origin, payload)
            self.assertEqual(
                [call.args[0]["message_id"] for call in download.call_args_list], ["om_first", "om_supplement"]
            )
            bridge.refresh_dispatch_media(db, "parent", origin, payload)
            self.assertEqual(download.call_count, 2)
        self.assertEqual(payload["media"], fresh)
        self.assertEqual(payload["supplements"][0]["media"], fresh)
        self.assertEqual(json.loads(db.execute("SELECT media FROM supplement_sources").fetchone()[0]), fresh)

    def test_unsupported_media_notice_is_committed_before_ack(self):
        db = self.database()
        event = dict(self.event, message_type="sticker", chat_type="p2p", chat_id=bridge.OWNER_DM_CHAT)
        with patch.object(bridge, "notice") as notice:
            for _ in range(2):
                bridge.receive_message_frame(event, 0, threading.Event())
            self.assertEqual(
                db.execute("SELECT kind,state FROM intake_frames").fetchall(), [(bridge.UNSUPPORTED_NOTICE, "pending")]
            )
            notice.assert_not_called()
            with patch.object(bridge, "stopping", return_value=True):
                bridge.drain_auxiliary()
        notice.assert_called_once()
        self.assertEqual(db.execute("SELECT state FROM intake_frames").fetchone(), ("done",))

    def test_expired_media_lease_is_reused_and_stale_worker_cannot_overwrite(self):
        db = self.database()
        wake = threading.Event()
        event = dict(self.event, message_type="file")
        with db:
            db.execute(
                """INSERT INTO inbox(ticket,mid,event,state,media_owner,media_lease_until)
                VALUES ('ticket','om_first',?,'preprocessing','crashed',0)""",
                (json.dumps(event),),
            )
        task = Future()
        with patch.object(bridge._media_pool, "submit", return_value=task) as submit:
            bridge.prepare_media_queue(db, wake)
            fn, ticket, saved, worker_wake, owner = submit.call_args.args
            self.assertNotEqual(owner, "crashed")
            with patch.object(bridge.media, "extract_media_event", return_value={"text": "fixture"}):
                fn(ticket, dict(saved), worker_wake, "crashed")
                self.assertEqual(db.execute("SELECT media_owner FROM inbox").fetchone(), (owner,))
                fn(ticket, saved, worker_wake, owner)
            task.set_result(None)
        self.assertEqual(db.execute("SELECT state,media_owner FROM inbox").fetchone(), ("intake", None))

    def test_private_backfill_once_and_no_idle_work_queries(self):
        db = self.database()
        with db:
            db.execute("INSERT INTO inbox(ticket,mid,event,state) VALUES ('t','om_old','{}','claimed')")
            db.execute(
                "INSERT INTO work(ticket,scope,owner_chat) VALUES ('t',?,'session')",
                (json.dumps(["group", "oc_sample", ""]),),
            )
            db.execute("UPDATE inbox SET state='owner_only' WHERE ticket='t'")
        self.assertEqual(db.execute("SELECT ticket FROM private_tickets").fetchall(), [("t",)])
        statements = []
        db.set_trace_callback(statements.append)
        wake = Mock()
        with (
            patch.object(bridge, "open_bridge", return_value=db),
            patch.object(bridge, "stopping", side_effect=[False] * 10 + [True]),
            patch.object(bridge.inbox_cards, "DEFAULT_DB", self.root / "nerve.sqlite"),
        ):
            bridge.pump(wake)
        self.assertEqual(wake.wait.call_count, 10)
        self.assertFalse(any(re.search(r"\b(?:FROM|JOIN)\s+work\b", sql, re.I) for sql in statements), statements)

    def test_pump_health_coalesces_counters_and_exposes_them_to_watchdog(self):
        from tools import health_watchdog

        clock = 0
        wake = Mock()

        def wait(_delay):
            nonlocal clock
            clock += 4

        wake.wait.side_effect = wait
        write = bridge.state_files.atomic_write_json
        with (
            patch.object(bridge, "_health", dict(ready_keys=[], warnings=[])),
            patch.object(bridge, "stopping", side_effect=lambda: clock >= 60),
            patch.object(bridge, "prepare_media_queue"),
            patch.object(bridge, "recover_inbox_takeovers"),
            patch.object(bridge, "deliver", side_effect=[1, 2] + [0] * 13),
            patch.object(bridge.time, "monotonic", side_effect=lambda: clock),
            patch.object(bridge.state_files, "atomic_write_json", wraps=write) as save,
        ):
            bridge.pump(wake)
            self.assertEqual(save.call_count, 4)
            self.assertEqual((bridge._health["pump_cycles"], bridge._health["processed_count"]), (15, 3))
        payload = json.loads((self.root / "bridge_health.json").read_text())
        self.assertEqual((payload["pump_cycles"], payload["processed_count"]), (13, 3))
        self.assertEqual(payload["progress_counters"], {"pump": 13, "progress": 3})
        older = dict(payload, progress_counters={"pump": 1, "progress": 1})
        health_watchdog._bridge_progress_sample(self.root, older, 100, 200, None)
        advanced, _ = health_watchdog._bridge_progress_sample(self.root, payload, 116, 216, None)
        self.assertEqual(advanced, {"pump": 216, "progress": 216})

    def test_delivery_pump_keeps_running_when_dead_letter_cleanup_cannot_enqueue(self):
        db = self.database()
        with db:
            db.execute("""INSERT INTO inbox(ticket,mid,event,state,attempts)
                VALUES ('failed','om_failed','{}','queued',8)""")
        wake = Mock()

        def deliver(conn, *_args, **_kwargs):
            bridge.record_failure(conn, "failed", OSError())
            return 0

        with (
            patch.object(bridge, "_runtime_wake", threading.Event()),
            patch.object(bridge._acks, "submit", side_effect=bridge.IntakeBusy) as submit,
            patch.object(bridge, "deliver", side_effect=deliver) as process,
            patch.object(bridge, "stopping", side_effect=[False, False, True]),
        ):
            bridge.pump(wake)
        submit.assert_called_once()
        self.assertEqual(process.call_count, 2)
        self.assertEqual(db.execute("SELECT state,attempts FROM inbox").fetchone(), ("dead_letter", 9))
        self.assertEqual(
            db.execute("SELECT kind,state FROM intake_frames").fetchone(), (bridge.DELIVERY_FAILURE_NOTICE, "pending")
        )

    def test_sigterm_reaps_owned_child_and_waits_for_queued_work(self):
        drained = threading.Event()
        with patch.object(bridge.feishu_direct, "reset_default_client") as close_network:
            with bridge.listener_lifecycle() as runtime:

                def finish_pending():
                    runtime.stop.wait(2)
                    drained.set()

                bridge._acks.submit(finish_pending)
                # A local sleeper substitutes for the long-lived WS transport.
                with bridge.owned_consumer(
                    [sys.executable, "-B", "-c", "import time; time.sleep(30)"], cwd=self.root
                ) as child:
                    signal.raise_signal(signal.SIGTERM)
                    self.assertEqual(child.wait(timeout=3), -signal.SIGTERM)
            close_network.assert_called_once()
            self.assertTrue(drained.is_set())

    def test_saturated_fuzzy_slash_queue_still_serves_another_chat(self):
        db = self.database()
        wake, release = threading.Event(), threading.Event()

        def guess(name, argument):
            self.assertTrue(release.wait(2))

        infer = self.enter(patch.object(bridge.slash_router, "_flash_guess", side_effect=guess))
        self.enter(patch.object(bridge, "finish_typing"))
        self.enter(patch.object(bridge, "notice"))
        self.enter(patch.object(bridge, "control_view_card", return_value={"header": {"title": {"content": "model"}}}))
        send = self.enter(patch.object(bridge, "send_control_view"))
        with db:
            for i, content in enumerate(("/model unclear selection", "/model unclear selection", "/status")):
                event = dict(self.event, message_id=f"om_m{i}", chat_id=f"oc_c{i}", content=content)
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                    (str(i), event["message_id"], json.dumps(event)),
                )
        with bridge.RoutingQueue(wake, workers=1, capacity=1) as routing:
            try:
                started = time.perf_counter()
                bridge.deliver(db, self.cfg, routing=routing)
                self.assertLess(time.perf_counter() - started, 0.050)
                self.assertEqual(len(routing.jobs), 1)
                self.assertEqual(
                    db.execute("SELECT state FROM inbox ORDER BY rowid").fetchall(),
                    [("queued",), ("queued",), ("done",)],
                )
            finally:
                release.set()
            end = time.monotonic() + 2
            while db.execute("SELECT 1 FROM inbox WHERE state='queued'").fetchone():
                self.assertGreater(end, time.monotonic())
                wake.wait(0.1)
                wake.clear()
                bridge.deliver(db, self.cfg, routing=routing)
        self.assertEqual(infer.call_count, 2)
        self.assertEqual(send.call_count, 2)

    def test_unrelated_command_completes_while_same_topic_waits_for_triage(self):
        db = self.database()
        wake, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        for attr in ("finish_typing", "acknowledge_queued", "notice"):
            self.enter(patch.object(bridge, attr))

        def slow_model(_):
            release.wait(4)
            return "ignore"

        model = self.enter(patch.object(bridge.triage, "_model_decision", side_effect=slow_model))
        events = [
            dict(
                self.event,
                sender_id="ou_member",
                mentions=[],
                _verified_topic="om_root",
                root_id="om_root",
                content="还差周三那一份",
            ),
            dict(self.event, message_id="om_second", root_id="om_root"),
            dict(self.event, message_id="om_third", chat_id="oc_other"),
        ]
        with db:
            for i, event in enumerate(events):
                sql = "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')"
                db.execute(sql, (str(i), event["message_id"], json.dumps(event)))
                bridge.conversation.register(db, str(i), event, bridge.OWNER_SCOPE)
        with bridge.RoutingQueue(wake, workers=1, capacity=1) as routing:
            started = time.perf_counter()
            bridge.deliver(db, self.cfg, routing=routing)
            self.assertLess(time.perf_counter() - started, 0.050)
            states = db.execute("SELECT state FROM inbox ORDER BY rowid").fetchall()
            self.assertEqual(states, [("queued",), ("queued",), ("done",)])
            release.set()
            self.assertTrue(wake.wait(4))
            bridge.deliver(db, self.cfg, routing=routing)
        self.assertEqual(db.execute("SELECT DISTINCT state FROM inbox").fetchall(), [("done",)])
        model.assert_called_once()


if __name__ == "__main__":
    unittest.main()
