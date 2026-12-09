from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
from datetime import date
import fcntl
import io
import json
import os
from pathlib import Path
import plistlib
import re
import shlex
import socket
import sqlite3
from subprocess import CompletedProcess, TimeoutExpired
from tempfile import TemporaryDirectory
from threading import Event
import time
import unittest
from unittest.mock import MagicMock, patch

try:
    from . import health_watchdog as watchdog, playbooks
except ImportError:
    import health_watchdog as watchdog
    import playbooks


def reply(stdout="", stderr="", code=0):
    return CompletedProcess([], code, stdout, stderr)


MESSAGE_READY = "201 [event] ready event_key=im.message.receive_v1\n"
CARD_READY = "201 [event] ready event_key=card.action.trigger\n"


class ScratchTest(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)


class NetworkPathsTest(ScratchTest):
    def test_only_dual_failure_alerts_and_closed_surge_is_skipped(self):
        for surge_up, direct_ok, surge_ok in (
            (True, True, True),
            (True, False, True),
            (True, True, False),
            (False, True, False),
            (True, False, False),
            (False, False, False),
        ):
            with self.subTest(surge_up=surge_up, direct=direct_ok, surge=surge_ok):
                probe = MagicMock(side_effect=lambda route, *_: {"direct": direct_ok, "surge": surge_ok}[route])
                with patch.object(watchdog.net_resilience, "preferred_route", return_value="surge"):
                    result = watchdog.check_network_paths(proxy_probe=lambda *_: surge_up, feishu_probe=probe)
                self.assertEqual(result.status, "ok" if direct_ok or surge_ok else "failed")
                self.assertEqual(result.details["surge_up"], surge_up)
                self.assertEqual(result.details["direct_ok"], direct_ok)
                self.assertEqual(result.details["surge_ok"], surge_ok)
                self.assertEqual(result.details["preferred_route"], "surge" if surge_up else "direct")
                self.assertGreaterEqual(result.details["direct_ms"], 0)
                if not surge_up:
                    self.assertIsNone(result.details["surge_ms"])
                    probe.assert_called_once()
                else:
                    self.assertGreaterEqual(result.details["surge_ms"], 0)
                    self.assertEqual(probe.call_count, 2)
                self.assertEqual(
                    [issue.signature for issue in result.issues],
                    [] if direct_ok or surge_ok else ["both_paths_unreachable"],
                )

    def test_slow_probe_cannot_delay_healthy_path_past_budget(self):
        release = Event()
        finished = Event()

        def probe(route, *_):
            if route == "direct":
                return True
            try:
                return release.wait(2)
            finally:
                finished.set()

        try:
            started = time.monotonic()
            result = watchdog.check_network_paths(proxy_probe=lambda *_: True, feishu_probe=probe, timeout=0.2)
            self.assertLess(time.monotonic() - started, 1)
            self.assertEqual(result.status, "ok")
            self.assertTrue(result.details["surge_up"])
            self.assertFalse(result.details["surge_ok"])
        finally:
            release.set()
            self.assertTrue(finished.wait(1))

    def test_inspect_all_suppresses_bridge_restart_during_dual_failure(self):
        good = MagicMock(return_value=watchdog.Result("ok", "available"))
        bridge = MagicMock(return_value=watchdog.Result("ok", "available"))
        network = MagicMock(
            side_effect=[
                watchdog.problem("failed", "both_paths_unreachable", "offline"),
                watchdog.Result("ok", "available"),
            ]
        )
        with patch.multiple(
            watchdog,
            check_network_paths=network,
            feishu_bridge=bridge,
            heal_sentinel=good,
            orca_runtime=good,
            heal_lark_brain=good,
            remote_nodes=good,
            workers=good,
        ):
            self.assertEqual(watchdog.inspect_all(self.root, heal=True)["network_paths"].status, "failed")
            bridge.assert_called_once_with(self.root, False)
            self.assertEqual(watchdog.inspect_all(self.root, heal=True)["network_paths"].status, "ok")
            self.assertEqual(bridge.call_args.args, (self.root, True))


class SentinelWatchdogTest(ScratchTest):
    def setUp(self):
        super().setUp()
        self.private = self.root / ".pika-feishu"
        self.private.mkdir()
        self.heartbeat = self.private / "sentinel.heartbeat"
        self.now = 2000
        self.pid = 203
        self.uptime = "10:00"
        self.script = self.root / "tools/event_watcher.py"
        self.target = f"gui/{os.getuid()}/local.pika.sentinel"
        self.actions = []

    def run_command(self, *cmd):
        if cmd == ("launchctl", "print", self.target):
            return reply(
                f"state = running\npid = {self.pid}\narguments = {{\n/usr/bin/python3\n-B\n{self.script}\nwatch\n}}\n"
            )
        if cmd == ("ps", "-o", "etime=", "-p", str(self.pid)):
            return reply(self.uptime)
        if cmd[:2] == ("launchctl", "kickstart"):
            self.actions.append(cmd)
            self.pid += 1
            return reply()
        raise AssertionError(cmd)

    def write_heartbeat(self, age, *, pid=None):
        self.heartbeat.write_text(
            json.dumps({"pid": self.pid if pid is None else pid, "ts": self.now - age, "last_scan_ok": False})
        )

    def test_stale_matching_heartbeat_heals_and_cooldown_survives_new_pid(self):
        self.write_heartbeat(300)
        with (
            patch.object(watchdog, "run", side_effect=self.run_command),
            patch.object(watchdog.time, "time", return_value=self.now),
        ):
            result = watchdog.heal_sentinel(self.root)
            self.assertTrue(result.details["restart_requested"])
            self.assertTrue(watchdog.heal_sentinel(self.root).details["heal_cooldown"])
        self.assertEqual(self.actions, [("launchctl", "kickstart", "-k", self.target)])

    def test_missing_heartbeat_waits_for_startup_and_only_heals_expected_program(self):
        self.uptime = "00:10"
        with (
            patch.object(watchdog, "run", side_effect=self.run_command),
            patch.object(watchdog.time, "time", return_value=self.now),
        ):
            self.assertEqual(watchdog.heal_sentinel(self.root).status, "starting")
            self.uptime = "12:30"
            self.script = self.root / "unrelated.py"
            self.assertEqual(watchdog.heal_sentinel(self.root).issues[0].signature, "no_heartbeat")
        self.assertEqual(self.actions, [])

    def test_fresh_heartbeat_is_liveness_even_if_a_source_failed(self):
        with (
            patch.object(watchdog, "run", side_effect=self.run_command),
            patch.object(watchdog.time, "time", return_value=self.now),
        ):
            self.write_heartbeat(179)
            self.assertEqual(watchdog.heal_sentinel(self.root).status, "ok")
            self.write_heartbeat(299)
            self.assertEqual(watchdog.heal_sentinel(self.root).status, "stale")
        self.assertEqual(self.actions, [])

    def test_cli_inspect_heal_and_render_launchagent(self):
        report = {"sentinel": watchdog.Result("ok", "running")}
        state = self.private / "health.sqlite"
        with patch.object(watchdog, "inspect_all", return_value=report) as inspect:
            for command, healing in (("inspect", False), ("heal", True)):
                with redirect_stdout(io.StringIO()) as out:
                    watchdog.main([command, "--json", "--root", str(self.root), "--state-db", str(state)])
                self.assertEqual(json.loads(out.getvalue())["sentinel"]["status"], "ok")
                inspect.assert_called_with(self.root.resolve(), healing)
                self.assertEqual(state.exists(), healing)
        with redirect_stdout(io.StringIO()) as out:
            watchdog.main(["render-plist", "--root", str(self.root)])
        plist = plistlib.loads(out.getvalue().encode())
        self.assertEqual(plist["Label"], "local.pika.watchdog")
        self.assertEqual(plist["StartInterval"], 120)
        self.assertEqual(plist["ProgramArguments"][-2:], ["check", "--heal"])


class BridgeTest(ScratchTest):
    def setUp(self):
        super().setUp()
        self.bridge = self.root / "feishu-bridge/bridge.py"
        self.bridge.parent.mkdir()
        self.plist = self.root / "local.pika.feishu.plist"
        self.enterContext(patch.dict(os.environ, PIKA_LAUNCHAGENTS_DIR=str(self.root)))
        self.python_flags = ("-B",)
        self.write_plist()
        self.private = self.root / ".pika-feishu"
        self.private.mkdir()
        self.lock = self.private / "listener.lock"
        self.lock.touch()
        old = time.time() - 1000
        os.utime(self.lock, (old, old))
        self.log = self.private / "listener.log"
        self.running = False
        self.processes = ""
        self.auto_start = True
        self.kick_success = True
        self.loaded_program = self.bridge
        self.calls = []
        self.mock_run = patch.object(watchdog, "run", side_effect=self.run_command)
        self.mock_run.start()
        self.addCleanup(self.mock_run.stop)

    def write_plist(self):
        self.plist.write_bytes(
            plistlib.dumps(
                {
                    "ProgramArguments": ["/usr/bin/python3", *self.python_flags, str(self.bridge), "listen"],
                }
            )
        )

    def run_command(self, *cmd):
        self.calls.append(cmd)
        if cmd[:2] == ("launchctl", "print"):
            state = "state = running\npid = 201\n" if self.running else "state = not running\n"
            arguments = "\n".join(("/usr/bin/python3", *self.python_flags, str(self.loaded_program), "listen"))
            return reply(state + f"arguments = {{\n{arguments}\n}}\n")
        if cmd[0] == "ps":
            return reply(f"100 01:00 /sbin/launchd\n{self.processes}")
        if cmd[:2] == ("launchctl", "kickstart"):
            if not self.kick_success:
                return reply(code=1)
            if self.auto_start:
                self.running = True
                self.processes = self.process(201, age="00:01")
                self.log.write_text(MESSAGE_READY + CARD_READY)
            return reply()
        raise AssertionError(cmd)

    def process(self, pid, age="15:00", command=None):
        command = command or " ".join(("/usr/bin/python3", *self.python_flags, str(self.bridge), "listen"))
        return f"{pid} {age} {command}\n"

    def actions(self):
        return [cmd for cmd in self.calls if cmd[:2] == ("launchctl", "kickstart")]

    def test_healthy_single_instance_has_no_periodic_log_requirement(self):
        self.running = True
        self.processes = self.process(201) + self.process(202, command=f"python3 -c 'print({self.bridge} listen)'")
        self.log.write_text(MESSAGE_READY + CARD_READY)
        os.utime(self.log, (1, 1))
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.details["pid"], 201)
        self.assertFalse(self.actions())

    def test_stale_lock_heals_and_keeps_same_inode(self):
        inode = self.lock.stat().st_ino
        with patch.object(watchdog, "lock_state", side_effect=["stale", "stale", "held"]):
            result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.status, "healed")
        self.assertEqual(self.lock.stat().st_ino, inode)
        self.assertEqual(self.actions(), [("launchctl", "kickstart", f"gui/{os.getuid()}/local.pika.feishu")])

    def test_stale_listener_heals_with_combined_and_repeated_python_flags(self):
        self.python_flags = ("-Bu", "-OO")
        self.write_plist()
        with patch.object(watchdog, "lock_state", side_effect=["stale", "stale", "held"]):
            result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.status, "healed")
        self.assertEqual(len(self.actions()), 1)

    def test_python_script_options_with_values_and_option_terminator(self):
        flags = ["-B", "-u", "-O", "-W", "error::ResourceWarning", "-Xdev", "--"]
        script = (str(self.bridge), "listen")
        self.processes = self.process(201, command=shlex.join(["/usr/bin/python3", *flags, *script]))
        self.processes += self.process(202, command=shlex.join(["/usr/bin/python3", "-Bc", *script]))
        self.processes += self.process(203, command="/usr/bin/python3 -W")
        self.assertEqual(watchdog.listener_inventory(self.root, self.bridge), {201: 900})

    def test_read_only_mode_does_not_heal(self):
        result = watchdog.feishu_bridge(self.root)
        self.assertEqual(result.issues[0].signature, "exited")
        self.assertFalse(self.actions())

    def test_duplicate_processes_never_heal(self):
        self.running = True
        self.processes = self.process(201) + self.process(202, command="python3 -u ./feishu-bridge/bridge.py listen")
        result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.issues[0].signature, "duplicate")
        self.assertFalse(self.actions())

    def test_exited_launchagent_with_manual_listener_never_heals(self):
        self.processes = self.process(203)
        result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.issues[0].signature, "listener_active")
        self.assertFalse(self.actions())

    def test_actively_held_even_old_lock_never_heals(self):
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.issues[0].signature, "listener_active")
        self.assertFalse(self.actions())

    def test_recent_or_missing_lock_never_heals(self):
        os.utime(self.lock, None)
        self.assertEqual(watchdog.feishu_bridge(self.root, heal=True).issues[0].signature, "exited")
        self.lock.unlink()
        self.assertEqual(watchdog.feishu_bridge(self.root, heal=True).issues[0].signature, "exited")
        self.assertFalse(self.actions())

    def test_rechecks_after_other_listener_starts(self):
        stale = watchdog.problem("failed", "exited", "stopped")
        with patch.object(
            watchdog, "inspect_bridge", side_effect=[(stale, True), (watchdog.Result("ok", "started"), False)]
        ):
            self.assertEqual(watchdog.feishu_bridge(self.root, heal=True).status, "ok")
        self.assertFalse(self.actions())

    def test_concurrent_watchdog_does_not_try_to_launch(self):
        with (self.private / "watchdog-heal.lock").open("wb") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            self.assertEqual(watchdog.feishu_bridge(self.root, heal=True).status, "starting")
        self.assertFalse(self.actions())

    def test_mismatched_loaded_program_is_never_started(self):
        self.loaded_program = Path("/other/bridge.py")
        self.assertEqual(watchdog.feishu_bridge(self.root, heal=True).issues[0].signature, "service_mismatch")
        self.assertFalse(self.actions())

    def test_failed_kick_remains_actionable(self):
        self.kick_success = False
        result = watchdog.feishu_bridge(self.root, heal=True)
        self.assertEqual(result.status, "failed")
        self.assertEqual(result.issues[0].signature, "exited")
        self.assertIn("未确认恢复", result.summary)

    def test_old_pid_warnings_and_current_reconnection(self):
        self.running = True
        self.processes = self.process(201)
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.log.write_text((MESSAGE_READY + CARD_READY).replace("201", "200"))
            self.assertEqual(watchdog.feishu_bridge(self.root).issues[0].signature, "no_ready")
            self.log.write_text(MESSAGE_READY + CARD_READY + "Card listener interrupted\n")
            self.assertEqual(watchdog.feishu_bridge(self.root).issues[0].signature, "stream_warning")
            with self.log.open("a") as log:
                log.write("201 [source] feishu-websocket: connected\n")
            self.assertEqual(watchdog.feishu_bridge(self.root).status, "ok")
            with self.log.open("a") as log:
                log.write("Card listener interrupted\n")
            self.assertEqual(watchdog.feishu_bridge(self.root).issues[0].signature, "stream_warning")

    def test_both_subscriptions_require_the_current_pid(self):
        self.running = True
        self.processes = self.process(201)
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            for active, stale, missing in ((CARD_READY, MESSAGE_READY, "消息"), (MESSAGE_READY, CARD_READY, "卡片")):
                with self.subTest(missing=missing):
                    self.log.write_text(
                        active + stale.replace("201", "200") + "201 [source] feishu-websocket: connected\n"
                    )
                    result = watchdog.feishu_bridge(self.root)
                    self.assertEqual(result.status, "stale")
                    self.assertIn(missing, result.issues[0].message)
                    self.assertEqual(sum(result.details["subscriptions"].values()), 1)

    def test_bridge_startup_grace_ignores_transient_warnings(self):
        self.running = True
        self.processes = self.process(201, age="00:01")
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.log.write_text("Card listener interrupted\n")
            result = watchdog.feishu_bridge(self.root)
        self.assertEqual(result.status, "starting")

    def test_python3_B_listener_with_301_second_pump_stall_is_eligible(self):
        self.running = True
        self.processes = self.process(201, command=f"python3 -B {self.bridge} listen")
        now = 1796360000
        self.write_health(now, pump_heartbeat_ts=now - 301)
        target = f"gui/{os.getuid()}/local.pika.feishu"

        def recover(*cmd):
            receipt = self.run_command(*cmd)
            if cmd[:2] == ("launchctl", "print"):
                receipt.stdout = receipt.stdout.replace("/usr/bin/python3\n", "python3\n")
                receipt.stdout = receipt.stdout.replace("arguments = {\n", "arguments = { \n")
            if cmd == ("launchctl", "kickstart", "-k", target):
                self.write_health(now)
            return receipt

        with (
            self.lock.open("rb") as lock,
            patch.object(watchdog, "run", side_effect=recover),
            patch.object(watchdog.time, "time", return_value=now),
            patch.object(watchdog.sqlite3, "sqlite_version_info", (3, 51, 0)),
        ):
            fcntl.flock(lock, fcntl.LOCK_EX)
            result, eligible = watchdog.inspect_bridge(self.root, target, self.bridge, now)
            self.assertEqual(result.issues[0].signature, "pump_stalled")
            self.assertEqual(result.details["pump_heartbeat_age_sec"], 301)
            self.assertIs(eligible, True)
            self.assertIs(result.details["argv_match"], True)
            self.assertEqual(watchdog.feishu_bridge(self.root, heal=True).status, "healed")
        self.assertEqual(self.actions(), [("launchctl", "kickstart", "-k", target)])
        records = [json.loads(line) for line in (self.private / "watchdog.log").read_text().splitlines()]
        self.assertTrue(all(re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", row["ts"]) for row in records))
        self.assertEqual(len({row["trace_id"] for row in records}), 1)
        self.assertEqual(len({row["repair_id"] for row in records if row["repair_id"]}), 1)
        self.assertIn(("bridge_argv_match", "matched"), {(r["event"], r["outcome"]) for r in records})
        decisions = [r for r in records if r["event"] == "bridge_repair_eligibility"]
        self.assertEqual([r["outcome"] for r in decisions], ["eligible", "eligible"])
        self.assertTrue(decisions[-1]["repair_id"])
        self.assertEqual(decisions[-1]["summary"]["error_type"], "pump_stalled")
        advisory = next(r for r in records if r["event"] == "sqlite_wal_reset")
        self.assertEqual(advisory["summary"]["error_type"], "3.51.0")

    def write_health(self, now, **overrides):
        state = dict(
            pid=201,
            start_gen="start-1",
            event_transport="native",
            ws_state="connected",
            ws_heartbeat_ts=now,
            ready_keys=list(watchdog.NATIVE_SUBSCRIPTIONS),
            progress_heartbeat_ts=now,
            pump_heartbeat_ts=now,
        )
        (self.private / "bridge_health.json").write_text(json.dumps(dict(state, **overrides)))

    def test_counter_advances_keep_slow_batches_alive_and_are_scoped_to_start_generation(self):
        self.running = True
        self.processes = self.process(201)
        now = 1796360000
        target = f"gui/{os.getuid()}/local.pika.feishu"
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)

            def tick(seconds, pump, updates, **fields):
                self.write_health(
                    now + seconds,
                    pump_heartbeat_ts=now,
                    progress_heartbeat_ts=now,
                    progress_counters={"pump": pump, "progress": updates},
                    **fields,
                )
                return watchdog.inspect_bridge(self.root, target, self.bridge, now + seconds)

            self.assertEqual(tick(0, 10, 20)[0].status, "ok")
            result, eligible = tick(301, 11, 21)
            self.assertEqual((result.status, eligible), ("ok", False))
            self.assertEqual(result.details["progress_counters_advanced_at"], dict(pump=now + 301, progress=now + 301))
            self.assertEqual(tick(302, 11, 21)[0].status, "ok")
            result, eligible = tick(601, 11, 22)
            self.assertEqual((result.issues[0].signature, eligible), ("pump_stalled", True))
            result, eligible = tick(602, 12, 23, start_gen="start-2")
            self.assertEqual((result.issues[0].signature, eligible), ("progress_stalled", True))
            self.assertEqual(result.details["progress_counters_advanced_at"], {})

    def test_reconnect_heartbeats_do_not_extend_repair_deadline_and_cooldown_is_600_seconds(self):
        self.running = True
        self.processes = self.process(201)
        self.kick_success = False
        now = 1796360000
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)

            def tick(seconds, **fields):
                self.write_health(now + seconds, ws_state="reconnecting", **fields)
                with patch.object(watchdog.time, "time", return_value=now + seconds):
                    return watchdog.feishu_bridge(self.root, heal=True)

            self.assertEqual(tick(0).issues[0].signature, "ws_reconnecting")
            result = tick(61)
            self.assertEqual((result.issues[0].signature, result.details["ws_reconnect_age_sec"]), ("ws_stalled", 61))
            self.assertEqual(len(self.actions()), 1)
            self.assertTrue(tick(660).details["heal_cooldown"])
            self.assertEqual(len(self.actions()), 1)
            tick(661)
            self.assertEqual(len(self.actions()), 2)

            self.write_health(now + 662, ws_connected_at=now + 662)
            with patch.object(watchdog.time, "time", return_value=now + 662):
                self.assertEqual(watchdog.feishu_bridge(self.root).status, "ok")
            self.assertEqual(tick(663, ws_connected_at=now + 662).issues[0].signature, "ws_reconnecting")
        self.assertTrue(all(cmd[:3] == ("launchctl", "kickstart", "-k") for cmd in self.actions()))

    def test_jsonl_and_legacy_ready_records_can_be_mixed(self):
        self.running = True
        self.processes = self.process(201)
        ready = {"pid": 201, "event": "subscription_ready", "event_key": "card.action.trigger"}
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.log.write_text(MESSAGE_READY + json.dumps(dict(ready, pid=202)) + "\n")
            self.assertEqual(watchdog.feishu_bridge(self.root).issues[0].signature, "no_ready:card.action.trigger")
            with self.log.open("a") as stream:
                stream.write(json.dumps(ready) + "\n")
            self.assertEqual(watchdog.feishu_bridge(self.root).status, "ok")

    def test_stalled_progress_heartbeat_kickstarts_and_verifies_all_native_subscriptions(self):
        self.running = True
        self.processes = self.process(201)
        now = time.time()
        health_path = self.private / "bridge_health.json"
        state = dict(
            pid=201,
            event_transport="native",
            ws_state="connected",
            ws_heartbeat_ts=now,
            ready_keys=list(watchdog.NATIVE_SUBSCRIPTIONS),
            warnings=[],
            progress_heartbeat_ts=now - 181,
            pump_heartbeat_ts=now,
        )
        health_path.write_text(json.dumps(state))

        def recover(*cmd):
            receipt = self.run_command(*cmd)
            if cmd[:3] == ("launchctl", "kickstart", "-k"):
                health_path.write_text(json.dumps(dict(state, progress_heartbeat_ts=now)))
            return receipt

        with self.lock.open("rb") as lock, patch.object(watchdog, "run", side_effect=recover):
            fcntl.flock(lock, fcntl.LOCK_EX)
            stale = watchdog.feishu_bridge(self.root)
            self.assertEqual(stale.issues[0].signature, "progress_stalled")
            self.assertEqual(stale.status, "stale")
            healed = watchdog.feishu_bridge(self.root, heal=True)
            self.assertEqual(healed.status, "healed")
            self.assertEqual(
                watchdog.feishu_bridge(self.root).details["subscriptions"],
                dict.fromkeys(watchdog.NATIVE_SUBSCRIPTIONS, True),
            )
        self.assertEqual(self.actions(), [("launchctl", "kickstart", "-k", f"gui/{os.getuid()}/local.pika.feishu")])

    def test_missing_heartbeats_are_stale_after_startup_grace(self):
        self.running = True
        now = time.time()
        health = self.private / "bridge_health.json"
        state = dict(
            pid=201,
            event_transport="native",
            ws_state="connected",
            ready_keys=list(watchdog.NATIVE_SUBSCRIPTIONS),
            warnings=[],
            progress_heartbeat_ts=now,
            ws_heartbeat_ts=now,
            pump_heartbeat_ts=now,
        )
        with self.lock.open("rb") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            for missing in ("progress_heartbeat", "ws_heartbeat"):
                with self.subTest(missing=missing):
                    health.write_text(
                        json.dumps({key: value for key, value in state.items() if key != missing + "_ts"})
                    )
                    self.processes = self.process(201, age="00:01")
                    self.assertEqual(watchdog.feishu_bridge(self.root).status, "starting")
                    self.processes = self.process(201, age="02:00")
                    result = watchdog.feishu_bridge(self.root)
                    self.assertEqual(result.status, "stale")
                    self.assertEqual(result.issues[0].signature, missing + "_missing")
            state.update(event_transport="cli", ready_keys=list(watchdog.SUBSCRIPTIONS))
            del state["ws_heartbeat_ts"]
            health.write_text(json.dumps(state))
            self.assertEqual(watchdog.feishu_bridge(self.root).status, "ok")


class OtherProbesTest(ScratchTest):
    def test_orca_unix_runtime_connection_with_short_timeout(self):
        path = self.root / "orca-runtime.json"
        path.write_text(
            json.dumps(
                {"transports": [{"kind": "unix", "endpoint": "/tmp/orca.sock"}], "authToken": "fake-test-secret"}
            )
        )
        with patch.object(watchdog.socket, "socket") as connect:
            client = connect.return_value.__enter__.return_value
            result = watchdog.orca_runtime(path)
        connect.assert_called_once_with(socket.AF_UNIX, socket.SOCK_STREAM)
        client.settimeout.assert_called_once_with(watchdog.TIMEOUT)
        client.connect.assert_called_once_with("/tmp/orca.sock")
        self.assertEqual(result.status, "ok")
        self.assertNotIn("fake-test-secret", repr(result))
        path.write_text('{"transports":[]}')
        self.assertEqual(watchdog.orca_runtime(path).issues[0].signature, "no_socket")

    def test_freshness_disables_proxies_and_checks_all_sync_watermarks(self):
        now = 1796360000
        payload = dict.fromkeys(watchdog.SOURCES, now - 60)
        payload.update(
            messages=(now - 8000) * 1000, docs=None, pocket=now - 99999, stale_sources=["messages", "pocket"]
        )
        with (
            patch.object(watchdog.net_resilience, "ProxyHandler") as proxy,
            patch.object(watchdog.net_resilience, "build_opener") as opener,
        ):
            response = opener.return_value.open.return_value.__enter__.return_value
            response.read.return_value = json.dumps(payload).encode()
            result = watchdog.lark_brain(now=now)
        proxy.assert_called_once_with({})
        opener.return_value.open.assert_called_once_with(watchdog.FRESHNESS_URL, timeout=watchdog.TIMEOUT)
        self.assertEqual(result.status, "stale")
        self.assertEqual({issue.signature for issue in result.issues}, {"stale:messages", "unknown:docs"})

    def test_freshness_healthy_or_unrecognized(self):
        with patch.object(watchdog.net_resilience, "build_opener") as opener:
            response = opener.return_value.open.return_value.__enter__.return_value
            response.read.return_value = json.dumps(dict.fromkeys(watchdog.SOURCES, 300)).encode()
            self.assertEqual(watchdog.lark_brain(now=500).status, "ok")
            response.read.return_value = b'{"status":"ok"}'
            with self.assertRaises(ValueError):
                watchdog.lark_brain()

    def test_orca_receipt_and_remote_scope(self):
        payloads = {
            ("bot", "list"): {"bots": [{"server": {"name": "replacement"}}], "unreachable": [{"name": "japan"}]},
            ("worktree", "ps"): {
                "worktrees": [],
                "hostScope": {"hostIds": ["local", "runtime:a"], "omittedHostIds": ["runtime:b", "runtime:c"]},
            },
            ("environment", "list"): {
                "environments": [
                    {"id": "a", "name": "America"},
                    {"id": "b", "name": "japan"},
                    {"id": "c", "name": "spare node"},
                ]
            },
        }

        def orca_result(*cmd, **kwargs):
            self.assertNotIn("ORCA_ENVIRONMENT", kwargs["env"])
            self.assertNotIn("ORCA_PAIRING_CODE", kwargs["env"])
            if "spare node" in cmd:
                raise TimeoutExpired("orca", kwargs["timeout"])
            self.assertEqual(kwargs["timeout"], 6)
            return reply(json.dumps({"ok": True, "result": payloads[cmd[1:3]]}))

        with patch.object(watchdog, "run", side_effect=orca_result):
            result = watchdog.remote_nodes()
        self.assertEqual(
            result.details["nodes"],
            {"America": "reachable", "japan": "unreachable", "replacement": "reachable", "spare node": "unreachable"},
        )
        self.assertEqual(result.issues[0].command, "orca worktree ps --environment japan --json")
        self.assertIn("'spare node'", result.issues[1].command)

    def test_omitted_nodes_reachable_after_scoped_probe(self):
        payloads = {
            ("bot", "list"): {"bots": [{"server": {"name": "America"}}]},
            ("environment", "list"): {"environments": [{"id": "a", "name": "America"}, {"id": "b", "name": "japan"}]},
            ("worktree", "ps", "--limit", "1"): {
                "hostScope": {"hostIds": ["local"], "omittedHostIds": ["runtime:a", "runtime:b"]}
            },
        }
        for name in ("America", "japan"):
            payloads["worktree", "ps", "--environment", name, "--limit", "1"] = {"worktrees": []}

        def simulated_run(*cmd, timeout, env):
            if "--environment" in cmd:
                latency = 16 if "japan" in cmd else 3
                if latency > timeout:
                    raise TimeoutExpired(cmd, timeout)
                self.assertGreater(timeout, 6)
            return reply(json.dumps({"ok": True, "result": payloads[cmd[1:-1]]}))

        with patch.object(watchdog, "run", side_effect=simulated_run) as probe:
            result = watchdog.remote_nodes()
        scoped_nodes = {
            args[args.index("--environment") + 1] for args, _ in probe.call_args_list if "--environment" in args
        }
        self.assertEqual(scoped_nodes, {"America", "japan"})
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.details["nodes"], {"America": "reachable", "japan": "reachable"})

    def test_remote_fallback_probes_uncertain_paired_nodes(self):
        def call(*args, timeout=watchdog.ORCA_TIMEOUT):
            if args[:2] == ("environment", "list"):
                return {"environments": [{"id": "a", "name": "America"}, {"id": "b", "name": "japan"}]}
            if args[:2] == ("bot", "list"):
                return {"bots": []}
            if "--environment" not in args or "japan" in args:
                raise TimeoutExpired("orca", timeout)
            return {"worktrees": []}

        with patch.object(watchdog, "orca", side_effect=call):
            result = watchdog.remote_nodes()
        self.assertEqual(result.details["nodes"], {"America": "reachable", "japan": "unreachable"})
        self.assertIn("orca worktree ps --environment japan --json", [issue.command for issue in result.issues])

    def test_probe_errors_stay_local_to_their_check(self):
        with patch.multiple(
            watchdog,
            feishu_bridge=MagicMock(side_effect=TimeoutExpired("launchctl", 3)),
            check_network_paths=MagicMock(return_value=watchdog.Result("ok", "available")),
            sentinel=MagicMock(return_value=watchdog.Result("ok", "available")),
            orca_runtime=MagicMock(return_value=watchdog.Result("ok", "available")),
            lark_brain=MagicMock(side_effect=OSError("sensitive raw error")),
            remote_nodes=MagicMock(return_value=watchdog.Result("ok", "available")),
            workers=MagicMock(side_effect=watchdog.OrcaError("runtime_access_denied")),
        ):
            all_results = watchdog.inspect_all(self.root)
        self.assertEqual(all_results["feishu_bridge"].issues[0].signature, "probe:feishu_bridge:TimeoutExpired")
        self.assertEqual(all_results["orca_runtime"].status, "ok")
        self.assertEqual(all_results["remote_nodes"].status, "ok")
        self.assertNotIn("sensitive raw error", repr(all_results))
        self.assertIn("runtime_access_denied", all_results["workers"].summary)

    def test_workers_use_last_progress_and_only_flag_active_or_failed(self):
        now = 1796360000
        ages = {"state": "working", "startedAt": (now - 8000) * 1000}
        items = [
            {**ages, "id": "old"},
            {**ages, "id": "progressing", "progressUpdatedAt": now * 1000},
            {**ages, "id": "finished", "state": "completed"},
            {"id": "failed", "state": "failed"},
        ]
        with patch.object(watchdog, "orca", return_value={"items": items}) as orca:
            result = watchdog.workers(now=now)
        orca.assert_any_call("bot", "work", "list", "--bot", "pika", local=True, timeout=watchdog.ORCA_WORKERS_TIMEOUT)
        orca.assert_any_call("worktree", "ps", local=True, timeout=watchdog.ORCA_WORKERS_TIMEOUT)
        self.assertEqual([issue.signature for issue in result.issues], ["stuck:old", "failed:failed"])
        self.assertIn("检查 4 个 worker，2 个", result.summary)

    def test_working_without_a_valid_past_timestamp_is_degraded(self):
        now = 1796360000
        active = {"state": "working"}
        items = [
            dict(active, id="missing"),
            dict(active, id="invalid", startedAt="garbled"),
            dict(active, id="future", startedAt=now, progressUpdatedAt=(now + 5) * 1000),
        ]
        with patch.object(watchdog, "orca", return_value={"items": items}):
            result = watchdog.workers(now=now)
        self.assertEqual(result.status, "degraded")
        self.assertEqual(
            {issue.signature for issue in result.issues},
            {"unknown_time:missing", "unknown_time:invalid", "unknown_time:future"},
        )

    def test_orca_retries_transient_timeout_once_and_skips_retry_for_long_timeout(self):
        calls = []

        def flaky(*cmd, timeout, env):
            calls.append(timeout)
            if len(calls) == 1:
                raise TimeoutExpired(cmd, timeout)
            return reply(json.dumps({"ok": True, "result": {"items": []}}))

        with patch.object(watchdog, "run", side_effect=flaky), patch.object(watchdog.time, "sleep") as sleepy:
            res = watchdog.orca("bot", "work", "list", local=True)
        self.assertEqual(res, {"items": []})
        self.assertEqual(calls, [6, 12])
        sleepy.assert_called_once_with(watchdog.ORCA_RETRY_BACKOFF)

        with patch.object(watchdog, "run", side_effect=TimeoutExpired("orca", 6)), patch.object(watchdog.time, "sleep"):
            with self.assertRaises(TimeoutExpired):
                watchdog.orca("bot", "work", "list", local=True)

        long_calls = []

        def long_timeout(*cmd, timeout, env):
            long_calls.append(timeout)
            raise TimeoutExpired(cmd, timeout)

        with (
            patch.object(watchdog, "run", side_effect=long_timeout),
            patch.object(watchdog.time, "sleep") as sleepy_long,
        ):
            with self.assertRaises(TimeoutExpired):
                watchdog.orca("worktree", "ps", timeout=watchdog.ORCA_NODE_TIMEOUT)
        self.assertEqual(long_calls, [watchdog.ORCA_NODE_TIMEOUT])
        sleepy_long.assert_not_called()

    def test_heal_lark_brain_detects_auth_and_disk_blockers_without_kickstart(self):
        stale_res = watchdog.Result(
            "stale",
            "stale",
            [watchdog.Issue("stale:messages", "messages stale")],
            {"watermarks": {"messages": 1}, "stale_sources": ["messages"], "unknown_sources": []},
        )
        kick_calls = []

        def fake_run(*cmd, **kwargs):
            kick_calls.append(cmd)
            return reply()

        auth_reply = reply(
            stdout=json.dumps(
                {
                    "ok": False,
                    "error": {
                        "type": "authentication",
                        "subtype": "token_missing",
                        "message": "need_user_authorization",
                    },
                }
            ),
            code=1,
        )
        with (
            patch.object(watchdog, "lark_brain", return_value=stale_res),
            patch.object(watchdog, "_check_lark_brain_disk", return_value=None),
            patch.object(watchdog.net_resilience, "run_with_dual_path", return_value=auth_reply) as auth,
            patch.object(watchdog, "run", side_effect=fake_run),
        ):
            auth_res = watchdog.heal_lark_brain(self.root, now=2000)
        self.assertEqual(auth.call_args.args[0][:3], ("lark-cli", "auth", "status"))
        self.assertEqual(auth_res.status, "failed")
        self.assertEqual(auth_res.issues[0].signature, "need_user_authorization")
        self.assertTrue(auth_res.details.get("requires_owner"))
        self.assertIn("lark-cli auth login", auth_res.issues[0].command)
        self.assertEqual(kick_calls, [])

        with (
            patch.object(watchdog, "lark_brain", side_effect=OSError("connection refused")),
            patch.object(watchdog, "LARK_BRAIN_ROOT", self.root),
            patch.object(watchdog.os, "listdir", side_effect=PermissionError("Operation not permitted")),
            patch.object(watchdog, "run", side_effect=fake_run),
        ):
            disk_res = watchdog.heal_lark_brain(self.root, now=2000)
        self.assertEqual(disk_res.status, "failed")
        self.assertEqual(disk_res.issues[0].signature, "disk_permission")
        self.assertTrue(disk_res.details.get("requires_owner"))
        self.assertEqual(kick_calls, [])

    def test_heal_lark_brain_triggers_sync_and_service_restart_with_cooldown(self):
        stale_res = watchdog.Result(
            "stale",
            "stale",
            [
                watchdog.Issue("stale:messages", "messages stale"),
                watchdog.Issue("stale:docs", "docs stale"),
                watchdog.Issue("stale:index_built_at", "index stale"),
            ],
            {"watermarks": {}, "stale_sources": ["messages", "docs", "index_built_at"], "unknown_sources": []},
        )
        kicked = []

        def sync_run(*cmd, **kwargs):
            if cmd[:2] == ("launchctl", "kickstart"):
                kicked.append(cmd)
                return reply()
            raise AssertionError(cmd)

        auth_reply = reply(
            stdout=json.dumps(
                {
                    "identities": {"user": {"available": True, "status": "ready", "tokenStatus": "valid"}},
                }
            )
        )
        with (
            patch.object(watchdog, "lark_brain", return_value=stale_res),
            patch.object(watchdog, "_check_lark_brain_disk", return_value=None),
            patch.object(watchdog, "_lark_brain_sync_active", return_value=False),
            patch.object(watchdog.net_resilience, "run_with_dual_path", return_value=auth_reply),
            patch.object(watchdog, "run", side_effect=sync_run),
        ):
            first = watchdog.heal_lark_brain(self.root, now=5000)
            second = watchdog.heal_lark_brain(self.root, now=5100)
        self.assertEqual(first.status, "starting")
        self.assertEqual(len(kicked), 3)
        self.assertTrue(all("-k" not in cmd for cmd in kicked))
        self.assertEqual(second.status, "stale")
        self.assertTrue(second.details.get("heal_cooldown"))
        self.assertEqual(len(kicked), 3)

    def test_heal_lark_brain_treats_active_sync_as_starting(self):
        brain_root = self.root / "brain"
        state_dir = brain_root / "state"
        state_dir.mkdir(parents=True)
        lock_file = state_dir / "full_sync.lock"
        stale_res = watchdog.Result(
            "stale",
            "stale",
            [watchdog.Issue("stale:docs", "docs stale")],
            {"watermarks": {"docs": 1}, "stale_sources": ["docs"], "unknown_sources": []},
        )
        auth_reply = reply(
            stdout=json.dumps(
                {
                    "identities": {"user": {"available": True, "status": "ready", "tokenStatus": "valid"}},
                }
            )
        )
        with lock_file.open("wb") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertTrue(watchdog._lark_brain_sync_active(brain_root))
            with (
                patch.object(watchdog, "LARK_BRAIN_ROOT", brain_root),
                patch.object(watchdog, "lark_brain", return_value=stale_res),
                patch.object(watchdog, "_check_lark_brain_disk", return_value=None),
                patch.object(watchdog.net_resilience, "run_with_dual_path", return_value=auth_reply),
                patch.object(watchdog, "run", side_effect=AssertionError("should not kickstart")),
            ):
                res = watchdog.heal_lark_brain(self.root, now=5000)
        self.assertEqual(res.status, "starting")
        self.assertTrue(res.details.get("sync_active"))
        self.assertFalse(watchdog._lark_brain_sync_active(brain_root))

        # Service unreachable -> kickstart -k recovers to healed, then cooldown protects against spam
        service_root = self.root / "service_case"
        service_root.mkdir()
        kicked_service = []

        def svc_run(*cmd, **kwargs):
            if cmd[:2] == ("launchctl", "kickstart"):
                kicked_service.append(cmd)
                return reply()
            raise AssertionError(cmd)

        with (
            patch.object(watchdog, "_check_lark_brain_disk", return_value=None),
            patch.object(
                watchdog,
                "lark_brain",
                side_effect=[
                    OSError("refused"),
                    watchdog.Result("ok", "lark-brain 可连接。"),
                    OSError("refused"),
                ],
            ),
            patch.object(watchdog, "run", side_effect=svc_run),
        ):
            healed = watchdog.heal_lark_brain(service_root, now=6000)
            cooled = watchdog.heal_lark_brain(service_root, now=6100)
        self.assertEqual(healed.status, "healed")
        self.assertEqual(len(kicked_service), 1)
        self.assertIn("-k", kicked_service[0])
        self.assertEqual(cooled.status, "failed")
        self.assertTrue(cooled.details.get("heal_cooldown"))


class AlertStateTest(ScratchTest):
    def setUp(self):
        super().setUp()
        self.db = self.root / "state.sqlite"
        self.alerts = watchdog.AlertState(self.db)
        self.exited = watchdog.problem("failed", "exited", "bridge exited")

    def update(self, now, result=None, emit=True):
        return self.alerts.update({"bridge": result or self.exited}, now=now, emit=emit)

    def test_four_hour_cooldown_per_signature_and_recovery_reset(self):
        self.assertEqual(self.update(10, emit=False), [])
        self.assertEqual(self.update(11)[0]["signature"], "exited")
        self.assertEqual(self.update(10 + watchdog.COOLDOWN), [])
        self.assertEqual(self.update(11 + watchdog.COOLDOWN)[0]["kind"], "failure")
        duplicate = watchdog.problem("failed", "duplicate", "two instances")
        self.assertEqual(self.update(12 + watchdog.COOLDOWN, duplicate)[0]["signature"], "duplicate")
        self.assertEqual(self.update(13 + watchdog.COOLDOWN)[0]["kind"], "failure")

    def test_recovery_printed_once_even_if_observed_in_check_mode(self):
        self.update(10)
        healthy = watchdog.Result("ok", "healthy")
        self.assertEqual(self.update(20, healthy, emit=False), [])
        recovered = self.update(21, healthy)
        self.assertEqual([alert["kind"] for alert in recovered], ["recovery"])
        self.assertIn("已恢复", recovered[0]["message"])
        self.assertEqual(self.update(22, healthy), [])
        self.assertEqual(self.update(23)[0]["kind"], "failure")

    def test_unannounced_self_heal_is_silent(self):
        self.update(10, emit=False)
        self.assertEqual(self.update(20, watchdog.Result("healed", "ready")), [])
        self.assertEqual(self.update(21)[0]["kind"], "failure")

    def test_starting_and_probe_errors_do_not_recover_previous_failure(self):
        self.update(10)
        self.assertEqual(self.update(11, watchdog.Result("starting", "pending")), [])
        unknown = watchdog.problem("failed", "probe:bridge:OSError", "error")
        self.assertEqual([alert["kind"] for alert in self.update(12, unknown)], ["failure"])
        self.assertEqual(self.update(13)[0]["kind"], "recovery")
        self.assertEqual(self.update(14), [])

    def test_late_observation_cannot_bring_back_recovered_failure(self):
        self.update(10)
        self.update(20, watchdog.Result("ok", "recovered"))
        self.assertEqual(self.alerts.update({"bridge": self.exited}, now=21, emit=True, observed_at=15), [])
        self.assertEqual(self.update(22)[0]["kind"], "failure")

    def test_concurrent_formatters_only_emit_one_failure(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            counts = list(pool.map(lambda _: len(self.update(10)), range(4)))
        self.assertEqual(sum(counts), 1)

    def test_cli_formats_only_new_alerts_and_json_silence(self):
        results = {"feishu_bridge": self.exited}
        with patch.object(watchdog, "inspect_all", return_value=results):
            for args, expected in [
                (("check", "--json"), "bridge exited"),
                (("format-alert",), "bridge exited"),
                (("format-alert", "--json"), "[]"),
            ]:
                with self.subTest(args=args), patch("sys.argv", ["watchdog", *args, "--state-db", str(self.db)]):
                    out = io.StringIO()
                    with redirect_stdout(out):
                        watchdog.main()
                    self.assertIn(expected, out.getvalue())
            with patch("sys.argv", ["watchdog", "format-alert", "--state-db", str(self.db)]):
                out = io.StringIO()
                with redirect_stdout(out):
                    watchdog.main()
                self.assertEqual(out.getvalue(), "")

    def test_preview_ack_and_cooldown_are_two_distinct_steps(self):
        results = {"bridge": self.exited, "other": self.exited}
        self.assertEqual(len(watchdog.format_alert(results, self.db, commit=False, now=10)), 2)
        self.assertFalse(self.db.exists())
        alerts = watchdog.format_alert(results, self.db, commit=False, record=True, now=11)
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(list(db.execute("SELECT last_sent FROM failures")), [(None,), (None,)])
            signatures = [alerts[0]["ack_signature"]]
            self.assertEqual(watchdog.ack_alerts(db, signatures, now=20), 1)
            self.assertEqual(watchdog.ack_alerts(db, signatures, now=25), 0)
        pending = watchdog.format_alert(results, self.db, commit=False, now=19 + watchdog.COOLDOWN)
        self.assertEqual([alert["check_name"] for alert in pending], ["other"])
        pending = watchdog.format_alert(results, self.db, commit=False, now=20 + watchdog.COOLDOWN)
        self.assertEqual(len(pending), 2)

    def test_late_ack_cannot_start_cooldown_for_recurrent_failure(self):
        results = {"bridge": self.exited}
        (first,) = watchdog.format_alert(results, self.db, commit=False, record=True, now=10)
        self.update(20, watchdog.Result("ok", "healthy"), emit=False)
        (second,) = watchdog.format_alert(results, self.db, commit=False, record=True, now=30)
        self.assertEqual(watchdog.ack_alerts(self.db, [first["ack_signature"]], now=31), 0)
        self.assertEqual(watchdog.ack_alerts(self.db, [second["ack_signature"]], now=32), 1)

    def test_peek_can_ack_recovery_without_consuming_it_at_preview(self):
        self.update(10)
        healthy = {"bridge": watchdog.Result("ok", "healthy")}
        (recovery,) = watchdog.format_alert(healthy, self.db, commit=False, now=20)
        self.assertEqual(recovery["kind"], "recovery")
        self.assertEqual(watchdog.format_alert(healthy, self.db, commit=False, now=20), [recovery])
        self.assertEqual(watchdog.ack_alerts(self.db, [recovery["ack_signature"]], now=21), 1)
        self.assertEqual(watchdog.ack_alerts(self.db, [recovery["ack_signature"]], now=22), 0)
        self.assertEqual(watchdog.format_alert(healthy, self.db, now=23), [])

    def test_cli_peek_is_readonly_and_command_acks_standalone_preview(self):
        argv = ["format-alert", "--peek", "--state-db", str(self.db)]
        with patch.object(watchdog, "inspect_all", return_value={"bridge": self.exited}) as inspect:
            with redirect_stdout(io.StringIO()) as out:
                watchdog.main([*argv, "--heal"])
            self.assertFalse(self.db.exists())
            inspect.assert_called_once_with(watchdog.ROOT.resolve(), False)
            command = shlex.split(out.getvalue().splitlines()[-1])
            with redirect_stdout(io.StringIO()) as out:
                watchdog.main(command[2:])
            self.assertIn("已确认 1 条告警", out.getvalue())
            snapshot = self.db.read_bytes()
            with redirect_stdout(io.StringIO()) as out:
                watchdog.main([*argv, "--json"])
            self.assertEqual(json.loads(out.getvalue()), [])
            self.assertEqual(self.db.read_bytes(), snapshot)

    def test_alert_state_requires_two_observations_for_transient_timeout_probe(self):
        probe_timeout = watchdog.problem(
            "failed", "probe:workers:TimeoutExpired", "workers 巡检失败（TimeoutExpired）。"
        )
        healthy = watchdog.Result("ok", "workers ok")
        self.assertEqual(self.alerts.update({"workers": probe_timeout}, now=10, emit=True), [])
        # Recovering before second observation emits neither failure nor recovery
        self.assertEqual(self.alerts.update({"workers": healthy}, now=20, emit=True), [])
        # Two consecutive timeout observations emit once
        self.assertEqual(self.alerts.update({"workers": probe_timeout}, now=30, emit=True), [])
        alerts = self.alerts.update({"workers": probe_timeout}, now=40, emit=True)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["signature"], "probe:workers:TimeoutExpired")

    def test_alert_state_debounces_transient_health_signatures(self):
        healthy = watchdog.Result("ok", "healthy")
        for name, signature in (
            ("remote_nodes", "probe:remote_nodes:URLError"),
            ("feishu_bridge", "pump_stalled"),
            ("sentinel", "heartbeat_stale"),
            ("lark_brain", "stale:docs"),
        ):
            with self.subTest(name=name, signature=signature):
                state = watchdog.AlertState(self.root / f"{name}.sqlite")
                failed = watchdog.problem("failed", signature, signature)
                self.assertEqual(state.update({name: failed}, now=10, emit=True), [])
                self.assertEqual(state.update({name: healthy}, now=20, emit=True), [])
                self.assertEqual(state.update({name: failed}, now=30, emit=True), [])
                (alert,) = state.update({name: failed}, now=40, emit=True)
                self.assertEqual((alert["kind"], alert["signature"]), ("failure", signature))
        (alert,) = self.update(10)
        self.assertEqual((alert["kind"], alert["signature"]), ("failure", "exited"))


class PlaybooksTest(ScratchTest):
    def make_book(self, topic="style-guide", body="# 回话\n\n## 修订沉淀\n\n## 其他\n\n原本的正文。\n"):
        directory = playbooks.directory(self.root)
        directory.mkdir(parents=True, exist_ok=True)
        book = directory / f"{topic}.md"
        book.write_text(
            f"---\nid: {topic}\ntitle: 回话\nkeywords: [飞书, style]\naudience: 内部\nupdated: 2026-12-01\n---\n{body}",
            encoding="utf-8",
        )
        return book

    def test_local_playbooks_match_names_bilingual_and_scope(self):
        book = self.make_book()
        book.write_text(book.read_text().replace("[飞书, style]", "[示例, style]"))
        self.make_book("other").write_text(book.read_text().replace("style-guide", "other").replace("style]", "spare]"))
        self.assertEqual(len(playbooks.list_playbooks(self.root)), 2)
        for query in ("飞书 ＳＴＹＬＥ", "give me a style tip"):
            self.assertEqual(playbooks.match_playbooks(query, self.root, top_k=1)[0]["id"], "style-guide")
        self.assertFalse(playbooks.match_playbooks("unstylish", self.root))
        self.assertFalse(playbooks.match_playbooks("示例", self.root, top_k=0))

    def test_feedback_has_exact_phrases_length_tone_and_structure(self):
        book = self.make_book()
        entry = playbooks.record_edit_feedback(
            "style-guide",
            "非常感谢您的耐心等待，请问方便吗？",
            "示老师，\n- 我先核对，今天发您。",
            note="约定下一步",
            root=self.root,
        )
        self.assertIn(date.today().isoformat(), entry)
        for expected in ("请问方便吗", "我先核对", "长度", "称呼", "商量语气", "列表项", "约定下一步"):
            self.assertIn(expected, entry)
        saved = book.read_text(encoding="utf-8")
        self.assertLess(saved.index(entry), saved.index("## 其他"))
        self.assertIn(f"updated: {date.today().isoformat()}", saved)
        self.assertTrue(saved.endswith("原本的正文。\n"))

    def test_feedback_deduplicates_repeated_edits_and_creates_section(self):
        book = self.make_book(body="# 回话\n")
        learn = playbooks.record_edit_feedback
        args = ("style-guide", "We can review on Monday.", "We can review on Tuesday.")
        self.assertTrue(learn(*args, root=self.root))
        self.assertIsNone(learn(*args, note="other note", root=self.root))
        self.assertIsNone(learn("style-guide", "Review Monday.", "Review Tuesday.", root=self.root))
        self.assertIsNone(learn("style-guide", "没有 修改", "没有   修改", root=self.root))
        saved = book.read_text(encoding="utf-8")
        self.assertEqual(saved.count("<!-- edit:"), 1)
        self.assertEqual(saved.count("## 修订沉淀"), 1)

    def test_secrets_rejected_without_file_or_echo_changes(self):
        book = self.make_book()
        original = book.read_bytes()
        for secret in (
            '{"authToken": "private"}',
            "Authorization: Bearer my-short-key",
            "密钥：123456",
            "sk-exampleabcdefghijklmnop",
            "https://user:pw@example.test",
            "abcdef1234567890ABCDEF1234567890",
        ):
            for field in ("draft", "final", "note"):
                with self.subTest(field=field), self.assertRaisesRegex(ValueError, "疑似凭证"):
                    values = {"draft": "draft example", "final": "final example", "note": ""}
                    values[field] = secret
                    playbooks.record_edit_feedback(
                        "style-guide", values["draft"], values["final"], note=values["note"], root=self.root
                    )
        self.assertEqual(book.read_bytes(), original)
        self.assertFalse(book.with_suffix(".lock").exists())

    def test_path_traversal_and_symlinks_rejected(self):
        book = self.make_book()
        alias = book.with_name("alias.md")
        alias.symlink_to(book)
        with self.assertRaises(ValueError):
            playbooks.record_edit_feedback("../style-guide", "a", "b", root=self.root)
        with self.assertRaises(FileNotFoundError):
            playbooks.record_edit_feedback("alias", "a", "b", root=self.root)

    def test_concurrent_feedback_writers_keep_both_entries(self):
        book = self.make_book()

        def learn(index):
            return playbooks.record_edit_feedback("style-guide", "核对", f"核对完成 {index}", root=self.root)

        with ThreadPoolExecutor(max_workers=5) as pool:
            entries = list(pool.map(learn, [1, 1, 2, 2, 3]))
        self.assertEqual(sum(entry is not None for entry in entries), 3)
        self.assertEqual(book.read_text(encoding="utf-8").count("<!-- edit:"), 3)


if __name__ == "__main__":
    unittest.main()
