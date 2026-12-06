"""Run the diagnostic CLI against synthetic local state."""

from contextlib import closing, redirect_stdout, redirect_stderr
from io import StringIO
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

if __package__:
    from . import pika_diagnose as diagnose
else:
    import pika_diagnose as diagnose


class DiagnoseTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write(self, filename, data):
        path = self.root / filename
        path.parent.mkdir(exist_ok=True)
        path.write_text(data, encoding="utf-8")
        return path

    def jsonl(self, filename, *records):
        return self.write(filename, "".join(json.dumps(record) + "\n" for record in records))

    def cli(self, *args):
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(diagnose.main(["--private-dir", str(self.root), *args]), 0)
        return json.loads(output.getvalue())

    def test_diagnose_filters_by_timestamp_and_includes_current_status(self):
        now = time.time()
        self.jsonl("bridge.jsonl.2", {"ts": now - 1860, "level": "ERROR", "event": "before_window"})
        self.jsonl("bridge.jsonl.1", {"ts": now - 900, "level": "WARNING", "event": "archive"})
        self.jsonl("bridge.jsonl", {"timestamp": now * 1000, "level": "INFO", "event": "active"})
        self.write(
            "bridge_health.json",
            json.dumps(
                {
                    "pump_heartbeat_ts": now,
                    "pid": 123,
                    "event_transport": "native",
                    "ready_keys": ["message", "cli_faketoken12345678"],
                    "message": "private status text",
                }
            ),
        )
        self.write("sentinel.heartbeat", json.dumps({"ts": now, "pid": 124, "last_scan_ok": True}))
        self.write("bridge.json", json.dumps({"status": "private_config"}))
        report = self.cli("diagnose", "--since", "30m")
        self.assertEqual(report["levels"], {"WARNING": 1, "INFO": 1})
        self.assertEqual([r["event"] for r in report["records"]], ["archive", "active"])
        self.assertEqual({r["file"] for r in report["status"]}, {"bridge_health.json", "sentinel.heartbeat"})
        self.assertNotIn("private", json.dumps(report))
        self.assertNotIn("cli_faketoken", json.dumps(report))

    def test_trace_selectors_expand_related_spans_and_scan_rotated_auth_logs(self):
        self.jsonl(
            "bridge.jsonl.2",
            {
                "ts": 1000,
                "event": "start",
                "trace_id": "abc",
                "event_id": "ev-1",
                "message_id": "om_42",
                "ticket": 13,
                "dispatch_id": "dispatch:ctx-4",
                "body": "private message",
                "token": "private token",
            },
            {"ts": 1200, "event": "unrelated", "trace_id": "abcdef", "event_id": "ev-10"},
        )
        self.write("logs/auth-debug.log.1", "1970-01-01T00:18:20Z WARNING trace_id=abc event=auth\n")
        self.jsonl("bridge.jsonl", {"ts": 1300, "event": "end", "trace_id": "abc"})
        for selector in (
            ("abc",),
            ("--event-id", "ev-1"),
            ("--message-id", "om_42"),
            ("--ticket", "13"),
            ("--dispatch-id", "ctx-4"),
        ):
            with self.subTest(selector=selector):
                report = self.cli("trace", *selector)
                self.assertEqual(report["matches"], 3)
                self.assertEqual([r["event"] for r in report["records"]], ["start", "auth", "end"])
                self.assertNotIn("private", json.dumps(report))

    def test_trace_matches_escaped_ids_and_ignores_legacy_payload(self):
        self.write("bridge.jsonl", '{"trace_id":"tr\\u0061ce","event":"match"}\n')
        self.write("listener.log", '2030-01-01 00:00:00 INFO message="some text trace_id=trace"\n')
        report = self.cli("trace", "trace")
        self.assertEqual(report["matches"], 1)
        self.assertEqual(report["records"][0]["file"], "bridge.jsonl")

    def test_status_records_participate_in_correlated_trace(self):
        self.write(
            "worker-status.json",
            json.dumps(
                {
                    "workers": {
                        "worker1": {
                            "dispatchId": "ctx-1",
                            "traceId": "trace-10",
                            "state": "running",
                            "description": "private work description",
                        }
                    },
                }
            ),
        )
        self.jsonl("worker.jsonl", {"ts": 1000, "trace_id": "trace-10", "event": "dispatch.started"})
        report = self.cli("trace", "--dispatch-id", "dispatch:ctx-1")
        self.assertEqual(report["matches"], 2)
        self.assertEqual([r["file"] for r in report["records"]], ["worker-status.json", "worker.jsonl"])
        self.assertNotIn("private", json.dumps(report))

    def test_malformed_oversize_and_symlink_files_do_not_break_diagnostics(self):
        self.write(
            "bridge.jsonl",
            "x" * (diagnose.MAX_LINE_BYTES + 8) + "\n{broken\n" + '{"trace_id":"trace-a","event":"valid"}\n',
        )
        self.write("bad-status.json", "{bad")
        self.write("large_status.json", " " * (diagnose.MAX_STATUS_BYTES + 1))
        (self.root / "duplicate.log").symlink_to(self.root / "bridge.jsonl")
        os.mkfifo(self.root / "pipe.log")
        report = self.cli("trace", "trace-a")
        self.assertEqual(report["matches"], 1)
        self.assertEqual(report["incomplete"], ["invalid_status", "long_line", "status_limit"])

    def test_scan_bounds_report_partial_results(self):
        self.write("watchdog.log", "x" * 128 + "\n" + "trace_id=match\n")
        with patch.object(diagnose.obs, "TOTAL_LOG_BYTES", 40):
            report = self.cli("trace", "match")
        self.assertEqual(report["matches"], 1)
        self.assertEqual(report["incomplete"], ["log_byte_limit"])
        with patch.object(diagnose, "MAX_SECONDS", 0):
            report = self.cli("diagnose")
        self.assertEqual(report["incomplete"], ["deadline"])

    def test_cli_no_mutations_even_with_wal_state(self):
        database = self.root / "bridge.sqlite"
        with closing(sqlite3.connect(database)) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("CREATE TABLE payload(data)")
            db.execute("INSERT INTO payload VALUES ('abc')")
            db.commit()
            self.jsonl("listener.log", {"ts": time.time(), "trace_id": "abc"})
            cli_dir = self.root / "tools"
            cli_dir.mkdir()
            script = Path(diagnose.__file__)
            shutil.copyfile(script, cli_dir / script.name)
            for name in ("private_config.py", "pika_deploy_config.py"):
                shutil.copyfile(script.with_name(name), cli_dir / name)
            shutil.copyfile(diagnose.obs.__file__, cli_dir / "pika_observability.py")
            environment = os.environ.copy()
            environment.pop("PYTHONDONTWRITEBYTECODE", None)

            def snapshot():
                return {
                    p.relative_to(self.root): (p.stat().st_mtime_ns, p.read_bytes() if p.is_file() else None)
                    for p in self.root.rglob("*")
                }

            before = snapshot()
            start = time.monotonic()
            result = subprocess.run(
                [sys.executable, str(cli_dir / script.name), "trace", "abc", "--private-dir", str(self.root)],
                capture_output=True,
                text=True,
                timeout=10,
                check=True,
                env=environment,
            )
            self.assertLess(time.monotonic() - start, 10)
            self.assertEqual(json.loads(result.stdout)["matches"], 1)
            self.assertEqual(snapshot(), before)

    def test_invalid_selector_and_interval_rejected(self):
        for args in (
            ("trace",),
            ("trace", "abc", "--event-id", "evt"),
            ("trace", "sk-privatecredential"),
            ("diagnose", "--since", "0m"),
        ):
            with self.subTest(args=args), redirect_stderr(StringIO()), self.assertRaises(SystemExit) as result:
                self.cli(*args)
            self.assertEqual(result.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
