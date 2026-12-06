"""Ledger CLI and deployment checks against real, disposable SQLite databases."""

from contextlib import ExitStack, closing, redirect_stdout
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import canary
import topic_ledger as ledger


class LedgerTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = sqlite3.connect(Path(tmp.name) / "ledger.sqlite")
        self.addCleanup(self.db.close)
        ledger.schema(self.db)
        self.group = ledger.topic_key("group", "oc_room", "om_root")
        self.dm = ledger.topic_key("p2p", "oc_room")

    def test_keys_require_group_root_and_keep_dm_canonical(self):
        self.assertEqual(self.group, "group/oc_room/om_root")
        self.assertEqual(ledger.topic_key("p2p", "oc_room", "ignored"), self.dm)
        for args in (
            ("group", "oc_room"),
            ("group", "oc_room", "bad/root"),
            ("p2p", "bad/chat"),
            ("other", "oc_room"),
            ("p2p", ""),
        ):
            with self.subTest(args=args), self.assertRaises(ValueError):
                ledger.topic_key(*args)
        for key in ("group/oc_room", "p2p/oc_room/om_root", "unknown"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                ledger.get_entries(self.db, key)

    def test_upsert_order_and_topic_isolation(self):
        with patch.object(ledger.time, "time", return_value=100):
            ledger.record(self.db, self.group, "artifact", "结果", "old")
            ledger.record(self.db, self.group, "decision", "结果", "confirmed")
            ledger.record(self.db, self.dm, "artifact", "结果", "owner only")
        with patch.object(ledger.time, "time", return_value=101):
            ledger.record(self.db, self.group, "artifact", "结果", "new")
        self.assertEqual(
            ledger.get_entries(self.db, self.group, limit=1),
            [{"kind": "artifact", "label": "结果", "value": "new", "updated_at": 101}],
        )
        self.assertEqual([entry["value"] for entry in ledger.get_entries(self.db, self.group)], ["new", "confirmed"])
        self.assertEqual(ledger.get_entries(self.db, self.dm)[0]["value"], "owner only")
        self.assertEqual(ledger.get_entries(self.db, self.group, limit=0), [])
        with self.assertRaises(ValueError):
            ledger.record(self.db, self.group, "unknown", "label", "value")

    def test_injected_transaction_rolls_back_and_cleanup_keeps_cutoff(self):
        ledger.record(self.db, self.group, "worker", "dispatch", "42")
        self.db.rollback()
        self.assertEqual(ledger.get_entries(self.db, self.group), [])
        with self.db, patch.object(ledger.time, "time", return_value=1_000_000):
            ledger.record(self.db, self.group, "decision", "last week", "done")
        with self.db, patch.object(ledger.time, "time", return_value=1_000_001):
            ledger.record(self.db, self.dm, "workspace", "today", "/tmp/project")
        with self.db, patch.object(ledger.time, "time", return_value=1_000_000 + 30 * 86400):
            self.assertEqual(ledger.clear_old(self.db), 0)
        with self.db, patch.object(ledger.time, "time", return_value=1_000_001 + 30 * 86400):
            self.assertEqual(ledger.clear_old(self.db), 1)
        self.assertEqual(ledger.get_entries(self.db, self.group), [])
        self.assertEqual(len(ledger.get_entries(self.db, self.dm)), 1)

    def test_public_prompt_redacts_values_and_labels_but_keeps_shared_information(self):
        paths = (
            "/Users/name/secret project/output.csv",
            "见 /Volumes/share/private",
            "file:///tmp/draft",
            "C:\\Users\\owner\\test",
            "\\\\host\\share\\folder",
            "%2Fprivate%2Ftmp%2Fnotes",
            "/opt",
        )
        for idx, path in enumerate(paths):
            ledger.record(self.db, self.group, "artifact", f"产物 {idx}", path)
        ledger.record(self.db, self.group, "workspace", "/home/user/hidden", "工程已归档")
        ledger.record(self.db, self.group, "decision", "确认", "按第三版执行")
        link = "[报告](https://team.feishu.cn/docx/sharedDoc)"
        ledger.record(self.db, self.group, "artifact", "飞书文档", link)
        public = ledger.format_prompt_block(self.db, self.group, public=True)
        private = ledger.format_prompt_block(self.db, self.group)
        for path in (*paths, "/home/user/hidden"):
            self.assertIn(path, private)
            self.assertNotIn(path, public)
        self.assertNotIn("secret project", public)
        for allowed in ("产物 0", link, "工程已归档", "按第三版执行"):
            self.assertIn(allowed, public)
        self.assertEqual(ledger.format_prompt_block(self.db, self.dm), "")

    def test_public_prompt_checks_paths_and_secrets_in_text_and_urls(self):
        sample_key = "sk-fake-fixture-1234567890"
        hidden = (
            "prefix/Volumes/private/output.csv",
            "prefix%2fUsers%2falice%2fnotes.txt",
            "[路径](https://example.test/files/%2FUsers%2Falice%2Fnotes.txt)",
            "https://example.test/preview?path=%2FUsers%2Falice%2Fprivate%20notes.txt",
            "https://example.test/preview#prefix%2FVolumes%2Fprivate",
            "https://example.test/preview?file=C%3A%5CUsers%5Calice",
            "https://example.test/preview#%2Fmnt%2Fprivate",
            '凭据 "api_key": "synthetic-value"',
            "Authorization: Bearer synthetic-value",
            "https://example.test/path/" + sample_key,
            "https://example.test/preview?api%5Fkey=%73ynthetic-value",
            "https://example.test/preview?token%3Dsynthetic-value",
            "https://example.test/preview#client%5Fsecret%3Dsynthetic-value",
            "https://user:synthetic-value@example.test/preview",
        )
        for field in hidden:
            with self.subTest(field=field):
                ledger.record(self.db, self.group, "artifact", field, field)
                public = ledger.format_prompt_block(self.db, self.group, public=True)
                private = ledger.format_prompt_block(self.db, self.group)
                self.assertNotIn(field, public)
                self.assertIn(field, private)
                self.assertNotIn("synthetic-value", public)
        safe = "[报告](https://team.feishu.cn/docx/sharedDoc?view=compact#summary)"
        ledger.record(self.db, self.group, "artifact", "共享文档", safe)
        self.assertIn(safe, ledger.format_prompt_block(self.db, self.group, public=True))

    def test_cli_record_show_and_upsert(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "ledger.sqlite")
            command = [sys.executable, "-B", ledger.__file__]
            for value in ("old", "已确认"):
                subprocess.run(
                    [
                        *command,
                        "--db",
                        path,
                        "record",
                        "--topic",
                        self.group,
                        "--kind",
                        "decision",
                        "--label",
                        "版本",
                        "--value",
                        value,
                    ],
                    capture_output=True,
                    check=True,
                    text=True,
                )
            base = [*command, "show", "--db", path, "--topic", self.group]
            output = subprocess.check_output([*base, "--json"], text=True)
            self.assertEqual([(row["label"], row["value"]) for row in json.loads(output)], [("版本", "已确认")])
            self.assertIn("版本：已确认", subprocess.check_output(base, text=True))
            invalid = subprocess.run(
                [*command, "show", "--db", path, "--topic", "group/room"], capture_output=True, text=True
            )
            self.assertNotEqual(invalid.returncode, 0)


class CanaryTest(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        tmp = self.stack.enter_context(tempfile.TemporaryDirectory())
        self.path = Path(tmp) / "original #1.sqlite"
        self.source = self.stack.enter_context(closing(sqlite3.connect(self.path)))
        self.source.execute("PRAGMA journal_mode=WAL")
        self.source.execute("PRAGMA wal_autocheckpoint=0")
        with self.source:
            self.source.execute("CREATE TABLE sample (value TEXT)")
            self.source.execute("INSERT INTO sample VALUES ('committed in WAL')")
            self.source.execute("PRAGMA user_version=17")
        self.ps = self.stack.enter_context(
            patch.object(
                canary.subprocess,
                "run",
                return_value=subprocess.CompletedProcess(
                    [], 0, stdout="  13 S python3 -u ./feishu-bridge/bridge.py listen\n"
                ),
            )
        )
        self.rpc = self.stack.enter_context(
            patch.object(canary.orca_runtime, "call", side_effect=AssertionError("live RPC should be skipped"))
        )

    def run_cli(self, *, skip=True):
        output = io.StringIO()
        with redirect_stdout(output):
            code = canary.main(["run", "--db", str(self.path), "--json", *(["--skip-live-orca"] if skip else [])])
        report = json.loads(output.getvalue())
        return code, report["ok"], {check["name"]: check for check in report["checks"]}

    def test_cli_passes_and_keeps_original_database_and_wal_unchanged(self):
        with self.source:
            # The fallback effort migration normally runs inside windows.materialize().
            self.source.execute("CREATE TABLE fallback_launches(marker TEXT PRIMARY KEY, operation TEXT)")
            self.source.execute("CREATE TABLE inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
            self.source.execute("INSERT INTO inbox VALUES ('real', 'om_real', 'invalid on purpose', 'queued')")
        wal = self.path.with_name(self.path.name + "-wal")
        before = {path: path.read_bytes() for path in (self.path, wal)}
        code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (0, True), checks)
        self.assertEqual(len(checks), 8)
        self.assertEqual(checks["live_orca"]["status"], "skipped")
        self.assertTrue(all(check["status"] == "passed" for name, check in checks.items() if name != "live_orca"))
        self.assertTrue(all(check["duration_ms"] >= 0 for check in checks.values()))
        self.assertEqual(checks["live_orca"]["duration_ms"], 0.0)
        schema = checks["snapshot_and_schema"]
        self.assertEqual(schema["source_schema"]["user_version"], 17)
        self.assertEqual(schema["source_schema"]["tables"], ["fallback_launches", "inbox", "sample"])
        self.assertIn("progress_cards", schema["source_schema"]["missing_tables"])
        self.assertEqual(schema["snapshot_schema"]["missing_tables"], [])
        self.assertEqual(schema["snapshot_schema"]["missing_columns"], {})
        self.assertEqual(before, {path: path.read_bytes() for path in before})
        self.assertEqual(self.source.execute("SELECT state FROM inbox").fetchone(), ("queued",))
        self.rpc.assert_not_called()

    def test_backup_sees_committed_wal_and_excludes_uncommitted_changes(self):
        self.source.execute("INSERT INTO sample VALUES ('uncommitted')")
        with closing(sqlite3.connect(":memory:")) as snapshot:
            canary._snapshot(self.path, snapshot, time.monotonic() + 5)
            self.assertEqual(snapshot.execute("SELECT value FROM sample").fetchall(), [("committed in WAL",)])

    def test_missing_schema_column_fails_even_when_create_if_not_exists_succeeds(self):
        with self.source:
            self.source.execute(
                "CREATE TABLE progress_cards(ticket TEXT PRIMARY KEY, mode TEXT, card TEXT, stage TEXT)"
            )
        code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertEqual(checks["snapshot_and_schema"]["status"], "failed")
        self.assertIn("progress_cards: no such column: ping_at", checks["snapshot_and_schema"]["detail"])
        schema = checks["snapshot_and_schema"]
        self.assertIn("ping_at", schema["source_schema"]["missing_columns"]["progress_cards"])
        self.assertIn("ping_at", schema["snapshot_schema"]["missing_columns"]["progress_cards"])
        self.assertRegex(schema["location"], r"^canary\.py:\d+$")
        self.assertGreaterEqual(schema["duration_ms"], 0)
        self.assertEqual(checks["group_delivery"]["status"], "skipped")

    def test_source_path_must_exist(self):
        self.path = self.path.with_name("missing.sqlite")
        code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertEqual(checks["snapshot_and_schema"]["status"], "failed")
        self.assertIsNone(checks["snapshot_and_schema"]["source_schema"])
        self.assertIsNone(checks["snapshot_and_schema"]["snapshot_schema"])
        self.assertFalse(self.path.exists())

    def test_permission_leak_is_blocking(self):
        with patch.object(canary.bridge, "accepts", return_value=True):
            code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertIn("accepts() allowed group main chat", checks["inactive_topic_permissions"]["detail"])
        self.assertRegex(checks["inactive_topic_permissions"]["location"], r"^canary\.py:\d+$")

    def test_topic_pollution_is_blocking_even_when_message_is_denied(self):
        record_live = canary.bridge.record_live

        def pollute(db, event, *args, **kwargs):
            accepted = record_live(db, event, *args, **kwargs)
            if not accepted:
                canary.bridge.conversation.activate(db, event)
            return accepted

        with patch.object(canary.bridge, "record_live", side_effect=pollute):
            code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertIn("changed active_topics", checks["inactive_topic_permissions"]["detail"])

    def test_nested_preclaim_transaction_is_blocking(self):
        preclaim = canary.bridge.fastpath.preclaim_ticket

        def nested(db, *args, **kwargs):
            db.execute("UPDATE inbox SET state=state")
            return preclaim(db, *args, **kwargs)

        with patch.object(canary.bridge.fastpath, "preclaim_ticket", side_effect=nested):
            code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertIn("cannot start a transaction within a transaction", checks["group_delivery"]["detail"])

    def test_hot_window_validation_is_required_even_when_live_orca_is_skipped(self):
        with patch.object(canary.hotpool, "_validate", return_value="retired"):
            code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertEqual(checks["group_delivery"]["status"], "failed")

    def test_card_gate_rejects_v1_combined_markdown_and_buttons(self):
        for kind in ("v1", "combined", "button"):

            def invalid_card(text, finished=False, *, live_detail=None):
                original = {"tag": "markdown", "content": text}
                if kind == "v1":
                    return json.dumps({"elements": [original]})
                second = (
                    {"tag": "button"}
                    if kind == "button"
                    else {"tag": "markdown", "content": text + "\n" + (live_detail or "")}
                )
                return json.dumps({"schema": "2.0", "body": {"elements": [original, second]}})

            with self.subTest(kind=kind), patch.object(canary.bridge.progress, "card", side_effect=invalid_card):
                code, _, checks = self.run_cli()
                self.assertEqual(code, 1, checks)
                self.assertEqual(checks["progress_card"]["status"], "failed")

    def test_live_orca_checks_socket_result_and_actual_template_validator(self):
        w = canary.windows
        template = {
            "enabled": False,
            "prompt": w.INIT_PROMPT,
            "bot": {
                "botId": w.PIKA_ID,
                "runsIn": "new",
                "resultsTo": "none",
                "agentSetup": {
                    "agent": w.QUICK_AGENT,
                    "launch": {"model": w.QUICK_MODEL, "options": {"effort": w.QUICK_EFFORT}},
                },
            },
        }
        self.rpc.side_effect = None
        self.rpc.return_value = {"automation": template}
        code, ok, checks = self.run_cli(skip=False)
        self.assertEqual((code, ok), (0, True), checks)
        self.assertEqual([check["status"] for check in checks.values()], ["passed"] * 8)
        self.rpc.assert_called_once_with("automation.show", {"id": w.WINDOW_AUTOMATION}, timeout=2)
        template["bot"]["agentSetup"]["launch"]["options"]["fastMode"] = True
        code, ok, checks = self.run_cli(skip=False)
        self.assertEqual((code, ok), (1, False))
        self.assertIn("Hydrogen Medium", checks["live_orca"]["detail"])
        self.rpc.side_effect = ConnectionRefusedError("local Orca socket disconnected")
        code, ok, checks = self.run_cli(skip=False)
        self.assertEqual((code, ok), (1, False))
        self.assertIn("socket disconnected", checks["live_orca"]["detail"])

    def test_listener_counts_only_real_commands_and_rejects_duplicates(self):
        shell = "12 S bash -c python3 /repo/bridge.py listen\n"
        self.ps.return_value.stdout += shell
        self.assertEqual(self.run_cli()[:2], (0, True))
        self.ps.return_value.stdout += " 24 S /usr/bin/python3 /repo/feishu-bridge/bridge.py listen\n"
        code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertIn("PIDs 13, 24", checks["single_listener"]["detail"])
        self.ps.return_value.stdout = shell + " 24 Z python3 /repo/bridge.py listen\n"
        self.assertIn("0 active bridge.py", canary._listener(expected=0))
        code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertIn("found 0", checks["single_listener"]["detail"])
        self.ps.side_effect = PermissionError("cannot inspect processes")
        code, ok, checks = self.run_cli()
        self.assertEqual((code, ok), (1, False))
        self.assertIn("cannot inspect processes", checks["single_listener"]["detail"])


if __name__ == "__main__":
    unittest.main()
