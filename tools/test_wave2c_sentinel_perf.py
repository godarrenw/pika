"""Sentinel hot paths and failure recovery with isolated SQLite files and stub clients."""

from collections.abc import Mapping
from contextlib import ExitStack, closing, redirect_stderr
import io
import json
from pathlib import Path
import re
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import approval_cards as approval, event_watcher as watcher, inbox_cards as inbox
    from . import patrol_engine as patrol, run_patrol_cycle as hourly
else:
    import approval_cards as approval
    import event_watcher as watcher
    import inbox_cards as inbox
    import patrol_engine as patrol
    import run_patrol_cycle as hourly


def median_ms(operation):
    trials = []
    for _ in range(9):
        start = time.perf_counter_ns()
        operation()
        trials.append((time.perf_counter_ns() - start) / 1_000_000)
    return statistics.median(trials)


class SentinelRegressionTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        self.path = self.root / "nerve.sqlite"
        stack.enter_context(patch.object(watcher, "DEFAULT_DB", self.path))
        stack.enter_context(patch.object(watcher, "BRIDGE_DB", self.root / "bridge.sqlite"))
        stack.enter_context(patch.object(patrol, "BRAIN_ARCHIVE_MESSAGES", self.root / "archive"))
        stack.enter_context(patch.object(watcher, "_workspace", return_value="test-worktree"))
        watcher.clear_triage_cache()

    def test_10000_context_lookups_in_a_single_chat(self):
        mids = [f"om_{i}" for i in range(10_000)]
        rows = [dict(message_id=mid, ts=1_700_000_000 + i, sender="s", text=str(i)) for i, mid in enumerate(mids)]
        positions, messages = watcher._build_chat_context_index(
            {"groups": [{"kind": "messages", "chat_id": "oc_lab", "items": rows}]}
        )
        chat = positions["oc_lab"]
        accesses = []

        class LookupOnly(Mapping):
            def __getitem__(self, key):
                accesses.append(key)
                return chat[key]

            def __len__(self):
                return len(chat)

            def __iter__(self):
                raise AssertionError("context lookup must not scan the chat")

        index = {"oc_lab": LookupOnly()}, messages
        for i, mid in enumerate(mids):
            context = watcher._recent_context_for(
                index, chat_key="oc_lab", message_id=mid, stamp=None, sender_name="s", body="", reply_to_id=None
            )
            self.assertIs(context, chat[mid]["context"])
            self.assertEqual(
                context, (tuple(f"s: {j}" for j in range(max(0, i - watcher.RECENT_CONTEXT_LIMIT), i)), None)
            )
        self.assertEqual(accesses, mids)

    def trace_bridge_reads(self, statements):
        connect = patrol.connect

        def reader(database, **kwargs):
            self.assertIn("mode=ro", database)
            db = connect(database, **kwargs)
            db.set_trace_callback(statements.append)
            return db

        return patch.object(patrol, "connect", side_effect=reader)

    def test_10000_bridge_probe_ids_and_schema_cache(self):
        path = self.root / "bridge.sqlite"
        mids = dict.fromkeys((f"om_{i}" for i in range(10_000)))
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript(
                "CREATE TABLE inbox(mid TEXT PRIMARY KEY, state);"
                "CREATE TABLE work(mid TEXT PRIMARY KEY);"
                "INSERT INTO inbox VALUES ('om_99','done'),('om_9999','done');"
                "INSERT INTO inbox(rowid,mid,state) VALUES (20000,'unrequested','done');"
            )

        def lookup():
            return watcher._bridge_handled_ids(mids, db_path=path)

        self.assertEqual(lookup(), {"om_99", "om_9999"})
        traced = []
        with self.trace_bridge_reads(traced) as opened:
            self.assertEqual(lookup(), {"om_99", "om_9999"})
            opened.assert_called_once()
            self.assertEqual(traced.count("BEGIN"), 1)
            self.assertEqual(traced.count("PRAGMA schema_version"), 1)
            self.assertFalse(any("table_info" in sql or "pragma_index" in sql for sql in traced))
            batches = [sql for sql in traced if "FROM inbox WHERE mid" in sql]
            self.assertEqual(len(batches), 40)
            self.assertLessEqual(max(sql.count("'om_") for sql in batches), 256)
            with closing(sqlite3.connect(path)) as db, db:
                plan = db.execute("EXPLAIN QUERY PLAN " + batches[0]).fetchall()
                self.assertTrue(any("SEARCH inbox" in row[3] and "mid=?" in row[3] for row in plan), plan)
                db.execute("ALTER TABLE work ADD COLUMN worker TEXT")
                db.execute("INSERT INTO work VALUES ('om_1',''),('om_2','claimed')")
            self.assertEqual(lookup(), {"om_2", "om_99", "om_9999"})
            self.assertTrue(any("table_info" in sql for sql in traced))

    def test_10000_bridge_ids_with_a_receipt_for_every_message(self):
        path = self.root / "full.sqlite"
        mids = {f"om_{i:032x}": None for i in range(10_000)}
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript(
                "CREATE TABLE inbox(mid TEXT UNIQUE,state TEXT);CREATE TABLE work(mid TEXT UNIQUE,worker TEXT);"
            )
            db.executemany("INSERT INTO inbox VALUES (?,'done')", ((mid,) for mid in mids))
            db.executemany("INSERT INTO work VALUES (?,'worker')", ((mid,) for mid in mids))

        traced = []
        with self.trace_bridge_reads(traced) as opened:
            self.assertEqual(watcher._bridge_handled_ids(mids, db_path=path), set(mids))
        opened.assert_called_once()
        inbox_reads = [sql for sql in traced if "FROM inbox" in sql]
        self.assertLessEqual(len(inbox_reads), 41)  # One rowid span query and 40 batches.
        pages = re.findall(r"\browid BETWEEN (\d+) AND (\d+)", "\n".join(inbox_reads), re.I)
        self.assertEqual(len(pages), 40)
        self.assertLessEqual(max(int(last) - int(first) + 1 for first, last in pages), 256)
        self.assertFalse(any(re.search(r"\b(?:FROM|JOIN)\s+work\b", sql, re.I) for sql in traced))

    def test_worker_cursor_migration_increment_and_no_unchanged_wal_bytes(self):
        workers = {f"worker-{i}": {"state": "working", "revision": 1} for i in range(160)}
        with closing(watcher.open_db(self.path)) as db:
            with db:
                watcher._store_cursor(db, "orca_workers", workers, 100)

            def commit(current, now):
                old = db.execute("SELECT cursor,updated_at FROM watermarks WHERE source='orca_workers'").fetchone()
                return watcher._commit(db, "orca_workers", old, current, [], now, None)

            commit(workers, 101)
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            before = db.total_changes
            commit(workers, 102)
            self.assertEqual(db.total_changes, before)
            self.assertEqual(Path(str(self.path) + "-wal").stat().st_size, 0)
            self.assertEqual(watcher._last_worker_scan(watcher._worker_clock(db), 101), 102)
            workers["worker-10"] = {"state": "finished", "revision": 2}
            commit(workers, 103)
            self.assertEqual(db.total_changes - before, 2)  # one worker + the watermark
            self.assertEqual(watcher._read_workers(db), workers)

    def test_legacy_queue_order_and_empty_index(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TABLE pending_dispatch(fingerprint TEXT PRIMARY KEY,payload TEXT,batch_id TEXT)")
            db.executemany("INSERT INTO pending_dispatch VALUES (?,NULL,NULL)", ((str(i),) for i in range(10_000)))
        with closing(watcher.open_db(self.path)) as db, db:
            self.assertEqual(
                db.execute("SELECT seq FROM pending_dispatch WHERE fingerprint='9999'").fetchone(), (10_000,)
            )
            query = "SELECT payload FROM pending_dispatch WHERE payload IS NOT NULL ORDER BY seq"
            ops = []
            db.set_progress_handler(lambda: ops.append(1) or 0, 1)
            self.assertEqual(db.execute(query).fetchall(), [])
            db.set_progress_handler(None, 0)
            self.assertLess(len(ops), 40)
            self.assertIn("pending_by_seq", str(db.execute("EXPLAIN QUERY PLAN " + query).fetchall()))
            self.assertIn(
                "emitted_by_kind_time",
                str(
                    db.execute(
                        """EXPLAIN QUERY PLAN SELECT fingerprint
                FROM emitted_events WHERE kind=? AND emitted_at>? ORDER BY emitted_at,fingerprint""",
                        ("lark_update", 0),
                    ).fetchall()
                ),
            )

    def test_lost_auto_repair_receipt_reuses_committed_id_after_reopen(self):
        item = watcher.event("health_alerts", "health_auto_repair", "incident", "worker unavailable", service="workers")
        sessions = {}
        ids = []

        def launch(method, params):
            request_id = params["operationId"]
            with closing(sqlite3.connect(self.path)) as reader:
                self.assertEqual(
                    reader.execute(
                        "SELECT agent FROM launch_operations WHERE operation_id=?", (request_id,)
                    ).fetchone(),
                    (params["agent"],),
                )
            ids.append(request_id)
            session = sessions.setdefault(request_id, f"worker-{len(sessions) + 1}")
            if len(ids) == 1:
                raise RuntimeError("Orca local runtime did not return a receipt")
            return {"outcome": {"kind": "structured", "sessionId": session}}

        with closing(watcher.open_db(self.path)) as db:
            self.assertEqual(watcher.dispatch_auto_repair(db, item, launcher=launch)["status"], "uncertain")
        with closing(watcher.open_db(self.path)) as db:
            self.assertEqual(watcher.dispatch_auto_repair(db, item, launcher=launch)["session_id"], "worker-1")
            self.assertEqual(watcher.dispatch_auto_repair(db, item, launcher=launch)["status"], "cooldown_skipped")
        self.assertEqual(len(ids), 2)
        self.assertEqual(len(sessions), 1)

    def test_jev_eight_second_budget_and_durable_replay_without_source_rows(self):
        self.assertEqual((watcher.JEV_TRIAGE_BUDGET, watcher.JEV_CALL_TIMEOUT, watcher.JEV_CONCURRENCY), (8.0, 2.0, 4))
        source = "lark_brain_freshness"
        stamp = 1_700_000_000
        rows = [
            dict(message_id=f"om_{i}", sender="同事", text=f"@示例用户 数据 {i} 如何？", ts=stamp + 1)
            for i in range(32)
        ]
        page = {"groups": [{"kind": "messages", "items": rows, "chat_id": "oc_test"}]}
        lock = threading.Lock()
        active = peak = calls = 0
        timeouts = []
        first_wave = threading.Barrier(watcher.JEV_CONCURRENCY, timeout=2.0)
        stop = threading.Event()
        self.addCleanup(stop.set)
        self.addCleanup(first_wave.abort)

        def decide(**options):
            nonlocal active, peak, calls
            with lock:
                calls += 1
                call_no = calls
                active += 1
                peak = max(active, peak)
                timeouts.append(options["timeout"])
            try:
                if call_no <= watcher.JEV_CONCURRENCY:
                    first_wave.wait()
                else:
                    stop.wait(min(0.2, options["timeout"]))
            finally:
                with lock:
                    active -= 1
            return {"actionable": True}

        with closing(watcher.open_db(self.path)) as db, db:
            watcher._store_cursor(db, source, {"messages": stamp}, stamp)
        with (
            patch.object(watcher, "JEV_TRIAGE_BUDGET", 0.45),
            patch.object(watcher, "JEV_CALL_TIMEOUT", 0.2),
            patch.object(watcher, "JEV_TIMEOUT_GRACE", 0.05),
            patch.dict(watcher.SOURCES, {source: watcher._brain}, clear=True),
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 1}),
            patch.object(watcher, "_catch_up", return_value=page),
            patch.object(watcher.jev_client, "triage_inbox_message", side_effect=decide),
        ):
            start = time.monotonic()
            first = watcher.scan(db_path=self.path)
            elapsed = time.monotonic() - start
        self.assertEqual(first["errors"][source], "JevBudgetExceeded")
        self.assertEqual(peak, 4)
        self.assertGreater(min(timeouts), 0)
        self.assertLessEqual(max(timeouts), 0.2)
        self.assertLess(elapsed, 1.5)  # includes SQLite opens and event serialization
        with closing(watcher.open_db(self.path)) as db:
            saved = db.execute("SELECT COUNT(*) FROM triage_candidates").fetchone()[0]
            self.assertGreater(saved, 0)
            self.assertEqual(saved + len(first["events"]), len(rows))
            self.assertEqual(
                json.loads(db.execute("SELECT cursor FROM watermarks").fetchone()[0])["messages"], stamp + 1
            )
        # The scan can return at its deadline before its workers release their slots.
        slots = watcher._JEV_SLOTS
        acquired = 0
        try:
            for _ in range(watcher.JEV_CONCURRENCY):
                self.assertTrue(slots.acquire(timeout=3), "the first scan must release every worker slot")
                acquired += 1
        finally:
            for _ in range(acquired):
                slots.release()
        watcher.clear_triage_cache()
        with (
            patch.dict(watcher.SOURCES, {source: watcher._brain}, clear=True),
            patch.object(patrol, "_brain_request", return_value={"messages": stamp + 1}),
            patch.object(watcher, "_catch_up", return_value={"groups": []}),
            patch.object(watcher.jev_client, "triage_inbox_message", return_value={"actionable": True}),
        ):
            second = watcher.scan(db_path=self.path)
        self.assertEqual(len(second["events"]), saved)
        with closing(watcher.open_db(self.path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM triage_candidates").fetchone()[0], 0)
        print(f"Jev elapsed {elapsed:.3f} s, peak {peak}, deferred and replayed {saved}", file=sys.stderr)

    def test_bad_rows_and_slow_source_leave_healthy_events_available(self):
        release = threading.Event()
        done = threading.Event()

        def slow(*args):
            try:
                release.wait(3)
                return {"late": True}, []
            finally:
                done.set()

        valid = watcher.event("ok", "test", "valid", "healthy")
        with closing(watcher.open_db(self.path)) as db, db:
            db.execute("INSERT INTO sentinel_state VALUES(1,1)")
            db.execute("INSERT INTO watermarks VALUES('corrupt','{bad',1)")
            db.execute("INSERT INTO pending_dispatch(fingerprint,payload) VALUES('broken','oops')")
        try:
            with (
                patch.dict(watcher.SOURCE_TIMEOUTS, {"slow": 0.05}),
                patch.dict(
                    watcher.SOURCES,
                    {"slow": slow, "corrupt": Mock(side_effect=AssertionError), "ok": lambda *args: ({}, [valid])},
                    clear=True,
                ),
            ):
                start = time.monotonic()
                report = watcher.scan(db_path=self.path, for_dispatch=True)
                self.assertLess(time.monotonic() - start, 1)
                self.assertEqual(report["events"], [valid])
                self.assertEqual(
                    report["errors"],
                    {"corrupt": "InvalidCursor", "slow": "TimeoutError", "pending_dispatch": "InvalidPayload:1"},
                )
        finally:
            release.set()
            self.assertTrue(done.wait(1))
        with closing(watcher.open_db(self.path)) as db:
            self.assertEqual(db.execute("SELECT payload FROM invalid_dispatch").fetchone(), ("oops",))
            self.assertIsNone(db.execute("SELECT 1 FROM watermarks WHERE source='slow'").fetchone())

    def test_failed_candidate_commit_cannot_advance_the_message_cursor(self):
        source = "lark_brain_freshness"
        actionable = watcher.event(source, "lark_update", "ready", "ready")
        deferred = {
            "item": watcher.event(source, "lark_update", "later", "later"),
            "options": {"text": "later"},
            "cache_key": "later",
        }
        with closing(watcher.open_db(self.path)) as db:
            with db:
                watcher._store_cursor(db, source, {"messages": 10}, 10)
                db.execute("""CREATE TRIGGER fail_cursor BEFORE INSERT ON watermarks
                    BEGIN SELECT RAISE(ABORT, 'injected interruption'); END""")
            old = db.execute("SELECT cursor, updated_at FROM watermarks").fetchone()
            next_cursor = {"messages": 20, "_triage_pending": [deferred]}
            with self.assertRaises(sqlite3.IntegrityError):
                watcher._commit(db, source, old, next_cursor, [actionable], 20, None)
            self.assertEqual(db.execute("SELECT cursor,updated_at FROM watermarks").fetchone(), old)
            self.assertEqual(db.execute("SELECT count(*) FROM triage_candidates").fetchone()[0], 0)
            self.assertEqual(db.execute("SELECT count(*) FROM emitted_events").fetchone()[0], 0)
            db.execute("DROP TRIGGER fail_cursor")
            watcher._commit(db, source, old, next_cursor, [actionable], 20, None)
            self.assertEqual(watcher._candidate_backlog(db, {}), [deferred])

    def test_malformed_approval_receipts_preserve_nonce(self):
        with closing(patrol.open_db(self.root / "patrol.sqlite")) as db:
            for raw in ("", "{", "[]"):
                proposal = patrol.register_proposal(
                    db, title=f"test {raw}", draft_text="request", target_kind="feishu_dm", target_id=patrol.OWNER_ID
                )
                patrol.mark_proposal_status(db, proposal["proposal_id"], "executing")
                sender = Mock(side_effect=lambda args: json.loads(raw))
                result = approval.finish_approval_async(db, proposal, lark_runner=sender)
                self.assertEqual(result["status"], "execution_uncertain")
                self.assertEqual(result["proposal"]["nonce"], proposal["nonce"])
                approval.finish_approval_async(db, proposal, lark_runner=sender)
                sender.assert_called_once()

    def test_failed_patrol_sends_are_capped_at_five(self):
        with closing(patrol.open_db(self.root / "patrol.sqlite")) as db:
            for i in range(12):
                patrol.register_proposal(
                    db, title=f"test-{i}", draft_text="request", target_kind="feishu_dm", target_id=patrol.OWNER_ID
                )
            failed = Mock(side_effect=TimeoutError)
            with patch.object(
                patrol, "collect_signals", return_value={"status": "ok", "sources": {}, "new_proposal_ids": []}
            ):
                report = approval.patrol_once(db, limit=100, lark_runner=failed)
            self.assertEqual(len(report["errors"]), 5)
            self.assertEqual(failed.call_count, 5)

    def test_multiple_markdown_blocks_fit_both_feishu_serializers(self):
        for elements in (
            [{"tag": "markdown", "content": ch * 10_000} for ch in "中文"],
            [
                {
                    "tag": "column_set",
                    "columns": [
                        {
                            "elements": [
                                {"tag": "markdown", "content": '"' * 20_000},
                                {"tag": "markdown", "content": "🙂\n" * 10_000},
                            ]
                        }
                    ],
                }
            ],
        ):
            card = inbox._truncate_card({"body": {"elements": elements}})
            self.assertLessEqual(len(inbox._dump(card).encode()), 28_000)
            self.assertLessEqual(len(json.dumps(card, ensure_ascii=False).encode()), 28_000)

    def test_hourly_consumer_advances_independently_of_dispatch(self):
        item = watcher.event("lark_brain_freshness", "lark_update", "test", "one")
        with closing(watcher.open_db(self.path)) as db:
            with db:
                db.execute("INSERT INTO sentinel_state VALUES(1,1)")
            cursor = {"messages": 100, "freshness_snapshot": {"messages": 123, "docs": 120}}
            watcher._commit(db, "lark_brain_freshness", None, cursor, [item], 123, None)
            with db:
                db.execute("UPDATE pending_dispatch SET payload=NULL")
        with patch.object(watcher, "scan", side_effect=AssertionError) as scan:
            result = hourly.event_signals(self.path)
            self.assertEqual(result["events"][0]["fingerprint"], item["fingerprint"])
            self.assertEqual(result["freshness"]["messages"], 123)
            self.assertEqual(result["freshness"]["docs"], 120)
            self.assertFalse(hourly.event_signals(self.path)["events"])
            scan.assert_not_called()

    def test_sigterm_during_delivery_preserves_heartbeat_and_structured_log(self):
        release, started = threading.Event(), threading.Event()
        beats = []
        previous = signal.getsignal(signal.SIGTERM)

        def deliver(events):
            started.set()
            release.wait(3)

        def heartbeat(**kw):
            beats.append(kw)
            if len(beats) == 2:
                signal.raise_signal(signal.SIGTERM)
                release.set()

        with (
            redirect_stderr(io.StringIO()),
            patch.object(watcher, "_inbox_cycle", side_effect=deliver) as send,
            patch.object(watcher, "_loop_cycle"),
            patch.object(watcher, "_nightly_dream"),
            patch.object(watcher, "_refresh_atlas"),
            patch.object(watcher, "write_heartbeat", side_effect=heartbeat),
            patch.object(watcher, "scan", return_value={"events": []}),
        ):
            try:
                watcher.main(["watch", "--interval", "0.02", "--dispatch"])
            finally:
                release.set()
        self.assertTrue(started.is_set())
        send.assert_called_once()
        self.assertEqual(len(beats), 2)
        self.assertIs(signal.getsignal(signal.SIGTERM), previous)
        logs = [json.loads(line) for line in (self.root / "sentinel.jsonl").read_text().splitlines()]
        self.assertEqual(logs[-1]["event"], "watch.stopped")
        for record in logs:
            self.assertRegex(record["ts"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
            self.assertRegex(record["trace_id"], r"^[0-9a-f]{32}$")

    def test_cli_help_under_120ms(self):
        def help_text():
            return subprocess.check_output(
                [sys.executable, "-B", watcher.__file__, "watch", "--help"], cwd=self.root, text=True, timeout=3
            )

        self.assertIn("--dispatch", help_text())
        self.assertLess(median_ms(help_text), 120)


if __name__ == "__main__":
    unittest.main()
