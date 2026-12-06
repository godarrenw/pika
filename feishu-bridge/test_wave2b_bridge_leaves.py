"""Behavior checks for the bridge leaves with isolated state and stub transports."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from email.utils import format_datetime
import errno
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import deepseek_client
import doc_comments
import emoji_totems
import feishu_direct as direct
import feishu_markdown
import hotpool
import media
import progress
import slash_router
from tools import orca_reaper, worker_delivery


CODE_OK = (200, b'{"code":0,"data":{"message_id":"om_ok"}}')
CREDENTIALS = direct.BotCredentials("test", "test")
EVENT = {
    "file_type": "docx",
    "file_token": "file1",
    "comment_id": "c1",
    "reply_id": "r1",
    "author_open_id": "owner",
    "mentions": ["bot"],
    "comment_text": "Review",
}
POLICY = {"bot_open_id": "bot", "owner_open_id": "owner"}
INTENT = {"file_type": "docx", "file_token": "file1", "comment_id": "c1", "text": "Reply"}


class IsolatedCase(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = {"LARKSUITE_CLI_CONFIG_DIR": directory.name}

    def database(self, name):
        return closing(sqlite3.connect(self.root / name))


class RequestSafety(IsolatedCase):
    def test_unkeyed_direct_and_progress_never_replay(self):
        for failure in (
            TimeoutError(),
            (502, b""),
            (429, b""),
            (200, b'{"code":99991400}'),
            (200, b"bad receipt"),
            (200, b'{"code":99991663}'),
        ):
            with self.subTest(failure=repr(failure)):
                transport = Mock(side_effect=[failure, CODE_OK])
                surge, cli = Mock(return_value=CODE_OK), Mock()
                client = direct.DirectFeishuClient(CREDENTIALS, transport=transport)
                client._transports["surge"] = surge
                with (
                    patch.object(client, "get_tenant_access_token", return_value="test"),
                    patch.object(progress, "request", cli),
                ):
                    with self.assertRaises(progress.RequestError):
                        progress.replace_card("om_test", "{}", lambda *argv: list(argv), self.env, direct_client=client)
                transport.assert_called_once()
                surge.assert_not_called()
                cli.assert_not_called()

    def test_unkeyed_cli_never_switches_route_or_retries_rate_limit(self):
        env = dict(self.env, HTTPS_PROXY="http://proxy.invalid:3128")
        argv = ["lark-cli", "im", "reactions", "create", "--message-id", "om_test"]
        with patch.object(direct.subprocess, "check_output", side_effect=subprocess.TimeoutExpired(argv, 1)) as run:
            with self.assertRaises(subprocess.TimeoutExpired):
                progress.request(argv, env, timeout=1)
            run.assert_called_once()
        with patch.object(
            direct.subprocess,
            "check_output",
            return_value=b'{"ok":false,"error":{"status":429,"headers":{"Retry-After":"1"}}}',
        ) as run:
            with self.assertRaises(progress.RateLimited):
                progress.request(argv, env)
            run.assert_called_once()

    def test_cli_rate_limit_opens_its_own_circuit(self):
        argv = ["lark-cli", "im", "+messages-reply", "--idempotency-key", "test"]
        receipt = b'{"ok":false,"error":{"code":99991400,"headers":{"Retry-After":"1"}}}'
        delays = []
        with patch.object(direct.subprocess, "check_output", return_value=receipt) as run:
            for _ in range(300):
                with self.assertRaises(progress.RequestError):
                    progress.request(argv, self.env, sleep_fn=delays.append)
            self.assertEqual(run.call_count, 3)
        self.assertEqual(len(delays), 2)
        self.assertTrue(all(delay >= 1.0 for delay in delays))

    def test_keyed_progress_budget_spans_auth_direct_surge_and_cli(self):
        now = [100.0]
        calls = []

        def transport(method, path, *, headers, body, timeout):
            calls.append(("auth" if "/auth/" in path else "direct", timeout, json.loads(body)))
            now[0] += 2
            if "/auth/" in path:
                return 200, b'{"code":0,"tenant_access_token":"test"}'
            raise TimeoutError()

        def surge(method, path, *, headers, body, timeout):
            calls.append(("surge", timeout, json.loads(body)))
            now[0] += 3
            raise ConnectionResetError()

        def cli(argv, *, timeout, **unused):
            calls.append(("cli", timeout, argv))
            return b'{"ok":true,"data":{"message_id":"om_ok"}}'

        client = direct.DirectFeishuClient(CREDENTIALS, transport=transport)
        client._transports["surge"] = surge
        with (
            self.database("progress.db") as db,
            patch.object(direct.time, "monotonic", side_effect=lambda: now[0]),
            patch.object(direct.random, "random", return_value=0.0),
            patch.object(direct.time, "sleep"),
            patch.object(direct.subprocess, "check_output", side_effect=cli),
        ):
            db.executescript("CREATE TABLE inbox(ticket,state); INSERT INTO inbox VALUES ('t','claimed');")
            progress.schema(db)
            progress.prepare(db, "t", [("notice", "Working")])
            self.assertEqual(
                progress.post(
                    db,
                    "t",
                    {"message_id": "om_test", "chat_type": "p2p"},
                    "notice",
                    lambda *args: ["lark-cli", *args],
                    self.env,
                    direct_client=client,
                ),
                ("om_ok", None),
            )
        self.assertEqual([entry[0] for entry in calls], ["auth", "direct", "surge", "cli"])
        self.assertEqual([entry[1] for entry in calls], [5, 10, 10, 8])
        key = calls[1][2]["uuid"]
        self.assertEqual(calls[2][2]["uuid"], key)
        self.assertIn(key, calls[3][2])

    def test_retry_after_seconds_and_http_date_share_one_deadline(self):
        for status, code, header, delay in (
            (429, None, "2.5", 2.5),
            (200, 99991400, format_datetime(datetime.fromtimestamp(104, timezone.utc), usegmt=True), 4.0),
        ):
            with self.subTest(status=status, code=code):
                retry = (status, json.dumps({"code": code}).encode(), {"Retry-After": header})
                transport = Mock(side_effect=[retry, CODE_OK])
                sleep = Mock()
                client = direct.DirectFeishuClient(CREDENTIALS, transport=transport, sleep_fn=sleep)
                with (
                    patch.object(client, "get_tenant_access_token", return_value="test"),
                    patch.object(direct.time, "time", return_value=100),
                ):
                    client.reply_message("om_test", "text", {}, uuid="same-key")
                sleep.assert_called_once_with(delay)
                self.assertEqual(transport.call_count, 2)
        transport = Mock(return_value=(429, b"", {"Retry-After": "90"}))
        sleep = Mock()
        client = direct.DirectFeishuClient(CREDENTIALS, transport=transport, sleep_fn=sleep)
        with patch.object(client, "get_tenant_access_token", return_value="test"):
            with self.assertRaisesRegex(direct.DirectFeishuError, "deadline"):
                client.reply_message("om_test", "text", {}, uuid="same-key", timeout=1)
        transport.assert_called_once()
        sleep.assert_not_called()

    def test_circuit_limits_300_calls_and_allows_one_half_open_probe(self):
        now = [100.0]
        entered = threading.Event()
        finish_probe = threading.Event()
        transport = Mock(side_effect=TimeoutError())
        client = direct.DirectFeishuClient(
            CREDENTIALS, transport=transport, sleep_fn=lambda _: None, clock_fn=lambda: now[0]
        )

        def call():
            try:
                return client.reply_message("om_test", "text", {}, uuid="same-key")
            except direct.DirectFeishuError:
                return None

        def probe(*args, **kwargs):
            entered.set()
            if not finish_probe.wait(3):
                raise TimeoutError()
            return CODE_OK

        with (
            patch.object(client, "get_tenant_access_token", return_value="test"),
            patch.object(direct.random, "uniform", return_value=33),
            ThreadPoolExecutor(20) as workers,
        ):
            self.assertEqual(list(workers.map(lambda _: call(), range(300))), [None] * 300)
            self.assertEqual(transport.call_count, 3)
            now[0] = 130
            self.assertIsNone(call())
            self.assertEqual(transport.call_count, 3)
            now[0] = 133
            transport.side_effect = probe
            first = workers.submit(call)
            try:
                self.assertTrue(entered.wait(3))
                self.assertEqual(list(workers.map(lambda _: call(), range(40))), [None] * 40)
                self.assertEqual(transport.call_count, 4)
            finally:
                finish_probe.set()
            self.assertEqual(first.result(timeout=3), {"message_id": "om_ok"})
            self.assertEqual(call(), {"message_id": "om_ok"})

    def test_ws_reads_only_as_many_frames_as_it_can_run(self):
        async def exercise():
            gate = asyncio.Event()
            started = asyncio.Event()
            active = peak = received = 0

            async def recv():
                nonlocal received
                received += 1
                return b"fake frame"

            async def handle(raw):
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                if active == 2:
                    started.set()
                try:
                    await gate.wait()
                finally:
                    active -= 1

            class Frame:
                def ParseFromString(self, raw):
                    raise ValueError("stub frame")

            runner = object.__new__(direct.NativeFeishuWSRunner)
            client = SimpleNamespace(_conn=SimpleNamespace(recv=recv), _handle_message=handle)
            handlers = set()
            receiver = asyncio.create_task(
                runner._receive(SimpleNamespace(Frame=Frame), client, handlers, {"last_frame": 0, "reported": None})
            )
            try:
                await asyncio.wait_for(started.wait(), 2)
                self.assertEqual((peak, received, len(handlers)), (2, 2, 2))
            finally:
                receiver.cancel()
                await asyncio.gather(receiver, return_exceptions=True)
                gate.set()
                await asyncio.gather(*handlers)

        with patch.object(direct, "WS_FRAME_CONCURRENCY", 2):
            asyncio.run(exercise())

    def test_sdk_import_deduplicates_only_the_pkg_resources_warning(self):
        package = self.root / "lark_oapi"
        (package / "ws").mkdir(parents=True)
        (package / "__init__.py").write_text(
            "import warnings\n"
            "for _ in range(10):\n"
            '    warnings.warn("pkg_resources is deprecated as an API")\n'
            'warnings.warn("unrelated SDK warning")\n'
        )
        (package / "ws" / "__init__.py").write_text("")
        (package / "ws" / "client.py").write_text("import asyncio\nloop = asyncio.new_event_loop()\n")
        pythonpath = os.pathsep.join((str(self.root), str(Path(direct.__file__).parent)))
        child = subprocess.run(
            [
                sys.executable,
                "-B",
                "-W",
                "always",
                "-c",
                "import feishu_direct as d; assert d._load_lark() is d._load_lark()",
            ],
            env=dict(os.environ, PYTHONPATH=pythonpath),
            timeout=10,
            text=True,
            capture_output=True,
        )
        self.assertEqual(child.returncode, 0, child.stderr)
        self.assertEqual(child.stderr.count("UserWarning: pkg_resources"), 1)
        self.assertEqual(child.stderr.count("UserWarning: unrelated SDK warning"), 1)


class DurableState(IsolatedCase):
    def test_doc_comment_survives_sigkill_after_claim(self):
        path = self.root / "comments.sqlite"
        script = """
import json, os, signal, sys
from doc_comments import DocCommentStore
event, intent, policy = json.loads(sys.argv[2])
assert DocCommentStore(sys.argv[1]).enqueue(event, intent, **policy) == "owner"
os.kill(os.getpid(), signal.SIGKILL)
"""
        child = subprocess.run(
            [sys.executable, "-B", "-c", script, str(path), json.dumps([EVENT, INTENT, POLICY])],
            cwd=Path(doc_comments.__file__).parent,
            timeout=10,
            capture_output=True,
        )
        self.assertEqual(child.returncode, -signal.SIGKILL, child.stderr)
        store = doc_comments.DocCommentStore(path)
        [saved] = store.pending()
        self.assertEqual(saved["event"], EVENT)
        self.assertEqual(saved["dispatch"], INTENT)

        def send(op_id, intent):
            with self.database("comments.sqlite") as db:
                state, encoded = db.execute(
                    "SELECT state,intent FROM doc_comment_events WHERE op_id=?", (op_id,)
                ).fetchone()
                self.assertEqual(state, "sending")
                self.assertEqual(json.loads(encoded)["dispatch"], intent)
            return {"state": "unknown"}

        sender = Mock(side_effect=send)
        self.assertEqual(store.dispatch_pending(saved["op_id"], sender), {"state": "unknown"})
        reopened = doc_comments.DocCommentStore(path)
        self.assertIsNone(reopened.dispatch_pending(saved["op_id"], sender))
        self.assertEqual(reopened.state(EVENT), "unknown")
        sender.assert_called_once_with(saved["op_id"], INTENT)
        self.assertTrue(reopened.reconcile(saved["op_id"], "sent"))
        self.assertEqual(reopened.state(EVENT), "sent")

    def test_sending_after_interruption_requires_reconciliation(self):
        path = self.root / "comments.sqlite"
        store = doc_comments.DocCommentStore(path)
        store.enqueue(EVENT, INTENT, **POLICY)
        self.assertIsNone(store.begin_send(EVENT, dict(INTENT, text="Different reply")))
        op_id = store.begin_send(EVENT, INTENT)
        self.assertIsNotNone(op_id)
        reopened = doc_comments.DocCommentStore(path)
        self.assertEqual(reopened.pending(), [])
        sender = Mock()
        self.assertIsNone(reopened.dispatch_pending(op_id, sender))
        sender.assert_not_called()
        self.assertTrue(reopened.reconcile(op_id, "unknown"))

    def test_warm_claim_writes_timestamp_with_state(self):
        now = 30_000
        with self.database("bridge.sqlite") as db, db:
            hotpool.schema(db)
            db.execute("INSERT INTO warm_windows VALUES ('s','a','m','e',?,'ready')", (now - 4,))
            db.commit()
            with (
                patch.object(hotpool.time, "time", return_value=now),
                patch.object(hotpool, "_validate", return_value="claimed"),
            ):
                self.assertEqual(hotpool.acquire(db), "s")
            row = db.execute("""SELECT state,claimed_at FROM warm_windows JOIN warm_window_claims
                                USING(session)""").fetchone()
            self.assertEqual(row, ("claimed", now))

    def test_totem_legacy_migration_serializes_constructors(self):
        with self.database("totems.sqlite") as db:
            db.executescript("""CREATE TABLE totems(topic TEXT PRIMARY KEY, emoji TEXT UNIQUE, day TEXT);
                                INSERT INTO totems VALUES ('topic','a','today');""")
        with ThreadPoolExecutor(8) as workers:
            list(workers.map(lambda _: emoji_totems.TotemStore(self.root / "totems.sqlite"), range(24)))
        with self.database("totems.sqlite") as db:
            self.assertEqual(db.execute("SELECT * FROM totems").fetchone(), ("topic", "a", "today", None))


class ReaperSafety(IsolatedCase):
    def test_one_snapshot_and_proven_pika_ownership(self):
        now = 100_000
        inventory = [
            {"dispatchId": key, "state": "succeeded", "terminalState": "retained", "startedAt": now - 7200, **owner}
            for key, owner in (
                ("scoped", {}),
                ("sqlite", {}),
                ("foreign", {"bot": "other"}),
                ("unowned", {}),
                ("denied", {"bot": "other"}),
            )
        ]
        releases = []

        def cli(*args):
            if args[:3] == ("bot", "work", "list"):
                return {"items": [{"dispatchId": key} for key in ("scoped", "denied")]}
            if args[:2] == ("bot", "chats"):
                return {"chats": []}
            if args[:2] == ("orchestration", "worker-list"):
                return {"workers": inventory}
            releases.append(args[-1])
            return {}

        with self.database("bridge.sqlite") as db:
            db.executescript("""CREATE TABLE work(ticket,worker,owner_chat);
                INSERT INTO work VALUES ('t','dispatch:sqlite','s'), ('u','dispatch:foreign','s');""")
        with (
            patch.object(orca_reaper.time, "time", return_value=now),
            patch.object(orca_reaper, "_cli", side_effect=cli),
            patch.object(orca_reaper, "Bridge", wraps=orca_reaper.Bridge) as bridge,
        ):
            report = orca_reaper.reap(self.root, dry_run=False)
        bridge.assert_called_once_with(self.root, now)
        self.assertEqual(releases, ["scoped", "sqlite"])
        self.assertEqual(report["workers"]["released"], releases)

    def test_stale_claim_protections_and_probe_cursor(self):
        now = 100_000
        keys = ("live", "room", "recent", "busy1", "busy2", "orphan")
        chats = [{"id": key, "lastActivityAt": now - 20000} for key in keys]
        with self.database("bridge.sqlite") as db:
            db.executescript("""CREATE TABLE warm_windows(session,state,created);
                CREATE TABLE warm_window_claims(session,claimed_at);
                INSERT INTO warm_window_claims VALUES ('recent',99000);
                CREATE TABLE work(ticket,worker,owner_chat);
                INSERT INTO work VALUES ('t',NULL,'live');
                CREATE TABLE inbox(ticket,state);
                INSERT INTO inbox VALUES ('t','claimed');
                CREATE TABLE rooms(marker,session,room,started);
                INSERT INTO rooms VALUES ('m','room','dm',0);""")
            with db:
                db.executemany("INSERT INTO warm_windows VALUES (?,'claimed',?)", [(key, now - 20000) for key in keys])
        probes = []

        def rpc(method, params, *, timeout):
            key = params["sessionId"]
            self.assertLessEqual(timeout, 2)
            if method == "agentSession.history":
                probes.append(key)
                return {"page": {"working": key.startswith("busy")}}
            self.assertEqual(key, "orphan")
            return {"ok": True}

        with (
            patch.object(orca_reaper, "_cli", return_value={"chats": chats}),
            patch.object(orca_reaper.orca_runtime, "call", side_effect=rpc),
            patch.object(orca_reaper, "CHAT_PROBE_LIMIT", 2),
        ):
            first = orca_reaper.reap_chats(self.root, dry_run=False, now=now)
            second = orca_reaper.reap_chats(self.root, dry_run=False, now=now)
        self.assertEqual((first["probed"], first["cursor"]), (2, "busy2"))
        self.assertEqual(probes[:3], ["busy1", "busy2", "orphan"])
        self.assertEqual(second["closed"], ["orphan"])

    def test_receipt_lookup_uses_worker_and_ticket_indexes_in_one_snapshot(self):
        path = self.root / "bridge.sqlite"
        with self.database("bridge.sqlite") as db:
            db.executescript("""CREATE TABLE work(ticket TEXT PRIMARY KEY, worker TEXT);
                CREATE TABLE inbox(ticket TEXT PRIMARY KEY,state TEXT);
                CREATE INDEX inbox_state ON inbox(state);
                CREATE TABLE sent_messages(ticket TEXT PRIMARY KEY);""")
            progress.schema(db)
            with db:
                db.execute("INSERT INTO work VALUES ('t','dispatch:w')")
                db.execute("INSERT INTO inbox VALUES ('t','done')")
                db.execute("INSERT INTO sent_messages VALUES ('t')")
        with worker_delivery.read_delivery_snapshot(path) as snapshot:
            trace = []
            snapshot.db.set_trace_callback(trace.append)
            self.assertTrue(snapshot.delivered("w"))
            self.assertFalse(snapshot.delivered("unknown"))
            self.assertEqual(len(trace), 2)
            plan = list(snapshot.db.execute("EXPLAIN QUERY PLAN " + trace[0]))
            detail = " ".join(row[3] for row in plan)
            self.assertIn("worker_delivery_ticket (worker=?)", detail)
            self.assertIn("(ticket=?)", detail)
            self.assertNotIn("SCAN", detail)


class LeafRegressions(IsolatedCase):
    def test_disk_capacity_errors_leave_media_retryable(self):
        event = {"message_id": "om_test", "message_type": "image", "content": {"image_key": "img_test"}}
        for number in (errno.ENOSPC, errno.EDQUOT):
            with self.subTest(number=number):
                stub = Mock(side_effect=OSError(number, os.strerror(number)))
                with self.assertRaises(OSError) as raised:
                    media.extract_media_event(event, lark_runner=stub, media_dir=self.root)
                self.assertEqual(raised.exception.errno, number)
                self.assertNotIn("_media", event)
        stub = Mock(return_value=subprocess.CompletedProcess([], 1, "", "write: no space left on device"))
        with self.assertRaises(OSError) as raised:
            media.extract_media_event(event, lark_runner=stub, media_dir=self.root)
        self.assertEqual(raised.exception.errno, errno.ENOSPC)
        stub.side_effect = FileNotFoundError("normal attachment warning")
        self.assertTrue(media.extract_media_event(event, lark_runner=stub, media_dir=self.root)["warnings"])

    def test_footer_prefers_chat_with_one_read_only_query(self):
        path = self.root / "footer.sqlite"
        prefs = slash_router.FooterPreferences(path)
        self.assertTrue(prefs.enabled_for("missing", "missing"))
        self.assertFalse(path.exists())
        prefs.set_enabled("owner:o", False)
        prefs.set_enabled("chat:c", True)
        db = prefs._reader()
        trace = []
        db.set_trace_callback(trace.append)
        try:
            self.assertTrue(prefs.enabled_for("c", "o"))
            self.assertFalse(prefs.enabled_for("other", "o"))
            self.assertEqual(len(trace), 2)
            self.assertTrue(all(statement.startswith("SELECT") for statement in trace))
            with self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
                db.execute("DELETE FROM footer")
        finally:
            db.set_trace_callback(None)

    def test_deepseek_opener_isolation_and_usage_sync(self):
        url = "https://stub.invalid/completions"
        with ThreadPoolExecutor(1) as workers:
            first = deepseek_client._http_opener(url, {})
            self.assertIs(first, deepseek_client._http_opener(url, {}))
            self.assertIsNot(first, deepseek_client._http_opener(url, {"https": "http://proxy.invalid"}))
            self.assertIsNot(first, workers.submit(deepseek_client._http_opener, url, {}).result())
        path = self.root / "usage.jsonl"
        with (
            patch.object(deepseek_client.fcntl, "flock", wraps=deepseek_client.fcntl.flock) as flock,
            patch.object(deepseek_client.os, "fsync", wraps=os.fsync) as fsync,
        ):
            deepseek_client.record_direct_usage({"id": "answer"}, caller="test", usage_log_path=path)
        flock.assert_called_once()
        fsync.assert_called_once()
        self.assertEqual(json.loads(path.read_text())["response_id"], "answer")

    def test_markdown_whitespace_wrappers(self):
        text = " \n" * 2_000 + "```md\n" + " \n" * 2_000 + "content\n" + "\t\n" * 2_000 + "```"
        self.assertEqual(feishu_markdown.unwrap_outer_markdown_fence(text), "content")
