import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import stat
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, patch
import urllib.error

import bridge
import progress_monitor
import surge_switch
import windows


TICKET_A = "a" * 48
TICKET_B = "b" * 48
OWNER_CHAT = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
FAKE_KEY = "example-test-key"
GROUP_NAME = "AI-Proxy"


class _FakeResponse:
    def __init__(self, payload, *, status=200):
        self.status = status
        self.headers = {}
        raw = (
            b"" if payload is None else (payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8"))
        )
        self._stream = io.BytesIO(raw)

    def read(self, limit=-1):
        return self._stream.read(limit)

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self._stream.close()
        return False


class _FakeSurgeOpener:
    def __init__(self, *, current="Node-A", groups=None, post_error=None, get_error=None):
        self.current = current
        self.groups = groups or {}
        self.post_error = post_error
        self.get_error = get_error
        self.calls = []

    def open(self, request, timeout=None):
        raw_body = request.data.decode("utf-8") if request.data else ""
        body = json.loads(raw_body) if raw_body else None
        headers = {k.lower(): v for k, v in request.header_items()}
        self.calls.append((request.get_method(), request.full_url, headers, body, timeout))
        if request.get_method() == "GET":
            if self.get_error is not None:
                raise self.get_error
            if "/v1/policy_groups/select" in request.full_url:
                return _FakeResponse({"policy": self.current})
            if "/v1/policy_groups" in request.full_url:
                return _FakeResponse(self.groups)
        if request.get_method() == "POST":
            if self.post_error is not None:
                raise self.post_error
            self.current = body["policy"]
            return _FakeResponse({})
        raise AssertionError(f"Unexpected Surge request: {request.get_method()} {request.full_url}")


def _write_key_file(root: Path, content: str = FAKE_KEY + "\n", mode: int = 0o600) -> Path:
    path = root / "surge.key"
    path.write_text(content, encoding="utf-8")
    os.chmod(path, mode)
    return path


class SurgeSwitchUnitTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.key_file = _write_key_file(self.root)
        self.base_env = {
            "PIKA_SURGE_API_URL": "http://127.0.0.1:6171",
            "PIKA_SURGE_API_KEY_FILE": str(self.key_file),
            "PIKA_SURGE_AI_GROUP": GROUP_NAME,
            "PIKA_SURGE_FALLBACK_NODES": "Node-A,Node-B,Node-C",
            "PIKA_SURGE_SWITCH_COOLDOWN_SECONDS": "180",
        }

    def test_disabled_noop_creates_no_files_or_requests(self):
        opener = _FakeSurgeOpener()
        for env in ({}, {"PIKA_SURGE_API_URL": "http://127.0.0.1:6171"}, {"PIKA_SURGE_AI_GROUP": GROUP_NAME}):
            with self.subTest(keys=sorted(env)):
                res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, opener=opener)
                self.assertEqual(res.status, "disabled")
                self.assertFalse(res.switched)
        self.assertEqual(opener.calls, [])
        self.assertFalse((self.root / surge_switch.STATE_FILENAME).exists())

    def test_loopback_validation_rejects_non_loopback_and_accepts_loopback_variants(self):
        opener = _FakeSurgeOpener()
        for bad_url in (
            "http://192.168.1.10:6171",
            "http://example.com:6171",
            "https://127.0.0.1:6171",
            "http://0.0.0.0:6171",
            "http://user:pass@127.0.0.1:6171",
            "http://127.0.0.1:6171/v1",
            "http://127.0.0.1:badport",
        ):
            with self.subTest(bad_url=bad_url):
                env = {**self.base_env, "PIKA_SURGE_API_URL": bad_url}
                res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, opener=opener, now=1000.0)
                self.assertEqual(res.status, "rejected")
                self.assertEqual(res.reason, "non_loopback_url")
                self.assertFalse(res.switched)
        self.assertEqual(opener.calls, [])

        for idx, good_url in enumerate(("http://127.0.0.1:6171", "http://localhost:6171", "http://[::1]:6171")):
            with self.subTest(good_url=good_url):
                env = {**self.base_env, "PIKA_SURGE_API_URL": good_url}
                res = surge_switch.maybe_switch_node(
                    state_dir=self.root, env=env, opener=opener, now=1000.0 + idx * 200.0
                )
                self.assertEqual(res.status, "switched")
                self.assertTrue(res.switched)

    def test_key_file_permissions_symlink_missing_and_env_override(self):
        opener = _FakeSurgeOpener()
        bad_file = self.root / "world.key"
        bad_file.write_text(FAKE_KEY, encoding="utf-8")
        os.chmod(bad_file, 0o644)
        res_perm = surge_switch.maybe_switch_node(
            state_dir=self.root,
            env={**self.base_env, "PIKA_SURGE_API_KEY_FILE": str(bad_file)},
            opener=opener,
            now=1000.0,
        )
        self.assertEqual((res_perm.status, res_perm.reason), ("rejected", "insecure_key_file"))

        link_file = self.root / "link.key"
        link_file.symlink_to(self.key_file)
        res_link = surge_switch.maybe_switch_node(
            state_dir=self.root,
            env={**self.base_env, "PIKA_SURGE_API_KEY_FILE": str(link_file)},
            opener=opener,
            now=1000.0,
        )
        self.assertEqual((res_link.status, res_link.reason), ("rejected", "insecure_key_file"))

        res_missing = surge_switch.maybe_switch_node(
            state_dir=self.root,
            env={**self.base_env, "PIKA_SURGE_API_KEY_FILE": str(self.root / "nope.key")},
            opener=opener,
            now=1000.0,
        )
        self.assertEqual((res_missing.status, res_missing.reason), ("skipped", "key_file_missing"))
        self.assertEqual(opener.calls, [])

        override_env = {**self.base_env, "PIKA_SURGE_API_KEY": "override-secret-key"}
        override_env.pop("PIKA_SURGE_API_KEY_FILE")
        res_override = surge_switch.maybe_switch_node(state_dir=self.root, env=override_env, opener=opener, now=1000.0)
        self.assertTrue(res_override.switched)
        self.assertEqual(opener.calls[0][2]["x-key"], "override-secret-key")

    def test_real_loopback_http_bypasses_env_proxy(self):
        seen_headers = []
        proxy_hits = []
        redirect_hits = []

        class ProxyTrap(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                return

            def do_GET(self):
                proxy_hits.append(self.path)
                self.send_response(502)
                self.end_headers()

            do_POST = do_GET
            do_CONNECT = do_GET

        class RedirectTrap(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                return

            def do_GET(self):
                redirect_hits.append(self.path)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(json.dumps({"policy": "Node-Trap"}).encode("utf-8"))

        proxy_server = ThreadingHTTPServer(("127.0.0.1", 0), ProxyTrap)
        redirect_server = ThreadingHTTPServer(("127.0.0.1", 0), RedirectTrap)
        self.addCleanup(proxy_server.shutdown)
        self.addCleanup(proxy_server.server_close)
        self.addCleanup(redirect_server.shutdown)
        self.addCleanup(redirect_server.server_close)
        threading.Thread(target=proxy_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()
        threading.Thread(target=redirect_server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()

        class Handler(BaseHTTPRequestHandler):
            redirect_once = False

            def log_message(self, *_args):
                return

            def do_GET(self):
                if Handler.redirect_once:
                    self.send_response(302)
                    self.send_header("Location", f"http://127.0.0.1:{redirect_server.server_address[1]}/steal-key")
                    self.end_headers()
                    return
                seen_headers.append(self.headers.get("X-Key"))
                body = json.dumps({"policy": "Node-A"}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"{}")

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True).start()

        proxy_url = f"http://127.0.0.1:{proxy_server.server_address[1]}"
        env = {**self.base_env, "PIKA_SURGE_API_URL": f"http://127.0.0.1:{server.server_address[1]}"}
        strip_keys = {
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "http_proxy",
            "https_proxy",
            "NO_PROXY",
            "no_proxy",
            "ALL_PROXY",
            "all_proxy",
        }
        clean_proxy_env = {k: v for k, v in os.environ.items() if k not in strip_keys}
        clean_proxy_env.update(HTTP_PROXY=proxy_url, HTTPS_PROXY=proxy_url, http_proxy=proxy_url, https_proxy=proxy_url)
        with patch.dict(os.environ, clean_proxy_env, clear=True):
            Handler.redirect_once = True
            redirected = surge_switch.maybe_switch_node(state_dir=self.root, env=env, now=990.0)
            Handler.redirect_once = False
            res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, now=1000.0)
        self.assertEqual(
            (redirected.status, redirected.switched, redirected.error_type), ("error", False, "ValueError")
        )
        self.assertEqual(redirect_hits, [])
        self.assertEqual(proxy_hits, [])
        self.assertTrue(res.switched)
        self.assertEqual(res.selected_policy, "Node-B")
        self.assertEqual(seen_headers, [FAKE_KEY])

    def test_round_robin_cooldown_0600_state_and_masked_telemetry(self):
        opener = _FakeSurgeOpener(current="Node-A")
        first = surge_switch.maybe_switch_node(
            reason="location_400", state_dir=self.root, ticket=TICKET_A, env=self.base_env, opener=opener, now=1000.0
        )
        self.assertEqual((first.status, first.previous_policy, first.selected_policy), ("switched", "Node-A", "Node-B"))
        self.assertEqual(opener.calls[1][3], {"group_name": GROUP_NAME, "policy": "Node-B"})

        state_path = self.root / surge_switch.STATE_FILENAME
        self.assertEqual(stat.S_IMODE(state_path.lstat().st_mode), 0o600)

        # Within 180s cooldown across another service ("sentinel"): skipped without HTTP.
        suppressed = surge_switch.maybe_switch_node(
            reason="network_error",
            state_dir=self.root,
            service="sentinel",
            env=self.base_env,
            opener=opener,
            now=1179.0,
        )
        self.assertEqual(suppressed.status, "cooldown")
        self.assertFalse(suppressed.switched)
        self.assertEqual(suppressed.cooldown_remaining, 1.0)
        self.assertEqual(len(opener.calls), 2)

        second = surge_switch.maybe_switch_node(state_dir=self.root, env=self.base_env, opener=opener, now=1180.0)
        self.assertEqual((second.previous_policy, second.selected_policy), ("Node-B", "Node-C"))
        third = surge_switch.maybe_switch_node(state_dir=self.root, env=self.base_env, opener=opener, now=1360.0)
        self.assertEqual((third.previous_policy, third.selected_policy), ("Node-C", "Node-A"))

        log_text = (self.root / "bridge-progress.jsonl").read_text(encoding="utf-8")
        self.assertIn("surge.node_switch", log_text)
        self.assertNotIn(FAKE_KEY, log_text)
        self.assertNotIn(GROUP_NAME, log_text)
        self.assertNotIn("Node-A", log_text)
        self.assertNotIn("Node-B", log_text)

    def test_round_robin_when_current_outside_fallback_pool(self):
        opener = _FakeSurgeOpener(current="Other-Node")
        # Simulate Surge ignoring or lagging on current value while rotating candidate index.
        with patch.object(
            opener,
            "open",
            side_effect=[
                _FakeResponse({"policy": "Other-Node"}),
                _FakeResponse({}),
                _FakeResponse({"policy": "Other-Node"}),
                _FakeResponse({}),
            ],
        ):
            r1 = surge_switch.maybe_switch_node(state_dir=self.root, env=self.base_env, opener=opener, now=1000.0)
            r2 = surge_switch.maybe_switch_node(state_dir=self.root, env=self.base_env, opener=opener, now=1200.0)
        self.assertEqual(r1.selected_policy, "Node-A")
        self.assertEqual(r2.selected_policy, "Node-B")

    def test_auto_discovery_and_exclude_patterns(self):
        env = dict(self.base_env)
        env.pop("PIKA_SURGE_FALLBACK_NODES")
        env["PIKA_SURGE_EXCLUDE_PATTERNS"] = "direct,REJECT"
        opener = _FakeSurgeOpener(
            current="Node-A",
            groups={
                GROUP_NAME: [
                    {"name": "DIRECT"},
                    {"name": "Node-A"},
                    {"name": "Reject-All"},
                    {"name": "Node-C"},
                ]
            },
        )
        res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, opener=opener, now=1000.0)
        self.assertTrue(res.switched)
        self.assertEqual(res.selected_policy, "Node-C")

        exhausted = _FakeSurgeOpener(current="Node-C", groups={GROUP_NAME: ["DIRECT", "Node-C"]})
        res_none = surge_switch.maybe_switch_node(state_dir=self.root, env=env, opener=exhausted, now=1200.0)
        self.assertEqual(res_none.status, "no_candidates")
        self.assertFalse(res_none.switched)

    def test_graceful_degradation_on_http_401_timeout_network_and_bad_json(self):
        errors = (
            ("http_401", urllib.error.HTTPError("http://127.0.0.1:6171", 401, "Unauthorized", {}, None), "http_401"),
            ("timeout", TimeoutError("timed out"), "timeout"),
            ("url_err", urllib.error.URLError("refused"), "request_failed"),
            ("bad_json", None, "request_failed"),
        )
        for idx, (label, err, expected_reason) in enumerate(errors):
            with self.subTest(error=label):
                opener = _FakeSurgeOpener(get_error=err)
                if label == "bad_json":
                    opener.open = MagicMock(return_value=_FakeResponse(b"not-json"))
                res = surge_switch.maybe_switch_node(
                    state_dir=self.root, env=self.base_env, opener=opener, now=1000.0 + idx
                )
                self.assertEqual(res.status, "error")
                self.assertEqual(res.reason, expected_reason)
                self.assertFalse(res.switched)
        # Failed switches must not record cooldown, so a healthy recovery switch runs immediately.
        ok = surge_switch.maybe_switch_node(
            state_dir=self.root, env=self.base_env, opener=_FakeSurgeOpener(current="Node-A"), now=1010.0
        )
        self.assertTrue(ok.switched)


class ProgressMonitorSurgeIntegrationTest(unittest.TestCase):
    def setUp(self):
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.enter_context(patch.object(bridge, "PRIVATE", self.root))
        stack.enter_context(patch.object(bridge, "config", return_value={"group": bridge.JOINED, "owner_dm": True}))
        self.now = 1_796_540_000.0
        stack.enter_context(patch.object(progress_monitor.time, "time", side_effect=lambda: self.now))
        stack.enter_context(patch.object(bridge, "verify_identity"))
        stack.enter_context(patch.object(bridge, "finish_typing"))
        self.cards = stack.enter_context(patch.object(bridge.progress, "patch_card"))
        self.sent = []
        self.histories = {}
        stack.enter_context(
            patch.object(bridge.telemetry, "_read_history", side_effect=lambda s, *_a, **_kw: self.histories[s])
        )
        stack.enter_context(patch.object(bridge.telemetry.orca_runtime, "call", return_value={}))
        stack.enter_context(patch.object(windows, "send_recovery", side_effect=self._fake_send_recovery))
        self.db = bridge.open_bridge()
        self.addCleanup(lambda: self.db.close())
        windows.schema(self.db)
        self.key_file = _write_key_file(self.root)
        self.surge_env = {
            "PIKA_SURGE_API_URL": "http://127.0.0.1:6171",
            "PIKA_SURGE_API_KEY_FILE": str(self.key_file),
            "PIKA_SURGE_AI_GROUP": GROUP_NAME,
            "PIKA_SURGE_FALLBACK_NODES": "Node-A,Node-B",
            "PIKA_SURGE_SWITCH_COOLDOWN_SECONDS": "180",
        }

    def _fake_send_recovery(self, session, prompt, request_id, *, before_send):
        if not before_send():
            raise windows.RecoverySendCancelled()
        self.sent.append((session, prompt, request_id))
        return {"orcaSessionId": session, "requestId": request_id}

    def _seed_ticket(self, ticket: str, chat: str, *, reason: str = "network_error"):
        event = {
            "type": bridge.EVENT,
            "message_id": f"om_{ticket[:8]}",
            "chat_id": bridge.OWNER_DM_CHAT,
            "chat_type": "p2p",
            "sender_id": bridge.OWNER,
            "sender_type": "user",
            "message_type": "text",
            "content": "核对任务",
            "create_time": str(int(self.now * 1000)),
        }
        self.histories[chat] = {
            "working": False,
            "queuedMessages": [],
            "hasOlder": False,
            "latestTurn": {"itemId": "t1", "turn": {"turnId": "t1"}},
        }
        with self.db:
            self.db.execute(
                "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'claimed')",
                (ticket, event["message_id"], json.dumps(event)),
            )
            bridge.conversation.register(self.db, ticket, event, bridge.OWNER_SCOPE)
            self.db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (chat, ticket))
            self.db.execute(
                """INSERT INTO progress_cards(ticket,mode,card,stage,ping_at,task_origin,task_summary)
                VALUES (?,'card','om_card','正在核对',?,?,?)""",
                (ticket, self.now + 60, json.dumps(event), event["content"]),
            )
        live = {
            "upstream_network_error": reason != "silent_stall",
            "silent_stall": reason == "silent_stall",
            "recovery_reason": reason,
            "upstream_failure_key": f"{chat}/t1",
            "owner_turn_identity": ["t1", "t1"],
            "session_idle_seconds": 120,
        }

        activity = MagicMock(side_effect=lambda _ticket: dict(live))
        activity.cache = {}
        bridge.quiet_updates(self.db, activity)

    def test_progress_monitor_switches_once_shares_cooldown_and_degrades(self):
        opener = _FakeSurgeOpener(current="Node-A")
        self._seed_ticket(TICKET_A, OWNER_CHAT)
        self.now += 10
        with (
            patch.dict(os.environ, self.surge_env),
            patch.object(surge_switch, "_build_direct_opener", return_value=opener),
        ):
            bridge.quiet_updates(self.db)
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRIED_SWITCHED)
        self.assertIn("已切换代理出口节点", self.sent[0][1])
        self.assertEqual(len(opener.calls), 2)

        # Second ticket within cooldown reuses cooldown and does not call Surge again.
        chat_b = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        self._seed_ticket(TICKET_B, chat_b)
        self.now += 10
        with (
            patch.dict(os.environ, self.surge_env),
            patch.object(surge_switch, "_build_direct_opener", return_value=opener),
        ):
            bridge.quiet_updates(self.db)
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRIED)
        self.assertNotIn("已切换代理出口节点", self.sent[1][1])
        self.assertEqual(len(opener.calls), 2)

    def test_progress_monitor_degrades_cleanly_on_surge_failure_and_skips_silent_stall(self):
        broken_opener = _FakeSurgeOpener(get_error=TimeoutError("surge unreachable"))
        self._seed_ticket(TICKET_A, OWNER_CHAT)
        self.now += 10
        with (
            patch.dict(os.environ, self.surge_env),
            patch.object(surge_switch, "_build_direct_opener", return_value=broken_opener),
        ):
            bridge.quiet_updates(self.db)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.UPSTREAM_RETRIED)

        stall_opener = _FakeSurgeOpener(current="Node-A")
        chat_b = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
        self._seed_ticket(TICKET_B, chat_b, reason="silent_stall")
        self.now += 10
        with (
            patch.dict(os.environ, self.surge_env),
            patch.object(surge_switch, "_build_direct_opener", return_value=stall_opener),
            patch.object(windows, "compact_session", return_value={"action": "skipped"}),
        ):
            bridge.quiet_updates(self.db)
        self.assertEqual(stall_opener.calls, [])
        self.assertEqual(self.cards.call_args.args[1], progress_monitor.SILENT_STALL_RETRIED_NO_COMPACT)
