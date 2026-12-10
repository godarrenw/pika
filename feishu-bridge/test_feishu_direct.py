"""Unit tests for feishu_direct.py (DirectFeishuClient & NativeFeishuWSRunner)."""

import asyncio
import base64
import contextlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit
import unittest
from unittest import mock

import feishu_direct
from tools.net_resilience import classify_lark_operation

_get_default_client = feishu_direct.get_default_client


def _json_response(payload, status=200):
    return status, json.dumps(payload, ensure_ascii=False).encode("utf-8")


class CredentialLoadingTests(unittest.TestCase):
    def setUp(self):
        self._env_backup = {
            k: os.environ.get(k)
            for k in (
                "PIKA_FEISHU_APP_ID",
                "PIKA_FEISHU_APP_SECRET",
                "PIKA_FEISHU_DOMAIN",
                "PIKA_FEISHU_BRAND",
            )
        }
        for k in self._env_backup:
            os.environ.pop(k, None)

    def tearDown(self):
        for k, v in self._env_backup.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def test_env_credentials_and_repr_masks_secret(self):
        os.environ["PIKA_FEISHU_APP_ID"] = "cli_test_app"
        os.environ["PIKA_FEISHU_APP_SECRET"] = "super_secret_value_123"
        creds = feishu_direct.load_bot_credentials(Path("/nonexistent"))
        self.assertIsNotNone(creds)
        self.assertEqual(creds.app_id, "cli_test_app")
        self.assertEqual(creds.source, "env")
        self.assertNotIn("super_secret_value_123", repr(creds))
        self.assertIn("***", repr(creds))

    def test_keychain_config_returns_none_gracefully(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "config.json"
            cfg.write_text(
                json.dumps(
                    {
                        "apps": [
                            {
                                "name": "pika",
                                "appId": "cli_keychain_app",
                                "appSecret": {"source": "keychain", "id": "opaque-ref-123"},
                                "brand": "feishu",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            self.assertIsNone(feishu_direct.load_bot_credentials(tmp))
            diag = feishu_direct.diagnose_bot_credentials(tmp)
            self.assertFalse(diag["available"])
            self.assertEqual(diag["reason"], "secret_in_keychain")
            self.assertEqual(diag["app_id"], "cli_keychain_app")

    def test_plaintext_config_and_direct_file_precedence(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = Path(tmp) / "config.json"
            cfg.write_text(
                json.dumps(
                    {
                        "apps": [
                            {
                                "name": "pika",
                                "appId": "cli_cfg",
                                "appSecret": "cfg_sec",
                                "brand": "lark",
                            }
                        ]
                    }
                ),
                encoding="utf-8",
            )
            creds = feishu_direct.load_bot_credentials(tmp)
            self.assertEqual(creds.app_id, "cli_cfg")
            self.assertEqual(creds.domain, feishu_direct.LARK_DOMAIN)

            direct = Path(tmp) / "direct_credentials.json"
            direct.write_text(
                json.dumps(
                    {
                        "app_id": "cli_direct",
                        "app_secret": "direct_sec",
                    }
                ),
                encoding="utf-8",
            )
            creds2 = feishu_direct.load_bot_credentials(tmp)
            self.assertEqual(creds2.app_id, "cli_direct")
            self.assertEqual(creds2.source, "direct_credentials.json")


class DirectFeishuClientTests(unittest.TestCase):
    def test_list_messages_encodes_filters_and_parses_page(self):
        page = {"items": [{"message_id": "om_unit"}], "has_more": True, "page_token": "+a/b="}
        transport = mock.Mock(side_effect=[ConnectionResetError(), _json_response({"code": 0, "data": page})])
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=transport)
        with mock.patch.object(client, "get_tenant_access_token", return_value="unit"):
            self.assertEqual(
                client.list_messages(
                    "oc_unit", start_time="100", end_time="200", page_size=20, page_token=page["page_token"], timeout=7
                ),
                page,
            )
        self.assertEqual(transport.call_count, 2)
        verb, url = transport.call_args.args
        self.assertEqual(verb, "GET")
        self.assertEqual(urlsplit(url).path, "/open-apis/im/v1/messages")
        self.assertEqual(
            parse_qs(urlsplit(url).query),
            {
                "container_id": ["oc_unit"],
                "container_id_type": ["chat"],
                "start_time": ["100"],
                "end_time": ["200"],
                "sort_type": ["ByCreateTimeAsc"],
                "page_size": ["20"],
                "page_token": ["+a/b="],
            },
        )
        self.assertIsNone(transport.call_args.kwargs["body"])
        self.assertLessEqual(transport.call_args.kwargs["timeout"], 7)
        self.assertGreater(transport.call_args.kwargs["timeout"], 6)

    def test_direct_operations_retry_rate_limit_and_disconnect(self):
        for method, args, verb, suffix in (
            ("send_message", ("oc_test", "text", {"text": "正文"}), "POST", "messages?receive_id_type=chat_id"),
            ("delete_reaction", ("om_test", "a/b"), "DELETE", "om_test/reactions/a%2Fb"),
            ("list_reactions", ("om_test",), "GET", "om_test/reactions?page_size=50&reaction_type=Typing"),
            ("recall_message", ("om_test",), "DELETE", "messages/om_test"),
        ):
            with self.subTest(method=method):
                transport = mock.Mock(
                    side_effect=[
                        ConnectionResetError(),
                        _json_response({"code": 99991400}),
                        _json_response({"code": 0, "data": {"ok": True}}),
                    ]
                )
                sleep = mock.Mock()
                client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=transport, sleep_fn=sleep)
                with mock.patch.object(client, "get_tenant_access_token", return_value="unit"):
                    if verb == "DELETE":
                        with self.assertRaises(feishu_direct.DirectFeishuError):
                            getattr(client, method)(*args)
                    else:
                        self.assertEqual(getattr(client, method)(*args), {"ok": True})
                self.assertEqual(transport.call_count, 1 if verb == "DELETE" else 3)
                self.assertEqual(sleep.call_count, {"GET": 1, "POST": 2, "DELETE": 0}[verb])
                for attempt in transport.call_args_list:
                    self.assertEqual(attempt.args, transport.call_args.args)
                    self.assertEqual(attempt.kwargs["body"], transport.call_args.kwargs["body"])
                actual_method, path = transport.call_args.args
                self.assertEqual(actual_method, verb)
                self.assertTrue(path.endswith(suffix))
                body = transport.call_args.kwargs["body"]
                if verb == "POST":
                    self.assertTrue(json.loads(body)["uuid"])
                else:
                    self.assertIsNone(body)

    def test_connection_health_tracks_close_handshake(self):
        runner = object.__new__(feishu_direct.NativeFeishuWSRunner)
        for conn, expected in (
            (None, False),
            (SimpleNamespace(closed=True), False),
            (SimpleNamespace(state=SimpleNamespace(name="CLOSING")), False),
            (SimpleNamespace(state=SimpleNamespace(name="CLOSED")), False),
            (SimpleNamespace(state=SimpleNamespace(name="OPEN")), True),
        ):
            runner._client = SimpleNamespace(_conn=conn)
            self.assertEqual(runner.connected, expected)

    def test_transport_fails_over_sticks_for_100_seconds_and_recovers_in_both_directions(self):
        clock = [10.0]
        good = _json_response({"code": 0, "data": {"message_id": "om_card"}})
        direct = mock.Mock(side_effect=[TimeoutError(), good, TimeoutError(), good, good])
        surge = mock.Mock(side_effect=[good, good, good, ConnectionResetError()])
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct, clock_fn=lambda: clock[0])
        client._transports["surge"] = surge
        with mock.patch.object(client, "get_tenant_access_token", return_value="token"):
            for stamp in (10, 109, 111, 112, 113, 114):
                clock[0] = stamp
                self.assertEqual(client.list_reactions("om_card"), {"message_id": "om_card"})
        self.assertEqual((direct.call_count, surge.call_count), (5, 4))
        self.assertEqual(direct.call_args_list[0].args, surge.call_args_list[0].args)

    def test_explicit_default_config_shares_the_cached_client_and_routing_state(self):
        cached_client = object()
        with (
            feishu_direct._DEFAULT_LOCK,
            mock.patch.object(feishu_direct, "_DEFAULT_CLIENT", cached_client),
            mock.patch.object(feishu_direct, "_DEFAULT_CHECKED", True),
            mock.patch.object(
                feishu_direct, "DirectFeishuClient", side_effect=AssertionError("cached client should be reused")
            ),
        ):
            self.assertIs(_get_default_client(), cached_client)
            self.assertIs(_get_default_client(feishu_direct.DEFAULT_CONFIG_DIR), cached_client)

    def test_surges_discovered_after_startup_failure_and_gateway_replies(self):
        pool_type = feishu_direct._Urllib3Pool if feishu_direct._urllib3 else feishu_direct._StdlibHTTPSPool
        response, surge = _json_response({"code": 0, "data": {"message_id": "om_card"}}), feishu_direct._SURGE_URL
        for failure in (TimeoutError(), (502, b""), (503, b""), (504, b"")):
            clock = [10.0]
            tick = lambda d: clock.__setitem__(0, clock[0] + d)  # noqa: E731
            with (
                self.subTest(failure=repr(failure)),
                mock.patch.object(feishu_direct.time, "monotonic", side_effect=lambda: clock[0]),
                mock.patch.object(feishu_direct.time, "sleep", side_effect=tick),
                mock.patch.object(feishu_direct.random, "random", return_value=0.5),
                mock.patch.object(feishu_direct, "fallback_proxy_url", side_effect=[None, surge]) as discover,
                mock.patch.object(pool_type, "request", side_effect=[failure, response, response]) as request,
            ):
                client = feishu_direct.DirectFeishuClient(self._make_creds(), clock_fn=lambda: clock[0])
                with contextlib.closing(client), mock.patch.object(client, "get_tenant_access_token", return_value="t"):
                    reply = client.reply_message("om_parent", "text", {}, uuid="same-key")
                    self.assertEqual((reply, client._prefer_surge()), ({"message_id": "om_card"}, True))
                    self.assertEqual(client.patch_card("om_card", {}), {"message_id": "om_card"})
                self.assertEqual(discover.call_count, 2)
                first, second = request.call_args_list[:2]
                self.assertEqual((first.args, first.kwargs["body"]), (second.args, second.kwargs["body"]))
                self.assertGreater(first.kwargs["timeout"], second.kwargs["timeout"])

    def test_unavailable_surge_is_reprobed_after_cooldown_even_on_healthy_direct(self):
        clock, surge = [10.0], feishu_direct._SURGE_URL
        pool_type = feishu_direct._Urllib3Pool if feishu_direct._urllib3 else feishu_direct._StdlibHTTPSPool
        with (
            mock.patch.object(feishu_direct, "fallback_proxy_url", side_effect=[None, surge]) as discover,
            mock.patch.object(pool_type, "request", return_value=(200, b"ok")),
            contextlib.closing(
                feishu_direct.DirectFeishuClient(self._make_creds(), clock_fn=lambda: clock[0])
            ) as client,
        ):
            for stamp in (11, 39, 40):
                clock[0] = stamp
                client._request_transport("GET", "/", headers={}, body=None, timeout=1)
            self.assertEqual(client._proxy_url, surge)
        self.assertEqual(discover.call_count, 2)

    def test_transport_fallbacks_share_one_time_budget(self):
        clock = [10.0]

        def direct(*args, **kwargs):
            self.assertEqual(kwargs["timeout"], 5.0)
            clock[0] = 14
            raise TimeoutError()

        surge = mock.Mock(return_value=(200, b"ok"))
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct)
        client._transports["surge"] = surge
        with (
            mock.patch.object(feishu_direct.time, "monotonic", side_effect=lambda: clock[0]),
            feishu_direct.request_deadline(15),
        ):
            self.assertEqual(client._request_transport("GET", "/", headers={}, body=None, timeout=8), (200, b"ok"))
        self.assertEqual(surge.call_args.kwargs["timeout"], 1.0)

    def test_patch_and_token_wrap_all_transport_failures(self):
        error_type = feishu_direct._urllib3.exceptions.ReadTimeoutError if feishu_direct._urllib3 else TimeoutError
        error = error_type(None, "", "timed out") if feishu_direct._urllib3 else error_type("timed out")
        for warm_token in (False, True):
            with self.subTest(warm_token=warm_token):
                direct = mock.Mock(side_effect=RuntimeError("SDK error"))
                surge = mock.Mock(side_effect=error)
                client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct)
                client._transports["surge"] = surge
                if warm_token:
                    client._token = "token"
                    client._token_expires_at = client._clock() + 7200
                with self.assertRaises(feishu_direct.DirectFeishuError) as raised:
                    client.patch_card("om_card", {})
                self.assertTrue(raised.exception.retryable)
                self.assertEqual((direct.call_count, surge.call_count), (1, 0 if warm_token else 1))
                if warm_token:
                    self.assertIsInstance(raised.exception.__cause__, RuntimeError)
                else:
                    self.assertIs(raised.exception.__cause__, error)

    def test_cli_operation_matches_shim_for_option_looking_message_values(self):
        for options, expected in (
            (["--text", "--idempotency-key"], "unkeyed_write"),
            (["--text", "--idempotency-key=body"], "unkeyed_write"),
            (["--text", "--idempotency-key=body", "--idempotency-key", "stable"], "keyed_write"),
            (["--content", "--data", "--idempotency-key=  "], "unkeyed_write"),
            (["--text=hello", "--", "--idempotency-key=positional"], "unkeyed_write"),
            (["--idempotency-key=stable", "--", "--idempotency-key=positional"], "keyed_write"),
        ):
            argv = ["lark-cli", "im", "+messages-send", *options]
            with self.subTest(options=options):
                self.assertEqual(feishu_direct.cli_operation(argv), expected)
                self.assertEqual(classify_lark_operation(argv), expected)

    def test_cli_operation_can_import_the_shared_classifier_from_standalone_bridge(self):
        bridge_dir = str(Path(feishu_direct.__file__).resolve().parent)
        script = (
            "import sys; sys.path.insert(0, sys.argv[1]); import feishu_direct; "
            "print(feishu_direct.cli_operation(['lark-cli', 'im', '+messages-send', "
            "'--text', '--idempotency-key=body']))"
        )
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-c", script, bridge_dir],
            capture_output=True,
            text=True,
            check=True,
            timeout=5,
        )
        self.assertEqual(result.stdout.strip(), "unkeyed_write")

    def test_cli_retries_network_errors_in_scoped_proxy_environment(self):
        env = {"NO_PROXY": "*,.feishu.cn,corp.test", "HTTPS_PROXY": "http://proxy.test:3128"}
        argv = ["lark-cli", "im", "+messages-reply", "--idempotency-key", "same-key"]
        for error in (
            subprocess.TimeoutExpired(argv, 3),
            subprocess.CalledProcessError(1, argv, stderr=b'{"error":{"message":"net/http: TLS handshake timeout"}}'),
        ):
            with (
                self.subTest(error=type(error).__name__),
                mock.patch.object(feishu_direct.subprocess, "check_output", side_effect=[error, b"reply"]) as run,
            ):
                self.assertEqual(feishu_direct.cli_check_output(argv, env, timeout=3), b"reply")
                first, second = [call.kwargs["env"] for call in run.call_args_list]
                self.assertIn("open.feishu.cn", first["NO_PROXY"].split(","))
                self.assertEqual(set(second["NO_PROXY"].split(",")), {"127.0.0.1", "localhost", "::1", "corp.test"})
                self.assertEqual(second["HTTPS_PROXY"], env["HTTPS_PROXY"])
                self.assertEqual(env["NO_PROXY"], "*,.feishu.cn,corp.test")
                self.assertTrue(all(call.args == (argv,) for call in run.call_args_list))
        with mock.patch.object(feishu_direct.socket, "create_connection") as probe:
            self.assertIsNone(feishu_direct.fallback_proxy_url("http://127.0.0.1:8460", env=env))
            self.assertEqual(feishu_direct.fallback_proxy_url(env={}), feishu_direct._SURGE_URL)
            probe.assert_called_once_with(("127.0.0.1", 6152), timeout=0.2)

    def _make_creds(self):
        return feishu_direct.BotCredentials(
            app_id="cli_unit", app_secret="unit_secret", domain=feishu_direct.DEFAULT_DOMAIN
        )

    def test_unavailable_without_credentials(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.dict(os.environ, {}, clear=False):
                os.environ.pop("PIKA_FEISHU_APP_ID", None)
                os.environ.pop("PIKA_FEISHU_APP_SECRET", None)
                with self.assertRaises(feishu_direct.DirectUnavailable):
                    feishu_direct.DirectFeishuClient(config_dir=tmp)

    def test_token_caching_and_early_refresh(self):
        now = [1000.0]
        calls = []

        def transport(method, path, *, headers, body, timeout):
            calls.append((method, path, headers, json.loads(body.decode("utf-8"))))
            if path.endswith("/tenant_access_token/internal"):
                n = sum(1 for c in calls if c[1].endswith("/tenant_access_token/internal"))
                return _json_response({"code": 0, "tenant_access_token": f"t_{n}", "expire": 7200})
            return _json_response({"code": 0, "data": {"reaction_id": "r_1"}})

        client = feishu_direct.DirectFeishuClient(
            credentials=self._make_creds(),
            transport=transport,
            clock_fn=lambda: now[0],
            sleep_fn=lambda _: None,
        )
        client.add_reaction("om_1")
        now[0] += 6000.0  # Still >300s before 1000+7200=8200
        client.add_reaction("om_2")
        token_calls = [c for c in calls if c[1].endswith("/tenant_access_token/internal")]
        self.assertEqual(len(token_calls), 1)

        now[0] = 7905.0  # Within 300s refresh margin
        client.add_reaction("om_3")
        token_calls = [c for c in calls if c[1].endswith("/tenant_access_token/internal")]
        self.assertEqual(len(token_calls), 2)
        self.assertEqual(calls[-1][2]["Authorization"], "Bearer t_2")

    def test_rate_limit_99991400_backoff_and_succeed(self):
        sleeps = []
        attempts = [0]

        def transport(method, path, *, headers, body, timeout):
            if path.endswith("/tenant_access_token/internal"):
                return _json_response({"code": 0, "tenant_access_token": "t_1", "expire": 7200})
            attempts[0] += 1
            if attempts[0] <= 2:
                return _json_response({"code": 99991400, "msg": "rate limit"}, status=429)
            return _json_response({"code": 0, "data": {"message_id": "om_ok"}})

        client = feishu_direct.DirectFeishuClient(
            credentials=self._make_creds(),
            transport=transport,
            sleep_fn=sleeps.append,
        )
        with mock.patch.object(feishu_direct.random, "random", return_value=0.5):
            data = client.reply_message("om_card", "interactive", {"schema": "2.0"}, uuid="same-key")
        self.assertEqual(data["message_id"], "om_ok")
        self.assertEqual(len(sleeps), 2)
        self.assertGreater(sleeps[1], sleeps[0] * 0.9)

    def test_expired_token_retries_once(self):
        seen_auth = []

        def transport(method, path, *, headers, body, timeout):
            if path.endswith("/tenant_access_token/internal"):
                n = len(seen_auth) + 1
                return _json_response({"code": 0, "tenant_access_token": f"tok_{n}", "expire": 7200})
            seen_auth.append(headers["Authorization"])
            if len(seen_auth) == 1:
                return _json_response({"code": 99991663, "msg": "token expired"})
            return _json_response({"code": 0, "data": {"ok": True}})

        client = feishu_direct.DirectFeishuClient(
            credentials=self._make_creds(),
            transport=transport,
            sleep_fn=lambda _: None,
        )
        client.reply_message("om_card", "interactive", {"schema": "2.0"}, uuid="same-key")
        self.assertEqual(seen_auth, ["Bearer tok_1", "Bearer tok_2"])

    def test_rejected_code_raises_direct_rejected(self):
        def transport(method, path, *, headers, body, timeout):
            if path.endswith("/tenant_access_token/internal"):
                return _json_response({"code": 0, "tenant_access_token": "t_1", "expire": 7200})
            return _json_response({"code": 230011, "msg": "recalled"})

        client = feishu_direct.DirectFeishuClient(
            credentials=self._make_creds(),
            transport=transport,
            sleep_fn=lambda _: None,
        )
        with self.assertRaises(feishu_direct.DirectRejected) as ctx:
            client.reply_message("om_1", "text", {"text": "hi"}, reply_in_thread=True, uuid="u-1")
        self.assertEqual(ctx.exception.code, 230011)

    def test_high_frequency_methods_payloads(self):
        recorded = []

        def transport(method, path, *, headers, body, timeout):
            if path.endswith("/tenant_access_token/internal"):
                return _json_response({"code": 0, "tenant_access_token": "t_1", "expire": 7200})
            recorded.append((method, path, json.loads(body.decode("utf-8")), timeout))
            return _json_response({"code": 0, "data": {"message_id": "om_reply", "thread_id": "omt_1"}})

        client = feishu_direct.DirectFeishuClient(
            credentials=self._make_creds(),
            transport=transport,
            sleep_fn=lambda _: None,
        )
        client.add_reaction("om_a", "OK")
        client.patch_card("om_b", {"schema": "2.0"})
        client.update_card_by_token("tok_x", {"schema": "2.0"}, open_ids=["ou_1"])
        res = client.reply_message("om_c", "interactive", {"schema": "2.0"}, reply_in_thread=True, uuid="idem-1")
        self.assertEqual(res["thread_id"], "omt_1")
        self.assertEqual(
            recorded[0][:3],
            ("POST", "/open-apis/im/v1/messages/om_a/reactions", {"reaction_type": {"emoji_type": "OK"}}),
        )
        self.assertEqual(recorded[1][0:2], ("PATCH", "/open-apis/im/v1/messages/om_b"))
        self.assertEqual(json.loads(recorded[1][2]["content"]), {"schema": "2.0"})
        self.assertEqual(recorded[2][0:2], ("POST", "/open-apis/interactive/v1/card/update"))
        self.assertEqual(recorded[2][2]["open_ids"], ["ou_1"])
        self.assertEqual(recorded[3][0:2], ("POST", "/open-apis/im/v1/messages/om_c/reply"))
        self.assertTrue(recorded[3][2]["reply_in_thread"])
        self.assertEqual(recorded[3][2]["uuid"], "idem-1")

    def test_unkeyed_write_prefers_surge_after_direct_fail_streak_and_backs_off(self):
        clock = [10.0]
        good = _json_response({"code": 0, "data": {"reaction_id": "r_ok"}})
        direct = mock.Mock(side_effect=[TimeoutError(), TimeoutError(), good, good])
        surge = mock.Mock(return_value=good)
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct, clock_fn=lambda: clock[0])
        client._transports["surge"] = surge
        with mock.patch.object(client, "get_tenant_access_token", return_value="token"):
            # Initial read fails on direct -> switches to surge for 100s (streak=1).
            self.assertEqual(client.list_reactions("om_1"), {"reaction_id": "r_ok"})
            self.assertEqual((direct.call_count, surge.call_count), (1, 1))

            # After _PATH_TTL expires, unkeyed_write (add_reaction) must NOT probe direct or trip circuit breaker.
            clock[0] = 150.0
            for _ in range(5):
                self.assertEqual(client.add_reaction("om_1"), {"reaction_id": "r_ok"})
            self.assertEqual((direct.call_count, surge.call_count), (1, 6))

            # Next read probes direct, fails again -> backoff doubles to 200s (160 + 200 = 360).
            clock[0] = 160.0
            self.assertEqual(client.list_reactions("om_1"), {"reaction_id": "r_ok"})
            self.assertEqual((direct.call_count, surge.call_count), (2, 7))

            clock[0] = 359.0
            self.assertEqual(client.list_reactions("om_1"), {"reaction_id": "r_ok"})
            self.assertEqual((direct.call_count, surge.call_count), (2, 8))

            # Once backoff expires and direct recovers, streak resets and unkeyed_write uses direct again.
            clock[0] = 361.0
            self.assertEqual(client.list_reactions("om_1"), {"reaction_id": "r_ok"})
            self.assertEqual(client.add_reaction("om_1"), {"reaction_id": "r_ok"})
            self.assertEqual((direct.call_count, surge.call_count), (4, 8))

    def test_unkeyed_write_fails_over_on_pre_connect_error_but_not_ambiguous_timeout(self):
        good = _json_response({"code": 0, "data": {"reaction_id": "r_ok"}})
        pre_connect_errors = [ConnectionRefusedError("refused")]
        if feishu_direct._urllib3 is not None:
            pre_connect_errors.append(
                feishu_direct._urllib3.exceptions.ConnectTimeoutError(None, "", "connect timeout")
            )

        for err in pre_connect_errors:
            with self.subTest(err=type(err).__name__):
                direct = mock.Mock(side_effect=err)
                surge = mock.Mock(return_value=good)
                client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct)
                client._transports["surge"] = surge
                with mock.patch.object(client, "get_tenant_access_token", return_value="token"):
                    self.assertEqual(client.add_reaction("om_1"), {"reaction_id": "r_ok"})
                self.assertEqual((direct.call_count, surge.call_count), (1, 1))
                self.assertTrue(client._prefer_surge())

        # Ambiguous TimeoutError (potentially sent) must NOT fail over for unkeyed_write.
        direct_ambiguous = mock.Mock(side_effect=TimeoutError("read timed out"))
        surge_unused = mock.Mock(return_value=good)
        client2 = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct_ambiguous)
        client2._transports["surge"] = surge_unused
        with mock.patch.object(client2, "get_tenant_access_token", return_value="token"):
            with self.assertRaises(feishu_direct.DirectFeishuError):
                client2.add_reaction("om_1")
        self.assertEqual((direct_ambiguous.call_count, surge_unused.call_count), (1, 0))

    def test_cli_check_output_reuses_default_client_surge_preference(self):
        clock = [10.0]
        good = _json_response({"code": 0, "data": {"items": []}})
        direct = mock.Mock(side_effect=TimeoutError())
        surge = mock.Mock(return_value=good)
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct, clock_fn=lambda: clock[0])
        client._transports["surge"] = surge
        client._proxy_url = feishu_direct._SURGE_URL
        with mock.patch.object(client, "get_tenant_access_token", return_value="token"):
            client.list_reactions("om_1")

        env = {"NO_PROXY": "*,.feishu.cn,corp.test"}
        argv = ["lark-cli", "im", "reactions", "create", "--message-id", "om_1"]
        with (
            feishu_direct._DEFAULT_LOCK,
            mock.patch.object(feishu_direct, "_DEFAULT_CLIENT", client),
            mock.patch.object(feishu_direct, "_DEFAULT_CHECKED", True),
            mock.patch.object(feishu_direct.subprocess, "check_output", return_value=b"ok") as run,
        ):
            # Inside _preferred_until
            self.assertEqual(feishu_direct.cli_check_output(argv, env, timeout=3), b"ok")
            # Past _preferred_until, unkeyed_write still reuses surge preference
            clock[0] = 150.0
            self.assertEqual(feishu_direct.cli_check_output(argv, env, timeout=3), b"ok")
        self.assertEqual(run.call_count, 2)
        for call in run.call_args_list:
            call_env = call.kwargs["env"]
            self.assertEqual(call_env["HTTPS_PROXY"], feishu_direct._SURGE_URL)
            self.assertNotIn("open.feishu.cn", call_env["NO_PROXY"].split(","))


class NativeWSNormalizationTests(unittest.TestCase):
    def test_card_timestamp_accepts_feishu_microseconds_and_cli_milliseconds(self):
        for stamp in ("1796411640123456", "1796411640123", 1796411640123456):
            self.assertEqual(feishu_direct.card_timestamp_ms(stamp), "1796411640123")
        for stamp in (None, "", "1796411640", "179641164012345", "１７９６４１１６４０１２３"):
            self.assertIsNone(feishu_direct.card_timestamp_ms(stamp))

    def test_normalize_message_receive_preserves_mentions(self):
        mock_event = SimpleNamespace(
            header=SimpleNamespace(event_id="evt_1"),
            event=SimpleNamespace(
                sender=SimpleNamespace(
                    sender_type="user",
                    sender_id=SimpleNamespace(open_id="ou_sender"),
                ),
                message=SimpleNamespace(
                    message_id="om_100",
                    chat_id="oc_group1",
                    chat_type="group",
                    message_type="text",
                    content=json.dumps({"text": "@_user_1 @_user_2 帮我看下"}),
                    create_time=1764800000123,
                    root_id="om_root",
                    parent_id="om_parent",
                    thread_id="omt_1",
                    mentions=[
                        SimpleNamespace(key="@_user_1", id=SimpleNamespace(open_id="ou_bot"), name="Pika"),
                        SimpleNamespace(key="@_user_2", id=SimpleNamespace(open_id="ou_alice"), name="Alice"),
                    ],
                ),
            ),
        )
        norm = feishu_direct.normalize_message_receive_event(mock_event)
        self.assertEqual(norm["type"], "im.message.receive_v1")
        self.assertEqual(norm["content"], "@_user_1 @_user_2 帮我看下")
        self.assertEqual(norm["create_time"], "1764800000123")
        self.assertEqual(norm["reply_to"], "om_parent")
        self.assertEqual(len(norm["mentions"]), 2)
        self.assertEqual(norm["mentions"][1], {"key": "@_user_2", "id": "ou_alice", "name": "Alice"})

    def test_normalize_message_recalled(self):
        mock_event = SimpleNamespace(
            header=SimpleNamespace(event_id="evt_rec"),
            event=SimpleNamespace(
                message_id="om_999",
                chat_id="oc_dm",
                recall_time="1764800005000",
                recall_type="message_owner",
            ),
        )
        norm = feishu_direct.normalize_message_recalled_event(mock_event)
        self.assertEqual(
            norm,
            {
                "type": "im.message.recalled_v1",
                "event_id": "evt_rec",
                "message_id": "om_999",
                "chat_id": "oc_dm",
                "recall_time": "1764800005000",
                "recall_type": "message_owner",
            },
        )

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_native_ws_runner_with_real_lark_oapi_dispatcher(self):
        from lark_oapi.core.json import JSON as LarkJSON
        from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTriggerResponse

        got_messages = []
        got_recalls = []
        got_cards = []
        got_reactions = []
        got_menus = []
        got_doc_comments = []

        def on_card(ev):
            got_cards.append(ev)
            return {
                "toast": {"type": "success", "content": "已接手，正在处理"},
                "card": {"type": "raw", "data": {"schema": "2.0", "body": {"elements": []}}},
            }

        runner = feishu_direct.NativeFeishuWSRunner(
            credentials=feishu_direct.BotCredentials("cli_x", "sec_x"),
            on_message=got_messages.append,
            on_recalled=got_recalls.append,
            on_card_action=on_card,
            on_reaction=got_reactions.append,
            on_menu=got_menus.append,
            on_doc_comment=got_doc_comments.append,
        )

        # 1. Message receive
        msg_payload = {
            "schema": "2.0",
            "header": {"event_id": "e1", "event_type": "im.message.receive_v1", "create_time": "1764800000000"},
            "event": {
                "sender": {"sender_id": {"open_id": "ou_owner"}, "sender_type": "user"},
                "message": {
                    "message_id": "om_m1",
                    "chat_id": "oc_c1",
                    "chat_type": "p2p",
                    "message_type": "text",
                    "content": json.dumps({"text": "hello pika"}),
                    "create_time": "1764800000000",
                    "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}, "name": "Pika"}],
                },
            },
        }
        runner.handler.do_without_validation(json.dumps(msg_payload).encode("utf-8"))
        self.assertEqual(len(got_messages), 1)
        self.assertEqual(got_messages[0]["content"], "hello pika")
        self.assertEqual(got_messages[0]["mentions"][0]["name"], "Pika")

        # 2. Message recalled
        rec_payload = {
            "schema": "2.0",
            "header": {"event_id": "e2", "event_type": "im.message.recalled_v1", "create_time": "1764800001000"},
            "event": {
                "message_id": "om_m1",
                "chat_id": "oc_c1",
                "recall_time": "1764800001000",
                "recall_type": "message_owner",
            },
        }
        runner.handler.do_without_validation(json.dumps(rec_payload).encode("utf-8"))
        self.assertEqual(len(got_recalls), 1)
        self.assertEqual(got_recalls[0]["message_id"], "om_m1")

        # 3. Card action trigger -> P2CardActionTriggerResponse
        card_payload = {
            "schema": "2.0",
            "header": {"event_id": "e3", "event_type": "card.action.trigger", "create_time": "1764800002000456"},
            "event": {
                "operator": {"open_id": "ou_owner"},
                "token": "c-token-xyz",
                "host": "im_message",
                "action": {"tag": "button", "value": {"action": "takeover", "card_id": "c1"}},
                "context": {"open_message_id": "om_card1", "open_chat_id": "oc_inbox"},
            },
        }
        resp = runner.handler.do_without_validation(json.dumps(card_payload).encode("utf-8"))
        self.assertIsInstance(resp, P2CardActionTriggerResponse)
        self.assertEqual(len(got_cards), 1)
        self.assertEqual(got_cards[0]["token"], "c-token-xyz")
        self.assertEqual(got_cards[0]["action_value"]["action"], "takeover")
        self.assertEqual(got_cards[0]["timestamp"], "1764800002000")
        marshaled = json.loads(LarkJSON.marshal(resp))
        self.assertEqual(marshaled["toast"], {"type": "success", "content": "已接手，正在处理"})
        self.assertEqual(marshaled["card"]["type"], "raw")
        self.assertEqual(marshaled["card"]["data"]["schema"], "2.0")

        for key, body in (
            (
                feishu_direct.REACTION_EVENT,
                {
                    "message_id": "om_m1",
                    "operator_type": "user",
                    "user_id": {"open_id": "ou_owner"},
                    "reaction_type": {"emoji_type": "Coffee"},
                },
            ),
            (
                feishu_direct.MENU_EVENT,
                {
                    "event_key": "pika_status",
                    "timestamp": 1764800002000,
                    "operator": {"operator_id": {"open_id": "ou_owner"}},
                },
            ),
            (
                feishu_direct.DOC_COMMENT_EVENT,
                {
                    "comment_id": "c1",
                    "reply_id": "r1",
                    "is_mentioned": True,
                    "notice_meta": {
                        "file_type": "docx",
                        "file_token": "file",
                        "notice_type": "add_reply",
                        "from_user_id": {"open_id": "ou_owner"},
                    },
                },
            ),
        ):
            payload = {"schema": "2.0", "header": {"event_id": key, "event_type": key}, "event": body}
            runner.handler.do_without_validation(json.dumps(payload).encode())
        self.assertEqual(got_reactions[0]["reaction_type"], {"emoji_type": "Coffee"})
        self.assertEqual(got_reactions[0]["user_id"], "ou_owner")
        self.assertEqual(got_menus[0]["operator_id"], "ou_owner")
        self.assertEqual(got_menus[0]["event_key"], "pika_status")
        self.assertEqual(got_doc_comments[0]["event"]["reply_id"], "r1")
        self.assertEqual(got_doc_comments[0]["header"]["event_type"], feishu_direct.DOC_COMMENT_EVENT)

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_non_business_events_are_accepted_without_dispatching_callbacks(self):
        callback = mock.Mock()
        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_test", "test"),
            on_message=callback,
            on_recalled=callback,
            on_card_action=callback,
            on_reaction=callback,
            on_menu=callback,
            on_doc_comment=callback,
            on_connection=callback,
        )
        for event_type in (
            "im.chat.access_event.bot_p2p_chat_entered_v1",
            "im.message.message_read_v1",
            "im.message.reaction.deleted_v1",
        ):
            with self.subTest(event_type=event_type):
                payload = {
                    "schema": "2.0",
                    "header": {"event_id": "evt", "event_type": event_type},
                    "event": {"message_id": "om_test"},
                }
                self.assertIsNone(runner.handler.do_without_validation(json.dumps(payload).encode()))
        callback.assert_not_called()

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_sdk_websocket_writes_card_and_toast_before_followup_for_both_frame_types(self):
        lark = feishu_direct._load_lark()
        import lark_oapi.ws.client as sdk

        for frame_type in (sdk.MessageType.CARD.value, sdk.MessageType.EVENT.value):
            with self.subTest(frame_type=frame_type):
                seen = []

                def unavailable_followup():
                    raise RuntimeError("executor stopped")

                def on_card(event):
                    seen.append(event["form_value"]["argument"])
                    runner.after_response(unavailable_followup)
                    runner.after_response(lambda: seen.append("follow-up"))
                    return {
                        "toast": {"type": "info", "content": "收到"},
                        "card": {"type": "raw", "data": {"schema": "2.0"}},
                    }

                runner = feishu_direct.NativeFeishuWSRunner(
                    feishu_direct.BotCredentials("cli_unit_test", "secret"), on_card_action=on_card
                )

                async def write(raw):
                    response = sdk.Frame()
                    response.ParseFromString(raw)
                    outer = json.loads(response.payload)
                    if outer["code"] == 500:
                        self.assertFalse(outer.get("data"))
                        seen.append("malformed rejected")
                        return
                    self.assertEqual(outer["code"], 200)
                    decoded = json.loads(base64.b64decode(outer["data"]))
                    self.assertEqual(decoded["toast"], {"type": "info", "content": "收到"})
                    self.assertEqual(decoded["card"]["data"]["schema"], "2.0")
                    self.assertEqual(sdk._get_by_key(response.headers, sdk.HEADER_TYPE), frame_type)
                    seen.append("acknowledged")

                message = {
                    "schema": "2.0",
                    "header": {"event_type": "card.action.trigger", "create_time": "1796411640123456"},
                    "event": {
                        "host": "im_message",
                        "operator": {"open_id": "ou_owner"},
                        "context": {"open_message_id": "om_card", "open_chat_id": "oc_dm"},
                        "action": {
                            "name": "slash_watch",
                            "tag": "button",
                            "form_value": {"argument": "盯结果"},
                            "value": {"form": "slash_watch"},
                        },
                    },
                }
                payload = json.dumps(message).encode()

                async def deliver():
                    client = runner._client_class(sdk)(
                        "cli_unit_test", "secret", event_handler=runner.handler, log_level=lark.LogLevel.WARNING
                    )
                    client._write_message = write
                    packets = [payload[:75], payload[75:]] if frame_type == sdk.MessageType.CARD.value else [payload]
                    for message_id, parts in (("bad", [b"{"]), ("good", packets)):
                        for sequence, packet in enumerate(parts):
                            frame = sdk.Frame(service=1, method=sdk.FrameType.DATA.value, SeqID=0, LogID=0)
                            for key, value in (
                                (sdk.HEADER_TYPE, frame_type),
                                (sdk.HEADER_MESSAGE_ID, message_id),
                                (sdk.HEADER_TRACE_ID, "t"),
                                (sdk.HEADER_SEQ, str(sequence)),
                                (sdk.HEADER_SUM, str(len(parts))),
                            ):
                                frame.headers.add(key=key, value=value)
                            frame.payload = packet
                            await client._handle_message(frame.SerializeToString())

                asyncio.run(deliver())
                self.assertEqual(seen, ["malformed rejected", "盯结果", "acknowledged", "follow-up"])

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_sdk_websocket_writes_500_for_uncommitted_card_and_event_intake(self):
        import bridge
        import lark_oapi.ws.client as sdk

        wake = threading.Event()
        stamp = str(time.time_ns() // 1_000_000)
        response_payloads = []
        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_unit_test", "secret"),
            on_card_action=lambda event: bridge.receive_native_card_frame(event, 0, wake, runner.after_response),
            on_recalled=lambda event: bridge.accept_aux_frame(feishu_direct.RECALL_EVENT, event),
        )

        async def write(raw):
            response = sdk.Frame()
            response.ParseFromString(raw)
            response_payloads.append(json.loads(response.payload))

        async def deliver(frame_type, event_type, event):
            client = runner._client_class(sdk)("cli_unit_test", "secret", event_handler=runner.handler)
            client._write_message = write
            frame = sdk.Frame(service=1, method=sdk.FrameType.DATA.value, SeqID=0, LogID=0)
            for key, value in (
                (sdk.HEADER_TYPE, frame_type),
                (sdk.HEADER_MESSAGE_ID, "test"),
                (sdk.HEADER_TRACE_ID, "test"),
                (sdk.HEADER_SEQ, "0"),
                (sdk.HEADER_SUM, "1"),
            ):
                frame.headers.add(key=key, value=value)
            frame.payload = json.dumps(
                {
                    "schema": "2.0",
                    "header": {"event_id": "test", "event_type": event_type, "create_time": stamp},
                    "event": event,
                }
            ).encode()
            await client._handle_message(frame.SerializeToString())

        card = {
            "host": "im_message",
            "action": {"tag": "button"},
            "context": {"open_message_id": "om_card", "open_chat_id": "oc_dm"},
        }
        card_type, event_type = sdk.MessageType.CARD.value, sdk.MessageType.EVENT.value
        with contextlib.ExitStack() as stack:
            root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
            stack.enter_context(mock.patch.object(bridge, "PRIVATE", root))
            stack.callback(bridge.card_callbacks.flush_ack_logs)
            stack.callback(bridge._store.close)
            db = stack.enter_context(contextlib.closing(bridge.open_bridge()))
            runtime = stack.enter_context(bridge.listener_lifecycle())
            with mock.patch.object(runtime.card_intake, "submit", side_effect=bridge.IntakeBusy):
                asyncio.run(deliver(card_type, "card.action.trigger", card))
                asyncio.run(deliver(event_type, "card.action.trigger", card))
            with mock.patch.object(bridge, "_FRAME_BACKLOG", 0):
                asyncio.run(deliver(event_type, feishu_direct.RECALL_EVENT, {"message_id": "om_recalled"}))
            db.execute("BEGIN IMMEDIATE")
            try:
                asyncio.run(deliver(card_type, "card.action.trigger", card))
                asyncio.run(deliver(event_type, feishu_direct.RECALL_EVENT, {"message_id": "om_recalled"}))
            finally:
                db.rollback()
            self.assertEqual(db.execute("SELECT count(*) FROM intake_frames").fetchone(), (0,))
        self.assertEqual([payload["code"] for payload in response_payloads], [500] * 5)
        self.assertTrue(all(not payload.get("data") for payload in response_payloads))

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_native_listener_closes_socket_before_cli_can_fall_back(self):
        import lark_oapi.ws.client as sdk

        transport = mock.Mock()

        class FailedClient:
            def __init__(self, *args, **kwargs):
                self._conn = SimpleNamespace(transport=transport)

            async def _disconnect(self):
                raise RuntimeError("close not confirmed")

        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_test", "test"), auto_reconnect=False
        )
        previous = sdk.loop
        with (
            mock.patch.object(sdk, "Client", FailedClient),
            mock.patch.object(runner, "_serve_connection", side_effect=OSError("connection failed")),
            self.assertRaises(OSError),
        ):
            runner.start()
        transport.abort.assert_called_once()
        self.assertFalse(runner.connected)
        self.assertIs(sdk.loop, previous)

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_ws_retries_endpoint_and_switches_half_open_direct_socket_to_surge(self):
        import lark_oapi.ws.client as sdk

        states, pauses = [], []
        clock = [100.0]
        protocol_pings = []
        endpoint = SimpleNamespace(
            URL=f"wss://test.invalid?{sdk.DEVICE_ID}=device&{sdk.SERVICE_ID}=1", ClientConfig=None
        )
        surge = feishu_direct._SURGE_URL

        def status(state, **fields):
            states.append((state, fields))
            if fields.get("ws_heartbeat_ts") and "ws_connected_at" not in fields:
                runner.stop()

        def connection(attempt):
            queue = asyncio.Queue()
            half_open = attempt == 1

            async def recv():
                if attempt == 2:
                    raise OSError("peer closed")
                return await queue.get()

            async def ping():
                protocol_pings.append(half_open)
                pong = asyncio.get_running_loop().create_future()
                pong.set_result(None)
                return pong

            async def send(data):
                if half_open:
                    return
                ping_frame = sdk.Frame()
                ping_frame.ParseFromString(data)
                self.assertEqual(sdk._get_by_key(ping_frame.headers, sdk.HEADER_TYPE), sdk.MessageType.PING.value)
                pong = sdk.Frame(service=1, method=sdk.FrameType.CONTROL.value, SeqID=0, LogID=0)
                pong.headers.add(key=sdk.HEADER_TYPE, value=sdk.MessageType.PONG.value)
                await queue.put(pong.SerializeToString())

            return SimpleNamespace(ping=ping, recv=recv, send=send, close=mock.AsyncMock())

        sockets, opened = [], []

        async def connect(url, *, proxy, **options):
            opened.append((url, proxy, options))
            sockets.append(connection(len(opened)))
            return sockets[-1]

        endpoint_attempts = 0

        def get_endpoint(sdk, client, rest):
            nonlocal endpoint_attempts
            endpoint_attempts += 1
            if endpoint_attempts <= 2:
                raise OSError("endpoint temporarily unavailable")
            self.assertFalse(rest._prefer_surge())
            return endpoint

        sleep = asyncio.sleep

        async def pause(delay):
            caller = asyncio.current_task().get_coro().__qualname__
            if not caller.startswith("NativeFeishuWSRunner."):
                await sleep(delay)
                return
            if delay < 15:
                pauses.append(delay)
            clock[0] += delay
            if clock[0] > 250:
                runner.stop()
            await sleep(0)

        runner = feishu_direct.NativeFeishuWSRunner(
            feishu_direct.BotCredentials("cli_test", "test"), on_connection=status
        )
        with (
            mock.patch.dict(os.environ, {"NO_PROXY": "corp.test"}),
            mock.patch.object(feishu_direct, "fallback_proxy_url", return_value=surge),
            mock.patch.object(runner, "_endpoint", side_effect=get_endpoint),
            mock.patch.object(sdk.websockets, "connect", connect),
            mock.patch.object(feishu_direct.asyncio, "sleep", pause),
            mock.patch.object(
                feishu_direct, "time", SimpleNamespace(monotonic=lambda: clock[0], sleep=time.sleep, time=time.time)
            ),
            mock.patch.object(feishu_direct.random, "uniform", return_value=1.0),
        ):
            runner.start()
            self.assertEqual(os.environ["NO_PROXY"], "corp.test")
        self.assertEqual(pauses[:3], [1, 2, 5])
        self.assertEqual([state for state, _ in states[:3]], ["reconnecting"] * 3)
        self.assertEqual(states[-1][0], "reconnecting")
        connected = states[3:-1]
        self.assertGreaterEqual(len(connected), 2)
        self.assertTrue(all(state == "connected" and fields.get("ws_heartbeat_ts") for state, fields in connected))
        self.assertGreaterEqual(protocol_pings.count(True), 2)
        self.assertIn(False, protocol_pings)
        self.assertEqual([proxy for _, proxy, _ in opened], [None, surge, surge])
        self.assertTrue(all(url == endpoint.URL for url, _, _ in opened))
        self.assertTrue(all(sock.close.await_count == 1 for sock in sockets))

    @unittest.skipUnless(feishu_direct.lark_oapi_available(), "lark_oapi not installed")
    def test_ws_rediscovers_surge_after_direct_handshake_fails(self):
        import lark_oapi.ws.client as sdk

        endpoint = SimpleNamespace(
            URL=f"wss://test.invalid?{sdk.DEVICE_ID}=device&{sdk.SERVICE_ID}=1", ClientConfig=None
        )
        paths = []

        async def connect(url, *, proxy, **options):
            paths.append(proxy)
            raise OSError("stop after testing transport selection")

        credentials = feishu_direct.BotCredentials("cli_test", "test")
        runner = feishu_direct.NativeFeishuWSRunner(credentials)
        with (
            mock.patch.object(runner, "_endpoint", return_value=endpoint),
            mock.patch.object(sdk.websockets, "connect", connect),
            mock.patch.object(feishu_direct, "fallback_proxy_url", side_effect=[None, feishu_direct._SURGE_URL]),
        ):
            with contextlib.closing(feishu_direct.DirectFeishuClient(credentials)) as rest, self.assertRaises(OSError):
                asyncio.run(runner._serve_connection(sdk, SimpleNamespace(), rest))
        self.assertEqual(paths, [None, feishu_direct._SURGE_URL])

    def test_set_and_delete_bot_menu_requests(self):
        calls = []

        def transport(method, path, *, headers, body, timeout, **kwargs):
            calls.append((method, path, json.loads(body.decode("utf-8")) if body else None))
            if path.startswith("/open-apis/auth/"):
                return 200, json.dumps({"code": 0, "tenant_access_token": "t-123", "expire": 7200}).encode()
            return 200, json.dumps({"code": 0, "msg": "success", "data": {"bot_menu": {"bot_menu_id": "1"}}}).encode()

        client = feishu_direct.DirectFeishuClient(
            feishu_direct.BotCredentials("cli_test", "sec_test"),
            transport=transport,
        )
        res = client.set_bot_menu("ou_owner", {"bot_menu_items": [{"name": "控制台"}]})
        self.assertEqual(res["bot_menu"]["bot_menu_id"], "1")
        client.delete_bot_menu("ou_owner")
        self.assertEqual(calls[1][:2], ("POST", "/open-apis/bot/v3/bot_menu?user_id_type=open_id"))
        self.assertEqual(calls[1][2]["user_id"], "ou_owner")
        self.assertEqual(calls[2][:2], ("DELETE", "/open-apis/bot/v3/bot_menu?user_id_type=open_id"))
        self.assertEqual(calls[2][2], {"user_id": "ou_owner"})


if __name__ == "__main__":
    unittest.main()
