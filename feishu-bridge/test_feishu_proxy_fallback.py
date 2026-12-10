"""Unit tests for Feishu proxy fallback, backoff, and pre-connect failover."""

import json
from types import SimpleNamespace
import unittest
from unittest import mock

import feishu_direct
import feishu_proxy


def _json_response(payload, status=200):
    return status, json.dumps(payload, ensure_ascii=False).encode("utf-8")


class FeishuProxyFallbackTests(unittest.TestCase):
    def _make_creds(self):
        return feishu_direct.BotCredentials(
            app_id="cli_unit", app_secret="unit_secret", domain=feishu_direct.DEFAULT_DOMAIN
        )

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
            mock.patch.object(feishu_direct, "_CLI_CIRCUITS", {}),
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

    def test_keyed_write_failover_after_budget_exhausted_clamps_backoff(self):
        good = _json_response({"code": 0, "data": {"message_id": "om_ok"}})
        token_expired = _json_response({"code": 99991663, "msg": "expired"})
        err_500 = _json_response({"code": 500, "msg": "err"}, status=500)
        direct = mock.Mock(side_effect=[token_expired, err_500, ConnectionRefusedError("refused")])
        surge = mock.Mock(return_value=good)
        sleeps = []
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct, sleep_fn=sleeps.append)
        client._transports["surge"] = surge
        with mock.patch.object(client, "get_tenant_access_token", return_value="token"):
            result = client.send_message("oc_1", "text", {"text": "hi"}, uuid="u-1", timeout=20.0)
        self.assertEqual(result, {"message_id": "om_ok"})
        self.assertEqual((direct.call_count, surge.call_count), (3, 1))
        self.assertEqual(len(sleeps), 3)

        with feishu_direct.operation_budget("keyed_write", 20.0) as op:
            op.start(sleeps.append, 20.0)
            op.start(sleeps.append, 20.0)
            op.start(sleeps.append, 20.0)
            self.assertEqual(op.remaining, 0)
            with self.assertRaisesRegex(feishu_direct.DirectFeishuError, "attempt_budget_exhausted"):
                op.start(sleeps.append, 20.0, failover=False)
            self.assertGreater(op.start(sleeps.append, 20.0, failover=True), 0)

    def test_proxy_error_is_pre_connect_only_for_pre_connect_original_error(self):
        urllib3 = feishu_proxy._urllib3
        if urllib3 is None:
            self.skipTest("urllib3 is not installed")
        ProxyError = urllib3.exceptions.ProxyError
        ConnectTimeoutError = urllib3.exceptions.ConnectTimeoutError

        self.assertTrue(
            feishu_proxy.is_pre_connect_error(ProxyError("proxy refused", ConnectionRefusedError("refused")))
        )
        self.assertTrue(
            feishu_proxy.is_pre_connect_error(
                ProxyError("proxy connect timeout", ConnectTimeoutError(None, "", "connect timeout"))
            )
        )
        self.assertFalse(feishu_proxy.is_pre_connect_error(ProxyError("proxy read timeout", TimeoutError("read"))))
        self.assertFalse(feishu_proxy.is_pre_connect_error(ProxyError("proxy generic", ValueError("bad"))))

        good = _json_response({"code": 0, "data": {"reaction_id": "r_ok"}})
        direct_refused = mock.Mock(side_effect=ProxyError("proxy refused", ConnectionRefusedError("refused")))
        surge_ok = mock.Mock(return_value=good)
        client = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct_refused)
        client._transports["surge"] = surge_ok
        with mock.patch.object(client, "get_tenant_access_token", return_value="token"):
            self.assertEqual(client.add_reaction("om_1"), {"reaction_id": "r_ok"})
        self.assertEqual((direct_refused.call_count, surge_ok.call_count), (1, 1))

        direct_ambiguous = mock.Mock(side_effect=ProxyError("proxy read timeout", TimeoutError("read")))
        surge_unused = mock.Mock(return_value=good)
        client2 = feishu_direct.DirectFeishuClient(self._make_creds(), transport=direct_ambiguous)
        client2._transports["surge"] = surge_unused
        with mock.patch.object(client2, "get_tenant_access_token", return_value="token"):
            with self.assertRaises(feishu_direct.DirectFeishuError):
                client2.add_reaction("om_1")
        self.assertEqual((direct_ambiguous.call_count, surge_unused.call_count), (1, 0))

    def test_is_pre_connect_error_supports_urllib3_without_name_resolution_error(self):
        class FakeConnectTimeoutError(Exception):
            pass

        class FakeNewConnectionError(Exception):
            pass

        class FakeProxyError(Exception):
            def __init__(self, msg, original_error=None):
                super().__init__(msg)
                self.original_error = original_error

        fake_urllib3 = SimpleNamespace(
            exceptions=SimpleNamespace(
                ConnectTimeoutError=FakeConnectTimeoutError,
                NewConnectionError=FakeNewConnectionError,
                ProxyError=FakeProxyError,
            )
        )
        with mock.patch.object(feishu_proxy, "_urllib3", fake_urllib3):
            self.assertFalse(feishu_proxy.is_pre_connect_error(TimeoutError("read")))
            self.assertTrue(feishu_proxy.is_pre_connect_error(FakeConnectTimeoutError("timeout")))
            self.assertTrue(
                feishu_proxy.is_pre_connect_error(FakeProxyError("proxy", ConnectionRefusedError("refused")))
            )
            self.assertFalse(feishu_proxy.is_pre_connect_error(FakeProxyError("proxy", TimeoutError("read"))))


if __name__ == "__main__":
    unittest.main()
