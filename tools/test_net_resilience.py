from email.utils import formatdate
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic as real_monotonic
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import HTTPHandler, proxy_bypass_environment
from urllib.response import addinfourl

try:
    from . import net_resilience as net
except ImportError:
    import net_resilience as net


def response(code=0, *, stdout=b'{"ok":true}', stderr=b""):
    return subprocess.CompletedProcess(["lark-cli"], code, stdout, stderr)


class NetworkResilienceTest(unittest.TestCase):
    def setUp(self):
        scratch = TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.env = {"PIKA_OUTBOUND_PROXY": "http://127.0.0.1:12345"}
        self.proxy = self.env["PIKA_OUTBOUND_PROXY"]
        self.now = 1000
        for patcher in (
            patch.object(net, "_PROXY_REACHABILITY", {}),
            patch.object(net, "_PREFERRED_UNTIL", {}),
            patch.object(net.feishu_direct, "_CLI_CIRCUITS", {}),
            patch.object(net.time, "monotonic", side_effect=lambda: self.now),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def run_cli(self):
        return net.run_with_dual_path(["lark-cli", "im", "+chat-list"], base_env=self.env)

    def test_timeout_and_gateway_errors_select_surge_for_90_seconds(self):
        failures = (
            subprocess.TimeoutExpired("lark-cli", 15),
            TimeoutError("connect timed out"),
            response(1, stdout=b"", stderr=b"HTTP status code: 502"),
            response(stdout=b'{"ok":false,"error":{"http_status":503}}'),
            response(1, stderr=b'{"ok":false,"error":{"message":"504 Gateway Timeout"}}'),
        )
        for failure in failures:
            with (
                self.subTest(failure=repr(failure)),
                patch.object(net, "_PREFERRED_UNTIL", {}),
                patch.object(net, "is_proxy_reachable", return_value=True),
                patch.object(net, "_run_attempt", side_effect=[failure, response(), response(), response()]) as run,
            ):
                self.now = 1000
                self.assertEqual(self.run_cli().returncode, 0)
                self.assertEqual(net.preferred_route(self.proxy), "surge")
                self.now = 1089.99
                self.run_cli()
                self.now = 1090
                self.run_cli()
                self.assertEqual(
                    [call.kwargs["env"].get("HTTPS_PROXY") for call in run.call_args_list],
                    [None, self.proxy, self.proxy, None],
                )

    def test_surge_started_after_launch_is_discovered_on_failure(self):
        failure = response(1, stdout=b"", stderr=b"net/http: TLS handshake timeout")
        with (
            patch.object(net.socket, "create_connection") as connect,
            patch.object(net, "_run_attempt", side_effect=[failure, failure, response()]) as run,
        ):
            connect.side_effect = ConnectionRefusedError
            self.assertFalse(net.is_proxy_reachable(self.proxy))
            self.assertFalse(net.is_proxy_reachable(self.proxy))
            connect.assert_called_once()
            self.assertIs(self.run_cli(), failure)
            connect.side_effect = None
            self.assertEqual(self.run_cli().returncode, 0)
        self.assertEqual(net.preferred_route(self.proxy), "surge")
        self.assertEqual(
            [call.kwargs["env"].get("HTTPS_PROXY") for call in run.call_args_list], [None, None, self.proxy]
        )

    def test_negative_probe_cache_expires(self):
        with patch.object(net.socket, "create_connection") as connect:
            connect.side_effect = ConnectionRefusedError
            self.assertFalse(net.is_proxy_reachable(self.proxy))
            connect.side_effect = None
            self.assertFalse(net.is_proxy_reachable(self.proxy))
            self.now += 1
            self.assertTrue(net.is_proxy_reachable(self.proxy))
            self.assertEqual(connect.call_count, 2)

    def test_surge_closure_after_positive_probe_switches_to_direct(self):
        failure = response(1, stdout=b"", stderr=b"proxyconnect tcp: connection refused")
        net._remember(self.proxy, "surge")
        with (
            patch.object(net, "is_proxy_reachable", return_value=True),
            patch.object(net, "_run_attempt", side_effect=[failure, response(), response()]) as run,
        ):
            self.assertEqual(self.run_cli().returncode, 0)
            self.assertEqual(net.preferred_route(self.proxy), "direct")
            self.run_cli()
        self.assertEqual(
            [call.kwargs["env"].get("HTTPS_PROXY") for call in run.call_args_list], [self.proxy, None, None]
        )

    def test_known_closed_surge_is_skipped_and_direct_becomes_preferred(self):
        net._remember(self.proxy, "surge")
        with (
            patch.object(net, "is_proxy_reachable", return_value=False),
            patch.object(net, "_run_attempt", return_value=response()) as run,
        ):
            self.run_cli()
        run.assert_called_once()
        self.assertNotIn("HTTPS_PROXY", run.call_args.kwargs["env"])
        self.assertEqual(net.preferred_route(self.proxy), "direct")

    def test_both_failures_return_last_result_without_updating_preference(self):
        first = response(1, stdout=b"", stderr=b"network is unreachable")
        second = response(1, stdout=b"", stderr=b"connection reset by peer")
        with (
            patch.object(net, "is_proxy_reachable", return_value=True),
            patch.object(net, "_run_attempt", side_effect=[first, second]) as run,
        ):
            self.assertIs(self.run_cli(), second)
        self.assertEqual(run.call_count, 2)
        self.assertEqual(net.preferred_route(self.proxy), "direct")

    def test_non_transient_errors_and_successful_content_do_not_trigger_retry(self):
        auth = response(1, stdout=b'{"ok":false,"error":{"type":"authentication","message":"token timed out"}}')
        message = response(stdout=b'{"ok":true,"data":{"text":"TLS handshake timeout"}}')
        with (
            patch.object(net, "is_proxy_reachable") as probe,
            patch.object(net, "_run_attempt", side_effect=[auth, FileNotFoundError(), message]),
        ):
            self.assertIs(self.run_cli(), auth)
            with self.assertRaises(FileNotFoundError):
                self.run_cli()
            self.assertIs(self.run_cli(), message)
        probe.assert_not_called()
        self.assertTrue(net.is_transient_error(HTTPError("", 504, "", None, None)))
        self.assertFalse(net.is_transient_error(HTTPError("", 403, "", None, None)))

    def test_outbound_env_merges_both_bypass_lists_and_sets_or_clears_proxies(self):
        base = dict(
            self.env,
            NO_PROXY=" old.internal, localhost, *.feishu.cn ",
            no_proxy="extra.test",
            HTTP_PROXY="stale",
            https_proxy="stale",
            all_proxy="stale",
            OTHER="keep",
        )
        keys = ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy")
        for route in ("direct", "surge"):
            with self.subTest(route=route):
                env = net.build_outbound_env(base, route=route, proxy_hosts=net.LARK_HOSTS)
                self.assertEqual(env["NO_PROXY"], env["no_proxy"])
                bypasses = env["NO_PROXY"].split(",")
                self.assertTrue(set(net.LOOPBACK_NO_PROXY.split(",")).issubset(bypasses))
                self.assertEqual(bypasses.count("localhost"), 1)
                self.assertIn("old.internal", bypasses)
                self.assertIn("extra.test", bypasses)
                self.assertEqual("*.feishu.cn" in bypasses, route == "direct")
                self.assertEqual(env["OTHER"], "keep")
                for key in keys:
                    self.assertEqual(env.get(key), self.proxy if route == "surge" else None)
        self.assertEqual(base["HTTP_PROXY"], "stale")
        self.assertEqual(net.outbound_proxy_url({"HTTPS_PROXY": "http://proxy.test"}), "http://proxy.test")
        self.assertEqual(net.outbound_proxy_url({}), net.DEFAULT_PROXY)

    def test_loopback_opener_bypasses_bad_proxy_even_without_environment_exemptions(self):
        def open_request(handler, request):
            self.assertFalse(request.has_proxy())
            self.assertIn(request.host, ("127.0.0.1:8460", "localhost:8460"))
            response = addinfourl(io.BytesIO(b"direct"), {}, request.full_url, code=200)
            response.msg = "OK"
            return response

        with (
            patch.dict(
                os.environ,
                {"HTTP_PROXY": self.proxy, "http_proxy": self.proxy, "NO_PROXY": "", "no_proxy": ""},
                clear=True,
            ),
            patch.object(HTTPHandler, "http_open", autospec=True, side_effect=open_request) as handler,
        ):
            for host in ("127.0.0.1", "localhost"):
                with net.loopback_opener().open(f"http://{host}:8460", timeout=1) as body:
                    self.assertEqual(body.read(), b"direct")
        self.assertEqual(handler.call_count, 2)

    def test_local_host_aliases_survive_forced_surge_and_are_recognized_by_urllib(self):
        local_hosts = ("device.local", "device.local:80", "[::1]:8460", "[::1]", "localhost:8460")
        env = net.build_outbound_env(
            dict(self.env, NO_PROXY="*"), route="surge", proxy_hosts=(*local_hosts, "open.feishu.cn")
        )
        for host in local_hosts:
            with self.subTest(host=host):
                self.assertTrue(net.is_loopback_host(host))
                self.assertTrue(proxy_bypass_environment(host, {"no": env["no_proxy"]}))
        for host in ("device.local.example.org", "open.feishu.cn"):
            with self.subTest(host=host):
                self.assertFalse(net.is_loopback_host(host))
                self.assertFalse(proxy_bypass_environment(host, {"no": env["no_proxy"]}))

    def test_known_loopback_runs_once_direct_even_with_surge_preferred(self):
        failure = subprocess.TimeoutExpired("local", 15)
        with (
            patch.object(net, "_run_attempt", side_effect=failure) as attempt,
            patch.object(net, "is_proxy_reachable") as probe,
        ):
            with self.assertRaises(subprocess.TimeoutExpired):
                net.run_with_dual_path(
                    ["local"], base_env=self.env, initial_route="surge", proxy_hosts=("device.local", "[::1]:8460")
                )
        attempt.assert_called_once()
        self.assertNotIn("HTTPS_PROXY", attempt.call_args.kwargs["env"])
        probe.assert_not_called()

    def test_launchd_shim_uses_fallback_and_preserves_receipt_and_arguments(self):
        shim = Path(net.__file__).parent / "outbound-bin" / "lark-cli"
        with TemporaryDirectory() as folder:
            script = Path(folder) / "lark-cli"
            script.write_text(
                "#!/bin/sh\n"
                'if [ -n "${HTTPS_PROXY:-}" ]; then\n'
                '  printf "proxyconnect tcp: connection refused" >&2\n'
                "  exit 1\n"
                "fi\n"
                'printf \'{"ok":true,"argument":"%s"}\\n\' "$3"\n'
            )
            script.chmod(0o700)
            (Path(folder) / "sitecustomize.py").write_text(
                "import os, socket, sys\n"
                "from contextlib import nullcontext\n"
                "socket.create_connection = lambda *args, **kwargs: nullcontext()\n"
                "def offline(event, args):\n"
                "    if event == 'open' and isinstance(args[0], str):\n"
                "        if args[0].split(os.sep)[-2:] == ['deploy', 'pika.toml']:\n"
                "            raise AssertionError('opened deployment configuration')\n"
                "sys.addaudithook(offline)\n"
            )
            env = {
                "PIKA_HOME": folder,
                "PIKA_CONFIG": "",
                "PIKA_REAL_LARK_CLI": str(script),
                "PIKA_LARK_INITIAL_ROUTE": "surge",
                "PIKA_OUTBOUND_PROXY": self.proxy,
                "PYTHONPATH": folder,
                "TMPDIR": folder,
            }
            result = subprocess.run(
                [str(shim), "im", "+chat-list", "argument with spaces"],
                capture_output=True,
                check=True,
                timeout=5,
                env=env,
            )
            self.assertEqual(json.loads(result.stdout), {"ok": True, "argument": "argument with spaces"})
        self.assertEqual(
            b"\n".join(
                line
                for line in result.stderr.splitlines()
                if not line.startswith(b"python3: warning: confstr() failed with code 5:")
            ),
            b"",
        )

    def test_launchd_shim_replays_only_reads_and_idempotent_writes(self):
        self.assertEqual(
            net.classify_lark_operation(["lark-cli", "api", "POST", "/open-apis/search/v2/doc_wiki/search"]), "read"
        )
        send_path = "/open-apis/im/v1/messages?receive_id_type=chat_id"
        writes = (
            (["im", "+messages-send", "--idempotency-key", "safe"], "keyed_write"),
            (["im", "+messages-reply", "--idempotency-key=safe", "--reply-in-thread"], "keyed_write"),
            (["api", "POST", send_path, "--data", '{"uuid":"safe"}'], "keyed_write"),
            (["api", "POST", send_path, "--data", '{"uuid":" "}'], "unkeyed_write"),
            (["api", "POST", send_path, "--params", '--data={"uuid":"value"}'], "unkeyed_write"),
            (["api", "POST", send_path, "--", '--data={"uuid":"positional"}'], "unkeyed_write"),
            (["api", "POST", send_path, "--data", "@" + str(self.root / "data.json")], "unkeyed_write"),
            (["api", "POST", send_path], "unkeyed_write"),
            (["wiki", "spaces", "update"], "unkeyed_write"),
        )
        for argv, expected in writes:
            with self.subTest(argv=argv):
                command = ["lark-cli", *argv]
                self.assertEqual(net.classify_lark_operation(command), expected)
                self.assertEqual(net.feishu_direct.cli_operation(command), expected)

    def test_empty_whitespace_and_text_values_never_enable_write_replay(self):
        for flags in (
            ["--idempotency-key", ""],
            ["--idempotency-key", " \t"],
            ["--idempotency-key= \t"],
            ["--text", "--idempotency-key=message-body"],
            ["--text", "--idempotency-key"],
            ["--idempotency-key=good", "--idempotency-key", ""],
            ["--unknown-flag", "--idempotency-key=ambiguous"],
            ["--", "--idempotency-key=positional"],
        ):
            with (
                self.subTest(flags=flags),
                patch.dict(os.environ, {"PIKA_REAL_LARK_CLI": "/fake/lark-cli"}, clear=True),
                patch.object(net.feishu_direct, "_CLI_CIRCUITS", {}),
                patch.object(net, "_run_attempt", side_effect=subprocess.TimeoutExpired("lark-cli", 1)) as run,
                patch.object(net, "is_proxy_reachable") as probe,
                patch.object(net.sys, "stdout"),
                patch.object(net.sys, "stderr"),
            ):
                argv = ["im", "+messages-send", *flags]
                command = ["lark-cli", *argv]
                self.assertEqual(net.classify_lark_operation(command), "unkeyed_write")
                self.assertEqual(net.feishu_direct.cli_operation(command), "unkeyed_write")
                self.assertEqual(net.lark_cli_main(argv), 124)
                run.assert_called_once()
                probe.assert_not_called()
                self.assertEqual(run.call_args.args[0][1:], argv)

    def test_unkeyed_writes_share_one_attempt_with_direct_and_survive_shim_resolution(self):
        direct = net.feishu_direct
        argv = ["/fake/lark-cli", "api", "PATCH", "/open-apis/im/v1/messages/om_test"]
        with (
            patch.object(net, "_run_attempt") as run,
            patch.object(net, "is_proxy_reachable") as probe,
            patch.object(direct, "_CLI_CIRCUITS", {}),
        ):
            credentials = direct.BotCredentials("app", "fake", direct.DEFAULT_DOMAIN, "test")
            with patch.object(direct.DirectFeishuClient, "get_tenant_access_token", return_value="test"):
                transport = Mock(side_effect=TimeoutError("ambiguous write"))
                client = direct.DirectFeishuClient(credentials, transport=transport)
                client._transports["surge"] = transport
                with direct.operation_budget("unkeyed_write", 3):
                    with self.assertRaises(direct.DirectFeishuError):
                        client._request_json("PATCH", argv[-1], {"content": "test"}, timeout=3)
                    with self.assertRaisesRegex(direct.DirectFeishuError, "attempt_budget_exhausted"):
                        net.run_with_dual_path(argv, base_env=self.env, timeout=3)
                transport.assert_called_once()
            run.assert_not_called()
            probe.assert_not_called()

            shim = Path(net.__file__).parent / "outbound-bin" / "lark-cli"
            (self.root / "lark-cli").symlink_to(shim)
            env = dict(self.env, PATH=str(self.root), PIKA_REAL_LARK_CLI=argv[0])
            run.return_value = response(1, stdout=b"", stderr=b"HTTP 503")
            probe.return_value = True
            receipt = net.run_with_dual_path(["lark-cli", *argv[1:]], base_env=env, initial_route="surge")
            self.assertIs(receipt, run.return_value)
            run.assert_called_once()
            self.assertEqual(run.call_args.args[0], argv)
            self.assertEqual(run.call_args.kwargs["env"]["HTTPS_PROXY"], self.proxy)

    def test_keyed_write_reuses_key_on_surge(self):
        argv = ["lark-cli", "im", "+messages-send", "--idempotency-key=stable"]
        with (
            patch.object(net, "_run_attempt", side_effect=[response(1, stderr=b"HTTP 503"), response()]) as run,
            patch.object(net, "is_proxy_reachable", return_value=True),
            patch.object(net.feishu_direct.random, "random", return_value=0),
        ):
            self.assertEqual(net.run_with_dual_path(argv, base_env=self.env).returncode, 0)
        self.assertEqual([call.args[0] for call in run.call_args_list], [argv, argv])
        self.assertEqual([call.kwargs["env"].get("HTTPS_PROXY") for call in run.call_args_list], [None, self.proxy])

    def test_single_deadline_includes_primary_proxy_probe_and_alternate(self):
        budgets = []

        def attempt(argv, *, timeout, **kwargs):
            budgets.append(timeout)
            self.now += 3 if len(budgets) == 1 else timeout
            if len(budgets) == 1:
                raise subprocess.TimeoutExpired(argv, timeout)
            return response()

        def proxy(*args, timeout, **kwargs):
            self.assertEqual(timeout, 0.4)
            self.now += 0.25
            return True

        with (
            patch.object(net, "_run_attempt", side_effect=attempt),
            patch.object(net, "is_proxy_reachable", side_effect=proxy),
        ):
            self.assertEqual(
                net.run_with_dual_path(["lark-cli", "im", "+chat-list"], base_env=self.env, timeout=6).returncode, 0
            )
        self.assertEqual(budgets, [3.0, 2.75])
        self.assertEqual(self.now, 1006)

    def test_429_retry_after_honors_seconds_and_http_date_on_the_same_route(self):
        for header in ("2", formatdate(2002, usegmt=True)):
            with self.subTest(header=header):
                self.now = 1000
                limited = response(
                    1,
                    stdout=b"",
                    stderr=json.dumps(
                        {"ok": False, "error": {"code": 99991400, "headers": {"Retry-After": header}}}
                    ).encode(),
                )

                def sleep(delay):
                    self.now += delay

                with (
                    patch.object(net.time, "time", return_value=2000),
                    patch.object(net.time, "sleep", side_effect=sleep) as wait,
                    patch.object(net, "_run_attempt", side_effect=[limited, response()]) as run,
                    patch.object(net, "is_proxy_reachable") as probe,
                ):
                    self.assertEqual(
                        net.run_with_dual_path(
                            ["lark-cli", "im", "+chat-list"], base_env=self.env, timeout=5
                        ).returncode,
                        0,
                    )
                wait.assert_called_once_with(2.0)
                probe.assert_not_called()
                self.assertEqual([call.kwargs["timeout"] for call in run.call_args_list], [2.5, 3.0])

    def test_429_beyond_deadline_preserves_receipt_and_unkeyed_does_not_retry(self):
        limited = response(stdout=b'{"ok":false,"error":{"http_status_code":429,"headers":{"retry-after":"12"}}}')
        for argv in (["lark-cli", "im", "+chat-list"], ["lark-cli", "im", "+messages-send"]):
            with (
                self.subTest(argv=argv),
                patch.object(net, "_run_attempt", return_value=limited) as run,
                patch.object(net.time, "sleep") as wait,
            ):
                self.assertIs(net.run_with_dual_path(argv, base_env=self.env, timeout=3), limited)
                run.assert_called_once()
                wait.assert_not_called()

    def test_shared_circuit_opens_after_three_transient_failures_and_probes_at_30_seconds(self):
        failure = response(1, stderr=b"HTTP 503")
        argv = ["lark-cli", "im", "+messages-send"]
        direct = net.feishu_direct
        with (
            patch.object(net, "_run_attempt", side_effect=[failure, failure, failure, response(), response()]) as run,
            patch.object(direct.random, "uniform", return_value=30) as jitter,
        ):
            for _ in range(3):
                self.assertIs(net.run_with_dual_path(argv, base_env=self.env), failure)
            self.now += 29.9
            with self.assertRaisesRegex(direct.CliCircuitOpen, "circuit_open"):
                net.run_with_dual_path(argv, base_env=self.env)
            self.assertEqual(run.call_count, 3)
            self.now += 0.1
            self.assertEqual(net.run_with_dual_path(argv, base_env=self.env).returncode, 0)
            self.assertEqual(net.run_with_dual_path(argv, base_env=self.env).returncode, 0)
            jitter.assert_called_once_with(30.0, 36.0)

    def test_sync_commands_fall_back_on_transient_failures(self):
        reads = (
            ("wiki", "+node-list"),
            ("sheets", "+workbook-info"),
            ("base", "+record-list"),
            ("im", "+chat-members-list"),
            ("wiki", "spaces", "get"),
            ("sheets", "+csv-get"),
            ("base", "+url-resolve"),
            ("base", "+table-list"),
            ("base", "+field-list"),
        )
        failure = response(1, stdout=b"", stderr=b"HTTP 503")
        for operation in reads:
            with (
                self.subTest(operation=operation),
                patch.dict(os.environ, {"PIKA_REAL_LARK_CLI": "/fake/lark-cli", **self.env}, clear=True),
                patch.object(net, "_PREFERRED_UNTIL", {}),
                patch.object(net, "_run_attempt", side_effect=[failure, response()]) as run,
                patch.object(net, "is_proxy_reachable", return_value=True),
                patch.object(net.sys, "stdout"),
                patch.object(net.sys, "stderr"),
            ):
                argv = [*operation, "--as", "user"]
                self.assertEqual(net.lark_cli_main(argv), 0)
                self.assertEqual([call.args[0] for call in run.call_args_list], [["/fake/lark-cli", *argv]] * 2)
                self.assertEqual(
                    [call.kwargs["env"].get("HTTPS_PROXY") for call in run.call_args_list], [None, self.proxy]
                )

    def test_real_lark_cli_resolution_skips_shim_aliases_and_runtime_refuses_them(self):
        shim = Path(net.__file__).parent / "outbound-bin" / "lark-cli"
        relative_dir = os.path.relpath(shim.parent.parent) + "/./outbound-bin"
        with TemporaryDirectory() as folder:
            aliases = Path(folder) / "aliases"
            aliases.mkdir()
            (aliases / "lark-cli").symlink_to(shim)
            real_cli = Path(folder) / "lark-cli"
            real_cli.touch(mode=0o700)
            path = os.pathsep.join((relative_dir, str(aliases), folder))
            self.assertEqual(net.find_real_lark_cli(path), str(real_cli))
            self.assertEqual(net.find_real_lark_cli(relative_dir), "")
            result = subprocess.run(
                [str(shim), "im", "+chat-list"],
                capture_output=True,
                timeout=3,
                env={"PIKA_HOME": folder, "PIKA_CONFIG": "", "PIKA_REAL_LARK_CLI": relative_dir + "/lark-cli"},
            )
        self.assertEqual(result.returncode, 126)
        self.assertIn(b"resolves to the outbound shim", result.stderr)

    def test_timeout_terminates_descendant_group_before_retry(self):
        descendant = (
            "import fcntl, pathlib, sys, time\n"
            "with open(sys.argv[1], 'a') as lock:\n"
            "    fcntl.flock(lock, fcntl.LOCK_EX)\n"
            "    pathlib.Path(sys.argv[2]).touch()\n"
            "    time.sleep(5)\n"
        )
        launcher = (
            "import fcntl, os, pathlib, subprocess, sys\n"
            "lock_path, ready, child, wait = sys.argv[1:]\n"
            "if not os.environ.get('HTTPS_PROXY'):\n"
            "    process = subprocess.Popen([sys.executable, '-c', child, lock_path, ready])\n"
            "    if wait == 'yes':\n"
            "        process.wait()\n"
            "else:\n"
            "    assert pathlib.Path(ready).exists(), 'first route did not start descendant'\n"
            "    with open(lock_path, 'a') as lock:\n"
            "        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "        print('first route stopped')\n"
        )
        for wait in ("yes", "no"):
            with (
                self.subTest(launcher_waits=wait),
                TemporaryDirectory() as folder,
                patch.object(net, "_PREFERRED_UNTIL", {}),
                patch.object(net.time, "monotonic", side_effect=real_monotonic),
                patch.object(net, "is_proxy_reachable", return_value=True),
            ):
                command = [sys.executable, "-c", launcher, folder + "/lock", folder + "/ready", descendant, wait]
                result = net.run_with_dual_path(command, base_env=self.env, timeout=1.2, operation_kind="read")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, b"first route stopped\n")
