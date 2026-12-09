import contextlib
import io
import os
from pathlib import Path
import socket
import tempfile
import threading
import unittest
from unittest.mock import MagicMock, patch
import urllib.error
import urllib.request

import surge_client
import surge_switch


class _RawSock:
    def __init__(self) -> None:
        self.timeouts: list[float] = []

    def settimeout(self, timeout: float) -> None:
        self.timeouts.append(timeout)


class _ChunkedMockResponse:
    def __init__(self, chunks: list[bytes], *, tick_on_read: list[float] | None = None, step: float = 0.0) -> None:
        self.status = 200
        self.headers: dict[str, str] = {}
        self._chunks = list(chunks)
        self._tick = tick_on_read
        self._step = step
        self.read_calls = 0
        self.closed = False
        self.sock = _RawSock()
        self.fp = type("_FP", (), {"raw": type("_Raw", (), {"_sock": self.sock})()})()

    def read(self, _limit: int = -1) -> bytes:
        self.read_calls += 1
        if self._tick is not None and self._step:
            self._tick[0] += self._step
        return self._chunks.pop(0) if self._chunks else b""

    def __enter__(self) -> "_ChunkedMockResponse":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.closed = True


def _start_scripted_tcp_server(
    handler_fn,
) -> tuple[str, threading.Event, threading.Thread, socket.socket]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.bind(("127.0.0.1", 0))
    listener.listen(2)
    stop_event = threading.Event()
    port = listener.getsockname()[1]

    def _serve() -> None:
        conn, _ = listener.accept()
        with contextlib.closing(conn):
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = conn.recv(4096)
                if not chunk:
                    return
                buf += chunk
            handler_fn(conn, stop_event)

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()
    return f"http://127.0.0.1:{port}", stop_event, thread, listener


class SurgeClientDeadlineTests(unittest.TestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.key_file = self.root / "surge.key"
        self.key_file.write_text("example-test-key\n", encoding="utf-8")
        os.chmod(self.key_file, 0o600)
        self.env = {
            "PIKA_SURGE_API_URL": "http://127.0.0.1:6171",
            "PIKA_SURGE_API_KEY_FILE": str(self.key_file),
            "PIKA_SURGE_AI_GROUP": "AI-Proxy",
            "PIKA_SURGE_FALLBACK_NODES": "Node-A,Node-B",
            "PIKA_SURGE_SWITCH_COOLDOWN_SECONDS": "180",
        }

    def _finish_server(self, stop_event: threading.Event, thread: threading.Thread, listener: socket.socket) -> None:
        stop_event.set()
        with contextlib.suppress(OSError):
            listener.close()
        thread.join(timeout=5)

    def test_trickle_body_enforces_single_deadline_and_closes_socket(self) -> None:
        body_gate = threading.Event()
        chunk1_sent = threading.Event()

        def handle(conn: socket.socket, stop_event: threading.Event) -> None:
            conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n")
            if not body_gate.wait(timeout=5):
                return
            conn.sendall(b"{")
            chunk1_sent.set()
            stop_event.wait(timeout=5)

        url, stop_event, thread, listener = _start_scripted_tcp_server(handle)
        self.addCleanup(self._finish_server, stop_event, thread, listener)

        now = [100.0]
        timeouts: list[float | None] = []
        seen_socks: list[surge_client._DeadlineSocket] = []
        calls = 0
        orig_recv_into = surge_client._DeadlineSocket.recv_into
        orig_settimeout = socket.socket.settimeout

        def track_settimeout(sock: socket.socket, value: float | None) -> None:
            if isinstance(sock, surge_client._DeadlineSocket):
                timeouts.append(value)
            orig_settimeout(sock, value)

        def trickle_recv_into(sock: surge_client._DeadlineSocket, buf: object, nbytes: int = 0, flags: int = 0) -> int:
            nonlocal calls
            calls += 1
            if sock not in seen_socks:
                seen_socks.append(sock)
            if calls == 2:
                self.assertTrue(chunk1_sent.wait(timeout=5))
            n = orig_recv_into(sock, buf, nbytes, flags)
            if calls == 1:
                now[0] += 0.6
                body_gate.set()
            elif calls == 2:
                now[0] += 0.6
            return n

        env = {**self.env, "PIKA_SURGE_API_URL": url}
        with (
            patch.object(surge_client.time, "monotonic", side_effect=lambda: now[0]),
            patch.object(socket.socket, "settimeout", track_settimeout),
            patch.object(surge_client._DeadlineSocket, "recv_into", trickle_recv_into),
        ):
            res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, timeout=1.0)
        self.assertEqual((res.status, res.reason, res.switched), ("error", "timeout", False))
        self.assertEqual(calls, 2)
        self.assertEqual(len(seen_socks), 1)
        self.assertEqual(seen_socks[0].fileno(), -1)
        self.assertGreaterEqual(len(timeouts), 3)
        self.assertAlmostEqual(timeouts[0] or 0.0, 1.0, places=3)
        self.assertAlmostEqual(timeouts[-1] or 0.0, 0.4, places=3)

    def test_trickle_headers_aborts_before_deadline_without_blocking(self) -> None:
        part1_sent = threading.Event()

        def handle(conn: socket.socket, stop_event: threading.Event) -> None:
            conn.sendall(b"HTTP/1.1 200 OK\r\nX-Partial: 1\r\n")
            part1_sent.set()
            stop_event.wait(timeout=5)

        url, stop_event, thread, listener = _start_scripted_tcp_server(handle)
        self.addCleanup(self._finish_server, stop_event, thread, listener)

        now = [100.0]
        seen_socks: list[surge_client._DeadlineSocket] = []
        calls = 0
        orig_recv_into = surge_client._DeadlineSocket.recv_into

        def header_recv_into(sock: surge_client._DeadlineSocket, buf: object, nbytes: int = 0, flags: int = 0) -> int:
            nonlocal calls
            calls += 1
            if sock not in seen_socks:
                seen_socks.append(sock)
            if calls == 1:
                self.assertTrue(part1_sent.wait(timeout=5))
            n = orig_recv_into(sock, buf, nbytes, flags)
            now[0] += 1.2
            return n

        env = {**self.env, "PIKA_SURGE_API_URL": url}
        with (
            patch.object(surge_client.time, "monotonic", side_effect=lambda: now[0]),
            patch.object(surge_client._DeadlineSocket, "recv_into", header_recv_into),
        ):
            res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, timeout=1.0)
        self.assertEqual((res.status, res.reason, res.switched), ("error", "timeout", False))
        self.assertEqual(calls, 2)
        self.assertEqual(len(seen_socks), 1)
        self.assertEqual(seen_socks[0].fileno(), -1)

    def test_oversized_response_cap_preserved_over_real_http(self) -> None:
        oversized = surge_client._MAX_RESPONSE_BYTES + 512

        def handle(conn: socket.socket, _stop_event: threading.Event) -> None:
            header = f"HTTP/1.1 200 OK\r\nContent-Length: {oversized}\r\nConnection: close\r\n\r\n".encode("ascii")
            with contextlib.suppress(OSError):
                conn.sendall(header + (b"x" * oversized))

        url, stop_event, thread, listener = _start_scripted_tcp_server(handle)
        self.addCleanup(self._finish_server, stop_event, thread, listener)

        env = {**self.env, "PIKA_SURGE_API_URL": url}
        res = surge_switch.maybe_switch_node(state_dir=self.root, env=env, timeout=5.0)
        self.assertEqual((res.status, res.reason, res.error_type), ("error", "request_failed", "ValueError"))

    def test_read_response_body_enforces_deadline_tightens_socket_and_checks_size_cap(self) -> None:
        now = [10.0]
        response = _ChunkedMockResponse([b"{", b'"policy":', b'"Node-A"}'], tick_on_read=now, step=0.4)
        opener = MagicMock()
        opener.open.return_value = response

        with (
            patch.object(surge_client.time, "monotonic", side_effect=lambda: now[0]),
            self.assertRaises(TimeoutError),
        ):
            surge_client.request_json(
                opener, "GET", "http://127.0.0.1:6171/v1/policy_groups/select", api_key="k", deadline=11.0
            )
        self.assertTrue(response.closed)
        self.assertEqual(response.read_calls, 3)
        self.assertEqual([round(t, 3) for t in response.sock.timeouts], [1.0, 0.6, 0.2])

        exact_payload = b'{"policy":"Node-A"}'
        padded = exact_payload + (b" " * (surge_client._MAX_RESPONSE_BYTES - len(exact_payload)))
        ok_opener = MagicMock()
        ok_opener.open.return_value = _ChunkedMockResponse([padded])
        parsed = surge_client.request_json(
            ok_opener, "GET", "http://127.0.0.1:6171/v1/policy_groups/select", api_key="k", deadline=1e12
        )
        self.assertEqual(parsed, {"policy": "Node-A"})

        too_large = _ChunkedMockResponse([padded, b" "])
        bad_opener = MagicMock()
        bad_opener.open.return_value = too_large
        with self.assertRaisesRegex(ValueError, "exceeded size limit"):
            surge_client.request_json(
                bad_opener, "GET", "http://127.0.0.1:6171/v1/policy_groups/select", api_key="k", deadline=1e12
            )
        self.assertTrue(too_large.closed)

    def test_deadline_connect_across_addresses_and_no_redirect_closes_fp(self) -> None:
        now = [50.0]
        connect_targets: list[tuple[str, int]] = []
        closed_sockets = 0
        orig_close = surge_client._DeadlineSocket.close

        def fake_connect(sock: surge_client._DeadlineSocket, address: tuple[str, int]) -> None:
            connect_targets.append(address)
            now[0] += 2.0
            raise ConnectionRefusedError("refused")

        def track_close(sock: surge_client._DeadlineSocket) -> None:
            nonlocal closed_sockets
            closed_sockets += 1
            orig_close(sock)

        addrs = [
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", 6171)),
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", 6172)),
        ]
        opener = surge_client.build_direct_opener()
        with (
            patch.object(surge_client.time, "monotonic", side_effect=lambda: now[0]),
            patch.object(socket, "getaddrinfo", return_value=addrs),
            patch.object(surge_client._DeadlineSocket, "connect", fake_connect),
            patch.object(surge_client._DeadlineSocket, "close", track_close),
            self.assertRaises(urllib.error.URLError) as ctx,
        ):
            surge_client.request_json(
                opener, "GET", "http://localhost:6171/v1/policy_groups/select", api_key="k", deadline=51.0
            )
        self.assertIsInstance(ctx.exception.reason, TimeoutError)
        self.assertEqual(connect_targets, [("127.0.0.1", 6171)])
        self.assertEqual(closed_sockets, 1)

        stream = io.BytesIO(b"redirect")
        req = urllib.request.Request("http://127.0.0.1:6171/a")
        with self.assertRaises(ValueError):
            surge_client._NoRedirectHandler().redirect_request(req, stream, 302, "Found", {}, "http://127.0.0.1:6171/b")
        self.assertTrue(stream.closed)
