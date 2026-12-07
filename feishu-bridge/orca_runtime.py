"""Call the local Orca chat and automation APIs used by the desktop client."""

from collections import OrderedDict
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
import hashlib
import json
from pathlib import Path
import socket
import threading
import time
import uuid


class SnapshotCache:
    """Share short-lived read results and one in-flight request per key."""

    def __init__(self, *, ttl=2.0, capacity=128):
        self.ttl = ttl
        self.capacity = capacity
        self._values = OrderedDict()
        self._flights = {}
        self._lock = threading.Lock()

    def read(self, key, deadline, load):
        with self._lock:
            now = time.monotonic()
            if key in self._values:
                expiry, value = self._values[key]
                if now < expiry:
                    self._values.move_to_end(key)
                    return value
                del self._values[key]
            if now >= deadline:
                raise TimeoutError("Orca snapshot deadline expired")
            pending = self._flights.get(key)
            if pending is None:
                if len(self._flights) >= self.capacity:
                    raise TimeoutError("Orca snapshot capacity reached")
                self._flights[key] = Future()
        if pending is not None:
            try:
                return pending.result(timeout=max(0, deadline - time.monotonic()))
            except FutureTimeoutError as exc:
                if pending.done() and pending.exception() is exc:
                    raise  # Preserve a timeout raised by the shared loader.
                raise TimeoutError("Orca snapshot deadline expired") from exc
        try:
            value = load()
        except BaseException as exc:
            with self._lock:
                self._flights.pop(key).set_exception(exc)
            raise
        with self._lock:
            self._values[key] = (time.monotonic() + self.ttl, value)
            if len(self._values) > self.capacity:
                self._values.popitem(last=False)
            self._flights.pop(key).set_result(value)
        return value


snapshots = SnapshotCache()


def operation_id():
    return f"{time.time_ns() // 1_000_000}-{uuid.uuid4().hex}"


class LaunchPending(RuntimeError):
    """An existing window launch intent still needs reconciliation."""


def call(method, params, timeout=40):
    deadline = time.monotonic() + timeout

    def remaining():
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError(f"{method}: Orca local runtime deadline exceeded")
        return seconds

    path = Path.home() / "Library/Application Support/orca/orca-runtime.json"
    runtime = json.loads(path.read_text())
    endpoint = next((t["endpoint"] for t in runtime["transports"] if t["kind"] == "unix"), None)
    if not endpoint:
        raise RuntimeError("Orca local runtime socket unavailable")
    request = dict(id=str(uuid.uuid4()), authToken=runtime["authToken"], method=method, params=params)
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(remaining())
        client.connect(endpoint)
        client.settimeout(remaining())
        client.sendall((json.dumps(request) + "\n").encode())
        with client.makefile() as replies:
            while True:
                client.settimeout(remaining())
                line = replies.readline()
                if not line:
                    break
                remaining()
                response = json.loads(line)
                if response.get("_keepalive") is True:
                    continue
                if (
                    response.get("id") != request["id"]
                    or (response.get("_meta") or {}).get("runtimeId") != runtime["runtimeId"]
                ):
                    raise RuntimeError("Orca local runtime receipt mismatch")
                if not response.get("ok"):
                    code = (response.get("error") or {}).get("code", "unknown")
                    raise RuntimeError(f"{method}: {code}")
                return response["result"]
    raise RuntimeError("Orca local runtime did not return a receipt")


def set_option(session, key, value, *, fence=None):
    if fence is None:
        history = call("agentSession.history", {"sessionId": session, "direction": "tail", "limit": 1})
        fence = history["page"]["fence"]
    options = mutate_session("agentSession.setOption", session, fence, {"key": key, "value": value})
    if options.get("options", {}).get(key) != value:
        raise RuntimeError(f"Orca did not save {key} on the chat")


def mutate_session(method, session, fence, fields, *, timeout=40):
    payload = {"method": method, "sessionId": session, "fields": fields}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    reply = call(
        method,
        {
            **fields,
            "envelope": {
                "sessionId": session,
                "clientOperationId": operation_id(),
                "expectedRuntimeFence": fence,
                "payloadFingerprint": digest,
            },
        },
        timeout=timeout,
    )
    if reply.get("ok") is not True:
        raise RuntimeError(f"{method}: Orca rejected the session operation")
    return reply.get("value") or {}
