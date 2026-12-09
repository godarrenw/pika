"""Loopback HTTP client, URL validation, and key loading for Surge switching."""

from __future__ import annotations

from collections.abc import Mapping
import errno
import http.client
import ipaddress
import json
import os
from pathlib import Path
import socket
import stat
import sys
import time
from typing import Any, Literal
import urllib.error
import urllib.parse
import urllib.request


_MAX_KEY_FILE_BYTES = 4096
_MAX_RESPONSE_BYTES = 262_144
_READ_CHUNK_BYTES = 8192
_ALLOWED_KEY_MODES = frozenset({0o600, 0o400})


def validate_loopback_url(raw_url: str) -> str:
    """Validate and normalize an HTTP loopback Surge API base URL."""
    parsed = urllib.parse.urlsplit(raw_url.strip())
    if parsed.scheme.lower() != "http":
        raise ValueError("Surge API URL must use http")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Surge API URL must not embed credentials")
    if parsed.query or parsed.fragment or parsed.path not in ("", "/"):
        raise ValueError("Surge API URL must not contain path, query, or fragment")
    port = parsed.port
    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise ValueError("Surge API URL is missing host")
    if host != "localhost":
        try:
            addr = ipaddress.ip_address(host)
        except ValueError as err:
            raise ValueError("Surge API URL must target loopback") from err
        if not addr.is_loopback:
            raise ValueError("Surge API URL must target loopback")
    host_part = f"[{host}]" if ":" in host else host
    port_part = f":{port}" if port is not None else ""
    return f"http://{host_part}{port_part}"


def load_api_key(env: Mapping[str, str] | None = None) -> tuple[str, str]:
    """Read Surge X-Key from env override or a regular 0600/0400 key file."""
    source = os.environ if env is None else env
    direct = source.get("PIKA_SURGE_API_KEY", "").strip()
    if direct:
        return ("", "invalid_api_key") if any(ord(ch) < 32 for ch in direct) else (direct, "")
    raw_path = source.get("PIKA_SURGE_API_KEY_FILE", "").strip()
    if not raw_path:
        return "", "missing_api_key"
    try:
        path = Path(raw_path).expanduser()
    except (RuntimeError, ValueError, OSError):
        return "", "invalid_key_path"
    fd = -1
    try:
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return "", "key_file_missing"
        except OSError:
            return "", "insecure_key_file"
        try:
            info = os.fstat(fd)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) not in _ALLOWED_KEY_MODES
            ):
                return "", "insecure_key_file"
            with os.fdopen(fd, "rb") as stream:
                fd = -1
                raw = stream.read(_MAX_KEY_FILE_BYTES + 1)
        except OSError:
            return "", "key_file_unreadable"
    finally:
        if fd >= 0:
            os.close(fd)
    if len(raw) > _MAX_KEY_FILE_BYTES:
        return "", "invalid_api_key"
    try:
        key = raw.decode("utf-8").strip()
    except UnicodeDecodeError:
        return "", "invalid_api_key"
    if not key:
        return "", "missing_api_key"
    return ("", "invalid_api_key") if any(ord(ch) < 32 for ch in key) else (key, "")


def _remaining_timeout(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Surge API timeout exceeded")
    return remaining


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self, req: urllib.request.Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> urllib.request.Request | None:
        if fp is not None:
            fp.close()
        raise ValueError("Surge API redirects are not allowed")


class _DeadlineRequest(urllib.request.Request):
    def __init__(
        self,
        url: str,
        data: bytes | None = None,
        headers: Mapping[str, str] | None = None,
        method: str | None = None,
        *,
        deadline: float,
    ) -> None:
        super().__init__(url, data=data, headers=dict(headers or {}), method=method)
        self.deadline = deadline


class _DeadlineSocket(socket.socket):
    def __init__(
        self,
        family: int = -1,
        type: int = -1,
        proto: int = -1,
        fileno: int | None = None,
        *,
        deadline: float,
    ) -> None:
        super().__init__(family, type, proto, fileno)
        self._deadline = deadline

    def _apply_deadline(self) -> float:
        remaining = _remaining_timeout(self._deadline)
        super().settimeout(remaining)
        return remaining

    def connect(self, address: Any, /) -> None:
        self._apply_deadline()
        super().connect(address)

    def send(self, data: Any, flags: int = 0, /) -> int:
        self._apply_deadline()
        return super().send(data, flags)

    def sendall(self, data: Any, flags: int = 0, /) -> None:
        view = memoryview(data).cast("B")
        if not view:
            self._apply_deadline()
            return
        total = 0
        while total < len(view):
            self._apply_deadline()
            sent = super().send(view[total:], flags)
            if sent <= 0:
                raise OSError("socket connection broken")
            total += sent

    def recv(self, bufsize: int, flags: int = 0, /) -> bytes:
        self._apply_deadline()
        return super().recv(bufsize, flags)

    def recv_into(self, buffer: Any, nbytes: int = 0, flags: int = 0) -> int:
        self._apply_deadline()
        return super().recv_into(buffer, nbytes, flags)


class _DeadlineHTTPConnection(http.client.HTTPConnection):
    def __init__(
        self,
        host: str,
        port: int | None = None,
        timeout: float | None = None,
        source_address: tuple[str, int] | None = None,
        blocksize: int = 8192,
        *,
        deadline: float | None = None,
    ) -> None:
        resolved_deadline = (
            deadline if deadline is not None else time.monotonic() + (float(timeout) if timeout is not None else 3.0)
        )
        super().__init__(
            host,
            port=port,
            timeout=_remaining_timeout(resolved_deadline),
            source_address=source_address,
            blocksize=blocksize,
        )
        self._source_address = source_address
        self._deadline = resolved_deadline

    def connect(self) -> None:
        sys.audit("http.client.connect", self, self.host, self.port)
        _remaining_timeout(self._deadline)
        last_err: OSError | None = None
        for af, socktype, proto, _canonname, sa in socket.getaddrinfo(self.host, self.port, 0, socket.SOCK_STREAM):
            _remaining_timeout(self._deadline)
            sock: _DeadlineSocket | None = None
            try:
                sock = _DeadlineSocket(af, socktype, proto, deadline=self._deadline)
                if self._source_address:
                    sock.bind(self._source_address)
                sock.connect(sa)
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError as err:
                    if err.errno != errno.ENOPROTOOPT:
                        raise
                self.sock = sock
                return
            except TimeoutError:
                if sock is not None:
                    sock.close()
                raise
            except OSError as err:
                if sock is not None:
                    sock.close()
                last_err = err
        if last_err is not None:
            raise last_err
        raise OSError("getaddrinfo returns an empty list")


class _DeadlineHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req: urllib.request.Request) -> http.client.HTTPResponse:
        if isinstance(req, _DeadlineRequest):
            return self.do_open(_DeadlineHTTPConnection, req, deadline=req.deadline)
        return super().http_open(req)


def build_direct_opener() -> Any:
    """Return a urllib opener that bypasses environment proxies and blocks redirects."""
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler(), _DeadlineHTTPHandler())


def _set_response_socket_timeout(response: Any, remaining: float) -> None:
    fp = getattr(response, "fp", None)
    raw = getattr(fp, "raw", None)
    sock = getattr(raw, "_sock", None)
    if sock is None:
        sock = getattr(response, "sock", None)
    if sock is not None and not isinstance(sock, _DeadlineSocket) and hasattr(sock, "settimeout"):
        try:
            sock.settimeout(remaining)
        except OSError:
            pass


def _read_response_body(
    response: Any,
    *,
    deadline: float,
    max_bytes: int = _MAX_RESPONSE_BYTES,
) -> bytes:
    read1 = getattr(response, "read1", None)
    read_chunk = read1 if callable(read1) else response.read
    limit = max_bytes + 1
    chunks: list[bytes] = []
    total = 0
    while total < limit:
        remaining = _remaining_timeout(deadline)
        _set_response_socket_timeout(response, remaining)
        to_read = min(_READ_CHUNK_BYTES, limit - total)
        chunk = read_chunk(to_read)
        if not isinstance(chunk, (bytes, bytearray)):
            raise ValueError("Surge API response body must be bytes")
        if not chunk:
            break
        data = bytes(chunk)
        chunks.append(data)
        total += len(data)
        if total > max_bytes:
            raise ValueError("Surge API response exceeded size limit")
        _remaining_timeout(deadline)
    return b"".join(chunks)


def request_json(
    opener: Any,
    method: str,
    url: str,
    *,
    api_key: str,
    deadline: float,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Send one Surge API JSON request bounded by monotonic deadline."""
    remaining = _remaining_timeout(deadline)
    headers = {"X-Key": api_key, "Accept": "application/json"}
    data: bytes | None = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = _DeadlineRequest(url, data=data, headers=headers, method=method, deadline=deadline)
    with opener.open(request, timeout=remaining) as response:
        status = getattr(response, "status", None)
        if status is None and hasattr(response, "getcode"):
            status = response.getcode()
        if isinstance(status, int) and not 200 <= status < 300:
            raise urllib.error.HTTPError(url, status, "unexpected Surge status", response.headers, None)
        raw = _read_response_body(response, deadline=deadline)
    if len(raw) > _MAX_RESPONSE_BYTES:
        raise ValueError("Surge API response exceeded size limit")
    if not raw or not raw.strip():
        return {}
    decoded = json.loads(raw.decode("utf-8"))
    if not isinstance(decoded, dict):
        raise ValueError("Surge API response must be a JSON object")
    return decoded


def extract_group_policies(groups_payload: Mapping[str, Any], group: str) -> list[str]:
    """Extract policy names for a target policy group from /v1/policy_groups payload."""
    raw_group = groups_payload.get(group)
    if isinstance(raw_group, dict) and isinstance(raw_group.get("policies"), list):
        raw_group = raw_group["policies"]
    if not isinstance(raw_group, list):
        return []
    policies: list[str] = []
    for entry in raw_group:
        if isinstance(entry, str) and entry.strip():
            policies.append(entry.strip())
        elif isinstance(entry, dict) and isinstance(entry.get("name"), str) and entry["name"].strip():
            policies.append(entry["name"].strip())
    return policies


def is_timeout_error(exc: BaseException) -> bool:
    """Return True when an exception indicates a timeout."""
    return isinstance(exc, (TimeoutError, socket.timeout)) or (
        isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, (TimeoutError, socket.timeout))
    )


def key_error_status(key_err: str) -> Literal["rejected", "error", "skipped"]:
    """Map load_api_key() failure codes to SurgeSwitchResult status."""
    if key_err in ("insecure_key_file", "invalid_key_path", "invalid_api_key"):
        return "rejected"
    if key_err == "key_file_unreadable":
        return "error"
    return "skipped"


HTTP_CLIENT_ERRORS = (
    urllib.error.URLError,
    http.client.HTTPException,
    OSError,
    ValueError,
    UnicodeDecodeError,
)
