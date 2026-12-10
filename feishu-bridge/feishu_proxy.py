"""Proxy discovery, pre-connect error classification, and deadline helpers for Feishu transport."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
import errno
import os
import re
import socket
import ssl
import subprocess
import time
from typing import Dict, Optional
from urllib.parse import urlparse

try:
    import urllib3 as _urllib3
except ImportError:
    _urllib3 = None

_LOOPBACK = {"127.0.0.1", "localhost", "::1"}
_SURGE_URL = "http://127.0.0.1:6152"
_PATH_TTL = 100
_MAX_PATH_TTL = 3600
_PROXY_PROBE_INTERVAL = 30
_PROXY_FAILURE_PROBE_INTERVAL = 2
_TRANSIENT_GATEWAY_STATUS = frozenset({502, 503, 504})
_PROXY_KEYS = ("PIKA_FEISHU_PROXY", "HTTPS_PROXY", "https_proxy")
_CLI_NETWORK_ERROR = re.compile(
    r"TLS handshake timeout|i/o timeout|context deadline exceeded|timed? out|connection (?:reset|refused|aborted)"
    r"|network is unreachable|no such host|temporary failure in name resolution|unexpected EOF"
    r"|proxyconnect tcp|network error|network_error|connection error|connect_error",
    re.I,
)
_NETWORK_ERRNOS = {errno.ENETDOWN, errno.ENETUNREACH, errno.EHOSTDOWN, errno.EHOSTUNREACH}
_request_deadline: ContextVar[Optional[float]] = ContextVar("feishu_request_deadline", default=None)


@contextmanager
def request_deadline(deadline: float):
    current = _request_deadline.get()
    token = _request_deadline.set(deadline if current is None else min(current, deadline))
    try:
        yield
    finally:
        _request_deadline.reset(token)


def bounded_timeout(timeout: float) -> float:
    deadline = _request_deadline.get()
    if deadline is None:
        return timeout
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Feishu request deadline expired")
    return min(timeout, remaining)


def fallback_proxy_url(
    domain: str = "https://open.feishu.cn", *, env=None, explicit: Optional[str] = None
) -> Optional[str]:
    env = os.environ if env is None else env
    if env.get("PIKA_FEISHU_DIRECT_PROXY") == "0" or urlparse(domain).hostname in _LOOPBACK:
        return None
    if explicit is not None:
        return explicit.strip() or None
    for key in _PROXY_KEYS:
        proxy = env.get(key, "").strip()
        if proxy:
            return proxy
    try:
        with socket.create_connection(("127.0.0.1", 6152), timeout=bounded_timeout(0.2)):
            return _SURGE_URL
    except OSError:
        return None


def rest_cli_env(
    env: Optional[Dict[str, str]], domain: str = "https://open.feishu.cn", *, proxy: Optional[str] = None
) -> Dict[str, str]:
    result = dict(os.environ if env is None else env)
    host = urlparse(domain).hostname
    bypass = sorted(_LOOPBACK)
    for key in ("NO_PROXY", "no_proxy"):
        for entry in result.get(key, "").split(","):
            entry = entry.strip()
            suffix = entry.lower().split(":", 1)[0].lstrip(".")
            if proxy and host and (suffix == "*" or host == suffix or host.endswith("." + suffix)):
                continue
            if entry and entry not in bypass:
                bypass.append(entry)
    if proxy and host not in _LOOPBACK:
        for key in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"):
            result[key] = proxy
    elif host and host not in bypass:
        bypass.append(host)
    result["NO_PROXY"] = result["no_proxy"] = ",".join(bypass)
    return result


def cli_network_failure(exc: BaseException) -> bool:
    if isinstance(exc, (subprocess.TimeoutExpired, TimeoutError, ConnectionError, socket.gaierror, ssl.SSLError)):
        return True
    if isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS:
        return True
    if isinstance(exc, subprocess.CalledProcessError):
        for output in (exc.stderr, exc.output):
            if isinstance(output, bytes):
                output = output.decode(errors="replace")
            if isinstance(output, str) and _CLI_NETWORK_ERROR.search(output):
                return True
    return False


def mark_pre_connect(exc: BaseException) -> None:
    try:
        setattr(exc, "_pre_connect", True)
    except (AttributeError, TypeError):
        pass


def is_pre_connect_error(exc: BaseException) -> bool:
    if getattr(exc, "_pre_connect", False):
        return True
    if isinstance(exc, (ConnectionRefusedError, socket.gaierror)):
        return True
    if isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS:
        return True
    if _urllib3 is not None:
        proxy_error_cls = getattr(_urllib3.exceptions, "ProxyError", None)
        if proxy_error_cls is not None and isinstance(exc, proxy_error_cls):
            original = getattr(exc, "original_error", None)
            return isinstance(original, BaseException) and original is not exc and is_pre_connect_error(original)
        pre_connect_types = tuple(
            cls
            for name in ("ConnectTimeoutError", "NewConnectionError", "NameResolutionError")
            if (cls := getattr(_urllib3.exceptions, name, None)) is not None
        )
        if pre_connect_types and isinstance(exc, pre_connect_types):
            return True
    return False
