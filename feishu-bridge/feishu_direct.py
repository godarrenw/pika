"""Direct Feishu OpenAPI HTTP client (persistent keep-alive) & native lark_oapi WS adapter."""

from __future__ import annotations

import asyncio
import atexit
import base64
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
import errno
import http.client
import inspect
import math
import json
import os
from pathlib import Path
import queue
import random
import re
import socket
import ssl
import subprocess
import sys
import threading
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs, quote, urlencode, urlparse
from uuid import uuid4
import warnings
from bridge_settings import PRIVATE as DEFAULT_CONFIG_DIR
import ws_events

DEFAULT_DOMAIN = "https://open.feishu.cn"
LARK_DOMAIN = "https://open.larksuite.com"
REACTION_EVENT = "im.message.reaction.created_v1"
MENU_EVENT = "application.bot.menu_v6"
WS_FRAME_CONCURRENCY = 16
RECALL_EVENT = "im.message.recalled_v1"
DOC_COMMENT_EVENT = "drive.notice.comment_add_v1"

TOKEN_REFRESH_MARGIN_SECONDS = 300
RATE_LIMIT_CODE = 99991400
TOKEN_EXPIRED_CODES = frozenset({99991663, 99991664, 99991668})
REJECTED_CODES = frozenset({99991679, 230001, 230011, 230025, 230027, 230031, 230054, 230099, 230110})
RETRY_BACKOFF_BASE = (0.8, 1.8)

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
_request_deadline = ContextVar("feishu_request_deadline", default=None)
_operation = ContextVar("feishu_operation", default=None)
_last_operation = ContextVar("feishu_last_operation", default=None)


def last_operation_meta():
    """Return attempt metadata from the most recently completed operation_budget."""
    return dict(_last_operation.get() or {})


@contextmanager
def request_deadline(deadline):
    current = _request_deadline.get()
    token = _request_deadline.set(deadline if current is None else min(current, deadline))
    try:
        yield
    finally:
        _request_deadline.reset(token)


def bounded_timeout(timeout):
    deadline = _request_deadline.get()
    if deadline is None:
        return timeout
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Feishu request deadline expired")
    return min(timeout, remaining)


class DirectUnavailable(RuntimeError):
    """Direct Feishu transport or credentials are unavailable; caller should fall back to lark-cli."""


class DirectFeishuError(RuntimeError):
    """Feishu OpenAPI HTTP/business error from direct transport."""

    def __init__(
        self,
        diagnostic: str,
        *,
        code: Optional[int] = None,
        http_status: Optional[int] = None,
        retryable: bool = False,
    ):
        self.diagnostic = diagnostic
        self.code = code
        self.http_status = http_status
        self.retryable = retryable
        super().__init__(diagnostic)


class DirectRejected(DirectFeishuError):
    """Feishu explicitly rejected the request (non-retryable business error)."""


class CircuitOpen(DirectFeishuError):
    def __init__(self):
        super().__init__("circuit_open", retryable=True)


class CliCircuitOpen(OSError):
    """The CLI is temporarily suppressed before launching a subprocess."""


class _CircuitBreaker:
    """Limit concurrent calls to the remaining failure budget until recovery."""

    def __init__(self, clock):
        self.clock = clock
        self.lock = threading.Lock()
        self.failures = self.inflight = 0
        self.open_until = 0.0

    def enter(self):
        with self.lock:
            if self.open_until:
                if self.clock() < self.open_until or self.inflight:
                    raise CircuitOpen()
            elif self.failures + self.inflight >= 3:
                raise CircuitOpen()
            self.inflight += 1

    def complete(self, transient):
        with self.lock:
            self.inflight -= 1
            if transient is None:
                return
            if not transient:
                self.failures = 0
                self.open_until = 0.0
                return
            self.failures += 1
            if self.failures >= 3:
                self.open_until = self.clock() + random.uniform(30.0, 36.0)


@dataclass
class _Operation:
    kind: str
    attempts: int = 0
    retry_after: Optional[float] = None
    sleep_fn: Optional[Callable[[float], None]] = None
    cli_fallback: bool = False

    @property
    def remaining(self):
        return max(0, (1 if self.kind == "unkeyed_write" else 3) - self.attempts)

    def start(self, sleep, timeout, *, failover=False):
        if self.remaining <= 0 and not failover:
            raise DirectFeishuError("attempt_budget_exhausted", retryable=True)
        if self.attempts and (self.kind == "keyed_write" or self.retry_after is not None):
            delay = RETRY_BACKOFF_BASE[self.attempts - 1] * random.random()
            delay = max(delay, self.retry_after or 0)
            if delay >= bounded_timeout(float("inf")):
                raise TimeoutError("Feishu retry exceeds request deadline")
            (self.sleep_fn or sleep)(delay)
        self.retry_after = None
        remaining = bounded_timeout(timeout)
        self.attempts += 1
        return remaining


@contextmanager
def operation_budget(kind, timeout, *, sleep_fn=None, cli_fallback=False):
    current = _operation.get()
    if current is not None and current.kind == kind:
        yield current
        return
    operation = _Operation(kind, sleep_fn=sleep_fn, cli_fallback=cli_fallback)
    _last_operation.set(None)
    token = _operation.set(operation)
    try:
        with request_deadline(time.monotonic() + timeout):
            yield operation
    finally:
        _last_operation.set({"attempts": operation.attempts, "retried": operation.attempts > 1})
        _operation.reset(token)


def retry_after_seconds(headers):
    if not headers:
        return None
    value = next((value for key, value in headers.items() if key.lower() == "retry-after"), None)
    if value is None:
        return None
    try:
        delay = float(value)
    except (TypeError, ValueError):
        try:
            delay = parsedate_to_datetime(value).timestamp() - time.time()
        except (TypeError, ValueError, IndexError, OverflowError):
            return None
    return max(0.0, delay) if math.isfinite(delay) else None


def _http_operation(method, path, payload=None):
    endpoint = path.split("?", 1)[0]
    if (
        method in ("GET", "HEAD")
        or method == "POST"
        and (
            endpoint in ("/open-apis/auth/v3/tenant_access_token/internal", "/callback/ws/endpoint")
            or re.fullmatch(r"/open-apis/drive/v1/files/[^/]+/comments/batch_query", endpoint)
        )
    ):
        return "read"
    if (
        method == "POST"
        and isinstance(payload, dict)
        and isinstance(payload.get("uuid"), str)
        and payload["uuid"]
        and re.fullmatch(r"/open-apis/im/v1/messages(?:/[^/]+/reply)?", endpoint)
    ):
        return "keyed_write"
    return "unkeyed_write"


def cli_operation(argv):
    # Import lazily because net_resilience uses this module for retry budgets.
    try:
        from tools.net_resilience import classify_lark_operation
    except ModuleNotFoundError as exc:
        if exc.name not in ("tools", "tools.net_resilience"):
            raise
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from tools.net_resilience import classify_lark_operation
    return classify_lark_operation(argv)


def _response_code(raw):
    try:
        payload = json.loads(raw)
    except (TypeError, ValueError, UnicodeError):
        return None
    return payload.get("code") if isinstance(payload, dict) else None


def _cli_receipt(raw):
    try:
        receipt = json.loads(raw)
    except (TypeError, ValueError, UnicodeError):
        return {}
    return receipt if isinstance(receipt, dict) else {}


def cli_rate_limit(receipt):
    error = receipt.get("error")
    if not isinstance(error, dict):
        error = {}
    for item in (error, receipt):
        if (
            str(item.get("code")) == str(RATE_LIMIT_CODE)
            or any(str(item.get(key)) == "429" for key in ("http_status", "status", "status_code"))
            or re.search(r"\b(?:429|99991400)\b", str(item.get("message") or item.get("msg") or ""))
        ):
            headers = item.get("headers") or receipt.get("headers")
            return True, retry_after_seconds(headers if isinstance(headers, dict) else {}) or 0.0
    return False, None


def cli_server_error(receipt):
    error = receipt.get("error")
    return any(
        len(status) == 3 and status.startswith("5") and status.isascii() and status.isdecimal()
        for item in (error, receipt)
        if isinstance(item, dict)
        for key in ("http_status", "status", "status_code")
        for status in (str(item.get(key)),)
    )


_CLI_CIRCUITS = {}
_CLI_CIRCUITS_LOCK = threading.Lock()
_LARK_IMPORT_LOCK = threading.Lock()


def _cli_circuit(domain, env):
    config = (env if env is not None else os.environ).get("LARKSUITE_CLI_CONFIG_DIR")
    with _CLI_CIRCUITS_LOCK:
        key = (domain, config)
        if key not in _CLI_CIRCUITS:
            _CLI_CIRCUITS[key] = _CircuitBreaker(lambda: time.monotonic())
        return _CLI_CIRCUITS[key]


@dataclass(frozen=True)
class BotCredentials:
    app_id: str
    app_secret: str
    domain: str = DEFAULT_DOMAIN
    source: str = "env"

    def __repr__(self) -> str:
        return (
            f"BotCredentials(app_id={self.app_id!r}, app_secret='***', domain={self.domain!r}, source={self.source!r})"
        )


def _domain_for_brand(brand: Optional[str], explicit_domain: Optional[str] = None) -> str:
    if isinstance(explicit_domain, str) and explicit_domain.strip().startswith("https://"):
        return explicit_domain.strip().rstrip("/")
    if isinstance(brand, str) and brand.strip().lower() == "lark":
        return LARK_DOMAIN
    return DEFAULT_DOMAIN


def diagnose_bot_credentials(config_dir: Optional[os.PathLike[str] | str] = None) -> Dict[str, Any]:
    """Return non-secret diagnostic status for direct Feishu credentials."""
    cfg_dir = Path(config_dir) if config_dir is not None else DEFAULT_CONFIG_DIR
    env_id = (os.environ.get("PIKA_FEISHU_APP_ID") or "").strip()
    env_secret = (os.environ.get("PIKA_FEISHU_APP_SECRET") or "").strip()
    if env_id and env_secret:
        return {"available": True, "source": "env", "app_id": env_id, "reason": "ok"}

    direct_file = cfg_dir / "direct_credentials.json"
    if direct_file.is_file():
        try:
            data = json.loads(direct_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {"available": False, "source": "direct_credentials.json", "reason": "invalid_json"}
        if isinstance(data, dict):
            app_id = str(data.get("app_id") or data.get("appId") or "").strip()
            app_secret = data.get("app_secret") or data.get("appSecret")
            if app_id and isinstance(app_secret, str) and app_secret.strip():
                return {"available": True, "source": "direct_credentials.json", "app_id": app_id, "reason": "ok"}

    config_file = cfg_dir / "config.json"
    if not config_file.is_file():
        return {"available": False, "source": "none", "reason": "config_missing"}
    try:
        data = json.loads(config_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"available": False, "source": "config.json", "reason": "invalid_json"}

    apps = data.get("apps") if isinstance(data, dict) else None
    if not isinstance(apps, list) or not apps:
        return {"available": False, "source": "config.json", "reason": "no_apps"}
    app = next((item for item in apps if isinstance(item, dict) and item.get("name") == "pika"), None)
    if app is None:
        app = next((item for item in apps if isinstance(item, dict)), None)
    if not isinstance(app, dict):
        return {"available": False, "source": "config.json", "reason": "no_apps"}
    app_id = str(app.get("appId") or app.get("app_id") or "").strip()
    secret = app.get("appSecret") if "appSecret" in app else app.get("app_secret")
    if app_id and isinstance(secret, str) and secret.strip():
        return {"available": True, "source": "config.json", "app_id": app_id, "reason": "ok"}
    if isinstance(secret, dict):
        storage = str(secret.get("source") or "external")
        return {
            "available": False,
            "source": "config.json",
            "app_id": app_id,
            "reason": f"secret_in_{storage}",
        }
    return {"available": False, "source": "config.json", "reason": "missing_secret"}


def load_bot_credentials(config_dir: Optional[os.PathLike[str] | str] = None) -> Optional[BotCredentials]:
    """Load Feishu bot credentials from env, direct_credentials.json, or plaintext config.json.

    Returns None gracefully when credentials are stored in macOS Keychain or absent,
    allowing callers to fall back to lark-cli without error.
    """
    env_id = (os.environ.get("PIKA_FEISHU_APP_ID") or "").strip()
    env_secret = (os.environ.get("PIKA_FEISHU_APP_SECRET") or "").strip()
    if env_id and env_secret:
        domain = _domain_for_brand(
            os.environ.get("PIKA_FEISHU_BRAND"),
            os.environ.get("PIKA_FEISHU_DOMAIN"),
        )
        return BotCredentials(app_id=env_id, app_secret=env_secret, domain=domain, source="env")

    cfg_dir = Path(config_dir) if config_dir is not None else DEFAULT_CONFIG_DIR
    direct_file = cfg_dir / "direct_credentials.json"
    if direct_file.is_file():
        try:
            data = json.loads(direct_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            data = None
        if isinstance(data, dict):
            app_id = str(data.get("app_id") or data.get("appId") or "").strip()
            secret = data.get("app_secret") if "app_secret" in data else data.get("appSecret")
            if app_id and isinstance(secret, str) and secret.strip():
                domain = _domain_for_brand(data.get("brand"), data.get("domain"))
                return BotCredentials(
                    app_id=app_id, app_secret=secret.strip(), domain=domain, source="direct_credentials.json"
                )

    config_file = cfg_dir / "config.json"
    if not config_file.is_file():
        return None
    try:
        data = json.loads(config_file.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    apps = data.get("apps") if isinstance(data, dict) else None
    if not isinstance(apps, list) or not apps:
        return None
    app = next((item for item in apps if isinstance(item, dict) and item.get("name") == "pika"), None)
    if app is None:
        app = next((item for item in apps if isinstance(item, dict)), None)
    if not isinstance(app, dict):
        return None
    app_id = str(app.get("appId") or app.get("app_id") or "").strip()
    secret = app.get("appSecret") if "appSecret" in app else app.get("app_secret")
    if app_id and isinstance(secret, str) and secret.strip():
        domain = _domain_for_brand(app.get("brand"), app.get("domain"))
        return BotCredentials(app_id=app_id, app_secret=secret.strip(), domain=domain, source="config.json")
    return None


def fallback_proxy_url(domain: str = DEFAULT_DOMAIN, *, env=None, explicit=None) -> Optional[str]:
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


def rest_cli_env(env: Optional[Dict[str, str]], domain: str = DEFAULT_DOMAIN, *, proxy=None) -> Dict[str, str]:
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


def cli_network_failure(exc):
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


def _mark_pre_connect(exc: BaseException) -> None:
    try:
        setattr(exc, "_pre_connect", True)
    except (AttributeError, TypeError):
        pass


def _is_pre_connect_error(exc: BaseException) -> bool:
    if getattr(exc, "_pre_connect", False):
        return True
    if isinstance(exc, (ConnectionRefusedError, socket.gaierror)):
        return True
    if isinstance(exc, OSError) and exc.errno in _NETWORK_ERRNOS:
        return True
    if _urllib3 is not None and isinstance(
        exc,
        (
            _urllib3.exceptions.ConnectTimeoutError,
            _urllib3.exceptions.NewConnectionError,
            _urllib3.exceptions.NameResolutionError,
        ),
    ):
        return True
    return False


def cli_check_output(argv, env, *, timeout, domain=DEFAULT_DOMAIN):
    kind = cli_operation(argv)
    circuit = _cli_circuit(domain, env)
    with operation_budget(kind, timeout) as operation:
        client = _DEFAULT_CLIENT if _DEFAULT_CHECKED else None
        proxy = None
        if client is not None and client.domain == domain and client._should_prefer_surge(kind):
            proxy = client._proxy_url or fallback_proxy_url(domain, env=env)
        while True:
            try:
                circuit.enter()
            except CircuitOpen as exc:
                raise CliCircuitOpen("circuit_open") from exc
            transient = None
            try:
                call_timeout = operation.start(time.sleep, timeout)
                try:
                    raw = subprocess.check_output(
                        argv, env=rest_cli_env(env, domain, proxy=proxy), timeout=call_timeout, stderr=subprocess.PIPE
                    )
                except (subprocess.SubprocessError, OSError) as exc:
                    network_error = cli_network_failure(exc)
                    transient = network_error
                    if isinstance(exc, subprocess.CalledProcessError):
                        receipt = _cli_receipt(exc.stderr or exc.output)
                        limited, operation.retry_after = cli_rate_limit(receipt)
                        transient = transient or limited or cli_server_error(receipt)
                    if not (network_error and operation.remaining and operation.retry_after is None):
                        raise
                    proxy = None if proxy is not None else fallback_proxy_url(domain, env=env)
                else:
                    receipt = _cli_receipt(raw)
                    limited, operation.retry_after = cli_rate_limit(receipt)
                    transient = limited or cli_server_error(receipt)
                    return raw
            finally:
                circuit.complete(transient)


class _StdlibHTTPSPool:
    """Thread-safe persistent HTTP/1.1 keep-alive connection pool using stdlib http.client."""

    def __init__(self, domain: str, *, proxy_url: Optional[str] = None, max_connections: int = 8):
        parsed = urlparse(domain)
        self._scheme = parsed.scheme or "https"
        self._host = parsed.hostname or "open.feishu.cn"
        self._port = parsed.port or (443 if self._scheme == "https" else 80)
        self._proxy = urlparse(proxy_url) if proxy_url else None
        self._ssl_ctx = ssl.create_default_context() if self._scheme == "https" else None
        self._pool: queue.LifoQueue[http.client.HTTPConnection] = queue.LifoQueue(maxsize=max_connections)

    def _new_conn(self, timeout: float) -> http.client.HTTPConnection:
        if self._proxy and self._proxy.hostname:
            proxy_port = self._proxy.port or (443 if self._proxy.scheme == "https" else 80)
            if self._scheme == "https":
                conn = http.client.HTTPSConnection(
                    self._proxy.hostname,
                    proxy_port,
                    timeout=timeout,
                    context=self._ssl_ctx,
                )
                conn.set_tunnel(self._host, self._port)
                return conn
            return http.client.HTTPConnection(self._proxy.hostname, proxy_port, timeout=timeout)
        if self._scheme == "https":
            return http.client.HTTPSConnection(self._host, self._port, timeout=timeout, context=self._ssl_ctx)
        return http.client.HTTPConnection(self._host, self._port, timeout=timeout)

    def _acquire(self, timeout: float) -> http.client.HTTPConnection:
        try:
            conn = self._pool.get_nowait()
            conn.timeout = timeout
            return conn
        except queue.Empty:
            return self._new_conn(timeout)

    def _release(self, conn: http.client.HTTPConnection) -> None:
        try:
            self._pool.put_nowait(conn)
        except queue.Full:
            try:
                conn.close()
            except OSError:
                pass

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Dict[str, str],
        body: Optional[bytes],
        timeout: float,
        retry_stale: bool = True,
    ) -> Tuple[int, bytes]:
        # Retry once transparently if a pooled keep-alive socket was closed by the server.
        last_exc: Optional[Exception] = None
        for attempt in range(2):
            connect_timeout = min(timeout, 3.0)
            conn = self._acquire(connect_timeout) if attempt == 0 else self._new_conn(connect_timeout)
            target = path
            if self._proxy and self._scheme == "http":
                target = f"http://{self._host}:{self._port}{path}"
            try:
                if conn.sock is None:
                    try:
                        conn.connect()
                    except BaseException as exc:
                        _mark_pre_connect(exc)
                        raise
                conn.sock.settimeout(bounded_timeout(min(timeout, 8.0)))
                conn.request(method, target, body=body, headers=headers)
                resp = conn.getresponse()
                raw = resp.read()
                status = resp.status
                close_header = (resp.getheader("Connection") or "").lower()
                if close_header == "close":
                    conn.close()
                else:
                    self._release(conn)
                return status, raw, dict(resp.getheaders())
            except (
                http.client.RemoteDisconnected,
                http.client.BadStatusLine,
                ConnectionResetError,
                BrokenPipeError,
            ) as exc:
                last_exc = exc
                try:
                    conn.close()
                except OSError:
                    pass
                if attempt == 0 and retry_stale:
                    continue
                raise
            except Exception:
                try:
                    conn.close()
                except OSError:
                    pass
                raise
        raise last_exc or OSError("connection_closed")

    def close(self) -> None:
        while True:
            try:
                conn = self._pool.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except OSError:
                pass


class _Urllib3Pool:
    """Persistent HTTP keep-alive pool backed by urllib3."""

    def __init__(self, domain: str, *, proxy_url: Optional[str] = None, max_connections: int = 8):
        self._domain = domain.rstrip("/")
        if proxy_url:
            self._pool = _urllib3.ProxyManager(proxy_url, maxsize=max_connections, retries=False)
        else:
            self._pool = _urllib3.PoolManager(maxsize=max_connections, retries=False)

    def request(
        self,
        method: str,
        path: str,
        *,
        headers: Dict[str, str],
        body: Optional[bytes],
        timeout: float,
    ) -> Tuple[int, bytes]:
        resp = self._pool.request(
            method,
            self._domain + path,
            body=body,
            headers=headers,
            timeout=_urllib3.Timeout(total=timeout, connect=min(timeout, 3.0), read=min(timeout, 8.0)),
            retries=False,
            redirect=False,
        )
        return resp.status, resp.data, resp.headers

    def close(self) -> None:
        self._pool.clear()


class DirectFeishuClient:
    """Thread-safe persistent HTTP client for high-frequency Feishu OpenAPI calls.

    Caches tenant_access_token (refreshes 300s before expiry), reuses keep-alive TCP/TLS
    connections, and performs jittered exponential backoff on rate-limit 99991400 / HTTP 429.
    """

    def __init__(
        self,
        credentials: Optional[BotCredentials] = None,
        *,
        config_dir: Optional[os.PathLike[str] | str] = None,
        proxy_url: Optional[str] = None,
        max_connections: int = 8,
        transport: Optional[Callable[..., Tuple[int, bytes]]] = None,
        sleep_fn: Optional[Callable[[float], None]] = None,
        clock_fn: Optional[Callable[[], float]] = None,
    ):
        creds = credentials if credentials is not None else load_bot_credentials(config_dir)
        if creds is None:
            raise DirectUnavailable("Feishu direct credentials unavailable; fall back to lark-cli")
        self._creds = creds
        self._sleep = sleep_fn or time.sleep
        self._clock = clock_fn or time.monotonic
        self._circuits = {key: _CircuitBreaker(self._clock) for key in ("auth", "rest", "ws")}
        self._token_lock = threading.Lock()
        self._token: Optional[str] = None
        self._token_expires_at: float = 0.0
        self._path_lock = threading.Lock()
        self._preferred_until = 0.0
        self._direct_fail_streak = 0
        self._proxy_url = None
        self._explicit_proxy = proxy_url
        self._max_connections = max_connections
        self._proxy_probe_at = float("-inf")
        self._proxy_failure_probe_at = float("-inf")
        self._pools = {}
        self._pool_cls = None
        if transport is not None:
            self._transports = {"direct": transport}
        else:
            self._pool_cls = _Urllib3Pool if _urllib3 is not None else _StdlibHTTPSPool
            self._pools["direct"] = self._pool_cls(creds.domain, max_connections=max_connections)
            self._transports = {"direct": self._pools["direct"].request}
            self._discover_proxy()

    def _discover_proxy(self, *, after_failure=False):
        with self._path_lock:
            if self._proxy_url or self._pool_cls is None:
                return self._proxy_url
            now = self._clock()
            if after_failure:
                if now < self._proxy_failure_probe_at:
                    return None
                self._proxy_failure_probe_at = now + _PROXY_FAILURE_PROBE_INTERVAL
            elif now < self._proxy_probe_at:
                return None
            self._proxy_probe_at = now + _PROXY_PROBE_INTERVAL
            proxy = fallback_proxy_url(self.domain, explicit=self._explicit_proxy)
            if proxy:
                try:
                    pool = self._pool_cls(self.domain, proxy_url=proxy, max_connections=self._max_connections)
                except Exception as exc:
                    print("Feishu proxy unavailable:", type(exc).__name__, file=sys.stderr, flush=True)
                else:
                    self._pools["surge"] = pool
                    self._transports["surge"] = pool.request
                    self._proxy_url = proxy
            return self._proxy_url

    @property
    def app_id(self) -> str:
        return self._creds.app_id

    @property
    def domain(self) -> str:
        return self._creds.domain

    def close(self) -> None:
        with self._path_lock:
            pools = tuple(self._pools.values())
        for pool in pools:
            pool.close()

    def _prefer_surge(self):
        with self._path_lock:
            return self._clock() < self._preferred_until

    def _should_prefer_surge(self, kind: Optional[str] = None) -> bool:
        with self._path_lock:
            if self._clock() < self._preferred_until:
                return True
            return kind == "unkeyed_write" and self._direct_fail_streak > 0 and "surge" in self._transports

    def _record_direct_success(self) -> None:
        with self._path_lock:
            self._direct_fail_streak = 0
            if self._preferred_until:
                self._preferred_until = 0.0

    def _record_direct_failure(self) -> None:
        with self._path_lock:
            self._direct_fail_streak += 1
            ttl = min(_MAX_PATH_TTL, _PATH_TTL * (2 ** min(self._direct_fail_streak - 1, 6)))
            self._preferred_until = self._clock() + ttl

    def _request_transport(self, method, path, *, headers, body, timeout, kind=None):
        kind = kind or _http_operation(method, path)
        if path.endswith("/tenant_access_token/internal"):
            dependency = "auth"
        elif path == "/callback/ws/endpoint":
            dependency = "ws"
        else:
            dependency = "rest"
        circuit = self._circuits[dependency]
        with operation_budget(kind, timeout) as operation:
            self._discover_proxy()
            with self._path_lock:
                preference = self._preferred_until
                prefer_surge = self._clock() < preference or (
                    kind == "unkeyed_write" and self._direct_fail_streak > 0 and "surge" in self._transports
                )
            primary = "surge" if prefer_surge else "direct"
            alternate = "direct" if primary == "surge" else "surge"
            failover = False
            for name in (primary, alternate):
                circuit.enter()
                transient = None
                pre_connect = False
                try:
                    call_timeout = operation.start(self._sleep, timeout, failover=failover)
                    options = {"retry_stale": False} if isinstance(self._pools.get(name), _StdlibHTTPSPool) else {}
                    try:
                        result = self._transports[name](
                            method, path, headers=headers, body=body, timeout=call_timeout, **options
                        )
                    except Exception as exc:
                        transient = True
                        pre_connect = _is_pre_connect_error(exc)
                        failure = DirectFeishuError(f"transport_error:{type(exc).__name__}", retryable=True)
                        failure.__cause__ = exc
                    else:
                        status, raw = result[:2]
                        code = _response_code(raw)
                        limited = status == 429 or code == RATE_LIMIT_CODE
                        if limited:
                            operation.retry_after = retry_after_seconds(result[2] if len(result) > 2 else {}) or 0.0
                        transient = status >= 500 or limited
                        failure = None
                        if status not in _TRANSIENT_GATEWAY_STATUS:
                            if not transient and status < 500:
                                if name == "direct":
                                    self._record_direct_success()
                                elif name == alternate == "surge":
                                    self._record_direct_failure()
                            return result
                finally:
                    circuit.complete(transient)
                if name == primary and (operation.remaining or pre_connect):
                    if name == "direct":
                        self._discover_proxy(after_failure=True)
                    else:
                        self._clear_surge_preference(preference)
                    if alternate in self._transports:
                        failover = not operation.remaining
                        continue
                if failure is not None:
                    raise failure
                return result

    def _clear_surge_preference(self, preference):
        with self._path_lock:
            if self._preferred_until == preference:
                self._preferred_until = 0.0
                self._direct_fail_streak = 0

    def _fetch_tenant_token(self, timeout: float = 5.0) -> Tuple[str, float]:
        payload = json.dumps(
            {
                "app_id": self._creds.app_id,
                "app_secret": self._creds.app_secret,
            }
        ).encode("utf-8")
        headers = {
            "Content-Type": "application/json; charset=utf-8",
            "Connection": "keep-alive",
        }
        with operation_budget("read", timeout) as operation:
            while True:
                result = self._request_transport(
                    "POST",
                    "/open-apis/auth/v3/tenant_access_token/internal",
                    headers=headers,
                    body=payload,
                    timeout=timeout,
                )
                if operation.retry_after is None or not operation.remaining:
                    break
        status, raw = result[:2]
        try:
            body = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise DirectFeishuError(f"token_invalid_receipt:http={status}", http_status=status) from None
        if not isinstance(body, dict):
            raise DirectFeishuError(f"token_invalid_receipt:http={status}", http_status=status)
        code = body.get("code")
        if status != 200 or code != 0:
            diag = f"token_error:code={code}" if isinstance(code, int) else f"token_error:http={status}"
            raise DirectFeishuError(diag, code=code if isinstance(code, int) else None, http_status=status)
        token = body.get("tenant_access_token")
        expire = body.get("expire", 7200)
        if not isinstance(token, str) or not token:
            raise DirectFeishuError("token_missing", http_status=status)
        try:
            ttl = max(60.0, float(expire))
        except (TypeError, ValueError):
            ttl = 7200.0
        return token, self._clock() + ttl

    def get_tenant_access_token(self, *, force_refresh: bool = False, timeout: float = 5.0) -> str:
        now = self._clock()
        if not force_refresh and self._token and now < self._token_expires_at - TOKEN_REFRESH_MARGIN_SECONDS:
            return self._token
        with self._locked_token():
            now = self._clock()
            if not force_refresh and self._token and now < self._token_expires_at - TOKEN_REFRESH_MARGIN_SECONDS:
                return self._token
            op_token = _operation.set(None)
            try:
                token, expires_at = self._fetch_tenant_token(timeout=timeout)
            finally:
                _operation.reset(op_token)
            self._token = token
            self._token_expires_at = expires_at
            return token

    def _invalidate_token(self, failed_token: str) -> None:
        with self._locked_token():
            if self._token == failed_token:
                self._token = None
                self._token_expires_at = 0.0

    @contextmanager
    def _locked_token(self):
        try:
            timeout = -1 if _request_deadline.get() is None else bounded_timeout(5.0)
        except TimeoutError as exc:
            raise DirectFeishuError("token_refresh_deadline", retryable=True) from exc
        if not self._token_lock.acquire(timeout=timeout):
            raise DirectFeishuError("token_refresh_deadline", retryable=True)
        try:
            yield
        finally:
            self._token_lock.release()

    def _request_json(
        self,
        method: str,
        path: str,
        payload: Optional[Dict[str, Any]],
        *,
        timeout: float,
    ) -> Dict[str, Any]:
        body_bytes = None if payload is None else json.dumps(payload, ensure_ascii=False).encode("utf-8")
        kind = _http_operation(method, path, payload)
        token_retried = False
        with operation_budget(kind, timeout) as operation:
            while True:
                token = self.get_tenant_access_token(timeout=min(timeout, 5.0))
                headers = {
                    "Authorization": f"Bearer {token}",
                    "Content-Type": "application/json; charset=utf-8",
                    "Connection": "keep-alive",
                }
                try:
                    result = self._request_transport(
                        method, path, headers=headers, body=body_bytes, timeout=timeout, kind=kind
                    )
                except TimeoutError as exc:
                    if operation.retry_after is not None:
                        raise DirectFeishuError("rate_limit_deadline", code=RATE_LIMIT_CODE, retryable=True) from exc
                    raise DirectFeishuError("request_deadline", retryable=True) from exc
                except CircuitOpen:
                    raise
                except DirectFeishuError as exc:
                    if not exc.retryable or not operation.remaining or operation.cli_fallback:
                        raise
                    continue
                status, raw = result[:2]
                parsed = _cli_receipt(raw)
                code = parsed.get("code")
                if isinstance(code, int) and code in TOKEN_EXPIRED_CODES:
                    self._invalidate_token(token)
                    if not token_retried and operation.remaining:
                        token_retried = True
                        continue
                if status == 200 and code == 0:
                    data = parsed.get("data")
                    return data if isinstance(data, dict) else {}
                diagnostic = f"code={code}" if type(code) is int and 0 <= code <= 9_999_999_999 else f"http={status}"
                if isinstance(code, int) and code in REJECTED_CODES:
                    raise DirectRejected(diagnostic, code=code, http_status=status)
                retryable = status == 429 or code == RATE_LIMIT_CODE or status >= 500
                if retryable and operation.remaining and not (status >= 500 and operation.cli_fallback):
                    continue
                if not parsed and not retryable:
                    diagnostic = f"invalid_receipt:http={status}"
                raise DirectFeishuError(
                    diagnostic, code=code if type(code) is int else None, http_status=status, retryable=retryable
                )

    def send_message(self, receive_id, msg_type, content_json, *, receive_id_type="chat_id", uuid=None, timeout=8.0):
        content = content_json if isinstance(content_json, str) else json.dumps(content_json, ensure_ascii=False)
        return self._request_json(
            "POST",
            "/open-apis/im/v1/messages?" + urlencode({"receive_id_type": receive_id_type}),
            dict(receive_id=receive_id, msg_type=msg_type, content=content, uuid=uuid or str(uuid4())),
            timeout=timeout,
        )

    def delete_reaction(self, message_id, reaction_id, *, timeout=4.0):
        path = f"/open-apis/im/v1/messages/{quote(message_id, safe='')}/reactions/{quote(reaction_id, safe='')}"
        return self._request_json("DELETE", path, None, timeout=timeout)

    def list_messages(
        self,
        container_id: str,
        *,
        container_id_type: str = "chat",
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        sort_type: str = "ByCreateTimeAsc",
        page_size: int = 50,
        page_token: Optional[str] = None,
        timeout: float = 10.0,
    ) -> Dict[str, Any]:
        params = dict(
            container_id=container_id, container_id_type=container_id_type, sort_type=sort_type, page_size=page_size
        )
        for name, value in (("start_time", start_time), ("end_time", end_time), ("page_token", page_token)):
            if value is not None:
                params[name] = value
        return self._request_json("GET", "/open-apis/im/v1/messages?" + urlencode(params), None, timeout=timeout)

    def list_reactions(self, message_id, reaction_type="Typing", *, page_token=None, timeout=4.0):
        path = f"/open-apis/im/v1/messages/{quote(message_id, safe='')}/reactions"
        params = {"page_size": 50}
        if reaction_type:
            params["reaction_type"] = reaction_type
        if page_token:
            params["page_token"] = page_token
        return self._request_json("GET", path + "?" + urlencode(params), None, timeout=timeout)

    def recall_message(self, message_id, *, timeout=6.0):
        path = f"/open-apis/im/v1/messages/{quote(message_id, safe='')}"
        return self._request_json("DELETE", path, None, timeout=timeout)

    def add_reaction(self, message_id: str, emoji_type: str = "Typing", *, timeout: float = 4.0) -> Dict[str, Any]:
        return self._request_json(
            "POST",
            f"/open-apis/im/v1/messages/{message_id}/reactions",
            {"reaction_type": {"emoji_type": emoji_type}},
            timeout=timeout,
        )

    def patch_card(self, message_id: str, card_dict: Dict[str, Any] | str, *, timeout: float = 6.0) -> Dict[str, Any]:
        content = card_dict if isinstance(card_dict, str) else json.dumps(card_dict, ensure_ascii=False)
        return self._request_json(
            "PATCH",
            f"/open-apis/im/v1/messages/{message_id}",
            {"content": content},
            timeout=timeout,
        )

    def update_card_by_token(
        self,
        token: str,
        card_dict: Dict[str, Any] | str,
        *,
        open_ids: Optional[Iterable[str]] = None,
        timeout: float = 6.0,
    ) -> Dict[str, Any]:
        card_obj = json.loads(card_dict) if isinstance(card_dict, str) else card_dict
        payload: Dict[str, Any] = {"token": token, "card": card_obj}
        if open_ids:
            payload["open_ids"] = list(open_ids)
        return self._request_json(
            "POST",
            "/open-apis/interactive/v1/card/update",
            payload,
            timeout=timeout,
        )

    def reply_message(
        self,
        message_id: str,
        msg_type: str,
        content_json: Dict[str, Any] | str,
        *,
        reply_in_thread: bool = False,
        uuid: Optional[str] = None,
        timeout: float = 10.0,
    ) -> Dict[str, Any]:
        content = content_json if isinstance(content_json, str) else json.dumps(content_json, ensure_ascii=False)
        payload: Dict[str, Any] = {
            "msg_type": msg_type,
            "content": content,
            "reply_in_thread": bool(reply_in_thread),
            "uuid": uuid or str(uuid4()),
        }
        return self._request_json(
            "POST",
            f"/open-apis/im/v1/messages/{message_id}/reply",
            payload,
            timeout=timeout,
        )

    def set_bot_menu(
        self,
        user_id: str,
        bot_menu: Dict[str, Any],
        *,
        user_id_type: str = "open_id",
        timeout: float = 8.0,
    ) -> Dict[str, Any]:
        query = urlencode({"user_id_type": user_id_type})
        return self._request_json(
            "POST",
            f"/open-apis/bot/v3/bot_menu?{query}",
            {"user_id": user_id, "bot_menu": bot_menu},
            timeout=timeout,
        )

    def delete_bot_menu(
        self,
        user_id: str,
        *,
        user_id_type: str = "open_id",
        timeout: float = 8.0,
    ) -> Dict[str, Any]:
        query = urlencode({"user_id_type": user_id_type})
        return self._request_json(
            "DELETE",
            f"/open-apis/bot/v3/bot_menu?{query}",
            {"user_id": user_id},
            timeout=timeout,
        )


_DEFAULT_LOCK = threading.Lock()
_DEFAULT_CLIENT: Optional[DirectFeishuClient] = None
_DEFAULT_CHECKED = False


def get_default_client(config_dir: Optional[os.PathLike[str] | str] = None) -> Optional[DirectFeishuClient]:
    """Return a cached DirectFeishuClient if direct credentials are available, else None."""
    global _DEFAULT_CLIENT, _DEFAULT_CHECKED
    if config_dir is not None and Path(config_dir) != DEFAULT_CONFIG_DIR:
        try:
            return DirectFeishuClient(config_dir=config_dir)
        except DirectUnavailable:
            return None
    if _DEFAULT_CHECKED:
        return _DEFAULT_CLIENT
    with _DEFAULT_LOCK:
        if not _DEFAULT_CHECKED:
            try:
                _DEFAULT_CLIENT = DirectFeishuClient()
            except DirectUnavailable:
                _DEFAULT_CLIENT = None
            _DEFAULT_CHECKED = True
        return _DEFAULT_CLIENT


def reset_default_client() -> None:
    """Clear the cached singleton client (primarily for tests or credential reload)."""
    global _DEFAULT_CLIENT, _DEFAULT_CHECKED
    with _DEFAULT_LOCK:
        if _DEFAULT_CLIENT is not None:
            _DEFAULT_CLIENT.close()
        _DEFAULT_CLIENT = None
        _DEFAULT_CHECKED = False


# ---------------------------------------------------------------------------
# Native lark_oapi.ws.Client long-connection adapter
# ---------------------------------------------------------------------------


def _user_open_id(user_id: Any) -> str:
    if user_id is None:
        return ""
    if isinstance(user_id, str):
        return user_id
    if isinstance(user_id, dict):
        return str(user_id.get("open_id") or user_id.get("user_id") or user_id.get("union_id") or "")
    return str(
        getattr(user_id, "open_id", None)
        or getattr(user_id, "user_id", None)
        or getattr(user_id, "union_id", None)
        or ""
    )


def _normalize_text_content(message_type: str, raw_content: Any) -> Any:
    if message_type != "text":
        if isinstance(raw_content, str):
            return raw_content
        return json.dumps(raw_content, ensure_ascii=False) if raw_content is not None else ""
    if isinstance(raw_content, dict):
        return str(raw_content.get("text", ""))
    if isinstance(raw_content, str):
        try:
            decoded = json.loads(raw_content)
        except ValueError:
            return raw_content
        if isinstance(decoded, dict) and isinstance(decoded.get("text"), str):
            return decoded["text"]
        return raw_content
    return ""


def normalize_message_receive_event(data: Any) -> Dict[str, Any]:
    """Normalize a lark_oapi P2ImMessageReceiveV1 object into bridge.py's event dict."""
    header = getattr(data, "header", None)
    event = getattr(data, "event", None)
    message = getattr(event, "message", None)
    sender = getattr(event, "sender", None)

    message_type = str(getattr(message, "message_type", None) or "")
    raw_content = getattr(message, "content", None)
    create_time = getattr(message, "create_time", None)
    create_time_str = str(create_time) if create_time is not None else ""

    mentions: List[Dict[str, str]] = []
    for m in getattr(message, "mentions", None) or ():
        entry: Dict[str, str] = {}
        key = getattr(m, "key", None)
        uid = _user_open_id(getattr(m, "id", None))
        name = getattr(m, "name", None)
        if key:
            entry["key"] = str(key)
        if uid:
            entry["id"] = uid
        if name:
            entry["name"] = str(name)
        if entry:
            mentions.append(entry)

    result: Dict[str, Any] = {
        "type": "im.message.receive_v1",
        "event_id": str(getattr(header, "event_id", None) or ""),
        "chat_type": str(getattr(message, "chat_type", None) or ""),
        "chat_id": str(getattr(message, "chat_id", None) or ""),
        "message_type": message_type,
        "message_id": str(getattr(message, "message_id", None) or ""),
        "sender_type": str(getattr(sender, "sender_type", None) or ""),
        "sender_id": _user_open_id(getattr(sender, "sender_id", None)),
        "content": _normalize_text_content(message_type, raw_content),
        "create_time": create_time_str,
        "mentions": mentions,
    }
    for attr, dest in (("thread_id", "thread_id"), ("root_id", "root_id"), ("parent_id", "parent_id")):
        val = getattr(message, attr, None)
        if isinstance(val, str) and val:
            result[dest] = val
    if result.get("parent_id"):
        result["reply_to"] = result["parent_id"]
    return result


def normalize_message_recalled_event(data: Any) -> Dict[str, Any]:
    """Normalize a lark_oapi P2ImMessageRecalledV1 object into a flat dict."""
    header = getattr(data, "header", None)
    event = getattr(data, "event", None)
    return {
        "type": RECALL_EVENT,
        "event_id": str(getattr(header, "event_id", None) or ""),
        "message_id": str(getattr(event, "message_id", None) or ""),
        "chat_id": str(getattr(event, "chat_id", None) or ""),
        "recall_time": str(getattr(event, "recall_time", None) or ""),
        "recall_type": str(getattr(event, "recall_type", None) or ""),
    }


def normalize_reaction_event(data: Any) -> Dict[str, Any]:
    header = getattr(data, "header", None)
    event = getattr(data, "event", None)
    operator_type = getattr(event, "operator_type", None)
    user_id = _user_open_id(getattr(event, "user_id", None))
    return {
        "type": REACTION_EVENT,
        "event_id": getattr(header, "event_id", None),
        "message_id": getattr(event, "message_id", None),
        "operator_type": operator_type,
        "user_id": user_id,
        "operator_id": user_id if operator_type == "user" else getattr(event, "app_id", None),
        "reaction_type": {"emoji_type": getattr(getattr(event, "reaction_type", None), "emoji_type", None) or ""},
        "action_time": getattr(event, "action_time", None),
    }


def normalize_menu_event(data: Any) -> Dict[str, Any]:
    header = getattr(data, "header", None)
    event = getattr(data, "event", None)
    operator = getattr(event, "operator", None)
    return {
        "type": MENU_EVENT,
        "event_id": getattr(header, "event_id", None),
        "event_key": getattr(event, "event_key", None),
        "operator_id": _user_open_id(getattr(operator, "operator_id", None)),
    }


def normalize_doc_comment_event(data: Any) -> Dict[str, Any]:
    header = getattr(data, "header", None)
    return {
        "header": {"event_type": getattr(header, "event_type", None), "event_id": getattr(header, "event_id", None)},
        "event": getattr(data, "event", None),
    }


def card_timestamp_ms(value: Any) -> Optional[str]:
    stamp = str(value)
    if re.fullmatch(r"[0-9]{13}(?:[0-9]{3})?", stamp):
        return stamp[:13]
    return None


def normalize_card_action_event(data: Any) -> Dict[str, Any]:
    """Normalize a lark_oapi P2CardActionTrigger object into bridge.py's card callback dict."""
    header = getattr(data, "header", None)
    event = getattr(data, "event", None)
    operator = getattr(event, "operator", None)
    action = getattr(event, "action", None)
    context = getattr(event, "context", None)

    return {
        "type": "card.action.trigger",
        "event_id": str(getattr(header, "event_id", None) or ""),
        "timestamp": card_timestamp_ms(getattr(header, "create_time", None)),
        "token": str(getattr(event, "token", None) or ""),
        "operator_id": _user_open_id(operator),
        "host": str(getattr(event, "host", None) or ""),
        "action_tag": str(getattr(action, "tag", None) or ""),
        "chat_id": str(getattr(context, "open_chat_id", None) or ""),
        "message_id": str(getattr(context, "open_message_id", None) or ""),
        "action_value": getattr(action, "value", None),
        "action_name": getattr(action, "name", None),
        "form_value": getattr(action, "form_value", None),
    }


def build_card_action_response(response_dict: Optional[Dict[str, Any]], *, lark_module: Any = None) -> Any:
    """Build a native lark_oapi P2CardActionTriggerResponse from a plain dict.

    Expected dict shape (all keys optional):
      {
        "toast": {"type": "info|success|warning|error", "content": "..."},
        "card": {"type": "raw", "data": <card_dict>}
      }
    """
    if lark_module is None:
        try:
            lark_module = _load_lark()
        except ImportError as exc:
            raise DirectUnavailable("lark_oapi is not installed in this Python environment") from exc

    from lark_oapi.event.callback.model.p2_card_action_trigger import (
        CallBackCard,
        CallBackToast,
        P2CardActionTriggerResponse,
    )

    resp = P2CardActionTriggerResponse()
    if not isinstance(response_dict, dict):
        return resp

    toast_spec = response_dict.get("toast")
    if isinstance(toast_spec, dict) and toast_spec.get("content"):
        toast = CallBackToast()
        toast.type = str(toast_spec.get("type") or "info")
        toast.content = str(toast_spec["content"])
        if isinstance(toast_spec.get("i18n"), dict):
            toast.i18n = dict(toast_spec["i18n"])
        resp.toast = toast

    card_spec = response_dict.get("card")
    if isinstance(card_spec, dict) and "data" in card_spec:
        cb_card = CallBackCard()
        cb_card.type = str(card_spec.get("type") or "raw")
        card_data = card_spec["data"]
        if isinstance(card_data, str):
            card_data = json.loads(card_data)
        cb_card.data = card_data
        resp.card = cb_card

    return resp


def _load_lark():
    with _LARK_IMPORT_LOCK:
        first_import = "lark_oapi.ws.client" not in sys.modules
        if first_import:
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "once",
                    message=r"pkg_resources is deprecated as an API.*",
                    category=UserWarning,
                    module=r"lark_oapi(?:\.|$)",
                )
                import lark_oapi as lark
                from lark_oapi.ws.client import loop

            def close_sdk_loop():
                if not loop.is_running() and not loop.is_closed():
                    loop.close()

            atexit.register(close_sdk_loop)
        else:
            import lark_oapi as lark
    return lark


def lark_oapi_available() -> bool:
    try:
        _load_lark()
        return True
    except ImportError:
        return False


class NativeFeishuWSRunner:
    """One SDK WebSocket for messages, auxiliary events and synchronous card callbacks.

    The runner owns connection lifetimes and heartbeats. The SDK handles Feishu frames.
    """

    def __init__(
        self,
        credentials: Optional[BotCredentials] = None,
        *,
        config_dir: Optional[os.PathLike[str] | str] = None,
        on_message: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_recalled: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_card_action: Optional[Callable[[Dict[str, Any]], Optional[Dict[str, Any]]]] = None,
        on_reaction: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_menu: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_doc_comment: Optional[Callable[[Dict[str, Any]], None]] = None,
        on_connection: Optional[Callable[..., None]] = None,
        auto_reconnect: bool = True,
        lark_module: Any = None,
    ):
        creds = credentials if credentials is not None else load_bot_credentials(config_dir)
        if creds is None:
            raise DirectUnavailable("Feishu direct credentials unavailable for native WS")
        if lark_module is None:
            try:
                lark_module = _load_lark()
            except ImportError as exc:
                raise DirectUnavailable("lark_oapi is not installed in this Python environment") from exc
        self._creds = creds
        self._lark = lark_module
        self._on_message = on_message
        self._on_recalled = on_recalled
        self._on_card_action = on_card_action
        self._on_reaction = on_reaction
        self._on_menu = on_menu
        self._on_doc_comment = on_doc_comment
        self._on_connection = on_connection
        self._auto_reconnect = auto_reconnect
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._run_task = None
        self._client: Any = None
        self._ws_prefer_surge: Optional[bool] = None
        self._stop_event = threading.Event()
        self._frame_completions = ContextVar("feishu_frame_completions", default=None)
        self._handler = self._build_handler()

    @property
    def handler(self) -> Any:
        return self._handler

    @property
    def connected(self) -> bool:
        conn = getattr(self._client, "_conn", None)
        if conn is None or getattr(conn, "closed", False):
            return False
        state = getattr(conn, "state", None)
        return getattr(state, "name", state) not in ("CLOSING", "CLOSED", "CONNECTING")

    def after_response(self, callback: Callable[[], None]) -> None:
        completions = self._frame_completions.get()
        if completions is None:
            callback()
        else:
            completions.append(callback)

    def _handle_message(self, data: Any) -> None:
        if self._on_message is not None:
            self._on_message(normalize_message_receive_event(data))

    def _handle_recalled(self, data: Any) -> None:
        if self._on_recalled is not None:
            self._on_recalled(normalize_message_recalled_event(data))

    def _handle_reaction(self, data: Any) -> None:
        if self._on_reaction is not None:
            self._on_reaction(normalize_reaction_event(data))

    def _handle_menu(self, data: Any) -> None:
        if self._on_menu is not None:
            self._on_menu(normalize_menu_event(data))

    def _handle_doc_comment(self, data: Any) -> None:
        if self._on_doc_comment is not None:
            self._on_doc_comment(normalize_doc_comment_event(data))

    def _handle_card_action(self, data: Any) -> Any:
        result = None
        if self._on_card_action is not None:
            result = self._on_card_action(normalize_card_action_event(data))
        return build_card_action_response(result, lark_module=self._lark)

    @staticmethod
    def _ignore_event(_data: Any) -> None:
        pass

    def _build_handler(self) -> Any:
        return ws_events.build_event_handler(
            self._lark,
            on_message=self._handle_message,
            on_recalled=self._handle_recalled,
            on_card_action=self._handle_card_action,
            on_reaction=self._handle_reaction,
            on_menu=self._handle_menu,
            doc_comment_event=DOC_COMMENT_EVENT,
            on_doc_comment=self._handle_doc_comment,
        )

    def _client_class(self, sdk):
        completions_var = self._frame_completions

        class CardAwareClient(sdk.Client):
            async def _handle_data_frame(self, frame):
                headers = frame.headers
                frame_type = sdk._get_by_key(headers, sdk.HEADER_TYPE)
                completions = []
                token = completions_var.set(completions)
                try:
                    if frame_type == sdk.MessageType.CARD.value:
                        await self._handle_card_frame(frame, headers)
                    else:
                        # The SDK serializes EVENT handler exceptions as wire code 500.
                        await super()._handle_data_frame(frame)
                finally:
                    completions_var.reset(token)
                    for complete in completions:
                        try:
                            complete()
                        except Exception as exc:
                            sdk.logger.error("Feishu post-response dispatch: %s", type(exc).__name__)

            async def _handle_card_frame(self, frame, headers):
                packet_count = int(sdk._get_by_key(headers, sdk.HEADER_SUM))
                payload = frame.payload
                if packet_count > 1:
                    payload = self._combine(
                        sdk._get_by_key(headers, sdk.HEADER_MESSAGE_ID),
                        packet_count,
                        int(sdk._get_by_key(headers, sdk.HEADER_SEQ)),
                        payload,
                    )
                    if payload is None:
                        return
                response = sdk.Response(code=200)
                started = time.monotonic()
                try:
                    result = self._event_handler.do_without_validation(payload)
                    if result is not None:
                        response.data = base64.b64encode(sdk.JSON.marshal(result).encode("utf-8"))
                except Exception as exc:
                    sdk.logger.error("Feishu card frame dispatch: %s", type(exc).__name__)
                    response = sdk.Response(code=500)
                timing = headers.add()
                timing.key = sdk.HEADER_BIZ_RT
                timing.value = str(round((time.monotonic() - started) * 1000))
                frame.payload = sdk.JSON.marshal(response).encode("utf-8")
                await self._write_message(frame.SerializeToString())

        return CardAwareClient

    @staticmethod
    def _endpoint(sdk, client, rest):
        payload = json.dumps({"AppID": client._app_id, "AppSecret": client._app_secret}).encode()
        result = rest._request_transport(
            "POST",
            sdk.GEN_ENDPOINT_URI,
            headers={"locale": "zh", "Content-Type": "application/json"},
            body=payload,
            timeout=5.0,
        )
        status, raw = result[:2]
        if status != 200:
            raise DirectFeishuError(f"ws_endpoint:http={status}")
        receipt = sdk.JSON.unmarshal(raw.decode("utf-8"), sdk.EndpointResp)
        if receipt.code in (sdk.SYSTEM_BUSY, sdk.INTERNAL_ERROR):
            raise DirectFeishuError(f"ws_endpoint:code={receipt.code}")
        if receipt.code != sdk.OK:
            raise sdk.ClientException(receipt.code, "Feishu rejected the WebSocket endpoint request")
        return receipt.data

    def _connection_status(self, state, **fields):
        if self._on_connection:
            self._on_connection(state, **fields)

    async def _heartbeat(self, sdk, client, activity):
        app_ping_at = 0.0
        while True:
            now = time.monotonic()
            if now - activity["last_frame"] >= 45:
                raise TimeoutError("Feishu application heartbeat expired")
            if now >= app_ping_at:
                frame = sdk._new_ping_frame(int(client._service_id))
                await asyncio.wait_for(client._write_message(frame.SerializeToString()), 10)
                app_ping_at = time.monotonic() + min(client._ping_interval or 120, 30)
            pong = await asyncio.wait_for(client._conn.ping(), 10)
            await asyncio.wait_for(pong, 10)
            await asyncio.sleep(15)

    async def _receive(self, sdk, client, handlers, activity):
        slots = asyncio.Semaphore(WS_FRAME_CONCURRENCY)

        def completed(task):
            handlers.discard(task)
            slots.release()
            if not task.cancelled() and task.exception() is not None:
                asyncio.get_running_loop().call_exception_handler(
                    {"message": "Feishu frame handler failed", "exception": task.exception(), "task": task}
                )

        while True:
            await slots.acquire()
            raw = await client._conn.recv()
            frame = sdk.Frame()
            try:
                frame.ParseFromString(raw)
                kind = sdk._get_by_key(frame.headers, sdk.HEADER_TYPE)
                valid = (frame.method == sdk.FrameType.CONTROL.value and kind == sdk.MessageType.PONG.value) or (
                    frame.method == sdk.FrameType.DATA.value
                    and kind in (sdk.MessageType.EVENT.value, sdk.MessageType.CARD.value)
                    and bool(sdk._get_by_key(frame.headers, sdk.HEADER_MESSAGE_ID))
                )
            except Exception:
                valid = False
            if valid:
                now = activity["last_frame"] = time.monotonic()
                if activity["reported"] is None:
                    stamp = time.time()
                    self._app_ready_at = now
                    self._connection_status("connected", ws_connected_at=stamp, ws_heartbeat_ts=stamp)
                    activity["reported"] = now
                elif now - activity["reported"] >= 15:
                    self._connection_status("connected", ws_heartbeat_ts=time.time())
                    activity["reported"] = now
            task = asyncio.create_task(client._handle_message(raw))
            handlers.add(task)
            task.add_done_callback(completed)

    async def _serve_connection(self, sdk, client, rest):
        endpoint = await asyncio.to_thread(self._endpoint, sdk, client, rest)
        if endpoint.ClientConfig is not None:
            client._configure(endpoint.ClientConfig)
        socket_url = urlparse(endpoint.URL)
        query = parse_qs(socket_url.query)
        client._conn_id = query[sdk.DEVICE_ID][0]
        client._service_id = query[sdk.SERVICE_ID][0]
        options = dict(open_timeout=5, close_timeout=2, ping_interval=None)
        connect = sdk.websockets.connect
        ws_path_uses_surge = None
        if "proxy" not in inspect.signature(connect).parameters:
            client._conn = await connect(endpoint.URL, **options)
        else:
            allow_proxy = socket_url.hostname not in _LOOPBACK
            preference = self._ws_prefer_surge
            proxy = rest._discover_proxy(after_failure=preference is True) if allow_proxy else None
            prefer_surge = rest._prefer_surge() if preference is None else preference
            primary = proxy if prefer_surge else None
            try:
                client._conn = await connect(endpoint.URL, proxy=primary, **options)
                if allow_proxy:
                    ws_path_uses_surge = primary is not None
            except Exception:
                if primary is None:
                    proxy = rest._discover_proxy(after_failure=True) if allow_proxy else None
                    if proxy is None:
                        raise
                alternate = None if primary else proxy
                client._conn = await connect(endpoint.URL, proxy=alternate, **options)
                self._ws_prefer_surge = ws_path_uses_surge = alternate is not None
        activity = {"last_frame": time.monotonic(), "reported": None}
        handlers = set()
        tasks = (
            asyncio.create_task(self._receive(sdk, client, handlers, activity)),
            asyncio.create_task(self._heartbeat(sdk, client, activity)),
        )
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            heartbeat = tasks[1]
            if (
                ws_path_uses_surge is not None
                and heartbeat in done
                and isinstance(heartbeat.exception(), (TimeoutError, asyncio.TimeoutError))
            ):
                self._ws_prefer_surge = not ws_path_uses_surge
            for task in done:
                task.result()
        finally:
            try:
                self._connection_status("reconnecting")
            finally:
                pending = (*tasks, *handlers)
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)

    async def _run(self, sdk, rest):
        self._loop = asyncio.get_running_loop()
        self._run_task = asyncio.current_task()
        failures = 0
        delays = (1, 2, 5, 15, 30)
        self._connection_status("reconnecting")
        client = self._client = self._client_class(sdk)(
            self._creds.app_id,
            self._creds.app_secret,
            event_handler=self._handler,
            log_level=self._lark.LogLevel.WARNING,
            domain=self._creds.domain,
            auto_reconnect=False,
        )
        try:
            while not self._stop_event.is_set():
                self._app_ready_at = None
                try:
                    await self._serve_connection(sdk, client, rest)
                except sdk.ClientException:
                    raise
                except Exception as exc:
                    if not self._auto_reconnect:
                        raise
                    print("Feishu WebSocket reconnect:", type(exc).__name__, file=sys.stderr, flush=True)
                finally:
                    connection = getattr(client, "_conn", None)
                    if connection is not None:
                        if self._app_ready_at is not None and time.monotonic() - self._app_ready_at >= 30:
                            failures = 0
                        try:
                            await asyncio.wait_for(client._disconnect(), 2)
                        except Exception:
                            client._conn = None
                            transport = getattr(connection, "transport", None)
                            if transport is not None:
                                transport.abort()
                delay = delays[min(failures, len(delays) - 1)]
                failures += 1
                await asyncio.sleep(min(30, delay * random.uniform(0.8, 1.2)))
        finally:
            self._client = None

    def start(self) -> None:
        try:
            _load_lark()
            import lark_oapi.ws.client as sdk
        except ImportError as exc:
            raise DirectUnavailable("lark_oapi.ws.Client is unavailable") from exc
        rest = DirectFeishuClient(self._creds)
        try:
            asyncio.run(self._run(sdk, rest))
        except asyncio.CancelledError:
            if not self._stop_event.is_set():
                raise
        finally:
            self._loop = None
            self._run_task = None
            rest.close()

    def stop(self) -> None:
        self._stop_event.set()
        loop = self._loop
        task = self._run_task
        if loop is None or loop.is_closed() or task is None:
            return
        try:
            loop.call_soon_threadsafe(task.cancel)
        except RuntimeError:
            pass
