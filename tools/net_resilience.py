"""Direct and Surge routing for outbound requests from background tools."""

import errno
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import warnings
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, build_opener

_BRIDGE = str(Path(__file__).resolve().parents[1] / "feishu-bridge")
if _BRIDGE not in sys.path:
    sys.path.insert(0, _BRIDGE)
with warnings.catch_warnings():
    # Apple's system Python can load a user-site urllib3 built for OpenSSL.
    warnings.filterwarnings("ignore", message=r"urllib3 v2 only supports OpenSSL.*LibreSSL", module="urllib3")
    import feishu_direct

LOOPBACK_NO_PROXY = "127.0.0.1,localhost,::1,*.local"
_URLLIB_NO_PROXY = ".local,[::1]"
DEFAULT_PROXY = "http://127.0.0.1:6152"
TRANSIENT_HTTP_STATUS = (502, 503, 504)
_PROXY_KEYS = {"http_proxy", "https_proxy", "all_proxy"}
_ROUTE_TTL = 90
_UP_TTL = 2
_DOWN_TTL = 1
_LOCK = threading.Lock()
_PROXY_REACHABILITY = {}
_PREFERRED_UNTIL = {}
_OPERATION_KINDS = {"read", "keyed_write", "unkeyed_write"}
_HTTP_STATUS_TEXT = re.compile(
    r"\b(?:HTTP(?:/\d(?:\.\d)?)?(?:\s+(?:status(?:\s+code)?|error))?"
    r"|status(?:[_ ]code)?)\s*[:= ]\s*(429|5\d\d)\b",
    re.I,
)
_RETRY_AFTER_TEXT = re.compile(r"^\s*retry-after\s*:\s*([^\r\n]+)", re.I | re.M)
_NETWORK_ERRNOS = {
    errno.ECONNREFUSED,
    errno.ECONNRESET,
    errno.ECONNABORTED,
    errno.EPIPE,
    errno.EHOSTUNREACH,
    errno.ENETUNREACH,
    errno.ENETDOWN,
    errno.ETIMEDOUT,
}
_TRANSIENT_TEXT = re.compile(
    r"\b(?:timed out|timeout|i/o timeout|context deadline exceeded|"
    r"connection (?:refused|reset|aborted|closed|failure|error)|"
    r"(?:network|host) is unreachable|network[_ ]error|connect_error|"
    r"no route to host|no such host|temporary failure in name resolution|"
    r"broken pipe|unexpected eof|server closed idle connection)\b|(?:^|:\s*)eof\s*$"
    r"|\b(?:http(?:/\d(?:\.\d)?)?(?:\s+(?:status(?:\s+code)?|error))?"
    r"|status(?:[_ ]code)?)\s*[:= ]\s*(?:502|503|504)\b"
    r"|\b(?:502 bad gateway|503 service unavailable|504 gateway time[- ]?out)\b",
    re.I,
)


def merge_no_proxy(existing):
    values = ",".join((existing or "", LOOPBACK_NO_PROXY, _URLLIB_NO_PROXY)).split(",")
    return ",".join(dict.fromkeys(part.strip() for part in values if part.strip()))


def _host_name(host):
    if host == "::1":
        return host
    return (urlsplit("//" + host).hostname or "").rstrip(".")


def is_loopback_host(host):
    name = _host_name(host)
    return name in {"127.0.0.1", "localhost", "::1"} or name.endswith(".local")


def loopback_opener():
    return build_opener(ProxyHandler({}))


def outbound_proxy_url(base_env=None):
    env = os.environ if base_env is None else base_env
    return next(
        (env[key].strip() for key in ("PIKA_OUTBOUND_PROXY", "HTTPS_PROXY", "https_proxy") if env.get(key, "").strip()),
        DEFAULT_PROXY,
    )


def build_outbound_env(base_env, *, route, proxy_url=None, proxy_hosts=()):
    if route not in ("direct", "surge"):
        raise ValueError(f"Unknown outbound route: {route}")
    bypass = merge_no_proxy(",".join(value for key, value in base_env.items() if key.lower() == "no_proxy"))
    if route == "surge" and proxy_hosts:
        outbound_hosts = tuple(_host_name(host) for host in proxy_hosts if not is_loopback_host(host))

        def bypasses_outbound(entry):
            suffix = entry.lower().split(":", 1)[0].lstrip("*.")
            return bool(outbound_hosts) and (
                entry == "*" or any(host == suffix or host.endswith("." + suffix) for host in outbound_hosts)
            )

        bypass = ",".join(entry for entry in bypass.split(",") if not bypasses_outbound(entry))
    env = {
        key: value for key, value in base_env.items() if key.lower() not in _PROXY_KEYS and key.lower() != "no_proxy"
    }
    env.update(NO_PROXY=bypass, no_proxy=bypass)
    if route == "surge":
        proxy_url = proxy_url or outbound_proxy_url(base_env)
        for key in _PROXY_KEYS:
            env[key] = env[key.upper()] = proxy_url
    return env


def is_proxy_reachable(proxy_url, timeout=0.4, *, refresh=False):
    with _LOCK:
        cached = _PROXY_REACHABILITY.get(proxy_url)
    if not refresh and cached and time.monotonic() < cached[1]:
        return cached[0]
    started = time.monotonic()
    try:
        endpoint = urlsplit(proxy_url)
        if not endpoint.hostname or endpoint.scheme not in ("http", "https"):
            return False
        port = endpoint.port or (443 if endpoint.scheme == "https" else 80)
        with socket.create_connection((endpoint.hostname, port), timeout=timeout):
            reachable = True
    except (OSError, ValueError):
        reachable = False
    with _LOCK:
        _PROXY_REACHABILITY[proxy_url] = (reachable, started + (_UP_TTL if reachable else _DOWN_TTL))
    return reachable


def preferred_route(proxy_url, *, initial_route="direct"):
    with _LOCK:
        preference = _PREFERRED_UNTIL.get(proxy_url)
    return preference[0] if preference and time.monotonic() < preference[1] else initial_route


def _remember(proxy_url, route):
    with _LOCK:
        _PREFERRED_UNTIL[proxy_url] = (route, time.monotonic() + _ROUTE_TTL)


def _process_errors(result):
    errors = []
    for raw in (result.stderr, result.stdout):
        if not raw:
            continue
        try:
            payload = json.loads(raw)
        except (ValueError, TypeError):
            if result.returncode:
                errors.append(raw.decode(errors="replace") if isinstance(raw, bytes) else raw)
            continue
        if not isinstance(payload, dict) or payload.get("ok") is True:
            continue
        if (
            result.returncode
            or payload.get("ok") is False
            or payload.get("error")
            or payload.get("code") not in (None, 0, "0")
            or any(_is_http_failure(payload.get(key)) for key in _HTTP_STATUS_FIELDS)
        ):
            errors.append(payload)
    return errors


_HTTP_STATUS_FIELDS = ("http_status", "http_status_code", "status", "status_code")


def _is_http_failure(status):
    return bool(re.fullmatch(r"429|5[0-9]{2}", str(status)))


def is_transient_error(failure):
    if isinstance(failure, (subprocess.TimeoutExpired, TimeoutError, ConnectionError, socket.gaierror)):
        return True
    if isinstance(failure, HTTPError):
        return failure.code in TRANSIENT_HTTP_STATUS
    if isinstance(failure, URLError):
        return is_transient_error(failure.reason)
    if isinstance(failure, OSError):
        return failure.errno in _NETWORK_ERRNOS or bool(_TRANSIENT_TEXT.search(str(failure)))
    if isinstance(failure, (subprocess.CompletedProcess, subprocess.CalledProcessError)):
        return any(is_transient_error(error) for error in _process_errors(failure))
    if isinstance(failure, dict):
        if failure.get("type") in ("authentication", "authorization", "permission", "validation"):
            return False
        return any(str(failure.get(key)) in {"502", "503", "504"} for key in (*_HTTP_STATUS_FIELDS, "code")) or any(
            is_transient_error(failure.get(key)) for key in ("error", "type", "subtype", "message")
        )
    return isinstance(failure, str) and bool(_TRANSIENT_TEXT.search(failure))


def _cli_failure(errors):
    """Return rate-limit delay and server-failure state from a CLI receipt."""
    retry_after, server_error = None, False
    for receipt in errors:
        if isinstance(receipt, str):
            statuses = _HTTP_STATUS_TEXT.findall(receipt)
            if "429" in statuses:
                header = _RETRY_AFTER_TEXT.search(receipt)
                delay = feishu_direct.retry_after_seconds({"Retry-After": header[1]}) if header else None
                retry_after = max(retry_after or 0.0, delay or 0.0)
            server_error |= any(status.startswith("5") for status in statuses)
            continue
        limited, delay = feishu_direct.cli_rate_limit(receipt)
        for item in (receipt, receipt.get("error")):
            if isinstance(item, dict):
                status = str(item.get("http_status_code"))
                if status == "429" or str(item.get("code")) == "429":
                    limited = True
                    headers = item.get("headers") or receipt.get("headers")
                    delay = feishu_direct.retry_after_seconds(headers if isinstance(headers, dict) else {}) or 0.0
                server_error |= bool(re.fullmatch(r"5[0-9]{2}", status))
        if limited:
            retry_after = max(retry_after or 0.0, delay)
        server_error |= feishu_direct.cli_server_error(receipt)
    return retry_after, server_error


def _run_with_routes(attempt, *, operation, proxy_url, initial_route, is_transient, circuit):
    def reachable(*, refresh=False):
        try:
            timeout = feishu_direct.bounded_timeout(0.4)
        except TimeoutError:
            return False
        return is_proxy_reachable(proxy_url, timeout=timeout, refresh=refresh)

    preferred = preferred_route(proxy_url, initial_route=initial_route)
    primary = "direct" if preferred == "surge" and not reachable() else preferred
    route = primary
    result = error = None
    while True:
        if circuit is not None:
            try:
                circuit.enter()
            except feishu_direct.CircuitOpen as exc:
                raise feishu_direct.CliCircuitOpen("circuit_open") from exc
        transient = None
        try:
            try:
                timeout = feishu_direct.bounded_timeout(float("inf"))
                if operation.attempts == 0 and operation.remaining > 1:
                    # Leave time for another route if the first request hangs.
                    timeout /= 2
                timeout = operation.start(time.sleep, timeout)
            except TimeoutError:
                if result is not None:
                    return result
                if error is not None:
                    raise error
                raise
            result = error = None
            try:
                result = attempt(route, timeout)
            except (OSError, subprocess.TimeoutExpired) as exc:
                error = exc
                route_failed = is_transient(exc)
                server_error = isinstance(exc, HTTPError) and 500 <= exc.code < 600
                if isinstance(exc, HTTPError) and exc.code == 429:
                    operation.retry_after = feishu_direct.retry_after_seconds(exc.headers) or 0.0
                transient = route_failed or server_error or operation.retry_after is not None
            else:
                errors = _process_errors(result)
                operation.retry_after, server_error = _cli_failure(errors)
                route_failed = (
                    any(is_transient_error(item) for item in errors)
                    if is_transient is is_transient_error
                    else is_transient(result)
                )
                transient = route_failed or server_error or operation.retry_after is not None
                if not transient and result.returncode == 0 and not errors:
                    if route != preferred:
                        _remember(proxy_url, route)
                    return result
        finally:
            if circuit is not None:
                circuit.complete(transient)

        if not operation.remaining:
            break
        if operation.retry_after is not None:
            continue
        if route_failed:
            if route != primary:
                break
            if route == "surge":
                route = "direct"
            elif reachable(refresh=True):
                route = "surge"
            else:
                break
        elif not server_error:
            break
    if error is not None:
        raise error
    return result


def _run_attempt(argv, *, timeout, text, env):
    with subprocess.Popen(
        argv,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        text=text,
        errors="replace" if text else None,
        env=env,
    ) as process:
        try:
            try:
                remaining = feishu_direct.bounded_timeout(timeout)
            except TimeoutError as exc:
                raise subprocess.TimeoutExpired(argv, timeout) from exc
            stdout, stderr = process.communicate(timeout=remaining)
        except subprocess.TimeoutExpired as exc:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            exc.output, exc.stderr = process.communicate()
            raise
        return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)


def run_with_dual_path(
    argv,
    *,
    base_env=None,
    timeout=15,
    is_transient_error=is_transient_error,
    initial_route="direct",
    text=False,
    proxy_hosts=(),
    operation_kind=None,
):
    env = os.environ if base_env is None else base_env
    proxy = outbound_proxy_url(env)
    executable = shutil.which(argv[0], path=env.get("PATH", os.defpath)) or argv[0]
    shim = os.path.realpath(executable) == os.path.realpath(_LARK_SHIM)
    is_lark = shim or os.path.basename(argv[0]) == "lark-cli" or argv[0] == env.get("PIKA_REAL_LARK_CLI")
    kind = classify_lark_operation(argv) if is_lark else operation_kind or "unkeyed_write"
    if kind not in _OPERATION_KINDS or (is_lark and operation_kind is not None and operation_kind != kind):
        raise ValueError("Invalid operation classification")
    if shim:
        real_cli = env.get("PIKA_REAL_LARK_CLI")
        if not real_cli or os.path.realpath(real_cli) == os.path.realpath(_LARK_SHIM):
            raise FileNotFoundError("lark-cli outbound shim has no real executable configured")
        argv = [real_cli, *argv[1:]]

    def attempt(route, remaining):
        return _run_attempt(
            argv,
            timeout=remaining,
            text=text,
            env=build_outbound_env(env, route=route, proxy_url=proxy, proxy_hosts=proxy_hosts),
        )

    circuit = None
    if is_lark:
        domain = feishu_direct.DEFAULT_DOMAIN
        if "open.larksuite.com" in proxy_hosts and "open.feishu.cn" not in proxy_hosts:
            domain = feishu_direct.LARK_DOMAIN
        circuit = feishu_direct._cli_circuit(domain, env)
    with (
        feishu_direct.request_deadline(time.monotonic() + timeout),
        feishu_direct.operation_budget(kind, timeout) as operation,
    ):
        if proxy_hosts and all(is_loopback_host(host) for host in proxy_hosts):
            return attempt("direct", operation.start(time.sleep, timeout))
        return _run_with_routes(
            attempt,
            operation=operation,
            proxy_url=proxy,
            initial_route=initial_route,
            is_transient=is_transient_error,
            circuit=circuit,
        )


_LARK_READS = {
    ("auth", "status"),
    ("base", "+field-list"),
    ("base", "+record-list"),
    ("base", "+table-list"),
    ("base", "+url-resolve"),
    ("calendar", "+search-event"),
    ("calendar", "+agenda"),
    ("docs", "+fetch"),
    ("im", "+chat-list"),
    ("im", "+chat-messages-list"),
    ("im", "+chat-members-list"),
    ("im", "+messages-list"),
    ("im", "+messages-mget"),
    ("im", "+messages-resources-download"),
    ("im", "+messages-search"),
    ("minutes", "+detail"),
    ("minutes", "+search"),
    ("sheets", "+csv-get"),
    ("sheets", "+workbook-info"),
    ("wiki", "+node-list"),
    ("wiki", "+space-list"),
    ("wiki", "spaces", "get"),
    ("im", "chats", "get"),
    ("im", "reactions", "list"),
}
LARK_HOSTS = ("open.feishu.cn", "open.larksuite.com")
_LARK_VALUE_FLAGS = {
    "--as",
    "--attachment",
    "--audio",
    "--chat-id",
    "--content",
    "--file",
    "--format",
    "--data",
    "--headers",
    "--idempotency-key",
    "--image",
    "--jq",
    "-q",
    "--markdown",
    "--message-id",
    "--msg-type",
    "--params",
    "--profile",
    "--text",
    "--user-id",
    "--video",
    "--video-cover",
}
_LARK_SHIM = os.path.join(os.path.dirname(__file__), "outbound-bin", "lark-cli")


def _lark_option(args, name):
    value_found = None
    flags = iter(args)
    for arg in flags:
        if arg == "--":
            break
        flag, equals, value = arg.partition("=")
        if flag in _LARK_VALUE_FLAGS and not equals:
            value = next(flags, "")
        elif flag not in _LARK_VALUE_FLAGS and flag not in ("--json", "--dry-run", "--reply-in-thread"):
            # An unknown flag could consume what looks like an idempotency option.
            return None
        if flag == name:
            if value_found is not None or not value.strip() or (not equals and value.startswith("-")):
                return None
            value_found = value
    return value_found


def classify_lark_operation(argv):
    """Classify a lark-cli argument vector, including the executable."""
    args = argv[1:]
    command = tuple(args[:2])
    if not args or args[0] == "whoami" or command in _LARK_READS or tuple(args[:3]) in _LARK_READS:
        return "read"
    if len(args) >= 3 and args[0] == "api":
        method, path = args[1].upper(), args[2]
        if method == "POST" and path.split("?", 1)[0] == "/open-apis/search/v2/doc_wiki/search":
            return "read"
        data = _lark_option(args[3:], "--data") if method == "POST" else None
        payload = feishu_direct._cli_receipt(data)
        if isinstance(payload.get("uuid"), str) and not payload["uuid"].strip():
            payload.pop("uuid")
        return feishu_direct._http_operation(method, path, payload)
    if command in (("im", "+messages-send"), ("im", "+messages-reply")):
        if _lark_option(args[2:], "--idempotency-key"):
            return "keyed_write"
    return "unkeyed_write"


def find_real_lark_cli(path, *, shim=_LARK_SHIM):
    shim_path = os.path.realpath(shim)
    working_directory = os.getcwd()
    for directory in path.split(os.pathsep):
        candidate = os.path.join(working_directory, directory, "lark-cli")
        if os.path.isfile(candidate) and os.access(candidate, os.X_OK) and os.path.realpath(candidate) != shim_path:
            return candidate
    return ""


def lark_cli_main(argv):
    """PATH entry point for scheduled lark-brain jobs."""
    cli = os.environ.get("PIKA_REAL_LARK_CLI")
    if not cli or os.path.realpath(cli) == os.path.realpath(_LARK_SHIM):
        print("lark-cli: executable missing or resolves to the outbound shim", file=sys.stderr)
        return 126
    command = [cli, *argv]
    initial = os.environ.get("PIKA_LARK_INITIAL_ROUTE", "direct")
    timeout = int(os.environ.get("PIKA_LARK_ATTEMPT_TIMEOUT", "12"))
    try:
        result = run_with_dual_path(command, timeout=timeout, initial_route=initial, proxy_hosts=LARK_HOSTS)
    except feishu_direct.CliCircuitOpen as exc:
        print(f"lark-cli: {exc}", file=sys.stderr)
        return 75
    except (subprocess.TimeoutExpired, TimeoutError) as exc:
        sys.stdout.buffer.write(getattr(exc, "stdout", None) or b"")
        sys.stderr.buffer.write(getattr(exc, "stderr", None) or b"")
        print("lark-cli: outbound request timed out", file=sys.stderr)
        return 124
    except FileNotFoundError:
        print("lark-cli: executable not found", file=sys.stderr)
        return 126
    sys.stdout.buffer.write(result.stdout)
    sys.stderr.buffer.write(result.stderr)
    return result.returncode


if __name__ == "__main__":
    sys.exit(lark_cli_main(sys.argv[1:]))
