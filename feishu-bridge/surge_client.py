"""Loopback HTTP client, URL validation, and key loading for Surge switching."""

from __future__ import annotations

from collections.abc import Mapping
import http.client
import ipaddress
import json
import os
from pathlib import Path
import socket
import stat
import time
from typing import Any, Literal
import urllib.error
import urllib.parse
import urllib.request


_MAX_KEY_FILE_BYTES = 4096
_MAX_RESPONSE_BYTES = 262_144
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


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(
        self, req: urllib.request.Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> urllib.request.Request | None:
        raise ValueError("Surge API redirects are not allowed")


def build_direct_opener() -> Any:
    """Return a urllib opener that bypasses environment proxies and blocks redirects."""
    return urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())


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
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Surge API timeout exceeded")
    headers = {"X-Key": api_key, "Accept": "application/json"}
    data: bytes | None = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with opener.open(request, timeout=remaining) as response:
        status = getattr(response, "status", None)
        if status is None and hasattr(response, "getcode"):
            status = response.getcode()
        if isinstance(status, int) and not 200 <= status < 300:
            raise urllib.error.HTTPError(url, status, "unexpected Surge status", response.headers, None)
        raw = response.read(_MAX_RESPONSE_BYTES + 1)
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
