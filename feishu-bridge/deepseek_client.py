"""Shared DeepSeek Flash client: Magpie-first with caller attribution and direct-fallback usage logging."""

from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import sys
import threading
import time
import urllib.request

from bridge_settings import PRIVATE

_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)
from tools import state_files

MAGPIE_URL = "http://127.0.0.1:3425/v1/chat/completions"
MAGPIE_MODEL = "deepseek/deepseek-flash"
DIRECT_URL = "https://api.deepseek.com/chat/completions"
DIRECT_MODEL = "deepseek-flash"
DIRECT_PROXY = "http://127.0.0.1:6152"
DEFAULT_CALLER_PREFIX = "pika-feishu"

# Official DeepSeek V4.1-Flash pricing fallback (USD per 1M tokens), aligned with Magpie.
_DIRECT_PRICE_INPUT_PER_M = 0.15
_DIRECT_PRICE_CACHE_HIT_PER_M = 0.003
_DIRECT_PRICE_OUTPUT_PER_M = 0.60

_ORIG_BUILD_OPENER = urllib.request.build_opener
_OPENERS = threading.local()
_CALLER_KEY_CACHE: tuple[float, str] | None = None
_CALLER_KEY_TTL_SEC = 60.0


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def _default_usage_log_path() -> Path:
    override = os.environ.get("PIKA_DEEPSEEK_USAGE_LOG")
    if override:
        return Path(override)
    config_dir = os.environ.get("LARKSUITE_CLI_CONFIG_DIR")
    if config_dir:
        return Path(config_dir) / "deepseek_direct_usage.jsonl"
    return PRIVATE / "deepseek_direct_usage.jsonl"


def resolve_magpie_caller_key(*, caller_keys_path: Path | None = None) -> str:
    """Resolve Pika's dedicated Magpie caller key, falling back to MAGPIE_API_KEY or 'magpie'."""
    explicit = os.environ.get("PIKA_MAGPIE_CALLER_KEY")
    if explicit:
        return explicit

    global _CALLER_KEY_CACHE
    now = time.monotonic()
    if caller_keys_path is None and _CALLER_KEY_CACHE is not None:
        cached_at, cached_val = _CALLER_KEY_CACHE
        if now - cached_at < _CALLER_KEY_TTL_SEC:
            return cached_val

    path = caller_keys_path or (Path.home() / ".config/magpie/caller-keys.json")
    found = ""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        entries = raw if isinstance(raw, list) else raw.get("keys", []) if isinstance(raw, dict) else []
        for preferred in ("pika-feishu", "pika"):
            for item in entries:
                if isinstance(item, dict) and str(item.get("name") or "").strip().lower() == preferred:
                    secret = item.get("secret") or item.get("key") or ""
                    if isinstance(secret, str) and secret.strip():
                        found = secret.strip()
                        break
            if found:
                break
        if not found:
            for item in entries:
                if isinstance(item, dict) and str(item.get("name") or "").strip().lower().startswith("pika"):
                    secret = item.get("secret") or item.get("key") or ""
                    if isinstance(secret, str) and secret.strip():
                        found = secret.strip()
                        break
    except (OSError, ValueError, TypeError, AttributeError):
        found = ""

    resolved = found or os.environ.get("MAGPIE_API_KEY") or "magpie"
    if caller_keys_path is None:
        _CALLER_KEY_CACHE = (now, resolved)
    return resolved


def estimate_direct_cost_usd(input_tokens: int, cache_read_tokens: int, output_tokens: int) -> float:
    uncached_input = max(0, int(input_tokens) - int(cache_read_tokens))
    return (
        uncached_input * _DIRECT_PRICE_INPUT_PER_M
        + max(0, int(cache_read_tokens)) * _DIRECT_PRICE_CACHE_HIT_PER_M
        + max(0, int(output_tokens)) * _DIRECT_PRICE_OUTPUT_PER_M
    ) / 1_000_000.0


def record_direct_usage(
    receipt: dict,
    *,
    caller: str,
    model: str = DIRECT_MODEL,
    latency_ms: int = 0,
    usage_log_path: Path | None = None,
) -> None:
    """Append a direct-fallback DeepSeek API call usage record to local JSONL."""
    usage = receipt.get("usage") if isinstance(receipt, dict) else None
    if not isinstance(usage, dict):
        usage = {}
    prompt_tokens = int(usage.get("prompt_tokens") or 0)
    cache_read = int(usage.get("prompt_cache_hit_tokens") or 0)
    if not cache_read and isinstance(usage.get("prompt_tokens_details"), dict):
        cache_read = int(usage["prompt_tokens_details"].get("cached_tokens") or 0)
    output_tokens = int(usage.get("completion_tokens") or 0)
    response_id = receipt.get("id") if isinstance(receipt, dict) else None
    if prompt_tokens == 0 and cache_read == 0 and output_tokens == 0 and not response_id:
        return
    entry = {
        "t": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "source": "pika_direct_fallback",
        "caller": f"{DEFAULT_CALLER_PREFIX}/{caller}",
        "model": str(receipt.get("model") or model) if isinstance(receipt, dict) else model,
        "response_id": receipt.get("id") if isinstance(receipt, dict) else None,
        "in": max(0, prompt_tokens - cache_read),
        "cache_read": max(0, cache_read),
        "out": max(0, output_tokens),
        "cost": round(estimate_direct_cost_usd(prompt_tokens, cache_read, output_tokens), 8),
        "priced": True,
        "ms": int(latency_ms),
    }
    target = usage_log_path or _default_usage_log_path()
    try:
        target.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        with state_files.open_private_append(target, encoding="utf-8") as fh:
            fcntl.flock(fh, fcntl.LOCK_EX)
            fh.write(json.dumps(entry, ensure_ascii=False) + "\n")
            fh.flush()
            os.fsync(fh.fileno())
            # Closing releases the inode lock, including on a failed flush.
    except (OSError, ValueError):
        pass


def _resolve_direct_credential(credential_fn=None) -> str:
    if credential_fn is not None:
        return credential_fn()
    key = os.environ.get("DEEPSEEK_API_KEY")
    if key:
        return key
    env_path = Path.home() / ".hermes/.env"
    if env_path.exists():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            name, sep, value = line.partition("=")
            if name.strip() == "DEEPSEEK_API_KEY" and sep:
                return value.strip().strip("\"'")
    return ""


def _http_opener(url, proxies):
    build_opener = urllib.request.build_opener
    if build_opener is not _ORIG_BUILD_OPENER:
        return build_opener(urllib.request.ProxyHandler(proxies), NoRedirect())
    key = (url, tuple(sorted(proxies.items())))
    cache = getattr(_OPENERS, "cache", None)
    if cache is None:
        cache = _OPENERS.cache = {}
    if key not in cache:
        if len(cache) >= 8:
            del cache[next(iter(cache))]
        cache[key] = build_opener(urllib.request.ProxyHandler(proxies), NoRedirect())
    return cache[key]


def _post_json(
    url: str, body: dict, headers: dict[str, str], proxies: dict[str, str], timeout: float
) -> tuple[dict, int]:
    request = urllib.request.Request(
        url,
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers=headers,
    )
    opener = _http_opener(url, proxies)
    with opener.open(request, timeout=timeout) as response:
        status = getattr(response, "status", 200)
        return json.load(response), status


def chat_completion(
    payload: dict,
    *,
    caller: str,
    timeout: float = 4.0,
    magpie_budget: float | None = None,
    fallback_direct: bool = True,
    credential_fn=None,
    usage_log_path: Path | None = None,
) -> tuple[dict, str, int]:
    """Call DeepSeek Flash via local Magpie first, with optional direct-API fallback.

    Returns ``(receipt_dict, route, http_status)`` where ``route`` is
    ``"magpie"`` or ``"direct"``.
    """
    caller_tag = f"{DEFAULT_CALLER_PREFIX}/{caller}"
    deadline = time.monotonic() + max(0.1, float(timeout))
    magpie_timeout = (
        min(float(timeout), float(magpie_budget))
        if magpie_budget is not None
        else (min(float(timeout), 1.5) if fallback_direct else float(timeout))
    )
    magpie_headers = {
        "Authorization": "Bearer " + resolve_magpie_caller_key(),
        "Content-Type": "application/json",
        "User-Agent": caller_tag,
        "X-Pika-Caller": caller_tag,
    }
    magpie_body = dict(payload, model=MAGPIE_MODEL)
    try:
        receipt, status = _post_json(MAGPIE_URL, magpie_body, magpie_headers, {}, magpie_timeout)
        return receipt, "magpie", status
    except (OSError, ValueError, KeyError, IndexError, TypeError):
        if not fallback_direct:
            raise

    key = _resolve_direct_credential(credential_fn)
    if not key:
        raise ValueError("Missing configured DeepSeek key")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("DeepSeek fallback timeout exhausted")

    direct_headers = {
        "Authorization": "Bearer " + key,
        "Content-Type": "application/json",
        "User-Agent": caller_tag,
    }
    direct_body = dict(payload, model=DIRECT_MODEL)
    t0 = time.monotonic()
    receipt, status = _post_json(DIRECT_URL, direct_body, direct_headers, {"https": DIRECT_PROXY}, remaining)
    latency_ms = int((time.monotonic() - t0) * 1000)
    record_direct_usage(
        receipt, caller=caller, model=DIRECT_MODEL, latency_ms=latency_ms, usage_log_path=usage_log_path
    )
    return receipt, "direct", status
