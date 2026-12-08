"""Opt-in Surge HTTP API node switching prior to upstream error retries."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
import errno
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import stat
import sys
import time
from typing import Any, Literal
import urllib.error
import urllib.parse

import surge_client

_CHECKOUT = Path(__file__).resolve().parents[1]
if str(_CHECKOUT) not in sys.path:
    sys.path.insert(0, str(_CHECKOUT))

from tools import pika_observability, private_config, state_files


DEFAULT_COOLDOWN_SECONDS: float = 180.0
DEFAULT_TIMEOUT_SECONDS: float = 3.0
STATE_FILENAME = "surge_switch_state.json"
LOCK_FILENAME = ".surge_switch.lock"

validate_loopback_url = surge_client.validate_loopback_url
load_api_key = surge_client.load_api_key
_NoRedirectHandler = surge_client._NoRedirectHandler
_build_direct_opener = surge_client.build_direct_opener

SurgeStatus = Literal["disabled", "switched", "cooldown", "no_candidates", "rejected", "skipped", "error"]


@dataclass(frozen=True)
class SurgeSwitchConfig:
    """Validated runtime settings for opt-in Surge node switching."""

    api_url: str
    ai_group: str
    fallback_nodes: tuple[str, ...]
    exclude_patterns: tuple[str, ...]
    cooldown_seconds: float


@dataclass(frozen=True)
class SurgeSwitchResult:
    """Structured outcome returned by maybe_switch_node()."""

    status: SurgeStatus
    reason: str
    switched: bool = False
    group: str = ""
    previous_policy: str = ""
    selected_policy: str = ""
    cooldown_remaining: float = 0.0
    status_code: int | None = None
    error_type: str = ""


def _split_csv(raw: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in raw.split(",") if item.strip())


def _parse_cooldown(raw: str) -> float:
    text = raw.strip()
    if not text:
        return DEFAULT_COOLDOWN_SECONDS
    try:
        value = float(text)
    except ValueError:
        return DEFAULT_COOLDOWN_SECONDS
    return value if math.isfinite(value) and value >= 0.0 else DEFAULT_COOLDOWN_SECONDS


def mask_policy_id(value: str) -> str:
    """Return a short non-reversible identifier for telemetry logs."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:8] if value else "none"


def select_next_candidate(
    pool: Sequence[str],
    current: str,
    *,
    exclude_patterns: Sequence[str] = (),
    last_to: str = "",
    last_index: int | None = None,
) -> tuple[str, int] | None:
    """Pick the next distinct candidate policy in round-robin order."""
    lowered_excludes = tuple(pat.lower() for pat in exclude_patterns if pat)
    filtered: list[str] = []
    seen: set[str] = set()
    for raw in pool:
        name = raw.strip()
        if not name or name in seen or any(pat in name.lower() for pat in lowered_excludes):
            continue
        seen.add(name)
        filtered.append(name)
    if not filtered:
        return None
    if current in filtered:
        start_idx = (filtered.index(current) + 1) % len(filtered)
    elif last_to and last_to in filtered:
        start_idx = (filtered.index(last_to) + 1) % len(filtered)
    elif isinstance(last_index, int) and last_index >= 0:
        start_idx = (last_index + 1) % len(filtered)
    else:
        start_idx = 0
    for offset in range(len(filtered)):
        idx = (start_idx + offset) % len(filtered)
        candidate = filtered[idx]
        if candidate != current:
            return candidate, idx
    return None


@contextmanager
def _state_lock(state_dir: Path, *, deadline: float) -> Iterator[None]:
    state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(state_dir / LOCK_FILENAME, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    locked = False
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, "expected regular lock file")
        state_files.tighten_fd(fd, 0o600)
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                break
            except BlockingIOError as err:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Surge state lock busy") from err
                time.sleep(min(0.01, remaining))
        yield
    finally:
        try:
            if locked:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _load_state(state_path: Path) -> dict[str, Any]:
    fd = -1
    try:
        fd = os.open(state_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            return {}
        with os.fdopen(fd, "r", encoding="utf-8") as stream:
            fd = -1
            loaded = json.load(stream)
    except (OSError, ValueError, UnicodeDecodeError):
        return {}
    finally:
        if fd >= 0:
            os.close(fd)
    return loaded if isinstance(loaded, dict) else {}


def _record_outcome(
    state_dir: Path,
    service: str,
    ticket: str | None,
    result: SurgeSwitchResult,
    *,
    level: str = "INFO",
    duration_ms: float | None = None,
    count: int | None = None,
    diagnostic: str | None = None,
) -> SurgeSwitchResult:
    inputs: dict[str, Any] = {"reason": result.reason}
    if diagnostic:
        inputs["diagnostic"] = diagnostic
    if count is not None:
        inputs["count"] = count
    if result.status_code is not None:
        inputs["status_code"] = result.status_code
    if result.error_type:
        inputs["error_type"] = result.error_type
    try:
        pika_observability.Observability(service, private_dir=state_dir).emit(
            "surge.node_switch",
            level=level,
            outcome=result.status,
            ticket=ticket,
            duration_ms=duration_ms,
            inputs=inputs,
        )
    except (OSError, ValueError):
        pass
    return result


def _perform_switch(
    config: SurgeSwitchConfig,
    *,
    api_key: str,
    reason: str,
    resolved_dir: Path,
    service: str,
    ticket: str | None,
    read_now: Callable[[], float],
    started: float,
    deadline: float,
    http_opener: Any,
) -> SurgeSwitchResult:
    group = config.ai_group
    with _state_lock(resolved_dir, deadline=deadline):
        check_time = read_now()
        state_path = resolved_dir / STATE_FILENAME
        state = _load_state(state_path)
        raw_entry = state.get(group)
        entry: dict[str, Any] = raw_entry if isinstance(raw_entry, dict) else {}
        last_at = entry.get("last_switched_at")
        if isinstance(last_at, (int, float)) and not isinstance(last_at, bool) and math.isfinite(last_at):
            elapsed = check_time - float(last_at)
            if elapsed < config.cooldown_seconds:
                remaining = max(0.0, config.cooldown_seconds - max(0.0, elapsed))
                res = SurgeSwitchResult(
                    status="cooldown",
                    reason="cooldown_active",
                    group=group,
                    cooldown_remaining=remaining,
                )
                return _record_outcome(resolved_dir, service, ticket, res)

        query = urllib.parse.urlencode({"group_name": group})
        select_url = f"{config.api_url}/v1/policy_groups/select?{query}"
        current_payload = surge_client.request_json(http_opener, "GET", select_url, api_key=api_key, deadline=deadline)
        current_policy = current_payload.get("policy") or current_payload.get("selected") or ""
        if not isinstance(current_policy, str) or not current_policy.strip():
            raise ValueError("Surge select response missing current policy")
        current_policy = current_policy.strip()

        if config.fallback_nodes:
            pool = list(config.fallback_nodes)
        else:
            groups_url = f"{config.api_url}/v1/policy_groups"
            groups_payload = surge_client.request_json(
                http_opener, "GET", groups_url, api_key=api_key, deadline=deadline
            )
            pool = surge_client.extract_group_policies(groups_payload, group)

        raw_last_to = entry.get("last_to")
        raw_last_idx = entry.get("last_index")
        choice = select_next_candidate(
            pool,
            current_policy,
            exclude_patterns=config.exclude_patterns,
            last_to=raw_last_to if isinstance(raw_last_to, str) else "",
            last_index=(raw_last_idx if isinstance(raw_last_idx, int) and not isinstance(raw_last_idx, bool) else None),
        )
        duration_ms = (time.monotonic() - started) * 1000
        if choice is None:
            res = SurgeSwitchResult(
                status="no_candidates", reason="no_other_candidates", group=group, previous_policy=current_policy
            )
            return _record_outcome(resolved_dir, service, ticket, res, duration_ms=duration_ms, count=len(pool))

        candidate, idx = choice
        surge_client.request_json(
            http_opener,
            "POST",
            f"{config.api_url}/v1/policy_groups/select",
            api_key=api_key,
            deadline=deadline,
            payload={"group_name": group, "policy": candidate},
        )
        switched_at = read_now()
        raw_count = entry.get("switch_count")
        count = raw_count if isinstance(raw_count, int) and not isinstance(raw_count, bool) else 0
        state[group] = {
            "last_switched_at": switched_at,
            "last_from": current_policy,
            "last_to": candidate,
            "last_index": idx,
            "switch_count": count + 1,
            "reason": reason,
        }
        state_files.atomic_write_json(state_path, state, mode=0o600)
        diag = f"g:{mask_policy_id(group)}:{mask_policy_id(current_policy)}_to_{mask_policy_id(candidate)}"
        res = SurgeSwitchResult(
            status="switched",
            reason=reason,
            switched=True,
            group=group,
            previous_policy=current_policy,
            selected_policy=candidate,
        )
        return _record_outcome(
            resolved_dir,
            service,
            ticket,
            res,
            duration_ms=(time.monotonic() - started) * 1000,
            count=len(pool),
            diagnostic=diag,
        )


def maybe_switch_node(
    *,
    reason: str = "network_error",
    state_dir: Path | str | None = None,
    service: str = "bridge-progress",
    ticket: str | None = None,
    now: float | None = None,
    clock: Callable[[], float] | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    env: Mapping[str, str] | None = None,
    opener: Any = None,
) -> SurgeSwitchResult:
    """Best-effort opt-in Surge node switch before retrying an upstream failure."""
    source = os.environ if env is None else env
    raw_url = source.get("PIKA_SURGE_API_URL", "").strip()
    group = source.get("PIKA_SURGE_AI_GROUP", "").strip()
    if not raw_url or not group:
        return SurgeSwitchResult(status="disabled", reason="unconfigured")

    resolved_dir = Path(state_dir) if state_dir is not None else private_config.HOME / ".pika-feishu"
    started = time.monotonic()
    try:
        config = SurgeSwitchConfig(
            api_url=validate_loopback_url(raw_url),
            ai_group=group,
            fallback_nodes=_split_csv(source.get("PIKA_SURGE_FALLBACK_NODES", "")),
            exclude_patterns=_split_csv(source.get("PIKA_SURGE_EXCLUDE_PATTERNS", "")),
            cooldown_seconds=_parse_cooldown(source.get("PIKA_SURGE_SWITCH_COOLDOWN_SECONDS", "")),
        )
    except ValueError:
        res = SurgeSwitchResult(status="rejected", reason="non_loopback_url", group=group)
        return _record_outcome(resolved_dir, service, ticket, res, level="WARNING")

    api_key, key_err = load_api_key(source)
    if key_err:
        res = SurgeSwitchResult(status=surge_client.key_error_status(key_err), reason=key_err, group=group)
        return _record_outcome(resolved_dir, service, ticket, res, level="WARNING")

    read_now: Callable[[], float] = (
        (lambda: float(now)) if now is not None else (clock if clock is not None else time.time)
    )
    http_opener = _build_direct_opener() if opener is None else opener
    deadline = started + max(0.1, float(timeout))
    try:
        return _perform_switch(
            config,
            api_key=api_key,
            reason=reason,
            resolved_dir=resolved_dir,
            service=service,
            ticket=ticket,
            read_now=read_now,
            started=started,
            deadline=deadline,
            http_opener=http_opener,
        )
    except urllib.error.HTTPError as exc:
        code = exc.code
        exc.close()
        res = SurgeSwitchResult(
            status="error", reason=f"http_{code}", group=group, status_code=code, error_type="HTTPError"
        )
        return _record_outcome(
            resolved_dir, service, ticket, res, level="WARNING", duration_ms=(time.monotonic() - started) * 1000
        )
    except surge_client.HTTP_CLIENT_ERRORS as exc:
        err_reason = "timeout" if surge_client.is_timeout_error(exc) else "request_failed"
        res = SurgeSwitchResult(status="error", reason=err_reason, group=group, error_type=type(exc).__name__)
        return _record_outcome(
            resolved_dir, service, ticket, res, level="WARNING", duration_ms=(time.monotonic() - started) * 1000
        )
