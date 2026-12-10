"""Adaptive backoff for non-critical quiet_update progress card patches."""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import subprocess
import threading
import time

import delivery_retry
import progress_events


QUIET_BACKOFF_BASE_SECONDS = 10.0
QUIET_BACKOFF_CAP_SECONDS = 120.0
QUIET_BACKOFF_MAX_LEVEL = 5
_MAX_STATES = 64

_LOCK = threading.Lock()
_STATES: OrderedDict[str, _BackoffState] = OrderedDict()


@dataclass
class _BackoffState:
    level: int = 0
    blocked_until: float = 0.0
    last_reason: str | None = None
    last_skipped: bool = False


def _bridge_key(bridge) -> str:
    return str(getattr(bridge, "PRIVATE", ""))


def _get_or_create_locked(key: str) -> _BackoffState:
    state = _STATES.get(key)
    if state is None:
        state = _BackoffState()
        _STATES[key] = state
    else:
        _STATES.move_to_end(key)
    while len(_STATES) > _MAX_STATES:
        _STATES.popitem(last=False)
    return state


def is_circuit_open_error(bridge, exc: BaseException) -> bool:
    """Return True when exc represents an open Feishu circuit breaker."""
    circuit_types: list[type[BaseException]] = []
    feishu_direct = getattr(bridge, "feishu_direct", None)
    if feishu_direct is not None:
        for attr in ("CircuitOpen", "CliCircuitOpen"):
            cls = getattr(feishu_direct, attr, None)
            if isinstance(cls, type):
                circuit_types.append(cls)
    progress_mod = getattr(bridge, "progress", None)
    if progress_mod is not None:
        cls = getattr(progress_mod, "CircuitOpen", None)
        if isinstance(cls, type):
            circuit_types.append(cls)
    if circuit_types and isinstance(exc, tuple(circuit_types)):
        return True
    diag = getattr(exc, "diagnostic", None)
    return isinstance(diag, str) and "circuit_open" in diag.lower()


def _breaker_is_open(breaker) -> bool:
    if breaker is None:
        return False
    lock = getattr(breaker, "lock", None)
    if lock is not None:
        with lock:
            return _breaker_state_open(breaker)
    return _breaker_state_open(breaker)


def _breaker_state_open(breaker) -> bool:
    open_until = getattr(breaker, "open_until", 0.0)
    inflight = getattr(breaker, "inflight", 0)
    if open_until:
        clock = getattr(breaker, "clock", time.monotonic)
        return bool(clock() < open_until or inflight)
    failures = getattr(breaker, "failures", 0)
    return bool(failures + inflight >= 3)


def is_circuit_open(bridge) -> bool:
    """Return True when the Feishu card-patch circuit breaker is currently open."""
    progress_mod = getattr(bridge, "progress", None)
    client = None
    if progress_mod is not None and hasattr(progress_mod, "_resolve_direct_client"):
        try:
            client = progress_mod._resolve_direct_client(None)
        except Exception:
            client = None
    if client is not None:
        probe = getattr(client, "is_circuit_open", None)
        if callable(probe) and probe() is True:
            return True
        circuits = getattr(client, "_circuits", None)
        if isinstance(circuits, dict):
            if any(_breaker_is_open(circuits.get(name)) for name in ("rest", "auth")):
                return True
    feishu_direct = getattr(bridge, "feishu_direct", None)
    if feishu_direct is None:
        return False
    cli_circuits = getattr(feishu_direct, "_CLI_CIRCUITS", None)
    cli_lock = getattr(feishu_direct, "_CLI_CIRCUITS_LOCK", None)
    if not isinstance(cli_circuits, dict):
        return False
    env = bridge.environment() if callable(getattr(bridge, "environment", None)) else None
    config_dir = env.get("LARKSUITE_CLI_CONFIG_DIR") if isinstance(env, dict) else None
    domain = getattr(feishu_direct, "DEFAULT_DOMAIN", None)
    if cli_lock is not None:
        with cli_lock:
            breakers = (
                [cli_circuits.get((domain, config_dir))] if isinstance(env, dict) else list(cli_circuits.values())
            )
    else:
        breakers = [cli_circuits.get((domain, config_dir))] if isinstance(env, dict) else list(cli_circuits.values())
    return any(_breaker_is_open(breaker) for breaker in breakers)


def should_skip_quiet_update(bridge, *, now: float | None = None) -> bool:
    """Return True when routine quiet_update patching should be skipped due to backoff or open circuit."""
    current = time.monotonic() if now is None else now
    circuit_open = is_circuit_open(bridge)
    key = _bridge_key(bridge)
    with _LOCK:
        state = _STATES.get(key)
        if circuit_open:
            state = _get_or_create_locked(key)
            state.last_skipped = True
            return True
        if state is not None and state.blocked_until > current:
            state.last_skipped = True
            return True
        if state is not None:
            state.last_skipped = False
        return False


def consume_skipped(bridge) -> bool:
    """Consume and return whether the latest quiet_update tick was skipped/suppressed."""
    key = _bridge_key(bridge)
    with _LOCK:
        state = _STATES.get(key)
        if state is None or not state.last_skipped:
            return False
        state.last_skipped = False
        return True


def record_pressure(bridge, *, reason: str, now: float | None = None) -> float:
    """Increase quiet_update backoff exponentially after latency/error pressure."""
    current = time.monotonic() if now is None else now
    key = _bridge_key(bridge)
    with _LOCK:
        state = _get_or_create_locked(key)
        state.level = min(QUIET_BACKOFF_MAX_LEVEL, state.level + 1)
        delay = min(QUIET_BACKOFF_CAP_SECONDS, QUIET_BACKOFF_BASE_SECONDS * (2 ** (state.level - 1)))
        state.blocked_until = max(state.blocked_until, current + delay)
        state.last_reason = reason
        if reason == "circuit_open":
            state.last_skipped = True
        return delay


def record_success(bridge) -> None:
    """Reset quiet_update backoff cleanly after a healthy patch response."""
    key = _bridge_key(bridge)
    with _LOCK:
        state = _STATES.get(key)
        if state is not None:
            state.level = 0
            state.blocked_until = 0.0
            state.last_reason = None
            state.last_skipped = False


def current_state(bridge) -> tuple[int, float, str | None]:
    """Return (level, blocked_until, last_reason) for diagnostics and tests."""
    key = _bridge_key(bridge)
    with _LOCK:
        state = _STATES.get(key)
        if state is None:
            return (0, 0.0, None)
        return (state.level, state.blocked_until, state.last_reason)


def reset(bridge=None) -> None:
    """Clear backoff state for one bridge or all bridges."""
    with _LOCK:
        if bridge is None:
            _STATES.clear()
        else:
            _STATES.pop(_bridge_key(bridge), None)


def record_patch_outcome(bridge, *, duration_ms: float | None = None, exc: BaseException | None = None) -> bool:
    """Update backoff state from a quiet/translation patch outcome; return True if CircuitOpen was suppressed."""
    if exc is not None:
        if delivery_retry.is_timeout_error(bridge, exc):
            record_pressure(bridge, reason="timeout_patch")
            return False
        if is_circuit_open_error(bridge, exc):
            record_pressure(bridge, reason="circuit_open")
            return True
        return False
    if duration_ms is not None and duration_ms >= progress_events.SLOW_PATCH_THRESHOLD_MS:
        record_pressure(bridge, reason="slow_patch")
    else:
        record_success(bridge)
    return False


def patch_translation_card(
    bridge,
    mid: str,
    stage: str,
    *,
    ticket: str,
    finished: bool,
    header_template: str | None,
    state: str | None,
    displayed: dict,
    context: dict,
    locked: bool,
) -> bool:
    """Patch a card for refresh_progress_translation; track backoff for live cards."""
    patch_started = time.monotonic()
    try:
        bridge.verify_identity()
        bridge.progress.patch_card(
            mid,
            stage,
            bridge.lark,
            bridge.environment(),
            ticket=ticket,
            finished=finished,
            header_template=header_template,
            state=state,
            **displayed,
            **context,
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        if not finished and record_patch_outcome(bridge, exc=exc):
            return False
        if locked:
            raise
        return False
    if not finished:
        record_patch_outcome(bridge, duration_ms=(time.monotonic() - patch_started) * 1000)
    return True


def patch_quiet_card(
    bridge,
    activity,
    ticket: str,
    *,
    card: str,
    display_stage: str,
    stage: str,
    live: dict,
    rebound: bool,
    displayed: dict,
    context: dict,
    recovery_stages: tuple[str, ...],
) -> bool:
    """Patch a live progress card for quiet_update and update backoff state from the outcome."""
    patch_started = time.monotonic()
    retried = False
    try:
        res = bridge.progress.patch_card(
            card, display_stage, bridge.lark, bridge.environment(), ticket=ticket, **displayed, **context
        )
        retried = isinstance(res, dict) and bool(res.get("retried"))
    except BaseException as exc:
        if delivery_retry.is_timeout_error(bridge, exc):
            meta = bridge.feishu_direct.last_operation_meta() if hasattr(bridge, "feishu_direct") else {}
            progress_events.record_quiet_update(
                bridge,
                activity,
                ticket,
                mid=card,
                stage=stage,
                live=live,
                rebound=rebound,
                duration_ms=(time.monotonic() - patch_started) * 1000,
                recovery_stages=recovery_stages,
                retried=bool(meta.get("retried")),
                timed_out=True,
            )
            record_pressure(bridge, reason="timeout_patch")
        elif is_circuit_open_error(bridge, exc):
            record_pressure(bridge, reason="circuit_open")
            return False
        raise
    duration_ms = (time.monotonic() - patch_started) * 1000
    progress_events.record_quiet_update(
        bridge,
        activity,
        ticket,
        mid=card,
        stage=stage,
        live=live,
        rebound=rebound,
        duration_ms=duration_ms,
        recovery_stages=recovery_stages,
        retried=retried,
    )
    if duration_ms >= progress_events.SLOW_PATCH_THRESHOLD_MS:
        record_pressure(bridge, reason="slow_patch")
    else:
        record_success(bridge)
    return True
