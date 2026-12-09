"""Debounce policy and diagnostic logging for transient remote_nodes flaps."""

import logging
import math
import os


def _env_int(name, default, *, minimum=1):
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        return max(minimum, int(raw))
    except ValueError:
        return default


def _env_float(name, default, *, minimum=0.0):
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return max(minimum, value) if math.isfinite(value) else default


REMOTE_NODE_DEBOUNCE_STREAK = _env_int("PIKA_REMOTE_NODE_DEBOUNCE_STREAK", 4, minimum=1)
REMOTE_NODE_DEBOUNCE_SECONDS = _env_float("PIKA_REMOTE_NODE_DEBOUNCE_SECONDS", 600.0, minimum=0.0)
LOG = logging.getLogger("health_watchdog")


def is_remote_node_transient(check_name, signature, is_transient_probe_fn):
    """Return True when a remote_nodes signature represents a transient connectivity flap."""
    return (
        check_name == "remote_nodes"
        and isinstance(signature, str)
        and (signature.startswith(("unknown:", "unreachable:")) or is_transient_probe_fn(signature))
    )


def policy_for(check_name, signature, *, default_streak, is_transient_fn, is_transient_probe_fn):
    """Return (required_streak, min_duration_seconds) for a health issue."""
    if is_remote_node_transient(check_name, signature, is_transient_probe_fn):
        return REMOTE_NODE_DEBOUNCE_STREAK, REMOTE_NODE_DEBOUNCE_SECONDS
    if is_transient_fn(check_name, signature):
        return default_streak, 0.0
    return 1, 0.0


def should_suppress(streak, first_seen, now, required_streak, min_duration):
    """Return (suppressed, elapsed_seconds) for the current observation."""
    elapsed = max(0.0, float(now) - float(first_seen))
    return (streak < required_streak or elapsed < min_duration), elapsed


def format_suppressed_message(signature, streak, required_streak, elapsed, min_duration):
    return (
        f"remote_nodes transient blip suppressed ({signature}): "
        f"streak={streak}/{required_streak}, elapsed={elapsed:.0f}s/{min_duration:.0f}s"
    )


def log_suppressed(signature, streak, required_streak, elapsed, min_duration):
    """Emit an INFO diagnostic record for a suppressed transient remote_nodes blip."""
    LOG.info(format_suppressed_message(signature, streak, required_streak, elapsed, min_duration))


def evaluate_health_record(
    records,
    signature,
    now,
    check_name,
    *,
    default_streak,
    is_transient_fn,
    is_transient_probe_fn,
    diag_fn=None,
):
    """Update a sentinel health record and return (record, suppressed)."""
    record = records.get(signature, {"generation": 0, "last_sent": None, "active": False, "streak": 0})
    if not record["active"]:
        record = {
            **record,
            "active": True,
            "announced": False,
            "generation": record["generation"] + 1,
            "streak": 1,
            "first_seen": now,
        }
    else:
        first_seen = now if record.get("first_seen") is None else record["first_seen"]
        record = {**record, "streak": record.get("streak", 1) + 1, "first_seen": first_seen}
    records[signature] = record
    req_streak, min_dur = policy_for(
        check_name,
        signature,
        default_streak=default_streak,
        is_transient_fn=is_transient_fn,
        is_transient_probe_fn=is_transient_probe_fn,
    )
    suppressed, elapsed = should_suppress(record["streak"], record["first_seen"], now, req_streak, min_dur)
    if suppressed and diag_fn is not None and is_remote_node_transient(check_name, signature, is_transient_probe_fn):
        diag_fn(
            "health.remote_nodes_debounced",
            format_suppressed_message(signature, record["streak"], req_streak, elapsed, min_dur),
            error_type=signature,
            count=record["streak"],
            level="INFO",
            outcome="debounced",
        )
    return record, suppressed
