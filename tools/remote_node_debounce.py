"""Debounce policy, node-identity state tracking, and diagnostic logging for remote_nodes."""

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
_NODE_FAILURE_PREFIXES = ("unknown", "unreachable", "node")


def node_name(check_name, signature):
    """Extract normalized node identity for remote_nodes node-level signatures."""
    if check_name != "remote_nodes" or not isinstance(signature, str):
        return None
    prefix, sep, rest = signature.partition(":")
    if sep and prefix in _NODE_FAILURE_PREFIXES and rest:
        return rest.casefold()
    return None


def state_key(check_name, signature):
    """Map node-level remote_nodes failures to a single per-node tracking key."""
    node = node_name(check_name, signature)
    return f"node:{node}" if node is not None else signature


def group_active_issues(check_name, issues):
    """Map active issues to canonical debounce state keys, preferring unreachable over unknown."""
    if check_name != "remote_nodes":
        return {issue.signature: issue for issue in issues}
    grouped = {}
    for issue in issues:
        key = state_key(check_name, issue.signature)
        existing = grouped.get(key)
        if existing is None or (
            isinstance(issue.signature, str)
            and issue.signature.startswith("unreachable:")
            and not (isinstance(existing.signature, str) and existing.signature.startswith("unreachable:"))
        ):
            grouped[key] = issue
    return grouped


def is_remote_node_transient(check_name, signature, is_transient_probe_fn):
    """Return True when a remote_nodes signature represents a transient connectivity flap."""
    return (
        check_name == "remote_nodes"
        and isinstance(signature, str)
        and (signature.startswith(("unknown:", "unreachable:", "node:")) or is_transient_probe_fn(signature))
    )


def failure_category(signature):
    """Return a non-identifying failure category for operational diagnostics."""
    if not isinstance(signature, str) or not signature:
        return "unknown"
    prefix, sep, _ = signature.partition(":")
    if sep and prefix in ("unreachable", "unknown"):
        return prefix
    if prefix == "probe":
        code = signature.rsplit(":", 1)[-1]
        return f"probe:{code}" if code and code != "probe" else "probe"
    if sep and prefix == "node":
        return "node"
    return "other"


def policy_for(check_name, signature, *, default_streak, is_transient_fn, is_transient_probe_fn):
    """Return (required_streak, min_duration_seconds) for a health issue."""
    if is_remote_node_transient(check_name, signature, is_transient_probe_fn):
        return REMOTE_NODE_DEBOUNCE_STREAK, REMOTE_NODE_DEBOUNCE_SECONDS
    if is_transient_fn(check_name, signature):
        return default_streak, 0.0
    return 1, 0.0


def advance_confirmed_seconds(confirmed_seconds, last_confirmed_at, now):
    """Advance confirmed outage duration only from the last confirmed observation timestamp."""
    base = max(0.0, float(confirmed_seconds or 0.0))
    if last_confirmed_at is None:
        return base
    return base + max(0.0, float(now) - float(last_confirmed_at))


def should_suppress(streak, first_seen, now, required_streak, min_duration, *, confirmed_seconds=None):
    """Return (suppressed, elapsed_seconds) for the current observation."""
    if confirmed_seconds is not None:
        elapsed = max(0.0, float(confirmed_seconds))
    else:
        elapsed = max(0.0, float(now) - float(first_seen))
    return (streak < required_streak or elapsed < min_duration), elapsed


def format_suppressed_message(signature, streak, required_streak, elapsed, min_duration):
    category = failure_category(signature)
    return (
        f"remote_nodes transient blip suppressed ({category}): "
        f"streak={streak}/{required_streak}, elapsed={elapsed:.0f}s/{min_duration:.0f}s"
    )


def log_suppressed(signature, streak, required_streak, elapsed, min_duration):
    """Emit an INFO diagnostic record for a suppressed transient remote_nodes blip."""
    LOG.info(format_suppressed_message(signature, streak, required_streak, elapsed, min_duration))


def reachable_nodes(check_name, result):
    """Return normalized node names confirmed reachable in a remote_nodes check result."""
    if check_name != "remote_nodes":
        return set()
    details = getattr(result, "details", None)
    nodes = details.get("nodes") if isinstance(details, dict) else None
    if not isinstance(nodes, dict):
        return set()
    return {k.casefold() for k, v in nodes.items() if isinstance(k, str) and k and v == "reachable"}


def _is_whole_check_probe(check_name, signature):
    return isinstance(signature, str) and signature.startswith(f"probe:{check_name}:")


def should_preserve_missing(check_name, key, *, unavailable, reachable, whole_check_unavailable=False):
    """Return True when a missing failure record cannot yet be treated as recovered."""
    if not unavailable:
        return False
    node = node_name(check_name, key)
    if node is not None:
        return node not in reachable
    if isinstance(key, str) and key.startswith("probe:"):
        return whole_check_unavailable and not _is_whole_check_probe(check_name, key)
    return True


def _max_opt(left, right):
    values = [v for v in (left, right) if v is not None]
    return max(values) if values else None


def _min_opt(left, right):
    values = [v for v in (left, right) if v is not None]
    return min(values) if values else None


def _merge_health_records(existing, legacy):
    base_gen = max(existing.get("generation", 0), legacy.get("generation", 0))
    base_sent = _max_opt(existing.get("last_sent"), legacy.get("last_sent"))
    ex_active = bool(existing.get("active"))
    leg_active = bool(legacy.get("active"))
    if ex_active and not leg_active:
        return {**existing, "generation": base_gen, "last_sent": base_sent}
    if leg_active and not ex_active:
        return {**legacy, "generation": base_gen, "last_sent": base_sent}
    if not ex_active and not leg_active:
        return {
            **existing,
            "active": False,
            "announced": False,
            "generation": base_gen,
            "last_sent": base_sent,
            "streak": 0,
            "first_seen": None,
            "confirmed_seconds": 0.0,
            "last_confirmed_at": None,
        }
    merged = {
        **existing,
        "active": True,
        "announced": bool(existing.get("announced") or legacy.get("announced")),
        "generation": base_gen,
        "last_sent": base_sent,
        "streak": max(existing.get("streak", 0), legacy.get("streak", 0)),
        "first_seen": _min_opt(existing.get("first_seen"), legacy.get("first_seen")),
        "confirmed_seconds": max(
            float(existing.get("confirmed_seconds", 0.0) or 0.0),
            float(legacy.get("confirmed_seconds", 0.0) or 0.0),
        ),
    }
    if "last_confirmed_at" in existing or "last_confirmed_at" in legacy:
        merged["last_confirmed_at"] = _max_opt(existing.get("last_confirmed_at"), legacy.get("last_confirmed_at"))
    return merged


def normalize_health_records(check_name, records):
    """Migrate legacy per-signature remote_nodes records into canonical per-node keys in place."""
    if check_name != "remote_nodes":
        return
    legacy_keys = [raw_key for raw_key in records if state_key(check_name, raw_key) != raw_key]
    for raw_key in legacy_keys:
        canonical = state_key(check_name, raw_key)
        legacy = records.pop(raw_key)
        records[canonical] = _merge_health_records(records[canonical], legacy) if canonical in records else legacy


def reconcile_missing_records(check_name, records, active_keys, result, *, unavailable, event_fn):
    """Reset recovered records (including confirmed-reachable nodes) and preserve unverified ones."""
    normalize_health_records(check_name, records)
    reachable = reachable_nodes(check_name, result)
    whole_check_unavailable = any(_is_whole_check_probe(check_name, key) for key in active_keys)
    recoveries = []
    for key, record in list(records.items()):
        if key in active_keys or not record.get("active"):
            continue
        if should_preserve_missing(
            check_name,
            key,
            unavailable=unavailable,
            reachable=reachable,
            whole_check_unavailable=whole_check_unavailable,
        ):
            # Keep the incident open across inconclusive probes without crediting unverified elapsed time.
            records[key] = {**record, "last_confirmed_at": None}
            continue
        if record.get("announced"):
            recoveries.append(
                event_fn(
                    "health_alerts",
                    "health_recovery",
                    [check_name, key, record["generation"]],
                    f"{check_name} 已恢复（{key}）",
                    check_name=check_name,
                )
            )
        records[key] = {
            **record,
            "active": False,
            "announced": False,
            "streak": 0,
            "first_seen": None,
            "confirmed_seconds": 0.0,
            "last_confirmed_at": None,
        }
    return recoveries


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
    record_key=None,
):
    """Update a sentinel health record and return (state_key, record, suppressed)."""
    key = state_key(check_name, signature) if record_key is None else record_key
    record = records.get(key, {"generation": 0, "last_sent": None, "active": False, "streak": 0})
    if not record["active"]:
        record = {
            **record,
            "active": True,
            "announced": False,
            "generation": record["generation"] + 1,
            "streak": 1,
            "first_seen": now,
            "confirmed_seconds": 0.0,
            "last_confirmed_at": now,
        }
    else:
        first_seen = now if record.get("first_seen") is None else record["first_seen"]
        prev_confirmed_at = record["last_confirmed_at"] if "last_confirmed_at" in record else first_seen
        confirmed_seconds = advance_confirmed_seconds(record.get("confirmed_seconds", 0.0), prev_confirmed_at, now)
        record = {
            **record,
            "streak": record.get("streak", 1) + 1,
            "first_seen": first_seen,
            "confirmed_seconds": confirmed_seconds,
            "last_confirmed_at": now,
        }
    records[key] = record
    req_streak, min_dur = policy_for(
        check_name,
        signature,
        default_streak=default_streak,
        is_transient_fn=is_transient_fn,
        is_transient_probe_fn=is_transient_probe_fn,
    )
    suppressed, elapsed = should_suppress(
        record["streak"],
        record["first_seen"],
        now,
        req_streak,
        min_dur,
        confirmed_seconds=record["confirmed_seconds"],
    )
    if suppressed and diag_fn is not None and is_remote_node_transient(check_name, signature, is_transient_probe_fn):
        diag_fn(
            "health.remote_nodes_debounced",
            format_suppressed_message(signature, record["streak"], req_streak, elapsed, min_dur),
            error_type=failure_category(signature),
            count=record["streak"],
            level="INFO",
            outcome="debounced",
        )
    return key, record, suppressed


def _repair_covered_keys(check_name, repair):
    if check_name != "remote_nodes":
        return None
    sigs = repair.get("signatures") if isinstance(repair, dict) else None
    if not isinstance(sigs, (list, tuple, set)):
        return None
    prefix = f"{check_name}:"
    keys = {state_key(check_name, sig.removeprefix(prefix)) for sig in sigs if isinstance(sig, str) and sig}
    return keys or None


def repair_handoff_kind(check_name, repair, *, verifying, in_cooldown, now, ready_items, cooldown, verify_grace):
    """Decide whether a confirmed failure triggers a new repair, escalates an active repair, or waits."""
    if not verifying or not isinstance(repair, dict):
        return None if in_cooldown else "new_repair"
    dispatched_at = repair["dispatched_at"]
    covered = _repair_covered_keys(check_name, repair)
    matched_records = [rec for key, rec in ready_items if covered is None or key in covered]
    if not matched_records:
        return None if in_cooldown else "new_repair"
    started_in_cooldown = in_cooldown or any(
        rec.get("first_seen") is not None and rec["first_seen"] - dispatched_at < cooldown for rec in matched_records
    )
    if repair.get("recovered_after") and started_in_cooldown:
        return "repair_recurred"
    if not repair.get("recovered_after") and started_in_cooldown and now - dispatched_at >= verify_grace:
        return "repair_failed"
    return None if in_cooldown else "new_repair"


def migrate_alert_rows(db, name):
    """Migrate legacy remote_nodes keys to node:<node> (forward-only; rollback requires state reconciliation)."""
    rows = list(
        db.execute(
            "SELECT signature, last_sent, first_seen, streak, confirmed_seconds, last_confirmed_at "
            "FROM failures WHERE check_name=?",
            (name,),
        )
    )
    previous = {}
    dirty_keys = set()
    for raw_sig, sent, first_seen, streak, confirmed_seconds, last_confirmed_at in rows:
        key = state_key(name, raw_sig)
        if key != raw_sig:
            dirty_keys.add(key)
            db.execute("DELETE FROM failures WHERE check_name=? AND signature=?", (name, raw_sig))
        if key in previous:
            dirty_keys.add(key)
            p_sent, p_first, p_streak, p_conf, p_last = previous[key]
            sent = _max_opt(p_sent, sent)
            first_seen = _min_opt(p_first or None, first_seen or None) or 0
            streak = max(max(1, int(p_streak or 0)), max(1, int(streak or 0)))
            confirmed_seconds = max(float(p_conf or 0.0), float(confirmed_seconds or 0.0))
            last_confirmed_at = _max_opt(p_last, last_confirmed_at)
        previous[key] = (sent, first_seen, streak, confirmed_seconds, last_confirmed_at)
    for key in dirty_keys:
        sent, first_seen, streak, confirmed_seconds, last_confirmed_at = previous[key]
        db.execute(
            "INSERT OR REPLACE INTO failures "
            "(check_name, signature, last_sent, first_seen, streak, confirmed_seconds, last_confirmed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (name, key, sent, first_seen, streak, confirmed_seconds, last_confirmed_at),
        )
    if name == "remote_nodes":
        for raw_sig, recovered_at in list(
            db.execute(
                "SELECT signature, recovered_at FROM recoveries WHERE check_name=? "
                "ORDER BY recovered_at DESC, signature",
                (name,),
            )
        ):
            key = state_key(name, raw_sig)
            if key != raw_sig:
                db.execute("DELETE FROM recoveries WHERE check_name=? AND signature=?", (name, raw_sig))
                db.execute("INSERT OR IGNORE INTO recoveries VALUES (?, ?, ?)", (name, key, recovered_at))
    return previous


def sync_alert_failures(db, name, active, result, *, unverified, observed_at):
    """Reconcile stored AlertState failures with current check output and return active prior rows."""
    previous = migrate_alert_rows(db, name)
    reachable = reachable_nodes(name, result)
    whole_check_unavailable = any(_is_whole_check_probe(name, key) for key in active)
    for key, (sent, _, _, _, _) in previous.items():
        if key in active:
            continue
        if should_preserve_missing(
            name,
            key,
            unavailable=unverified,
            reachable=reachable,
            whole_check_unavailable=whole_check_unavailable,
        ):
            db.execute("UPDATE failures SET last_confirmed_at=NULL WHERE check_name=? AND signature=?", (name, key))
            continue
        db.execute("DELETE FROM failures WHERE check_name=? AND signature=?", (name, key))
        if sent is not None:
            db.execute("INSERT OR IGNORE INTO recoveries VALUES (?, ?, ?)", (name, key, observed_at))
    return previous


def record_alert_failure(db, name, key, previous, observed_at):
    """Insert or advance an AlertState failure row and return (last_sent, first_seen, streak, confirmed_seconds)."""
    if key in previous:
        sent, first_seen, prev_streak, prev_confirmed, prev_last_confirmed = previous[key]
        streak = max(1, int(prev_streak or 0)) + 1
        first_seen = first_seen or observed_at
        confirmed_seconds = advance_confirmed_seconds(prev_confirmed, prev_last_confirmed, observed_at)
        db.execute(
            "UPDATE failures SET streak=?, first_seen=?, confirmed_seconds=?, last_confirmed_at=? "
            "WHERE check_name=? AND signature=?",
            (streak, first_seen, confirmed_seconds, observed_at, name, key),
        )
    else:
        sent, first_seen, streak, confirmed_seconds = None, observed_at, 1, 0.0
        db.execute(
            "INSERT OR IGNORE INTO failures "
            "(check_name, signature, last_sent, first_seen, streak, confirmed_seconds, last_confirmed_at) "
            "VALUES (?, ?, NULL, ?, ?, ?, ?)",
            (name, key, first_seen, streak, confirmed_seconds, observed_at),
        )
    db.execute("DELETE FROM recoveries WHERE check_name=? AND signature=?", (name, key))
    return sent, first_seen, streak, confirmed_seconds
