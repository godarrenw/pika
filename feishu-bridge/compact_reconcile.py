"""Helpers for evaluating and reconciling session compaction state."""

import time


def reconcile_timed_out_compact(windows_mod, db, session, page, usage):
    """Promote a prior timeout state to compacted/settled if later history shows it finished."""
    prev = windows_mod._read_compact_state(db, session)
    if not prev or prev.get("outcome") != "timeout":
        return prev
    if not isinstance(page, dict) or not windows_mod._is_idle_page(page):
        return prev
    compact_turn = windows_mod.is_compact_turn(page)
    turn_key = usage.get("turn_key")
    if compact_turn or (turn_key and turn_key != prev.get("last_turn_id")):
        if compact_turn or not windows_mod.needs_compaction(usage):
            outcome = "compacted" if (compact_turn and windows_mod.compact_turn_succeeded(page)) else "settled"
            windows_mod._write_compact_state(
                db,
                session,
                last_turn_id=prev.get("last_turn_id"),
                post_turn_id=turn_key,
                compacted_at=time.time(),
                outcome=outcome,
            )
            windows_mod._log_compact(
                outcome,
                session=session,
                after=usage.get("used_tokens"),
                window=usage.get("window_tokens"),
                reconciled_from="timeout",
            )
            return windows_mod._read_compact_state(db, session)
    return prev


def record_compact_settled(windows_mod, db, session, *, before_usage, after_usage, outcome):
    """Persist and log a settled or compacted session compaction outcome."""
    windows_mod._write_compact_state(
        db,
        session,
        last_turn_id=before_usage["turn_key"],
        post_turn_id=after_usage["turn_key"],
        compacted_at=time.time(),
        outcome=outcome,
    )
    windows_mod._log_compact(
        outcome,
        session=session,
        before=before_usage["used_tokens"],
        after=after_usage["used_tokens"],
        window=after_usage["window_tokens"],
    )
    return {
        "action": outcome,
        "used_tokens_before": before_usage["used_tokens"],
        "used_tokens_after": after_usage["used_tokens"],
        "window_tokens": after_usage["window_tokens"],
        "turn_key": after_usage["turn_key"],
    }


def evaluate_compact_page(windows_mod, db, session, page, before_identity, before_usage):
    """Evaluate a history page polled during compaction and return (usage, settled_result)."""
    after_usage = windows_mod.extract_context_usage(page)
    after_identity = windows_mod._turn_identity(page)
    compact_turn = windows_mod.is_compact_turn(page)
    tokens_reduced = (
        after_identity == before_identity
        and before_usage["used_tokens"] is not None
        and after_usage["used_tokens"] is not None
        and after_usage["used_tokens"] < before_usage["used_tokens"]
    )
    if after_identity != before_identity or compact_turn or tokens_reduced:
        confirmed = windows_mod.compact_turn_succeeded(page) if compact_turn else tokens_reduced
        outcome = "compacted" if confirmed else "settled"
        return after_usage, record_compact_settled(
            windows_mod, db, session, before_usage=before_usage, after_usage=after_usage, outcome=outcome
        )
    return after_usage, None
