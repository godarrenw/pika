#!/usr/bin/env python3
"""Bounded selected-schedule verifier for model_switch._start_handoff."""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
import sqlite3
import sys
import tempfile
import threading
import time
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[4]
BRIDGE_DIR = REPO_ROOT / "feishu-bridge"
if str(BRIDGE_DIR) not in sys.path:
    sys.path.insert(0, str(BRIDGE_DIR))

import model_switch


INITIAL_WORKER = "dispatch:ctx_0"
INITIAL_GENERATION = 1
TICKET = "t_verify"
SCOPE = '["group","oc_verifyPikaGroup","om_topic"]'


class _SimulatedCrash(BaseException):
    pass


class _SchedulerError(BaseException):
    pass


@dataclass(frozen=True)
class ScheduleResult:
    clock_regime: str
    schedule: str
    outcome_a: str
    outcome_b: str
    violations: tuple[tuple[str, str], ...]


def _init_db(db_path: Path) -> None:
    with closing(sqlite3.connect(db_path, timeout=5.0)) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(
            """CREATE TABLE work(
                ticket TEXT PRIMARY KEY, mid TEXT, scope TEXT, created INTEGER,
                question TEXT, owner_chat TEXT, worker TEXT, parent TEXT, seen INTEGER DEFAULT 0,
                generation INTEGER NOT NULL DEFAULT 0)"""
        )
        conn.execute(
            "INSERT INTO work(ticket, mid, scope, created, question, owner_chat, worker, generation) "
            "VALUES (?,?,?,?,?,?,?,?)",
            (TICKET, "om_1", SCOPE, 1, "q", "owner_session", INITIAL_WORKER, INITIAL_GENERATION),
        )
        conn.commit()


def _plan(new_model: str) -> dict[str, object]:
    return {
        "ticket": TICKET,
        "session_id": "worker_session",
        "workspace": "/tmp/verify-workspace",
        "worker_dispatch": INITIAL_WORKER,
        "agent": "codex",
        "model": new_model,
        "effort": "medium",
        "label": "Codex GPT-6.2 Sol",
        "mode": "interrupt",
        "reason": "handoff_required",
        "remainder": "",
    }


def _lease_token(db_path: Path) -> str | None:
    with closing(sqlite3.connect(db_path, timeout=5.0)) as conn:
        try:
            row = conn.execute("SELECT token FROM handoff_leases WHERE ticket=?", (TICKET,)).fetchone()
        except sqlite3.Error:
            return None
        return str(row[0]) if row else None


def _run_case(clock_regime: str, schedule: str, outcome_a: str, outcome_b: str) -> ScheduleResult:
    base_time = 10_000
    ttl = model_switch._HANDOFF_LEASE_TTL_SECONDS
    delta = {"within_ttl_0": 0, "within_ttl_edge": ttl, "past_ttl": ttl + 1}[clock_regime]
    clock = [float(base_time)]
    violations: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory(prefix="pika-handoff-fv-") as tmp:
        db_path = Path(tmp) / "bridge.sqlite"
        _init_db(db_path)
        conn_a = sqlite3.connect(db_path, timeout=5.0, check_same_thread=False)
        conn_b = sqlite3.connect(db_path, timeout=5.0, check_same_thread=False)
        try:
            in_io = 0
            max_io_within_ttl = 0
            a_entered, b_entered = threading.Event(), threading.Event()
            a_release, b_release = threading.Event(), threading.Event()
            lease_tokens: dict[str, str | None] = {}
            lease_evicted: dict[str, bool] = {"a": False, "b": False}
            results: dict[str, dict[str, object] | str] = {}
            scheduler_errors: list[str] = []

            def make_handoff(who: str, outcome: str, entered: threading.Event, release: threading.Event):
                def _handoff(_plan: dict[str, object]) -> str:
                    nonlocal in_io, max_io_within_ttl
                    in_io += 1
                    if clock[0] - base_time <= ttl:
                        max_io_within_ttl = max(max_io_within_ttl, in_io)
                    lease_tokens[who] = _lease_token(db_path)
                    entered.set()
                    if not release.wait(timeout=5.0):
                        msg = f"scheduler timeout waiting to release {who} ({clock_regime}, {schedule})"
                        scheduler_errors.append(msg)
                        raise _SchedulerError(msg)
                    current_token = _lease_token(db_path)
                    if lease_tokens[who] is None or current_token != lease_tokens[who]:
                        lease_evicted[who] = True
                    in_io -= 1
                    if outcome == "io_error":
                        raise RuntimeError(f"simulated {who} io error")
                    if outcome == "same_worker":
                        return INITIAL_WORKER
                    if outcome == "crash_in_io":
                        raise _SimulatedCrash(who)
                    return f"dispatch:ctx_{who}"

                return _handoff

            def worker_a() -> None:
                try:
                    results["a"] = model_switch._start_handoff(
                        conn_a,
                        _plan("group/6.2-sol-flash-fallback"),
                        make_handoff("a", outcome_a, a_entered, a_release),
                        INITIAL_WORKER,
                    )
                except _SimulatedCrash:
                    results["a"] = "crashed"
                except _SchedulerError as exc:
                    scheduler_errors.append(str(exc))

            def worker_b() -> None:
                try:
                    results["b"] = model_switch._start_handoff(
                        conn_b,
                        _plan("group/6.2-astra-flash-fallback"),
                        make_handoff("b", outcome_b, b_entered, b_release),
                        INITIAL_WORKER,
                    )
                except _SimulatedCrash:
                    results["b"] = "crashed"
                except _SchedulerError as exc:
                    scheduler_errors.append(str(exc))

            with patch.object(model_switch.time, "time", side_effect=lambda: clock[0]):
                t_a = threading.Thread(target=worker_a, daemon=True)
                t_b = threading.Thread(target=worker_b, daemon=True)
                if schedule == "sequential":
                    a_release.set()
                    t_a.start()
                    t_a.join(timeout=5.0)
                    clock[0] = float(base_time + delta)
                    b_release.set()
                    t_b.start()
                    t_b.join(timeout=5.0)
                else:
                    t_a.start()
                    wait_a_until = time.monotonic() + 5.0
                    while t_a.is_alive() and not a_entered.is_set() and time.monotonic() < wait_a_until:
                        t_a.join(timeout=0.005)
                    if t_a.is_alive() and not a_entered.is_set():
                        scheduler_errors.append(f"caller a did not enter callback ({clock_regime}, {schedule})")
                    clock[0] = float(base_time + delta)
                    t_b.start()
                    wait_b_until = time.monotonic() + 5.0
                    while t_b.is_alive() and not b_entered.is_set() and time.monotonic() < wait_b_until:
                        t_b.join(timeout=0.005)
                    if t_b.is_alive() and not b_entered.is_set():
                        scheduler_errors.append(f"caller b did not enter callback ({clock_regime}, {schedule})")
                    if schedule == "both_in_io_a_commits_first":
                        a_release.set()
                        t_a.join(timeout=5.0)
                        b_release.set()
                        t_b.join(timeout=5.0)
                    else:
                        b_release.set()
                        t_b.join(timeout=5.0)
                        a_release.set()
                        t_a.join(timeout=5.0)
                if t_a.is_alive() or t_b.is_alive():
                    scheduler_errors.append(f"worker thread did not finish ({clock_regime}, {schedule})")

            if scheduler_errors:
                raise RuntimeError("; ".join(scheduler_errors))

            res_a, res_b = results.get("a"), results.get("b")
            row = conn_a.execute(
                "SELECT worker, COALESCE(generation, 0) FROM work WHERE ticket=?", (TICKET,)
            ).fetchone()
            final_worker, final_gen = row[0], int(row[1])
            lease_count = int(
                conn_a.execute("SELECT count(*) FROM handoff_leases WHERE ticket=?", (TICKET,)).fetchone()[0]
            )
            winners = [
                (who, res["new_worker_dispatch"])
                for who, res in (("a", res_a), ("b", res_b))
                if isinstance(res, dict) and res.get("status") == "handed_off"
            ]

            if max_io_within_ttl > 1:
                violations.append(
                    (
                        "WithinTTL_SingleActiveHandoff",
                        f"max_io_within_ttl={max_io_within_ttl} ({clock_regime}, {schedule})",
                    )
                )
            if len(winners) > 1 or (len(winners) == 1 and final_worker != winners[0][1]):
                violations.append(
                    (
                        "SingleWinnerCAS",
                        f"winners={winners}, db.worker={final_worker} ({clock_regime}, {schedule}, {outcome_a}/{outcome_b})",
                    )
                )
            expected_gen = INITIAL_GENERATION + len(winners)
            stale_gens = (0, INITIAL_GENERATION) if winners else (0,)
            gen_fence_ok = (
                final_gen == expected_gen
                and model_switch.check_work_generation(conn_a, TICKET, final_gen)
                and not any(model_switch.check_work_generation(conn_a, TICKET, stale) for stale in stale_gens)
            )
            if not gen_fence_ok:
                violations.append(
                    (
                        "GenerationMonotonicityAndFencing",
                        f"expected_gen={expected_gen}, db.generation={final_gen} ({clock_regime}, {schedule}, {outcome_a}/{outcome_b})",
                    )
                )
            if outcome_a != "crash_in_io" and outcome_b != "crash_in_io" and lease_count != 0:
                violations.append(
                    (
                        "NoOrphanLeaseAfterNormalSettlement",
                        f"remaining_leases={lease_count} ({clock_regime}, {schedule}, {outcome_a}/{outcome_b})",
                    )
                )
            for who, res in (("a", res_a), ("b", res_b)):
                if isinstance(res, dict) and res.get("status") == "handed_off" and lease_evicted[who]:
                    violations.append(
                        (
                            "LeaseFencedCommit",
                            f"caller {who} committed {res.get('new_worker_dispatch')} after lease eviction "
                            f"({clock_regime}, {schedule}, outcome_a={outcome_a}, outcome_b={outcome_b})",
                        )
                    )
        finally:
            conn_a.close()
            conn_b.close()

    return ScheduleResult(clock_regime, schedule, outcome_a, outcome_b, tuple(violations))


def main() -> int:
    clock_regimes = ("within_ttl_0", "within_ttl_edge", "past_ttl")
    schedules = ("sequential", "both_in_io_a_commits_first", "both_in_io_b_commits_first")
    outcomes = ("ok", "io_error", "same_worker", "crash_in_io")
    invariants = (
        "WithinTTL_SingleActiveHandoff",
        "SingleWinnerCAS",
        "GenerationMonotonicityAndFencing",
        "NoOrphanLeaseAfterNormalSettlement",
        "LeaseFencedCommit",
    )

    first_violation: dict[str, str] = {}
    counts: dict[str, int] = {name: 0 for name in invariants}
    total = 0
    for regime in clock_regimes:
        for schedule in schedules:
            for out_a in outcomes:
                for out_b in outcomes:
                    try:
                        res = _run_case(regime, schedule, out_a, out_b)
                    except RuntimeError as exc:
                        print(f"Scheduler error: {exc}", file=sys.stderr)
                        return 2
                    total += 1
                    for inv, detail in res.violations:
                        counts[inv] += 1
                        first_violation.setdefault(inv, detail)

    print(f"Checked {total} selected bounded schedules against feishu-bridge/model_switch.py (_start_handoff):")
    for inv in invariants:
        status = "FAIL" if counts[inv] else "PASS"
        extra = f" — {counts[inv]} counterexamples; first: {first_violation[inv]}" if counts[inv] else ""
        print(f"  {status:4s} {inv}{extra}")
    return 1 if any(counts.values()) else 0


if __name__ == "__main__":
    raise SystemExit(main())
