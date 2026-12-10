---
name: verify-handoff-invariants
description: "Formally check two-phase lock-free handoff lease, CAS, and generation fencing invariants in feishu-bridge/model_switch.py across bounded concurrent schedules on real SQLite WAL. Use when modifying _start_handoff, handoff_leases, or work.generation."
---

# Verify Handoff Invariants

Checks the two-phase lock-free worker handoff protocol in `feishu-bridge/model_switch.py` across 144 selected bounded two-caller schedules against a real temporary SQLite WAL database.

## Coverage Record

- **Files & functions covered:** `feishu-bridge/model_switch.py` (`_start_handoff`, `ensure_work_generation`, `get_work_generation`, `check_work_generation`, `switch_task_model` Phase 1/Phase 2 SQLite contract)
- **Sync commit:** `abf5d5fc4b80f1d85b4e070df2b7391c35796e5d`
- **How to keep in step:** Whenever a change touches `feishu-bridge/model_switch.py` around `_start_handoff`, `_HANDOFF_LEASE_TTL_SECONDS`, `handoff_leases`, or `work.generation`, run the check below before committing. Move the `Sync commit` SHA forward only after confirming that the verifier still accurately models the updated protocol.

## Tool Choice

This skill uses a zero-dependency bounded schedule harness in Python (`scripts/check_handoff_invariants.py`) that drives the real `model_switch._start_handoff` function over two concurrent `sqlite3` WAL connections with a deterministic fake clock across 144 selected scenarios (3 clock offsets × 3 schedules × 4 outcomes per caller). TLA+/TLC (Java/mise), Lean 4 (`v4.34.1`), Z3, and Hypothesis are not installed in this environment or CI. Running directly against real `_start_handoff` and SQLite WAL exercises the production SQL and Python code in under a second, though it checks only those selected deterministic schedules rather than enumerating all possible OS/SQLite thread interleavings.

If Java and TLC are later installed via `mise`, a companion TLA+ spec for `model_switch._start_handoff` should be analyzed with the `/statechart` skill to visualize state transitions and shortest bug paths.

## Properties Verified

| Property | Plain-English Promise | User Harm if Broken |
| --- | --- | --- |
| `WithinTTL_SingleActiveHandoff` | While a handoff lease is within its 180s TTL, at most one caller runs the external launch callback. | Duplicate Orca worker sessions launched simultaneously for the same Feishu ticket. |
| `SingleWinnerCAS` | At most one concurrent caller starting from the same `previous_worker` commits `status="handed_off"`, and `work.worker` matches that winner. | Split-brain worker binding where Pika tracks one worker while another caller assumes a different winner. |
| `GenerationMonotonicityAndFencing` | `work.generation` increases by 1 per committed handoff (tested from `generation=1` to `2`), and `check_work_generation` rejects stale values (`0` and `1`) while accepting the current generation. | Delayed status/error callbacks from superseded turns overwrite the newly handed-off worker. |
| `NoOrphanLeaseAfterNormalSettlement` | When callers exit normally (without crashing mid-I/O), no `handoff_leases` row remains for the ticket. | Future model switches stay blocked with `handoff_conflict` for up to 180 seconds. |
| `LeaseFencedCommit` | A caller cannot commit `status="handed_off"` in Phase 2 if its `handoff_leases` token was already evicted or replaced while its external I/O was running. | A slow caller whose lease expired commits a replacement worker after another caller already acquired the lease, or deletes nothing while assuming exclusive ownership. |

## Run the Check

Run from the repository root with Python 3.13:

```sh
python3 .cursor/skills/verify-handoff-invariants/scripts/check_handoff_invariants.py
```

Exit code `0` means all 5 invariants held across all explored schedules. Exit code `1` prints each violated invariant and the shortest counterexample in `model_switch.py` terms.

## Known Baseline Finding (`LeaseFencedCommit`)

At sync commit `abf5d5fc4b80f1d85b4e070df2b7391c35796e5d`, **4 invariants pass** and **`LeaseFencedCommit` fails** on a real race in `feishu-bridge/model_switch.py`:

1. Caller A enters `_start_handoff` Phase 1 at `t0`, inserts `(ticket, token_A, previous_worker, t0)` into `handoff_leases`, releases SQLite, and blocks in `handoff_fn`.
2. More than `_HANDOFF_LEASE_TTL_SECONDS` (`180s`) elapses.
3. Caller B enters `_start_handoff` Phase 1 at `t0 + 181`: `DELETE FROM handoff_leases WHERE created_at < now - _HANDOFF_LEASE_TTL_SECONDS` (`model_switch.py:853`) evicts `token_A`, and Caller B inserts `token_B` (`model_switch.py:858`) and enters `handoff_fn`.
4. Caller A finishes `handoff_fn` first (`both_in_io_a_commits_first`, `outcome_a=ok`) and runs Phase 2 (`UPDATE work SET worker=?, generation=... WHERE ticket=? AND worker IS ?` at `model_switch.py:878-885`).
5. Because `work.worker` is still `previous_worker`, Phase 2 succeeds (`updated.rowcount == 1`) and returns `status="handed_off"` even though Caller A's lease `token_A` was already evicted (and regardless of whether Caller B subsequently succeeds, errors, or crashes).

Do **not** weaken `LeaseFencedCommit` to silence this failure. Fixing it requires fencing Phase 2 against `token` presence in `handoff_leases` (e.g., deleting `WHERE ticket=? AND token=?` first or conditioning the commit on still owning the active lease).

## Scope and Bounds

- **Included:** 2 concurrent callers (`A` and `B`) on 1 ticket starting from the same `previous_worker` (`generation=1`), 3 clock offsets (`0`, `TTL`, `TTL+1`), 3 selected schedules (`sequential`, `both_in_io_a_commits_first`, `both_in_io_b_commits_first`), and 4 callback outcomes (`ok`, `io_error`, `same_worker`, `crash_in_io`), using real SQLite WAL connections.
- **Excluded:** Exhaustive fine-grained intra-phase thread interleavings (for example, Caller A pausing between reading `handoff_leases` inside `handoff_fn` and entering Phase 2 while Caller B replaces the lease), 3+ concurrent callers, multi-process OS crashes mid-`fsync`, SQLite disk-full faults, and outer `switch_task_model` session option/history RPCs before `_start_handoff`.

## Modeling Error vs. Real Bug

1. If `SingleWinnerCAS`, `GenerationMonotonicityAndFencing`, `WithinTTL_SingleActiveHandoff`, or `NoOrphanLeaseAfterNormalSettlement` fails: check `git diff feishu-bridge/model_switch.py` first; a broken `WHERE` clause or missing lease cleanup in `_start_handoff` is a real bug.
2. If the script fails with `sqlite3.OperationalError` or scheduler timeout: check whether `model_switch._start_handoff` added a new parameter or changed the `work` / `handoff_leases` schema that `_init_db` in `check_handoff_invariants.py` needs to match.
