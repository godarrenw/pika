"""Sibling subworker aggregation when a ticket is bound to one worker."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any


def combine_bound_with_siblings(
    owner_all_spawned: Sequence[Mapping[str, Any]],
    siblings: Sequence[dict[str, Any]],
    *,
    exclude_dispatches: set[str],
    bound_dispatch_id: str,
    bound_title: str,
    bound_running: bool,
    result: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """Merge the bound worker's live state with running ticket-scoped siblings in spawn order."""
    if not any(child.get("status") == "running" for child in siblings):
        return []
    bound_meta = next((rec for rec in owner_all_spawned if rec.get("dispatch_id") in exclude_dispatches), {})
    bound_record: dict[str, Any] = {
        "dispatch_id": bound_dispatch_id,
        "title": bound_title or bound_meta.get("title") or "",
        "status": "running" if bound_running else "idle",
        "ticket_verified": True,
        "is_active": bound_running,
        "has_work": bool(result.get("worker_active")),
        "history_unavailable": bool(result.get("worker_activity_unknown")),
        **{
            key: result.get(key)
            for key in ("action", "call_id", "actions", "actions_text", "plan", "milestone", "model")
        },
    }
    siblings_by_id = {child.get("dispatch_id"): child for child in siblings}
    combined: list[dict[str, Any]] = []
    added_bound = False
    for rec in owner_all_spawned:
        did = rec.get("dispatch_id")
        if did in exclude_dispatches:
            if not added_bound:
                combined.append(bound_record)
                added_bound = True
            continue
        sibling = siblings_by_id.get(did)
        if sibling is not None:
            combined.append(sibling)
    if not added_bound:
        combined.append(bound_record)
    return combined


def resolve_bound_siblings(
    owner_all_spawned: Sequence[Mapping[str, Any]],
    owner_subworkers: Sequence[dict[str, Any]],
    sib_unknown: bool,
    *,
    exclude_dispatches: set[str],
    bound_dispatch_id: str,
    bound_title: str,
    bound_running: bool,
    result: dict[str, Any],
    active_subworker_fn: Any,
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Combine bound worker with running siblings and pick the active entry if any."""
    combined = combine_bound_with_siblings(
        owner_all_spawned,
        owner_subworkers,
        exclude_dispatches=exclude_dispatches,
        bound_dispatch_id=bound_dispatch_id,
        bound_title=bound_title,
        bound_running=bound_running,
        result=result,
    )
    active_sib = active_subworker_fn(combined) if combined else None
    if active_sib:
        result["worker_activity_unknown"] |= sib_unknown
        result["worker_active"] |= any(c.get("has_work") for c in combined)
        result["session_idle_seconds"] = None
        result.update(actions=[], actions_text="", plan="", milestone="")
    return combined, active_sib


def resolve_owner_siblings(
    items: Sequence[Mapping[str, Any]],
    owner_turns: set[str],
    *,
    worker: str,
    dispatch_info: Mapping[str, Any],
    deadline: float,
    total_deadline: float | None,
    worker_terminal: bool,
    bound_running: bool,
    subworkers: Sequence[dict[str, Any]],
    result: dict[str, Any],
    cfg: tuple[int, bool, bool],
    parent_session: str,
    child_session: str,
    ticket: str,
    telemetry_mod: Any,
) -> tuple[list[dict[str, Any]], bool, list[dict[str, Any]], dict[str, Any] | None]:
    """Inspect ticket-scoped owner dispatches and optionally combine running siblings with the bound worker."""
    exclude = {worker.removeprefix("dispatch:"), dispatch_info.get("dispatch_id") or ""} - {""}
    all_spawned = telemetry_mod._extract_spawned_workers(items, turn_ids=owner_turns) if owner_turns else []
    spawned = [rec for rec in all_spawned if rec.get("dispatch_id") not in exclude]
    if not spawned:
        return [], False, [], None
    max_steps, include_plan, detailed = cfg
    sib_deadline = telemetry_mod._phase_deadline(
        deadline, telemetry_mod._SUBWORKER_LOOKUP_SECONDS, total_deadline=total_deadline
    )
    owner_subworkers, sib_unknown = telemetry_mod._inspect_subworkers(
        spawned,
        sib_deadline,
        max_steps=max_steps,
        include_plan=include_plan,
        parent_session=parent_session,
        seen_sessions={parent_session, child_session} - {"", None},
        depth=1,
        detailed=detailed,
        ticket=ticket,
        total_deadline=total_deadline,
    )
    if worker_terminal or not owner_subworkers:
        return owner_subworkers, sib_unknown, [], None
    bound_result: dict[str, Any] = dict(result)
    if include_plan and subworkers:
        bound_result["plan"] = telemetry_mod._format_subworker_plan(
            subworkers, extra_plan=result["plan"], detailed=detailed
        )
    combined, active_sib = resolve_bound_siblings(
        all_spawned,
        owner_subworkers,
        sib_unknown,
        exclude_dispatches=exclude,
        bound_dispatch_id=dispatch_info.get("dispatch_id") or worker.removeprefix("dispatch:"),
        bound_title=dispatch_info.get("title") or "",
        bound_running=bound_running,
        result=bound_result,
        active_subworker_fn=telemetry_mod._active_subworker,
    )
    if active_sib:
        result.update(
            worker_activity_unknown=bound_result["worker_activity_unknown"],
            worker_active=bound_result["worker_active"],
            session_idle_seconds=bound_result["session_idle_seconds"],
            actions=bound_result["actions"],
            actions_text=bound_result["actions_text"],
            plan=bound_result["plan"],
            milestone=bound_result["milestone"],
        )
    return owner_subworkers, sib_unknown, combined, active_sib
