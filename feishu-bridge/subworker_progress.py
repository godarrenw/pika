"""Subworker budget isolation, multi-subworker aggregation, and handoff continuity."""

from __future__ import annotations

from collections.abc import Callable, Sequence, Set as AbstractSet
from dataclasses import dataclass
import json
from typing import Any


OPTIONS_LOOKUP_SECONDS: float = 0.4
MIN_HISTORY_SECONDS: float = 0.8
SUBWORKER_LOOKUP_SECONDS: float = 1.2
MAX_TOTAL_LOOKUP_SECONDS: float = 4.0

_SUBWORKER_HEADER = "**子任务进度**\n"
_PLAN_HEADER = "**当前计划**\n"
_QUEUE_WAIT_PREFIX = "**队列等待状态**"


def format_subworker_plan(
    subworkers: Sequence[dict[str, Any]],
    *,
    extra_plan: str = "",
    detailed: bool = False,
    max_workers: int = 4,
    sanitize_title: Callable[[Any, int | None], str],
    valid_model_text: Callable[[str], bool],
    short_model_label: Callable[[str], str],
    action_texts: AbstractSet[str],
    is_safe_detailed_action: Callable[[str], bool],
) -> str:
    """Render **子任务进度** markdown list with optional trailing plan section."""
    lines = ["**子任务进度**"]
    fixed = {"done": ("✅", "已完成"), "failed": ("⚠️", "已中断"), "idle": ("⏳", "等待中")}
    for index, child in enumerate(subworkers[-max_workers:], 1):
        title = sanitize_title(child.get("title"), index)
        if child["status"] == "running":
            model, action = str(child.get("model") or ""), str(child.get("action") or "")
            model = short_model_label(model) if valid_model_text(model) else ""
            if action in action_texts or (detailed and is_safe_detailed_action(action)):
                action = action.removeprefix("▶ ").removeprefix("最近动作：")
            else:
                action = ""
            icon, summary = "🔄", "，".join(filter(None, (model, action))) or "进行中"
        else:
            icon, summary = fixed[child["status"]]
        lines.append(f"- {icon} {title}（{summary}）")
    return "\n".join(lines) + ("\n\n" + extra_plan if extra_plan else "")


def empty_inspect_result() -> dict[str, Any]:
    """Return a fresh default telemetry inspection payload."""
    return {
        **{k: "" for k in ("model", "action", "actions_text", "plan", "milestone", "call_id", "fallback_turn_ticket")},
        **{k: "" for k in ("discovered_worker", "worker_terminal_state", "recovery_reason", "queue_summary")},
        **{k: [] for k in ("actions", "background_tasks")},
        **{k: False for k in ("worker_activity_unknown", "worker_active", "upstream_network_error")},
        **{k: False for k in ("silent_stall", "queued", "session_has_pending_work", "cross_turn_fallback")},
        "session_idle_seconds": None,
        "queue_position": None,
        "queue_total": 0,
    }


def make_child_record(
    record: dict[str, Any], info: dict[str, Any], *, model: str, ticket_scoped: bool
) -> dict[str, Any]:
    """Build the initial telemetry state dictionary for a discovered subworker."""
    return {
        **{k: "" for k in ("action", "call_id", "actions_text", "plan", "milestone")},
        "title": record.get("title"),
        "status": "running",
        "model": model,
        "actions": [],
        "dispatch_id": info.get("dispatch_id") or record.get("dispatch_id", ""),
        "ticket_verified": bool(ticket_scoped and info.get("is_active")),
        "terminal_state": info.get("terminal_state") or "",
        "is_active": info.get("is_active") is True,
        "session_cycle": False,
        "history_unavailable": False,
    }


def latest_turn_id_in_scope(
    items: Sequence[dict[str, Any]],
    latest: dict[str, Any],
    turn_ids: AbstractSet[str],
) -> str:
    """Return latest turn ID if in turn_ids, else the most recent turn ID referenced in items."""
    if not turn_ids:
        return ""
    latest_id = latest.get("itemId")
    if isinstance(latest_id, str) and latest_id in turn_ids:
        return latest_id
    for item in reversed(items):
        scope_turn = (item.get("turnScope") or {}).get("turnItemId")
        if isinstance(scope_turn, str) and scope_turn in turn_ids:
            return scope_turn
    return ""


def pick_discovered_worker(subworkers: Sequence[dict[str, Any]], active: dict[str, Any] | None) -> str:
    """Return the dispatch reference for the best ticket-verified active subworker."""
    candidates = [child for child in reversed(subworkers) if child is not active]
    if active is not None:
        candidates.insert(0, active)
    for child in candidates:
        if child.get("ticket_verified") and not child.get("session_cycle"):
            return "dispatch:" + str(child["dispatch_id"])
    return ""


def options_deadline(deadline: float, *, now: float, max_seconds: float = OPTIONS_LOOKUP_SECONDS) -> float:
    """Cap non-critical options reads so they never starve history or subworker lookups."""
    return min(deadline, now + max_seconds)


def phase_deadline(
    deadline: float,
    min_seconds: float,
    *,
    max_lookup: float,
    now: float,
    total_deadline: float | None = None,
) -> float:
    """Grant an isolated per-phase budget capped by max_lookup and optional total_deadline."""
    target = min(max(deadline, now + min_seconds), now + max_lookup)
    if total_deadline is not None:
        target = min(target, total_deadline)
    return target


def active_subworker(subworkers: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
    """Pick the highest-priority running subworker (live action > action > plan/milestone > newest)."""
    running = [child for child in reversed(subworkers) if child.get("status") == "running"]
    if not running:
        return None
    return max(
        running,
        key=lambda child: (
            bool(str(child.get("action") or "").startswith("▶ ")),
            bool(child.get("action")),
            bool(child.get("plan") or child.get("milestone")),
            not bool(child.get("history_unavailable")),
        ),
    )


def ordered_running_subworkers(
    subworkers: Sequence[dict[str, Any]],
    active: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """Return running subworkers ordered with active first, then newest remaining."""
    ordered: list[dict[str, Any]] = []
    seen_ids: set[int] = set()
    if active is not None and active.get("status") == "running":
        ordered.append(active)
        seen_ids.add(id(active))
    for child in reversed(subworkers):
        if child.get("status") == "running" and id(child) not in seen_ids:
            ordered.append(child)
            seen_ids.add(id(child))
    return ordered


def merge_subworker_actions(
    subworkers: Sequence[dict[str, Any]],
    active: dict[str, Any] | None,
) -> tuple[list[dict[str, Any]], str]:
    """Return the first non-empty recent actions list from prioritized running subworkers."""
    for child in ordered_running_subworkers(subworkers, active):
        actions = child.get("actions")
        if actions:
            return list(actions), str(child.get("actions_text") or "")
    return [], ""


def _label_parallel_plan(plan: str, title: str) -> str:
    if plan.startswith(_PLAN_HEADER):
        return f"**当前计划 · {title}**\n" + plan.removeprefix(_PLAN_HEADER)
    if f"\n\n{_PLAN_HEADER}" in plan:
        return plan.replace(f"\n\n{_PLAN_HEADER}", f"\n\n**当前计划 · {title}**\n", 1)
    if all(part.startswith(_SUBWORKER_HEADER) for part in plan.split("\n\n")):
        return plan
    return f"**{title}**\n{plan}"


def _distinct_running_field(
    subworkers: Sequence[dict[str, Any]], active: dict[str, Any] | None, field: str
) -> list[tuple[dict[str, Any], str]]:
    entries: list[tuple[dict[str, Any], str]] = []
    seen: set[str] = set()
    for child in ordered_running_subworkers(subworkers, active):
        val = child.get(field)
        if isinstance(val, str) and val and val not in seen:
            seen.add(val)
            entries.append((child, val))
    return entries


def merge_subworker_plans(
    subworkers: Sequence[dict[str, Any]],
    active: dict[str, Any] | None,
    *,
    sanitize_title: Callable[[Any, int | None], str],
) -> str:
    """Aggregate plans across up to two running subworkers without duplicating identical plans."""
    entries = _distinct_running_field(subworkers, active, "plan")
    if len(entries) <= 1:
        return entries[0][1] if entries else ""
    return "\n\n".join(
        _label_parallel_plan(plan, sanitize_title(child.get("title"), idx))
        for idx, (child, plan) in enumerate(entries[:2], 1)
    )


def merge_subworker_milestones(
    subworkers: Sequence[dict[str, Any]],
    active: dict[str, Any] | None,
    *,
    sanitize_title: Callable[[Any, int | None], str],
) -> str:
    """Aggregate distinct milestones across up to two running subworkers."""
    entries = _distinct_running_field(subworkers, active, "milestone")
    if len(entries) <= 1:
        return entries[0][1] if entries else ""
    return "\n".join(
        f"- {sanitize_title(child.get('title'), idx)}：{ms}" for idx, (child, ms) in enumerate(entries[:2], 1)
    )


def apply_active_child(
    target: dict[str, Any],
    subworkers: Sequence[dict[str, Any]],
    active: dict[str, Any],
    *,
    parent_running: bool,
    parent_action: str,
    parent_call_id: str,
    parent_actions: list[dict[str, Any]],
    parent_actions_text: str,
    parent_plan: str,
    parent_milestone: str,
    include_plan: bool,
    detailed: bool,
    format_subworker_plan: Callable[..., str],
    sanitize_title: Callable[[Any, int | None], str],
    parent_delegating: bool = False,
    chain_model_label: Callable[[str, str], str] | None = None,
) -> None:
    """Merge an active subworker's model, action, actions, plan, and milestone into target."""
    parent_busy_own_tool = (
        parent_running and bool(parent_action) and str(parent_action).startswith("▶ ") and not parent_delegating
    )
    child_action = str(active.get("action") or "")
    child_call_id = str(active.get("call_id") or "")

    if child_action and not parent_busy_own_tool:
        target["action"], target["call_id"] = child_action, child_call_id
    elif parent_action:
        target["action"], target["call_id"] = parent_action, parent_call_id
    else:
        target["action"], target["call_id"] = child_action, child_call_id

    child_actions, child_actions_text = merge_subworker_actions(subworkers, active)
    if child_actions and (not parent_busy_own_tool or not parent_actions):
        target["actions"], target["actions_text"] = child_actions, child_actions_text
    elif parent_actions:
        target["actions"], target["actions_text"] = parent_actions, parent_actions_text
    else:
        target["actions"], target["actions_text"] = child_actions, child_actions_text

    active_model = str(active.get("model") or "")
    if chain_model_label is not None:
        target["model"] = chain_model_label(str(target.get("model") or ""), active_model)
    else:
        target["model"] = active_model

    if include_plan:
        child_plan = merge_subworker_plans(subworkers, active, sanitize_title=sanitize_title)
        extra_plan = (parent_plan or child_plan) if parent_busy_own_tool else (child_plan or parent_plan)
        target["plan"] = format_subworker_plan(subworkers, extra_plan=extra_plan, detailed=detailed)
        child_milestone = merge_subworker_milestones(subworkers, active, sanitize_title=sanitize_title)
        target["milestone"] = child_milestone or parent_milestone


def split_plan_sections(plan: str | None) -> tuple[str, str | None]:
    """Separate **子任务进度** header blocks from prose plan sections."""
    parts = (plan or "").split("\n\n")
    subworker_parts = [part for part in parts if part.startswith(_SUBWORKER_HEADER)]
    if not subworker_parts:
        return "", plan
    prose_parts = [part for part in parts if not part.startswith(_SUBWORKER_HEADER)]
    return "\n\n".join(subworker_parts), "\n\n".join(prose_parts)


def reuse_plan_prose_translation(
    plan: str | None,
    plan_prose: str | None,
    localized_prose: str | None,
    previous: dict[str, Any],
    digest_fn: Callable[[str], str],
) -> str | None:
    """Keep cached plan_prose translation when only the subworker summary header changed."""
    if not plan or not plan_prose or localized_prose != plan_prose:
        return localized_prose
    sources = previous.get("_sources")
    if not isinstance(sources, dict) or sources.get("plan_prose") != digest_fn(plan_prose):
        return localized_prose
    _, prev_prose = split_plan_sections(previous.get("plan_text"))
    return prev_prose if isinstance(prev_prose, str) and prev_prose else localized_prose


def build_live_payload(
    detail: str | None,
    plan: str | None,
    milestone: str | None,
    displayed: dict[str, Any],
    *,
    stored_actions: str | None,
    digest_fn: Callable[[str], str],
    worker: str | None = None,
    queue_summary: str | None = None,
    carried: Sequence[str] | None = None,
    handoff_worker: str | None = None,
) -> dict[str, Any]:
    """Assemble live_translation JSON payload with source digests and handoff metadata."""
    sources = {
        key: digest_fn(text)
        for key, text in (("live_detail", detail), ("plan_text", plan), ("milestone", milestone))
        if text
    }
    _, plan_prose = split_plan_sections(plan)
    if plan_prose:
        sources["plan_prose"] = digest_fn(plan_prose)
    payload: dict[str, Any] = {**displayed, "_sources": sources}
    if stored_actions:
        payload["actions_text"] = stored_actions
    if worker:
        payload["_worker"] = worker
    if isinstance(queue_summary, str) and queue_summary.strip():
        payload["_queue_summary"] = queue_summary.strip()
    if carried:
        payload["_carried"], payload["_handoff_worker"] = sorted(set(carried)), handoff_worker or ""
    return payload


@dataclass(frozen=True)
class HandoffSnapshot:
    plan: str
    milestone: str
    actions_text: str
    preserve_snapshot: bool
    prev_translation_raw: str | None
    carried: tuple[str, ...]
    handoff_worker: str | None


def parse_meta(raw: str | None) -> dict[str, Any]:
    if not isinstance(raw, str) or not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except ValueError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def resolve_handoff_snapshot(
    db: Any,
    ticket: str,
    live: dict[str, Any],
    *,
    rebound: bool,
    normal_terminal_states: AbstractSet[str],
) -> HandoffSnapshot:
    """Carry over prior plan/milestone/actions across worker handoffs or transient telemetry gaps."""
    tool = str(live.get("action") or "")
    plan = str(live.get("plan") or "")
    milestone = str(live.get("milestone") or "")
    actions_text = str(live.get("actions_text") or "")
    worker = str(live.get("discovered_worker") or live.get("observed_worker") or "")
    terminal_state = str(live.get("worker_terminal_state") or "").strip().lower()

    row = db.execute(
        """SELECT c.live_translation, c.actions_text, l.plan_text, l.milestone
        FROM progress_cards c LEFT JOIN progress_live l USING(ticket)
        WHERE c.ticket=?""",
        (ticket,),
    ).fetchone()
    prev_raw, prev_actions_raw, prev_plan_raw, prev_milestone_raw = row or (None, None, None, None)
    prev_meta = parse_meta(prev_raw)
    prev_worker = str(prev_meta.get("_worker") or "")
    prev_plan = str(prev_plan_raw or "")
    prev_milestone = str(prev_milestone_raw or "")
    prev_actions = str(prev_actions_raw or "")

    normal_terminal = bool(
        worker and worker == live.get("terminal_worker") and terminal_state in normal_terminal_states
    )
    prev_carried_raw = prev_meta.get("_carried")
    prev_carried_tuple = tuple(str(item) for item in prev_carried_raw) if isinstance(prev_carried_raw, list) else ()
    prev_handoff_raw = prev_meta.get("_handoff_worker")
    prev_handoff_worker = str(prev_handoff_raw) if isinstance(prev_handoff_raw, str) else None

    if normal_terminal and not any((tool, plan, milestone, actions_text)) and prev_worker == worker:
        return HandoffSnapshot(plan, milestone, actions_text, True, prev_raw, prev_carried_tuple, prev_handoff_worker)

    abnormal_or_recovery = bool(
        live.get("upstream_network_error")
        or live.get("silent_stall")
        or (terminal_state and terminal_state not in normal_terminal_states)
    )
    if abnormal_or_recovery or live.get("queued") or prev_meta.get("_queue_summary"):
        return HandoffSnapshot(plan, milestone, actions_text, False, prev_raw, (), None)

    if prev_plan.startswith(_QUEUE_WAIT_PREFIX):
        prev_plan = ""

    effective_owner = "__owner__" if (not worker or normal_terminal) else worker
    prev_is_dispatch = prev_worker.startswith("dispatch:")
    cur_is_dispatch = worker.startswith("dispatch:")
    transient_unknown = bool(live.get("worker_activity_unknown"))
    is_handoff = bool(
        rebound
        or (cur_is_dispatch and worker != prev_worker and (live.get("worker_active") or transient_unknown))
        or (prev_is_dispatch and not worker)
        or (normal_terminal and prev_worker == worker and any((tool, plan, milestone, actions_text)))
    )
    continuing_handoff = bool(prev_carried_tuple and (prev_handoff_worker or "") == effective_owner)

    cur_sub, cur_prose = split_plan_sections(plan)
    _, prev_prose = split_plan_sections(prev_plan)
    prev_prose_str = prev_prose or ""

    if transient_unknown:
        carried_unknown = list(prev_carried_tuple) if continuing_handoff else []
        if cur_sub and not cur_prose and prev_prose_str:
            plan = f"{cur_sub}\n\n{prev_prose_str}"
            if (is_handoff or continuing_handoff) and "plan_prose" not in carried_unknown:
                carried_unknown.append("plan_prose")
        elif not plan and prev_plan:
            plan = prev_plan
            if (is_handoff or continuing_handoff) and "plan" not in carried_unknown:
                carried_unknown.append("plan")
        if not milestone and prev_milestone:
            milestone = prev_milestone
            if (is_handoff or continuing_handoff) and "milestone" not in carried_unknown:
                carried_unknown.append("milestone")
        if not actions_text and not tool and prev_actions:
            actions_text = prev_actions
            if (is_handoff or continuing_handoff) and "actions_text" not in carried_unknown:
                carried_unknown.append("actions_text")
        if is_handoff or continuing_handoff:
            owner_ref = effective_owner if carried_unknown else None
            return HandoffSnapshot(plan, milestone, actions_text, False, prev_raw, tuple(carried_unknown), owner_ref)
        return HandoffSnapshot(plan, milestone, actions_text, False, prev_raw, prev_carried_tuple, prev_handoff_worker)

    if not (is_handoff or continuing_handoff):
        return HandoffSnapshot(plan, milestone, actions_text, False, prev_raw, (), None)

    prev_carried = set(prev_carried_tuple)
    carried: list[str] = []
    if is_handoff or "plan_prose" in prev_carried or "plan" in prev_carried:
        if cur_sub and not cur_prose and prev_prose_str:
            plan = f"{cur_sub}\n\n{prev_prose_str}"
            carried.append("plan_prose")
        elif not plan and prev_prose_str:
            plan = prev_prose_str
            carried.append("plan")
        elif not plan and prev_plan and cur_is_dispatch and not normal_terminal:
            plan = prev_plan
            carried.append("plan")

    if (is_handoff or "milestone" in prev_carried) and not milestone and prev_milestone:
        milestone = prev_milestone
        carried.append("milestone")

    if (is_handoff or "actions_text" in prev_carried) and not actions_text and not tool and prev_actions:
        actions_text = prev_actions
        carried.append("actions_text")

    return HandoffSnapshot(
        plan,
        milestone,
        actions_text,
        False,
        prev_raw,
        tuple(carried),
        effective_owner if carried else None,
    )
