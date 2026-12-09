"""Cross-check `orca bot work list` workers against live `orca worktree ps` sessions."""

from __future__ import annotations

import math
import re
import shlex
import time


def _timestamp(value):
    try:
        value = float(value) if not isinstance(value, bool) else 0
    except (ValueError, TypeError):
        return None
    if not math.isfinite(value) or value <= 0:
        return None
    return value / 1000 if value >= 1e12 else value


def fetch_live_agents(orca_fn, timeout, probe_errors):
    """Fetch local `worktree ps` agents, returning an empty list on probe errors."""
    try:
        payload = orca_fn("worktree", "ps", local=True, timeout=timeout)
    except probe_errors:
        return []
    worktrees = payload.get("worktrees") if isinstance(payload, dict) else None
    if not isinstance(worktrees, list):
        return []
    agents = []
    for worktree in worktrees:
        if not isinstance(worktree, dict):
            continue
        worktree_agents = worktree.get("agents")
        if not isinstance(worktree_agents, list):
            continue
        for agent in worktree_agents:
            if isinstance(agent, dict):
                agents.append(agent)
    return agents


def _agent_is_working(agent):
    main = agent.get("mainAgent")
    main_state = main.get("state") if isinstance(main, dict) else None
    return agent.get("state") == "working" or main_state == "working"


def _agent_ids(agent):
    ids = set()
    for key in ("orcaSessionId", "dispatchId", "sessionId"):
        val = agent.get(key)
        if isinstance(val, str) and val:
            ids.add(val)
    address = agent.get("address")
    if isinstance(address, str) and address:
        ids.add(address)
        if address.startswith("orca_session_id:"):
            ids.add(address.split(":", 1)[1])
    return ids


def _agent_matches_worker(agent, item):
    if not _agent_is_working(agent):
        return False
    item_ids = {
        val
        for key in ("id", "dispatchId", "sessionId", "orcaSessionId")
        for val in (item.get(key),)
        if isinstance(val, str) and val
    }
    if item_ids & _agent_ids(agent):
        return True
    pane_key = agent.get("paneKey")
    if isinstance(pane_key, str) and any(iid in pane_key for iid in item_ids):
        return True
    title = item.get("title")
    if not isinstance(title, str) or not title:
        return False
    item_agent = item.get("agent")
    agent_type = agent.get("agentType")
    if isinstance(item_agent, str) and item_agent and isinstance(agent_type, str) and agent_type:
        if item_agent != agent_type:
            return False
    activity = agent.get("activity")
    activity_title = activity.get("title") if isinstance(activity, dict) else None
    return title in (agent.get("taskTitle"), agent.get("displayName"), activity_title)


def live_activity_timestamp(item, live_agents, now):
    """Return the most recent valid activity timestamp (seconds) for a matching working session."""
    best = None
    for agent in live_agents:
        if not _agent_matches_worker(agent, item):
            continue
        main = agent.get("mainAgent")
        candidates = (
            agent.get("updatedAt"),
            main.get("stateStartedAt") if isinstance(main, dict) else None,
            agent.get("stateStartedAt"),
        )
        for raw in candidates:
            ts = _timestamp(raw)
            if ts is not None and ts <= now and (best is None or ts > best):
                best = ts
    return best


def inspect_workers(
    *,
    orca_fn,
    timestamp_fn,
    delivered_fn,
    issue_cls,
    result_cls,
    probe_errors,
    timeout,
    stuck_after,
    now,
    stale_after,
):
    """Inspect `bot work list` workers, cross-checking `worktree ps` before flagging stuck."""
    command = ("bot", "work", "list", "--bot", "pika")
    items = orca_fn(*command, local=True, timeout=timeout)["items"]
    now_is_live = now is None
    reference_now = time.time() if now_is_live else now
    issues = []
    stale = 0
    status = "ok"
    live_agents = None
    for item in items:
        state = item.get("state")
        last = timestamp_fn(item.get("progressUpdatedAt")) or timestamp_fn(item.get("startedAt"))
        stuck = state == "working" and last is not None and reference_now - last >= stuck_after
        if stuck:
            if live_agents is None:
                live_agents = fetch_live_agents(orca_fn, timeout, probe_errors)
                if now_is_live:
                    reference_now = time.time()
            live_last = live_activity_timestamp(item, live_agents, reference_now)
            if live_last is not None:
                last = max(last, live_last)
                stuck = reference_now - last >= stuck_after
        unknown = state == "working" and (last is None or last > reference_now)
        if state not in {"failed", "unverifiable"} and not stuck and not unknown:
            continue
        if state in {"failed", "unverifiable"} and delivered_fn(item.get("dispatchId") or item.get("id")):
            continue
        if state in {"failed", "unverifiable"} and last is not None and reference_now - last >= stale_after:
            stale += 1
            continue
        identifier = str(item["id"])
        if not re.fullmatch(r"[a-zA-Z0-9_.:-]{1,128}", identifier):
            raise ValueError("invalid worker id")
        if unknown:
            reason, label = "unknown_time", "时间戳缺失、无效或在未来，进度待核实"
            if status == "ok":
                status = "degraded"
        else:
            status = "failed"
            reason = "stuck" if stuck else state
            label = (
                f"已 {int((reference_now - last) // 60)} 分钟没有进度"
                if stuck
                else {"failed": "失败", "unverifiable": "失联"}[state]
            )
        issues.append(
            issue_cls(
                f"{reason}:{identifier}",
                f"Worker {identifier} {label}。",
                shlex.join(["orca", *command, "--environment", "local", "--json"]),
            )
        )
    summary = f"检查 {len(items)} 个 worker，{len(issues)} 个需要关注。"
    if stale:
        summary += f"（另有 {stale} 个超过 24 小时的旧失败已归档，不计入告警）"
    return result_cls(status, summary, issues)
