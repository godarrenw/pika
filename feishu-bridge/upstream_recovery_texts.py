"""Stage labels and recovery prompt templates for upstream Feishu recovery."""

from __future__ import annotations

import sqlite3
from typing import Any


UPSTREAM_RETRY_WAITING = "上游出现临时网络波动，将在 10 秒后自动续跑重试（1/2）"
UPSTREAM_RETRIED = "已自动续跑原窗口，正在继续处理"
UPSTREAM_RETRIED_SWITCHED = "已切换代理节点并自动续跑原窗口，正在继续处理"
UPSTREAM_FALLBACK = "上游持续波动，已自动切换 Codex / Magpie 兜底链路继续处理"
UPSTREAM_FUSED = "自动续跑与 Codex / Magpie 兜底已停止，网络仍未恢复，可点击换模型重试或回复继续。"
UPSTREAM_FUSED_REPLY = "自动续跑与 Codex / Magpie 兜底已停止，网络仍未恢复，可回复继续。"
UPSTREAM_UNCERTAIN = "自动恢复的投递结果待确认，请先核对原窗口再换模型重试。"
UPSTREAM_UNCERTAIN_REPLY = "自动恢复的投递结果待确认，可回复继续。"
SILENT_STALL_RETRY_WAITING = "窗口未产生有效回复，将在 5 秒后自动压缩上下文并续跑重试（1/2）"
SILENT_STALL_RETRIED = "已自动压缩上下文并续跑原窗口，正在继续处理"
SILENT_STALL_RETRIED_NO_COMPACT = "已自动续跑原窗口（未确认上下文压缩），正在继续处理"
SILENT_STALL_MANUAL_COMPACT_QUEUED = "原窗口已手动续跑，自动重试已撤销，压缩仍在 Orca 队列。"
SILENT_STALL_FALLBACK = "原窗口重试仍无输出，已自动切换新窗口继续处理"
SILENT_STALL_FUSED = "自动压缩续跑与新窗口重投均未产生有效回复，已停止自动重试，可点击换模型重试或回复继续。"
SILENT_STALL_FUSED_REPLY = "自动压缩续跑与新窗口重投均未产生有效回复，已停止自动重试，可回复继续。"
SILENT_STALL_INTERRUPTED_REPLY = "处理未产生有效回复，请回复继续。"

UPSTREAM_BLUE_STAGES = frozenset(
    {
        UPSTREAM_RETRY_WAITING,
        UPSTREAM_RETRIED,
        UPSTREAM_RETRIED_SWITCHED,
        UPSTREAM_FALLBACK,
        SILENT_STALL_RETRY_WAITING,
        SILENT_STALL_RETRIED,
        SILENT_STALL_RETRIED_NO_COMPACT,
        SILENT_STALL_FALLBACK,
    }
)
UPSTREAM_ORANGE_STAGES = frozenset(
    {
        UPSTREAM_FUSED,
        UPSTREAM_FUSED_REPLY,
        UPSTREAM_UNCERTAIN,
        UPSTREAM_UNCERTAIN_REPLY,
        SILENT_STALL_FUSED,
        SILENT_STALL_FUSED_REPLY,
    }
)


def build_retry_prompt(
    ticket: str,
    reason: str,
    generation: int,
    *,
    did_compact: bool = False,
    switched: bool = False,
) -> str:
    """Build the same-window retry prompt for attempt 1."""
    if reason == "silent_stall":
        note = "已先执行 /compact 压缩上下文，" if did_compact else ""
        lead = f"飞书收件 {ticket}/静默恢复1。上次窗口未产生有效回复（outputTokens=0），{note}请自动续跑原任务。"
    else:
        note = "已切换代理出口节点，" if switched else ""
        lead = f"飞书收件 {ticket}/网络恢复1。上次因网络中断，{note}请自动续跑原任务。"
    return (
        f"{lead}先核对已完成的动作并读取 updates 合并补充。执行 bridge.py 写操作时"
        f"设置 PIKA_WORK_GENERATION={generation}，完成后用 bridge.py reply {ticket} 回复飞书。"
    )


def build_fallback_prompt(ticket: str, reason: str, generation: int, base_prompt: str) -> str:
    """Build the fallback-window prompt for attempt 2."""
    lead = (
        f"飞书收件 {ticket}/静默恢复2。原窗口重试后仍未产生有效输出，已切换新窗口接续原任务。"
        if reason == "silent_stall"
        else f"飞书收件 {ticket}/网络恢复2。原窗口因网络中断，请接续原任务。"
    )
    return (
        f"{lead}先核对已有产物和已完成的外部操作，读取 updates 合并最新补充。"
        f"执行 bridge.py 写操作时设置 PIKA_WORK_GENERATION={generation}。"
        f"完成后用 bridge.py reply {ticket} 回复飞书。\n" + base_prompt
    )


def recovery_schema(db: sqlite3.Connection) -> None:
    """Create or migrate the upstream_recoveries table and lifecycle triggers."""
    db.execute("""CREATE TABLE IF NOT EXISTS upstream_recoveries(
        ticket TEXT PRIMARY KEY, stage TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
        next_retry_at REAL NOT NULL DEFAULT 0, fallback_session TEXT, updated_at REAL NOT NULL,
        failed_turn TEXT, request_id TEXT, prompt TEXT, delivery_generation INTEGER, owner_turn TEXT,
        reason TEXT NOT NULL DEFAULT 'network_error', compacted INTEGER NOT NULL DEFAULT 0,
        retry_worker TEXT, compact_operation_id TEXT, node_switched INTEGER NOT NULL DEFAULT 0)""")
    columns = {column[1] for column in db.execute("PRAGMA table_info(upstream_recoveries)")}
    for column, ddl in (
        ("owner_turn", "TEXT"),
        ("reason", "TEXT NOT NULL DEFAULT 'network_error'"),
        ("compacted", "INTEGER NOT NULL DEFAULT 0"),
        ("retry_worker", "TEXT"),
        ("compact_operation_id", "TEXT"),
        ("node_switched", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if column not in columns:
            db.execute(f"ALTER TABLE upstream_recoveries ADD COLUMN {column} {ddl}")
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='clear_terminal_upstream_recovery'").fetchone():
        db.execute("DROP TRIGGER clear_terminal_upstream_recovery")
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_closed_upstream_recovery
        AFTER UPDATE OF state ON inbox WHEN NEW.state IN ('done','linked','dead_letter')
        BEGIN DELETE FROM upstream_recoveries WHERE ticket=NEW.ticket; END""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS suspend_private_upstream_recovery
        AFTER UPDATE OF state ON inbox WHEN NEW.state='owner_only'
        BEGIN UPDATE upstream_recoveries SET stage='superseded',next_retry_at=0,request_id=NULL,prompt=NULL
              WHERE ticket=NEW.ticket; END""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_deleted_upstream_recovery
        AFTER DELETE ON inbox
        BEGIN DELETE FROM upstream_recoveries WHERE ticket=OLD.ticket; END""")


def fused_card_text(controls: Any, uncertain: bool, *, reason: str = "network_error") -> str:
    """Return final fused/uncertain progress card stage text."""
    if uncertain:
        return UPSTREAM_UNCERTAIN if controls else UPSTREAM_UNCERTAIN_REPLY
    if reason == "silent_stall":
        return SILENT_STALL_FUSED if controls else SILENT_STALL_FUSED_REPLY
    return UPSTREAM_FUSED if controls else UPSTREAM_FUSED_REPLY


def retried_stage_text(reason: str, *, compacted: bool = False, switched: bool = False) -> str:
    """Return card stage text after delivering a retry."""
    if reason == "silent_stall":
        return SILENT_STALL_RETRIED if compacted else SILENT_STALL_RETRIED_NO_COMPACT
    return UPSTREAM_RETRIED_SWITCHED if switched else UPSTREAM_RETRIED


def restored_stage_text(
    stage: str,
    reason: str,
    compacted: int,
    node_switched: int,
    pending_stages: tuple[str, ...],
) -> str | None:
    """Return active card stage text when restoring a non-fused recovery card."""
    if stage in pending_stages:
        return SILENT_STALL_RETRY_WAITING if reason == "silent_stall" else UPSTREAM_RETRY_WAITING
    if stage == "manual_compaction_pending":
        return SILENT_STALL_MANUAL_COMPACT_QUEUED
    if stage == "retried":
        return retried_stage_text(reason, compacted=(compacted == 1), switched=bool(node_switched))
    if stage == "fallback_dispatched":
        return SILENT_STALL_FALLBACK if reason == "silent_stall" else UPSTREAM_FALLBACK
    return None
