"""Exercise real SQLite lock contention and Orca delivery recovery offline."""

import contextlib
import sqlite3
import subprocess
import threading
import time
from unittest.mock import Mock

import pytest

import bridge
import message_spool


@pytest.fixture
def inbox(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, "PRIVATE", tmp_path)
    monkeypatch.setattr(bridge, "_acks", Mock())
    monkeypatch.setattr(bridge, "config", lambda: {"group": bridge.JOINED, "owner_dm": True})
    received_ms = time.time_ns() // 1_000_000
    event = dict(
        type=bridge.EVENT,
        sender_type="user",
        sender_id=bridge.OWNER,
        chat_type="group",
        chat_id="oc_fixturegroup",
        message_type="text",
        message_id="om_buffered",
        mentions=[{"id": bridge.BOT}],
        content="synthetic inquiry",
        create_time=str(received_ms - 1000),
    )
    try:
        with contextlib.closing(bridge.open_bridge(busy_timeout=0)) as db:
            yield db, event, received_ms
    finally:
        bridge._store.close()


def test_locked_message_survives_restart_and_replay(inbox, monkeypatch):
    db, event, received_ms = inbox
    wake = threading.Event()
    start = received_ms - 2000
    path = message_spool.directory(bridge)
    db.execute("BEGIN IMMEDIATE")
    message_spool.receive(bridge, event, start, wake)
    message_spool.receive(bridge, event, start, wake)
    assert not wake.is_set()
    assert db.execute("SELECT mid FROM inbox").fetchall() == []
    files = list(path.glob("*.json"))
    assert len(files) == 2
    assert path.stat().st_mode & 0o777 == 0o700
    assert {file.stat().st_mode & 0o777 for file in files} == {0o600}
    frame = files[0].read_bytes()
    with contextlib.closing(bridge.open_bridge(busy_timeout=0)) as blocked:
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            message_spool.drain(bridge, blocked, wake)
    assert files[0].exists()
    db.rollback()

    # Reopen after a simulated restart and a 10-minute outage.
    bridge._store.close()
    monkeypatch.setattr(bridge.time, "time_ns", lambda: (received_ms + 600_000) * 1_000_000)
    message_spool.prepare(bridge)
    with contextlib.closing(bridge.open_bridge()) as resumed:
        assert message_spool.drain(bridge, resumed, wake)
        assert wake.is_set()
        # Simulate a crash after SQLite COMMIT but before deleting the frame.
        files[0].write_bytes(frame)
        assert message_spool.drain(bridge, resumed, wake)
        assert resumed.execute("SELECT mid,state FROM inbox").fetchall() == [("om_buffered", "intake")]
    assert list(path.glob("*.json")) == []
    assert bridge._acks.submit.call_count == 1


def test_buffered_recall_follows_message_and_ignores_unrelated_event(inbox, monkeypatch):
    db, event, received_ms = inbox
    wake = threading.Event()
    start = received_ms - 2000
    db.execute("BEGIN IMMEDIATE")
    message_spool.receive(bridge, event, start, wake)
    message_spool.receive(bridge, dict(event, sender_type="bot"), start, wake)
    recall = dict(event_id="recall-fixture", message_id=event["message_id"], chat_id=event["chat_id"])
    message_spool.receive(bridge, recall, start, wake, recall=True)
    assert len(list(message_spool.directory(bridge).glob("*.json"))) == 2
    db.rollback()
    assert message_spool.drain(bridge, db, wake)
    ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
    interrupted = Mock(return_value=True)
    monkeypatch.setattr(bridge, "interrupt_ticket", interrupted)
    assert bridge.drain_auxiliary_frame(db)
    assert db.execute("SELECT state FROM intake_frames WHERE id='recall-fixture'").fetchone() == ("done",)
    assert interrupted.call_args.args[1] == ticket


def test_spool_write_failure_is_reported_to_sdk_without_private_details(inbox, monkeypatch):
    db, event, received_ms = inbox
    monkeypatch.setattr(message_spool.state_files, "atomic_write_json", Mock(side_effect=OSError("private path")))
    monkeypatch.setattr(bridge, "health", Mock())
    db.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(RuntimeError, match=r"^Feishu intake could not be persisted \(OSError\)$"):
            message_spool.receive(bridge, event, received_ms - 2000, threading.Event())
    finally:
        db.rollback()
    assert db.execute("SELECT mid FROM inbox").fetchall() == []


def test_uncertain_delivery_recovers_after_old_attempt_limit(inbox, monkeypatch):
    db, event, received_ms = inbox
    assert bridge.record_live(db, event, bridge.JOINED, received_ms - 2000)
    ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
    session = "fixture-session"
    launch = Mock(
        side_effect=[subprocess.TimeoutExpired("orca", 40)]
        + [bridge.windows.WindowLaunchUncertain("fixture")] * 8
        + [session]
    )
    monkeypatch.setattr(bridge.windows, "materialize", launch)
    send = Mock()
    monkeypatch.setattr(bridge.windows, "send", send)
    monkeypatch.setattr(bridge.windows, "ensure_options", Mock())
    monkeypatch.setattr(bridge, "apply_saved_preference", Mock())
    monkeypatch.setattr(bridge, "assign_totem", Mock())
    monkeypatch.setattr(bridge, "resolve_work_packet", Mock(return_value=None))
    for _ in range(9):
        assert bridge.deliver(db, bridge.config()) == 0
        with db:
            db.execute("UPDATE inbox SET next_retry_at=0")
    assert db.execute("SELECT state,attempts FROM inbox").fetchone() == ("queued", 9)
    assert db.execute("SELECT id,state FROM intake_frames").fetchall() == [(ticket + "/pending", "pending")]
    send.assert_not_called()
    assert bridge.deliver(db, bridge.config()) == 1
    assert db.execute("SELECT delivered FROM preclaim_dispatch").fetchone() == (1,)
    send.assert_called_once()
    assert send.call_args.args[0] == session
    assert send.call_args.args[1].startswith(f"飞书收件 {ticket}/0。")
    notice = Mock()
    monkeypatch.setattr(bridge.progress, "request", notice)
    assert bridge.drain_auxiliary_frame(db)
    assert db.execute("SELECT state,payload FROM intake_frames").fetchone() == ("done", "")
    notice.assert_not_called()


def test_uncertainty_alerts_owner_before_and_after_exhausting_retries(inbox, monkeypatch, capsys):
    db, event, received_ms = inbox
    assert bridge.record_live(db, event, bridge.JOINED, received_ms - 2000)
    ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
    send = Mock(side_effect=[subprocess.TimeoutExpired("notice", 15), {}, {}])
    monkeypatch.setattr(bridge.progress, "request", send)
    monkeypatch.setattr(bridge, "schedule_typing_cleanup", Mock())
    monkeypatch.setattr(bridge, "release_task_totem", Mock())
    failure = bridge.windows.WindowLaunchUncertain("private launch marker")
    for _ in range(4):
        bridge.record_failure(db, ticket, failure)
    assert bridge.drain_auxiliary_frame(db)
    state, attempts, error, delay = db.execute(
        "SELECT state,attempts,last_error,retry_at-stamp FROM intake_frames"
    ).fetchone()
    assert (state, attempts, error) == ("pending", 1, "TimeoutExpired")
    assert delay >= 4
    with db:
        db.execute("UPDATE intake_frames SET retry_at=0")
    assert bridge.drain_auxiliary_frame(db)
    for _ in range(14):
        bridge.record_failure(db, ticket, failure)
    assert db.execute("SELECT state,attempts,last_error FROM inbox").fetchone() == (
        "dead_letter",
        18,
        "WindowLaunchUncertain",
    )
    assert bridge.drain_auxiliary_frame(db)
    assert db.execute("SELECT DISTINCT state,payload FROM intake_frames").fetchall() == [("done", "")]
    first, retry, last = [call.args[0] for call in send.call_args_list]
    assert first == retry
    for argv in (first, last):
        assert argv[argv.index("--user-id") + 1] == bridge.OWNER
        assert event["content"] not in " ".join(argv)
        assert event["chat_id"] not in argv
    assert any("正在核对并重试" in arg for arg in first)
    assert any("自动重试已停止" in arg for arg in last)
    assert first[first.index("--idempotency-key") + 1] != last[last.index("--idempotency-key") + 1]
    assert "private launch marker" not in capsys.readouterr().err


def test_timeout_handoff_reconciles_with_history_without_resending(inbox, monkeypatch):
    db, event, received_ms = inbox
    assert bridge.record_live(db, event, bridge.JOINED, received_ms - 2000)
    ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
    bridge.choices.schema(db)
    monkeypatch.setattr(bridge.windows, "ensure_options", Mock())
    send = Mock(side_effect=subprocess.TimeoutExpired("orca", 40))
    monkeypatch.setattr(bridge.windows, "send", send)
    monkeypatch.setattr(
        bridge.windows, "cli", Mock(return_value={"chats": [{"id": "fixture", "lastAsked": "newer turn"}]})
    )
    with pytest.raises(subprocess.TimeoutExpired):
        bridge.hand_to_chat(db, ticket, "fixture", "prompt")
    assert db.execute("SELECT retry FROM handoffs WHERE ticket=?", (ticket,)).fetchone() == (None,)
    body = {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": f"飞书收件 {ticket}/0。prompt"}]}
    monkeypatch.setattr(
        bridge.telemetry, "_read_history", Mock(return_value={"items": [{"body": body}], "hasOlder": False})
    )
    bridge.hand_to_chat(db, ticket, "fixture", "prompt")
    send.assert_called_once()
