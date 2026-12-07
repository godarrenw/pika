"""Exercise real SQLite lock contention and Orca delivery recovery offline."""

import contextlib
from concurrent.futures import ThreadPoolExecutor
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
    intake = message_spool.MessageIntake(bridge, start, wake)
    path = message_spool.directory(bridge)
    db.execute("BEGIN IMMEDIATE")
    intake.receive(event)
    intake.receive(event)
    assert not wake.is_set()
    assert db.execute("SELECT mid FROM inbox").fetchall() == []
    files = list(path.glob("*.json"))
    assert len(files) == 2
    assert path.stat().st_mode & 0o777 == 0o700
    assert {file.stat().st_mode & 0o777 for file in files} == {0o600}
    frame = files[0].read_bytes()
    with contextlib.closing(bridge.open_bridge(busy_timeout=0)) as blocked:
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            message_spool.drain(bridge, blocked, wake, set())
    assert files[0].exists()
    db.rollback()

    # Reopen after a simulated restart and a 10-minute outage.
    bridge._store.close()
    monkeypatch.setattr(bridge.time, "time_ns", lambda: (received_ms + 600_000) * 1_000_000)
    message_spool.prepare(bridge)
    with contextlib.closing(bridge.open_bridge()) as resumed:
        assert message_spool.drain(bridge, resumed, wake, set())
        assert wake.is_set()
        # Simulate a crash after SQLite COMMIT but before deleting the frame.
        files[0].write_bytes(frame)
        assert message_spool.drain(bridge, resumed, wake, set())
        assert resumed.execute("SELECT mid,state FROM inbox").fetchall() == [("om_buffered", "intake")]
    assert list(path.glob("*.json")) == []
    assert bridge._acks.submit.call_count == 1


def test_buffered_recall_follows_message_and_ignores_unrelated_event(inbox, monkeypatch):
    db, event, received_ms = inbox
    wake = threading.Event()
    start = received_ms - 2000
    intake = message_spool.MessageIntake(bridge, start, wake)
    db.execute("BEGIN IMMEDIATE")
    intake.receive(event)
    intake.receive(dict(event, sender_type="bot"))
    recall = dict(event_id="recall-fixture", message_id=event["message_id"], chat_id=event["chat_id"])
    intake.receive(recall, recall=True)
    assert len(list(message_spool.directory(bridge).glob("*.json"))) == 2
    db.rollback()
    assert message_spool.drain(bridge, db, wake, set())
    with db:
        db.execute("UPDATE work SET owner_chat='fixture-session'")
    stop = Mock()
    monkeypatch.setattr(bridge.windows, "send", stop)
    assert bridge.drain_auxiliary_frame(db)
    assert db.execute("SELECT state FROM intake_frames WHERE id='recall-fixture'").fetchone() == ("done",)
    assert db.execute("SELECT state FROM inbox").fetchone() == ("done",)
    assert db.execute("SELECT count(*) FROM pending_interrupts").fetchone() == (0,)
    intake.receive(recall, recall=True)
    assert not bridge.drain_auxiliary_frame(db)
    stop.assert_called_once()
    assert stop.call_args.args[0] == "fixture-session"


@pytest.mark.parametrize("shift_ms", [1, -30_000])
def test_buffered_topic_order_survives_clock_shift_and_new_writer(inbox, monkeypatch, shift_ms):
    db, event, received_ms = inbox
    wake = threading.Event()
    start = received_ms - 60_000
    db.execute("BEGIN IMMEDIATE")
    intake = message_spool.MessageIntake(bridge, start, wake)
    monkeypatch.setattr(bridge.time, "time_ns", lambda: received_ms * 1_000_000)
    intake.receive(event)
    monkeypatch.setattr(bridge.time, "time_ns", lambda: (received_ms + shift_ms) * 1_000_000)
    message_spool.MessageIntake(bridge, start, wake).receive(
        dict(event, sender_id="ou_fixturemember", message_id="om_reply", root_id=event["message_id"], mentions=[])
    )
    db.rollback()
    assert message_spool.drain(bridge, db, wake, set())
    assert db.execute("SELECT mid,state FROM inbox ORDER BY rowid").fetchall() == [
        ("om_buffered", "intake"),
        ("om_reply", "intake"),
    ]


def test_auxiliary_consumer_retries_after_sqlite_full(inbox, monkeypatch, capsys):
    db, event, received_ms = inbox
    wake = threading.Event()
    intake = message_spool.MessageIntake(bridge, received_ms - 2000, wake)
    db.execute("BEGIN IMMEDIATE")
    intake.receive(dict(event, content="x" * 512_000))
    db.rollback()
    worker = bridge.open_bridge()
    page_count = worker.execute("PRAGMA page_count").fetchone()[0]
    worker.execute(f"PRAGMA max_page_count={page_count}")
    monkeypatch.setattr(bridge, "open_bridge", lambda: worker)
    auxiliary = Mock()
    monkeypatch.setattr(bridge, "_aux_wake", auxiliary)
    monkeypatch.setattr(bridge, "stopping", lambda: wake.is_set())

    def restore_capacity(_timeout):
        assert db.execute("SELECT mid FROM inbox").fetchall() == []
        assert len(list(message_spool.directory(bridge).glob("*.json"))) == 1
        worker.execute("PRAGMA max_page_count=1073741823")

    auxiliary.wait.side_effect = restore_capacity
    bridge.drain_auxiliary(wake)
    auxiliary.wait.assert_called_once_with(4)
    assert db.execute("SELECT mid,state FROM inbox").fetchall() == [("om_buffered", "intake")]
    assert list(message_spool.directory(bridge).glob("*.json")) == []
    assert "Feishu intake replay deferred: SQLITE_FULL" in capsys.readouterr().err


def test_committed_spool_file_cannot_block_later_batches(inbox, monkeypatch):
    db, event, received_ms = inbox
    wake = threading.Event()
    cleanup_pending: set[str] = set()
    intake = message_spool.MessageIntake(bridge, received_ms - 2000, wake, cleanup_pending)
    path = message_spool.directory(bridge)
    db.execute("BEGIN IMMEDIATE")
    for index in range(34):
        intake.receive(dict(event, message_id=f"om_fixture{index}"))
    db.rollback()
    oldest = min(path.glob("*.json"))
    unlink = type(oldest).unlink

    def fail_oldest(file, *, missing_ok=False):
        if file == oldest:
            raise PermissionError("synthetic cleanup error")
        return unlink(file, missing_ok=missing_ok)

    with monkeypatch.context() as delayed:
        delayed.setattr(type(oldest), "unlink", fail_oldest)
        assert message_spool.drain(bridge, db, wake, cleanup_pending)
        assert message_spool.drain(bridge, db, wake, cleanup_pending)
        assert list(path.glob("*.json")) == [oldest]
        assert db.execute("SELECT mid FROM inbox ORDER BY rowid").fetchall() == [
            (f"om_fixture{index}",) for index in range(34)
        ]
        intake.receive(event)
        assert db.execute("SELECT state FROM inbox WHERE mid='om_buffered'").fetchone() == ("intake",)
    assert not message_spool.drain(bridge, db, wake, cleanup_pending)
    assert not oldest.exists()
    assert bridge._acks.submit.call_count == 35


def test_new_file_cannot_reuse_pending_cleanup_identity(inbox, monkeypatch):
    db, event, received_ms = inbox
    wake = threading.Event()
    start = received_ms - 2000
    cleanup_pending: set[str] = set()
    db.execute("BEGIN IMMEDIATE")
    message_spool.MessageIntake(bridge, start, wake).receive(event)
    oldest = next(message_spool.directory(bridge).glob("*.json"))
    writer = message_spool.MessageIntake(bridge, start, wake, cleanup_pending)
    b = dict(event, message_id="om_newroot")
    c = dict(event, sender_id="ou_fixturemember", message_id="om_followup", root_id="om_newroot", mentions=[])
    observed_backlog = threading.Event()
    removed_old_file = threading.Event()
    bufferable = bridge.bufferable_message
    unlink = type(oldest).unlink

    def wait_after_scan(frame, *args):
        if frame is b:
            observed_backlog.set()
            assert removed_old_file.wait(5)
        return bufferable(frame, *args)

    monkeypatch.setattr(bridge, "bufferable_message", wait_after_scan)
    with ThreadPoolExecutor(max_workers=1) as pool:
        root = pool.submit(writer.receive, b)
        try:
            assert observed_backlog.wait(5)
            db.rollback()

            def unlink_old(file, *, missing_ok=False):
                if file != oldest:
                    return unlink(file, missing_ok=missing_ok)
                if oldest.name not in cleanup_pending or not first_pass_done:
                    raise PermissionError("synthetic cleanup error")
                unlink(file, missing_ok=missing_ok)
                removed_old_file.set()
                root.result(timeout=5)
                writer.receive(c)

            first_pass_done = False
            monkeypatch.setattr(type(oldest), "unlink", unlink_old)
            assert message_spool.drain(bridge, db, wake, cleanup_pending)
            first_pass_done = True
            assert message_spool.drain(bridge, db, wake, cleanup_pending)
        finally:
            removed_old_file.set()
    assert db.execute("SELECT mid FROM inbox ORDER BY rowid").fetchall() == [
        ("om_buffered",),
        ("om_newroot",),
        ("om_followup",),
    ]
    assert not list(message_spool.directory(bridge).glob("*.json"))


def test_retained_recall_is_not_redispatched_after_auxiliary_expiry(inbox, monkeypatch):
    db, event, received_ms = inbox
    wake = threading.Event()
    intake = message_spool.MessageIntake(bridge, received_ms - 2000, wake)
    recall = dict(event_id="recall-fixture", message_id=event["message_id"], chat_id=event["chat_id"])
    db.execute("BEGIN IMMEDIATE")
    intake.receive(event)
    intake.receive(recall, recall=True)
    db.rollback()
    retained = max(message_spool.directory(bridge).glob("*.json"))
    unlink = type(retained).unlink

    def fail_recall_unlink(file, *, missing_ok=False):
        if file == retained:
            raise PermissionError("synthetic cleanup error")
        return unlink(file, missing_ok=missing_ok)

    with monkeypatch.context() as delayed:
        delayed.setattr(type(retained), "unlink", fail_recall_unlink)
        assert message_spool.drain(bridge, db, wake, set())
        with db:
            db.execute("UPDATE work SET owner_chat='fixture-session'")
        ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
        stop = Mock()
        delayed.setattr(bridge.windows, "send", stop)
        assert bridge.drain_auxiliary_frame(db)
        stop.assert_called_once()
        assert stop.call_args.args[0] == "fixture-session"
        assert f"请停止处理票据 {ticket}。" in stop.call_args.args[1]
        assert db.execute("SELECT state FROM inbox").fetchone() == ("done",)
        with db:
            bridge.expire_frames(db, time.time() + 2 * 86400)
        with contextlib.closing(bridge.open_bridge()) as restarted:
            assert not message_spool.drain(bridge, restarted, wake, set())
            assert not bridge.drain_auxiliary_frame(restarted)
            assert stop.call_count == 1
            assert restarted.execute("SELECT state,payload FROM intake_frames").fetchall() == [("replayed", "")]
    assert not message_spool.drain(bridge, db, wake, set())
    assert stop.call_count == 1
    assert db.execute("SELECT count(*) FROM intake_frames").fetchone() == (0,)
    assert not retained.exists()


def test_spool_write_failure_is_reported_to_sdk_without_private_details(inbox, monkeypatch):
    db, event, received_ms = inbox
    monkeypatch.setattr(message_spool.state_files, "atomic_write_json", Mock(side_effect=OSError("private path")))
    monkeypatch.setattr(bridge, "health", Mock())
    db.execute("BEGIN IMMEDIATE")
    try:
        with pytest.raises(RuntimeError, match=r"^Feishu intake could not be persisted \(OSError\)$"):
            message_spool.MessageIntake(bridge, received_ms - 2000, threading.Event()).receive(event)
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
    assert db.execute("SELECT kind,id,state FROM intake_frames").fetchall() == [
        (bridge.delivery_retry.DELIVERY_PENDING_NOTICE, ticket, "pending")
    ]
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
    assert db.execute("SELECT kind,id FROM intake_frames ORDER BY rowid").fetchall() == [
        ("delivery_pending_notice", ticket),
        ("delivery_failure_notice", ticket),
    ]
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


@pytest.mark.parametrize("accepted_in_queue", [False, True])
def test_timeout_handoff_reconciles_with_history_without_resending(inbox, monkeypatch, accepted_in_queue):
    db, event, received_ms = inbox
    assert bridge.record_live(db, event, bridge.JOINED, received_ms - 2000)
    ticket = db.execute("SELECT ticket FROM inbox").fetchone()[0]
    bridge.choices.schema(db)
    monkeypatch.setattr(bridge.windows, "ensure_options", Mock())
    send = Mock(side_effect=subprocess.TimeoutExpired("orca", 40))
    monkeypatch.setattr(bridge.windows, "send", send)
    summary = Mock(return_value={"chats": [{"id": "fixture", "lastAsked": f"飞书收件 {ticket}/0。prompt"}]})
    monkeypatch.setattr(bridge.windows, "cli", summary)
    with pytest.raises(subprocess.TimeoutExpired):
        bridge.hand_to_chat(db, ticket, "fixture", "prompt")
    assert db.execute("SELECT retry FROM handoffs WHERE ticket=?", (ticket,)).fetchone() == (None,)
    body = {"kind": "message", "role": "user", "blocks": [{"type": "text", "text": f"飞书收件 {ticket}/0。prompt"}]}
    history = Mock()
    monkeypatch.setattr(bridge.telemetry, "_read_history", history)
    page = {"queuedMessages": [{"messageId": "queue-item", "body": body}], "hasOlder": False}
    for state in (None, "pending", "unknown", "rejected"):
        page["submissions"] = [{"queuedMessageId": "queue-item", "dispatchState": state}] if state else []
        history.return_value = page
        with pytest.raises(bridge.delivery_retry.HandoffUncertain):
            bridge.hand_to_chat(db, ticket, "fixture", "prompt")
    if accepted_in_queue:
        page["submissions"] = [{"queuedMessageId": "queue-item", "dispatchState": "accepted"}]
    else:
        history.return_value = {"items": [{"body": body}], "hasOlder": False}
    bridge.hand_to_chat(db, ticket, "fixture", "prompt")
    summary.assert_not_called()
    send.assert_called_once()
