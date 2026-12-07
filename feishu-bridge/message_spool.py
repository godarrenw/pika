"""Keep WebSocket messages durable when the bridge SQLite writer is busy."""

from contextlib import closing
import heapq
import json
import os
import secrets
import sqlite3
import sys
import time

import bridge_store
from tools import state_files

_REPLAY_RECEIPT = "message_spool_receipt"


def directory(bridge):
    return bridge.PRIVATE / "message-spool"


def prepare(bridge):
    path = directory(bridge)
    path.mkdir(mode=0o700, exist_ok=True)
    # The listener's process lock excludes writers during startup. These files
    # were interrupted before publication and never acknowledged.
    for staging in path.glob(".pika-write-*.tmp"):
        staging.unlink(missing_ok=True)


def _frames(path):
    try:
        with os.scandir(path) as entries:
            for item in entries:
                if item.name.endswith(".json"):
                    yield item.name
    except FileNotFoundError:
        return


class MessageIntake:
    """The native SDK calls one intake writer serially under the listener process lock."""

    def __init__(self, bridge, start, wake, cleanup_pending=None):
        self.bridge = bridge
        self.start = start
        self.wake = wake
        self.path = directory(bridge)
        self.cleanup_pending = cleanup_pending if cleanup_pending is not None else set()
        self.sequence: int | None = None

    def receive(self, event, *, recall=False):
        bridge = self.bridge
        bridge.check_intake()
        received_ms = time.time_ns() // 1_000_000
        # Keep subsequent messages and recalls behind already buffered messages.
        try:
            with closing(_frames(self.path)) as entries:
                buffered = any(name not in self.cleanup_pending for name in entries)
        except OSError as exc:
            raise RuntimeError(f"Feishu could not inspect the local intake queue ({type(exc).__name__})") from None
        try:
            if not buffered:
                if recall:
                    bridge.accept_aux_frame(bridge.feishu_direct.RECALL_EVENT, event)
                else:
                    bridge.receive_message_frame(event, self.start, self.wake)
                return
        except sqlite3.OperationalError as exc:
            if not bridge_store.is_retryable_write_error(exc):
                raise
        except bridge.IntakeBusy:
            pass
        if not recall and not bridge.bufferable_message(event, self.start, received_ms, bridge.config()):
            return
        try:
            self.path.mkdir(mode=0o700, exist_ok=True)
            state_files.fsync_directory(self.path.parent)
            if self.sequence is None:
                # Start after every pending frame, including ones from an earlier listener.
                prefixes = (name.removesuffix(".json").split("-", 1)[0] for name in _frames(self.path))
                self.sequence = max(
                    (int(prefix) for prefix in prefixes if prefix.isascii() and prefix.isdecimal()), default=0
                )
            self.sequence += 1
            target = self.path / f"{self.sequence:020d}-{secrets.token_hex(16)}.json"
            state_files.atomic_write_json(target, [event, self.start, received_ms, recall], mode=0o600)
        except (OSError, ValueError) as exc:
            # The SDK logs the exception string, including any paths on an OSError.
            raise RuntimeError(f"Feishu intake could not be persisted ({type(exc).__name__})") from None
        bridge._aux_wake.set()


def drain(bridge, db, wake, cleanup_pending):
    try:
        return _drain(bridge, db, wake, cleanup_pending)
    except OSError as exc:
        # Leave the file queued for the next pass after a filesystem failure.
        print("Feishu buffered message replay failed:", type(exc).__name__, file=sys.stderr, flush=True)
        return False


def _drain(bridge, db, wake, cleanup_pending):
    directory_path = directory(bridge)
    cleanup_pending.update(
        name for (name,) in db.execute("SELECT id FROM intake_frames WHERE kind=?", (_REPLAY_RECEIPT,))
    )
    removed = [name for name in cleanup_pending if _try_unlink(directory_path / name)]
    names = heapq.nsmallest(32, (name for name in _frames(directory_path) if name not in cleanup_pending))
    replayed = False
    for name in names:
        if bridge.stopping():
            break
        path = directory_path / name
        try:
            event, start, received_ms, recall = json.loads(path.read_bytes())
            if not (
                isinstance(event, dict) and type(start) is int and type(received_ms) is int and type(recall) is bool
            ):
                raise ValueError("Malformed buffered message")
        except (ValueError, TypeError):
            path.rename(path.with_suffix(".invalid"))
            print("Feishu recovery found an unreadable buffered message", file=sys.stderr, flush=True)
            replayed = True
            continue
        try:
            if recall:
                bridge.persist_frame(db, bridge.feishu_direct.RECALL_EVENT, event)
            else:
                bridge.accept_message(db, event, start, wake, received_ms=received_ms)
        except bridge.IntakeBusy:
            # Let the auxiliary consumer make room, then resume from disk.
            break
        # This consumer records the receipt before it dispatches auxiliary
        # actions. Keep it until the file is gone, even after auxiliary expiry.
        with db:
            db.execute(
                """INSERT OR IGNORE INTO intake_frames(kind,id,payload,state,stamp)
                VALUES (?,?,'','replayed',0)""",
                (_REPLAY_RECEIPT, name),
            )
        cleanup_pending.add(name)
        replayed = True
        if _try_unlink(path, report=True):
            removed.append(name)
    if removed:
        state_files.fsync_directory(directory_path)
        with db:
            db.executemany(
                "DELETE FROM intake_frames WHERE kind=? AND id=?", [(_REPLAY_RECEIPT, name) for name in removed]
            )
        cleanup_pending.difference_update(removed)
    return replayed


def _try_unlink(path, *, report=False):
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        if report:
            print("Feishu buffered message cleanup deferred:", type(exc).__name__, file=sys.stderr, flush=True)
        return False
    return True
