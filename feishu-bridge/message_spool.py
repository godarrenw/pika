"""Keep WebSocket messages durable when the bridge SQLite writer is busy."""

from contextlib import closing
import heapq
import json
import os
import sqlite3
import sys
import time

import bridge_store
from tools import state_files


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
            target = self.path / f"{self.sequence:020d}.json"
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
    for name in tuple(cleanup_pending):
        try:
            (directory_path / name).unlink(missing_ok=True)
        except OSError:
            continue
        cleanup_pending.remove(name)
    names = heapq.nsmallest(32, (name for name in _frames(directory_path) if name not in cleanup_pending))
    for name in names:
        if bridge.stopping():
            return False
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
            continue
        try:
            if recall:
                bridge.persist_frame(db, bridge.feishu_direct.RECALL_EVENT, event)
            else:
                bridge.accept_message(db, event, start, wake, received_ms=received_ms)
        except bridge.IntakeBusy:
            # Let the auxiliary consumer make room, then resume from disk.
            return False
        # The SQLite commit is already durable. Retry cleanup without replaying
        # the file on every pass. After restart, SQLite deduplicates any replay.
        try:
            path.unlink()
        except OSError as exc:
            cleanup_pending.add(name)
            print("Feishu buffered message cleanup deferred:", type(exc).__name__, file=sys.stderr, flush=True)
    return bool(names)
