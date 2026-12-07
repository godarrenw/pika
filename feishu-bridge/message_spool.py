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


def receive(bridge, event, start, wake, *, recall=False):
    bridge.check_intake()
    received_ms = time.time_ns() // 1_000_000
    path = directory(bridge)
    # Keep subsequent messages and recalls behind already buffered messages.
    try:
        with closing(_frames(path)) as entries:
            buffered = next(entries, None) is not None
    except OSError as exc:
        raise RuntimeError(f"Feishu could not inspect the local intake queue ({type(exc).__name__})") from None
    try:
        if not buffered:
            if recall:
                bridge.accept_aux_frame(bridge.feishu_direct.RECALL_EVENT, event)
            else:
                bridge.receive_message_frame(event, start, wake)
            return
    except sqlite3.OperationalError as exc:
        if not bridge_store.is_lock_error(exc):
            raise
    except bridge.IntakeBusy:
        pass
    if not recall and not bridge.bufferable_message(event, start, received_ms, bridge.config()):
        return
    try:
        path.mkdir(mode=0o700, exist_ok=True)
        state_files.fsync_directory(path.parent)
        target = path / f"{time.time_ns():020d}-{secrets.token_hex(8)}.json"
        state_files.atomic_write_json(target, [event, start, received_ms, recall], mode=0o600)
    except (OSError, ValueError) as exc:
        # The SDK logs the exception string, including any paths on an OSError.
        raise RuntimeError(f"Feishu intake could not be persisted ({type(exc).__name__})") from None
    bridge._aux_wake.set()


def drain(bridge, db, wake):
    try:
        return _drain(bridge, db, wake)
    except OSError as exc:
        # Leave the file queued for the next pass after a filesystem failure.
        print("Feishu buffered message replay failed:", type(exc).__name__, file=sys.stderr, flush=True)
        return False


def _drain(bridge, db, wake):
    directory_path = directory(bridge)
    names = heapq.nsmallest(32, _frames(directory_path))
    for name in names:
        if bridge.stopping():
            return False
        path = directory_path / name
        try:
            event, start, received_ms, recall = json.loads(path.read_bytes())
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
        # If interrupted here, reprocessing hits the inbox or auxiliary dedupe key.
        path.unlink()
    return bool(names)
