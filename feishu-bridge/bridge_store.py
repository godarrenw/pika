"""Bridge SQLite connection lifetimes and cached configuration reads."""

import contextlib
import copy
import json
import os
import sqlite3
import threading
import time

from tools import sqlite_utils


def is_lock_error(exc):
    return isinstance(exc, sqlite3.OperationalError) and any(word in str(exc).lower() for word in ("locked", "busy"))


def is_retryable_write_error(exc):
    code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
    return is_lock_error(exc) or code in (sqlite3.SQLITE_FULL, sqlite3.SQLITE_IOERR)


def remaining_ms(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise sqlite3.OperationalError("bridge database busy: deadline exceeded")
    return min(int(remaining * 1000), 2**31 - 1)


class Connection(sqlite3.Connection):
    """Keep SQLite lock waits within the callback's absolute monotonic deadline."""

    deadline = None

    def limit_wait(self):
        if self.deadline is not None:
            super().execute(f"PRAGMA busy_timeout={remaining_ms(self.deadline)}")

    def execute(self, *args, **kwargs):
        self.limit_wait()
        return super().execute(*args, **kwargs)

    def executemany(self, *args, **kwargs):
        self.limit_wait()
        return super().executemany(*args, **kwargs)

    def commit(self):
        self.limit_wait()
        return super().commit()

    def __exit__(self, exc_type, exc_value, traceback):
        if exc_type is None and self.in_transaction:
            try:
                self.limit_wait()
            except BaseException:
                self.rollback()
                raise
        return super().__exit__(exc_type, exc_value, traceback)


def schema_version(db, target):
    current = db.execute("PRAGMA user_version").fetchone()[0]
    if current > target:
        raise ValueError(f"Refusing to downgrade schema from {current} to {target}")
    return current


def open_database(path, version, steps, *, timeout, deadline=None):
    # timeout=0 allows uncontended statements and immediately rejects contention.
    end = deadline
    if end is None and timeout > 0:
        end = time.monotonic() + timeout
    # Concurrent first opens can hit SQLITE_BUSY immediately when both try to
    # enable WAL. Start a fresh transaction for that race, retaining the original end.
    while True:
        try:
            return _open_once(path, version, steps, timeout, end, deadline)
        except sqlite3.OperationalError as exc:
            if not is_lock_error(exc) or end is None:
                raise
            remaining = end - time.monotonic()
            if remaining <= 0.001:
                raise
            time.sleep(min(0.005, remaining))


def _open_once(path, version, steps, timeout, open_deadline, operation_deadline):
    # A thread-local cache can be finalized by the thread that collects its owner.
    db = sqlite3.connect(path, timeout=0, factory=Connection, check_same_thread=False)
    try:
        wait_ms = remaining_ms(open_deadline) if open_deadline is not None else int(timeout * 1000)
        db.execute(f"PRAGMA busy_timeout={wait_ms}")
        db.deadline = open_deadline
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
            raise sqlite3.OperationalError("bridge database requires WAL")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("PRAGMA cache_size=-8000")
        if schema_version(db, version) < version:
            sqlite_utils.migrate_schema(db, version, steps)
        db.deadline = operation_deadline
        if operation_deadline is None:
            db.execute(f"PRAGMA busy_timeout={int(timeout * 1000)}")
        return db
    except BaseException:
        db.close()
        raise


class _ResidentConnection:
    def __init__(self, key, db):
        self.key = key
        self.db = db

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db = None

    def __del__(self):
        self.close()


class ResidentStore:
    """A worker owns one idle connection. Nested borrowers get a separate transaction."""

    def __init__(self):
        self.local = threading.local()

    @contextlib.contextmanager
    def borrow(self, path, opener, version, *, deadline=None):
        if getattr(self.local, "active", False):
            with contextlib.closing(opener(deadline=deadline)) as db:
                yield db
            return
        cached = getattr(self.local, "cached", None)
        if cached:
            try:
                info = path.stat()
                matches = cached.key == (path, info.st_dev, info.st_ino)
            except FileNotFoundError:
                matches = False
            if not matches:
                self.close()
                cached = None
        if cached is None:
            db = opener(deadline=deadline)
            try:
                info = path.stat()
            except BaseException:
                db.close()
                raise
            self.local.cached = _ResidentConnection((path, info.st_dev, info.st_ino), db)
        else:
            db = cached.db
        self.local.active = True
        try:
            db.deadline = deadline
            if deadline is None:
                db.execute("PRAGMA busy_timeout=15000")
            if cached:
                schema_version(db, version)
            yield db
        finally:
            self.local.active = False
            db.deadline = None
            if db.in_transaction:
                db.rollback()

    def close(self):
        cached = getattr(self.local, "cached", None)
        if cached:
            self.local.cached = None
            cached.close()


class ConfigCache:
    def __init__(self):
        self.lock = threading.Lock()
        self.key = self.value = None

    @staticmethod
    def key_for(path, info):
        return path, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns

    def read(self, path):
        with self.lock:
            try:
                key = self.key_for(path, path.stat())
                if self.key != key:
                    with path.open() as stream:
                        value = json.load(stream)
                        self.key = self.key_for(path, os.fstat(stream.fileno()))
                        self.value = value
                return copy.deepcopy(self.value)
            except FileNotFoundError:
                self.key = self.value = None
                return {}
