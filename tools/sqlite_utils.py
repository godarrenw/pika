from collections.abc import Mapping
from contextlib import closing
import sqlite3
from pathlib import Path

if __package__:
    from . import state_files
else:
    import state_files


def connect(*args, **kwargs):
    db = sqlite3.connect(*args, **kwargs)
    try:
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("PRAGMA cache_size=-4000")
    except BaseException:
        db.close()
        raise
    return db


def local_reader(path, *, timeout=5):
    uri = Path(path).absolute().as_uri()
    try:
        return connect(uri + "?mode=ro", uri=True, timeout=timeout)
    except sqlite3.OperationalError as exc:
        if str(exc) != "unable to open database file":
            raise
    db = connect(uri + "?mode=rw", uri=True, timeout=timeout)
    try:
        db.execute("PRAGMA query_only=ON")
    except BaseException:
        db.close()
        raise
    return db


def _milliseconds(value):
    if type(value) is not int or not 0 <= value <= 2**31 - 1:
        raise ValueError("timeout_ms must be a non-negative 32-bit integer")
    return value


def open_reader(path, timeout_ms=5000):
    """Open an existing database read-only, including any committed WAL frames."""
    timeout = _milliseconds(timeout_ms) / 1000
    return connect(Path(path).absolute().as_uri() + "?mode=ro", uri=True, timeout=timeout)


def open_writer(path, profile="critical", timeout_ms=15000):
    """Open a WAL writer. Maintenance uses the same durability as critical state."""
    synchronous = {"critical": "FULL", "cache": "NORMAL", "maintenance": "FULL"}
    if profile not in synchronous:
        raise ValueError(f"Unknown writer profile: {profile!r}")
    timeout_ms = _milliseconds(timeout_ms)
    db = connect(path, timeout=timeout_ms / 1000)
    try:
        db.execute(f"PRAGMA busy_timeout={timeout_ms}")
        mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        if mode.lower() != "wal":
            raise sqlite3.OperationalError(f"Could not enable WAL (journal_mode={mode})")
        db.execute(f"PRAGMA synchronous={synchronous[profile]}")
        db.execute("PRAGMA foreign_keys=ON")
        # Apple SQLite needs the writer to initialize WAL sidecars before
        # mode=ro can inspect a newly created, still-empty database.
        db.execute("PRAGMA schema_version").fetchone()
        text = str(path)
        if text != ":memory:" and not text.startswith("file:"):
            base = Path(path)
            for suffix in ("", "-wal", "-shm"):
                state_files.tighten_mode(base.with_name(base.name + suffix), 0o600)
        return db
    except BaseException:
        db.close()
        raise


def migrate_schema(conn, target_version, steps):
    """Apply steps keyed by destination user_version in one transaction.

    Pass a version-to-step mapping, (version, step) pairs, or an ordered
    sequence of steps starting at version 1. Each step is a SQL statement or
    a callable taking conn. Callbacks must use execute/executemany and leave
    transaction control to this function (executescript implicitly commits).
    Version numbers can be sparse, e.g. release dates. Return the final version.
    """
    if type(target_version) is not int or not 0 <= target_version <= 2**31 - 1:
        raise ValueError("Invalid target schema version")
    conn.execute("BEGIN IMMEDIATE")
    try:
        current = conn.execute("PRAGMA user_version").fetchone()[0]
        if current > target_version:
            raise ValueError(f"Refusing to downgrade schema from {current} to {target_version}")
        if current < target_version:
            if isinstance(steps, Mapping):
                migrations = steps
            else:
                migrations = {}
                for ordinal, item in enumerate(steps, start=1):
                    version, step = item if isinstance(item, (tuple, list)) else (ordinal, item)
                    if version in migrations:
                        raise ValueError(f"Duplicate migration for version {version}")
                    migrations[version] = step
            if target_version not in migrations:
                raise ValueError(f"Missing migration for target version {target_version}")
            for version in sorted(migrations):
                if current < version <= target_version:
                    step = migrations[version]
                    if callable(step):
                        step(conn)
                    else:
                        conn.execute(step)
            conn.execute(f"PRAGMA user_version={target_version}")
        conn.execute("COMMIT")
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    return target_version


def check_sqlite_runtime_safety():
    """Report potential WAL-reset exposure by upstream runtime version.

    Vendor builds may carry additional backports. See sqlite.org/wal.html#walresetbug.
    """
    version = sqlite3.sqlite_version_info
    fixed_patch = {(3, 44): 6, (3, 50): 7}.get(version[:2])
    patched_branch = fixed_patch is not None and version[2] >= fixed_patch
    return {
        "sqlite_version": ".".join(map(str, version)),
        "wal_reset_exposed": (3, 7, 0) <= version < (3, 51, 3) and not patched_branch,
    }


def quick_check_db(path, timeout_ms=5000):
    """Return whether an existing database passes PRAGMA quick_check."""
    try:
        with closing(open_reader(path, timeout_ms)) as db:
            return [row[0] for row in db.execute("PRAGMA quick_check")] == ["ok"]
    except sqlite3.DatabaseError:
        return False
