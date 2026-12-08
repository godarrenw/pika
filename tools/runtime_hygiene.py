"""Bounded local maintenance for Pika's live databases, logs and media."""

from contextlib import closing, ExitStack
import errno
import fcntl
import gc
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import time
import uuid

if __package__:
    from . import private_config
    from . import orca_reaper, pika_observability as observability, state_files
    from .sqlite_utils import connect
else:
    import private_config
    import orca_reaper
    import pika_observability as observability
    import state_files
    from sqlite_utils import connect


PRIVATE = private_config.HOME / ".pika-feishu"
MEDIA_RESERVATION_BATCH = 64
WAL_TRUNCATE_BYTES = 16 * 1024 * 1024
MESSAGE_ID = re.compile(r"(?<![A-Za-z0-9_])om_[A-Za-z0-9_-]{1,125}")


def _database(path, *, read_only=False):
    if not stat.S_ISREG(path.lstat().st_mode):
        raise OSError("SQLite state must be a regular file")
    mode = "ro" if read_only else "rw"
    return connect(path.absolute().as_uri() + "?mode=" + mode, uri=True, timeout=0)


def _checkpoint(path, dry_run):
    started = time.monotonic()
    wal = path.with_name(path.name + "-wal")
    try:
        info = wal.lstat()
        if not stat.S_ISREG(info.st_mode):
            raise OSError("WAL must be a regular file")
        size = info.st_size
    except FileNotFoundError:
        size = 0
    result = {"wal_bytes": size, "mx_frame": None, "backfilled": None, "busy": None}
    if not dry_run:
        with closing(_database(path)) as db:
            busy, frames, backfilled = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
            result.update(mx_frame=frames, backfilled=backfilled, busy=busy, passive=[busy, frames, backfilled])
            if size > WAL_TRUNCATE_BYTES and not busy and frames == backfilled:
                truncate = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                result.update(truncate=list(truncate), busy=truncate[0])
    result["elapsed_ms"] = round((time.monotonic() - started) * 1000, 3)
    return result


def _rotate(path, limit, dry_run):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_size <= limit:
        return None
    if dry_run:
        return info.st_size
    flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    with observability.regular_file(path, flags) as log:
        fcntl.flock(log, fcntl.LOCK_EX | fcntl.LOCK_NB)
        current = os.fstat(log.fileno())
        if current.st_size <= limit or current.st_ino != info.st_ino or current.st_dev != info.st_dev:
            return None
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".pika-rotate-", delete=False) as archive:
            temp = Path(archive.name)
            try:
                remaining = min(current.st_size, observability.MAX_LOG_BYTES)
                log.seek(current.st_size - remaining)
                while remaining:
                    chunk = log.read(min(remaining, 256 * 1024))
                    if not chunk:
                        return None
                    archive.write(chunk)
                    remaining -= len(chunk)
                archive.flush()
                end = os.fstat(log.fileno())
                if (end.st_size, end.st_mtime_ns) != (current.st_size, current.st_mtime_ns):
                    return None
                os.fsync(archive.fileno())
                observability.advance_archives(path)
                os.replace(temp, path.with_name(f"{path.name}.1"))
                latest = os.fstat(log.fileno())
                active = path.lstat()
                if (latest.st_size, latest.st_mtime_ns) != (end.st_size, end.st_mtime_ns) or (
                    active.st_dev,
                    active.st_ino,
                ) != (latest.st_dev, latest.st_ino):
                    return None
                os.ftruncate(log.fileno(), 0)
                return end.st_size
            finally:
                temp.unlink(missing_ok=True)


def _media_references(value, ids, paths):
    if isinstance(value, dict):
        for item in value.values():
            _media_references(item, ids, paths)
    elif isinstance(value, list):
        for item in value:
            _media_references(item, ids, paths)
    elif isinstance(value, str):
        ids.update(MESSAGE_ID.findall(value))
        if value.startswith("/"):
            paths.add(value)


def _active_media(db):
    ids, paths = set(), set()
    active = """SELECT mid,event FROM inbox WHERE state IS NULL OR state NOT IN ('done','linked')"""
    for mid, event in db.execute(active):
        if mid:
            ids.add(mid)
        if event:
            _media_references(json.loads(event), ids, paths)
    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "work" in tables:
        columns = {row[1] for row in db.execute("PRAGMA table_info(work)")}
        if "parent" in columns:
            query = """SELECT child.mid FROM work child JOIN inbox parent ON child.parent=parent.ticket
                WHERE parent.state IS NULL OR parent.state NOT IN ('done','linked')"""
            ids.update(mid for (mid,) in db.execute(query) if mid)
            if "supplement_sources" in tables:
                query = """SELECT source.media FROM supplement_sources source JOIN work child USING(ticket)
                    JOIN inbox parent ON child.parent=parent.ticket
                    WHERE parent.state IS NULL OR parent.state NOT IN ('done','linked')"""
                for (media,) in db.execute(query):
                    if media:
                        _media_references(json.loads(media), ids, paths)
    return ids, paths


def _media_candidates(fd, cutoff, *, dirname=None):
    with os.scandir(fd) as entries:
        for entry in entries:
            try:
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode) and dirname is None:
                    child = os.open(entry.name, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
                    try:
                        yield from _media_candidates(child, cutoff, dirname=entry.name)
                    finally:
                        os.close(child)
                elif stat.S_ISREG(info.st_mode) and info.st_mtime < cutoff:
                    yield dirname, entry.name, info
            except FileNotFoundError:
                continue


def _unchanged_file(fd, name, expected):
    try:
        current = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return stat.S_ISREG(current.st_mode) and (
        current.st_dev,
        current.st_ino,
        current.st_size,
        current.st_mtime_ns,
        current.st_ctime_ns,
    ) == (expected.st_dev, expected.st_ino, expected.st_size, expected.st_mtime_ns, expected.st_ctime_ns)


def _reserve_media(db, media, descriptors, candidates, dry_run):
    # Renaming reserves the old inode before a callback can reuse the original path.
    reserved = []
    with db:
        db.execute("BEGIN" if dry_run else "BEGIN IMMEDIATE")
        ids, paths = _active_media(db)
        for dirname, name, info in candidates:
            fd = descriptors[dirname]
            directory = media if dirname is None else media / dirname
            if (
                fd is None
                or dirname in ids
                or name in ids
                or str(directory) in paths
                or str(directory / name) in paths
                or not _unchanged_file(fd, name, info)
            ):
                continue
            target = name
            if not dry_run:
                target = ".pika-expired-" + uuid.uuid4().hex
                try:
                    os.rename(name, target, src_dir_fd=fd, dst_dir_fd=fd)
                except FileNotFoundError:
                    continue
            reserved.append((fd, target, info.st_size))
    return reserved


def _clean_media(private, media, cutoff, dry_run):
    flags = os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW
    try:
        fd = os.open(media, flags)
    except FileNotFoundError:
        return 0, 0
    try:
        candidates = list(_media_candidates(fd, cutoff))
        if not candidates:
            return 0, 0
        removed, size = 0, 0
        with closing(_database(private / "bridge.sqlite", read_only=dry_run)) as db:
            media = media.resolve()
            for start in range(0, len(candidates), MEDIA_RESERVATION_BATCH):
                batch = candidates[start : start + MEDIA_RESERVATION_BATCH]
                with ExitStack() as dirs:
                    descriptors = {None: fd}
                    for dirname, _, _ in batch:
                        if dirname in descriptors:
                            continue
                        try:
                            child = os.open(dirname, flags, dir_fd=fd)
                        except FileNotFoundError:
                            descriptors[dirname] = None
                        else:
                            descriptors[dirname] = child
                            dirs.callback(os.close, child)
                    for child, name, length in _reserve_media(db, media, descriptors, batch, dry_run):
                        if not dry_run:
                            try:
                                os.unlink(name, dir_fd=child)
                            except FileNotFoundError:
                                continue
                        removed += 1
                        size += length
        return removed, size
    finally:
        os.close(fd)


def _maintain_logs(private, limit, dry_run, report):
    limit = min(limit, observability.MAX_LOG_BYTES)
    active = {private / name for name in observability.LEGACY_LOGS}
    active.update(
        path
        for path, _ in observability.managed_logs(private)
        if not observability.archive_number(path) and path.name not in observability.STRUCTURED_LOGS
    )
    # Structured appenders use rename rotation. Legacy appenders keep the active inode.
    for path in sorted(active):
        name = str(path.relative_to(private))
        try:
            size = _rotate(path, limit, dry_run)
            if size is not None:
                report["rotated_logs"][name] = size
        except OSError as exc:
            report["errors"][name] = type(exc).__name__
    _, report["pruned_logs"] = observability.prune_log_budget(
        private, cap=observability.TOTAL_LOG_BYTES, trim_active=True, dry_run=dry_run
    )


def _tighten_private_permissions(private, dry_run, errors=None):
    """Tighten private directories to 0700 and regular files to 0600 without following symlinks."""
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    try:
        root_fd = os.open(private, dir_flags)
    except OSError as exc:
        if exc.errno in (errno.ENOENT, errno.ELOOP, errno.ENOTDIR):
            return []
        raise
    tightened = []

    def _record_error(rel, exc):
        if errors is not None:
            errors[f"permissions:{rel}"] = type(exc).__name__

    def _scan_dir(dir_fd, prefix):
        with os.scandir(dir_fd) as it:
            entries = sorted(it, key=lambda entry: entry.name)
        child_names = []
        for entry in entries:
            rel = entry.name if not prefix else f"{prefix}/{entry.name}"
            try:
                if entry.is_dir(follow_symlinks=False):
                    child_names.append(entry.name)
                elif entry.is_file(follow_symlinks=False):
                    if state_files.tighten_mode(entry.name, 0o600, is_dir=False, dry_run=dry_run, dir_fd=dir_fd):
                        tightened.append(rel)
            except OSError as exc:
                _record_error(rel, exc)
        return child_names

    max_open_stack_fds = 16
    stack = []

    def _open_frame_fd(frame_idx):
        anchor = frame_idx
        while anchor >= 0 and stack[anchor][0] is None:
            anchor -= 1
        if anchor < 0:
            raise OSError(errno.EBADF, "missing anchor directory descriptor")
        if anchor == frame_idx:
            return stack[anchor][0], False
        cur = stack[anchor][0]
        opened = False
        try:
            for pos in range(anchor + 1, frame_idx + 1):
                nxt = os.open(stack[pos][4], dir_flags, dir_fd=cur)
                if opened:
                    os.close(cur)
                cur = nxt
                opened = True
            return cur, True
        except BaseException:
            if opened:
                os.close(cur)
            raise

    try:
        try:
            if state_files.tighten_fd(root_fd, 0o700, is_dir=True, dry_run=dry_run):
                tightened.append(".")
        except OSError as exc:
            _record_error(".", exc)
        try:
            root_children = _scan_dir(root_fd, "")
        except OSError as exc:
            _record_error(".", exc)
            root_children = []
        stack.append([root_fd, "", root_children, 0, ""])
        root_fd = None

        while stack:
            frame = stack[-1]
            dir_fd, prefix, child_names, idx, _ = frame
            if idx >= len(child_names):
                stack.pop()
                if dir_fd is not None:
                    os.close(dir_fd)
                continue
            name = child_names[idx]
            frame[3] = idx + 1
            rel = name if not prefix else f"{prefix}/{name}"
            parent_idx = len(stack) - 1
            try:
                parent_fd, close_parent_fd = _open_frame_fd(parent_idx)
            except OSError as exc:
                if exc.errno not in (errno.ENOENT, errno.ELOOP, errno.ENOTDIR):
                    _record_error(prefix or ".", exc)
                stack.pop()
                if frame[0] is not None:
                    os.close(frame[0])
                continue
            try:
                try:
                    child_fd = os.open(name, dir_flags, dir_fd=parent_fd)
                except OSError as exc:
                    if exc.errno not in (errno.ENOENT, errno.ELOOP, errno.ENOTDIR):
                        _record_error(rel, exc)
                    continue
            finally:
                if close_parent_fd:
                    os.close(parent_fd)
            try:
                try:
                    if state_files.tighten_fd(child_fd, 0o700, is_dir=True, dry_run=dry_run):
                        tightened.append(rel)
                except OSError as exc:
                    _record_error(rel, exc)
                try:
                    sub_children = _scan_dir(child_fd, rel)
                except OSError as exc:
                    _record_error(rel, exc)
                    os.close(child_fd)
                    continue
                if len(stack) >= max_open_stack_fds and frame[0] is not None:
                    # Keep open ancestor descriptors bounded to a constant; stack[0] stays open as root anchor.
                    os.close(frame[0])
                    frame[0] = None
                stack.append([child_fd, rel, sub_children, 0, name])
            except BaseException:
                os.close(child_fd)
                raise
    finally:
        if root_fd is not None:
            try:
                os.close(root_fd)
            except OSError:
                pass
        while stack:
            fd, _, _, _, _ = stack.pop()
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
    return sorted(tightened)


def run_hygiene_cycle(
    *,
    private_dir=PRIVATE,
    media_dir=None,
    max_log_bytes=5 * 1024 * 1024,
    media_ttl_days=7,
    dry_run=False,
    reap_orca=True,
):
    """Try each maintenance operation independently and report completed work."""
    private = Path(private_dir).absolute()
    media = Path(media_dir).absolute() if media_dir is not None else private / "media"
    started = time.monotonic()
    report = {
        "checkpoints": {},
        "rotated_logs": {},
        "pruned_logs": {},
        "tightened_permissions": [],
        "media_files": 0,
        "media_bytes": 0,
        "gc_collected": 0,
        "errors": {},
        "dry_run": bool(dry_run),
    }
    try:
        if private.is_dir():
            report["tightened_permissions"] = _tighten_private_permissions(private, dry_run, report["errors"])
    except OSError as exc:
        report["errors"]["permissions"] = type(exc).__name__
    try:
        if dry_run:
            _maintain_logs(private, max_log_bytes, True, report)
        elif private.is_dir():
            with observability.log_lock(private):
                _maintain_logs(private, max_log_bytes, False, report)
    except OSError as exc:
        report["errors"]["logs"] = type(exc).__name__
    logger = (
        None
        if dry_run
        else observability.Observability("hygiene", private_dir=private, total_log_bytes=observability.TOTAL_LOG_BYTES)
    )
    for database in private.glob("*.sqlite"):
        try:
            check = _checkpoint(database, dry_run)
            report["checkpoints"][database.name] = check
            if logger is not None:
                logger.emit(
                    "wal.checkpoint",
                    outcome="busy" if check["busy"] else "ok",
                    duration_ms=check["elapsed_ms"],
                    inputs={"database": database.name, **check},
                )
        except (OSError, sqlite3.Error) as exc:
            report["errors"][database.name] = type(exc).__name__
            if logger is not None:
                logger.emit(
                    "wal.checkpoint",
                    level="ERROR",
                    outcome="error",
                    inputs={"database": database.name, "error_type": type(exc).__name__},
                )
    try:
        report["media_files"], report["media_bytes"] = _clean_media(
            private, media, time.time() - media_ttl_days * 86400, dry_run
        )
    except (OSError, sqlite3.Error, ValueError, RecursionError) as exc:
        report["errors"]["media"] = type(exc).__name__
    if reap_orca:
        try:
            report["orca_reaper"] = orca_reaper.reap(private_dir=private, dry_run=dry_run)
        except Exception as exc:
            report["errors"]["orca_reaper"] = type(exc).__name__
    if not dry_run:
        report["gc_collected"] = gc.collect()
    report["elapsed_ms"] = round((time.monotonic() - started) * 1000, 2)
    return report
