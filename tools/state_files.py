"""Durable local state files for POSIX filesystems."""

import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import stat


def fsync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path, data, *, mode=None):
    """Replace a file in an existing directory. Preserve permissions by default.

    A stable, per-destination staging name lets the next writer discard an
    interrupted write without scanning the directory. The directory lock
    serializes staging among writers, including after process death.
    """
    path = Path(path)
    key = hashlib.sha256(os.fsencode(path.name)).hexdigest()
    temp = path.with_name(f".pika-write-{key}.tmp")
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        try:
            previous = path.lstat().st_mode
        except FileNotFoundError:
            previous = None
        if previous is not None and not stat.S_ISREG(previous):
            raise ValueError(f"Expected a regular file at {path}")
        if mode is None:
            mode = 0o600 if previous is None else stat.S_IMODE(previous)
        temp.unlink(missing_ok=True)
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fchmod(stream.fileno(), mode)
                os.fsync(stream.fileno())
            os.replace(temp, path)
            os.fsync(directory)
        finally:
            temp.unlink(missing_ok=True)
    finally:
        os.close(directory)


def atomic_write_json(path, data, *, mode=None):
    encoded = json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    atomic_write_bytes(path, encoded.encode("utf-8"), mode=mode)


def _fix_tail(stream, path):
    """With the append lock held, return (file changed, quarantine path)."""
    end = stream.seek(0, os.SEEK_END)
    if not end:
        return False, None
    stream.seek(end - 1)
    if stream.read(1) == b"\n":
        return False, None

    # Only an unterminated line needs scanning. Large records can span blocks.
    pos = end
    while pos:
        start = max(0, pos - 65536)
        stream.seek(start)
        newline = stream.read(pos - start).rfind(b"\n")
        if newline >= 0:
            pos = start + newline + 1
            break
        pos = start
    stream.seek(pos)
    tail = stream.read()
    try:
        json.loads(tail.decode("utf-8"))
    except (ValueError, RecursionError):
        digest = hashlib.sha256(tail).hexdigest()
        quarantine = path.with_name(f"{path.name}.quarantine-{digest}")
        atomic_write_bytes(quarantine, tail, mode=0o600)
        stream.truncate(pos)
        stream.seek(pos)
        return True, quarantine
    stream.write(b"\n")
    return True, None


def _open_log(path, *, create):
    flags = os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_CREAT
    fd = os.open(path, flags, 0o600)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise ValueError(f"Expected a regular log file at {path}")
    return os.fdopen(fd, "r+b")


def repair_jsonl_tail(path):
    """Recover an interrupted append before replay. Missing logs stay missing."""
    path = Path(path)
    try:
        stream = _open_log(path, create=False)
    except FileNotFoundError:
        return None
    with stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        changed, quarantine = _fix_tail(stream, path)
        if changed:
            stream.flush()
            os.fsync(stream.fileno())
        return quarantine


def locked_append_jsonl(path, record, *, return_stat=False):
    """Append one record. Return its quarantine path, or the locked stat if requested."""
    path = Path(path)
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    data = (line + "\n").encode("utf-8")
    with _open_log(path, create=True) as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        _, quarantine = _fix_tail(stream, path)
        stream.seek(0, os.SEEK_END)
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
        fsync_directory(path.parent)
        return os.fstat(stream.fileno()) if return_stat else quarantine


def open_private_append(path, *, encoding=None):
    """Open or create a regular private file for appending with mode 0600."""
    path = Path(path)
    fd = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError(f"Expected a regular file at {path}")
        if stat.S_IMODE(info.st_mode) != 0o600:
            os.fchmod(fd, 0o600)
        return os.fdopen(fd, "a", encoding=encoding) if encoding is not None else os.fdopen(fd, "ab")
    except BaseException:
        os.close(fd)
        raise


def tighten_fd(fd, expected_mode, *, is_dir=False, dry_run=False):
    """Tighten an already-opened directory or regular file descriptor."""
    info = os.fstat(fd)
    if is_dir and not stat.S_ISDIR(info.st_mode):
        return False
    if not is_dir and not stat.S_ISREG(info.st_mode):
        return False
    if stat.S_IMODE(info.st_mode) == expected_mode:
        return False
    if not dry_run:
        os.fchmod(fd, expected_mode)
    return True


def tighten_mode(path, expected_mode, *, is_dir=False, dry_run=False, dir_fd=None):
    """Tighten an existing file or directory mode without following symlinks."""
    flags = os.O_RDONLY | os.O_NOFOLLOW | (os.O_DIRECTORY if is_dir else os.O_NONBLOCK)
    try:
        fd = os.open(path, flags, dir_fd=dir_fd)
    except OSError as exc:
        if exc.errno in (errno.ENOENT, errno.ELOOP, errno.ENOTDIR):
            return False
        raise
    try:
        return tighten_fd(fd, expected_mode, is_dir=is_dir, dry_run=dry_run)
    finally:
        os.close(fd)
