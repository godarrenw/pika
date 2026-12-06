"""Create rolling snapshots of a Pika state directory and restore into an isolated directory.

The source may be a private state directory or the bot root (including memory).
Run "python3 -m tools.state_backup create SOURCE BACKUPS" every fifteen minutes.
"""

import argparse
from contextlib import closing, contextmanager, ExitStack
from datetime import datetime, timedelta, timezone
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import tempfile
import time

if __package__:
    from .sqlite_utils import connect, open_reader
    from .state_files import atomic_write_json
else:
    from sqlite_utils import connect, open_reader
    from state_files import atomic_write_json


DATABASES = {".db", ".sqlite", ".sqlite3"}
DOCUMENTS = {".json", ".jsonl"}
STAMP = "%Y%m%dT%H%M%S.%fZ"
GENERATION = re.compile(r"generation-(\d{8}T\d{6}\.\d{6}Z)-([a-f0-9]{64})")


class _SourceChanged(RuntimeError):
    """A writer changed the collection while its read snapshots were being pinned."""


def _raise(error):
    raise error


def _inventory(source, backup):
    files = {}
    bot_root = (source / ".pika-feishu").is_dir() or (source / "feishu-bridge").is_dir()
    private = source / ".pika-feishu" if bot_root else source
    for base, children, names in os.walk(source, onerror=_raise):
        base = Path(base)
        children[:] = [
            name
            for name in children
            if name not in {".git", ".venv", "node_modules", "__pycache__"}
            and base / name != backup
            and not (base / name).is_symlink()
        ]
        if bot_root and base == source:
            children[:] = [name for name in children if name in {".pika-feishu", "memory"}]
            continue
        if (
            base == private
            and "media" in children
            and (bot_root or source.name == ".pika-feishu" or "bridge.sqlite" in names)
        ):
            children.remove("media")
        for name in names:
            path = base / name
            if path.suffix.lower() not in DATABASES | DOCUMENTS:
                continue
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                continue
            identity = (info.st_dev, info.st_ino, stat.S_IMODE(info.st_mode) & 0o777)
            if path.suffix.lower() in DOCUMENTS:
                identity += (info.st_size, info.st_mtime_ns, info.st_ctime_ns)
            files[path.relative_to(source)] = identity
    return files


@contextmanager
def _locked_directory(path, operation):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, operation)
        yield
    finally:
        os.close(fd)


def _sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _mkdir_durable(path):
    if not path.is_dir():
        _mkdir_durable(path.parent)
        path.mkdir(mode=0o700, exist_ok=True)
        path.chmod(0o700)
        _sync(path.parent)


def _sync_tree(directory):
    for base, _, names in os.walk(directory, topdown=False, onerror=_raise):
        for name in names:
            _sync(Path(base) / name)
        _sync(base)


def _digest(path):
    hash_value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            hash_value.update(block)
    return hash_value.hexdigest()


def _validate_file(path):
    if path.suffix.lower() in DATABASES:
        uri = path.absolute().as_uri() + "?mode=ro&immutable=1"
        try:
            with closing(connect(uri, uri=True, timeout=5)) as db:
                if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                    raise ValueError(f"SQLite quick_check failed for {path.name}")
        except sqlite3.DatabaseError as exc:
            raise ValueError(f"SQLite quick_check failed for {path.name}") from exc
    else:
        with path.open("r", encoding="utf-8") as stream:
            if path.suffix.lower() == ".json":
                json.load(stream)
            else:
                for line in stream:
                    if line.strip():
                        json.loads(line)


def _data_version(conn):
    return conn.execute("PRAGMA data_version").fetchone()[0]


def _backup_database(reader, dest):
    last_progress = time.monotonic()

    def check_busy(status, remaining, total):
        nonlocal last_progress
        # sqlite3 on Python 3.9 does not export SQLITE_BUSY or SQLITE_LOCKED.
        if status not in (5, 6):
            last_progress = time.monotonic()
        elif time.monotonic() - last_progress > 15:
            raise sqlite3.OperationalError("backup remained busy for 15 seconds")

    with tempfile.TemporaryDirectory(prefix=".backup-stage-", dir=dest.parent) as tmp:
        staging_path = Path(tmp) / dest.name
        with closing(connect(staging_path, timeout=5)) as staging_conn:
            reader.backup(staging_conn, pages=256, progress=check_busy)
            # The destination is new inside the unpublished generation.
            # Keep the staging database's WAL sidecars out of the snapshot.
            staging_conn.execute("VACUUM INTO ?", (str(dest),))


def _checkpointed_version(path):
    # A nonempty WAL or rollback journal can contain data absent from the
    # main file. Only allow an offline copy when both are absent or empty.
    versions = []
    for candidate in (path, Path(str(path) + "-wal"), Path(str(path) + "-journal")):
        try:
            info = candidate.lstat()
        except FileNotFoundError:
            if candidate == path:
                raise
            versions.append(None)
            continue
        if not stat.S_ISREG(info.st_mode) or (candidate != path and info.st_size):
            return None
        versions.append((info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
    return versions


def _media_prefix(entries):
    for private in (Path(".pika-feishu"), Path(".")):
        if (private / "bridge.sqlite").as_posix() in entries:
            return private / "media"
    return None


def _media_payload(value):
    try:
        return json.loads(value)
    except (ValueError, TypeError):
        # Keep malformed legacy rows in the database, with no attachment metadata to follow.
        return None


def _payload_media(payload):
    yield payload.get("media")
    for field in ("quoted_message", "quoted"):
        quote = payload.get(field)
        if isinstance(quote, dict):
            yield quote.get("media")
    supplements = payload.get("supplements")
    if isinstance(supplements, list):
        for item in supplements:
            if isinstance(item, dict):
                yield item.get("media")
                quote = item.get("quoted_message")
                if isinstance(quote, dict):
                    yield quote.get("media")


def _media_rows(db):
    terminal = "('done','dead_letter')"
    inbox = {row[1] for row in db.execute("PRAGMA table_info(inbox)")}
    work = {row[1] for row in db.execute("PRAGMA table_info(work)")}
    for table, column in (
        ("inbox", "event"),
        ("supplement_sources", "media"),
        ("supplement_quotes", "quote"),
        ("preclaim_dispatch", "payload"),
    ):
        if not {"ticket", column} <= {row[1] for row in db.execute(f"PRAGMA table_info({table})")}:
            continue
        query = f"SELECT ticket,{column} FROM {table} AS source WHERE {column} IS NOT NULL"
        if {"ticket", "state"} <= inbox:
            if table == "inbox":
                # Older rows with a NULL state may still need to resume.
                query += f" AND (state IS NULL OR state NOT IN {terminal})"
            else:
                query += f" AND NOT EXISTS (SELECT 1 FROM inbox WHERE ticket=source.ticket AND state IN {terminal})"
                if table in ("supplement_sources", "supplement_quotes") and {"ticket", "parent"} <= work:
                    query += f""" AND NOT EXISTS (SELECT 1 FROM work AS child JOIN inbox AS parent
                        ON child.parent=parent.ticket WHERE child.ticket=source.ticket AND parent.state IN {terminal})"""
        for ticket, value in db.execute(query):
            payload = _media_payload(value)
            if not isinstance(payload, dict):
                continue
            if table == "inbox":
                media = (payload.get("_media"),)
            elif table == "supplement_sources":
                media = (payload,)
            else:
                media = _payload_media(payload)
            yield table, column, ticket, payload, (item for item in media if isinstance(item, dict))


def _attachments(media, root):
    items = media.get("attachments")
    if not isinstance(items, list):
        return
    for item in items:
        raw = item.get("path") if isinstance(item, dict) else None
        if not isinstance(raw, str) or "\0" in raw:
            continue
        path = Path(raw)
        if path.is_relative_to(root):
            rel = path.relative_to(root)
            if rel.parts and ".." not in rel.parts:
                yield item, rel


def _copy_media(source, rel, dest):
    # The stored path comes from a job payload. Open every component without following links.
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            for name in rel.parts[:-1]:
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = child
            media = os.open(rel.name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=fd)
        except OSError as exc:
            if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.ELOOP):
                return None
            raise
        try:
            info = os.fstat(media)
            if not stat.S_ISREG(info.st_mode):
                return None
            dest.parent.mkdir(parents=True, exist_ok=True)
            with os.fdopen(media, "rb", closefd=False) as reader, dest.open("wb") as writer:
                shutil.copyfileobj(reader, writer)
            after = os.fstat(media)
            if (info.st_size, info.st_mtime_ns, info.st_ctime_ns) != (
                after.st_size,
                after.st_mtime_ns,
                after.st_ctime_ns,
            ):
                raise _SourceChanged("referenced media changed during capture")
        finally:
            os.close(media)
        mode = stat.S_IMODE(info.st_mode) & 0o777
        dest.chmod(mode)
        return mode
    finally:
        os.close(fd)


def _capture_media(source, files, prefix):
    root = source / prefix
    uri = (files / prefix.parent / "bridge.sqlite").as_uri() + "?mode=ro&immutable=1"
    with closing(connect(uri, uri=True, timeout=5)) as db:
        paths = {
            rel for _, _, _, _, media in _media_rows(db) for group in media for _, rel in _attachments(group, root)
        }
    entries = {}
    for rel in sorted(paths):
        dest = files / prefix / rel
        mode = _copy_media(source, prefix / rel, dest)
        if mode is not None:
            entries[(prefix / rel).as_posix()] = {
                "sha256": _digest(dest),
                "size": dest.stat().st_size,
                "mode": mode,
            }
    return entries


def _capture(source, backup, stage):
    inventory = _inventory(source, backup)
    if not inventory:
        raise ValueError(f"no SQLite or JSON state in {source}")
    files = stage / "files"
    readers = {}
    with ExitStack() as pinned, ExitStack() as observers:
        versions, checkpointed = {}, {}
        for rel, identity in sorted(inventory.items()):
            dest = files / rel
            dest.parent.mkdir(parents=True, exist_ok=True)
            if rel.suffix.lower() in DOCUMENTS:
                shutil.copyfile(source / rel, dest)
                dest.chmod(identity[2])
            else:
                # data_version is only comparable on the same connection. A
                # second connection observes commits while the first holds its
                # pinned read transaction (which cannot see those commits).
                path = source / rel
                try:
                    observer = observers.enter_context(closing(open_reader(path)))
                    version = _data_version(observer)
                    reader = pinned.enter_context(closing(open_reader(path)))
                    reader.execute("BEGIN")
                    reader.execute("SELECT rootpage FROM sqlite_master LIMIT 1").fetchone()
                    versions[observer] = version
                except sqlite3.OperationalError as exc:
                    # Some SQLite builds cannot open a clean WAL database
                    # read-only until its sidecars exist. Freeze its main file
                    # in private staging and verify the source stayed unchanged.
                    version = _checkpointed_version(path)
                    if str(exc) != "unable to open database file" or version is None:
                        raise
                    scratch = Path(pinned.enter_context(tempfile.TemporaryDirectory(dir=stage)))
                    offline = scratch / "checkpoint.db"
                    shutil.copyfile(path, offline)
                    with offline.open("rb") as stream:
                        header = stream.read(20)
                    if header[:16] != b"SQLite format 3\x00" or header[18:20] != b"\x02\x02":
                        raise
                    reader = pinned.enter_context(
                        closing(connect(offline.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=5))
                    )
                    checkpointed[path] = version
                readers[rel] = reader

        # All pinned database views and captured document bytes coexisted at
        # entry to this check. Retry the brief acquisition phase on a race.
        live_changed = any(_data_version(conn) != version for conn, version in versions.items())
        main_changed = any(_checkpointed_version(path) != version for path, version in checkpointed.items())
        if live_changed or main_changed or inventory != _inventory(source, backup):
            raise _SourceChanged("source changed while pinning the snapshot")
        observers.close()
        for rel, reader in readers.items():
            dest = files / rel
            _backup_database(reader, dest)
            dest.chmod(inventory[rel][2])
            reader.close()

    entries = {}
    for rel in sorted(inventory):
        path = files / rel
        _validate_file(path)
        entries[rel.as_posix()] = {"sha256": _digest(path), "size": path.stat().st_size, "mode": inventory[rel][2]}
    prefix = _media_prefix(entries)
    media_root = None
    if prefix is not None:
        entries.update(_capture_media(source, files, prefix))
        media_root = str(source / prefix)
    return entries, media_root


def _generations(backup):
    generations = []
    for path in backup.iterdir():
        match = GENERATION.fullmatch(path.name)
        if match and not path.is_symlink() and path.is_dir():
            try:
                created = datetime.strptime(match[1], STAMP).replace(tzinfo=timezone.utc)
            except ValueError:
                continue
            generations.append((created, path))
    return sorted(generations, reverse=True)


def _prune(backup, now, published):
    """Keep 96 quarter-hour buckets, the preceding seven UTC dates, and a fallback."""
    latest_slot = int(now.timestamp()) // 900
    first_day = now.date() - timedelta(days=7)
    slots, days = set(), set()
    generations = _generations(backup)
    retained = set()
    for index, (created, path) in enumerate(generations):
        slot = int(created.timestamp()) // 900
        day = created.date()
        keep = index < 2 or created > now or path == published
        if latest_slot - 96 < slot <= latest_slot and slot not in slots:
            keep = True
            slots.add(slot)
        if first_day <= day < now.date() and day not in days:
            keep = True
            days.add(day)
        if keep:
            retained.add(path)
    if len(retained) == len(generations):
        return
    # A corrupt previous generation must not displace the last good fallback
    # merely because both occupy the same quarter-hour bucket.
    for _, path in generations:
        if path != published:
            try:
                _verify(path, None)
            except ValueError:
                continue
            retained.add(path)
            break
    for _, path in generations:
        if path not in retained:
            shutil.rmtree(path)
    _sync(backup)


def create_snapshot(source_dir, backup_dir, *, now=None):
    """Atomically publish a verified generation and return its path."""
    source = Path(source_dir).resolve(strict=True)
    backup = Path(backup_dir).resolve()
    if not source.is_dir() or source == backup or backup in source.parents:
        raise ValueError("source must be a directory separate from its backup repository")
    _mkdir_durable(backup)
    with _locked_directory(backup, fcntl.LOCK_EX):
        # No active creator can own a staging directory while this lock is held.
        for abandoned in backup.glob(".staging-*"):
            if re.fullmatch(r"\.staging-[a-z0-9_]{8}", abandoned.name):
                if stat.S_ISDIR(abandoned.lstat().st_mode):
                    shutil.rmtree(abandoned)
        for attempt in range(3):
            with tempfile.TemporaryDirectory(prefix=".staging-", dir=backup) as temporary:
                stage = Path(temporary)
                try:
                    entries, media_root = _capture(source, backup, stage)
                except (_SourceChanged, FileNotFoundError):
                    if attempt == 2:
                        raise
                    continue
                created = now if now is not None else datetime.now(timezone.utc)
                if not isinstance(created, datetime):
                    created = datetime.fromtimestamp(created, timezone.utc)
                stamp = created.astimezone(timezone.utc).strftime(STAMP)
                manifest = stage / "manifest.json"
                record = {"format": 1, "created": stamp, "files": entries}
                if media_root is not None:
                    record["media_root"] = media_root
                atomic_write_json(manifest, record)
                _sync_tree(stage)
                generation = backup / f"generation-{stamp}-{_digest(manifest)}"
                if generation.exists():
                    # Identical input and an explicitly repeated timestamp.
                    _verify(generation, None)
                else:
                    os.replace(stage, generation)
                    _sync(backup)
                _prune(backup, created.astimezone(timezone.utc), generation)
                return generation


def _verify(generation, dest):
    """Verify the manifest and copied payload so a failed generation never reaches the target."""
    try:
        return _verify_payload(generation, dest)
    except OSError as exc:
        if exc.filename and Path(exc.filename).is_relative_to(generation):
            raise ValueError(f"unreadable snapshot file: {exc.filename}") from exc
        raise


def _verify_payload(generation, dest):
    manifest = generation / "manifest.json"
    if not stat.S_ISREG(manifest.lstat().st_mode) or _digest(manifest) != GENERATION.fullmatch(generation.name)[2]:
        raise ValueError("manifest checksum mismatch")
    with manifest.open(encoding="utf-8") as stream:
        record = json.load(stream)
    if not isinstance(record, dict) or record.get("format") != 1:
        raise ValueError("invalid snapshot format")
    entries = record.get("files")
    if not isinstance(entries, dict) or not entries:
        raise ValueError("invalid snapshot inventory")
    root = generation / "files"
    original_media = None
    media_prefix = None
    if "media_root" in record:
        media_prefix = _media_prefix(entries)
        value = record["media_root"]
        if media_prefix is None or not isinstance(value, str) or not Path(value).is_absolute():
            raise ValueError("invalid snapshot media root")
        original_media = Path(value)
        if original_media.name != "media" or ".." in original_media.parts:
            raise ValueError("invalid snapshot media root")
    for name, entry in entries.items():
        rel = Path(name)
        attachment = media_prefix is not None and media_prefix in rel.parents
        if (
            rel.is_absolute()
            or ".." in rel.parts
            or rel.as_posix() != name
            or (not attachment and rel.suffix.lower() not in DATABASES | DOCUMENTS)
            or not isinstance(entry, dict)
        ):
            raise ValueError("invalid snapshot entry")
        path = root / rel
        parent = path.parent
        while parent != generation:
            if not stat.S_ISDIR(parent.lstat().st_mode):
                raise ValueError(f"invalid snapshot directory {rel.parent}")
            parent = parent.parent
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError(f"invalid snapshot path {rel}")
        mode = entry.get("mode")
        if type(mode) is not int or not 0 <= mode <= 0o777:
            raise ValueError(f"invalid file mode for {rel}")
        if dest is not None:
            copy = dest / rel
            _mkdir_durable(copy.parent)
            shutil.copyfile(path, copy)
            copy.chmod(mode)
            path = copy
        if path.stat().st_size != entry.get("size") or _digest(path) != entry.get("sha256"):
            raise ValueError(f"payload checksum mismatch for {rel}")
        if not attachment:
            _validate_file(path)
    return original_media, media_prefix


def _rebase_media(stage, target, original_media, prefix):
    if prefix is None or original_media == target / prefix:
        return
    bridge = stage / prefix.parent / "bridge.sqlite"
    saved_mode = stat.S_IMODE(bridge.stat().st_mode)
    bridge.chmod(saved_mode | stat.S_IWUSR)
    try:
        # Update only the verified staging copy. The snapshot and live WAL stay untouched.
        with closing(connect(bridge, timeout=5)) as db, db:
            for table, column, ticket, payload, media in _media_rows(db):
                changed = False
                for group in media:
                    for item, rel in _attachments(group, original_media):
                        item["path"] = str(target / prefix / rel)
                        changed = True
                if changed:
                    db.execute(f"UPDATE {table} SET {column}=? WHERE ticket=?", (json.dumps(payload), ticket))
    finally:
        bridge.chmod(saved_mode)
    _validate_file(bridge)


def restore_snapshot(backup_dir, target_dir):
    """Restore newest verified data into a new or empty directory; return its source generation."""
    backup = Path(backup_dir).resolve(strict=True)
    if Path(target_dir).is_symlink():
        raise ValueError("restore target must be a directory")
    target = Path(target_dir).resolve()
    if backup == target or backup in target.parents or target in backup.parents:
        raise ValueError("restore target must be separate from the backup repository")
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        raise ValueError("restore target must be new or empty")
    _mkdir_durable(target.parent)
    errors = []
    with _locked_directory(backup, fcntl.LOCK_SH):
        for _, generation in _generations(backup):
            with tempfile.TemporaryDirectory(dir=target.parent, prefix=".restore-") as temporary:
                stage = Path(temporary)
                stage.chmod(0o700)
                try:
                    original_media, prefix = _verify(generation, stage)
                    _rebase_media(stage, target, original_media, prefix)
                except ValueError as exc:
                    errors.append(f"{generation.name}: {exc}")
                    continue
                _sync_tree(stage)
                os.replace(stage, target)
                _sync(target.parent)
                return generation
    raise ValueError("no verified snapshot available" + (": " + "; ".join(errors) if errors else ""))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name, source, dest in (("create", "source_dir", "backup_dir"), ("restore", "backup_dir", "target_dir")):
        sub = commands.add_parser(name)
        sub.add_argument(source, type=Path)
        sub.add_argument(dest, type=Path)
    args = parser.parse_args()
    if args.command == "create":
        print(create_snapshot(args.source_dir, args.backup_dir))
    else:
        print(restore_snapshot(args.backup_dir, args.target_dir))


if __name__ == "__main__":
    main()
