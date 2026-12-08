#!/usr/bin/env python3
"""Check Pika's deployment without changing its state or LaunchAgents."""

from __future__ import annotations

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile

if __name__ == "__main__":
    sys.dont_write_bytecode = True

if __package__:
    from .pika_launchagents import (
        MIN_PYTHON,
        add_deployment_args,
        build_plists,
        extract_script_and_subcmd,
        load_deployment,
        loaded_agent,
        matches_loaded,
        read_plist,
    )
else:
    from pika_launchagents import (
        MIN_PYTHON,
        add_deployment_args,
        build_plists,
        extract_script_and_subcmd,
        load_deployment,
        loaded_agent,
        matches_loaded,
        read_plist,
    )


PROBE = """
import importlib, json, sys
result = {"python": list(sys.version_info[:3])}
for module in ("sqlite3", "lark_oapi", "urllib3"):
    try:
        imported = importlib.import_module(module)
        result[module] = list(imported.sqlite_version_info) if module == "sqlite3" else None
    except Exception as exc:
        result[module] = f"{type(exc).__name__}: {exc}"
print(json.dumps(result))
"""


def check(name, status, detail):
    return {"name": name, "status": status, "detail": detail}


def check_runtime(deployment):
    try:
        reply = subprocess.run(
            [str(deployment.python), "-B", "-c", PROBE],
            capture_output=True,
            text=True,
            timeout=20,
            cwd=deployment.root,
            env={**os.environ, **deployment.environment},
        )
        if reply.returncode:
            raise ValueError(reply.stderr.strip() or f"exit {reply.returncode}")
        result = json.loads(reply.stdout.splitlines()[-1]) if reply.stdout.strip() else {}
        python, sqlite = result["python"], result["sqlite3"]
        dependencies = {name: result[name] for name in ("lark_oapi", "urllib3")}
        if not isinstance(python, list) or len(python) != 3 or any(type(part) is not int for part in python):
            raise ValueError("invalid Python version in probe response")
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
        return [check("python", "fail", f"{deployment.python}: {exc}")]
    python_version = ".".join(map(str, python))
    python_ok = tuple(python) >= MIN_PYTHON
    rows = [check("python", "ok" if python_ok else "fail", f"{python_version} ({deployment.python}), requires 3.11+")]
    if isinstance(sqlite, list):
        version = tuple(sqlite)
        sqlite_version = ".".join(map(str, version))
        # https://www.sqlite.org/wal.html#walresetbug
        if (3, 51, 0) <= version <= (3, 51, 2):
            rows.append(check("sqlite", "fail", f"{sqlite_version}: WAL-reset corruption bug; use SQLite 3.51.3+"))
        elif version < (3, 51, 3) and version not in ((3, 44, 6), (3, 50, 7)):
            rows.append(check("sqlite", "warn", f"{sqlite_version}: confirm your build has the WAL-reset fix"))
        else:
            rows.append(check("sqlite", "ok", sqlite_version))
    else:
        rows.append(check("sqlite", "fail", str(sqlite)))
    rows.extend(
        check(name, "ok" if error is None else "fail", "imported" if error is None else str(error))
        for name, error in dependencies.items()
    )
    return rows


def check_disk(deployment):
    paths = [deployment.root, deployment.launchagents_dir, Path(tempfile.gettempdir())]
    rows = []
    devices = set()
    for path in paths:
        try:
            while not path.exists() and path != path.parent:
                path = path.parent
            device = path.stat().st_dev
            if device in devices:
                continue
            devices.add(device)
            free_mib = shutil.disk_usage(path).free // (1024 * 1024)
            enough = free_mib >= deployment.min_free_mib
            rows.append(
                check(
                    "disk",
                    "ok" if enough else "fail",
                    f"{free_mib} MiB available at {path} (requires {deployment.min_free_mib} MiB)",
                )
            )
        except OSError as exc:
            rows.append(check("disk", "fail", str(exc)))
    return rows


def _scan_private(directory):
    """Return regular files, mode violations, and blocked paths without following symlinks."""
    files, errors, blocked = [], [], set()
    pending = [directory]
    while pending:
        path = pending.pop()
        info = path.lstat()
        mode = stat.S_IMODE(info.st_mode)
        if stat.S_ISDIR(info.st_mode):
            expected = 0o700
            pending.extend(sorted(path.iterdir(), reverse=True))
        elif path != directory and stat.S_ISREG(info.st_mode):
            expected = 0o600
            files.append(path)
        else:
            errors.append(f"{path}: unexpected file type")
            blocked.add(path)
            continue
        if mode != expected:
            errors.append(f"{path}: {mode:04o}, expected {expected:04o}")
            blocked.add(path)
    return files, errors, blocked


def private_files(directory):
    """Return regular files and mode violations without following symlinks."""
    files, errors, _ = _scan_private(directory)
    return files, errors


def _database_blocked(path, private_root, blocked):
    candidates = [path, *(path.with_name(path.name + suffix) for suffix in ("-wal", "-journal", "-shm"))]
    if any(candidate in blocked for candidate in candidates):
        return True
    current = path.parent
    while True:
        if current in blocked:
            return True
        if current == private_root or current == current.parent:
            return False
        current = current.parent


def headers(paths):
    identities = []
    for path in paths:
        try:
            info = path.lstat()
        except FileNotFoundError:
            identities.append(None)
            continue
        if not stat.S_ISREG(info.st_mode):
            raise OSError(f"SQLite file is not a regular file: {path}")
        identities.append((info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns))
    return identities


def quick_check(path):
    # SQLite can create or update WAL shared memory even with mode=ro. Check a
    # stable scratch copy with its WAL so pending transactions are included.
    sources = [path, *(path.with_name(path.name + suffix) for suffix in ("-wal", "-journal"))]
    with tempfile.TemporaryDirectory(prefix="pika-quick-check-") as directory:
        copy = Path(directory) / path.name
        for _ in range(3):
            before = headers(sources)
            if before[0] is None:
                raise OSError("database disappeared")
            for source, identity in zip(sources, before):
                dest = copy.with_name(source.name)
                if identity is None:
                    dest.unlink(missing_ok=True)
                else:
                    try:
                        with os.fdopen(os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
                            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                                raise OSError(f"SQLite file is not a regular file: {source}")
                            with dest.open("wb") as target:
                                shutil.copyfileobj(stream, target)
                    except FileNotFoundError:
                        break
            else:
                if before == headers(sources):
                    with closing(sqlite3.connect(copy.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
                        db.execute("PRAGMA temp_store=MEMORY")
                        return db.execute("PRAGMA quick_check(1)").fetchall()
    raise OSError("database changed while being copied; retry during a quieter interval")


def check_private(deployment, *, require_private=False):
    try:
        if not deployment.private.exists() and not deployment.private.is_symlink():
            yield check(
                "private_permissions",
                "fail" if require_private else "skip",
                f"{deployment.private} has not been created",
            )
            return
        files, errors, blocked = _scan_private(deployment.private)
    except OSError as exc:
        yield check("private_permissions", "fail", str(exc))
        return
    yield check(
        "private_permissions",
        "fail" if errors else "ok",
        "\n".join(errors) if errors else "Directories 0700, files 0600",
    )
    databases = [path for path in files if path.suffix in (".sqlite", ".sqlite3", ".db")]
    if not databases:
        if errors:
            yield check("sqlite_quick_check", "skip", "Fix private directory permissions first")
        else:
            yield check("sqlite_quick_check", "skip", "No SQLite databases yet")
        return
    for path in databases:
        name = str(path.relative_to(deployment.private))
        if _database_blocked(path, deployment.private, blocked):
            yield check("sqlite_quick_check", "skip", f"{name}: Fix private directory permissions first")
            continue
        try:
            result = quick_check(path)
            ok = result == [("ok",)]
            yield check(
                "sqlite_quick_check", "ok" if ok else "fail", f"{name}: {result[0][0] if result else 'no result'}"
            )
        except (OSError, sqlite3.Error) as exc:
            yield check("sqlite_quick_check", "fail", f"{name}: {exc}")


def check_launchagents(deployment, live):
    domain = f"gui/{os.getuid()}"
    for label, expected in build_plists(deployment).items():
        path = deployment.launchagents_dir / f"{label}.plist"
        actual_argv = None
        try:
            actual = read_plist(path)
            if actual != expected:
                if actual is None:
                    detail = f"{path}: invalid plist"
                else:
                    argv = actual.get("ProgramArguments")
                    if isinstance(argv, list) and all(isinstance(arg, str) for arg in argv):
                        actual_argv = argv
                        script, subcmd = extract_script_and_subcmd(argv)
                        detail = f"{path}: differs from generated plist (script={script!r}, subcommand={subcmd!r})"
                    else:
                        detail = f"{path}: invalid ProgramArguments"
                yield check(label, "fail", detail)
            else:
                actual_argv = actual["ProgramArguments"]
                yield check(label, "ok", str(path))
        except OSError as exc:
            yield check(label, "fail", str(exc))
        if live:
            try:
                loaded = loaded_agent(f"{domain}/{label}")
                if loaded is None:
                    yield check(f"{label}.loaded", "fail", "Service is not loaded")
                elif actual_argv and matches_loaded(loaded, actual_argv) and loaded.path == path:
                    yield check(f"{label}.loaded", "ok", "Loaded path and argv match the installed plist")
                else:
                    script, subcmd = extract_script_and_subcmd(loaded.argv)
                    yield check(
                        f"{label}.loaded",
                        "fail",
                        f"Loaded path or argv differs (path={loaded.path}, script={script!r}, subcommand={subcmd!r})",
                    )
            except (OSError, subprocess.SubprocessError) as exc:
                yield check(f"{label}.loaded", "fail", str(exc))


def preflight(deployment, *, live=False):
    return [*check_runtime(deployment), *check_disk(deployment), *check_private(deployment, require_private=live)]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    add_deployment_args(parser)
    if os.environ.get("PIKA_HOME"):
        parser.set_defaults(root=Path(os.environ["PIKA_HOME"]))
    parser.add_argument("--live", action="store_true", help="Also compare loaded launchctl jobs to installed plists")
    parser.add_argument("--json", action="store_true", help="Output check results as JSON")
    args = parser.parse_args(argv)
    try:
        deployment = load_deployment(args, use_runtime_config=True)
    except (OSError, ValueError, RuntimeError) as exc:
        if args.json:
            print(json.dumps({"exit_code": 2, "checks": [check("configuration", "fail", str(exc))]}, indent=2))
            return 2
        parser.exit(2, f"Configuration error: {exc}\n")
    rows = [*preflight(deployment, live=args.live), *check_launchagents(deployment, args.live)]
    status = int(any(row["status"] == "fail" for row in rows))
    if args.json:
        print(json.dumps({"exit_code": status, "checks": rows}, ensure_ascii=False, indent=2))
    else:
        for row in rows:
            print(f"{row['status'].upper():4} {row['name']}  {row['detail']}")
    return status


if __name__ == "__main__":
    if sys.version_info < MIN_PYTHON:
        sys.exit("Pika doctor requires Python 3.11+ to run its checks.")
    sys.exit(main())
