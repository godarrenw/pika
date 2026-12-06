#!/usr/bin/env python3
"""Render and install the three user LaunchAgents from one deployment definition."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import fcntl
import os
from pathlib import Path
import plistlib
import re
import signal
import subprocess
import sys
import tempfile
from xml.parsers.expat import ExpatError

if __package__:
    from .pika_deploy_config import ConfigError, deployment_environment, read_toml, runtime_config_path
else:
    from pika_deploy_config import ConfigError, deployment_environment, read_toml, runtime_config_path


ROOT = Path(__file__).resolve().parents[1]
MIN_PYTHON = (3, 11)
DEFAULT_PATH = (
    "/Applications/Orca.app/Contents/Resources/bin",
    "~/.local/bin",
    "/opt/homebrew/bin",
    "/usr/local/bin",
    "/usr/bin",
    "/bin",
    "/usr/sbin",
    "/sbin",
)
NO_PROXY = "open.feishu.cn,msg-frontier.feishu.cn,open.larksuite.com,127.0.0.1,localhost"
PYTHON_NAME = re.compile(r"(?:pythonw?|pypy)(?:[0-9]+(?:\.[0-9]+)*)?t?", re.I)


@dataclass(frozen=True)
class Agent:
    script: str
    args: tuple[str, ...]
    log: str
    start_interval: int | None = None


AGENTS = {
    "local.pika.feishu": Agent("feishu-bridge/bridge.py", ("listen",), "listener.log"),
    "local.pika.sentinel": Agent("tools/event_watcher.py", ("watch", "--interval", "60", "--dispatch"), "sentinel.log"),
    "local.pika.watchdog": Agent("tools/health_watchdog.py", ("check", "--heal"), "watchdog.log", 120),
}


def extract_script_and_subcmd(argv):
    """Return (script, subcommand) from argv, including legacy wrappers that forward a .py path."""
    if not argv:
        return None, None
    for index, arg in enumerate(argv):
        if Path(arg).suffix == ".py" and not arg.startswith("-"):
            return arg, argv[index + 1] if index + 1 < len(argv) else None
        if not PYTHON_NAME.fullmatch(Path(arg).name):
            continue
        index += 1
        while index < len(argv):
            arg = argv[index]
            if arg == "--":
                index += 1
                break
            if arg == "-":
                return None, None
            if not arg.startswith("-"):
                break
            if arg.startswith("--"):
                index += 2 if arg == "--check-hash-based-pycs" else 1
                continue
            for offset, flag in enumerate(arg[1:], start=1):
                if flag in "cm":
                    return None, None
                if flag in "WX":
                    # A separate value is required only when the flag ends this token.
                    index += int(offset == len(arg) - 1)
                    break
            index += 1
        if index < len(argv) and Path(argv[index]).suffix == ".py":
            return argv[index], argv[index + 1] if index + 1 < len(argv) else None
        return None, None
    return None, None


class RollbackError(OSError):
    """An interrupted installation left recovery files behind."""


@dataclass(frozen=True)
class Deployment:
    root: Path
    python: Path
    launchagents_dir: Path
    path: tuple[str, ...]
    min_free_mib: int
    runtime_env: dict[str, str]

    @property
    def private(self):
        return self.root / ".pika-feishu"

    @property
    def environment(self):
        return {
            **self.runtime_env,
            "PIKA_HOME": str(self.root),
            # The plist already carries the environment selected at install time.
            "PIKA_CONFIG": "",
            "PIKA_LAUNCHAGENTS_DIR": str(self.launchagents_dir),
            "PATH": os.pathsep.join(self.path),
            "NO_PROXY": NO_PROXY,
            "no_proxy": NO_PROXY,
        }


def absolute_path(value, root):
    if not isinstance(value, (str, Path)) or not str(value).strip() or any(c in str(value) for c in "\0\r\n"):
        raise ConfigError("expected a nonempty filesystem path")
    # Keep the executable's symlink so Python can discover its virtual environment.
    return Path(os.path.abspath(root / Path(value).expanduser()))


def add_deployment_args(parser):
    parser.add_argument("--root", type=Path, default=ROOT, help="Pika checkout (default: this checkout)")
    parser.add_argument("--config", type=Path, help="Deployment TOML (default: deploy/pika.toml if present)")
    parser.add_argument("--python", help="Service Python executable (default: this interpreter)")
    parser.add_argument("--launchagents-dir", help="Plist directory (default: ~/Library/LaunchAgents)")


def load_deployment(args, *, use_runtime_config=False):
    root = absolute_path(args.root, Path.cwd()).resolve()
    for agent in AGENTS.values():
        if not (root / agent.script).is_file():
            raise ConfigError(f"Pika entry point missing: {root / agent.script}")
    config = args.config or (runtime_config_path(root) if use_runtime_config else root / "deploy/pika.toml")
    settings = {}
    runtime_env = {}
    if config is not None and (args.config is not None or config.exists()):
        try:
            document = read_toml(config.expanduser())
        except (OSError, ValueError, RuntimeError) as exc:
            raise ConfigError(f"{config}: {exc}") from exc
        if set(document) - {"deployment", "environment"} or not isinstance(document.get("deployment"), dict):
            raise ConfigError("expected a [deployment] table and optional [environment] table")
        runtime_env = deployment_environment(document)
        settings = document["deployment"]
    unknown = settings.keys() - {"python", "launchagents_dir", "path", "min_free_mib"}
    if unknown:
        raise ConfigError(f"unknown deployment settings: {', '.join(sorted(unknown))}")
    path = settings.get("path", list(DEFAULT_PATH))
    if not isinstance(path, list) or not path:
        raise ConfigError("deployment.path must be a nonempty list of directories")
    path = tuple(str(absolute_path(entry, root)) for entry in path)
    if any(os.pathsep in entry for entry in path):
        raise ConfigError("deployment.path entries cannot contain the PATH separator")
    min_free_mib = settings.get("min_free_mib", 512)
    if type(min_free_mib) is not int or min_free_mib < 1:
        raise ConfigError("deployment.min_free_mib must be a positive integer")
    return Deployment(
        root,
        absolute_path(args.python if args.python is not None else settings.get("python", sys.executable), root),
        absolute_path(
            args.launchagents_dir
            if args.launchagents_dir is not None
            else settings.get("launchagents_dir", "~/Library/LaunchAgents"),
            root,
        ).resolve(),
        path,
        min_free_mib,
        runtime_env,
    )


def build_plists(deployment):
    plists = {}
    for label, agent in AGENTS.items():
        log = str(deployment.private / agent.log)
        plist = {
            "Label": label,
            "ProgramArguments": [str(deployment.python), "-B", str(deployment.root / agent.script), *agent.args],
            "WorkingDirectory": str(deployment.root),
            "EnvironmentVariables": deployment.environment,
            "RunAtLoad": True,
            "Umask": 0o077,
            "StandardOutPath": log,
            "StandardErrorPath": log,
        }
        if agent.start_interval is None:
            plist.update(KeepAlive=True, ThrottleInterval=30)
        else:
            plist["StartInterval"] = agent.start_interval
        plists[label] = plist
    return plists


def launchctl(*args):
    return subprocess.run(["launchctl", *args], capture_output=True, text=True, timeout=20)


def launchctl_checked(*args):
    result = launchctl(*args)
    if result.returncode:
        raise OSError(f"launchctl {args[0]} {args[-1]}: {(result.stderr or result.stdout).strip()}")
    return result.stdout


@dataclass(frozen=True)
class LoadedAgent:
    argv: list[str]
    path: Path | None
    program: str | None


def loaded_agent(target):
    reply = launchctl("print", target)
    if reply.returncode:
        error = reply.stderr or reply.stdout
        if re.search(r"could not find service|service .*not found", error, re.I):
            return None
        raise OSError(f"launchctl print {target}: {error.strip()}")
    fields = re.search(r"^[ \t]*arguments = \{[ \t]*\n(.*?)^[ \t]*\}", reply.stdout, re.M | re.S)
    path = re.search(r"^[ \t]*path = (.+)$", reply.stdout, re.M)
    program = re.search(r"^[ \t]*program = (.+)$", reply.stdout, re.M)
    return LoadedAgent(
        [line.strip() for line in fields[1].splitlines()] if fields else [],
        Path(path[1]) if path else None,
        program[1] if program else None,
    )


def matches_loaded(agent, argv):
    return bool(argv) and agent is not None and agent.argv == argv and agent.program in (None, argv[0])


@dataclass
class InstallChange:
    target: str
    path: Path
    backup: Path | None
    previous: LoadedAgent | None
    bootout_attempted: bool = False
    bootstrap_attempted: bool = False


def restore_agents(changes, domain):
    errors = []
    for change in reversed(changes):
        try:
            if change.bootstrap_attempted and loaded_agent(change.target) is not None:
                launchctl_checked("bootout", change.target)
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(str(exc))
        try:
            if change.backup is not None:
                os.replace(change.backup, change.path)
            elif change.bootstrap_attempted:
                change.path.unlink(missing_ok=True)
        except OSError as exc:
            errors.append(str(exc))
        try:
            if change.bootout_attempted:
                active = loaded_agent(change.target)
                if active is None:
                    launchctl_checked("bootstrap", domain, str(change.previous.path))
                    active = loaded_agent(change.target)
                if active != change.previous:
                    raise OSError(f"previous definition was not restored for {change.target}")
        except (OSError, subprocess.SubprocessError) as exc:
            errors.append(str(exc))
    return errors


def install_plists(deployment, plists, staging):
    domain = f"gui/{os.getuid()}"
    plans = []
    for label, expected in plists.items():
        path = deployment.launchagents_dir / f"{label}.plist"
        if path.is_symlink():
            raise ConfigError(f"LaunchAgent plist must be a regular file: {path}")
        present = path.exists()
        current = read_plist(path) if present else None
        target = f"{domain}/{label}"
        previous = loaded_agent(target)
        if (
            current == expected
            and path.stat().st_mode & 0o777 == 0o600
            and matches_loaded(previous, expected["ProgramArguments"])
            and previous.path == path
        ):
            continue
        if previous is not None:
            # Confirm the old job can be reloaded from its original definition before stopping it.
            original = read_plist(previous.path) if previous.path and previous.path.is_file() else None
            if (
                not original
                or original.get("Label") != label
                or not previous.argv
                or original.get("ProgramArguments") != previous.argv
                or original.get("Program", previous.argv[0]) != (previous.program or previous.argv[0])
            ):
                raise ConfigError(f"loaded {label} has no matching source plist for rollback")
        staged = staging / path.name
        staged.write_bytes(plistlib.dumps(expected))
        staged.chmod(0o600)
        plans.append((target, path, staged, present, previous, expected["ProgramArguments"]))

    changes = []
    try:
        for target, path, staged, present, previous, argv in plans:
            backup = staging / f"{path.name}.previous" if present else None
            if backup is not None:
                os.link(path, backup)
            # Record the backup before changing either the loaded job or the installed file.
            change = InstallChange(target, path, backup, previous)
            changes.append(change)
            if previous is not None:
                change.bootout_attempted = True
                launchctl_checked("bootout", target)
            change.bootstrap_attempted = True
            os.replace(staged, path)
            launchctl_checked("bootstrap", domain, str(path))
            active = loaded_agent(target)
            if not matches_loaded(active, argv) or active.path != path:
                raise OSError(f"loaded argv did not match {path}")
    except BaseException as exc:
        errors = restore_agents(changes, domain)
        if errors:
            raise RollbackError(
                f"{exc}\nRollback incomplete. Recovery directory: {staging}. " + " | ".join(errors)
            ) from exc
        raise
    return len(plans)


def read_plist(path):
    # A malformed unloaded plist can be replaced, with its exact bytes preserved for rollback.
    try:
        with path.open("rb") as handle:
            value = plistlib.load(handle)
        return value if isinstance(value, dict) else None
    except (ValueError, OverflowError, plistlib.InvalidFileException, ExpatError):
        return None


def install(deployment, plists):
    if __package__:
        from .pika_doctor import preflight
    else:
        from pika_doctor import preflight

    failures = [row for row in preflight(deployment) if row["status"] == "fail"]
    if failures:
        raise OSError("\n".join(f"{row['name']}: {row['detail']}" for row in failures))
    directory = deployment.launchagents_dir
    directory.mkdir(parents=True, exist_ok=True)
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        # Keep recovery material only if automatic rollback was incomplete.
        staging = Path(tempfile.mkdtemp(prefix=".pika-install-", dir=directory))
        created_private = False
        try:
            if not deployment.private.exists():
                deployment.private.mkdir(mode=0o700)
                created_private = True
            count = install_plists(deployment, plists, staging)
        except BaseException as exc:
            if not isinstance(exc, RollbackError):
                remove_staging(staging)
            if created_private:
                try:
                    deployment.private.rmdir()
                except OSError:
                    pass  # A started service may already have written state.
            raise
        remove_staging(staging)
        print(f"Pika LaunchAgents ready ({count} installed or reloaded, {len(plists) - count} unchanged)")
    finally:
        os.close(fd)


def remove_staging(staging):
    for path in staging.iterdir():
        path.unlink()
    staging.rmdir()


def interrupted(_signum, _frame):
    raise KeyboardInterrupt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    render = commands.add_parser("render", help="Print one LaunchAgent plist")
    render.add_argument("label", choices=AGENTS)
    installer = commands.add_parser("install", help="Install and load all Pika LaunchAgents")
    installer.add_argument(
        "--dry-run", action="store_true", help="Show the plan without writing files or calling launchctl"
    )
    for command in (render, installer):
        add_deployment_args(command)
    args = parser.parse_args(argv)
    try:
        deployment = load_deployment(args)
        plists = build_plists(deployment)
        if args.command == "render":
            sys.stdout.buffer.write(plistlib.dumps(plists[args.label]))
        elif args.dry_run:
            for label, plist in plists.items():
                print(f"{deployment.launchagents_dir / (label + '.plist')}: {plist['ProgramArguments']!r}")
        else:
            signal.signal(signal.SIGTERM, interrupted)
            install(deployment, plists)
    except ConfigError as exc:
        parser.exit(2, f"Configuration error: {exc}\n")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"Deployment failed: {exc}\n")
    except KeyboardInterrupt:
        parser.exit(1, "Deployment interrupted\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
