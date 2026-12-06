"""Run the local checks affected by changes since a Git merge base."""

import argparse
import ast
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import shlex
import subprocess
import sys
import tempfile


CACHE = Path(".cache/check_changed.json")
TEST_DIRS = ("feishu-bridge", "tools", "scripts")


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root, timeout=60)


def merge_base(root, requested):
    if requested is None:
        origin_main = "refs/remotes/origin/main"
        lookup = subprocess.run(
            ["git", "show-ref", "--verify", "--quiet", origin_main],
            cwd=root,
            timeout=60,
        )
        if lookup.returncode not in (0, 1):
            lookup.check_returncode()
        requested = origin_main if lookup.returncode == 0 else "HEAD"
    ref = git(root, "rev-parse", "--verify", "--end-of-options", f"{requested}^{{commit}}").decode().strip()
    return git(root, "merge-base", ref, "HEAD").decode().strip()


def changed_files(root, base):
    tracked = git(root, "diff", "--name-only", "--no-renames", "-z", base, "--")
    untracked = git(root, "ls-files", "--others", "--exclude-standard", "-z")
    return sorted({Path(os.fsdecode(name)) for name in (tracked + untracked).split(b"\0") if name})


def module_names(path):
    parts = list(path.with_suffix("").parts)
    if parts[-1] == "__init__":
        parts.pop()
    names = {".".join(parts)} if parts else set()
    # The bridge and tool entry points put these directories on sys.path.
    if len(parts) > 1 and parts[0] in TEST_DIRS:
        names.add(".".join(parts[1:]))
    return names


def imported_modules(test, tree):
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            prefix = list(test.parents[node.level - 1].parts) if 0 < node.level <= len(test.parents) else []
            if node.module:
                prefix.append(node.module)
            package = ".".join(prefix)
            if package:
                yield package
            for alias in node.names:
                yield f"{package}.{alias.name}" if package else alias.name


def select_tests(root, changed):
    sources = [path for path in changed if path.suffix == ".py"]
    selected = {path for path in sources if path.match("test_*.py") and (root / path).is_file()}
    if not sources:
        return []
    names = {name for path in sources for name in module_names(path)}
    for directory in TEST_DIRS:
        for file in (root / directory).glob("test_*.py"):
            test = file.relative_to(root)
            if test in selected:
                continue
            tree = ast.parse(file.read_bytes(), filename=str(test))
            for name in imported_modules(test, tree):
                parts = name.split(".")
                if any(".".join(parts[:end]) in names for end in range(1, len(parts) + 1)):
                    selected.add(test)
                    break
    return sorted(selected)


def pass_hash(root, base, paths, runtime):
    # The base pins unchanged inputs. Path + working bytes cover the rest,
    # including configuration, tests, and ratchet baselines outside scripts/.
    digest = hashlib.sha256()
    digest.update(json.dumps([1, base, runtime]).encode())
    for path in sorted(paths):
        file = root / path
        digest.update(b"\0" + os.fsencode(path) + b"\0")
        if file.is_file():
            with file.open("rb") as stream:
                digest.update(b"file" + hashlib.file_digest(stream, "sha256").digest())
        else:
            digest.update(b"missing")
    return digest.hexdigest()


def read_pass(root):
    try:
        data = json.loads((root / CACHE).read_text())
    except (FileNotFoundError, UnicodeError, json.JSONDecodeError):
        return None
    return data.get("hash") if isinstance(data, dict) else None


def write_pass(root, key):
    path = root / CACHE
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as tmp:
        json.dump({"hash": key}, tmp)
        tmp.write("\n")
    os.replace(tmp.name, path)


def installed_version(package):
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return None


def pytest_commands(tests, use_xdist):
    command = [sys.executable, "-m", "pytest"]
    if use_xdist:
        # These suites measure millisecond deadlines. Give them an idle runner.
        timed_suites = {"test_wave2c_bridge_core.py", "test_wave2c_sentinel_perf.py"}
        parallel = [path for path in tests if path.name not in timed_suites]
        if len(parallel) > 1:
            yield [*command, "-n", "2", "--dist=loadfile", "--", *map(str, parallel)]
            tests = [path for path in tests if path.name in timed_suites]
    if tests:
        yield [*command, "--", *map(str, tests)]


def run_checks(root, base, force=False):
    changed = changed_files(root, base)
    python_files = [str(path) for path in changed if path.suffix == ".py" and (root / path).is_file()]
    xdist = installed_version("pytest-xdist")
    autoload_disabled = os.environ.get("PYTEST_DISABLE_PLUGIN_AUTOLOAD")
    runtime = [
        sys.version,
        sys.executable,
        platform.platform(),
        installed_version("pytest"),
        xdist,
        installed_version("lark-oapi"),
        autoload_disabled,
        os.environ.get("PYTEST_ADDOPTS"),
    ]
    if python_files:
        runtime.append(subprocess.check_output(["ruff", "--version"], cwd=root, text=True, timeout=30).strip())
    key = pass_hash(root, base, changed, runtime)
    print(f"{len(changed)} changed paths against {base[:12]}", flush=True)
    if not force and read_pass(root) == key:
        # The cache hashes working files. A staged credential can differ from those bytes.
        privacy = Path(__file__).resolve().parent / "ratchets/check_privacy_ratchet.py"
        subprocess.run([sys.executable, privacy], cwd=root, check=True, timeout=180)
        print("Cached pass. Use --force to rerun.")
        return

    commands = []
    if python_files:
        commands.extend(
            [
                ["ruff", "check", "--config", "pyproject.toml", "--", *python_files],
                ["ruff", "format", "--check", "--config", "pyproject.toml", "--", *python_files],
            ]
        )
    commands.append([sys.executable, "scripts/ratchets/run_all.py"])
    tests = select_tests(root, changed)
    commands.extend(pytest_commands(tests, xdist and not autoload_disabled))

    for command in commands:
        print(f"$ {shlex.join(command)}", flush=True)
        subprocess.run(command, cwd=root, check=True, timeout=1800)
    if pass_hash(root, base, changed_files(root, base), runtime) == key:
        write_pass(root, key)
    print("Preflight passed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base", help="compare with the merge base of this ref and HEAD (default: origin/main or HEAD)"
    )
    parser.add_argument("--force", action="store_true", help="ignore a cached pass")
    args = parser.parse_args()
    try:
        root = Path(os.fsdecode(git(Path.cwd(), "rev-parse", "--show-toplevel")).rstrip("\n"))
        run_checks(root, merge_base(root, args.base), args.force)
    except (OSError, SyntaxError, subprocess.SubprocessError) as error:
        sys.exit(f"Preflight failed: {error}")


if __name__ == "__main__":
    main()
