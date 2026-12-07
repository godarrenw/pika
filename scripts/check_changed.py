"""Run the local checks affected by changes since a Git merge base."""

import argparse
import ast
import hashlib
import importlib.metadata
import importlib.util
import json
import os
from pathlib import Path
import platform
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import tomllib


CACHE = Path(".cache/check_changed.json")
TEST_DIRS = ("feishu-bridge", "tools", "scripts")
_GIT_REPO_ENV_VARS = (
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_PREFIX",
    "GIT_SUPER_PREFIX",
)


def git(root, *args, env=None):
    return subprocess.check_output(["git", *args], cwd=root, env=env, timeout=60)


def git_config_get(root, *args):
    result = subprocess.run(
        ["git", "config", *args],
        cwd=root,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        timeout=30,
    )
    if result.returncode == 1:
        return None
    result.check_returncode()
    return result.stdout.strip() or None


def _snapshot_env():
    return {key: value for key, value in os.environ.items() if key not in _GIT_REPO_ENV_VARS}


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


def staged_files(root, env=None):
    tracked = git(root, "diff", "--cached", "--name-only", "--diff-filter=ACMR", "--no-renames", "-z", "--", env=env)
    return sorted({Path(os.fsdecode(name)) for name in tracked.split(b"\0") if name})


def has_mypy_config(root):
    pyproject = root / "pyproject.toml"
    try:
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False
    return isinstance(data.get("tool", {}).get("mypy"), dict)


def resolve_ruff():
    sibling = Path(sys.executable).with_name("ruff")
    if sibling.is_file():
        return str(sibling)
    return shutil.which("ruff") or "ruff"


def resolve_mypy():
    if importlib.util.find_spec("mypy") is not None:
        return [sys.executable, "-m", "mypy"]
    if shutil.which("mypy") is not None:
        return ["mypy"]
    raise FileNotFoundError("mypy is not installed; run: python -m pip install mypy==1.15.0")


def ruff_commands(python_files):
    if not python_files:
        return []
    ruff = resolve_ruff()
    return [
        [ruff, "check", "--config", "pyproject.toml", "--", *python_files],
        [ruff, "format", "--check", "--config", "pyproject.toml", "--", *python_files],
    ]


def mypy_commands(root, changed, python_files):
    if not has_mypy_config(root):
        return []
    if Path("pyproject.toml") in changed:
        return [[*resolve_mypy(), "--config-file", "pyproject.toml"]]
    if python_files:
        return [[*resolve_mypy(), "--config-file", "pyproject.toml", "--", *python_files]]
    return []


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


def _active_index_path(root):
    raw_index = os.environ.get("GIT_INDEX_FILE")
    if raw_index:
        return Path(raw_index) if Path(raw_index).is_absolute() else root / raw_index
    rel_index = git(root, "rev-parse", "--git-path", "index").decode().strip()
    return Path(rel_index) if Path(rel_index).is_absolute() else root / rel_index


def _materialize_index_snapshot(root, snapshot, raw_entries, env):
    entries = []
    unique_oids = []
    seen_oids = set()
    for raw in raw_entries.split(b"\0"):
        if not raw:
            continue
        meta, rel_bytes = raw.split(b"\t", 1)
        mode, oid, stage = meta.decode().split(" ")
        rel = os.fsdecode(rel_bytes)
        if stage != "0":
            raise ValueError(f"cannot run staged check with unmerged index entry: {rel}")
        if mode == "160000":
            continue
        entries.append((mode, oid, rel))
        if oid not in seen_oids:
            seen_oids.add(oid)
            unique_oids.append(oid)

    blobs = {}
    if unique_oids:
        batch_in = ("\n".join(unique_oids) + "\n").encode()
        out = subprocess.run(
            ["git", "cat-file", "--batch"],
            input=batch_in,
            cwd=root,
            env=env,
            stdout=subprocess.PIPE,
            check=True,
            timeout=60,
        ).stdout
        pos = 0
        for _ in unique_oids:
            nl = out.index(b"\n", pos)
            header = out[pos:nl].decode()
            pos = nl + 1
            parts = header.split(" ")
            if len(parts) != 3 or parts[1] != "blob":
                raise ValueError(f"unexpected git cat-file header: {header}")
            size = int(parts[2])
            blobs[parts[0]] = out[pos : pos + size]
            pos += size + 1

    for mode, oid, rel in entries:
        dest = snapshot / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        if mode == "120000":
            os.symlink(os.fsdecode(blobs[oid]), dest)
        else:
            dest.write_bytes(blobs[oid])
            if mode == "100755":
                dest.chmod(0o755)
    return entries


def _copy_shared_indexes(src_dirs, dest_dir):
    for src_dir in src_dirs:
        for path in src_dir.glob("sharedindex.*"):
            try:
                shutil.copyfile(path, dest_dir / path.name)
            except FileNotFoundError:
                pass


def _resolve_git_path(root, raw):
    path = Path(raw)
    return (path if path.is_absolute() else root / path).resolve()


def _object_dirs(root, env):
    raw = env.get("GIT_OBJECT_DIRECTORY")
    if not raw:
        raw = git(root, "rev-parse", "--git-path", "objects", env=env).decode().strip()
    alts = [a for a in env.get("GIT_ALTERNATE_OBJECT_DIRECTORIES", "").split(os.pathsep) if a]
    return [str(_resolve_git_path(root, p)) for p in (raw, *alts)]


def run_staged_checks(root):
    env = _snapshot_env()
    index_path = _active_index_path(root)
    with tempfile.TemporaryDirectory(prefix="pika-staged-") as tmpdir:
        base_tmp = Path(tmpdir).resolve()
        snapshot = base_tmp / "tree"
        snapshot.mkdir()
        if index_path.is_file():
            git_dir = _resolve_git_path(root, git(root, "rev-parse", "--git-dir").decode().strip())
            src_dirs = list(dict.fromkeys([index_path.parent.resolve(), git_dir]))
            frozen_index = base_tmp / "frozen.index"
            _copy_shared_indexes(src_dirs, base_tmp)
            shutil.copyfile(index_path, frozen_index)
            _copy_shared_indexes(src_dirs, base_tmp)
            frozen_env = dict(os.environ, GIT_INDEX_FILE=str(frozen_index))
            staged = staged_files(root, env=frozen_env)
            raw_entries = git(root, "ls-files", "--stage", "-z", env=frozen_env)
            entries = _materialize_index_snapshot(root, snapshot, raw_entries, frozen_env)
        else:
            staged, entries, frozen_env = [], [], dict(os.environ)
        print(f"{len(staged)} staged paths", flush=True)
        obj_fmt = git(root, "rev-parse", "--show-object-format").decode().strip()
        init_cmd = ["git", "-c", "init.defaultBranch=main", "init", "-q", f"--object-format={obj_fmt}"]
        subprocess.run(init_cmd, cwd=snapshot, env=env, check=True, timeout=60)
        if entries:
            alt_file = snapshot / ".git" / "objects" / "info" / "alternates"
            alt_file.write_text("\n".join(_object_dirs(root, frozen_env)) + "\n", encoding="utf-8")
            info = b"".join(f"{m} {o} 0\t".encode() + os.fsencode(p) + b"\0" for m, o, p in entries)
            cmd = ["git", "update-index", "-z", "--index-info"]
            subprocess.run(cmd, cwd=snapshot, env=env, input=info, check=True, timeout=60)
        if not (snapshot / "scripts/ratchets/run_all.py").is_file():
            raise FileNotFoundError("staged snapshot is missing scripts/ratchets/run_all.py")
        python_paths = [path for path in staged if path.suffix == ".py"]
        missing = [str(path) for path in python_paths if not (snapshot / path).is_file()]
        if missing:
            raise FileNotFoundError(f"staged Python path(s) missing from index snapshot: {', '.join(missing)}")
        python_files = [str(path) for path in python_paths]
        commands = ruff_commands(python_files)
        commands.extend(mypy_commands(snapshot, staged, python_files))
        commands.append([sys.executable, "scripts/ratchets/run_all.py"])
        for command in commands:
            print(f"$ {shlex.join(command)}", flush=True)
            subprocess.run(command, cwd=snapshot, env=env, check=True, timeout=600)
    print("Staged pre-commit checks passed.")


def _ensure_executable(path):
    mode = path.stat().st_mode
    if not (mode & stat.S_IXUSR):
        path.chmod(mode | 0o755)


def install_hooks(root, force=False):
    hook = root / ".githooks" / "pre-commit"
    if not hook.is_file():
        raise FileNotFoundError(f"missing hook script: {hook}")
    local_hooks = git_config_get(root, "--local", "--get", "core.hooksPath")
    effective_hooks = git_config_get(root, "--get", "core.hooksPath")
    if local_hooks == ".githooks" and effective_hooks == ".githooks":
        _ensure_executable(hook)
        print(
            "Repo-local git hooks already enabled (core.hooksPath=.githooks). "
            "Disable with: git config --local --unset core.hooksPath"
        )
        return

    conflicts = []
    if effective_hooks is not None and effective_hooks != ".githooks":
        conflicts.append(f"existing core.hooksPath={effective_hooks!r}")
    hooks_dir_raw = git(root, "rev-parse", "--git-path", "hooks").decode().strip()
    hooks_dir = Path(hooks_dir_raw) if Path(hooks_dir_raw).is_absolute() else root / hooks_dir_raw
    if hooks_dir.is_dir():
        custom = [
            entry.name
            for entry in sorted(hooks_dir.iterdir())
            if entry.is_file() and not entry.name.endswith(".sample") and (entry.stat().st_mode & 0o111) != 0
        ]
        if custom:
            conflicts.append(f"existing executable hook(s) in {hooks_dir}: {', '.join(custom)}")
    if conflicts and not force:
        raise ValueError(
            "Refusing to override existing Git hooks without --force ("
            + "; ".join(conflicts)
            + "). Chain .githooks/pre-commit from your existing hook or rerun with --install-hooks --force."
        )

    _ensure_executable(hook)
    git(root, "config", "--local", "core.hooksPath", ".githooks")
    effective_after = git_config_get(root, "--get", "core.hooksPath")
    if effective_after != ".githooks":
        origin = git_config_get(root, "--show-scope", "--show-origin", "--get", "core.hooksPath") or effective_after
        raise ValueError(
            f"core.hooksPath=.githooks was written to local config, but Git still resolves {origin}; "
            "unset or update that higher-priority setting."
        )
    rollback = (
        f"git config --local core.hooksPath {shlex.quote(local_hooks)}"
        if local_hooks is not None
        else "git config --local --unset core.hooksPath"
    )
    print(
        "Installed repo-local git hooks (core.hooksPath=.githooks; commits will execute scripts in this checkout). "
        f"Rollback with: {rollback}"
    )


def run_checks(root, base, force=False):
    changed = changed_files(root, base)
    python_files = [str(path) for path in changed if path.suffix == ".py" and (root / path).is_file()]
    mypy_cmds = mypy_commands(root, changed, python_files)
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
        runtime.append(subprocess.check_output([resolve_ruff(), "--version"], cwd=root, text=True, timeout=30).strip())
    if mypy_cmds:
        runtime.append(subprocess.check_output([*resolve_mypy(), "--version"], cwd=root, text=True, timeout=30).strip())
    key = pass_hash(root, base, changed, runtime)
    print(f"{len(changed)} changed paths against {base[:12]}", flush=True)
    if not force and read_pass(root) == key:
        # The cache hashes working files. A staged credential can differ from those bytes.
        privacy = Path(__file__).resolve().parent / "ratchets/check_privacy_ratchet.py"
        subprocess.run([sys.executable, privacy], cwd=root, check=True, timeout=180)
        print("Cached pass. Use --force to rerun.")
        return

    commands = ruff_commands(python_files)
    commands.extend(mypy_cmds)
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
    parser.add_argument(
        "--force",
        action="store_true",
        help="ignore a cached pass, or override existing Git hooks with --install-hooks",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--staged", action="store_true", help="run fast checks on staged files only (for pre-commit)")
    mode.add_argument(
        "--install-hooks",
        action="store_true",
        help="configure repo-local core.hooksPath to .githooks without touching global git config",
    )
    args = parser.parse_args()
    try:
        root = Path(os.fsdecode(git(Path.cwd(), "rev-parse", "--show-toplevel")).rstrip("\n"))
        if args.install_hooks:
            install_hooks(root, force=args.force)
        elif args.staged:
            run_staged_checks(root)
        else:
            run_checks(root, merge_base(root, args.base), args.force)
    except (OSError, ValueError, SyntaxError, subprocess.SubprocessError) as error:
        sys.exit(f"Preflight failed: {error}")


if __name__ == "__main__":
    main()
