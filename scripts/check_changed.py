"""Run the local checks affected by changes since a Git merge base."""

import argparse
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

if __package__:
    from . import import_graph
else:
    import import_graph


CACHE = Path(".cache/check_changed.json")
TEST_DIRS = import_graph.TEST_DIRS
TIMED_SUITES = import_graph.TIMED_SUITES
module_names = import_graph.module_names
imported_modules = import_graph.imported_modules
plan_test_selection = import_graph.plan_test_selection
select_tests = import_graph.select_tests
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


def merge_base(root, requested, head="HEAD"):
    if requested is None:
        origin_main = "refs/remotes/origin/main"
        lookup = subprocess.run(
            ["git", "show-ref", "--verify", "--quiet", origin_main],
            cwd=root,
            timeout=60,
        )
        if lookup.returncode not in (0, 1):
            lookup.check_returncode()
        requested = origin_main if lookup.returncode == 0 else head
    base_ref = git(root, "rev-parse", "--verify", "--end-of-options", f"{requested}^{{commit}}").decode().strip()
    head_ref = git(root, "rev-parse", "--verify", "--end-of-options", f"{head}^{{commit}}").decode().strip()
    return git(root, "merge-base", base_ref, head_ref).decode().strip()


def resolve_diff_base(root, requested, head="HEAD", *, event_name=None):
    if event_name == "pull_request":
        parents = git(root, "rev-list", "--parents", "-n", "1", head).decode().strip().split()
        if len(parents) >= 3:
            return parents[1]
    return merge_base(root, requested, head=head)


def changed_files(root, base, head=None):
    if head is not None:
        tracked = git(root, "diff", "--name-only", "--no-renames", "-z", base, head, "--")
        return sorted({Path(os.fsdecode(name)) for name in tracked.split(b"\0") if name})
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


def pytest_commands(tests, use_xdist, *, workers="2"):
    command = [sys.executable, "-m", "pytest"]
    worker_arg = import_graph.normalize_workers(workers)
    if use_xdist and worker_arg != "1":
        # These suites measure millisecond deadlines. Give them an idle runner.
        parallel = [path for path in tests if path.name not in TIMED_SUITES]
        if len(parallel) > 1:
            yield [*command, "-n", worker_arg, "--dist=loadfile", "--", *map(str, parallel)]
            tests = [path for path in tests if path.name in TIMED_SUITES]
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


pass_hash = import_graph.pass_hash
read_pass = import_graph.read_pass
write_pass = import_graph.write_pass


def installed_version(package):
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return None


def _xdist_available():
    return bool(installed_version("pytest-xdist")) and not os.environ.get("PYTEST_DISABLE_PLUGIN_AUTOLOAD")


def build_selection_payload(root, base, head=None, *, force_full=False, fail_closed_on_empty=False):
    return import_graph.build_selection_payload(
        root,
        base,
        changed_files(root, base, head=head) if not force_full else (),
        head=head,
        force_full=force_full,
        fail_closed_on_empty=fail_closed_on_empty,
    )


def run_tests_only(root, base, head=None, *, force_full=False, fail_closed_on_empty=False, workers="2"):
    payload = build_selection_payload(
        root, base, head=head, force_full=force_full, fail_closed_on_empty=fail_closed_on_empty
    )
    tests = [Path(item) for item in payload["tests"]]
    mode = "full" if payload["full_suite"] else "selected"
    print(f"Selected {len(tests)} test file(s) ({mode}: {payload['reason']})", flush=True)
    if not tests:
        return
    for command in pytest_commands(tests, _xdist_available(), workers=workers):
        print(f"$ {shlex.join(command)}", flush=True)
        subprocess.run(command, cwd=root, check=True, timeout=1800)


def run_checks(root, base, force=False, *, head=None, force_full=False, workers="2"):
    changed = changed_files(root, base, head=head)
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
        workers,
        force_full,
    ]
    if python_files:
        runtime.append(subprocess.check_output([resolve_ruff(), "--version"], cwd=root, text=True, timeout=30).strip())
    if mypy_cmds:
        runtime.append(subprocess.check_output([*resolve_mypy(), "--version"], cwd=root, text=True, timeout=30).strip())
    key = pass_hash(root, base, changed, runtime)
    print(f"{len(changed)} changed paths against {base[:12]}", flush=True)
    if head is None and not force and read_pass(root) == key:
        # The cache hashes working files. A staged credential can differ from those bytes.
        privacy = Path(__file__).resolve().parent / "ratchets/check_privacy_ratchet.py"
        subprocess.run([sys.executable, privacy], cwd=root, check=True, timeout=180)
        print("Cached pass. Use --force to rerun.")
        return
    commands = [*ruff_commands(python_files), *mypy_cmds, [sys.executable, "scripts/ratchets/run_all.py"]]
    tests = list(plan_test_selection(root, changed, force_full=force_full).tests)
    commands.extend(pytest_commands(tests, xdist and not autoload_disabled, workers=workers))
    for command in commands:
        print(f"$ {shlex.join(command)}", flush=True)
        subprocess.run(command, cwd=root, check=True, timeout=1800)
    if head is None and pass_hash(root, base, changed_files(root, base), runtime) == key:
        write_pass(root, key)
    print("Preflight passed.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", "--base-ref", dest="base", help="merge base ref against head (default: origin/main)")
    parser.add_argument("--head-ref", help="compare against this commit ref instead of the working tree")
    parser.add_argument("--event-name", help="CI event name (e.g. pull_request for merge-ref HEAD^1 base)")
    parser.add_argument("--workers", default="2", help="pytest-xdist worker count or 'auto' (default: 2)")
    parser.add_argument("--all-tests", action="store_true", help="select the full test suite")
    parser.add_argument("--force", action="store_true", help="ignore cache, or override hooks with --install-hooks")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--staged", action="store_true", help="run fast checks on staged files only (for pre-commit)")
    mode.add_argument("--install-hooks", action="store_true", help="configure repo-local core.hooksPath to .githooks")
    mode.add_argument("--tests-only", action="store_true", help="run only selected/full pytest suites")
    mode.add_argument("--select-json", action="store_true", help="print test selection plan as JSON")
    args = parser.parse_args()
    try:
        root = Path(os.fsdecode(git(Path.cwd(), "rev-parse", "--show-toplevel")).rstrip("\n"))
        if args.install_hooks:
            install_hooks(root, force=args.force)
        elif args.staged:
            run_staged_checks(root)
        else:
            head_ref = args.head_ref or "HEAD"
            full_ci = args.all_tests and (args.tests_only or args.select_json)
            base = "HEAD" if full_ci else resolve_diff_base(root, args.base, head=head_ref, event_name=args.event_name)
            fail_closed = args.event_name == "pull_request"
            if args.select_json:
                print(
                    json.dumps(
                        build_selection_payload(
                            root, base, head=args.head_ref, force_full=args.all_tests, fail_closed_on_empty=fail_closed
                        )
                    )
                )
            elif args.tests_only:
                run_tests_only(
                    root,
                    base,
                    head=args.head_ref,
                    force_full=args.all_tests,
                    fail_closed_on_empty=fail_closed,
                    workers=args.workers,
                )
            else:
                run_checks(root, base, args.force, head=args.head_ref, force_full=args.all_tests, workers=args.workers)
    except (OSError, ValueError, SyntaxError, subprocess.SubprocessError) as error:
        sys.exit(f"Preflight failed: {error}")


if __name__ == "__main__":
    main()
