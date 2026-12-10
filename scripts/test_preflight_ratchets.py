"""Exercise the preflight against small Git worktrees with no Pika runtime state."""

import ast
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

import check_changed
from ratchets import (
    check_bare_except_ratchet,
    check_max_lines_ratchet,
    check_privacy_ratchet,
    check_subprocess_timeout_ratchet,
    check_vague_filenames,
    run_all,
)


def write(root, name, contents):
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf-8")
    return path


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root, text=True, timeout=15).strip()


@pytest.fixture
def repo(tmp_path):
    git(tmp_path, "init", "-q", "-b", "main")
    git(tmp_path, "config", "user.email", "tests@example.invalid")
    git(tmp_path, "config", "user.name", "Preflight Tests")
    git(tmp_path, "config", "commit.gpgsign", "false")
    write(tmp_path, ".gitignore", ".cache/\n")
    write(tmp_path, "old.py", "value = 1\n")
    git(tmp_path, "add", ".")
    git(tmp_path, "commit", "-qm", "initial files")
    return tmp_path


def test_git_selection_includes_rename_deletion_staged_unstaged_and_untracked(repo):
    start = git(repo, "rev-parse", "HEAD")
    assert check_changed.merge_base(repo, None) == start
    write(repo, "upstream.py", "x = 0\n")
    git(repo, "add", "upstream.py")
    git(repo, "commit", "-qm", "upstream-only change")
    git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(repo, "switch", "-qc", "feature", start)
    git(repo, "mv", "old.py", "renamed.py")
    git(repo, "commit", "-qm", "rename")
    write(repo, "staged.py", "x = 1\n")
    git(repo, "add", "staged.py")
    write(repo, "renamed.py", "value = 2\n")
    write(repo, "has space.py", "x = 2\n")
    write(repo, ".cache/private.py", "x = 3\n")
    assert check_changed.merge_base(repo, None) == start
    assert check_changed.merge_base(repo, "HEAD") == git(repo, "rev-parse", "HEAD")
    assert check_changed.changed_files(repo, start) == list(
        map(Path, ["has space.py", "old.py", "renamed.py", "staged.py"])
    )
    with pytest.raises(subprocess.CalledProcessError):
        check_changed.merge_base(repo, "missing-ref")


def test_selects_changed_tests_and_transitive_importers(tmp_path):
    sources = {
        "feishu-bridge/test_wire.py": "def test_wire():\n    import wire as w\n",
        "tools/test_cli.py": "from tools import delivery as d\n",
        "tools/test_relative.py": "from .delivery import post\n",
        "tools/test_submodule.py": "import tools.delivery\n",
        "tools/test_changed.py": "",
        "tools/facade.py": "import delivery\n",
        "tools/test_indirect.py": "import facade\n",
        "tools/test_unrelated.py": "# import wire\nmsg = 'from delivery import post'\n",
        "tools/pkg/__init__.py": "",
        "tools/test_pkg.py": "from pkg import helper\n",
    }
    for name, contents in sources.items():
        write(tmp_path, name, contents)
    # Deleted modules still select their importers, while deleted tests cannot run.
    changed = list(
        map(Path, ["feishu-bridge/wire.py", "tools/delivery.py", "tools/test_changed.py", "tools/test_gone.py"])
    )
    expected = sorted(
        map(
            Path,
            [
                "feishu-bridge/test_wire.py",
                "tools/test_cli.py",
                "tools/test_relative.py",
                "tools/test_changed.py",
                "tools/test_indirect.py",
                "tools/test_submodule.py",
            ],
        )
    )
    assert check_changed.select_tests(tmp_path, changed) == expected
    assert check_changed.select_tests(tmp_path, [Path("tools/pkg/__init__.py")]) == [Path("tools/test_pkg.py")]
    plan = check_changed.plan_test_selection(tmp_path, [Path("scripts/ratchets/__init__.py")])
    assert plan.full_suite is True


def test_cache_reuses_pass_invalidates_on_content_and_never_caches_failures(repo):
    write(repo, "old.py", "value = 3\n")
    write(repo, "pyproject.toml", '[tool.ruff]\ntarget-version = "py313"\n')
    write(
        repo,
        "scripts/ratchets/run_all.py",
        "from pathlib import Path\n\n"
        'with Path(".cache/runs").open("a") as stream:\n    stream.write("x")\n'
        'raise SystemExit(Path("fail").exists())\n',
    )
    (repo / ".cache").mkdir()
    (repo / check_changed.CACHE).write_text("truncated JSON")
    base = git(repo, "rev-parse", "HEAD")
    check_changed.run_checks(repo, base)
    original = check_changed.read_pass(repo)
    git(repo, "add", ".")
    check_changed.run_checks(repo, base)
    assert (repo / ".cache/runs").read_text() == "x"
    write(repo, "old.py", "value = 2\n")
    check_changed.run_checks(repo, base)
    assert (repo / ".cache/runs").read_text() == "xx"
    latest = check_changed.read_pass(repo)
    assert latest != original
    write(repo, "fail", "")
    with pytest.raises(subprocess.CalledProcessError):
        check_changed.run_checks(repo, base)
    assert check_changed.read_pass(repo) == latest
    (repo / "fail").unlink()
    write(repo, "old.py", repr("ghp_" + "stagedsyntheticvalue"))
    git(repo, "add", "old.py")
    write(repo, "old.py", "value = 2\n")
    with pytest.raises(subprocess.CalledProcessError):
        check_changed.run_checks(repo, base)
    assert (repo / ".cache/runs").read_text() == "xxx"


def test_two_workers_leave_the_timing_suite_an_idle_runner():
    files = list(map(Path, ["tools/test_one.py", "tools/test_two.py", "tools/test_wave2c_sentinel_perf.py"]))
    parallel, timed = check_changed.pytest_commands(files, use_xdist=True)
    assert parallel[3:] == ["-n", "2", "--dist=loadfile", "--", "tools/test_one.py", "tools/test_two.py"]
    assert timed[3:] == ["--", "tools/test_wave2c_sentinel_perf.py"]
    (serial,) = check_changed.pytest_commands(files, use_xdist=False)
    assert serial[3:] == ["--", *map(str, files)]


def baseline(root, name, data):
    return write(root, f"config/ratchet-baselines/{name}.json", json.dumps(data))


def invoke(module, repo, *args):
    return subprocess.run(
        [sys.executable, module.__file__, *args],
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=30,
    )


def test_line_ceilings_detect_growth_and_prune_recovered_file(repo):
    limits = baseline(repo, "max-lines", {"legacy.py": 503, "deleted.py": 701})
    write(repo, "legacy.py", "#\n" * 503)
    write(repo, "new.py", "#\n" * 500)
    assert invoke(check_max_lines_ratchet, repo).returncode == 0
    write(repo, "legacy.py", "#\n" * 504)
    write(repo, "new.py", "#\n" * 500 + "#")
    result = invoke(check_max_lines_ratchet, repo)
    assert result.returncode == 1
    assert "legacy.py: 504" in result.stderr and "new.py: 501" in result.stderr
    write(repo, "legacy.py", "#\n" * 500)
    (repo / "new.py").unlink()
    assert invoke(check_max_lines_ratchet, repo, "--prune").returncode == 0
    assert json.loads(limits.read_text()) == {}


@pytest.mark.parametrize(
    ("module", "name", "old", "replacement", "safe"),
    [
        (
            check_bare_except_ratchet,
            "bare-except",
            "try:\n    a()\nexcept Exception:\n    pass\n",
            "try:\n    b()\nexcept:\n    raise\n",
            "try:\n    b()\nexcept Exception:\n    log()\n    raise\n",
        ),
        (
            check_subprocess_timeout_ratchet,
            "subprocess-timeout",
            "import subprocess as sp\nsp.run(['old'])\n",
            "from subprocess import run as launch\nlaunch(['new'])\n",
            "import subprocess\nsubprocess.run([], timeout=2)\n",
        ),
    ],
)
def test_occurrences_follow_code_and_reject_new_or_duplicate_violations(repo, module, name, old, replacement, safe):
    frozen = Counter(key for _, key in module.occurrences(ast.parse(old)))
    assert sum(frozen.values()) == 1
    baseline(repo, name, {"example.py": frozen})
    write(repo, "example.py", "# unrelated edit\n" + old + safe)
    assert invoke(module, repo).returncode == 0
    for changed in [replacement, old + old]:
        write(repo, "example.py", changed)
        result = invoke(module, repo)
        assert result.returncode == 1 and "example.py:" in result.stderr


def test_filename_check_and_runner_cover_untracked_files(repo):
    for name in ["bare-except", "subprocess-timeout", "max-lines", "flaky-test"]:
        baseline(repo, name, {})
    baseline(repo, "vague-filenames", ["legacy/utils.py"])
    write(repo, "legacy/utils.py", "")
    write(repo, "tools/sqlite_utils.py", "")
    assert invoke(check_vague_filenames, repo).returncode == 0
    for name in ["utils", "helpers", "common", "misc"]:
        write(repo, f"new/{name}.py", "")
    result = invoke(run_all, repo)
    assert result.returncode == 1 and "FAIL vague-filenames" in result.stdout
    for name in ["utils", "helpers", "common", "misc"]:
        assert f"new/{name}.py" in result.stderr


def test_privacy_scans_tracked_text_in_index_and_worktree_without_printing_values(repo):
    ids = [prefix + "ab" * 16 for prefix in ("ou_", "oc_", "on_", "cli_")]
    tokens = [prefix + "synthetic1234" for prefix in ("sk-", "gho_", "ghp_")]
    values = [*ids, *tokens, "/Users/test-account"]
    files = [f"docs/example {i}.md" for i in range(len(values))]
    for name, value in zip(files, values):
        write(repo, name, value)
    write(repo, "tools/test_example.py", repr(tokens[0]))
    git(repo, "add", ".")
    write(repo, files[0], "clean in working tree")
    write(repo, "old.py", repr(ids[1]))
    write(repo, "untracked.md", ids[1])
    result = invoke(check_privacy_ratchet, repo)
    assert result.returncode == 1
    for name in [*files, "old.py"]:
        assert name in result.stderr
    for private in [*values, "tools/test_example.py", "untracked.md"]:
        assert private not in result.stdout + result.stderr
    git(repo, "rm", "-qrf", "docs")
    write(repo, "old.py", "value = 'ou_test_owner'")
    assert invoke(check_privacy_ratchet, repo).returncode == 0


def test_privacy_rejects_force_added_private_files(repo):
    for name in ("memory/projects/sample.md", "deploy/pika.toml", "tools/local.pika.sentinel.plist"):
        write(repo, name, "example")
        git(repo, "add", "-f", name)
    result = invoke(check_privacy_ratchet, repo)
    assert result.returncode == 1 and result.stderr.count("private file is tracked") == 3


def _seed_hook_and_mypy_repo(repo):
    repo_root = Path(__file__).resolve().parent.parent
    write(repo, ".githooks/pre-commit", (repo_root / ".githooks/pre-commit").read_text(encoding="utf-8"))
    for script_rel in ("scripts/import_graph.py", "scripts/check_changed.py"):
        write(repo, script_rel, (repo_root / script_rel).read_text(encoding="utf-8"))
    write(
        repo,
        "scripts/ratchets/run_all.py",
        "import os\nfrom pathlib import Path\nimport subprocess\n\n"
        'top = subprocess.run(["git", "rev-parse", "--show-toplevel"], stdout=subprocess.PIPE, text=True, check=True, timeout=15)\n'
        'if log := os.environ.get("PIKA_TEST_RATCHET_LOG"):\n'
        '    with Path(log).open("a", encoding="utf-8") as stream:\n'
        '        stream.write(top.stdout.strip() + "\\n")\n',
    )
    write(
        repo,
        "pyproject.toml",
        '[tool.ruff]\ntarget-version = "py313"\n\n'
        '[tool.mypy]\npython_version = "3.13"\nfiles = ["typed.py"]\ncache_dir = ".cache/mypy"\n',
    )
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "seed hooks and config")


def test_install_hooks_and_staged_snapshot_enforce_lint_mypy_and_ratchets(repo, tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "empty.gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    _seed_hook_and_mypy_repo(repo)
    check_changed.install_hooks(repo)
    assert git(repo, "config", "--local", "--get", "core.hooksPath") == ".githooks"
    assert (repo / ".githooks/pre-commit").stat().st_mode & 0o100
    check_changed.install_hooks(repo)  # idempotent when already set to .githooks

    ratchet_log = tmp_path / "ratchet-roots.log"
    env = dict(os.environ, PIKA_PYTHON=sys.executable, PIKA_TEST_RATCHET_LOG=str(ratchet_log))
    write(repo, "typed.py", "def add(x: int, y: int) -> int:\n    return x + y\n")
    git(repo, "add", "typed.py")
    # Dirty the working tree and add encoding attributes without staging: staged snapshot uses raw blobs.
    write(repo, ".gitattributes", "*.py working-tree-encoding=UTF-16LE\n")
    write(repo, "typed.py", "def add(x:int,y:int)->str:\n  return x+y\n")
    clean = subprocess.run(
        [str(repo / ".githooks/pre-commit")], cwd=repo, env=env, capture_output=True, text=True, timeout=60
    )
    assert clean.returncode == 0, clean.stderr + clean.stdout
    assert not (repo / check_changed.CACHE).exists()
    recorded_roots = ratchet_log.read_text(encoding="utf-8").splitlines()
    assert len(recorded_roots) == 1
    assert Path(recorded_roots[0]).is_absolute() and Path(recorded_roots[0]).resolve() != repo.resolve()
    assert "return x+y" in (repo / "typed.py").read_text(encoding="utf-8")
    (repo / ".gitattributes").unlink()

    # Stage broken formatting, then fix on disk without staging: index bytes must still fail.
    write(repo, "typed.py", "def add(x:int,y:int)->int:\n  return x+y\n")
    git(repo, "add", "typed.py")
    write(repo, "typed.py", "def add(x: int, y: int) -> int:\n    return x + y\n")
    bad_fmt = subprocess.run(
        [str(repo / ".githooks/pre-commit")], cwd=repo, env=env, capture_output=True, text=True, timeout=60
    )
    assert bad_fmt.returncode != 0

    write(repo, "typed.py", "def add(x: int, y: int) -> str:\n    return x + y\n")
    git(repo, "add", "typed.py")
    bad_type = subprocess.run(
        [str(repo / ".githooks/pre-commit")], cwd=repo, env=env, capture_output=True, text=True, timeout=60
    )
    assert bad_type.returncode != 0
    assert "Incompatible return value type" in bad_type.stdout + bad_type.stderr


def test_staged_snapshot_catches_force_added_private_file(repo, monkeypatch):
    repo_root = Path(__file__).resolve().parent.parent
    git(repo, "config", "--local", "core.splitIndex", "true")
    monkeypatch.setenv("GIT_DEFAULT_HASH", "sha256")
    write(repo, ".gitignore", ".cache/\ndeploy/pika.toml\n")
    write(repo, ".gitattributes", "notes.txt working-tree-encoding=UTF-16LE\n")
    (repo / "notes.txt").write_bytes("hello!\n".encode("utf-16-le"))
    for rel in ("scripts/ratchets/ratchet_baseline.py", "scripts/ratchets/check_privacy_ratchet.py"):
        write(repo, rel, (repo_root / rel).read_text(encoding="utf-8"))
    write(
        repo,
        "scripts/ratchets/run_all.py",
        "import subprocess, sys\nfrom pathlib import Path\n"
        'raise SystemExit(subprocess.run([sys.executable, Path(__file__).with_name("check_privacy_ratchet.py")], timeout=60).returncode)\n',
    )
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "seed privacy check")
    assert list((repo / ".git").glob("sharedindex.*"))
    check_changed.run_staged_checks(repo)
    write(repo, "deploy/pika.toml", "secret = 'example'\n")
    git(repo, "add", "-f", "deploy/pika.toml")
    with pytest.raises(subprocess.CalledProcessError):
        check_changed.run_staged_checks(repo)


def test_install_hooks_protects_existing_hooks_unless_forced(repo, tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "empty.gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    _seed_hook_and_mypy_repo(repo)
    (repo / ".githooks/pre-commit").chmod(0o654)
    check_changed.install_hooks(repo)
    assert (repo / ".githooks/pre-commit").stat().st_mode & 0o100

    git(repo, "config", "--local", "core.hooksPath", ".other-hooks")
    with pytest.raises(ValueError, match="core.hooksPath"):
        check_changed.install_hooks(repo)
    check_changed.install_hooks(repo, force=True)
    assert git(repo, "config", "--local", "--get", "core.hooksPath") == ".githooks"

    subprocess.run(["git", "config", "--local", "--unset", "core.hooksPath"], cwd=repo, check=True, timeout=15)
    hook = write(repo, ".git/hooks/pre-commit", "#!/bin/sh\nexit 0\n")
    hook.chmod(0o755)
    with pytest.raises(ValueError, match="pre-commit"):
        check_changed.install_hooks(repo)
    check_changed.install_hooks(repo, force=True)
    assert git(repo, "config", "--local", "--get", "core.hooksPath") == ".githooks"


def test_mypy_commands_checks_configured_tree_when_pyproject_changes(repo):
    write(repo, "pyproject.toml", '[tool.mypy]\npython_version = "3.13"\n')
    assert check_changed.mypy_commands(repo, [Path("pyproject.toml"), Path("typed.py")], ["typed.py"]) == [
        [*check_changed.resolve_mypy(), "--config-file", "pyproject.toml"]
    ]
    assert check_changed.mypy_commands(repo, [Path("typed.py")], ["typed.py"]) == [
        [*check_changed.resolve_mypy(), "--config-file", "pyproject.toml", "--", "typed.py"]
    ]


def test_run_checks_executes_mypy_when_configured(repo):
    _seed_hook_and_mypy_repo(repo)
    base = git(repo, "rev-parse", "HEAD")
    write(repo, "typed.py", "def ok(x: int) -> int:\n    return x\n")
    check_changed.run_checks(repo, base)
    assert (repo / check_changed.CACHE).is_file()

    write(repo, "typed.py", "def ok(x: int) -> str:\n    return x + 1\n")
    with pytest.raises(subprocess.CalledProcessError):
        check_changed.run_checks(repo, base)
