"""Unit tests for transitive import-graph selection and cross-commit diffing."""

from __future__ import annotations

import json
from pathlib import Path
import subprocess
import sys

import pytest

import check_changed
import import_graph


def write(root: Path, name: str, contents: str) -> Path:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(contents, encoding="utf-8")
    return path


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=root, text=True, timeout=15).strip()


@pytest.fixture
def git_repo(tmp_path: Path) -> Path:
    git(tmp_path, "init", "-q", "-b", "main")
    git(tmp_path, "config", "user.email", "tests@example.invalid")
    git(tmp_path, "config", "user.name", "Graph Tests")
    git(tmp_path, "config", "commit.gpgsign", "false")
    write(tmp_path, ".gitignore", ".cache/\n")
    write(tmp_path, "tools/leaf.py", "VAL = 1\n")
    write(tmp_path, "tools/mid.py", "from tools import leaf\n")
    write(tmp_path, "feishu-bridge/top.py", "from tools import mid\n")
    write(tmp_path, "tools/test_mid.py", "from tools import mid\n\ndef test_ok():\n    assert mid.leaf.VAL == 1\n")
    write(tmp_path, "feishu-bridge/test_top.py", "import top\n\ndef test_top():\n    assert top.mid.leaf.VAL == 1\n")
    write(tmp_path, "tools/test_other.py", "def test_other():\n    assert True\n")
    git(tmp_path, "add", ".")
    git(tmp_path, "commit", "-qm", "seed repo")
    return tmp_path


def test_transitive_chain_diamond_and_cycle_without_infinite_loop(tmp_path: Path) -> None:
    write(tmp_path, "tools/a.py", "import b\n")
    write(tmp_path, "tools/b.py", "import a\n")
    write(tmp_path, "tools/c.py", "from . import b\n")
    write(tmp_path, "feishu-bridge/d.py", "from tools import a\nimport c\n")
    write(tmp_path, "feishu-bridge/test_d.py", "import d\n")
    write(tmp_path, "tools/test_b.py", "from tools.b import x\n")
    write(tmp_path, "tools/test_untouched.py", "assert True\n")

    plan = import_graph.plan_test_selection(tmp_path, [Path("tools/a.py")])
    assert plan.full_suite is False
    assert plan.tests == (Path("feishu-bridge/test_d.py"), Path("tools/test_b.py"))


def test_relative_nested_and_deleted_module_selection(tmp_path: Path) -> None:
    write(tmp_path, "scripts/card_fixtures/validate_card.py", "ok = True\n")
    write(tmp_path, "scripts/card_fixtures/render_fixtures.py", "from . import validate_card\n")
    write(
        tmp_path, "scripts/card_fixtures/test_card_fixtures.py", "from scripts.card_fixtures import render_fixtures\n"
    )
    write(tmp_path, "tools/pkg/__init__.py", "from .sub import val\n")
    write(tmp_path, "tools/pkg/sub.py", "V = 1\n")
    write(tmp_path, "tools/pkg/nested/leaf.py", "X = 2\n")
    write(tmp_path, "tools/pkg/nested/test_leaf.py", "from . import leaf\n")
    write(tmp_path, "tools/consumer.py", "from ..pkg import val\n")
    write(tmp_path, "tools/test_pkg_consumer.py", "import tools.pkg\n")
    write(tmp_path, "tools/test_deleted_consumer.py", "import removed_mod\n")

    assert import_graph.select_tests(tmp_path, [Path("scripts/card_fixtures/validate_card.py")]) == [
        Path("scripts/card_fixtures/test_card_fixtures.py")
    ]
    assert import_graph.select_tests(tmp_path, [Path("tools/pkg/sub.py")]) == [
        Path("tools/pkg/nested/test_leaf.py"),
        Path("tools/test_pkg_consumer.py"),
    ]
    assert import_graph.select_tests(tmp_path, [Path("tools/pkg/__init__.py")]) == [
        Path("tools/pkg/nested/test_leaf.py"),
        Path("tools/test_pkg_consumer.py"),
    ]
    assert import_graph.select_tests(tmp_path, [Path("tools/removed_mod.py")]) == [
        Path("tools/test_deleted_consumer.py")
    ]


@pytest.mark.parametrize(
    "trigger",
    [
        "conftest.py",
        "pyproject.toml",
        "scripts/ratchets/run_all.py",
        "config/ratchet-baselines/max-lines.json",
        ".github/workflows/ci.yml",
        ".githooks/pre-commit",
        "scripts/check_changed.py",
        "scripts/import_graph.py",
    ],
)
def test_global_triggers_select_full_suite(tmp_path: Path, trigger: str) -> None:
    write(tmp_path, "feishu-bridge/test_a.py", "")
    write(tmp_path, "tools/test_b.py", "")
    write(tmp_path, "scripts/card_fixtures/test_c.py", "")
    plan = import_graph.plan_test_selection(tmp_path, [Path(trigger)])
    assert plan.full_suite is True
    assert plan.tests == (
        Path("feishu-bridge/test_a.py"),
        Path("scripts/card_fixtures/test_c.py"),
        Path("tools/test_b.py"),
    )


def test_indirect_edges_policy_lint_docs_and_fail_closed_cases(tmp_path: Path) -> None:
    write(tmp_path, "feishu-bridge/orca_runtime.py", "def call(): pass\n")
    write(tmp_path, "tools/event_watcher.py", "def watch(): pass\n")
    write(tmp_path, "tools/test_wave2c_sentinel_perf.py", "import event_watcher\n")
    write(tmp_path, "tools/test_pika_deploy.py", "")
    write(tmp_path, "tools/test_pika_policy_lint.py", "")

    sentinel_plan = import_graph.plan_test_selection(tmp_path, [Path("feishu-bridge/orca_runtime.py")])
    assert sentinel_plan.full_suite is False
    assert sentinel_plan.tests == (Path("tools/test_pika_policy_lint.py"), Path("tools/test_wave2c_sentinel_perf.py"))

    deploy_plan = import_graph.plan_test_selection(tmp_path, [Path("deploy/bootstrap.sh")])
    assert deploy_plan.full_suite is False
    assert deploy_plan.tests == (Path("tools/test_pika_deploy.py"),)

    docs_plan = import_graph.plan_test_selection(tmp_path, [Path("README.md")])
    assert docs_plan.full_suite is False
    assert docs_plan.tests == ()

    write(tmp_path, "feishu-bridge/test_issue1_background_queue.py", "")
    dispatch_plan = import_graph.plan_test_selection(tmp_path, [Path("feishu-bridge/prompt_modules/dispatch.md")])
    assert dispatch_plan.full_suite is False
    assert dispatch_plan.tests == (
        Path("feishu-bridge/test_issue1_background_queue.py"),
        Path("tools/test_pika_policy_lint.py"),
    )

    prompt_plan = import_graph.plan_test_selection(tmp_path, [Path("feishu-bridge/prompt_modules/qa.md")])
    assert prompt_plan.full_suite is False
    assert prompt_plan.tests == (Path("tools/test_pika_policy_lint.py"),)

    unmapped_plan = import_graph.plan_test_selection(tmp_path, [Path("config/new_runtime.json")])
    assert unmapped_plan.full_suite is True

    write(tmp_path, "tools/broken.py", "def bad(:\n")
    syntax_plan = import_graph.plan_test_selection(tmp_path, [Path("tools/event_watcher.py")])
    assert syntax_plan.full_suite is True
    assert "syntax error" in syntax_plan.reason


def test_cross_commit_diff_and_pr_merge_base_resolution(git_repo: Path) -> None:
    base_sha = git(git_repo, "rev-parse", "HEAD")
    git(git_repo, "checkout", "-qb", "feature")
    write(git_repo, "tools/leaf.py", "VAL = 2\n")
    git(git_repo, "add", "tools/leaf.py")
    git(git_repo, "commit", "-qm", "update leaf")
    write(git_repo, "tools/extra.py", "X = 1\n")
    git(git_repo, "add", "tools/extra.py")
    git(git_repo, "commit", "-qm", "add extra")
    feature_sha = git(git_repo, "rev-parse", "HEAD")

    # Advance main independently and add an unrelated untracked file in worktree.
    git(git_repo, "checkout", "-q", "main")
    write(git_repo, "tools/test_other.py", "def test_other():\n    assert 1 == 1\n")
    git(git_repo, "add", "tools/test_other.py")
    git(git_repo, "commit", "-qm", "main-only change")
    main_sha = git(git_repo, "rev-parse", "HEAD")
    write(git_repo, "tools/untracked_ignored_in_commit_diff.py", "import test_other\n")

    diff_base = check_changed.resolve_diff_base(git_repo, "main", head="feature")
    assert diff_base == base_sha
    changed = check_changed.changed_files(git_repo, diff_base, head="feature")
    assert changed == [Path("tools/extra.py"), Path("tools/leaf.py")]

    # Simulate GitHub PR merge commit where HEAD^1 is main_sha and HEAD^2 is feature_sha.
    git(git_repo, "merge", "--no-ff", "-qm", "Merge feature into main", "feature")
    assert check_changed.resolve_diff_base(git_repo, base_sha, head="HEAD", event_name="pull_request") == main_sha

    out = subprocess.check_output(
        [
            sys.executable,
            check_changed.__file__,
            "--select-json",
            "--base-ref",
            main_sha,
            "--head-ref",
            feature_sha,
        ],
        cwd=git_repo,
        text=True,
        timeout=30,
    )
    payload = json.loads(out)
    assert payload["full_suite"] is False
    assert payload["tests"] == ["feishu-bridge/test_top.py", "tools/test_mid.py"]


def test_cli_tests_only_and_timed_suite_serial_isolation(git_repo: Path) -> None:
    write(git_repo, "README.md", "# Pika\n")
    git(git_repo, "add", "README.md")
    git(git_repo, "commit", "-qm", "docs change")
    docs_run = subprocess.run(
        [sys.executable, check_changed.__file__, "--tests-only", "--base-ref", "HEAD~1", "--head-ref", "HEAD"],
        cwd=git_repo,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert docs_run.returncode == 0, docs_run.stderr
    assert "Selected 0 test file(s)" in docs_run.stdout

    feature_run = subprocess.run(
        [
            sys.executable,
            check_changed.__file__,
            "--tests-only",
            "--base-ref",
            "HEAD~1",
            "--head-ref",
            "HEAD",
            "--all-tests",
            "--workers",
            "auto",
        ],
        cwd=git_repo,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert feature_run.returncode == 0, feature_run.stderr + feature_run.stdout
    assert "Selected 3 test file(s) (full:" in feature_run.stdout

    files = list(
        map(
            Path,
            [
                "tools/test_one.py",
                "tools/test_two.py",
                "feishu-bridge/test_wave2c_cards_orca.py",
                "tools/test_wave2c_sentinel_perf.py",
            ],
        )
    )
    parallel, timed = check_changed.pytest_commands(files, use_xdist=True, workers="auto")
    assert parallel[3:] == ["-n", "auto", "--dist=loadfile", "--", "tools/test_one.py", "tools/test_two.py"]
    assert timed[3:] == ["--", "feishu-bridge/test_wave2c_cards_orca.py", "tools/test_wave2c_sentinel_perf.py"]
