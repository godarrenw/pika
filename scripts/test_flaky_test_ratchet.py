"""Exercise the flaky-test ratchet against real AST cases and temporary Git repos."""

import ast
from collections import Counter
import json
import subprocess
import sys

import pytest

from ratchets import check_flaky_test_ratchet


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
    git(tmp_path, "config", "user.name", "Flaky Ratchet Tests")
    git(tmp_path, "config", "commit.gpgsign", "false")
    write(tmp_path, "config/ratchet-baselines/flaky-test.json", "{}\n")
    git(tmp_path, "add", ".")
    git(tmp_path, "commit", "-qm", "initial baseline")
    return tmp_path


def invoke(repo, *args):
    return subprocess.run(
        [sys.executable, check_flaky_test_ratchet.__file__, *args],
        cwd=repo,
        capture_output=True,
        text=True,
        timeout=30,
    )


def scan_rules(source):
    lines = source.splitlines()
    return [(ln, rule) for ln, _ident, rule in check_flaky_test_ratchet.occurrences(ast.parse(source), lines)]


def test_real_time_sleep_flags_unpatched_and_exempts_zero_patched_or_justified():
    flagged = (
        "import asyncio\n"
        "import time\n"
        "from time import sleep as pause\n"
        "def test_bad():\n"
        "    time.sleep(0.1)\n"
        "    pause(0.2)\n"
        "    real_sleep = asyncio.sleep\n"
        "    async def inner(other):\n"
        "        with patch.object(other.asyncio, 'sleep'):\n"
        "            await real_sleep(0.05)\n"
        "    # flaky-test-ignore: real-time-sleep\n"
        "    time.sleep(0.3)\n"
    )
    assert scan_rules(flagged) == [
        (5, "real-time-sleep"),
        (6, "real-time-sleep"),
        (10, "real-time-sleep"),
        (12, "real-time-sleep"),
    ]

    allowed = (
        "import asyncio\n"
        "import time\n"
        "from unittest.mock import patch\n"
        "@patch('time.sleep')\n"
        "def test_decorated(sleep_mock):\n"
        "    time.sleep(0.2)\n"
        "    sleep_mock.assert_called_once()\n"
        "async def test_ok(monkeypatch):\n"
        "    time.sleep(0)\n"
        "    await asyncio.sleep(0.0)\n"
        "    with patch.object(time, 'sleep'):\n"
        "        time.sleep(0.5)\n"
        "    # flaky-test-ignore: real-time-sleep -- deliberate backoff check\n"
        "    time.sleep(0.4)\n"
        "    monkeypatch.setattr(time, 'sleep', lambda _: None)\n"
        "    time.sleep(0.6)\n"
    )
    assert scan_rules(allowed) == []


def test_tight_wall_clock_flags_sub_second_and_exempts_generous_or_patched():
    flagged = (
        "import statistics\n"
        "import time\n"
        "def median_ms(op):\n"
        "    trials = []\n"
        "    for _ in range(3):\n"
        "        start = time.perf_counter_ns()\n"
        "        op()\n"
        "        trials.append((time.perf_counter_ns() - start) / 1_000_000)\n"
        "    return statistics.median(trials)\n"
        "def test_timing(self):\n"
        "    started = time.monotonic()\n"
        "    self.assertLess(time.monotonic() - started, 0.2)\n"
        "    assert (time.perf_counter() - started) <= 0.5\n"
        "    elapsed = (time.perf_counter() - started) * 1000\n"
        "    self.assertLess(elapsed, 50)\n"
        "    samples = []\n"
        "    samples.append((time.perf_counter() - started) * 1000)\n"
        "    self.assertLess(p95(samples), 25)\n"
        "    self.assertLess(median_ms(lambda: None), 120)\n"
        "    # flaky-test-ignore: tight-wall-clock\n"
        "    self.assertGreater(0.1, time.monotonic() - started)\n"
    )
    assert scan_rules(flagged) == [
        (12, "tight-wall-clock"),
        (13, "tight-wall-clock"),
        (15, "tight-wall-clock"),
        (18, "tight-wall-clock"),
        (19, "tight-wall-clock"),
        (21, "tight-wall-clock"),
    ]

    allowed = (
        "import time\n"
        "from unittest.mock import patch\n"
        "def test_ok(self):\n"
        "    started = time.monotonic()\n"
        "    self.assertLess(time.monotonic() - started, 1)\n"
        "    assert (time.perf_counter() - started) < 1.5\n"
        "    end = time.monotonic() + 2\n"
        "    self.assertGreater(end, time.monotonic())\n"
        "    with patch('time.monotonic'):\n"
        "        s = time.monotonic()\n"
        "        self.assertLess(time.monotonic() - s, 0.05)\n"
        "    # flaky-test-ignore: tight-wall-clock -- intentional microbenchmark\n"
        "    self.assertLess(time.monotonic() - started, 0.05)\n"
    )
    assert scan_rules(allowed) == []


def test_flaky_ratchet_ignores_non_test_files_tracks_baseline_and_prunes(repo):
    write(repo, "helper.py", "import time\ndef wait():\n    time.sleep(0.5)\n")
    assert invoke(repo).returncode == 0

    legacy = "import time\ndef test_legacy():\n    time.sleep(0.5)\n"
    frozen = Counter(ident for _, ident, _ in check_flaky_test_ratchet.occurrences(ast.parse(legacy)))
    assert len(frozen) == 1
    limits = write(repo, "config/ratchet-baselines/flaky-test.json", json.dumps({"test_sample.py": frozen}))

    write(repo, "test_sample.py", "# line shift\n" + legacy)
    assert invoke(repo).returncode == 0

    for broken in [legacy + "    time.sleep(0.5)\n", "import time\ndef test_new():\n    time.sleep(0.1)\n"]:
        write(repo, "test_sample.py", broken)
        result = invoke(repo)
        assert result.returncode == 1
        assert "test_sample.py:" in result.stderr

    write(repo, "test_sample.py", "def test_fixed():\n    assert True\n")
    assert invoke(repo, "--prune").returncode == 0
    assert json.loads(limits.read_text(encoding="utf-8")) == {}


def test_alias_rebind_and_captured_binding_patch_semantics():
    source = (
        "import time\n"
        "from time import monotonic as mono\n"
        "from unittest.mock import patch\n"
        "def test_rebind():\n"
        "    from time import sleep as pause\n"
        "    pause(0.2)\n"
        "    with patch('time.sleep'):\n"
        "        time.sleep(0.2)\n"
        "        pause(0.2)\n"
        "    pause = lambda _: None\n"
        "    pause(0.2)\n"
        "def test_captured_clock(self):\n"
        "    s = mono()\n"
        "    with patch('time.monotonic'):\n"
        "        self.assertLess(mono() - s, 0.1)\n"
        "        fake_s = time.monotonic()\n"
        "        self.assertLess(time.monotonic() - fake_s, 0.1)\n"
    )
    assert scan_rules(source) == [
        (6, "real-time-sleep"),
        (9, "real-time-sleep"),
        (15, "tight-wall-clock"),
    ]


def test_ignore_directives_require_comment_tokens_and_patches_must_be_unconditional():
    source = (
        "from contextlib import nullcontext\n"
        "import time\n"
        "from unittest.mock import patch\n"
        "def test_directives(cond):\n"
        "    note = '# flaky-test-ignore: real-time-sleep -- literal'\n"
        "    time.sleep(0.2)\n"
        "    x = 1  # flaky-test-ignore: real-time-sleep -- prior line\n"
        "    time.sleep(0.2)\n"
        "    with (patch('time.sleep') if cond else nullcontext()):\n"
        "        time.sleep(0.2)\n"
    )
    assert scan_rules(source) == [
        (6, "real-time-sleep"),
        (8, "real-time-sleep"),
        (10, "real-time-sleep"),
    ]


def test_branch_provenance_and_measurement_time_patch_state():
    source = (
        "import time\n"
        "from unittest.mock import patch\n"
        "def test_branches(self, cond):\n"
        "    started = time.monotonic()\n"
        "    elapsed = time.monotonic() - started\n"
        "    if cond:\n"
        "        elapsed = 0\n"
        "    self.assertLess(elapsed, 0.1)\n"
        "    if cond:\n"
        "        elapsed = 0\n"
        "    else:\n"
        "        elapsed = 1\n"
        "    self.assertLess(elapsed, 0.1)\n"
        "def test_measurement_patch_timing(self):\n"
        "    s = time.monotonic()\n"
        "    real_elapsed = time.monotonic() - s\n"
        "    with patch('time.monotonic'):\n"
        "        self.assertLess(real_elapsed, 0.1)\n"
        "        patched_s = time.monotonic()\n"
        "        patched_elapsed = time.monotonic() - patched_s\n"
        "    self.assertLess(patched_elapsed, 0.1)\n"
    )
    assert scan_rules(source) == [
        (8, "tight-wall-clock"),
        (18, "tight-wall-clock"),
    ]
