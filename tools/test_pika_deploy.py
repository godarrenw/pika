"""Deployment tests run against fake homes, state, plists and launchctl."""

import argparse
from contextlib import closing, redirect_stderr, redirect_stdout
import io
import json
import os
from pathlib import Path
import plistlib
import shlex
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from tools import pika_doctor as doctor
from tools import pika_launchagents as agents


MOCK_LAUNCHCTL = """\
import json, os, pathlib, plistlib, sys
state_path = pathlib.Path(os.environ["PIKA_TEST_LAUNCH_STATE"])
state = json.loads(state_path.read_text()) if state_path.exists() else {}
command, target, *args = sys.argv[1:]
ops = state_path.with_suffix(".ops")
with ops.open("a") as log:
    log.write(command + " " + target + "\\n")
if command == "bootstrap":
    path = pathlib.Path(args[0])
    plist = plistlib.loads(path.read_bytes())
    label = plist["Label"]
    if label == os.getenv("PIKA_TEST_FAIL_LABEL") and "-B" in plist["ProgramArguments"]:
        print("simulated bootstrap failure", file=sys.stderr)
        sys.exit(5)
    state[label] = {"path": str(path), "argv": plist["ProgramArguments"]}
elif command == "bootout":
    del state[target.rsplit("/", 1)[-1]]
elif command == "print":
    job = state.get(target.rsplit("/", 1)[-1])
    if not job:
        print("Could not find service in domain", file=sys.stderr)
        sys.exit(113)
    argv = job["argv"]
    print(target + " = {")
    print("\\tpath = " + job["path"])
    print("\\tprogram = " + argv[0])
    print("\\targuments = {")
    for arg in argv:
        print("\\t\\t" + arg)
    print("\\t}\\n}")
    sys.exit(0)
else:
    sys.exit(99)
state_path.write_text(json.dumps(state))
"""


class DeploymentTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="pika deploy test ")
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name).resolve()
        self.home = self.base / "fake home"
        self.home.mkdir()
        fake_bin = self.base / "fake bin"
        fake_bin.mkdir()
        (fake_bin / "dirname").symlink_to("/usr/bin/dirname")
        self.state = self.base / "launchctl.json"
        launchctl = fake_bin / "launchctl"
        launchctl.write_text(
            f'#!/bin/sh\nexec {shlex.quote(sys.executable)} -B -c {shlex.quote(MOCK_LAUNCHCTL)} "$@"\n'
        )
        launchctl.chmod(0o700)
        self.env = {
            "HOME": str(self.home),
            "TMPDIR": str(self.base),
            "PATH": str(fake_bin),
            "PIKA_PYTHON": sys.executable,
            "PIKA_TEST_LAUNCH_STATE": str(self.state),
        }
        env_patch = patch.dict(os.environ, self.env)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        self.root = self.base / "Pika & Co"
        for agent in agents.AGENTS.values():
            script = self.root / agent.script
            script.parent.mkdir(parents=True, exist_ok=True)
            script.touch()
        self.private = self.root / ".pika-feishu"
        self.installed = self.home / "Library/LaunchAgents"
        self.config = self.base / "Pika deploy.toml"
        self.python = self.root / "python env/bin/python3"
        self.python.parent.mkdir(parents=True)
        self.set_runtime()
        self.config.write_text('[deployment]\npython = "python env/bin/python3"\nmin_free_mib = 1\n')
        self.args = ["--root", str(self.root), "--config", str(self.config)]
        self.deployment = agents.load_deployment(
            argparse.Namespace(
                root=self.root,
                config=self.config,
                python=None,
                launchagents_dir=None,
            )
        )

    def set_runtime(self, python=(3, 13, 1), sqlite=(3, 51, 3), **imports):
        # Stub the interpreter probe so results are independent of installed packages and SQLite.
        result = {"python": python, "sqlite3": sqlite, "lark_oapi": None, "urllib3": None, **imports}
        self.python.write_text(f"#!/bin/sh\nprintf '%s\\n' '{json.dumps(result)}'\n")
        self.python.chmod(0o700)

    def write_plists(self, *, loaded=False, legacy=False):
        self.installed.mkdir(parents=True, exist_ok=True)
        plists = agents.build_plists(self.deployment)
        jobs = {}
        for label, plist in plists.items():
            path = self.installed / (label + ".plist")
            argv = plist["ProgramArguments"]
            if legacy:
                argv[:] = ["/bin/bash", "/old path/wrapper.sh", *argv[2:]]
            path.write_bytes(plistlib.dumps(plist))
            jobs[label] = {"path": str(path), "argv": argv}
        if loaded:
            self.state.write_text(json.dumps(jobs))
        return jobs

    def doctor(self, *args):
        stdout, stderr = io.StringIO(), io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            try:
                code = doctor.main([*self.args, "--json", *args])
            except SystemExit as exc:
                code = exc.code
        report = json.loads(stdout.getvalue()) if stdout.getvalue() else None
        if report:
            self.assertEqual(report["exit_code"], code)
        return code, report, stderr.getvalue()

    def bootstrap(self, *args, environment=None):
        return subprocess.run(
            [agents.ROOT / "deploy/bootstrap.sh", *self.args, *args],
            env={**os.environ, **(environment or {})},
            capture_output=True,
            text=True,
            timeout=15,
        )

    def test_python_argv_flags(self):
        for flags in (
            ["-B"],
            ["-I", "-u"],
            ["-BIu"],
            ["-W", "warning.py", "-X", "dev"],
            ["-Wignore", "-B", "--"],
            ["-BW", "warning.py"],
            ["--check-hash-based-pycs", "always"],
        ):
            with self.subTest(flags=flags):
                self.assertEqual(
                    agents.extract_script_and_subcmd(
                        [
                            "/some env/bin/python3.13",
                            *flags,
                            "/Pika & Co/bridge.py",
                            "listen",
                        ]
                    ),
                    ("/Pika & Co/bridge.py", "listen"),
                )

    def test_wrapper_argv(self):
        for prefix in (
            ["/bin/bash", "/old path/run sentinel.sh"],
            ["/old path/run sentinel.sh"],
            ["/usr/bin/env", "python3", "-I"],
            ["/bin/bash", "/old path/run.sh", "python3", "-B"],
        ):
            with self.subTest(prefix=prefix):
                self.assertEqual(
                    agents.extract_script_and_subcmd([*prefix, "/Pika & Co/event_watcher.py", "watch"]),
                    ("/Pika & Co/event_watcher.py", "watch"),
                )

    def test_no_python_script(self):
        for argv in (
            [],
            ["/bin/bash", "run.sh"],
            ["python3", "-m", "x", "bridge.py", "listen"],
            ["python3", "-c", "pass", "bridge.py"],
            ["python3", "-Bm", "x", "bridge.py"],
            ["python3", "-W"],
        ):
            with self.subTest(argv=argv):
                self.assertEqual(agents.extract_script_and_subcmd(argv), (None, None))
        self.assertEqual(agents.extract_script_and_subcmd(["python", "script.py"]), ("script.py", None))

    def test_plist_round_trip_under_paths_with_spaces(self):
        self.config.write_text(
            "[deployment] # paths may contain a literal #\n"
            r'python = "python\u0020env/bin/python3"'
            "\n"
            "min_free_mib = +1_024\n"
            "path = [ '/bin#literal', # inline comment\n"
            '  "/usr/bin",\n'
            "]\n[environment]\nPIKA_OWNER_OPEN_ID = 'ou_test_owner'\n",
            encoding="utf-8",
        )
        deployment = agents.load_deployment(
            argparse.Namespace(
                root=self.root,
                config=self.config,
                python=None,
                launchagents_dir=None,
            )
        )
        self.assertEqual(deployment.min_free_mib, 1024)
        self.assertEqual(deployment.path, ("/bin#literal", "/usr/bin"))
        plists = agents.build_plists(deployment)
        services = {
            "local.pika.feishu": ("feishu-bridge/bridge.py", ["listen"], "listener.log"),
            "local.pika.sentinel": (
                "tools/event_watcher.py",
                ["watch", "--interval", "60", "--dispatch"],
                "sentinel.log",
            ),
            "local.pika.watchdog": ("tools/health_watchdog.py", ["check", "--heal"], "watchdog.log"),
        }
        self.assertEqual(set(plists), set(services))
        for label, (script, args, log) in services.items():
            plist = plistlib.loads(plistlib.dumps(plists[label]))
            self.assertEqual(plist["WorkingDirectory"], str(self.root))
            self.assertEqual(plist["Umask"], 0o077)
            self.assertEqual(plist["EnvironmentVariables"]["PIKA_HOME"], str(self.root))
            self.assertEqual(plist["EnvironmentVariables"]["PIKA_CONFIG"], "")
            self.assertEqual(plist["EnvironmentVariables"]["PIKA_LAUNCHAGENTS_DIR"], str(self.installed))
            self.assertEqual(plist["EnvironmentVariables"]["PIKA_OWNER_OPEN_ID"], "ou_test_owner")
            self.assertEqual(plist["ProgramArguments"], [str(self.python), "-B", str(self.root / script), *args])
            self.assertEqual(plist["StandardErrorPath"], str(self.private / log))
        self.assertIs(plists["local.pika.feishu"]["KeepAlive"], True)
        self.assertEqual(plists["local.pika.watchdog"]["StartInterval"], 120)

    def test_doctor_offline_success_without_any_launchctl_calls(self):
        self.write_plists()
        code, report, _ = self.doctor()
        self.assertEqual(code, 0)
        self.assertTrue(any(row["status"] == "skip" for row in report["checks"]))
        self.assertFalse(self.state.with_suffix(".ops").exists())

    def test_doctor_live_success(self):
        self.write_plists(loaded=True)
        self.private.mkdir(mode=0o700)
        code, report, _ = self.doctor("--live")
        self.assertEqual(code, 0)
        self.assertEqual(sum(row["name"].endswith(".loaded") and row["status"] == "ok" for row in report["checks"]), 3)
        self.assertEqual(
            [line.split()[0] for line in self.state.with_suffix(".ops").read_text().splitlines()], ["print"] * 3
        )

    def test_doctor_cli_json_exit_code(self):
        self.write_plists()
        if sys.version_info >= agents.MIN_PYTHON:
            entry_point = [agents.ROOT / "tools/pika_doctor.py"]
        else:
            # The standalone doctor requires 3.11; test its command handler
            # in a 3.9 subprocess to exercise configuration and JSON output.
            entry_point = ["-c", "from tools.pika_doctor import main; raise SystemExit(main())"]
        result = subprocess.run(
            [sys.executable, "-B", *entry_point, *self.args, "--json"],
            cwd=agents.ROOT,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["exit_code"], 0)

    def test_doctor_fails_for_each_bad_sqlite_release(self):
        self.write_plists()
        for patch_version in range(3):
            with self.subTest(patch_version=patch_version):
                self.set_runtime(sqlite=(3, 51, patch_version))
                code, report, _ = self.doctor()
                self.assertEqual(code, 1)
                self.assertTrue(
                    any(row["name"] == "sqlite" and "WAL-reset" in row["detail"] for row in report["checks"])
                )

    def test_doctor_enforces_python_and_imports(self):
        self.write_plists()
        self.set_runtime(python=(3, 10, 0), lark_oapi="ModuleNotFoundError", urllib3="ImportError")
        code, report, _ = self.doctor()
        self.assertEqual(code, 1)
        self.assertEqual(
            {row["name"] for row in report["checks"] if row["status"] == "fail"}, {"python", "lark_oapi", "urllib3"}
        )

    def test_doctor_config_and_argument_errors(self):
        for args in (["--root", str(self.base)], ["--unknown"]):
            with self.subTest(args=args):
                code, report, message = self.doctor(*args)
                self.assertEqual(code, 2)
                self.assertTrue(message or report["checks"][0]["name"] == "configuration")
        for toml in (
            "[deployment\n",
            '[deployment]\nmin_free_mib = "1"\n',
            "[deployment]\nmin_free_mib = true\n",
            "[deployment]\n[deployment]\n",
            "[deployment]\nmin_free_mib = 1\nmin_free_mib = 2\n",
            '[deployment]\npython = "unclosed\n',
            '[deployment]\npath = ["/bin"\n',
            '[deployment]\npath = ["/bin" "/usr/bin"]\n',
            '[deployment]\npath = ["/bin", false]\n',
            "[deployment]\nmin_free_mib = 01\n",
            '[deployment]\npython = "\\q"\n',
            '[deployment]\n[environment]\nPIKA_HOME = "/tmp/somewhere-else"\n',
            "[deployment]\n[environment]\nPIKA_INBOX_CHAT_ID = 123\n",
        ):
            with self.subTest(toml=toml):
                self.config.write_text(toml)
                self.assertEqual(self.doctor()[0], 2)

    def test_doctor_flags_disk_headroom(self):
        self.write_plists()
        with patch.object(doctor.shutil, "disk_usage", return_value=argparse.Namespace(free=0)):
            code, report, _ = self.doctor()
        self.assertEqual(code, 1)
        self.assertTrue(any(row["name"] == "disk" and row["status"] == "fail" for row in report["checks"]))

    def test_doctor_rejects_loaded_drift_even_if_script_and_subcommand_match(self):
        jobs = self.write_plists(loaded=True)
        self.private.mkdir(mode=0o700)
        jobs["local.pika.feishu"]["argv"].insert(1, "-I")
        self.state.write_text(json.dumps(jobs))
        code, report, _ = self.doctor("--live")
        self.assertEqual(code, 1)
        failures = [row for row in report["checks"] if row["status"] == "fail"]
        self.assertEqual([row["name"] for row in failures], ["local.pika.feishu.loaded"])
        self.assertIn("subcommand='listen'", failures[0]["detail"])

    def test_doctor_handles_malformed_plist(self):
        self.write_plists()
        (self.installed / "local.pika.feishu.plist").write_text("<plist><dict>")
        code, report, _ = self.doctor()
        self.assertEqual(code, 1)
        self.assertTrue(any("invalid plist" in row["detail"] for row in report["checks"]))

    def test_doctor_rejects_legacy_wrapper_even_when_loaded_argv_matches(self):
        self.write_plists(loaded=True, legacy=True)
        self.private.mkdir(mode=0o700)
        code, report, _ = self.doctor("--live")
        self.assertEqual(code, 1)
        failures = {row["name"]: row["detail"] for row in report["checks"] if row["status"] == "fail"}
        self.assertEqual(set(failures), set(agents.AGENTS))
        self.assertIn("subcommand='watch'", failures["local.pika.sentinel"])

    def test_doctor_checks_private_modes_and_symlinks(self):
        self.write_plists()
        self.private.mkdir()
        self.private.chmod(0o755)
        private_file = self.private / "bridge.json"
        private_file.touch()
        private_file.chmod(0o644)
        (self.private / "link").symlink_to(private_file)
        code, report, _ = self.doctor()
        self.assertEqual(code, 1)
        details = next(row["detail"] for row in report["checks"] if row["name"] == "private_permissions")
        for expected in ("0755, expected 0700", "0644, expected 0600", "unexpected file type"):
            self.assertIn(expected, details)

    def test_doctor_quick_check_success_and_corruption(self):
        self.write_plists()
        self.private.mkdir(mode=0o700)
        database = self.private / "bridge #1.sqlite"
        database.touch(mode=0o600)
        with closing(sqlite3.connect(database)) as connection:
            connection.execute("CREATE TABLE inbox (id INTEGER PRIMARY KEY)")
        first = database.read_bytes()
        self.assertEqual(self.doctor()[0], 0)
        self.assertEqual(database.read_bytes(), first)
        self.assertEqual(list(self.private.iterdir()), [database])
        database.write_bytes(b"not a database" * 200)
        before = database.read_bytes()
        code, report, _ = self.doctor()
        self.assertEqual(code, 1)
        self.assertTrue(
            any(row["name"] == "sqlite_quick_check" and row["status"] == "fail" for row in report["checks"])
        )
        self.assertEqual(database.read_bytes(), before)
        self.assertEqual(list(self.private.iterdir()), [database])

    def test_quick_check_includes_committed_wal_without_touching_source_sidecars(self):
        self.private.mkdir(mode=0o700)
        database = self.private / "live.sqlite"
        database.touch(mode=0o600)
        with closing(sqlite3.connect(database)) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("CREATE TABLE from_wal (data TEXT)")
            connection.execute("INSERT INTO from_wal VALUES ('committed')")
            connection.commit()
            source_files = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.private.iterdir()}
            connect = sqlite3.connect

            def check_scratch(filename, **kwargs):
                self.assertIn("mode=ro", filename)
                db = connect(filename, **kwargs)
                self.assertEqual(db.execute("SELECT data FROM from_wal").fetchone(), ("committed",))
                return db

            with patch.object(doctor.sqlite3, "connect", side_effect=check_scratch):
                self.assertEqual(doctor.quick_check(database), [("ok",)])
            self.assertEqual({p: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.private.iterdir()}, source_files)

    def test_bootstrap_dry_run_leaves_home_and_repo_untouched(self):
        before = sorted(self.root.rglob("*"))
        result = self.bootstrap("--dry-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(result.stdout.splitlines()), 3)
        self.assertIn(str(self.root / "feishu-bridge/bridge.py"), result.stdout)
        self.assertIn(str(self.installed), result.stdout)
        self.assertEqual(list(self.home.iterdir()), [])
        self.assertEqual(sorted(self.root.rglob("*")), before)
        self.assertFalse(self.state.with_suffix(".ops").exists())

    def test_bootstrap_is_idempotent(self):
        result = self.bootstrap()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("3 installed or reloaded", result.stdout)
        self.assertEqual(self.private.stat().st_mode & 0o777, 0o700)
        self.assertEqual(len(list(self.installed.glob("*.plist"))), 3)
        self.assertTrue(all(p.stat().st_mode & 0o777 == 0o600 for p in self.installed.glob("*.plist")))
        identities = [path.stat().st_ino for path in sorted(self.installed.glob("*.plist"))]
        self.state.with_suffix(".ops").unlink()
        result = self.bootstrap()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("3 unchanged", result.stdout)
        self.assertEqual([path.stat().st_ino for path in sorted(self.installed.glob("*.plist"))], identities)
        self.assertEqual(
            [line.split()[0] for line in self.state.with_suffix(".ops").read_text().splitlines()], ["print"] * 3
        )

    def test_bootstrap_blocks_bad_runtime_before_installing(self):
        self.set_runtime(sqlite=(3, 51, 0))
        result = self.bootstrap()
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("WAL-reset", result.stderr)
        self.assertEqual(list(self.home.iterdir()), [])
        self.assertFalse(self.private.exists())
        self.assertFalse(self.state.with_suffix(".ops").exists())

    def test_bootstrap_rolls_back_clean_install(self):
        result = self.bootstrap(environment={"PIKA_TEST_FAIL_LABEL": "local.pika.sentinel"})
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("simulated bootstrap failure", result.stderr)
        self.assertEqual(list(self.installed.iterdir()), [])
        self.assertEqual(json.loads(self.state.read_text()), {})
        self.assertFalse(self.private.exists())

    def test_bootstrap_rolls_back_previous_loaded_jobs_and_plists(self):
        previous = self.write_plists(loaded=True, legacy=True)
        original_files = {path.name: (path.read_bytes(), path.stat().st_ino) for path in self.installed.iterdir()}
        result = self.bootstrap(environment={"PIKA_TEST_FAIL_LABEL": "local.pika.watchdog"})
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn("simulated bootstrap failure", result.stderr)
        self.assertEqual(json.loads(self.state.read_text()), previous)
        self.assertEqual(
            {path.name: (path.read_bytes(), path.stat().st_ino) for path in self.installed.iterdir()}, original_files
        )


if __name__ == "__main__":
    unittest.main()
