"""Regression tests for private state directory permissions and doctor/hygiene checks."""

from contextlib import closing
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import stat
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from tools import pika_doctor as doctor
from tools import runtime_hygiene as hygiene
from tools import sqlite_utils as sql
from tools import state_files as files

_BRIDGE_DIR = str(Path(__file__).resolve().parents[1] / "feishu-bridge")
if _BRIDGE_DIR not in sys.path:
    sys.path.insert(0, _BRIDGE_DIR)

import deepseek_client  # noqa: E402
import progress_monitor  # noqa: E402
import windows  # noqa: E402


class PrivatePermissionsTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.private = self.root / ".pika-feishu"
        self.private.mkdir(mode=0o700)

    def test_open_private_append_enforces_0600_and_rejects_symlinks(self):
        created = self.private / "new.lock"
        with files.open_private_append(created) as stream:
            stream.write(b"a")
        self.assertEqual(stat.S_IMODE(created.stat().st_mode), 0o600)

        loose = self.private / "loose.lock"
        loose.write_bytes(b"old")
        loose.chmod(0o644)
        with files.open_private_append(loose, encoding="utf-8") as stream:
            stream.write("new")
        self.assertEqual(stat.S_IMODE(loose.stat().st_mode), 0o600)
        self.assertEqual(loose.read_text(), "oldnew")

        link = self.private / "link.lock"
        link.symlink_to(loose)
        with self.assertRaises(OSError):
            files.open_private_append(link)

    def test_open_writer_enforces_0600_on_database_and_sidecars(self):
        path = self.private / "secure.sqlite"
        with closing(sql.open_writer(path)) as db:
            db.execute("CREATE TABLE items(id INTEGER PRIMARY KEY)")
            for suffix in ("", "-wal", "-shm"):
                candidate = path.with_name(path.name + suffix)
                if candidate.exists():
                    self.assertEqual(stat.S_IMODE(candidate.stat().st_mode), 0o600)
        path.chmod(0o644)
        with closing(sql.open_writer(path)):
            pass
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)

    def test_deepseek_usage_and_bridge_health_enforce_0600(self):
        usage_log = self.private / "deepseek_direct_usage.jsonl"
        deepseek_client.record_direct_usage({"id": "r1"}, caller="test", usage_log_path=usage_log)
        self.assertEqual(stat.S_IMODE(usage_log.stat().st_mode), 0o600)
        usage_log.chmod(0o644)
        deepseek_client.record_direct_usage({"id": "r2"}, caller="test", usage_log_path=usage_log)
        self.assertEqual(stat.S_IMODE(usage_log.stat().st_mode), 0o600)

        health_path = self.private / "bridge_health.json"
        health_path.write_text("{}")
        health_path.chmod(0o644)
        stub_bridge = type(
            "StubBridge",
            (),
            {
                "PRIVATE": self.private,
                "_health_lock": __import__("threading").Lock(),
                "_health": {"ready_keys": [], "warnings": []},
            },
        )()
        progress_monitor.write_bridge_health(stub_bridge, ready="ws")
        self.assertEqual(stat.S_IMODE(health_path.stat().st_mode), 0o600)

    def _deployment(self):
        return SimpleNamespace(private=self.private)

    def test_doctor_runs_quick_check_when_unrelated_private_files_have_loose_modes(self):
        database = self.private / "bridge.sqlite"
        database.touch(mode=0o600)
        with closing(sqlite3.connect(database)) as connection:
            connection.execute("CREATE TABLE inbox (id INTEGER PRIMARY KEY)")
        database.chmod(0o600)

        cache_dir = self.private / "cache"
        cache_dir.mkdir(mode=0o700)
        meta = cache_dir / "remote_meta.meta.json"
        meta.write_text("{}")
        meta.chmod(0o644)
        update_state = self.private / "update-state.json"
        update_state.write_text("{}")
        update_state.chmod(0o644)

        rows = list(doctor.check_private(self._deployment()))
        perm_row = next(row for row in rows if row["name"] == "private_permissions")
        self.assertEqual(perm_row["status"], "fail")
        quick_rows = [row for row in rows if row["name"] == "sqlite_quick_check"]
        self.assertEqual(len(quick_rows), 1)
        self.assertEqual(quick_rows[0]["status"], "ok")
        self.assertIn("bridge.sqlite: ok", quick_rows[0]["detail"])

    def test_doctor_skips_only_databases_with_blocked_permissions(self):
        clean_db = self.private / "clean.sqlite"
        clean_db.touch(mode=0o600)
        with closing(sqlite3.connect(clean_db)) as connection:
            connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        clean_db.chmod(0o600)

        loose_db = self.private / "loose.sqlite"
        loose_db.touch(mode=0o600)
        with closing(sqlite3.connect(loose_db)) as connection:
            connection.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        loose_db.chmod(0o644)

        with patch.object(doctor, "quick_check", wraps=doctor.quick_check) as qc:
            rows = list(doctor.check_private(self._deployment()))
        qc.assert_called_once_with(clean_db)
        quick_rows = {row["detail"].split(":", 1)[0]: row for row in rows if row["name"] == "sqlite_quick_check"}
        self.assertEqual(quick_rows["clean.sqlite"]["status"], "ok")
        self.assertEqual(quick_rows["loose.sqlite"]["status"], "skip")

    def test_deepseek_chat_completion_ignores_non_regular_usage_log(self):
        with self.assertRaises(ValueError):
            files.open_private_append(Path("/dev/null"))
        receipt = {
            "id": "ds-devnull-1",
            "model": "deepseek-flash",
            "choices": [{"message": {"content": "ok"}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2},
        }
        with (
            patch.dict(os.environ, {"PIKA_DEEPSEEK_USAGE_LOG": "/dev/null"}),
            patch("deepseek_client._resolve_direct_credential", return_value="unit-key"),
            patch("deepseek_client.urllib.request.build_opener") as factory,
        ):
            opener = factory.return_value
            opener.open.side_effect = [OSError("magpie down"), io.BytesIO(json.dumps(receipt).encode())]
            result, route, status = deepseek_client.chat_completion(
                {"messages": [{"role": "user", "content": "hi"}]},
                caller="unit-test",
                fallback_direct=True,
            )
        self.assertEqual((route, status), ("direct", 200))
        self.assertEqual(result["id"], "ds-devnull-1")
        self.assertEqual(result["choices"][0]["message"]["content"], "ok")

    def test_launch_lock_tightens_existing_0644_lock_without_replacing_inode(self):
        db_path = self.private / "bridge.sqlite"
        with closing(sqlite3.connect(db_path)) as db:
            marker = "room:oc_test"
            locks_dir = self.private / ".window-locks"
            locks_dir.mkdir(mode=0o700)
            key = hashlib.sha256(os.fsencode(str(db_path)) + b"\0" + marker.encode()).hexdigest()
            lock_file = locks_dir / key
            lock_file.write_bytes(b"existing")
            lock_file.chmod(0o644)
            original_ino = lock_file.stat().st_ino
            with windows._launch_lock(db, marker):
                info = lock_file.stat()
                self.assertEqual(stat.S_IMODE(info.st_mode), 0o600)
                self.assertEqual(info.st_ino, original_ino)

    def test_hygiene_tightens_many_sibling_directories(self):
        parent = self.private / "siblings"
        parent.mkdir(mode=0o755)
        for idx in range(250):
            sub = parent / f"dir-{idx:03d}"
            sub.mkdir(mode=0o755)
            sub.chmod(0o755)
            leaf = sub / "state.json"
            leaf.write_text("{}", encoding="utf-8")
            leaf.chmod(0o644)

        report = hygiene.run_hygiene_cycle(private_dir=self.private, media_dir=self.private / "media", reap_orca=False)
        self.assertEqual(report["errors"], {})
        self.assertIn("siblings/dir-000/state.json", report["tightened_permissions"])
        self.assertIn("siblings/dir-249/state.json", report["tightened_permissions"])
        self.assertEqual(stat.S_IMODE((parent / "dir-249" / "state.json").stat().st_mode), 0o600)


if __name__ == "__main__":
    unittest.main()
