"""Verify checkpointing, append-safe log rotation and ticket-aware media expiration."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

if __package__:
    from . import runtime_hygiene as hygiene
else:
    import runtime_hygiene as hygiene


class RuntimeHygieneTests(unittest.TestCase):
    def setUp(self):
        reaper = patch.object(hygiene.orca_reaper, "reap", return_value={})
        self.reap = reaper.start()
        self.addCleanup(reaper.stop)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.private = Path(temp.name)
        self.media = self.private / "media"
        self.bridge = self.private / "bridge.sqlite"
        with closing(sqlite3.connect(self.bridge)) as db:
            db.executescript("""CREATE TABLE inbox(ticket, mid, event, state);
                CREATE TABLE work(ticket, mid, parent);
                CREATE TABLE supplement_sources(ticket, media);""")

    def cycle(self, **kwargs):
        return hygiene.run_hygiene_cycle(private_dir=self.private, **kwargs)

    def test_reaper_report_and_failure_isolation(self):
        self.assertEqual(self.cycle(dry_run=True)["orca_reaper"], {})
        self.reap.assert_called_once_with(private_dir=self.private, dry_run=True)
        self.reap.side_effect = RuntimeError()
        self.assertEqual(self.cycle()["errors"]["orca_reaper"], "RuntimeError")
        self.assertNotIn("orca_reaper", self.cycle(reap_orca=False))

    def file(self, name, *, old=True):
        path = self.media / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"media")
        if old:
            stamp = time.time() - 8 * 86400
            os.utime(path, (stamp, stamp))
        return path

    def test_checkpoint_passive_and_truncates_large_wal(self):
        with closing(sqlite3.connect(self.private / "busy.sqlite")) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA wal_autocheckpoint=0")
            db.execute("CREATE TABLE payload(data)")
            db.execute("INSERT INTO payload VALUES (zeroblob(?))", (17 * 1024 * 1024,))
            db.commit()
            wal = self.private / "busy.sqlite-wal"
            with closing(sqlite3.connect(self.private / "busy.sqlite")) as reader:
                reader.execute("BEGIN")
                reader.execute("SELECT count(*) FROM payload").fetchone()
                check = self.cycle()["checkpoints"]["busy.sqlite"]
                self.assertGreater(check["wal_bytes"], 16 * 1024 * 1024)
                self.assertEqual(check["passive"][0], 0)
                self.assertEqual(check["truncate"][0], 1)
                self.assertEqual(check["busy"], 1)
                self.assertEqual(check["mx_frame"], check["passive"][1])
                self.assertEqual(check["backfilled"], check["passive"][2])
                self.assertGreaterEqual(check["elapsed_ms"], 0)
                self.assertGreater(wal.stat().st_size, 0)
            check = self.cycle()["checkpoints"]["busy.sqlite"]
            self.assertEqual(check["truncate"], [0, 0, 0])
            self.assertEqual(wal.stat().st_size, 0)
            self.assertEqual(check["busy"], 0)
            records = [json.loads(line) for line in (self.private / "hygiene.jsonl").read_text().splitlines()]
            self.assertEqual(
                [item["outcome"] for item in records if item["summary"]["database"] == "busy.sqlite"], ["busy", "ok"]
            )
            emitted = [item["summary"] for item in records if item["summary"]["database"] == "busy.sqlite"][-1]
            self.assertEqual(
                emitted,
                {key: check[key] for key in ("wal_bytes", "mx_frame", "backfilled", "busy", "elapsed_ms")}
                | {"database": "busy.sqlite"},
            )

    def test_log_rotation_preserves_inode_and_two_archives(self):
        log = self.private / "listener.log"
        with log.open("ab", buffering=0) as writer:
            inode = log.stat().st_ino
            for generation in range(4):
                line = f"generation {generation}\n".encode()
                writer.write(line)
                self.assertEqual(self.cycle(max_log_bytes=8)["rotated_logs"], {"listener.log": len(line)})
                self.assertEqual(log.stat().st_ino, inode)
            writer.write(b"still open")
        self.assertEqual(log.read_bytes(), b"still open")
        for version in (1, 2):
            self.assertEqual(log.with_suffix(f".log.{version}").read_text(), f"generation {4 - version}\n")

        self.assertFalse(log.with_suffix(".log.3").exists())

    def test_log_replaced_during_rotation_preserves_both_logs(self):
        log = self.private / "listener.log"
        previous = self.private / "previous.log"
        log.write_text("existing log")
        replace = os.replace

        def swap(source, target):
            replace(source, target)
            if target == log.with_suffix(".log.1"):
                replace(log, previous)
                log.write_text("new log")

        with patch.object(hygiene.os, "replace", side_effect=swap):
            self.assertIsNone(hygiene._rotate(log, 1, False))
        self.assertEqual(previous.read_text(), "existing log")
        self.assertEqual(log.read_text(), "new log")
        self.assertEqual(log.with_suffix(".log.1").read_text(), "existing log")

    def test_protects_open_ticket_quotes_and_linked_supplement_media(self):
        active = self.file("om_open/input.pdf")
        quoted = self.file("om_quote/image.png")
        linked = self.file("om_addition/input.docx")
        nested_path = self.file("om_forwarded/forwarded.jpg")
        expired = self.file("om_closed/expired.txt")
        current = self.file("om_unknown/fresh.zip", old=False)
        with closing(sqlite3.connect(self.bridge)) as db, db:
            db.executemany(
                "INSERT INTO inbox VALUES (?,?,?,?)",
                [
                    ("parent", "om_open", json.dumps({"reply_to": "om_quote"}), "await_choice"),
                    ("child", "om_addition", "{}", "linked"),
                    ("closed", "om_closed", "{}", "done"),
                ],
            )
            db.execute("INSERT INTO work VALUES ('child','om_addition','parent')")
            db.execute(
                "INSERT INTO supplement_sources VALUES (?,?)",
                ("child", json.dumps({"attachments": [{"path": str(nested_path.resolve())}]})),
            )
        report = self.cycle()
        self.assertEqual((report["media_files"], report["media_bytes"]), (1, 5))
        self.assertFalse(expired.exists())
        self.assertTrue(all(path.exists() for path in (active, quoted, linked, nested_path, current)))

    def test_dry_run_and_locked_bridge_preserve_media(self):
        expired = self.file("om_closed/expired.txt")
        log = self.private / "sentinel.log"
        log.write_text("oversized")
        with patch.object(hygiene.gc, "collect") as collector:
            report = self.cycle(max_log_bytes=1, dry_run=True)
            collector.assert_not_called()
        self.assertEqual(report["media_files"], 1)
        self.assertEqual(report["rotated_logs"], {"sentinel.log": 9})
        self.assertTrue(expired.exists())
        self.assertFalse(log.with_suffix(".log.1").exists())
        with closing(sqlite3.connect(self.bridge)) as db:
            db.execute("BEGIN IMMEDIATE")
            self.assertEqual(self.cycle()["errors"]["media"], "OperationalError")
        self.assertTrue(expired.exists())

    def test_media_scan_and_unlink_allow_callback_writer_to_acquire_lock(self):
        expired = self.file("om_closed/expired.txt")
        scandir = os.scandir
        unlink = os.unlink
        callback_phases = []
        with closing(sqlite3.connect(self.bridge, timeout=0)) as callback:

            def callback_write(phase):
                with callback:
                    callback.execute("BEGIN IMMEDIATE")
                    callback.execute("INSERT INTO inbox VALUES (?,NULL,NULL,'done')", (phase,))
                callback_phases.append(phase)

            def scan(arg):
                callback_write("scan")
                return scandir(arg)

            def remove(name, *, dir_fd):
                callback_write("unlink")
                # A new download can reuse the old name while the reservation is being removed.
                expired.write_bytes(b"new upload")
                return unlink(name, dir_fd=dir_fd)

            with (
                patch.object(hygiene.os, "scandir", side_effect=scan),
                patch.object(hygiene.os, "unlink", side_effect=remove),
            ):
                self.assertEqual(hygiene._clean_media(self.private, self.media, time.time() - 86400, False), (1, 5))
        self.assertEqual(callback_phases, ["scan", "scan", "unlink"])
        self.assertEqual(expired.read_bytes(), b"new upload")
        self.assertEqual(list(expired.parent.iterdir()), [expired])

    def test_new_reference_and_changed_inode_after_scan_are_preserved(self):
        protected = self.file("quoted.pdf")
        changed = self.file("replaced.pdf")
        candidates = hygiene._media_candidates

        def scan(fd, cutoff):
            result = list(candidates(fd, cutoff))
            with closing(sqlite3.connect(self.bridge, timeout=0)) as callback, callback:
                callback.execute(
                    "INSERT INTO inbox VALUES ('new','om_open',?,'claimed')",
                    (json.dumps({"path": str(protected.resolve())}),),
                )
            changed.unlink()
            changed.write_bytes(b"new data")
            return result

        with patch.object(hygiene, "_media_candidates", side_effect=scan):
            self.assertEqual(hygiene._clean_media(self.private, self.media, time.time() - 86400, False), (0, 0))
        self.assertEqual(protected.read_bytes(), b"media")
        self.assertEqual(changed.read_bytes(), b"new data")

    def test_orphaned_reservation_is_retried(self):
        expired = self.file("om_closed/expired.txt")
        with patch.object(hygiene.os, "unlink", side_effect=PermissionError):
            with self.assertRaises(PermissionError):
                hygiene._clean_media(self.private, self.media, time.time() - 86400, False)
        self.assertFalse(expired.exists())
        self.assertEqual(len(list(expired.parent.glob(".pika-expired-*"))), 1)
        self.assertEqual(self.cycle()["media_files"], 1)
        self.assertEqual(list(expired.parent.iterdir()), [])

    def test_managed_legacy_logs_rotate_and_stale_archives_are_removed(self):
        names = ("watchdog.log", "creation.log", "logs/auth-feishu", "logs/auth-cli.jsonl")
        for name in names:
            path = self.private / name
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(b"legacy data")
            path.with_name(path.name + ".3").write_bytes(b"old")
        report = self.cycle(max_log_bytes=5)
        self.assertEqual(report["rotated_logs"], dict.fromkeys(names, 11))
        self.assertEqual(report["pruned_logs"], {name + ".3": 3 for name in names})
        for name in names:
            path = self.private / name
            self.assertEqual(path.read_bytes(), b"")
            self.assertEqual(path.with_name(path.name + ".1").read_bytes(), b"legacy data")

    def test_global_cap_prunes_old_archives_before_active_logs(self):
        logs_only = self.private / "logs-only"
        logs_only.mkdir()
        old = logs_only / "bridge.jsonl.2"
        old.write_bytes(b"old" * 5)
        os.utime(old, (1, 1))
        recent = logs_only / "sentinel.jsonl.1"
        recent.write_bytes(b"new" * 5)
        active = logs_only / "bridge.jsonl"
        active.write_bytes(b"active" * 4)
        with patch.object(hygiene.observability, "TOTAL_LOG_BYTES", 40):
            dry = hygiene.run_hygiene_cycle(private_dir=logs_only, dry_run=True, reap_orca=False)
            self.assertTrue(old.exists())
            report = hygiene.run_hygiene_cycle(private_dir=logs_only, reap_orca=False)
        self.assertEqual(dry["pruned_logs"], {"bridge.jsonl.2": 15})
        self.assertEqual(report["pruned_logs"], dry["pruned_logs"])
        self.assertFalse(old.exists())
        self.assertEqual(recent.read_bytes(), b"new" * 5)
        self.assertEqual(active.read_bytes(), b"active" * 4)

    def test_64_mib_exhaustion_trims_only_owned_logs(self):
        protected = {}
        for name in ("deepseek_direct_usage.jsonl", "command_audit.jsonl", "unknown.jsonl"):
            for suffix in ("", ".1", ".3"):
                path = self.private / (name + suffix)
                protected[path] = path.name.encode()
                path.write_bytes(protected[path])
                os.utime(path, (1, 1))
        active = self.private / "bridge.jsonl"
        cap = 64 * 1024 * 1024
        with active.open("wb") as log:
            log.truncate(cap + 1)
        report = self.cycle()
        self.assertEqual(report["pruned_logs"], {"bridge.jsonl": cap + 1})
        self.assertEqual(active.read_bytes(), b"")
        for path, content in protected.items():
            self.assertEqual(path.read_bytes(), content)

    def test_symlink_directories_are_skipped_and_invalid_event_is_fail_closed(self):
        expired = self.file("om_closed/expired.txt")
        link = self.media / "alias"
        link.symlink_to(expired.parent, target_is_directory=True)
        with closing(sqlite3.connect(self.bridge)) as db, db:
            db.execute("INSERT INTO inbox VALUES ('open', 'om_open', 'broken json', 'claimed')")
        report = self.cycle()
        self.assertEqual(report["errors"]["media"], "JSONDecodeError")
        self.assertTrue(expired.exists())
        self.assertTrue(link.is_symlink())

    def test_hygiene_tightens_private_modes_without_following_symlinks(self):
        import stat

        self.bridge.chmod(0o600)
        self.private.chmod(0o755)
        cache_dir = self.private / "cache"
        cache_dir.mkdir(mode=0o755)
        cache_dir.chmod(0o755)
        meta = cache_dir / "remote_meta.meta.json"
        meta.write_text("{}")
        meta.chmod(0o644)
        update_state = self.private / "update-state.json"
        update_state.write_text("{}")
        update_state.chmod(0o644)

        outside = Path(tempfile.mkdtemp())
        self.addCleanup(lambda: outside.rmdir() if outside.exists() else None)
        target = outside / "outside.txt"
        target.write_text("keep")
        target.chmod(0o644)
        self.addCleanup(lambda: target.unlink(missing_ok=True))
        (self.private / "external-link").symlink_to(target)

        dry = self.cycle(dry_run=True)
        self.assertEqual(
            dry["tightened_permissions"], [".", "cache", "cache/remote_meta.meta.json", "update-state.json"]
        )
        self.assertEqual(stat.S_IMODE(meta.stat().st_mode), 0o644)

        report = self.cycle()
        self.assertEqual(
            report["tightened_permissions"], [".", "cache", "cache/remote_meta.meta.json", "update-state.json"]
        )
        self.assertEqual(stat.S_IMODE(self.private.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(cache_dir.stat().st_mode), 0o700)
        self.assertEqual(stat.S_IMODE(meta.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(update_state.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(target.stat().st_mode), 0o644)

    def test_hygiene_isolates_permission_errors_per_path(self):
        import stat

        self.bridge.chmod(0o600)
        self.private.chmod(0o700)
        a_json = self.private / "a.json"
        b_json = self.private / "b.json"
        z_json = self.private / "z.json"
        for path, mode in ((a_json, 0o644), (b_json, 0o000), (z_json, 0o644)):
            path.write_text("{}")
            path.chmod(mode)
        self.addCleanup(lambda: b_json.chmod(0o600) if b_json.exists() else None)

        report = self.cycle()
        self.assertEqual(stat.S_IMODE(a_json.stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(z_json.stat().st_mode), 0o600)
        self.assertIn("a.json", report["tightened_permissions"])
        self.assertIn("z.json", report["tightened_permissions"])
        self.assertEqual(report["errors"].get("permissions:b.json"), "PermissionError")

    def test_hygiene_permission_walk_pins_dir_fd_against_symlink_swap(self):
        import stat

        self.bridge.chmod(0o600)
        self.private.chmod(0o700)
        outside = Path(tempfile.mkdtemp())
        outside_file = outside / "secret.txt"
        outside_file.write_text("keep")
        outside_file.chmod(0o644)
        self.addCleanup(lambda: outside.rmdir() if outside.exists() else None)
        self.addCleanup(lambda: outside_file.unlink(missing_ok=True))

        sub = self.private / "sub"
        sub.mkdir(mode=0o755)
        sub.chmod(0o755)
        sub_file = sub / "inner.json"
        sub_file.write_text("{}")
        sub_file.chmod(0o644)

        orig_tighten_fd = hygiene.state_files.tighten_fd

        def swap_after_open(fd, expected_mode, *, is_dir=False, dry_run=False):
            changed = orig_tighten_fd(fd, expected_mode, is_dir=is_dir, dry_run=dry_run)
            if is_dir and os.fstat(fd).st_ino == sub_ino:
                sub.rename(self.private / "sub.moved")
                sub.symlink_to(outside, target_is_directory=True)
            return changed

        sub_ino = sub.stat().st_ino
        with patch.object(hygiene.state_files, "tighten_fd", side_effect=swap_after_open):
            report = self.cycle()

        self.assertIn("sub", report["tightened_permissions"])
        self.assertIn("sub/inner.json", report["tightened_permissions"])
        self.assertEqual(stat.S_IMODE((self.private / "sub.moved" / "inner.json").stat().st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(outside_file.stat().st_mode), 0o644)

    def test_hygiene_tightens_deep_directory_chain_without_recursion_error(self):
        import resource
        import stat
        import sys

        self.bridge.chmod(0o600)
        self.private.chmod(0o700)
        frame = sys._getframe()
        frame_depth = 0
        while frame is not None:
            frame_depth += 1
            frame = frame.f_back
        old_limit = sys.getrecursionlimit()
        temp_limit = min(old_limit, max(frame_depth + 120, 200))
        old_soft, old_hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        target_soft = min(old_soft, 256)
        depth = max(temp_limit + 50, target_soft + 20)
        dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        cur = os.open(self.private, dir_flags)
        try:
            for _ in range(depth):
                os.mkdir("d", mode=0o755, dir_fd=cur)
                nxt = os.open("d", dir_flags, dir_fd=cur)
                os.fchmod(nxt, 0o755)
                os.close(cur)
                cur = nxt
            leaf_fd = os.open("leaf.json", os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o644, dir_fd=cur)
            try:
                os.fchmod(leaf_fd, 0o644)
            finally:
                os.close(leaf_fd)
        finally:
            os.close(cur)

        def cleanup_deep_chain():
            try:
                cur_fd = os.open(self.private, dir_flags)
            except FileNotFoundError:
                return
            actual_depth = 0
            try:
                for _ in range(depth):
                    try:
                        nxt_fd = os.open("d", dir_flags, dir_fd=cur_fd)
                    except FileNotFoundError:
                        break
                    os.close(cur_fd)
                    cur_fd = nxt_fd
                    actual_depth += 1
                if actual_depth > 0:
                    try:
                        os.unlink("leaf.json", dir_fd=cur_fd)
                    except FileNotFoundError:
                        pass
                for _ in range(actual_depth):
                    parent_fd = os.open("..", dir_flags, dir_fd=cur_fd)
                    os.close(cur_fd)
                    cur_fd = parent_fd
                    try:
                        os.rmdir("d", dir_fd=cur_fd)
                    except FileNotFoundError:
                        pass
            finally:
                os.close(cur_fd)

        self.addCleanup(cleanup_deep_chain)

        lowered_nofile = False
        if target_soft < old_soft:
            try:
                resource.setrlimit(resource.RLIMIT_NOFILE, (target_soft, old_hard))
                lowered_nofile = True
            except (OSError, ValueError):
                lowered_nofile = False
        lowered_limit = False
        if temp_limit < old_limit:
            sys.setrecursionlimit(temp_limit)
            lowered_limit = True
        try:
            report = self.cycle()
        finally:
            if lowered_limit:
                sys.setrecursionlimit(old_limit)
            if lowered_nofile:
                resource.setrlimit(resource.RLIMIT_NOFILE, (old_soft, old_hard))

        self.assertEqual(report["errors"], {})
        leaf_rel = "/".join(["d"] * depth) + "/leaf.json"
        self.assertIn(leaf_rel, report["tightened_permissions"])
        cur = os.open(self.private, dir_flags)
        try:
            for _ in range(depth):
                nxt = os.open("d", dir_flags, dir_fd=cur)
                os.close(cur)
                cur = nxt
            self.assertEqual(stat.S_IMODE(os.fstat(cur).st_mode), 0o700)
            leaf_fd = os.open("leaf.json", os.O_RDONLY | os.O_NOFOLLOW, dir_fd=cur)
            try:
                self.assertEqual(stat.S_IMODE(os.fstat(leaf_fd).st_mode), 0o600)
            finally:
                os.close(leaf_fd)
        finally:
            os.close(cur)


if __name__ == "__main__":
    unittest.main()
