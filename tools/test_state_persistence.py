"""Persistence regressions. Every state path is inside a temporary directory."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import json
import os
from pathlib import Path
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from tools import sqlite_utils as sql, state_backup as backup, state_files as files


class ScratchTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()


class SQLiteTest(ScratchTest):
    def test_strict_reader_never_retries_read_write_or_creates_missing(self):
        path = self.root / "absent?#.db"
        with patch.object(sql, "connect", wraps=sql.connect) as connect:
            with self.assertRaises(sqlite3.OperationalError):
                sql.open_reader(path)
            connect.assert_called_once_with(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=5)
        self.assertEqual(list(self.root.iterdir()), [])
        with closing(sql.open_writer(path)) as writer:
            writer.execute("CREATE TABLE example(n)")
            with closing(sql.open_reader(path, 73)) as reader:
                self.assertEqual(reader.execute("PRAGMA busy_timeout").fetchone(), (73,))
                with self.assertRaises(sqlite3.OperationalError):
                    reader.execute("INSERT INTO example VALUES(1)")

    def test_writer_profiles_and_quick_check(self):
        for profile, sync in (("critical", 2), ("maintenance", 2), ("cache", 1)):
            path = self.root / f"{profile}.db"
            with self.subTest(profile=profile), closing(sql.open_writer(path, profile, 713)) as db:
                for setting, expected in (
                    ("journal_mode", "wal"),
                    ("synchronous", sync),
                    ("foreign_keys", 1),
                    ("busy_timeout", 713),
                ):
                    self.assertEqual(db.execute(f"PRAGMA {setting}").fetchone(), (expected,))
                self.assertTrue(sql.quick_check_db(path))
        path = self.root / "bad.db"
        with self.assertRaises(ValueError):
            sql.open_writer(path, "invalid")
        self.assertFalse(sql.quick_check_db(path))
        self.assertFalse(path.exists())
        path.write_bytes(b"broken SQLite database")
        self.assertFalse(sql.quick_check_db(path))

    def test_future_schema_refused_and_failed_migration_rolled_back(self):
        path = self.root / "schema.db"
        with closing(sql.open_writer(path)) as db:
            steps = {10: "CREATE TABLE items(id)"}
            self.assertEqual(sql.migrate_schema(db, 10, steps), 10)
            self.assertEqual(sql.migrate_schema(db, 10, steps), 10)
            with self.assertRaisesRegex(ValueError, "downgrade"):
                sql.migrate_schema(db, 5, {5: "DROP TABLE items"})
            with self.assertRaises(sqlite3.OperationalError):
                sql.migrate_schema(db, 12, {11: "INSERT INTO items VALUES(1)", 12: "INVALID SQL"})
            self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (10,))
            self.assertEqual(db.execute("SELECT * FROM items").fetchall(), [])
            self.assertFalse(db.in_transaction)

    def test_migration_closes_explicit_transaction_on_autocommit_connection(self):
        options = {"autocommit": True} if sys.version_info >= (3, 12) else {"isolation_level": None}
        path = self.root / "autocommit.db"
        with closing(sql.connect(path, **options)) as db:
            sql.migrate_schema(db, 1, ["CREATE TABLE items(n)"])
            self.assertFalse(db.in_transaction)
            with self.assertRaises(sqlite3.OperationalError):
                sql.migrate_schema(db, 3, ["", "INSERT INTO items VALUES(1)", "INVALID SQL"])
            self.assertFalse(db.in_transaction)
        with closing(sql.open_reader(path)) as reader:
            self.assertEqual(reader.execute("SELECT * FROM items").fetchall(), [])
            self.assertEqual(reader.execute("PRAGMA user_version").fetchone(), (1,))

    def test_concurrent_migrations_apply_step_once(self):
        path = self.root / "schema.db"
        with closing(sql.open_writer(path)) as db:
            db.execute("CREATE TABLE calls(n)")

        def migrate(_):
            with closing(sql.open_writer(path)) as db:
                return sql.migrate_schema(db, 1, {1: lambda conn: conn.execute("INSERT INTO calls VALUES(1)")})

        with ThreadPoolExecutor(max_workers=4) as pool:
            self.assertEqual(list(pool.map(migrate, range(8))), [1] * 8)
        with closing(sql.open_reader(path)) as db:
            self.assertEqual(db.execute("SELECT * FROM calls").fetchall(), [(1,)])

    def test_wal_reset_runtime_versions(self):
        for version, exposed in (
            ((3, 51, 0), True),
            ((3, 51, 1), True),
            ((3, 51, 2), True),
            ((3, 51, 3), False),
            ((3, 50, 7), False),
            ((3, 44, 6), False),
        ):
            with self.subTest(version=version), patch.object(sqlite3, "sqlite_version_info", version):
                self.assertEqual(sql.check_sqlite_runtime_safety()["wal_reset_exposed"], exposed)


class StateFileTest(ScratchTest):
    def test_file_synced_closed_then_replaced_then_parent_synced(self):
        path = self.root / "state.json"
        path.write_bytes(b"old")
        path.chmod(0o640)
        original_sync, original_replace = os.fsync, os.replace
        calls, file_fds = [], []

        def sync(fd):
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                calls.append("directory fsync")
            else:
                calls.append("file fsync")
                file_fds.append(fd)
            original_sync(fd)

        def replace(temp, destination):
            self.assertEqual(Path(temp).parent, path.parent)
            with self.assertRaises(OSError):
                os.fstat(file_fds[-1])
            calls.append("replace")
            original_replace(temp, destination)

        with patch.object(os, "fsync", side_effect=sync), patch.object(os, "replace", side_effect=replace):
            files.atomic_write_json(path, {"name": "存储"})
        self.assertEqual(calls, ["file fsync", "replace", "directory fsync"])
        self.assertEqual(json.loads(path.read_bytes()), {"name": "存储"})
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o640)

    def test_crash_orphan_cleaned_on_next_write(self):
        path = self.root / "state"
        files.atomic_write_bytes(path, b"old")
        script = (
            "import os, sys\nfrom tools import state_files as files\n"
            "os.replace = lambda *args: os._exit(37)\n"
            "files.atomic_write_bytes(sys.argv[1], b'incomplete')"
        )
        result = subprocess.run(
            [sys.executable, "-B", "-c", script, str(path)], cwd=Path(__file__).resolve().parents[1], check=False
        )
        self.assertEqual(result.returncode, 37)
        self.assertEqual(path.read_bytes(), b"old")
        self.assertEqual(len(list(self.root.iterdir())), 2)
        files.atomic_write_bytes(path, b"new")
        self.assertEqual(path.read_bytes(), b"new")
        self.assertEqual(list(self.root.iterdir()), [path])

    def test_jsonl_tail_quarantined_and_valid_unterminated_record_preserved(self):
        path = self.root / "events.jsonl"
        tail = b'{"partial":"' + b"x" * 100000 + bytes([0xE4])
        path.write_bytes(b'{"id":1}\n' + tail)
        quarantine = files.locked_append_jsonl(path, {"id": 2})
        self.assertEqual(quarantine.read_bytes(), tail)
        self.assertEqual([json.loads(row) for row in path.read_bytes().splitlines()], [{"id": 1}, {"id": 2}])
        path.write_bytes(b'{"id":3}')
        self.assertIsNone(files.locked_append_jsonl(path, {"id": 4}))
        self.assertEqual([json.loads(row) for row in path.read_bytes().splitlines()], [{"id": 3}, {"id": 4}])

    def test_menu_sync_persists_only_after_success(self):
        from tools import sync_feishu_bot_menu as menu

        client = SimpleNamespace(set_bot_menu=lambda *args, **kw: {"bot_menu": {"bot_menu_id": "fixture"}})
        result = menu.sync_bot_menu(config_dir=self.root, direct_client=client)
        self.assertEqual(result["action"], "synced")
        saved = self.root / menu.STATE_FILE
        self.assertEqual(json.loads(saved.read_bytes())["bot_menu_id"], "fixture")
        self.assertEqual(stat.S_IMODE(saved.stat().st_mode), 0o600)
        with patch.object(client, "set_bot_menu", side_effect=AssertionError):
            self.assertEqual(menu.sync_bot_menu(config_dir=self.root, direct_client=client)["action"], "unchanged")

    def test_processes_append_all_records_exactly_once(self):
        path = self.root / "shared.jsonl"
        script = (
            "from tools.state_files import locked_append_jsonl\nimport sys\n"
            "for i in range(10): locked_append_jsonl(sys.argv[1], [int(sys.argv[2]), i])"
        )

        def append(worker):
            subprocess.run(
                [sys.executable, "-B", "-c", script, str(path), str(worker)],
                cwd=Path(__file__).resolve().parents[1],
                check=True,
            )

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(append, range(4)))
        records = sorted(json.loads(row) for row in path.read_bytes().splitlines())
        self.assertEqual(records, [[worker, i] for worker in range(4) for i in range(10)])


class BackupTest(ScratchTest):
    def setUp(self):
        super().setUp()
        self.source = self.root / "state"
        self.source.mkdir()
        self.backups = self.root / "backups"
        self.target = self.root / "restored"
        self.start = datetime(2026, 1, 1, tzinfo=timezone.utc)

    def test_live_wal_and_nested_files_restore_in_isolation(self):
        source_db = self.source / "one.sqlite"
        nested = self.source / "nested"
        nested.mkdir()
        (nested / "state.json").write_text('{"ready": true}')
        with closing(sql.open_writer(nested / "two.db")) as other:
            other.execute("CREATE TABLE state(n)")
        with closing(sql.open_writer(source_db)) as writer:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("CREATE TABLE events(n)")
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            writer.execute("INSERT INTO events VALUES(1)")
            writer.commit()
            self.assertGreater(Path(str(source_db) + "-wal").stat().st_size, 32)
            first = backup.create_snapshot(self.source, self.backups)
            captured = first / "files" / source_db.name
            uri = captured.as_uri() + "?mode=ro&immutable=1"
            with captured.open("rb") as stream:
                self.assertEqual(stream.read(20)[18:20], b"\x01\x01")
            with closing(sql.open_reader(captured)) as reader, closing(sql.connect(uri, uri=True)) as sealed:
                for db in (reader, sealed):
                    self.assertEqual(db.execute("PRAGMA quick_check").fetchall(), [("ok",)])
                    self.assertEqual(db.execute("SELECT * FROM events").fetchall(), [(1,)])
                self.assertEqual(set(captured.parent.iterdir()), {captured, captured.parent / "nested"})
            writer.execute("INSERT INTO events VALUES(2)")
            writer.commit()
            self.assertEqual(backup.restore_snapshot(self.backups, self.target), first)
            with closing(sql.open_writer(self.target / source_db.name)) as restored:
                self.assertEqual(restored.execute("SELECT * FROM events").fetchall(), [(1,)])
                restored.execute("DELETE FROM events")
                restored.commit()
            self.assertEqual(writer.execute("SELECT * FROM events").fetchall(), [(1,), (2,)])
        self.assertTrue(sql.quick_check_db(self.target / "nested/two.db"))
        self.assertEqual(json.loads((self.target / "nested/state.json").read_text()), {"ready": True})

    def test_checkpointed_wal_without_sidecars_can_restore(self):
        live = self.root / "live.sqlite"
        path = self.source / "cold.sqlite"
        with closing(sql.open_writer(live)) as db:
            db.execute("CREATE TABLE versions(v)")
            db.execute("INSERT INTO versions VALUES(7)")
            db.commit()
            self.assertEqual(db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone(), (0, 0, 0))
            path.write_bytes(live.read_bytes())
        # Apple SQLite may refuse to open this sidecar-free file in mode=ro.
        with patch.object(backup, "open_reader", side_effect=sqlite3.OperationalError("unable to open database file")):
            backup.create_snapshot(self.source, self.backups)
        self.assertEqual(list(self.source.iterdir()), [path])
        backup.restore_snapshot(self.backups, self.target)
        with closing(sql.open_reader(self.target / path.name)) as restored:
            self.assertEqual(restored.execute("SELECT v FROM versions").fetchall(), [(7,)])
        Path(str(path) + "-wal").write_bytes(b"nonempty")
        with patch.object(backup, "open_reader", side_effect=sqlite3.OperationalError("unable to open database file")):
            with self.assertRaises(sqlite3.OperationalError):
                backup.create_snapshot(self.source, self.backups)

    def test_saved_quotes_and_preclaim_media_round_trip(self):
        private = self.source / ".pika-feishu"
        media = private / "media"
        media.mkdir(parents=True)
        bridge = private / "bridge.sqlite"
        attachment_names = (
            "saved-quote",
            "quoted-message",
            "quoted",
            "supplement-quote",
            "direct",
            "supplement-direct",
            "closed",
        )
        for name in attachment_names:
            (media / name).write_bytes(name.encode())

        def quote(root, name):
            return {"media": {"attachments": [{"path": str(root / name)}]}}

        def preclaim(root):
            return {
                **quote(root, "direct"),
                "quoted_message": quote(root, "quoted-message"),
                "quoted": quote(root, "quoted"),
                "supplements": [
                    {
                        **quote(root, "supplement-direct"),
                        "quoted_message": quote(root, "supplement-quote"),
                    }
                ],
            }

        with closing(sql.open_writer(bridge)) as writer:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.executescript(
                "CREATE TABLE inbox(ticket TEXT PRIMARY KEY,event TEXT,state TEXT);"
                "CREATE TABLE work(ticket TEXT PRIMARY KEY,parent TEXT);"
                "CREATE TABLE supplement_quotes(ticket TEXT PRIMARY KEY,quote TEXT);"
                "CREATE TABLE preclaim_dispatch(ticket TEXT PRIMARY KEY,payload TEXT);"
            )
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            with writer:
                writer.executemany(
                    "INSERT INTO inbox VALUES (?,'{}',?)",
                    (
                        ("active", "queued"),
                        ("child", "linked"),
                        ("closed", "dead_letter"),
                        ("closed-child", "linked"),
                    ),
                )
                writer.executemany(
                    "INSERT INTO work VALUES (?,?)",
                    (
                        ("child", "active"),
                        ("closed-child", "closed"),
                    ),
                )
                writer.executemany(
                    "INSERT INTO supplement_quotes VALUES (?,?)",
                    (
                        ("child", json.dumps(quote(media, "saved-quote"))),
                        ("closed-child", json.dumps(quote(media, "closed"))),
                    ),
                )
                writer.executemany(
                    "INSERT INTO preclaim_dispatch VALUES (?,?)",
                    (
                        ("active", json.dumps(preclaim(media))),
                        ("closed", json.dumps({"quoted_message": quote(media, "closed")})),
                    ),
                )
            generation = backup.create_snapshot(self.source, self.backups)
            entries = json.loads((generation / "manifest.json").read_text())["files"]
            self.assertEqual(
                set(entries),
                {".pika-feishu/bridge.sqlite", *(f".pika-feishu/media/{name}" for name in attachment_names[:-1])},
            )
            for name in attachment_names[:-1]:
                path = (media / name).relative_to(self.source)
                self.assertEqual(entries[path.as_posix()]["sha256"], backup._digest(media / name))
                (media / name).unlink()

            self.assertEqual(backup.restore_snapshot(self.backups, self.target), generation)
            restored_media = self.target / media.relative_to(self.source)
            for directory in (self.target, restored_media.parent, restored_media):
                self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
            for name in attachment_names[:-1]:
                self.assertEqual((restored_media / name).read_bytes(), name.encode())
            restored_bridge = self.target / bridge.relative_to(self.source)
            with closing(sql.open_reader(restored_bridge)) as reader:
                (saved,) = reader.execute("SELECT quote FROM supplement_quotes WHERE ticket='child'").fetchone()
                (payload,) = reader.execute("SELECT payload FROM preclaim_dispatch WHERE ticket='active'").fetchone()
                self.assertEqual(json.loads(saved), quote(restored_media, "saved-quote"))
                self.assertEqual(json.loads(payload), preclaim(restored_media))
            self.assertFalse(restored_bridge.with_suffix(".sqlite-wal").exists())

    def test_inflight_media_survives_wal_snapshot_and_rebases_on_private_restore(self):
        private = self.source / ".pika-feishu"
        media = private / "media"
        queued = media / "message #1" / "audio.mp3"
        queued.parent.mkdir(parents=True)
        queued.write_bytes(b"\xffaudio\x00")
        supplement = media / "supplement.json"
        supplement.write_bytes(b"attachment payload, not state JSON")
        terminal = media / "terminal.pdf"
        terminal.write_bytes(b"old attachment")
        orphan = media / "unreferenced.json"
        orphan.write_bytes(b"unreferenced")
        external = private / "media-other" / "file.png"
        external.parent.mkdir()
        external.write_bytes(b"outside media")
        alias = media / "alias.png"
        alias.symlink_to(external)

        def extraction(*paths):
            return {"attachments": [{"path": str(path)} for path in paths], "text": str(queued)}

        bridge = private / "bridge.sqlite"
        queued_event = json.dumps({"_media": extraction(queued, external, alias), "unchanged": "test"})
        closed_event = json.dumps({"_media": extraction(terminal)})
        with closing(sql.open_writer(bridge)) as writer:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.executescript(
                "CREATE TABLE inbox(ticket TEXT PRIMARY KEY,event TEXT,state TEXT);"
                "CREATE TABLE supplement_sources(ticket TEXT PRIMARY KEY,media TEXT);"
                "CREATE TABLE work(ticket TEXT PRIMARY KEY,parent TEXT);"
            )
            writer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            with writer:
                writer.executemany(
                    "INSERT INTO inbox VALUES (?,?,?)",
                    (
                        ("queued", queued_event, "queued"),
                        ("child", "{}", "linked"),
                        ("done", closed_event, "done"),
                        ("dead", closed_event, "dead_letter"),
                        ("old-child", "{}", "linked"),
                    ),
                )
                writer.executemany(
                    "INSERT INTO supplement_sources VALUES (?,?)",
                    (
                        ("child", json.dumps(extraction(supplement))),
                        ("old-child", json.dumps(extraction(terminal))),
                    ),
                )
                writer.executemany("INSERT INTO work VALUES (?,?)", (("child", "queued"), ("old-child", "done")))
            self.assertGreater(bridge.with_suffix(".sqlite-wal").stat().st_size, 32)
            generation = backup.create_snapshot(self.source, self.backups)
            entries = json.loads((generation / "manifest.json").read_text())["files"]
            paths = [queued.relative_to(self.source), supplement.relative_to(self.source)]
            self.assertEqual(
                set(entries), {bridge.relative_to(self.source).as_posix(), *(path.as_posix() for path in paths)}
            )
            for path in paths:
                captured = generation / "files" / path
                self.assertEqual(entries[path.as_posix()]["sha256"], backup._digest(captured))
                (self.source / path).unlink()

            target = self.target / "new-parent" / "bot"
            prior = os.umask(0o022)
            try:
                self.assertEqual(backup.restore_snapshot(self.backups, target), generation)
            finally:
                os.umask(prior)
            for directory in (
                self.target,
                target.parent,
                target,
                target / ".pika-feishu",
                target / ".pika-feishu/media",
                (target / paths[0]).parent,
            ):
                self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
            self.assertEqual((target / paths[0]).read_bytes(), b"\xffaudio\x00")
            self.assertEqual((target / paths[1]).read_bytes(), b"attachment payload, not state JSON")
            restored_bridge = target / bridge.relative_to(self.source)
            with closing(sql.open_reader(restored_bridge)) as reader:
                event = json.loads(reader.execute("SELECT event FROM inbox WHERE ticket='queued'").fetchone()[0])
                self.assertEqual(
                    event,
                    {
                        "_media": extraction(target / paths[0], external, target / alias.relative_to(self.source)),
                        "unchanged": "test",
                    },
                )
                self.assertEqual(
                    reader.execute("SELECT event FROM inbox WHERE ticket='done'").fetchone()[0], closed_event
                )
                (child,) = reader.execute("SELECT media FROM supplement_sources WHERE ticket='child'").fetchone()
                self.assertEqual(json.loads(child), extraction(target / paths[1]))
            self.assertFalse(restored_bridge.with_suffix(".sqlite-wal").exists())
            self.assertEqual(
                writer.execute("SELECT event FROM inbox WHERE ticket='queued'").fetchone()[0], queued_event
            )
            sealed = generation / "files" / bridge.relative_to(self.source)
            with closing(sql.connect(sealed.as_uri() + "?mode=ro&immutable=1", uri=True)) as reader:
                self.assertEqual(
                    reader.execute("SELECT event FROM inbox WHERE ticket='queued'").fetchone()[0], queued_event
                )
            (generation / "files" / paths[0]).write_bytes(b"tampered")
            another = self.root / "bad-restore"
            with self.assertRaisesRegex(ValueError, "payload checksum mismatch"):
                backup.restore_snapshot(self.backups, another)
            self.assertFalse(another.exists())

    def test_capture_retries_when_a_writer_commits_between_database_reads(self):
        a, b = self.source / "a.sqlite", self.source / "b.sqlite"
        metadata = self.source / "state.json"
        metadata.write_text("0")
        with closing(sql.open_writer(a)) as first, closing(sql.open_writer(b)) as second:
            for conn in (first, second):
                conn.execute("CREATE TABLE version(n)")
                conn.execute("INSERT INTO version VALUES(0)")
                conn.commit()
            changed = False

            def reader(path):
                nonlocal changed
                if path == b and not changed:
                    changed = True
                    for conn in (first, second):
                        conn.execute("UPDATE version SET n=1")
                        conn.commit()
                    files.atomic_write_json(metadata, 1)
                return sql.open_reader(path)

            with patch.object(backup, "open_reader", side_effect=reader):
                backup.create_snapshot(self.source, self.backups)
        self.assertTrue(changed)
        backup.restore_snapshot(self.backups, self.target)
        for path in (a, b):
            with closing(sql.open_reader(self.target / path.name)) as restored:
                self.assertEqual(restored.execute("SELECT n FROM version").fetchone(), (1,))
        self.assertEqual(json.loads((self.target / metadata.name).read_bytes()), 1)

    def test_corrupt_latest_and_interrupted_staging_fall_back(self):
        path = self.source / "state.json"
        path.write_text('{"generation":1}')
        first = backup.create_snapshot(self.source, self.backups, now=self.start)
        path.write_text('{"generation":2}')
        second = backup.create_snapshot(self.source, self.backups, now=self.start + timedelta(seconds=1))
        # Valid JSON with the same size must still fail SHA-256 verification.
        (second / "files/state.json").write_text('{"generation":9}')
        stage = self.backups / ".staging-interrupted"
        stage.mkdir()
        (stage / "manifest.json").write_bytes(b"{")
        self.assertEqual(backup.restore_snapshot(self.backups, self.target), first)
        self.assertEqual(json.loads((self.target / "state.json").read_text()), {"generation": 1})
        (first / "manifest.json").write_bytes(b"{}")
        another = self.root / "another"
        with self.assertRaisesRegex(ValueError, "no verified snapshot"):
            backup.restore_snapshot(self.backups, another)
        self.assertFalse(another.exists())

    def test_rolling_retention(self):
        (self.source / "state.json").write_text("[]")
        daily = [
            backup.create_snapshot(self.source, self.backups, now=self.start + timedelta(days=i)) for i in range(9)
        ]
        latest = self.start + timedelta(days=8)
        quarters = [
            backup.create_snapshot(self.source, self.backups, now=latest + timedelta(minutes=i)) for i in (1, 2, 15, 30)
        ]
        self.assertFalse(daily[0].exists())
        self.assertTrue(all(path.is_dir() for path in daily[1:8]))
        self.assertFalse(daily[8].exists())
        self.assertFalse(quarters[0].exists())
        self.assertTrue(all(path.is_dir() for path in quarters[1:]))


if __name__ == "__main__":
    unittest.main()
