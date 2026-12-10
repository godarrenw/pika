"""Unit and regression tests for incremental Magpie usage cursor and pagination."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

TOOLS_DIR = Path(__file__).resolve().parent
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

import magpie_cursor
import pika_usage_ledger as ledger


class MagpieCursorTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = self.root / "ledger.sqlite"
        self.direct_log = self.root / "deepseek_direct_usage.jsonl"
        self.index = ledger.AttributionIndex(orca_sessions={}, native_to_orca={}, native_role={}, agy_conversations={})

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _collect(self, **kwargs):
        with patch.object(ledger, "discover_pika_sessions", return_value=self.index):
            return ledger.collect_all(
                db_path=self.db,
                include_quota=False,
                direct_usage_log=self.direct_log,
                **kwargs,
            )

    @staticmethod
    def _mp_row(ts: str, rid: str) -> dict:
        return {
            "t": ts,
            "agent": "pika-feishu/triage",
            "callerKeyName": "pika",
            "model": "deepseek-flash",
            "response_id": rid,
            "in": 100,
            "cache_read": 0,
            "out": 20,
            "cost": 0.0001,
            "priced": True,
        }

    @staticmethod
    def _codex_row(ts: str, rid: str, session: str = "thread_1") -> dict:
        return {
            "t": ts,
            "agent": "codex",
            "session": session,
            "model": "gpt-6.2-sol",
            "response_id": rid,
            "in": 100,
            "cache_read": 0,
            "out": 20,
            "cost": 0.001,
            "priced": True,
        }

    def test_incremental_cursor_advances_and_avoids_rescanning_old_pages(self):
        run1_pages = {
            0: {
                "rows": [self._mp_row("2026-12-06T10:00:00Z", "r3"), self._mp_row("2026-12-06T09:00:00Z", "r2")],
                "has_more": True,
            },
            2: {"rows": [self._mp_row("2026-12-06T08:00:00Z", "r1")], "has_more": False},
        }
        run1_offsets: list[int] = []

        def open_run1(req, timeout=10.0):
            offset = int(parse_qs(urlparse(req.full_url).query)["offset"][0])
            run1_offsets.append(offset)
            return BytesIO(json.dumps(run1_pages[offset]).encode())

        with patch.object(magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = open_run1
            r1 = self._collect()
        self.assertEqual(run1_offsets, [0, 2])
        self.assertEqual((r1["inserted_events"], r1["magpie_pagination"]["pages"]), (3, 2))

        # Run 2: page 0 has r4 (new) and r3 (within 60s overlap); page 1 hits old r2 (< cursor - 60s) and stops
        # even though has_more=True (page 2 at offset=3 must never be requested).
        run2_pages = {
            0: {
                "rows": [self._mp_row("2026-12-06T10:05:00Z", "r4"), self._mp_row("2026-12-06T10:00:00Z", "r3")],
                "has_more": True,
            },
            2: {"rows": [self._mp_row("2026-12-06T09:00:00Z", "r2")], "has_more": True},
        }
        run2_offsets: list[int] = []

        def open_run2(req, timeout=10.0):
            offset = int(parse_qs(urlparse(req.full_url).query)["offset"][0])
            run2_offsets.append(offset)
            return BytesIO(json.dumps(run2_pages[offset]).encode())

        with patch.object(magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = open_run2
            r2 = self._collect()
        self.assertEqual(run2_offsets, [0, 2])
        self.assertEqual((r2["inserted_events"], r2["total_ledger_events"]), (1, 4))
        with closing(ledger.open_ledger_db(self.db)) as con:
            keys = [row[0] for row in con.execute("SELECT event_key FROM usage_events ORDER BY event_key").fetchall()]
        self.assertEqual(keys, ["magpie_ds:r1", "magpie_ds:r2", "magpie_ds:r3", "magpie_ds:r4"])

    def test_empty_complete_cursor_does_not_warm_start_from_partial_events(self):
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(con, ledger.DEFAULT_SINCE_DAY, None, complete=True)
            ledger.upsert_usage_events(
                con,
                [
                    {
                        "event_key": "magpie_ds:old",
                        "ts_utc": "2026-12-07T12:00:00Z",
                        "hour_bj": "2026-12-07 20:00",
                        "day_bj": "2026-12-07",
                        "source": "magpie_deepseek",
                        "provider": "deepseek",
                        "model": "deepseek-flash",
                        "raw_model": "deepseek-flash",
                        "attribution": "pika_bridge_deepseek",
                        "orca_session_id": None,
                        "native_session_id": None,
                        "input_tokens": 10,
                        "cache_read_tokens": 0,
                        "output_tokens": 5,
                        "cost_usd": 0.0001,
                        "priced": 1,
                        "caller": "pika",
                        "collected_at": "2026-12-07T12:01:00Z",
                    }
                ],
            )
        seen: list[datetime | None] = []

        def fake_fetch(*, magpie_url, since_dt=None, pagination=None, **_kw):
            seen.append(since_dt)
            pagination.update(truncated=False, reason=None, pages=1)
            return []

        with patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch):
            self._collect()
            self._collect(since_day="2026-01-01")
        self.assertEqual(seen[0], datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
        self.assertEqual(seen[1], datetime(2025, 12, 31, 16, 0, tzinfo=timezone.utc))

    def test_truncated_initial_run_with_saved_events_resumes_from_default_since_day(self):
        run1_offsets: list[int] = []

        def open_run1(req, timeout=10.0):
            offset = int(parse_qs(urlparse(req.full_url).query)["offset"][0])
            run1_offsets.append(offset)
            if offset == 0:
                return BytesIO(
                    json.dumps({"rows": [self._mp_row("2026-12-06T10:00:00Z", "r_page1")], "has_more": True}).encode()
                )
            raise OSError("network down")

        with patch.object(magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = open_run1
            r1 = self._collect()
        self.assertEqual(run1_offsets, [0, 1])
        self.assertTrue(r1["magpie_pagination"]["truncated"])
        self.assertEqual(r1["magpie_pagination"]["reason"], "fetch_error")
        self.assertEqual(r1["inserted_events"], 1)
        self.assertIsNone(
            magpie_cursor.read_magpie_cursor(
                self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
            )
        )

        run2_offsets: list[int] = []

        def open_run2(req, timeout=10.0):
            offset = int(parse_qs(urlparse(req.full_url).query)["offset"][0])
            run2_offsets.append(offset)
            if offset == 0:
                return BytesIO(
                    json.dumps({"rows": [self._mp_row("2026-12-06T10:00:00Z", "r_page1")], "has_more": True}).encode()
                )
            return BytesIO(
                json.dumps({"rows": [self._mp_row("2026-12-06T08:00:00Z", "r_page2")], "has_more": False}).encode()
            )

        with patch.object(magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = open_run2
            r2 = self._collect()
        self.assertEqual(run2_offsets, [0, 1])
        self.assertFalse(r2["magpie_pagination"]["truncated"])
        self.assertEqual((r2["inserted_events"], r2["total_ledger_events"]), (1, 2))
        with closing(ledger.open_ledger_db(self.db)) as con:
            keys = [row[0] for row in con.execute("SELECT event_key FROM usage_events ORDER BY event_key").fetchall()]
        self.assertEqual(keys, ["magpie_ds:r_page1", "magpie_ds:r_page2"])
        self.assertEqual(
            magpie_cursor.read_magpie_cursor(
                self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
            ),
            datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc),
        )

    def test_incremental_mode_supports_patrol_today_while_explicit_since_ignores_cursor(self):
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(
                con, ledger.DEFAULT_SINCE_DAY, datetime(2026, 12, 8, 5, 0, tzinfo=timezone.utc)
            )
        seen: list[datetime | None] = []

        def fake_fetch(*, magpie_url, since_dt=None, pagination=None, **_kw):
            seen.append(since_dt)
            pagination.update(truncated=False, reason=None, pages=1)
            return []

        with (
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch),
            patch.object(ledger, "DEFAULT_DIRECT_USAGE_LOG", self.direct_log),
        ):
            self._collect(since_day="2026-12-08", incremental=True)
            with patch.object(ledger, "discover_pika_sessions", return_value=self.index):
                ledger.main(["--db", str(self.db), "collect", "--since", ledger.DEFAULT_SINCE_DAY, "--no-quota"])
                ledger.main(["--db", str(self.db), "collect", "--no-quota"])
        self.assertEqual(seen[0], datetime(2026, 12, 8, 4, 59, tzinfo=timezone.utc))
        self.assertEqual(seen[1], datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
        self.assertEqual(seen[2], datetime(2026, 12, 8, 4, 59, tzinfo=timezone.utc))

    def test_time_budget_stops_pagination_and_resumes_from_saved_offset(self):
        run1_offsets: list[int] = []

        def open_run1(req, timeout=10.0):
            offset = int(parse_qs(urlparse(req.full_url).query)["offset"][0])
            run1_offsets.append(offset)
            return BytesIO(
                json.dumps({"rows": [self._mp_row("2026-12-06T10:00:00Z", f"r_{offset}")], "has_more": True}).encode()
            )

        with (
            patch.object(magpie_cursor.urllib.request, "build_opener") as opener,
            patch.object(magpie_cursor.time, "monotonic", side_effect=[0.0, 0.2, 1.5]),
        ):
            opener.return_value.open.side_effect = open_run1
            res = self._collect(max_magpie_seconds=1.0)
        self.assertEqual(run1_offsets, [0])
        self.assertTrue(res["magpie_pagination"]["truncated"])
        self.assertEqual(res["magpie_pagination"]["reason"], "time_budget")
        self.assertEqual(res["inserted_events"], 1)
        self.assertIsNone(magpie_cursor.read_magpie_cursor(self.db, ledger.DEFAULT_SINCE_DAY))
        self.assertEqual(magpie_cursor.read_magpie_resume_offset(self.db, ledger.DEFAULT_SINCE_DAY), 1)

        run2_offsets: list[int] = []

        def open_run2(req, timeout=10.0):
            offset = int(parse_qs(urlparse(req.full_url).query)["offset"][0])
            run2_offsets.append(offset)
            return BytesIO(
                json.dumps({"rows": [self._mp_row("2026-12-06T08:00:00Z", f"r_{offset}")], "has_more": False}).encode()
            )

        with patch.object(magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = open_run2
            res2 = self._collect(max_magpie_seconds=10.0)
        self.assertEqual(run2_offsets, [1])
        self.assertFalse(res2["magpie_pagination"]["truncated"])
        self.assertEqual((res2["inserted_events"], res2["total_ledger_events"]), (1, 2))
        self.assertEqual(magpie_cursor.read_magpie_resume_offset(self.db, ledger.DEFAULT_SINCE_DAY), 0)
        self.assertEqual(
            magpie_cursor.read_magpie_cursor(self.db, ledger.DEFAULT_SINCE_DAY),
            datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc),
        )

    def test_cursor_capped_at_discovery_started_at_for_new_sessions(self):
        t_discovery = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        new_session_row = self._codex_row("2026-12-06T10:05:00Z", "codex_new", "new_thread")

        def open_page(req, timeout=10.0):
            return BytesIO(json.dumps({"rows": [new_session_row], "has_more": False}).encode())

        class FixedDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                return t_discovery if tz is timezone.utc else super().now(tz)

        with (
            patch.object(ledger, "datetime", FixedDatetime),
            patch.object(ledger, "discover_pika_sessions", return_value=self.index),
            patch.object(magpie_cursor.urllib.request, "build_opener") as opener,
        ):
            opener.return_value.open.side_effect = open_page
            r1 = ledger.collect_all(db_path=self.db, include_quota=False, direct_usage_log=self.direct_log)
        self.assertEqual(r1["inserted_events"], 0)
        self.assertEqual(magpie_cursor.read_magpie_cursor(self.db, ledger.DEFAULT_SINCE_DAY), t_discovery)

        updated_index = ledger.AttributionIndex(
            orca_sessions={"orca_new": "pika_worker"},
            native_to_orca={"new_thread": "orca_new"},
            native_role={"new_thread": "pika_worker"},
            agy_conversations={},
            complete=True,
        )
        with (
            patch.object(ledger, "discover_pika_sessions", return_value=updated_index),
            patch.object(magpie_cursor.urllib.request, "build_opener") as opener,
        ):
            opener.return_value.open.side_effect = open_page
            r2 = ledger.collect_all(db_path=self.db, include_quota=False, direct_usage_log=self.direct_log)
        self.assertEqual(r2["inserted_events"], 1)
        with closing(ledger.open_ledger_db(self.db)) as con:
            keys = [row[0] for row in con.execute("SELECT event_key FROM usage_events ORDER BY event_key").fetchall()]
        self.assertEqual(keys, ["magpie:codex_new"])

    def test_explicit_non_default_since_day_ignores_existing_cursor(self):
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(con, "2026-01-01", datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc))
        seen: list[datetime | None] = []

        def fake_fetch(*, magpie_url, since_dt=None, pagination=None, **_kw):
            seen.append(since_dt)
            pagination.update(truncated=False, reason=None, pages=1)
            return []

        with patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch):
            self._collect(since_day="2026-01-01")
        self.assertEqual(seen[0], datetime(2025, 12, 31, 16, 0, tzinfo=timezone.utc))

    def test_incomplete_session_discovery_does_not_advance_cursor(self):
        codex_row = self._codex_row("2026-12-06T10:00:00Z", "codex_1")
        ds_row = self._mp_row("2026-12-06T10:05:00Z", "ds_1")
        seen: list[datetime | None] = []

        def fake_fetch(*, magpie_url, since_dt=None, pagination=None, **_kw):
            seen.append(since_dt)
            pagination.update(truncated=False, reason=None, pages=1)
            return [ds_row, codex_row]

        incomplete_index = ledger.AttributionIndex(
            orca_sessions={}, native_to_orca={}, native_role={}, agy_conversations={}, complete=False
        )
        complete_index = ledger.AttributionIndex(
            orca_sessions={"orca_1": "pika_worker"},
            native_to_orca={"thread_1": "orca_1"},
            native_role={"thread_1": "pika_worker"},
            agy_conversations={},
            complete=True,
        )

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=incomplete_index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch),
        ):
            r1 = ledger.collect_all(db_path=self.db, include_quota=False, direct_usage_log=self.direct_log)
        self.assertEqual(r1["inserted_events"], 1)
        self.assertIsNone(
            magpie_cursor.read_magpie_cursor(
                self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
            )
        )

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=complete_index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch),
        ):
            r2 = ledger.collect_all(db_path=self.db, include_quota=False, direct_usage_log=self.direct_log)
        self.assertEqual(seen[1], datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))
        self.assertEqual((r2["inserted_events"], r2["total_ledger_events"]), (1, 2))
        self.assertEqual(
            magpie_cursor.read_magpie_cursor(
                self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
            ),
            datetime(2026, 12, 6, 10, 5, tzinfo=timezone.utc),
        )

    def test_discover_pika_sessions_reports_incomplete_on_command_failure(self):
        with patch.object(ledger, "_run_json_command", side_effect=[None, {"result": {"items": []}}]):
            idx = ledger.discover_pika_sessions(orca_db_dir=self.root / "orca", agy_cli_dir=self.root / "agy")
        self.assertFalse(idx.complete)

        with patch.object(
            ledger, "_run_json_command", side_effect=[{"result": {"chats": []}}, {"result": {"items": []}}]
        ):
            idx_ok = ledger.discover_pika_sessions(orca_db_dir=self.root / "orca", agy_cli_dir=self.root / "agy")
        self.assertTrue(idx_ok.complete)

    def test_truncated_fetch_does_not_advance_cursor(self):
        t_old = datetime(2026, 12, 6, 8, 0, tzinfo=timezone.utc)
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(con, ledger.DEFAULT_SINCE_DAY, t_old)

        def incomplete(*, magpie_url, since_dt=None, pagination=None, **_kw):
            pagination.update(truncated=True, reason="fetch_error", pages=1)
            return [self._mp_row("2026-12-06T10:00:00Z", "r1")]

        with patch.object(ledger, "fetch_magpie_usage_rows", side_effect=incomplete):
            res = self._collect()
        self.assertTrue(res["magpie_pagination"]["truncated"])
        self.assertEqual(
            magpie_cursor.read_magpie_cursor(
                self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
            ),
            t_old,
        )

    def test_cursor_write_rolls_back_on_transaction_failure(self):
        with closing(ledger.open_ledger_db(self.db)) as con:
            con.execute(
                """CREATE TRIGGER fail_snap BEFORE INSERT ON quota_snapshots
                BEGIN SELECT RAISE(ABORT, 'quota fault'); END"""
            )
        quota = {"command": {"data": {"groups": [{"buckets": [{"id": "q", "remaining_fraction": 1}]}]}}}

        def fake_fetch(*, magpie_url, since_dt=None, pagination=None, **_kw):
            pagination.update(truncated=False, reason=None, pages=1)
            return [self._mp_row("2026-12-06T10:00:00Z", "r1")]

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=self.index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch),
            self.assertRaisesRegex(sqlite3.IntegrityError, "quota fault"),
        ):
            ledger.collect_all(
                db_path=self.db,
                include_quota=True,
                quota_payload=quota,
                direct_usage_log=self.direct_log,
            )
        self.assertIsNone(
            magpie_cursor.read_magpie_cursor(
                self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
            )
        )

    def test_default_max_pages_exceeds_60_pages(self):
        pages = [
            BytesIO(json.dumps({"rows": [{"t": "2026-12-06T10:00:00Z"}], "total": 65}).encode()) for _ in range(65)
        ]
        info: dict = {}
        with patch.object(magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = pages
            rows = ledger.fetch_magpie_usage_rows(page_size=1, pagination=info)
        self.assertEqual(len(rows), 65)
        self.assertEqual(info, {"truncated": False, "reason": None, "pages": 65})

    def test_discover_pika_sessions_handles_conversation_summaries_errors(self):
        agy_dir = self.root / "agy"
        agy_dir.mkdir()
        summary_db = agy_dir / "conversation_summaries.db"

        def discover():
            return ledger.discover_pika_sessions(
                orca_db_dir=self.root / "orca",
                agy_cli_dir=agy_dir,
                chats_payload={"result": {"chats": []}},
                work_payload={"result": {"items": []}},
            )

        summary_db.write_text("not a sqlite database")
        self.assertFalse(discover().complete)

        summary_db.unlink()
        with closing(sqlite3.connect(summary_db)) as con, con:
            con.execute("CREATE TABLE other_table (id TEXT)")
        self.assertFalse(discover().complete)

        summary_db.unlink()
        with closing(sqlite3.connect(summary_db)) as con, con:
            con.execute("CREATE TABLE conversation_summaries (conversation_id TEXT, parent_conversation_id TEXT)")
        self.assertTrue(discover().complete)

        with closing(sqlite3.connect(summary_db)) as con, con:
            con.execute("CREATE TABLE conversation_parents (conversation_id TEXT)")
        self.assertFalse(discover().complete)

    def test_write_magpie_cursor_never_rewinds(self):
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            t_new = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
            t_old = t_new - timedelta(hours=2)
            magpie_cursor.write_magpie_cursor(con, ledger.DEFAULT_SINCE_DAY, t_new)
            magpie_cursor.write_magpie_cursor(con, ledger.DEFAULT_SINCE_DAY, t_old)
        got = magpie_cursor.read_magpie_cursor(
            self.db, ledger.DEFAULT_SINCE_DAY, default_since_day=ledger.DEFAULT_SINCE_DAY
        )
        self.assertEqual(got, t_new)


if __name__ == "__main__":
    unittest.main()
