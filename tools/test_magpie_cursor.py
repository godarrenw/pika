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

    def test_incremental_cursor_advances_and_avoids_rescanning_old_pages(self):
        seen_since: list[datetime | None] = []
        run1_pages = [
            [self._mp_row("2026-12-06T10:00:00Z", "r3"), self._mp_row("2026-12-06T09:00:00Z", "r2")],
            [self._mp_row("2026-12-06T08:00:00Z", "r1")],
        ]

        def fake_fetch_run1(*, magpie_url, since_dt=None, pagination=None, **_kw):
            seen_since.append(since_dt)
            pagination.update(truncated=False, reason=None, pages=len(run1_pages))
            return [row for page in run1_pages for row in page]

        with patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch_run1):
            r1 = self._collect()
        self.assertEqual((r1["inserted_events"], r1["magpie_pagination"]["pages"]), (3, 2))
        self.assertEqual(seen_since[0], datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc))

        # Run 2: only r4 is newer than cursor - 60s; r3 is within 60s overlap and deduplicated.
        def fake_fetch_run2(*, magpie_url, since_dt=None, pagination=None, **_kw):
            seen_since.append(since_dt)
            rows = [self._mp_row("2026-12-06T10:05:00Z", "r4"), self._mp_row("2026-12-06T10:00:00Z", "r3")]
            pagination.update(truncated=False, reason=None, pages=1)
            return [r for r in rows if ledger.parse_timestamp(r["t"]) >= since_dt]

        with patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch_run2):
            r2 = self._collect()
        self.assertEqual(seen_since[1], datetime(2026, 12, 6, 9, 59, tzinfo=timezone.utc))
        self.assertEqual((r2["inserted_events"], r2["total_ledger_events"]), (1, 4))

    def test_warm_start_bootstraps_from_existing_magpie_events_only_for_default_since(self):
        with closing(ledger.open_ledger_db(self.db)) as con, con:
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

        self.assertEqual(seen[0], datetime(2026, 12, 7, 11, 59, tzinfo=timezone.utc))
        self.assertEqual(seen[1], datetime(2025, 12, 31, 16, 0, tzinfo=timezone.utc))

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
        with patch.object(ledger.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = pages
            rows = ledger.fetch_magpie_usage_rows(page_size=1, pagination=info)
        self.assertEqual(len(rows), 65)
        self.assertEqual(info, {"truncated": False, "reason": None, "pages": 65})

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
