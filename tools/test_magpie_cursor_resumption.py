"""Offline unit tests for incremental Magpie cursor resumption across truncated syncs."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from . import magpie_cursor, pika_usage_ledger as ledger
else:
    import magpie_cursor
    import pika_usage_ledger as ledger


class MagpieCursorResumptionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "usage.sqlite"
        self.direct_log = self.root / "missing-direct.jsonl"
        self.index = ledger.AttributionIndex(
            orca_sessions={},
            native_to_orca={},
            native_role={},
            agy_conversations={},
            complete=True,
        )

    @staticmethod
    def _mp_row(ts: str, row_id: str) -> dict:
        return {
            "id": row_id,
            "t": ts,
            "provider": "deepseek",
            "model": "deepseek-chat",
            "caller": "pika-feishu/triage",
            "in_tok": 100,
            "out_tok": 20,
            "cost": 0.001,
        }

    def test_incremental_truncation_resumes_offset_and_advances_cursor_across_runs(self):
        t_prev = datetime(2026, 12, 6, 8, 0, tzinfo=timezone.utc)
        t_newest = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(con, ledger.DEFAULT_SINCE_DAY, t_prev)

        run1_calls: list[tuple[int, datetime | None]] = []

        def fake_fetch_run1(*, magpie_url, since_dt=None, start_offset=0, pagination=None, resume_state=None, **_kw):
            run1_calls.append((start_offset, since_dt))
            pagination.update(truncated=True, reason="time_budget", pages=60)
            if resume_state is not None:
                resume_state["next_offset"] = 30000
            return [self._mp_row("2026-12-06T12:00:00Z", "r_new_1")]

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=self.index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch_run1),
        ):
            r1 = ledger.collect_all(
                db_path=self.db,
                include_quota=False,
                direct_usage_log=self.direct_log,
                max_magpie_seconds=1.0,
            )
        self.assertTrue(r1["magpie_pagination"]["truncated"])
        self.assertEqual(run1_calls, [(0, t_prev - magpie_cursor.MAGPIE_CURSOR_OVERLAP)])
        self.assertIsNone(magpie_cursor.read_magpie_cursor(self.db, ledger.DEFAULT_SINCE_DAY))
        self.assertEqual(
            magpie_cursor.read_magpie_resume_state(self.db, ledger.DEFAULT_SINCE_DAY),
            (30000, t_prev),
        )

        run2_calls: list[tuple[int, datetime | None]] = []

        def fake_fetch_run2(*, magpie_url, since_dt=None, start_offset=0, pagination=None, resume_state=None, **_kw):
            run2_calls.append((start_offset, since_dt))
            pagination.update(truncated=False, reason=None, pages=5)
            if resume_state is not None:
                resume_state["next_offset"] = 32500
            return [self._mp_row("2026-12-06T09:00:00Z", "r_mid_1")]

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=self.index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch_run2),
        ):
            r2 = ledger.collect_all(
                db_path=self.db,
                include_quota=False,
                direct_usage_log=self.direct_log,
                max_magpie_seconds=10.0,
            )
        self.assertFalse(r2["magpie_pagination"]["truncated"])
        self.assertEqual(run2_calls, [(30000, t_prev - magpie_cursor.MAGPIE_CURSOR_OVERLAP)])
        self.assertEqual(magpie_cursor.read_magpie_resume_offset(self.db, ledger.DEFAULT_SINCE_DAY), 0)
        self.assertEqual(magpie_cursor.read_magpie_cursor(self.db, ledger.DEFAULT_SINCE_DAY), t_newest)

        run3_calls: list[tuple[int, datetime | None]] = []

        def fake_fetch_run3(*, magpie_url, since_dt=None, start_offset=0, pagination=None, **_kw):
            run3_calls.append((start_offset, since_dt))
            pagination.update(truncated=False, reason=None, pages=1)
            return []

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=self.index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch_run3),
        ):
            ledger.collect_all(
                db_path=self.db,
                include_quota=False,
                direct_usage_log=self.direct_log,
                max_magpie_seconds=10.0,
            )
        self.assertEqual(run3_calls, [(0, t_newest - magpie_cursor.MAGPIE_CURSOR_OVERLAP)])


if __name__ == "__main__":
    unittest.main()
