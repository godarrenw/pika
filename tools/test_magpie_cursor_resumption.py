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
            "response_id": row_id,
            "t": ts,
            "provider": "deepseek",
            "model": "deepseek-chat",
            "agent": "pika-feishu",
            "callerKeyName": "pika-feishu/triage",
            "session": f"sess-{row_id}",
            "in": 100,
            "out": 20,
            "cost": 0.001,
            "priced": True,
        }

    def _usage_event_keys(self) -> list[str]:
        with closing(ledger.open_ledger_db(self.db)) as con:
            rows = con.execute("SELECT event_key FROM usage_events ORDER BY event_key").fetchall()
        return [row[0] for row in rows]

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
        self.assertEqual(self._usage_event_keys(), ["magpie_ds:r_new_1"])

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
        self.assertEqual(self._usage_event_keys(), ["magpie_ds:r_mid_1", "magpie_ds:r_new_1"])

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

    def test_current_day_resume_state_takes_precedence_over_older_complete_cursor(self):
        t_old = datetime(2026, 12, 2, 0, 0, tzinfo=timezone.utc)
        t_partial = datetime(2026, 12, 6, 11, 0, tzinfo=timezone.utc)
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(con, "2026-12-01", t_old, complete=True)
            magpie_cursor.write_magpie_cursor(
                con,
                "2026-12-06",
                t_partial,
                complete=False,
                resume_offset=15000,
                resume_since_dt=t_old,
            )

        calls: list[tuple[int, datetime | None]] = []

        def fake_fetch(*, magpie_url, since_dt=None, start_offset=0, pagination=None, **_kw):
            calls.append((start_offset, since_dt))
            pagination.update(truncated=False, reason=None, pages=1)
            return [self._mp_row("2026-12-06T10:30:00Z", "r_day_resume")]

        with (
            patch.object(ledger, "discover_pika_sessions", return_value=self.index),
            patch.object(ledger, "fetch_magpie_usage_rows", side_effect=fake_fetch),
        ):
            ledger.collect_all(
                db_path=self.db,
                since_day="2026-12-06",
                incremental=True,
                include_quota=False,
                direct_usage_log=self.direct_log,
            )
        since_dt = datetime.fromisoformat("2026-12-06T00:00:00+08:00").astimezone(timezone.utc)
        self.assertEqual(calls, [(15000, since_dt)])
        self.assertEqual(magpie_cursor.read_magpie_resume_offset(self.db, "2026-12-06"), 0)
        self.assertEqual(magpie_cursor.read_magpie_cursor(self.db, "2026-12-06"), t_partial)

    def test_stale_complete_commit_does_not_overwrite_newer_partial_resume_state(self):
        t_init = datetime(2026, 12, 6, 9, 0, tzinfo=timezone.utc)
        t_a = datetime(2026, 12, 6, 10, 0, tzinfo=timezone.utc)
        t_b = datetime(2026, 12, 6, 10, 4, tzinfo=timezone.utc)
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.write_magpie_cursor(con, ledger.DEFAULT_SINCE_DAY, t_init, complete=True)

        since_dt = datetime(2026, 12, 6, 0, 0, tzinfo=timezone.utc)
        pag_a: dict = {"truncated": False, "reason": None, "pages": 1}
        pag_b: dict = {"truncated": False, "reason": None, "pages": 1}

        def fetch_a(**_kw):
            pag_a.update(truncated=False, reason=None, pages=1)
            return [self._mp_row("2026-12-06T10:00:00Z", "r_a")]

        def fetch_b(*, resume_state=None, **_kw):
            pag_b.update(truncated=True, reason="time_budget", pages=10)
            if resume_state is not None:
                resume_state["next_offset"] = 500
            return [self._mp_row("2026-12-06T10:04:00Z", "r_b")]

        rows_a, prev_a = magpie_cursor.fetch_incremental_magpie(
            self.db,
            ledger.DEFAULT_SINCE_DAY,
            since_dt,
            fetch_fn=fetch_a,
            magpie_url="http://127.0.0.1:3425/usage",
            pagination=pag_a,
        )
        rows_b, prev_b = magpie_cursor.fetch_incremental_magpie(
            self.db,
            ledger.DEFAULT_SINCE_DAY,
            since_dt,
            fetch_fn=fetch_b,
            magpie_url="http://127.0.0.1:3425/usage",
            pagination=pag_b,
        )

        # B commits its partial state first, then stale A commits complete=True.
        with closing(ledger.open_ledger_db(self.db)) as con, con:
            magpie_cursor.commit_magpie_cursor(
                con, ledger.DEFAULT_SINCE_DAY, rows_b, prev_b, pag_b, ledger.parse_timestamp
            )
            magpie_cursor.commit_magpie_cursor(
                con, ledger.DEFAULT_SINCE_DAY, rows_a, prev_a, pag_a, ledger.parse_timestamp
            )

        self.assertIsNone(magpie_cursor.read_magpie_cursor(self.db, ledger.DEFAULT_SINCE_DAY))
        self.assertEqual(
            magpie_cursor.read_magpie_resume_state(self.db, ledger.DEFAULT_SINCE_DAY),
            (500, t_init),
        )
        with closing(ledger.open_ledger_db(self.db)) as con:
            row = con.execute(
                "SELECT last_ts_utc, complete, resume_offset FROM usage_magpie_cursor WHERE since_day = ?",
                (ledger.DEFAULT_SINCE_DAY,),
            ).fetchone()
        self.assertEqual(tuple(row), (t_b.isoformat(timespec="microseconds").replace("+00:00", "Z"), 0, 500))
        _ = t_a


if __name__ == "__main__":
    unittest.main()
