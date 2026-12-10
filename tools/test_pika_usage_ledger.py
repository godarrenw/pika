"""Unit tests for Pika ToS-compliant AI usage ledger and DeepSeek caller attribution."""

from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from io import BytesIO, StringIO
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

TOOLS_DIR = Path(__file__).resolve().parent
BRIDGE_DIR = TOOLS_DIR.parent / "feishu-bridge"
for p in (str(TOOLS_DIR), str(BRIDGE_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import deepseek_client
import pika_usage_ledger as ledger


def _init_mock_orca_dbs(orca_dir: Path, agy_dir: Path) -> None:
    orca_dir.mkdir(parents=True, exist_ok=True)
    agy_dir.mkdir(parents=True, exist_ok=True)

    # orchestration.db: dispatch_contexts with 2-level delegation
    with closing(sqlite3.connect(orca_dir / "orchestration.db")) as con:
        con.execute(
            """
            CREATE TABLE dispatch_contexts (
                id TEXT PRIMARY KEY,
                assignee_orca_session_id TEXT,
                creator_dispatch_id TEXT,
                creator_orca_session_id TEXT
            )
            """
        )
        con.executemany(
            "INSERT INTO dispatch_contexts VALUES (?, ?, ?, ?)",
            [
                ("ctx_w1", "orca_worker_1", None, "orca_chat_1"),
                ("ctx_w2", "orca_worker_2", "ctx_w1", "orca_worker_1"),
                ("ctx_codex", "orca_codex_1", None, "orca_chat_1"),
                ("ctx_other_bot", "orca_unrelated", None, "other_bot_chat"),
            ],
        )
        con.commit()

    # agent-session-domain.db: map Orca sessions -> native IDs + /clear chain
    with closing(sqlite3.connect(orca_dir / "agent-session-domain.db")) as con:
        con.execute(
            """
            CREATE TABLE agent_session_records (
                session_id TEXT PRIMARY KEY,
                record_json TEXT NOT NULL,
                adopted_native_id TEXT
            )
            """
        )
        records = [
            (
                "orca_chat_1",
                json.dumps(
                    {
                        "provider": "antigravity",
                        "providerHandleChain": [{"handle": {"agent": "antigravity", "nativeId": "agy_conv_chat"}}],
                        "conversationCommand": {"replacementSessionId": "orca_chat_1_cleared"},
                    }
                ),
                "agy_conv_chat",
            ),
            (
                "orca_chat_1_cleared",
                json.dumps(
                    {
                        "provider": "antigravity",
                        "providerHandleChain": [{"handle": {"agent": "antigravity", "nativeId": "agy_conv_chat_2"}}],
                    }
                ),
                "agy_conv_chat_2",
            ),
            (
                "orca_worker_1",
                json.dumps(
                    {
                        "provider": "antigravity",
                        "providerHandleChain": [{"handle": {"agent": "antigravity", "nativeId": "agy_conv_w1"}}],
                    }
                ),
                "agy_conv_w1",
            ),
            (
                "orca_worker_2",
                json.dumps(
                    {
                        "provider": "antigravity",
                        "providerHandleChain": [{"handle": {"agent": "antigravity", "nativeId": "agy_conv_w2"}}],
                    }
                ),
                "agy_conv_w2",
            ),
            (
                "orca_codex_1",
                json.dumps(
                    {
                        "provider": "codex",
                        "providerHandleChain": [{"handle": {"agent": "codex", "threadId": "codex_thread_1"}}],
                    }
                ),
                "codex_thread_1",
            ),
            (
                "orca_unrelated",
                json.dumps(
                    {
                        "provider": "antigravity",
                        "providerHandleChain": [{"handle": {"agent": "antigravity", "nativeId": "agy_unrelated"}}],
                    }
                ),
                "agy_unrelated",
            ),
        ]
        con.executemany("INSERT INTO agent_session_records VALUES (?, ?, ?)", records)
        con.commit()

    # conversation_summaries.db: recursive subagents (2 levels deep)
    with closing(sqlite3.connect(agy_dir / "conversation_summaries.db")) as con:
        con.execute(
            "CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, parent_conversation_id TEXT)"
        )
        con.execute("CREATE TABLE conversation_parents (conversation_id TEXT PRIMARY KEY, parent_id TEXT)")
        con.execute("INSERT INTO conversation_summaries VALUES ('agy_sub_1', 'agy_conv_w1')")
        con.execute("INSERT INTO conversation_parents VALUES ('agy_sub_2', 'agy_sub_1')")
        con.execute("INSERT INTO conversation_summaries VALUES ('agy_other_sub', 'agy_unrelated')")
        con.commit()

    # Write official transcript.jsonl files for attributed + unrelated conversations
    def write_tx(conv_id: str, rows: list[dict]) -> None:
        p = agy_dir / "brain" / conv_id / ".system_generated/logs/transcript.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")

    write_tx(
        "agy_conv_chat",
        [
            {
                "step_index": 1,
                "type": "PLANNER_RESPONSE",
                "created_at": "2026-12-04T15:30:00Z",  # 2026-12-04 23:30 BJ
                "model": "gemini-4-hydrogen-medium",
                "input_tokens": 10000,
                "cache_read_tokens": 20000,
                "output_tokens": 1000,
            }
        ],
    )
    write_tx(
        "agy_conv_chat_2",
        [
            {
                "step_index": 1,
                "type": "PLANNER_RESPONSE",
                "created_at": "2026-12-04T16:15:00Z",  # 2026-12-05 00:15 BJ (crosses Beijing midnight)
                "model": "claude-opus-5-5",
                "input_tokens": 2000,
                "cache_read_tokens": 0,
                "output_tokens": 500,
            }
        ],
    )
    write_tx(
        "agy_sub_2",
        [
            {
                "step_index": 3,
                "type": "PLANNER_RESPONSE",
                "created_at": "2026-12-05T02:10:00Z",  # 2026-12-05 10:10 BJ
                "model": "gemini-4-neon-high",
                "input_tokens": 4000,
                "cache_read_tokens": 10000,
                "output_tokens": 600,
            }
        ],
    )
    write_tx(
        "agy_unrelated",
        [
            {
                "step_index": 1,
                "type": "PLANNER_RESPONSE",
                "created_at": "2026-12-05T02:15:00Z",
                "model": "gemini-4-neon-medium",
                "input_tokens": 999999,
                "cache_read_tokens": 0,
                "output_tokens": 99999,
            }
        ],
    )


class PikaUsageLedgerTests(unittest.TestCase):
    def test_full_attribution_dedup_hourly_daily_and_quota(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            orca_dir = root / "orca"
            agy_dir = root / "agy"
            db_path = root / "ledger.sqlite"
            direct_log = root / "deepseek_direct_usage.jsonl"
            _init_mock_orca_dbs(orca_dir, agy_dir)

            direct_log.write_text(
                json.dumps(
                    {
                        "t": "2026-12-05T02:20:00Z",
                        "source": "pika_direct_fallback",
                        "caller": "pika-feishu/triage",
                        "model": "deepseek-flash",
                        "response_id": "ds-direct-1",
                        "in": 1000,
                        "cache_read": 0,
                        "out": 200,
                        "cost": 0.00027,
                        "priced": True,
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            chats_payload = {"result": {"chats": [{"id": "orca_chat_1"}]}}
            work_payload = {"result": {"items": [{"dispatchId": "ctx_w1"}]}}
            magpie_rows = [
                # Duplicate of agy transcript -> MUST be ignored to avoid double counting
                {
                    "t": "2026-12-04T15:30:00Z",
                    "agent": "agy",
                    "source": "log",
                    "session": "agy_conv_chat",
                    "model": "gemini-4-hydrogen",
                    "in": 10000,
                    "cache_read": 20000,
                    "out": 1000,
                    "cost": 0.024,
                    "priced": True,
                },
                # Attributed Codex worker call -> MUST be included
                {
                    "t": "2026-12-05T02:30:00Z",
                    "agent": "codex",
                    "session": "codex_thread_1",
                    "model": "gpt-6.2-sol",
                    "response_id": "resp-codex-1",
                    "in": 5000,
                    "cache_read": 20000,
                    "out": 1000,
                    "cost": 0.044,
                    "priced": True,
                },
                # Unrelated Codex call -> MUST be excluded
                {
                    "t": "2026-12-05T02:31:00Z",
                    "agent": "codex",
                    "session": "codex_other_user",
                    "model": "gpt-6.2-astra",
                    "response_id": "resp-codex-other",
                    "in": 50000,
                    "cache_read": 0,
                    "out": 5000,
                    "cost": 0.6,
                    "priced": True,
                },
                # Pika DeepSeek Flash via Magpie User-Agent attribution -> MUST be included
                {
                    "t": "2026-12-05T02:35:00Z",
                    "agent": "pika-feishu",
                    "provider": "deepseek",
                    "model": "deepseek-flash",
                    "response_id": "resp-ds-magpie-1",
                    "in": 2000,
                    "cache_read": 0,
                    "out": 500,
                    "cost": 0.0006,
                    "priced": True,
                },
            ]
            quota_payload = {
                "command": {
                    "data": {
                        "groups": [
                            {
                                "name": "Gemini Models",
                                "buckets": [
                                    {
                                        "id": "gemini-5h",
                                        "window": "5h",
                                        "remaining_fraction": 0.92,
                                        "reset_time": "2026-12-05T05:00:00Z",
                                    },
                                    {
                                        "id": "gemini-weekly",
                                        "window": "weekly",
                                        "remaining_fraction": 0.85,
                                        "reset_time": "2026-12-11T04:00:00Z",
                                    },
                                ],
                            }
                        ]
                    }
                }
            }

            first = ledger.collect_all(
                db_path=db_path,
                since_day="2026-12-03",
                orca_db_dir=orca_dir,
                agy_cli_dir=agy_dir,
                direct_usage_log=direct_log,
                chats_payload=chats_payload,
                work_payload=work_payload,
                magpie_rows=magpie_rows,
                quota_payload=quota_payload,
            )
            # 3 agy transcripts (chat + cleared chat + 2-hop subagent) + 1 codex + 1 magpie ds + 1 direct ds = 6
            self.assertEqual(first["inserted_events"], 6)
            self.assertEqual(first["total_ledger_events"], 6)
            self.assertEqual(first["quota_snapshots_recorded"], 2)

            # Second incremental run must be strictly idempotent (0 new events)
            second = ledger.collect_all(
                db_path=db_path,
                since_day="2026-12-03",
                include_quota=False,
                orca_db_dir=orca_dir,
                agy_cli_dir=agy_dir,
                direct_usage_log=direct_log,
                chats_payload=chats_payload,
                work_payload=work_payload,
                magpie_rows=magpie_rows,
            )
            self.assertEqual(second["inserted_events"], 0)
            self.assertEqual(second["total_ledger_events"], 6)

            with closing(ledger.open_ledger_db(db_path)) as con:
                daily = ledger.query_summary(con, granularity="day", since="2026-12-03")
                hourly = ledger.query_summary(con, granularity="hour", since="2026-12-04 00:00")

            self.assertEqual([b["bucket"] for b in daily["buckets"]], ["2026-12-04", "2026-12-05"])
            self.assertEqual(
                [b["bucket"] for b in hourly["buckets"]],
                ["2026-12-04 23:00", "2026-12-05 00:00", "2026-12-05 10:00"],
            )
            models = {m["model"] for m in daily["by_model"]}
            self.assertEqual(
                models,
                {"gemini-4-hydrogen", "claude-opus-5-5", "gemini-4-neon", "gpt-6.2-sol", "deepseek-flash"},
            )
            self.assertAlmostEqual(daily["latest_quota"]["buckets"]["gemini-5h"]["remaining_pct"], 92.0)

            status = ledger.ledger_status_snapshot(db_path)
            self.assertTrue(status["available"])
            self.assertEqual(status["overall_since_default"]["calls"], 6)

    def test_deepseek_caller_key_resolution(self):
        with tempfile.TemporaryDirectory() as td:
            keys_file = Path(td) / "caller-keys.json"
            keys_file.write_text(
                json.dumps(
                    [
                        {"id": "1", "name": "other", "secret": "sk-other"},
                        {"id": "2", "name": "pika-feishu", "secret": "sk-pika-dedicated"},
                    ]
                ),
                encoding="utf-8",
            )
            self.assertEqual(
                deepseek_client.resolve_magpie_caller_key(caller_keys_path=keys_file),
                "sk-pika-dedicated",
            )


class IncrementalLedgerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "ledger ?#.sqlite"
        self.log = self.root / "direct.jsonl"
        self.opts = dict(
            db_path=self.db,
            orca_db_dir=self.root / "orca",
            agy_cli_dir=self.root / "agy",
            direct_usage_log=self.log,
            chats_payload={},
            work_payload={},
            magpie_rows=[],
            include_quota=False,
        )

    def collect(self, **overrides):
        return ledger.collect_all(**{**self.opts, **overrides})

    @staticmethod
    def record(i, timestamp="2026-12-05T02:00:00Z"):
        return json.dumps(dict(response_id=str(i), t=timestamp, out=1)).encode() + b"\n"

    def test_10000_plus_10_and_unchanged_partial_tail(self):
        self.log.write_bytes(b"".join(self.record(i) for i in range(10000)))
        self.assertEqual(self.collect()["inserted_events"], 10000)
        with self.log.open("ab") as stream:
            stream.writelines(self.record(i) for i in range(10000, 10010))
            stream.write(self.record(10010)[:13])
        delta = self.collect()
        self.assertEqual((delta["jsonl_lines_read"], delta["inserted_events"]), (10, 10))
        self.assertLess(delta["jsonl_bytes_read"] * 100, self.log.stat().st_size)
        quiet = self.collect()
        self.assertEqual((quiet["jsonl_bytes_read"], quiet["jsonl_lines_read"]), (0, 0))
        with self.log.open("ab") as stream:
            stream.write(self.record(10010)[13:])
        self.assertEqual(self.collect()["total_ledger_events"], 10011)
        with closing(ledger._open_readonly_sqlite(self.db)) as con:
            cursor = con.execute("SELECT dev, ino, byte_offset, line_no FROM usage_file_cursors").fetchone()
            st = self.log.stat()
            self.assertEqual(tuple(cursor), (st.st_dev, st.st_ino, st.st_size, 10011))

    def test_rotation_truncation_regrowth_and_earlier_backfill(self):
        self.log.write_bytes(self.record(0, "2026-11-01T00:00:00Z") + self.record(1))
        self.assertEqual(self.collect()["inserted_events"], 1)
        self.assertEqual(self.collect(since_day="2026-11-01")["inserted_events"], 1)
        replacement = self.root / "replacement"
        replacement.write_bytes(self.record(2) + self.record(3))
        replacement.replace(self.log)
        self.assertEqual(self.collect(since_day="2026-11-01")["inserted_events"], 2)
        self.log.write_bytes(self.record(4))
        self.assertEqual(self.collect(since_day="2026-11-01")["inserted_events"], 1)
        self.log.write_bytes(self.record(5) + self.record(6))
        self.assertEqual(self.collect(since_day="2026-11-01")["inserted_events"], 2)

    def test_transcript_rotation_reused_line_number_and_split_utf8(self):
        conv = "chat"
        index = ledger.AttributionIndex({}, {conv: "owner"}, {conv: "pika_chat"}, {conv: "pika_chat"})
        path = self.opts["agy_cli_dir"] / "brain" / conv / ".system_generated/logs/transcript.jsonl"
        path.parent.mkdir(parents=True)

        def message(minute):
            return (
                json.dumps(
                    dict(
                        type="PLANNER_RESPONSE",
                        model="新模型",
                        output_tokens=1,
                        created_at=f"2026-12-04T12:{minute}:00Z",
                    ),
                    ensure_ascii=False,
                )
                + "\n"
            ).encode()

        with patch.object(ledger, "discover_pika_sessions", return_value=index):
            line = message("30")
            split = line.index("新".encode()) + 1
            path.write_bytes(line[:split])
            self.assertEqual(self.collect()["inserted_events"], 0)
            self.assertEqual(self.collect()["jsonl_bytes_read"], 0)
            with path.open("ab") as stream:
                stream.write(line[split:])
            self.assertEqual(self.collect()["inserted_events"], 1)
            path.rename(path.with_suffix(".old"))
            path.write_bytes(message("31"))
            self.assertEqual(self.collect()["inserted_events"], 1)
            self.assertEqual(self.collect(since_day="2026-01-01")["total_ledger_events"], 2)

    def test_overlapping_collectors_do_not_double_count(self):
        self.collect()
        self.log.write_bytes(b"".join(self.record(i) for i in range(100)))
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(lambda _: self.collect(), range(4)))
        self.assertEqual(sorted(row["inserted_events"] for row in results), [0, 0, 0, 100])
        self.assertEqual(sum(row["jsonl_lines_read"] for row in results), 100)
        self.assertEqual(self.collect()["total_ledger_events"], 100)

    def test_cursor_rollups_and_quota_share_the_event_transaction(self):
        self.log.write_bytes(self.record(1))
        quota = {"command": {"data": {"groups": [{"buckets": [{"id": "q", "remaining_fraction": 1}]}]}}}
        with closing(ledger.open_ledger_db(self.db)) as con:
            con.execute("""CREATE TRIGGER fail_snapshot BEFORE INSERT ON quota_snapshots
                BEGIN SELECT RAISE(ABORT, 'quota fault'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "quota fault"):
            self.collect(include_quota=True, quota_payload=quota)
        with closing(ledger.open_ledger_db(self.db)) as con:
            for table in (
                "usage_events",
                "quota_snapshots",
                "usage_rollup_hour",
                "usage_rollup_day",
                "usage_file_cursors",
            ):
                self.assertEqual(con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0, table)
            con.execute("DROP TRIGGER fail_snapshot")
        result = self.collect(include_quota=True, quota_payload=quota)
        self.assertEqual((result["inserted_events"], result["quota_snapshots_recorded"]), (1, 1))

    def test_archive_cutoff_historical_totals_and_replay(self):
        now = datetime(2026, 12, 5, tzinfo=timezone.utc)
        cutoff = now - timedelta(days=90)
        events = [
            dict(
                response_id=str(i),
                t=(cutoff + timedelta(microseconds=d)).isoformat(),
                model=model,
                **{"in": 2000, "cache_read": i, "out": 3},
            )
            for i, (d, model) in enumerate(((-1, "deepseek-flash"), (0, "unknown"), (1, "deepseek-flash")))
        ]
        self.log.write_text("".join(json.dumps(event) + "\n" for event in events))
        self.collect(since_day="2026-01-01")
        with closing(ledger.open_ledger_db(self.db)) as con:
            before = [ledger.query_summary(con, granularity=g) for g in ("hour", "day")]
            self.assertGreater(before[0]["totals"]["cost_usd"], 0)
            self.assertEqual(before[0]["totals"]["unpriced_calls"], 1)
            con.execute("""CREATE TRIGGER fail_delete BEFORE DELETE ON usage_events
                BEGIN SELECT RAISE(ABORT, 'archive fault'); END""")
            with self.assertRaisesRegex(sqlite3.IntegrityError, "archive fault"):
                ledger.archive_usage_events(con, now=now)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM usage_events_archive").fetchone()[0], 0)
            con.execute("DROP TRIGGER fail_delete")
            self.assertEqual(ledger.archive_usage_events(con, now=now), 1)
            self.assertEqual(ledger.archive_usage_events(con, now=now), 0)
            self.assertEqual(con.execute("SELECT event_key FROM usage_events_archive").fetchone()[0], "direct_ds:0")
            self.assertEqual(con.execute("SELECT COUNT(*) FROM usage_events").fetchone()[0], 2)
            self.assertEqual([ledger.query_summary(con, granularity=g) for g in ("hour", "day")], before)
            for view in ("daily_summary", "hourly_summary"):
                self.assertEqual(con.execute(f"SELECT SUM(calls) FROM {view}").fetchone()[0], 3)
        result = self.collect(since_day="2025-01-01")  # replay all archived and live keys
        self.assertEqual((result["inserted_events"], result["total_ledger_events"]), (0, 3))

    def test_read_only_cli_and_migration_of_populated_legacy_ledger(self):
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            self.assertEqual(ledger.main(["--db", str(self.db), "status"]), 0)
            self.assertEqual(ledger.main(["--db", str(self.db), "summary"]), 1)
        self.assertFalse(self.db.exists())
        self.db.touch()
        with redirect_stderr(StringIO()):
            self.assertFalse(ledger.ledger_status_snapshot(self.db)["available"])
            self.assertEqual(ledger.main(["--db", str(self.db), "summary"]), 1)
        self.assertEqual(self.db.stat().st_size, 0)
        self.log.write_bytes(self.record(1))
        self.collect()
        with closing(sqlite3.connect(self.db)) as con:
            for g, view in (("day", "daily_summary"), ("hour", "hourly_summary")):
                con.execute(f"DROP VIEW {view}")
                con.execute(f"DROP TRIGGER roll_up_{g}")
                con.execute(f"DROP TABLE usage_rollup_{g}")
        real_connect = sqlite3.connect

        def reader(database, **options):
            self.assertTrue(database.endswith("?mode=ro"))
            self.assertTrue(options["uri"])
            con = real_connect(database, **options)
            with self.assertRaisesRegex(sqlite3.OperationalError, "readonly"):
                con.execute("CREATE TABLE write_probe (x)")
            return con

        with patch.object(ledger.sqlite3, "connect", side_effect=reader), redirect_stdout(StringIO()) as out:
            self.assertEqual(ledger.main(["--db", str(self.db), "summary", "--json"]), 0)
            self.assertEqual(json.loads(out.getvalue())["totals"]["calls"], 1)
            self.assertEqual(ledger.ledger_status_snapshot(self.db)["overall_since_default"]["calls"], 1)
        self.assertEqual(self.collect()["total_ledger_events"], 1)
        with closing(ledger.open_ledger_db(self.db)) as con:
            self.assertEqual(ledger.query_summary(con)["totals"]["calls"], 1)

    def test_magpie_page_limit_and_cutoff(self):
        fresh = {"t": "2026-12-05T00:00:00Z"}
        old = {"t": "2020-01-01T00:00:00Z"}
        for rows, truncated in (([fresh], True), ([old], False), ([], False)):
            response = BytesIO(json.dumps({"rows": rows}).encode())
            status = {}
            with patch.object(ledger.magpie_cursor.urllib.request, "build_opener") as opener:
                opener.return_value.open.return_value = response
                ledger.fetch_magpie_usage_rows(
                    since_dt=datetime(2026, 1, 1, tzinfo=timezone.utc), page_size=1, max_pages=1, pagination=status
                )
            self.assertEqual(status, dict(truncated=truncated, reason="page_limit" if truncated else None, pages=1))

    def test_magpie_advertised_pagination_and_cli_warning(self):
        row = {"t": "2026-12-05T00:00:00Z"}
        pages = [BytesIO(json.dumps({"rows": [row], "total": 2}).encode()) for _ in range(2)]
        info = {}
        with patch.object(ledger.magpie_cursor.urllib.request, "build_opener") as opener:
            opener.return_value.open.side_effect = pages
            self.assertEqual(ledger.fetch_magpie_usage_rows(page_size=10, max_pages=2, pagination=info), [row, row])
        self.assertEqual(info, {"pages": 2, "reason": None, "truncated": False})

        def incomplete(**options):
            options["pagination"].update(truncated=True, pages=60, reason="page_limit")
            return []

        with patch.object(ledger, "fetch_magpie_usage_rows", side_effect=incomplete):
            result = self.collect(magpie_rows=None)
        self.assertTrue(result["magpie_pagination"]["truncated"])
        with (
            patch.object(ledger, "collect_all", return_value=result),
            redirect_stdout(StringIO()),
            redirect_stderr(StringIO()) as err,
        ):
            self.assertEqual(ledger.main(["--db", str(self.db), "collect"]), 0)
        self.assertIn("page_limit", err.getvalue())

    def test_reverse_10000_edge_chain_with_cycle(self):
        class CountLookups(defaultdict):
            lookups = 0

            def get(self, key, default):
                self.lookups += 1
                return super().get(key, default)

        children = CountLookups(list)
        for i in reversed(range(10000)):
            children[str(i)].append(str(i + 1))
        children["10000"].extend(("0", "10000"))
        children["unrelated"].append("excluded")
        agy = {"0": "pika_chat"}
        roles = agy.copy()
        owners = {"0": "root"}
        ledger._expand_subagents(children, agy, roles, owners)
        self.assertEqual((len(agy), len(owners), children.lookups), (10001, 10001, 10001))
        self.assertEqual(owners["10000"], "root")
        self.assertEqual(roles, agy)


if __name__ == "__main__":
    unittest.main()
