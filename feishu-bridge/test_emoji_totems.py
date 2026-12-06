import contextlib
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from emoji_totems import EXTENDED_TOTEMS, PRIMARY_TOTEMS, RETENTION_SECONDS, TOTEMS, TotemStore


class TotemTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "test.sqlite"
        self.store = TotemStore(self.path)

    def test_concurrent_topics_remain_distinct_and_reopen(self):
        with ThreadPoolExecutor(max_workers=6) as pool:
            assigned = list(pool.map(self.store.assign, ("alpha", "beta", "gamma", "alpha", "gamma", "beta")))
        self.assertEqual(len(set(assigned)), 3)
        self.assertEqual(assigned[:3], [assigned[3], assigned[5], assigned[4]])
        self.assertEqual(TotemStore(self.path).resolve(assigned[0]), "alpha")
        self.assertFalse(set(TOTEMS).intersection(("Typing", "OK", "CrossMark", "No")))

    def test_collect_move_remove_and_release_retention(self):
        now = 1_800_000_000.0
        with patch("emoji_totems.time.time", side_effect=lambda: now):
            first = self.store.assign("first")
            self.store.assign("second")
            self.assertTrue(self.store.collect("first", "oc_g", "om_item", "素材"))
            self.assertTrue(self.store.collect("second", "oc_g", "om_item", "修订稿"))
            with self.store.connection() as db:
                self.assertEqual(
                    db.execute("SELECT topic,content FROM totem_sources").fetchall(), [("second", "修订稿")]
                )
                self.assertEqual(db.execute("PRAGMA journal_mode").fetchone(), ("wal",))
            self.store.remove("om_item")
            self.store.release("first")
            # Within 2 hours: resolve/include_released/collect still work; default emoji() returns None.
            self.assertIsNone(self.store.emoji("first"))
            self.assertEqual(self.store.emoji("first", include_released=True), first)
            self.assertEqual(self.store.resolve(first), "first")
            entry = self.store.resolve_entry(first)
            self.assertEqual(entry["topic"], "first")
            self.assertFalse(entry["active"])
            self.assertTrue(self.store.collect("first", "oc_g", "om_item", "2小时内补充"))

            # After 2 hours (7200s): expired totem is purged and no longer resolves or collects.
            now += RETENTION_SECONDS + 1
            self.assertIsNone(self.store.resolve(first))
            self.assertIsNone(self.store.emoji("first", include_released=True))
            self.assertFalse(self.store.collect("first", "oc_g", "om_late", "已过期"))

    def test_released_markers_avoided_within_retention_and_recycled_after_two_hours_same_day(self):
        now = 1_800_000_000.0
        with patch("emoji_totems.time.time", side_effect=lambda: now):
            with ThreadPoolExecutor(8) as pool:
                markers = list(pool.map(self.store.assign, map(str, range(len(PRIMARY_TOTEMS)))))
            self.assertEqual(set(markers), set(PRIMARY_TOTEMS))
            self.store.release("0")
            # 1 hour later (< 2h): released marker[0] is still retained, so new topic avoids it and overflows to extended pool.
            now += 3600
            overflow = self.store.assign("new_within_2h")
            self.assertIn(overflow, EXTENDED_TOTEMS)
            self.assertNotEqual(overflow, markers[0])
            # 2h+ after release (same day): markers[0] is purged and immediately recycled into primary pool.
            now += 3601
            recycled = self.store.assign("new_after_2h")
            self.assertEqual(recycled, markers[0])
            self.assertEqual(self.store.resolve(markers[1]), "1")

    def test_primary_pool_overflows_to_extended_and_exhausts_at_total_capacity(self):
        first_picks = set()
        for idx in range(20):
            with tempfile.TemporaryDirectory() as tmp:
                picked = TotemStore(Path(tmp) / "t.sqlite").assign("topic")
                self.assertIn(picked, PRIMARY_TOTEMS)
                first_picks.add(picked)
        self.assertGreater(len(first_picks), 1)

        primary_assigned = [self.store.assign(f"p{i}") for i in range(len(PRIMARY_TOTEMS))]
        self.assertEqual(set(primary_assigned), set(PRIMARY_TOTEMS))
        extended_assigned = [self.store.assign(f"e{i}") for i in range(len(EXTENDED_TOTEMS))]
        self.assertEqual(set(extended_assigned), set(EXTENDED_TOTEMS))
        all_assigned = primary_assigned + extended_assigned
        self.assertEqual(len(set(all_assigned)), len(TOTEMS))
        for i, expected in enumerate(all_assigned):
            key = f"p{i}" if i < len(PRIMARY_TOTEMS) else f"e{i - len(PRIMARY_TOTEMS)}"
            self.assertEqual(self.store.assign(key), expected)
        self.assertIsNone(self.store.assign("overflow"))

    def test_released_topic_stays_resolvable_and_reactivates_within_retention(self):
        now = 1_800_000_000.0
        with patch("emoji_totems.time.time", side_effect=lambda: now):
            first = self.store.assign("dm-window-1")
            self.store.release("dm-window-1")
            self.assertEqual(self.store.resolve(first), "dm-window-1")
            self.assertFalse(self.store.resolve_entry(first)["active"])
            other = self.store.assign("dm-window-2")
            self.assertNotEqual(other, first)
            reused = self.store.assign("dm-window-1")
            self.assertEqual(reused, first)
            self.assertTrue(self.store.resolve_entry(first)["active"])
            self.store.release("dm-window-1")
            self.assertEqual(self.store.reactivate("dm-window-1"), first)
            self.assertTrue(self.store.resolve_entry(first)["active"])

    def test_pool_invariants_schema_migration_and_stale_totem_reassignment(self):
        self.assertEqual(
            set(PRIMARY_TOTEMS),
            {
                "StatusEnjoyLife",
                "GeneralTravellingCar",
                "StatusBus",
                "StatusInFlight",
                "GeneralSun",
                "GeneralMoonRest",
                "GeneralWorkFromHome",
                "GeneralBusinessTrip",
            },
        )
        self.assertGreaterEqual(len(EXTENDED_TOTEMS), 20)
        self.assertFalse(set(PRIMARY_TOTEMS) & set(EXTENDED_TOTEMS))
        self.assertFalse(set(TOTEMS) & {"Typing", "OK", "CrossMark", "No", "Pin", "OnIt", "ThumbsDown"})

        legacy_path = Path(self.path.parent) / "legacy.sqlite"
        with contextlib.closing(sqlite3.connect(legacy_path)) as db, db:
            db.execute("CREATE TABLE totems(topic TEXT PRIMARY KEY, emoji TEXT UNIQUE, day TEXT NOT NULL)")
            db.execute("INSERT INTO totems VALUES (?,?,?)", ("legacy", "Pin", "2026-12-05"))
            db.execute("INSERT INTO totems VALUES (?,?,?)", ("valid", "GeneralSun", "2026-12-05"))
        migrated = TotemStore(legacy_path)
        with migrated.connection() as db:
            cols = {row[1] for row in db.execute("PRAGMA table_info(totems)")}
            self.assertIn("released_at", cols)
        self.assertEqual(migrated.emoji("valid"), "GeneralSun")
        reassigned = migrated.assign("legacy")
        self.assertIn(reassigned, PRIMARY_TOTEMS)
        self.assertNotEqual(reassigned, "Pin")
        self.assertEqual(migrated.emoji("legacy"), reassigned)

    def test_split_task_exclusion_and_recycling(self):
        self.assertEqual(self.store.sources(None), [])
        now = 1_800_000_000.0
        with patch("emoji_totems.time.time", side_effect=lambda: now):
            first = self.store.assign("topic")
            second = self.store.assign("topic#t:222222", avoid_history=True, exclude_emojis=(first,))
            self.assertNotEqual(first, second)
            self.store.bind_ticket("ticket_222", "topic#t:222222")
            self.store.bind_ticket("ticket_222_new", "topic#t:222222")
            self.assertEqual(self.store.ticket_for_topic("topic#t:222222"), "ticket_222_new")
            self.assertEqual(self.store.last_emoji_for_prefix("topic"), second)
            self.store.collect("topic", "oc_g", "om_1", "基础素材")
            self.store.collect("topic#t:222222", "oc_g", "om_2", "分任务素材")
            self.assertEqual([s["content"] for s in self.store.sources("topic")], ["基础素材"])
            self.assertEqual([s["content"] for s in self.store.sources("topic#t:222222")], ["分任务素材"])
            for idx in range(6):
                self.store.assign(f"fill_{idx}")
            self.store.release("fill_0")
            # Within 2h retention fill_0 is still protected; overflow moves into extended pool.
            third = self.store.assign("topic#t:333333", avoid_history=True, exclude_emojis=(first, second))
            self.assertIn(third, EXTENDED_TOTEMS)
            self.assertNotIn(third, (first, second))
            # After 2h fill_0's primary totem can be recycled.
            now += RETENTION_SECONDS + 1
            fourth = self.store.assign("topic#t:444444", avoid_history=True, exclude_emojis=(first, second))
            self.assertIn(fourth, PRIMARY_TOTEMS)
            self.assertNotIn(fourth, (first, second))
