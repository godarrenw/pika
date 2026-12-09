import importlib
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

TOOLS = Path(__file__).resolve().parent
if str(TOOLS) not in sys.path:
    sys.path.insert(0, str(TOOLS))

import event_watcher as nerve  # noqa: E402
import health_watchdog as watchdog  # noqa: E402
import remote_node_debounce as debounce  # noqa: E402


class RemoteNodeDebounceTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.enterContext(patch.multiple(debounce, REMOTE_NODE_DEBOUNCE_STREAK=4, REMOTE_NODE_DEBOUNCE_SECONDS=600.0))
        self.enterContext(patch.multiple(watchdog, REMOTE_NODE_DEBOUNCE_STREAK=4, REMOTE_NODE_DEBOUNCE_SECONDS=600.0))

    def tearDown(self):
        self._tmp.cleanup()

    def _run_health(self, state, result, now, heal=False, repair_runs=None):
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": result}):
            return nerve._health(state, now, heal, repair_runs=repair_runs)

    def _repair_fixture(self, dispatched_at, signatures=("unreachable:alpha",)):
        repair = {
            "state": "dispatched",
            "proposed_at": dispatched_at,
            "dispatched_at": dispatched_at,
            "operation_id": "op-remote",
            "session_id": "repair-session-1",
            "signatures": list(signatures),
            "recovered_after": False,
            "escalated": False,
            "count": 1,
        }
        runs = {
            "remote_nodes": {
                "operation_id": "op-remote",
                "session_id": "repair-session-1",
                "status": "dispatched",
                "dispatched_at": dispatched_at,
            }
        }
        cursor = {
            "checked_at": dispatched_at,
            "healed_check": True,
            "issues": {},
            "ok_checks": [],
            "repairs": {"remote_nodes": repair},
        }
        return cursor, runs

    def test_alert_state_debounces_remote_nodes_until_streak_and_duration(self):
        healthy = watchdog.Result("ok", "healthy")
        for signature in ("unreachable:alpha", "unknown:beta", "probe:remote_nodes:URLError"):
            with self.subTest(signature=signature):
                state = watchdog.AlertState(self.root / f"remote_{signature.replace(':', '_')}.sqlite")
                failed = watchdog.problem("failed", signature, signature)
                with self.assertLogs("health_watchdog", level="INFO") as captured:
                    for ts in (1000, 1120, 1240):
                        self.assertEqual(state.update({"remote_nodes": failed}, now=ts, emit=True), [])
                self.assertTrue(any("remote_nodes transient blip suppressed" in msg for msg in captured.output))
                self.assertEqual(state.update({"remote_nodes": healthy}, now=1360, emit=True), [])
                for ts in (2000, 2200, 2400, 2500):
                    self.assertEqual(state.update({"remote_nodes": failed}, now=ts, emit=True), [])
                (alert,) = state.update({"remote_nodes": failed}, now=2600, emit=True)
                self.assertEqual((alert["kind"], alert["signature"]), ("failure", signature))

    def test_health_remote_nodes_debounce_flap_recovery_and_escalation(self):
        healthy = watchdog.Result("ok", "healthy")
        for signature, key in (
            ("unreachable:alpha", "node:alpha"),
            ("probe:remote_nodes:URLError", "probe:remote_nodes:URLError"),
        ):
            for heal in (False, True):
                with self.subTest(signature=signature, heal=heal):
                    failed = watchdog.problem("failed", signature, signature)
                    state = None
                    for idx in range(3):
                        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                            state, items = nerve._health(state, 1000 + idx * nerve.HEALTH_INTERVAL, heal)
                        self.assertEqual(items, [])
                        self.assertEqual(state["issues"]["remote_nodes"][key]["streak"], idx + 1)
                    with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": healthy}):
                        state, items = nerve._health(state, 1000 + 3 * nerve.HEALTH_INTERVAL, heal)
                    self.assertEqual(items, [])
                    self.assertEqual(state["issues"]["remote_nodes"][key]["streak"], 0)
                    self.assertIsNone(state["issues"]["remote_nodes"][key]["first_seen"])
                    base = 3000
                    for idx in range(3):
                        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                            state, items = nerve._health(state, base + idx * nerve.HEALTH_INTERVAL, heal)
                        self.assertEqual(items, [])
                    with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                        state, items = nerve._health(state, base + 3 * nerve.HEALTH_INTERVAL, heal)
                    self.assertEqual([i["kind"] for i in items], ["health_auto_repair" if heal else "health_failure"])
                    expected_sig = f"remote_nodes:{signature}"
                    self.assertEqual(
                        items[0]["signatures" if heal else "signature"], [expected_sig] if heal else expected_sig
                    )

    def test_same_type_probe_errors_stay_separate_and_normalize_runs_once(self):
        p1 = watchdog.Issue("probe:orca bot list:TimeoutExpired", "bot timeout")
        p2 = watchdog.Issue("probe:orca worktree ps:TimeoutExpired", "wt timeout")
        both = watchdog.Result("failed", "probes", [p1, p2])
        only_p1 = watchdog.problem("failed", p1.signature, p1.message)
        only_p2 = watchdog.problem("failed", p2.signature, p2.message)

        state_db = watchdog.AlertState(self.root / "probes.sqlite")
        self.assertEqual(state_db.update({"remote_nodes": both}, now=1000, emit=True), [])
        for ts in (1200, 1400):
            self.assertEqual(state_db.update({"remote_nodes": only_p1}, now=ts, emit=True), [])
        (alert,) = state_db.update({"remote_nodes": only_p1}, now=1600, emit=True)
        self.assertEqual(alert["signature"], p1.signature)
        recs = state_db.update({"remote_nodes": only_p2}, now=1800, emit=True)
        self.assertEqual([(a["kind"], a["signature"]) for a in recs], [("recovery", p1.signature)])

        with patch.object(debounce, "normalize_health_records", wraps=debounce.normalize_health_records) as norm:
            state, items = self._run_health(None, both, 1000)
            norm.assert_called_once()
        self.assertEqual(items, [])
        self.assertEqual(state["issues"]["remote_nodes"][p1.signature]["streak"], 1)
        self.assertEqual(state["issues"]["remote_nodes"][p2.signature]["streak"], 1)
        for ts in (1300, 1600):
            state, items = self._run_health(state, only_p1, ts)
            self.assertEqual(items, [])
        self.assertEqual(state["issues"]["remote_nodes"][p2.signature]["streak"], 0)
        state, items = self._run_health(state, only_p1, 1900)
        self.assertEqual([i["signature"] for i in items], [f"remote_nodes:{p1.signature}"])

    def test_subprobe_success_clears_while_whole_check_probe_preserves(self):
        p_bot = watchdog.problem("failed", "probe:orca bot list:TimeoutExpired", "bot timeout")
        p_wt = watchdog.problem("failed", "probe:orca worktree ps:TimeoutExpired", "wt timeout")
        p_whole = watchdog.problem("failed", "probe:remote_nodes:URLError", "whole error")

        # Sub-probe success clears missing p_bot in both AlertState and _health.
        state_db = watchdog.AlertState(self.root / "subprobe_clear.sqlite")
        for ts in (1000, 1300, 1600):
            self.assertEqual(state_db.update({"remote_nodes": p_bot}, now=ts, emit=True), [])
        self.assertEqual(state_db.update({"remote_nodes": p_wt}, now=1900, emit=True), [])
        self.assertEqual(state_db.update({"remote_nodes": p_bot}, now=2200, emit=True), [])

        state = None
        for ts, res in ((1000, p_bot), (1300, p_bot), (1600, p_bot), (1900, p_wt)):
            state, items = self._run_health(state, res, ts)
            self.assertEqual(items, [])
        self.assertEqual(state["issues"]["remote_nodes"][p_bot.issues[0].signature]["streak"], 0)

        # Whole-check unavailability preserves p_bot and pauses confirmed duration.
        gap_db = watchdog.AlertState(self.root / "whole_gap.sqlite")
        for ts in (1000, 1120, 1240):
            self.assertEqual(gap_db.update({"remote_nodes": p_bot}, now=ts, emit=True), [])
        self.assertEqual(gap_db.update({"remote_nodes": p_whole}, now=1360, emit=True), [])
        self.assertEqual(gap_db.update({"remote_nodes": p_bot}, now=1900, emit=True), [])
        self.assertEqual(gap_db.update({"remote_nodes": p_bot}, now=2100, emit=True), [])
        (alert,) = gap_db.update({"remote_nodes": p_bot}, now=2300, emit=True)
        self.assertEqual(alert["signature"], p_bot.issues[0].signature)

        h_state = None
        for ts, res in ((1000, p_bot), (1300, p_whole), (1600, p_bot), (1900, p_whole), (2200, p_bot), (2500, p_bot)):
            h_state, items = self._run_health(h_state, res, ts)
            self.assertEqual(items, [])
        self.assertEqual(h_state["issues"]["remote_nodes"][p_bot.issues[0].signature]["confirmed_seconds"], 300.0)
        h_state, items = self._run_health(h_state, p_bot, 2800)
        self.assertEqual([i["kind"] for i in items], ["health_failure"])

    def test_alternating_unknown_and_unreachable_accumulate_by_node_and_reset_on_recovery(self):
        unr = watchdog.problem("failed", "unreachable:alpha", "alpha unreachable")
        unk = watchdog.problem("failed", "unknown:Alpha", "alpha unknown")
        healthy = watchdog.Result("ok", "healthy", details={"nodes": {"alpha": "reachable"}})

        state_db = watchdog.AlertState(self.root / "alt.sqlite")
        for idx, res in enumerate((unr, unr, unk)):
            self.assertEqual(state_db.update({"remote_nodes": res}, now=1000 + idx * 200, emit=True), [])
        (alert,) = state_db.update({"remote_nodes": unk}, now=1600, emit=True)
        self.assertEqual((alert["kind"], alert["signature"]), ("failure", "unknown:Alpha"))
        self.assertEqual(state_db.update({"remote_nodes": unr}, now=1800, emit=True), [])
        (rec,) = state_db.update({"remote_nodes": healthy}, now=2000, emit=True)
        self.assertEqual((rec["kind"], rec["signature"]), ("recovery", "node:alpha"))
        self.assertEqual(state_db.update({"remote_nodes": unr}, now=2200, emit=True), [])

        step = nerve.HEALTH_INTERVAL
        for heal in (False, True):
            with self.subTest(heal=heal):
                state = None
                for idx, res in enumerate((unr, unr, unk)):
                    state, items = self._run_health(state, res, 1000 + idx * step, heal)
                    self.assertEqual(items, [])
                    self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], idx + 1)
                state, items = self._run_health(state, unk, 1000 + 3 * step, heal)
                self.assertEqual([i["kind"] for i in items], ["health_auto_repair" if heal else "health_failure"])
                state, items = self._run_health(state, unr, 1000 + 4 * step, heal)
                self.assertEqual(items, [])
                state, items = self._run_health(state, healthy, 1000 + 5 * step, heal)
                self.assertEqual([i["kind"] for i in items], [] if heal else ["health_recovery"])
                self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 0)

    def test_legacy_per_signature_state_migrates_and_acks_recovery_safely(self):
        unk = watchdog.problem("failed", "unknown:alpha", "alpha unknown")
        healthy = watchdog.Result("ok", "healthy", details={"nodes": {"alpha": "reachable"}})
        db_path = self.root / "legacy.sqlite"
        with watchdog._state_db(db_path) as db, db:
            watchdog._alert_schema(db)
            db.execute(
                "INSERT INTO failures (check_name, signature, last_sent, first_seen, streak) "
                "VALUES ('remote_nodes', 'unreachable:alpha', NULL, 1000, 2)"
            )
            db.execute("INSERT INTO observations VALUES ('remote_nodes', 1200)")
        state_db = watchdog.AlertState(db_path)
        self.assertEqual(state_db.update({"remote_nodes": unk}, now=1400, emit=True), [])
        (alert,) = state_db.update({"remote_nodes": unk}, now=2000, emit=True)
        self.assertEqual((alert["kind"], alert["signature"]), ("failure", "unknown:alpha"))

        # Legacy cursor migration in _health.
        legacy_cursor = {
            "checked_at": 1200,
            "healed_check": False,
            "issues": {
                "remote_nodes": {
                    "unreachable:alpha": {
                        "generation": 1,
                        "last_sent": None,
                        "active": True,
                        "announced": False,
                        "streak": 2,
                        "first_seen": 1000,
                    }
                }
            },
            "ok_checks": [],
            "repairs": {},
        }
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": unk}):
            cursor, items = nerve._health(legacy_cursor, 1500, False)
        self.assertEqual(items, [])
        self.assertEqual(cursor["issues"]["remote_nodes"]["node:alpha"]["streak"], 3)
        self.assertNotIn("unreachable:alpha", cursor["issues"]["remote_nodes"])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": unk}):
            cursor, items = nerve._health(cursor, 2100, False)
        self.assertEqual([i["kind"] for i in items], ["health_failure"])

        # Preview + ack_alerts on legacy announced failure, legacy pending recovery, and stale-observation guard.
        for kind_name in ("legacy_failure", "legacy_recovery", "stale_guard"):
            with self.subTest(kind_name=kind_name):
                ack_db = self.root / f"ack_{kind_name}.sqlite"
                with watchdog._state_db(ack_db) as db, db:
                    watchdog._alert_schema(db)
                    db.execute("INSERT INTO observations VALUES ('remote_nodes', 1000)")
                    if kind_name == "legacy_recovery":
                        db.execute("INSERT INTO recoveries VALUES ('remote_nodes', 'unreachable:alpha', 1200)")
                    else:
                        db.execute(
                            "INSERT INTO failures (check_name, signature, last_sent, first_seen, streak) "
                            "VALUES ('remote_nodes', 'unreachable:alpha', 1000, 500, 4)"
                        )
                (rec,) = watchdog.format_alert({"remote_nodes": healthy}, ack_db, commit=False, now=1500)
                if kind_name == "stale_guard":
                    with watchdog._state_db(ack_db) as db, db:
                        db.execute("INSERT OR REPLACE INTO observations VALUES ('remote_nodes', 1600)")
                    self.assertEqual(watchdog.ack_alerts(ack_db, [rec["ack_signature"]], now=1601), 0)
                else:
                    self.assertEqual(watchdog.ack_alerts(ack_db, [rec["ack_signature"]], now=1501), 1)
                    self.assertEqual(
                        watchdog.format_alert({"remote_nodes": healthy}, ack_db, commit=False, now=1600), []
                    )

    def test_confirmed_reachable_node_resets_despite_unrelated_probe_error(self):
        fail_both = watchdog.Result(
            "failed",
            "partial",
            [watchdog.Issue("unreachable:alpha", "alpha down"), watchdog.Issue("unreachable:beta", "beta down")],
            {"nodes": {"alpha": "unreachable", "beta": "unreachable"}},
        )
        probe_alpha_ok = watchdog.Result(
            "failed",
            "probe error",
            [watchdog.Issue("probe:orca bot list:TimeoutExpired", "timeout")],
            {"nodes": {"Alpha": "reachable"}},
        )
        fail_alpha = watchdog.problem("failed", "unreachable:alpha", "alpha down")

        state_db = watchdog.AlertState(self.root / "probe_reset.sqlite")
        for ts in (1000, 1300, 1600):
            self.assertEqual(state_db.update({"remote_nodes": fail_both}, now=ts, emit=True), [])
        self.assertEqual(state_db.update({"remote_nodes": probe_alpha_ok}, now=1900, emit=True), [])
        (beta_alert,) = state_db.update({"remote_nodes": fail_both}, now=2200, emit=True)
        self.assertEqual((beta_alert["kind"], beta_alert["signature"]), ("failure", "unreachable:beta"))

        ann_db = watchdog.AlertState(self.root / "probe_rec.sqlite")
        for ts in (1000, 1300, 1600, 1900):
            alerts = ann_db.update({"remote_nodes": fail_alpha}, now=ts, emit=True)
        self.assertEqual([a["kind"] for a in alerts], ["failure"])
        rec_alerts = ann_db.update({"remote_nodes": probe_alpha_ok}, now=2200, emit=True)
        self.assertEqual([(a["kind"], a["signature"]) for a in rec_alerts], [("recovery", "node:alpha")])

        state = None
        for ts in (1000, 1300, 1600):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail_both}):
                state, items = nerve._health(state, ts, False)
            self.assertEqual(items, [])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": probe_alpha_ok}):
            state, items = nerve._health(state, 1900, False)
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 0)
        self.assertEqual(state["issues"]["remote_nodes"]["node:beta"]["streak"], 3)
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail_alpha}):
            state, items = nerve._health(state, 2200, False)
        self.assertEqual(items, [])
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 1)

        ann_state = None
        for ts in (1000, 1300, 1600, 1900):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail_alpha}):
                ann_state, items = nerve._health(ann_state, ts, False)
        self.assertEqual([i["kind"] for i in items], ["health_failure"])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": probe_alpha_ok}):
            ann_state, items = nerve._health(ann_state, 2200, False)
        self.assertEqual([i["kind"] for i in items], ["health_recovery"])

    def test_recurring_verified_repair_handoff_scoped_to_covered_nodes(self):
        fail_alpha = watchdog.problem("failed", "unreachable:alpha", "alpha unreachable")
        unk_alpha = watchdog.problem("failed", "unknown:Alpha", "alpha unknown")
        fail_beta = watchdog.problem("failed", "unreachable:beta", "beta unreachable")
        ok = watchdog.Result("ok", "healthy", details={"nodes": {"alpha": "reachable", "beta": "reachable"}})
        t0 = 1_796_500_000.0

        def run_sequence(cursor, runs, sequence):
            last_items = []
            for offset, res in sequence:
                with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": res}):
                    cursor, last_items = nerve._health(cursor, t0 + offset, True, repair_runs=runs)
                if offset != sequence[-1][0]:
                    self.assertEqual(last_items, [])
            return cursor, last_items

        # Covered alpha recurring as unknown:Alpha past 1h cooldown escalates to repair_recurred.
        cursor, runs = self._repair_fixture(t0)
        cursor, _ = run_sequence(cursor, runs, [(300, ok), (3000, unk_alpha), (3300, unk_alpha), (3600, unk_alpha)])
        _, items = run_sequence(cursor, runs, [(3900, unk_alpha)])
        self.assertEqual(
            [(i["kind"], i.get("escalation_source")) for i in items], [("health_failure", "repair_recurred")]
        )

        # Unrecovered alpha starting inside cooldown and confirmed past cooldown -> repair_failed.
        cursor_u, runs_u = self._repair_fixture(t0)
        cursor_u, _ = run_sequence(cursor_u, runs_u, [(3000, fail_alpha), (3300, fail_alpha), (3600, fail_alpha)])
        _, items_u = run_sequence(cursor_u, runs_u, [(3900, fail_alpha)])
        self.assertEqual(
            [(i["kind"], i.get("escalation_source")) for i in items_u], [("health_failure", "repair_failed")]
        )

        # Unrelated beta failing at +50m and confirming at +65m gets new_repair (never alpha's repair_recurred).
        cursor_b, runs_b = self._repair_fixture(t0)
        cursor_b, _ = run_sequence(
            cursor_b, runs_b, [(300, ok), (3000, fail_beta), (3300, fail_beta), (3600, fail_beta)]
        )
        _, items_b = run_sequence(cursor_b, runs_b, [(3900, fail_beta)])
        self.assertEqual([i["kind"] for i in items_b], ["health_auto_repair"])

        # Unrelated beta confirming inside alpha's cooldown waits silently, then starts new_repair after cooldown.
        cursor_c, runs_c = self._repair_fixture(t0)
        cursor_c, items_mid = run_sequence(
            cursor_c, runs_c, [(300, ok), (600, fail_beta), (900, fail_beta), (1200, fail_beta), (1500, fail_beta)]
        )
        self.assertEqual(items_mid, [])
        _, items_c = run_sequence(cursor_c, runs_c, [(3900, fail_beta)])
        self.assertEqual([i["kind"] for i in items_c], ["health_auto_repair"])

        # Short flap of alpha in cooldown resets, and brand-new alpha outage after cooldown gets new_repair.
        cursor_d, runs_d = self._repair_fixture(t0)
        cursor_d, _ = run_sequence(
            cursor_d,
            runs_d,
            [
                (300, ok),
                (1200, fail_alpha),
                (1500, fail_alpha),
                (1800, ok),
                (3900, fail_alpha),
                (4200, fail_alpha),
                (4500, fail_alpha),
            ],
        )
        _, items_d = run_sequence(cursor_d, runs_d, [(4800, fail_alpha)])
        self.assertEqual([i["kind"] for i in items_d], ["health_auto_repair"])

    def test_inconclusive_probe_pauses_confirmed_outage_duration(self):
        fail = watchdog.problem("failed", "unreachable:alpha", "alpha down")
        inconclusive = watchdog.Result(
            "failed", "probe error", [watchdog.Issue("probe:orca bot list:TimeoutExpired", "timeout")], {"nodes": {}}
        )
        state_db = watchdog.AlertState(self.root / "gap.sqlite")
        for ts in (1000, 1120, 1240):
            self.assertEqual(state_db.update({"remote_nodes": fail}, now=ts, emit=True), [])
        for ts, res in ((1360, inconclusive), (1900, fail), (2100, fail)):
            self.assertEqual(state_db.update({"remote_nodes": res}, now=ts, emit=True), [])
        (alert,) = state_db.update({"remote_nodes": fail}, now=2300, emit=True)
        self.assertEqual((alert["kind"], alert["signature"]), ("failure", "unreachable:alpha"))

        state = None
        for ts, res in (
            (1000, fail),
            (1300, inconclusive),
            (1600, fail),
            (1900, inconclusive),
            (2200, fail),
            (2500, fail),
        ):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": res}):
                state, items = nerve._health(state, ts, False)
            self.assertEqual(items, [])
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["confirmed_seconds"], 300.0)
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
            state, items = nerve._health(state, 2800, False)
        self.assertEqual([i["kind"] for i in items], ["health_failure"])

    def test_info_diagnostics_omit_node_and_environment_names(self):
        for signature, category, secret in (
            ("unreachable:secret-prod-node", "unreachable", "secret-prod-node"),
            ("unknown:secret-env-node", "unknown", "secret-env-node"),
            ("probe:orca environment list:URLError", "probe:URLError", "orca environment list"),
        ):
            with self.subTest(signature=signature):
                state_db = watchdog.AlertState(self.root / f"diag_{category.replace(':', '_')}.sqlite")
                failed = watchdog.problem("failed", signature, "redacted failure")
                with self.assertLogs("health_watchdog", level="INFO") as captured:
                    state_db.update({"remote_nodes": failed}, now=1000, emit=True)
                self.assertTrue(any(category in line for line in captured.output))
                self.assertFalse(any(secret in line for line in captured.output))
                record = json.loads((self.root / "watchdog.log").read_text(encoding="utf-8").splitlines()[-1])
                self.assertEqual(
                    (record["event"], record["level"], record["summary"]["error_type"], record["summary"]["count"]),
                    ("remote_nodes_debounced", "INFO", category, 1),
                )
                self.assertNotIn(secret, json.dumps(record))

                with (
                    patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}),
                    patch.object(nerve, "_diagnostic") as diag,
                ):
                    nerve._health(None, 1000, False)
                args, kwargs = diag.call_args
                self.assertEqual(args[0], "health.remote_nodes_debounced")
                self.assertIn(category, args[1])
                self.assertIn("streak=1/", args[1])
                self.assertNotIn(secret, args[1])
                self.assertEqual(
                    (kwargs["error_type"], kwargs["count"], kwargs["level"], kwargs["outcome"]),
                    (category, 1, "INFO", "debounced"),
                )


class RemoteNodeDebounceEnvTests(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_env_vars_override_debounce_defaults(self):
        fail = watchdog.problem("failed", "unreachable:alpha", "alpha down")
        try:
            with patch.dict(
                os.environ, {"PIKA_REMOTE_NODE_DEBOUNCE_STREAK": "1", "PIKA_REMOTE_NODE_DEBOUNCE_SECONDS": "0"}
            ):
                importlib.reload(debounce)
                state_db = watchdog.AlertState(self.root / "env_fast.sqlite")
                (alert,) = state_db.update({"remote_nodes": fail}, now=1000, emit=True)
                self.assertEqual((alert["kind"], alert["signature"]), ("failure", "unreachable:alpha"))
                with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
                    _, items = nerve._health(None, 1000, False)
                self.assertEqual([i["kind"] for i in items], ["health_failure"])

            with patch.dict(
                os.environ, {"PIKA_REMOTE_NODE_DEBOUNCE_STREAK": "2", "PIKA_REMOTE_NODE_DEBOUNCE_SECONDS": "120"}
            ):
                importlib.reload(debounce)
                custom_db = watchdog.AlertState(self.root / "env_custom.sqlite")
                self.assertEqual(custom_db.update({"remote_nodes": fail}, now=1000, emit=True), [])
                self.assertEqual(custom_db.update({"remote_nodes": fail}, now=1060, emit=True), [])
                (alert2,) = custom_db.update({"remote_nodes": fail}, now=1120, emit=True)
                self.assertEqual((alert2["kind"], alert2["signature"]), ("failure", "unreachable:alpha"))
        finally:
            importlib.reload(debounce)


if __name__ == "__main__":
    unittest.main()
