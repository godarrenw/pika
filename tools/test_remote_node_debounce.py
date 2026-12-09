import json
import sys
from pathlib import Path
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

    def tearDown(self):
        self._tmp.cleanup()

    def test_alert_state_debounces_remote_nodes_until_streak_and_duration(self):
        healthy = watchdog.Result("ok", "healthy")
        for signature in ("unreachable:alpha", "unknown:beta", "probe:remote_nodes:URLError"):
            with self.subTest(signature=signature):
                state = watchdog.AlertState(self.root / f"remote_{signature.replace(':', '_')}.sqlite")
                failed = watchdog.problem("failed", signature, signature)
                # Transient 1-3 checks within debounce window are suppressed and logged at INFO.
                with self.assertLogs("health_watchdog", level="INFO") as captured:
                    self.assertEqual(state.update({"remote_nodes": failed}, now=1000, emit=True), [])
                    self.assertEqual(state.update({"remote_nodes": failed}, now=1120, emit=True), [])
                    self.assertEqual(state.update({"remote_nodes": failed}, now=1240, emit=True), [])
                self.assertTrue(any("remote_nodes transient blip suppressed" in msg for msg in captured.output))
                # Recovery resets streak and first_seen cleanly without emitting a recovery alert.
                self.assertEqual(state.update({"remote_nodes": healthy}, now=1360, emit=True), [])
                # Sustained outage meeting both streak >= 4 and elapsed >= 600s emits failure alert.
                self.assertEqual(state.update({"remote_nodes": failed}, now=2000, emit=True), [])
                self.assertEqual(state.update({"remote_nodes": failed}, now=2200, emit=True), [])
                self.assertEqual(state.update({"remote_nodes": failed}, now=2400, emit=True), [])
                # 4th check at 2500s: elapsed=500s < 600s -> still suppressed.
                self.assertEqual(state.update({"remote_nodes": failed}, now=2500, emit=True), [])
                # 5th check at 2600s: streak=5 >= 4 and elapsed=600s >= 600s -> escalates.
                (alert,) = state.update({"remote_nodes": failed}, now=2600, emit=True)
                self.assertEqual((alert["kind"], alert["signature"]), ("failure", signature))

    def test_health_remote_nodes_debounce_flap_recovery_and_escalation(self):
        healthy = watchdog.Result("ok", "healthy")
        for signature in ("unreachable:alpha", "probe:remote_nodes:URLError"):
            key = debounce.state_key("remote_nodes", signature)
            for heal in (False, True):
                with self.subTest(signature=signature, heal=heal):
                    failed = watchdog.problem("failed", signature, signature)
                    state = None
                    # 1-3 checks (0s, 300s, 600s) are suppressed even at 600s because streak < 4.
                    for idx in range(3):
                        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                            state, items = nerve._health(state, 1000 + idx * nerve.HEALTH_INTERVAL, heal)
                        self.assertEqual(items, [])
                        self.assertEqual(state["issues"]["remote_nodes"][key]["streak"], idx + 1)
                    # Recovery resets streak and first_seen without emitting health_recovery.
                    with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": healthy}):
                        state, items = nerve._health(state, 1000 + 3 * nerve.HEALTH_INTERVAL, heal)
                    self.assertEqual(items, [])
                    self.assertEqual(state["issues"]["remote_nodes"][key]["streak"], 0)
                    self.assertIsNone(state["issues"]["remote_nodes"][key]["first_seen"])
                    # Sustained outage reaching streak >= 4 and elapsed >= 600s escalates.
                    base = 3000
                    for idx in range(3):
                        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                            state, items = nerve._health(state, base + idx * nerve.HEALTH_INTERVAL, heal)
                        self.assertEqual(items, [])
                    with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                        state, items = nerve._health(state, base + 3 * nerve.HEALTH_INTERVAL, heal)
                    self.assertEqual(
                        [item["kind"] for item in items],
                        ["health_auto_repair" if heal else "health_failure"],
                    )
                    self.assertEqual(items[0]["check_name"], "remote_nodes")
                    expected_sig = f"remote_nodes:{signature}"
                    if heal:
                        self.assertEqual(items[0]["signatures"], [expected_sig])
                    else:
                        self.assertEqual(items[0]["signature"], expected_sig)

    def test_alternating_unknown_and_unreachable_accumulate_by_node_and_reset_on_recovery(self):
        unr = watchdog.problem("failed", "unreachable:alpha", "alpha unreachable")
        unk = watchdog.problem("failed", "unknown:Alpha", "alpha unknown")
        healthy = watchdog.Result("ok", "healthy", details={"nodes": {"alpha": "reachable"}})

        # AlertState path: alternating 2x unreachable + 2x unknown escalates at 4th check.
        state_db = watchdog.AlertState(self.root / "alt.sqlite")
        for idx, res in enumerate((unr, unr, unk)):
            self.assertEqual(state_db.update({"remote_nodes": res}, now=1000 + idx * 200, emit=True), [])
        (alert,) = state_db.update({"remote_nodes": unk}, now=1600, emit=True)
        self.assertEqual((alert["kind"], alert["signature"]), ("failure", "unknown:Alpha"))
        # Switching back to unreachable while still unrecovered emits neither recovery nor duplicate alert.
        self.assertEqual(state_db.update({"remote_nodes": unr}, now=1800, emit=True), [])
        # Actual recovery emits one recovery alert and clears state.
        (rec,) = state_db.update({"remote_nodes": healthy}, now=2000, emit=True)
        self.assertEqual((rec["kind"], rec["signature"]), ("recovery", "node:alpha"))
        self.assertEqual(state_db.update({"remote_nodes": unr}, now=2200, emit=True), [])

        # event_watcher._health path (both heal=False and heal=True).
        step = nerve.HEALTH_INTERVAL
        for heal in (False, True):
            with self.subTest(heal=heal):
                state = None
                for idx, res in enumerate((unr, unr, unk)):
                    with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": res}):
                        state, items = nerve._health(state, 1000 + idx * step, heal)
                    self.assertEqual(items, [])
                    self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], idx + 1)
                with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": unk}):
                    state, items = nerve._health(state, 1000 + 3 * step, heal)
                self.assertEqual([i["kind"] for i in items], ["health_auto_repair" if heal else "health_failure"])
                with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": unr}):
                    state, items = nerve._health(state, 1000 + 4 * step, heal)
                self.assertEqual(items, [])
                with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": healthy}):
                    state, items = nerve._health(state, 1000 + 5 * step, heal)
                if heal:
                    self.assertEqual(items, [])
                else:
                    self.assertEqual([i["kind"] for i in items], ["health_recovery"])
                self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 0)

    def test_legacy_per_signature_state_migrates_to_canonical_node_key(self):
        unk = watchdog.problem("failed", "unknown:alpha", "alpha unknown")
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

    def test_confirmed_reachable_node_resets_despite_unrelated_probe_error(self):
        fail_both = watchdog.Result(
            "failed",
            "partial",
            [
                watchdog.Issue("unreachable:alpha", "alpha down"),
                watchdog.Issue("unreachable:beta", "beta down"),
            ],
            {"nodes": {"alpha": "unreachable", "beta": "unreachable"}},
        )
        probe_alpha_ok = watchdog.Result(
            "failed",
            "probe error",
            [watchdog.Issue("probe:orca bot list:TimeoutExpired", "timeout")],
            {"nodes": {"Alpha": "reachable"}},
        )
        fail_alpha = watchdog.problem("failed", "unreachable:alpha", "alpha down")

        # AlertState: unannounced alpha resets on confirmed-reachable while beta stays preserved.
        state_db = watchdog.AlertState(self.root / "probe_reset.sqlite")
        for ts in (1000, 1300, 1600):
            self.assertEqual(state_db.update({"remote_nodes": fail_both}, now=ts, emit=True), [])
        self.assertEqual(state_db.update({"remote_nodes": probe_alpha_ok}, now=1900, emit=True), [])
        (beta_alert,) = state_db.update({"remote_nodes": fail_both}, now=2200, emit=True)
        self.assertEqual((beta_alert["kind"], beta_alert["signature"]), ("failure", "unreachable:beta"))

        # AlertState: announced alpha emits recovery immediately when confirmed reachable despite probe error.
        ann_db = watchdog.AlertState(self.root / "probe_rec.sqlite")
        for ts in (1000, 1300, 1600, 1900):
            alerts = ann_db.update({"remote_nodes": fail_alpha}, now=ts, emit=True)
        self.assertEqual([a["kind"] for a in alerts], ["failure"])
        rec_alerts = ann_db.update({"remote_nodes": probe_alpha_ok}, now=2200, emit=True)
        self.assertEqual([(a["kind"], a["signature"]) for a in rec_alerts], [("recovery", "node:alpha")])

        # event_watcher._health: alpha resets (and emits health_recovery if announced) while beta stays open.
        state = None
        for ts in (1000, 1300, 1600):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail_both}):
                state, items = nerve._health(state, ts, False)
            self.assertEqual(items, [])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": probe_alpha_ok}):
            state, items = nerve._health(state, 1900, False)
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 0)
        self.assertIsNone(state["issues"]["remote_nodes"]["node:alpha"]["first_seen"])
        self.assertEqual(state["issues"]["remote_nodes"]["node:beta"]["streak"], 3)
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail_alpha}):
            state, items = nerve._health(state, 2200, False)
        self.assertEqual(items, [])
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 1)

        # Announced recovery in _health despite probe error on another check component.
        ann_state = None
        for ts in (1000, 1300, 1600, 1900):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail_alpha}):
                ann_state, items = nerve._health(ann_state, ts, False)
        self.assertEqual([i["kind"] for i in items], ["health_failure"])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": probe_alpha_ok}):
            ann_state, items = nerve._health(ann_state, 2200, False)
        self.assertEqual([i["kind"] for i in items], ["health_recovery"])

    def test_recurring_verified_repair_escalates_to_owner_past_cooldown(self):
        fail = watchdog.problem("failed", "unreachable:alpha", "alpha unreachable")
        ok = watchdog.Result("ok", "healthy", details={"nodes": {"alpha": "reachable"}})
        t0 = 1_796_500_000.0

        def _make_verified_repair(dispatched_at):
            repair = {
                "state": "dispatched",
                "proposed_at": dispatched_at,
                "dispatched_at": dispatched_at,
                "operation_id": "op-remote",
                "session_id": "repair-session-1",
                "signatures": ["unreachable:alpha"],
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
            return repair, runs

        # Recurrence starting at +50m (3000s) and confirmed at +65m (3900s > 3600s cooldown) -> repair_recurred.
        repair, runs = _make_verified_repair(t0)
        cursor = {
            "checked_at": t0,
            "healed_check": True,
            "issues": {},
            "ok_checks": [],
            "repairs": {"remote_nodes": repair},
        }
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": ok}):
            cursor, items = nerve._health(cursor, t0 + 300, True, repair_runs=runs)
        self.assertEqual(items, [])
        for offset in (3000, 3300, 3600):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
                cursor, items = nerve._health(cursor, t0 + offset, True, repair_runs=runs)
            self.assertEqual(items, [])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
            cursor, items = nerve._health(cursor, t0 + 3900, True, repair_runs=runs)
        self.assertEqual(
            [(i["kind"], i.get("escalation_source")) for i in items], [("health_failure", "repair_recurred")]
        )

        # Unrecovered failure starting inside cooldown and confirmed after cooldown -> repair_failed.
        repair_u, runs_u = _make_verified_repair(t0)
        cursor_u = {
            "checked_at": t0,
            "healed_check": True,
            "issues": {},
            "ok_checks": [],
            "repairs": {"remote_nodes": repair_u},
        }
        for offset in (3000, 3300, 3600):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
                cursor_u, items_u = nerve._health(cursor_u, t0 + offset, True, repair_runs=runs_u)
            self.assertEqual(items_u, [])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
            cursor_u, items_u = nerve._health(cursor_u, t0 + 3900, True, repair_runs=runs_u)
        self.assertEqual(
            [(i["kind"], i.get("escalation_source")) for i in items_u], [("health_failure", "repair_failed")]
        )

        # Short transient flap inside cooldown does not escalate, and a brand-new outage after cooldown starts new repair.
        repair2, runs2 = _make_verified_repair(t0)
        cursor2 = {
            "checked_at": t0,
            "healed_check": True,
            "issues": {},
            "ok_checks": [],
            "repairs": {"remote_nodes": repair2},
        }
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": ok}):
            cursor2, _ = nerve._health(cursor2, t0 + 300, True, repair_runs=runs2)
        for offset, res in ((1200, fail), (1500, fail), (1800, ok)):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": res}):
                cursor2, items2 = nerve._health(cursor2, t0 + offset, True, repair_runs=runs2)
            self.assertEqual(items2, [])
        for offset in (3900, 4200, 4500):
            with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
                cursor2, items2 = nerve._health(cursor2, t0 + offset, True, repair_runs=runs2)
            self.assertEqual(items2, [])
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
            cursor2, items2 = nerve._health(cursor2, t0 + 4800, True, repair_runs=runs2)
        self.assertEqual([i["kind"] for i in items2], ["health_auto_repair"])

    def test_inconclusive_probe_pauses_confirmed_outage_duration(self):
        fail = watchdog.problem("failed", "unreachable:alpha", "alpha down")
        inconclusive = watchdog.Result(
            "failed",
            "probe error",
            [watchdog.Issue("probe:orca bot list:TimeoutExpired", "timeout")],
            {"nodes": {}},
        )

        state_db = watchdog.AlertState(self.root / "gap.sqlite")
        for ts in (1000, 1120, 1240):
            self.assertEqual(state_db.update({"remote_nodes": fail}, now=ts, emit=True), [])
        self.assertEqual(state_db.update({"remote_nodes": inconclusive}, now=1360, emit=True), [])
        # Wall-clock elapsed is 900s >= 600s and streak is 4, but confirmed duration is only 240s.
        self.assertEqual(state_db.update({"remote_nodes": fail}, now=1900, emit=True), [])
        self.assertEqual(state_db.update({"remote_nodes": fail}, now=2100, emit=True), [])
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
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["streak"], 4)
        self.assertEqual(state["issues"]["remote_nodes"]["node:alpha"]["confirmed_seconds"], 300.0)
        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": fail}):
            state, items = nerve._health(state, 2800, False)
        self.assertEqual([i["kind"] for i in items], ["health_failure"])

    def test_info_diagnostics_omit_node_and_environment_names(self):
        cases = [
            ("unreachable:secret-prod-node", "unreachable", "secret-prod-node"),
            ("unknown:secret-env-node", "unknown", "secret-env-node"),
            ("probe:orca environment list:URLError", "probe:URLError", "orca environment list"),
        ]
        for signature, expected_category, secret_fragment in cases:
            with self.subTest(signature=signature):
                db_path = self.root / f"diag_{expected_category.replace(':', '_')}.sqlite"
                state_db = watchdog.AlertState(db_path)
                failed = watchdog.problem("failed", signature, "redacted failure")
                with self.assertLogs("health_watchdog", level="INFO") as captured:
                    state_db.update({"remote_nodes": failed}, now=1000, emit=True)
                self.assertTrue(any(expected_category in line for line in captured.output))
                self.assertFalse(any(secret_fragment in line for line in captured.output))
                log_lines = (self.root / "watchdog.log").read_text(encoding="utf-8").splitlines()
                record = json.loads(log_lines[-1])
                self.assertEqual(record["event"], "remote_nodes_debounced")
                self.assertEqual(record["level"], "INFO")
                self.assertEqual(record["summary"]["error_type"], expected_category)
                self.assertEqual(record["summary"]["count"], 1)
                self.assertNotIn(secret_fragment, json.dumps(record))

                with (
                    patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}),
                    patch.object(nerve, "_diagnostic") as diag,
                ):
                    nerve._health(None, 1000, False)
                diag.assert_called_once()
                args, kwargs = diag.call_args
                self.assertEqual(args[0], "health.remote_nodes_debounced")
                self.assertIn(expected_category, args[1])
                self.assertIn("streak=1/", args[1])
                self.assertNotIn(secret_fragment, args[1])
                self.assertEqual(kwargs["error_type"], expected_category)
                self.assertEqual(kwargs["count"], 1)
                self.assertEqual(kwargs["level"], "INFO")
                self.assertEqual(kwargs["outcome"], "debounced")


if __name__ == "__main__":
    unittest.main()
