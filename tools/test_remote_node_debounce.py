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
            for heal in (False, True):
                with self.subTest(signature=signature, heal=heal):
                    failed = watchdog.problem("failed", signature, signature)
                    state = None
                    # 1-3 checks (0s, 300s, 600s) are suppressed even at 600s because streak < 4.
                    for idx in range(3):
                        with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": failed}):
                            state, items = nerve._health(state, 1000 + idx * nerve.HEALTH_INTERVAL, heal)
                        self.assertEqual(items, [])
                        self.assertEqual(state["issues"]["remote_nodes"][signature]["streak"], idx + 1)
                    # Recovery resets streak and first_seen without emitting health_recovery.
                    with patch.object(watchdog, "inspect_all", return_value={"remote_nodes": healthy}):
                        state, items = nerve._health(state, 1000 + 3 * nerve.HEALTH_INTERVAL, heal)
                    self.assertEqual(items, [])
                    self.assertEqual(state["issues"]["remote_nodes"][signature]["streak"], 0)
                    self.assertIsNone(state["issues"]["remote_nodes"][signature]["first_seen"])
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


if __name__ == "__main__":
    unittest.main()
