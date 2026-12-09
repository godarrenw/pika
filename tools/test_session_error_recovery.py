from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from . import session_error_recovery as recovery
else:
    import session_error_recovery as recovery


NOW = 1_796_540_000
SESSION = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
OTHER = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
LOCATION = "⚠ FAILED_PRECONDITION (code 400): User location is not supported for the API use."
NETWORK = "⚠ There was a network issue connecting to the server, please try again."
PLAN_MODEL = "⚠ failed to construct executor: plan model not specified; you must specify a valid model"


def _message(role, text, **extra):
    return {"kind": "message", "role": role, "blocks": [{"type": "text", "text": text}], **extra}


def _page(*answers, session=SESSION, user="接着处理刚才的任务", now=NOW, **extra):
    items = []
    for offset, answer in enumerate(answers):
        user_id = f"user-{offset}"
        turn_item = f"turn-item-{offset}"
        turn = {
            "kind": "turn",
            "turnId": f"turn-{offset}",
            "userItemId": user_id,
            "state": "completed",
            "outcome": "success",
            "completedAt": (now - (len(answers) - offset - 1) * 60) * 1000,
        }
        items.extend(
            [
                {"itemId": user_id, "body": _message("user", user)},
                {"itemId": turn_item, "body": turn},
                {"turnScope": {"turnItemId": turn_item}, "body": _message("assistant", answer)},
            ]
        )
    return {
        "page": {
            "sessionId": session,
            "latestTurn": {"itemId": turn_item, "turn": turn},
            "items": items,
            "working": False,
            "queuedMessages": [],
            **extra,
        }
    }


class SessionErrorRecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.state = root / "nerve_state.sqlite"
        self.bridge_path = root / "bridge.sqlite"
        with closing(sqlite3.connect(self.state)) as db:
            recovery.schema(db)
        with closing(sqlite3.connect(self.bridge_path)) as db:
            db.executescript("""
                CREATE TABLE inbox(ticket TEXT PRIMARY KEY, state TEXT);
                CREATE TABLE work(ticket TEXT PRIMARY KEY, owner_chat TEXT);
                CREATE TABLE routes(ticket TEXT PRIMARY KEY, marker TEXT);
                CREATE TABLE rooms(marker TEXT PRIMARY KEY, session TEXT);
                CREATE TABLE upstream_recoveries(ticket TEXT PRIMARY KEY, fallback_session TEXT);
            """)
        self.rows = [{"id": SESSION, "home": False, "closed": False, "lastActivityAt": NOW * 1000}]
        self.inventory = self._mock(
            recovery.command_center, "_orca_json", return_value={"bot": "pika", "chats": self.rows}
        )
        self.history = self._mock(recovery.orca_runtime, "call")
        self.send = self._mock(recovery.windows, "send_recovery", side_effect=self._send)
        self.delivery = self._mock(recovery.approval_cards.net_resilience, "run_with_dual_path")
        self.delivery.return_value.stdout = json.dumps({"ok": True, "data": {"message_id": "om_location"}})
        self.sent = []

    def _mock(self, module, name, **kwargs):
        patcher = patch.object(module, name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def _send(self, session, text, key, *, timeout, before_send):
        if not before_send():
            raise recovery.windows.RecoverySendCancelled
        self.sent.append((session, text, key))

    def _scan(self, offset=0):
        with closing(sqlite3.connect(self.state)) as db:
            return recovery.scan(db, self.bridge_path, now=NOW + offset)

    def _record(self, session=SESSION, turn="turn-0"):
        with closing(sqlite3.connect(self.state)) as db:
            return db.execute(
                """SELECT error_kind, status, attempts FROM session_error_recoveries
                WHERE session_id=? AND turn_id=?""",
                (session, turn),
            ).fetchone()

    def test_both_banners_wait_fifteen_seconds_and_retry_once_per_turn(self):
        self.history.return_value = _page(LOCATION.replace(" User", "\n User"))
        self.assertEqual(self._scan()["retried"], 0)
        self.assertEqual(self._record(), ("location_400", "pending", 0))
        self.assertEqual(self._scan(14)["retried"], 0)
        self.assertEqual(self._scan(15)["retried"], 1)
        self.assertEqual(self._record(), ("location_400", "retried", 1))
        self.assertEqual(self._scan(60)["retried"], 0)
        self.history.return_value = _page(LOCATION, NETWORK)
        self.assertEqual(self._scan(61)["retried"], 0)
        self.assertEqual(self._scan(76)["retried"], 1)
        self.assertEqual(self._scan(120)["retried"], 0)
        self.assertEqual(self._record(turn="turn-1"), ("network_error", "retried", 1))
        self.assertEqual([entry[:2] for entry in self.sent], [(SESSION, recovery.RETRY_TEXT)] * 2)
        self.assertNotEqual(self.sent[0][2], self.sent[1][2])
        self.delivery.assert_not_called()

    def test_active_feishu_owner_route_and_recovery_fallback_are_excluded(self):
        with closing(sqlite3.connect(self.bridge_path)) as db, db:
            db.execute("INSERT INTO inbox VALUES ('live', 'claimed')")
            db.execute("INSERT INTO work VALUES ('live', ?)", (SESSION,))
            db.execute("INSERT INTO routes VALUES ('live', 'route')")
            db.execute("INSERT INTO rooms VALUES ('route', ?)", (OTHER,))
            db.execute("INSERT INTO upstream_recoveries VALUES ('live', ?)", ("c" * 36,))
        self.assertEqual(recovery._managed_sessions(self.bridge_path), {SESSION, OTHER, "c" * 36})
        self.assertEqual(self._scan()["checked"], 0)
        self.history.assert_not_called()
        with closing(sqlite3.connect(self.bridge_path)) as db, db:
            db.execute("UPDATE inbox SET state='done'")
        self.history.return_value = _page(NETWORK)
        self._scan()
        self.assertEqual(self._scan(60)["retried"], 1)
        self.assertEqual(self._record(), ("network_error", "retried", 1))

    def test_retry_rechecks_latest_turn_and_mail_ownership_before_sending(self):
        self.history.return_value = _page(NETWORK)
        self._scan()
        self.history.side_effect = [_page(NETWORK), _page(NETWORK, "已处理")]
        self._scan(60)
        self.assertEqual(self.sent, [])
        self.assertEqual(self._record(), ("network_error", "pending", 0))

        def new_ticket(_method, _params, *, timeout):
            with closing(sqlite3.connect(self.bridge_path)) as db, db:
                db.execute("INSERT OR IGNORE INTO inbox VALUES ('new', 'claimed')")
                db.execute("INSERT OR IGNORE INTO work VALUES ('new', ?)", (SESSION,))
            return _page(NETWORK)

        self.history.side_effect = new_ticket
        self.assertEqual(self._scan(120)["retried"], 0)
        self.assertEqual(self.sent, [])
        self.assertEqual(self._record(), ("network_error", "pending", 0))

    def test_location_circuit_stops_retries_and_alerts_at_most_once_per_two_hours(self):
        self.history.return_value = _page(LOCATION)
        self._scan()
        self._scan(15)
        self.history.return_value = _page(LOCATION, LOCATION, now=NOW + 60)
        self.assertEqual(self._scan(60)["alerts"], 1)
        self.assertEqual(self._record(turn="turn-1"), ("location_400", "suppressed", 0))
        self.assertEqual(self._scan(120)["alerts"], 0)
        self.send.assert_called_once()
        command = self.delivery.call_args.args[0]
        self.assertIn(recovery.approval_cards.OWNER_CHAT_ID, command)
        self.assertIn("--as", command)
        self.assertIn("bot", command)
        key = command[command.index("--idempotency-key") + 1]

        self.rows[0].update(id=OTHER, lastActivityAt=(NOW + 120) * 1000)
        self.history.return_value = _page(LOCATION, LOCATION, session=OTHER, now=NOW + 120)
        self.assertEqual(self._scan(121)["alerts"], 0)
        self.assertEqual(self._record(OTHER, "turn-1"), ("location_400", "suppressed", 0))
        self.rows[0]["lastActivityAt"] = (NOW + 7260) * 1000
        self.history.return_value = _page(LOCATION, LOCATION, LOCATION, session=OTHER, now=NOW + 7260)
        self.assertEqual(self._scan(7260)["alerts"], 1)
        self.assertEqual(self._record(OTHER, "turn-2"), ("location_400", "suppressed", 0))
        new_command = self.delivery.call_args.args[0]
        self.assertNotEqual(new_command[new_command.index("--idempotency-key") + 1], key)
        self.assertEqual(self.delivery.call_count, 2)
        self.send.assert_called_once()

    def test_location_circuit_requires_consecutive_turns_within_thirty_minutes(self):
        self.history.return_value = _page(LOCATION, NETWORK, LOCATION)
        self._scan()
        self.assertEqual(self._record(turn="turn-2"), ("location_400", "pending", 0))
        self.history.return_value = _page(LOCATION, LOCATION)
        self.history.return_value["page"]["items"][1]["body"]["completedAt"] = (NOW - 1801) * 1000
        self._scan()
        self.assertEqual(self._record(turn="turn-1"), ("location_400", "pending", 0))
        self.delivery.assert_not_called()

    def test_busy_queued_quoted_and_partial_messages_do_not_trigger(self):
        mixed = _page(NETWORK)
        mixed["page"]["items"].insert(
            -1,
            {
                "turnScope": {"turnItemId": "turn-item-0"},
                "body": _message("assistant", "先核对现有记录"),
            },
        )
        incomplete = _page(NETWORK)
        incomplete["page"]["items"].pop(0)
        for page in (
            _page(LOCATION[2:]),
            _page(LOCATION, working=True),
            _page(NETWORK, queuedMessages=["new"]),
            _page(LOCATION, user="请复述 " + LOCATION),
            _page(NETWORK, actionablePromptIds=["prompt"]),
            mixed,
            incomplete,
        ):
            with self.subTest(page=page):
                self.history.return_value = page
                self._scan()
                self._scan(60)
                self.assertIsNone(self._record())
        self.send.assert_not_called()
        self.delivery.assert_not_called()

    def test_inventory_excludes_home_closed_foreign_and_stale_chats(self):
        row = self.rows[0]
        self.rows.extend(
            [
                dict(row, id=OTHER, home=True),
                dict(row, id=OTHER, closed=True),
                dict(row, id=OTHER, bot="different"),
                dict(row, id=OTHER, lastActivityAt=(NOW - 7201) * 1000),
            ]
        )
        self.history.return_value = _page("已处理")
        self.assertEqual(self._scan()["checked"], 1)
        self.assertEqual(self.history.call_args.args[1]["sessionId"], SESSION)
        self.send.assert_not_called()

    def test_unknown_delivery_outcome_is_not_retried_after_reopening_state(self):
        def uncertain(session, text, key, **kwargs):
            self._send(session, text, key, **kwargs)
            raise recovery.windows.RecoverySendUncertain

        self.history.return_value = _page(NETWORK)
        self.send.side_effect = uncertain
        self._scan()
        self.assertEqual(self._scan(60)["errors"], ["RecoverySendUncertain"])
        self.assertEqual(self._record(), ("network_error", "send_unconfirmed", 1))
        self._scan(120)
        self.send.assert_called_once()

    def _status_page(
        self, *status_entries, session=SESSION, scoped=True, outcome="failure", user="接着处理刚才的任务", now=NOW
    ):
        items = []
        for offset, text in enumerate(status_entries):
            user_id = f"user-{offset}"
            turn_item = f"turn-item-{offset}"
            turn = {
                "kind": "turn",
                "turnId": f"turn-{offset}",
                "userItemId": user_id,
                "state": "completed",
                "outcome": outcome,
                "completedAt": (now - (len(status_entries) - offset - 1) * 60) * 1000,
            }
            items.extend([{"itemId": user_id, "body": _message("user", user)}, {"itemId": turn_item, "body": turn}])
            status_item = {"body": {"kind": "status", "tone": "error", "text": text}}
            if scoped:
                status_item["turnScope"] = {"turnItemId": turn_item}
            items.append(status_item)
        return {
            "page": {
                "sessionId": session,
                "latestTurn": {"itemId": turn_item, "turn": turn},
                "items": items,
                "working": False,
                "queuedMessages": [],
            }
        }

    def test_status_error_items_detected_with_and_without_turn_scope(self):
        cases = (
            ("network_scoped", NETWORK, True, "network_error"),
            ("network_unscoped", NETWORK, False, "network_error"),
            ("plan_model_scoped", PLAN_MODEL, True, "plan_model_not_specified"),
            ("plan_model_unscoped", PLAN_MODEL, False, "plan_model_not_specified"),
            ("location_scoped", LOCATION, True, "location_400"),
            ("location_unscoped", LOCATION, False, "location_400"),
        )
        for idx, (label, text, scoped, expected_kind) in enumerate(cases):
            with self.subTest(case=label):
                turn_id = f"turn-{idx}"
                page = self._status_page(*(["已处理"] * idx), text, scoped=scoped)
                if idx:
                    # Keep prior turns clean so only the latest turn has a status error.
                    page["page"]["items"] = [
                        item
                        if (item.get("body") or {}).get("kind") != "status"
                        or idx == len(cases) - 1
                        or item is page["page"]["items"][-1]
                        else {"turnScope": item.get("turnScope"), "body": _message("assistant", "已处理")}
                        for item in page["page"]["items"]
                    ]
                    for item in page["page"]["items"][:-1]:
                        if (item.get("body") or {}).get("kind") == "turn":
                            item["body"]["outcome"] = "success"
                self.history.return_value = page
                offset = idx * 100
                self.rows[0]["lastActivityAt"] = (NOW + offset) * 1000
                self.assertEqual(self._scan(offset)["retried"], 0)
                self.assertEqual(self._scan(offset + 15)["retried"], 1)
                self.assertEqual(self._record(turn=turn_id), (expected_kind, "retried", 1))

    def test_consecutive_location_status_errors_trip_circuit_breaker(self):
        self.history.return_value = self._status_page(LOCATION, scoped=False)
        self._scan()
        self._scan(15)
        self.history.return_value = self._status_page(LOCATION, LOCATION, scoped=False, now=NOW + 60)
        self.assertEqual(self._scan(60)["alerts"], 1)
        self.assertEqual(self._record(turn="turn-1"), ("location_400", "suppressed", 0))
        self.send.assert_called_once()

    def test_older_unscoped_and_non_recoverable_status_errors_do_not_trigger(self):
        # Older turn has an unscoped status error, latest turn completed cleanly without status error.
        older_page = self._status_page(PLAN_MODEL, scoped=False)
        older_page["page"]["items"].extend(
            [
                {"itemId": "user-1", "body": _message("user", "继续")},
                {
                    "itemId": "turn-item-1",
                    "body": {"kind": "turn", "turnId": "turn-1", "userItemId": "user-1", "outcome": "failure"},
                },
            ]
        )
        older_page["page"]["latestTurn"] = {
            "itemId": "turn-item-1",
            "turn": older_page["page"]["items"][-1]["body"],
        }
        for page in (older_page, self._status_page("⚠ failed to construct executor", scoped=False)):
            with self.subTest(turn=page["page"]["latestTurn"]["turn"]["turnId"]):
                self.history.return_value = page
                self._scan()
                self._scan(60)
        self.assertEqual(self.sent, [])

    def test_surge_switch_on_retry_shares_cooldown_and_degrades_gracefully(self):
        import io
        import json as _json

        key_file = self.bridge_path.parent / "surge.key"
        key_file.write_text("test-surge-key\n", encoding="utf-8")
        os.chmod(key_file, 0o600)
        surge_env = {
            "PIKA_SURGE_API_URL": "http://127.0.0.1:6171",
            "PIKA_SURGE_API_KEY_FILE": str(key_file),
            "PIKA_SURGE_AI_GROUP": "AI-Proxy",
            "PIKA_SURGE_FALLBACK_NODES": "Node-A,Node-B",
            "PIKA_SURGE_SWITCH_COOLDOWN_SECONDS": "180",
        }
        calls = []

        class FakeOpener:
            def __init__(self, *, fail=False):
                self.fail = fail

            def open(self, req, timeout=None):
                calls.append((req.get_method(), req.full_url, timeout))
                if self.fail:
                    raise TimeoutError("surge unreachable")
                body = {"policy": "Node-A"} if req.get_method() == "GET" else {}
                resp = io.BytesIO(_json.dumps(body).encode("utf-8"))
                resp.status = 200
                resp.headers = {}
                return resp

        self.history.return_value = self._status_page(PLAN_MODEL, scoped=False)
        self._scan()
        with (
            patch.dict(os.environ, surge_env),
            patch.object(recovery.surge_switch, "_build_direct_opener", return_value=FakeOpener()),
        ):
            report = self._scan(15)
        self.assertEqual(report["retried"], 1)
        self.assertEqual(report["surge_switches"], 1)
        self.assertEqual(len(calls), 2)
        state = _json.loads((self.bridge_path.parent / recovery.surge_switch.STATE_FILENAME).read_text())
        self.assertEqual(state["AI-Proxy"]["last_to"], "Node-B")

        # Cooldown persists across sessions in the shared state_dir (zero HTTP calls within 180s).
        self.rows[0].update(id=OTHER, lastActivityAt=(NOW + 30) * 1000)
        self.history.return_value = self._status_page(NETWORK, scoped=True, session=OTHER, now=NOW + 30)
        self._scan(30)
        with (
            patch.dict(os.environ, surge_env),
            patch.object(recovery.surge_switch, "_build_direct_opener", return_value=FakeOpener()),
        ):
            report_cooldown = self._scan(45)
        self.assertEqual(report_cooldown["retried"], 1)
        self.assertEqual(report_cooldown["surge_switches"], 0)
        self.assertEqual(len(calls), 2)

        # Surge timeout after cooldown expires degrades cleanly without blocking retry.
        self.rows[0].update(id=SESSION, lastActivityAt=(NOW + 200) * 1000)
        self.history.return_value = self._status_page(
            PLAN_MODEL, PLAN_MODEL, scoped=False, session=SESSION, now=NOW + 200
        )
        self._scan(200)
        with (
            patch.dict(os.environ, surge_env),
            patch.object(recovery.surge_switch, "_build_direct_opener", return_value=FakeOpener(fail=True)),
        ):
            report_err = self._scan(215)
        self.assertEqual(report_err["retried"], 1)
        self.assertEqual(report_err["surge_switches"], 0)

        # Cancelled before_send (session recovered right before send) must not call Surge.
        self.rows[0].update(id=OTHER, lastActivityAt=(NOW + 400) * 1000)
        self.history.return_value = self._status_page(NETWORK, NETWORK, scoped=False, session=OTHER, now=NOW + 400)
        self._scan(400)
        self.history.side_effect = [
            self._status_page(NETWORK, NETWORK, scoped=False, session=OTHER, now=NOW + 400),
            _page("已处理", session=OTHER),
        ]
        with (
            patch.dict(os.environ, surge_env),
            patch.object(recovery.surge_switch, "maybe_switch_node") as mocked_switch,
        ):
            cancelled_report = self._scan(415)
        self.assertEqual(cancelled_report["retried"], 0)
        self.assertEqual(cancelled_report["surge_switches"], 0)
        mocked_switch.assert_not_called()

    def test_recheck_exception_rolls_back_claim_while_post_send_keeps_send_unconfirmed(self):
        # Subcase 1: _still_eligible() raises after claim+Surge -> rollback to pending/0, NEVER send_unconfirmed.
        self.history.side_effect = [
            _page(NETWORK),
            _page(NETWORK),
            _page(NETWORK),
            TimeoutError("history rpc timeout"),
        ]
        switched = recovery.surge_switch.SurgeSwitchResult(status="switched", reason="network_error", switched=True)
        self._scan()
        with patch.object(recovery.surge_switch, "maybe_switch_node", return_value=switched):
            recheck_err = self._scan(15)
        self.assertEqual((recheck_err["retried"], recheck_err["surge_switches"]), (0, 1))
        self.assertEqual(recheck_err["errors"], ["TimeoutError"])
        self.assertEqual(self.sent, [])
        self.assertEqual(self._record(), ("network_error", "pending", 0))

        self.history.side_effect = None
        self.history.return_value = _page(NETWORK)
        recovered = self._scan(30)
        self.assertEqual((recovered["retried"], recovered["errors"]), (1, []))
        self.assertEqual(self._record(), ("network_error", "retried", 1))

        # Subcase 2: Exception during/after actual send preserves send_unconfirmed.
        self.rows[0].update(id=OTHER, lastActivityAt=(NOW + 45) * 1000)
        self.history.return_value = _page(NETWORK, session=OTHER, now=NOW + 45)
        self._scan(45)

        def fail_after_send(_session, _text, _key, *, timeout, before_send):
            self.assertTrue(before_send())
            raise recovery.windows.RecoverySendUncertain("no receipt")

        self.send.side_effect = fail_after_send
        unconfirmed = self._scan(60)
        self.assertEqual((unconfirmed["retried"], unconfirmed["errors"]), (0, ["RecoverySendUncertain"]))
        self.assertEqual(self._record(OTHER, "turn-0"), ("network_error", "send_unconfirmed", 1))
