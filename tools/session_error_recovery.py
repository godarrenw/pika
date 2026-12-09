"""Resume idle Pika chats after an exact Antigravity error banner."""

from contextlib import closing
import hashlib
from pathlib import Path
import sys
import time

if __package__:
    from . import approval_cards, command_center, orca_reaper, patrol_engine
    from .sqlite_utils import local_reader
else:
    import approval_cards
    import command_center
    import orca_reaper
    import patrol_engine
    from sqlite_utils import local_reader

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "feishu-bridge"), str(ROOT)]
try:
    import orca_runtime
    import surge_switch
    import upstream_errors
    import windows
finally:
    del sys.path[:2]

SCAN_INTERVAL = 60
ACTIVE_WINDOW = 2 * 3600
RETRY_DELAY = 15
CIRCUIT_WINDOW = 30 * 60
ALERT_COOLDOWN = 2 * 3600
HISTORY_TIMEOUT = 3
HISTORY_LIMIT = 128
LOCATION_ALERT = "antigravity_location_400"
RETRY_TEXT = "刚才上一轮遇到临时上游异常中断，请直接接着完成上一轮未完成的动作或汇报。"
ALERT_TEXT = "Antigravity 会话连续两次触发地区 400 报错，已停止自动续跑。请检查 Surge 出口节点。飞书任务会按现有规则尝试 Magpie 兜底。"


def schema(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS session_error_recoveries (
            session_id TEXT NOT NULL, turn_id TEXT NOT NULL, error_kind TEXT NOT NULL,
            status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL,
            PRIMARY KEY(session_id, turn_id)
        );
        CREATE TABLE IF NOT EXISTS session_error_alerts (
            alert_key TEXT PRIMARY KEY, last_sent_at REAL NOT NULL
        );
    """)


def _eligible_sessions(now):
    result = command_center._orca_json("bot", "chats", "--bot", "pika", "--environment", "local", timeout=5)
    if result.get("bot") != "pika":
        raise ValueError("Pika chat inventory missing")
    return dict.fromkeys(
        row["id"]
        for row in result["chats"]
        if row.get("home") is False
        and row.get("closed") is False
        and isinstance(row.get("id"), str)
        and command_center.UUID.fullmatch(row["id"])
        and orca_reaper._pika_row(row)
        and now - ACTIVE_WINDOW <= orca_reaper._stamp(row.get("lastActivityAt")) <= now
    )


def _managed_sessions(path):
    with closing(local_reader(path, timeout=2)) as db:
        db.execute("BEGIN")
        active = """WITH active AS (
            SELECT ticket FROM inbox WHERE state NOT IN ('done','linked','dead_letter') OR state IS NULL
        )"""
        sessions = {
            row[0]
            for row in db.execute(
                active
                + """
            SELECT owner_chat FROM active JOIN work USING(ticket)
            UNION
            SELECT session FROM active JOIN routes USING(ticket) JOIN rooms USING(marker)
        """
            )
        }
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='upstream_recoveries' AND type='table'").fetchone():
            sessions.update(
                row[0]
                for row in db.execute(
                    active
                    + """
                SELECT fallback_session FROM active JOIN upstream_recoveries USING(ticket)
            """
                )
            )
        return sessions


def _turn_error(items, turn_item_id, turn):
    return upstream_errors.turn_error_kind(items, turn_item_id, turn)


def _failed_turn(session):
    page = orca_runtime.call(
        "agentSession.history",
        {
            "sessionId": session,
            "direction": "tail",
            "limit": HISTORY_LIMIT,
        },
        timeout=HISTORY_TIMEOUT,
    )["page"]
    if (
        page.get("sessionId") != session
        or page.get("working") is not False
        or page.get("queuedMessages") != []
        or page.get("actionablePromptIds")
        or page.get("hasNewer")
    ):
        return None
    latest = page.get("latestTurn") or {}
    turn = latest.get("turn") or {}
    turn_id, item_id = turn.get("turnId"), latest.get("itemId")
    if not (isinstance(turn_id, str) and turn_id and isinstance(item_id, str) and item_id):
        return None
    items = [item for item in page["items"] if not item.get("agentId")]
    error_kind = _turn_error(items, item_id, turn)
    if not error_kind:
        return None
    repeated_location = False
    if error_kind == "location_400":
        prior = []
        for item in items:
            if item.get("itemId") in (item_id, turn.get("userItemId")):
                break
            prior.append(item)
        previous = next((item for item in reversed(prior) if item["body"].get("kind") == "turn"), None)
        if previous and previous["body"].get("turnId") not in (None, "", turn_id):
            earlier = previous["body"]
            earlier_end = orca_reaper._stamp(earlier.get("completedAt"))
            latest_end = orca_reaper._stamp(turn.get("completedAt"))
            repeated_location = bool(
                earlier_end
                and 0 <= latest_end - earlier_end <= CIRCUIT_WINDOW
                and _turn_error(prior, previous["itemId"], earlier) == "location_400"
            )
    return turn_id, error_kind, repeated_location


def _observe(db, session, failure, now):
    turn_id, error_kind, repeated_location = failure
    with patrol_engine.write_transaction(db):
        db.execute(
            """INSERT OR IGNORE INTO session_error_recoveries
            (session_id, turn_id, error_kind, status, updated_at) VALUES (?, ?, ?, 'pending', ?)""",
            (session, turn_id, error_kind, now),
        )
        status, first_seen = db.execute(
            """SELECT status, updated_at FROM session_error_recoveries
            WHERE session_id=? AND turn_id=?""",
            (session, turn_id),
        ).fetchone()
        if status != "pending":
            return ""
        if repeated_location:
            db.execute(
                """UPDATE session_error_recoveries SET status='suppressed', updated_at=?
                WHERE session_id=? AND turn_id=?""",
                (now, session, turn_id),
            )
            alert = db.execute(
                """INSERT INTO session_error_alerts VALUES (?, ?)
                ON CONFLICT(alert_key) DO UPDATE SET last_sent_at=excluded.last_sent_at
                WHERE session_error_alerts.last_sent_at <= excluded.last_sent_at - ?""",
                (LOCATION_ALERT, now, ALERT_COOLDOWN),
            ).rowcount
            return "alert" if alert else ""
        return "retry" if now - first_seen >= RETRY_DELAY else ""


def _send_retry(db, bridge_path, session, failure, clock, stop_requested, *, report=None):
    turn_id = failure[0]
    request_id = "sentinel-recovery-" + hashlib.sha256(f"{session}/{turn_id}".encode()).hexdigest()
    claimed = False

    def _still_eligible():
        return not (
            stop_requested()
            or session not in _eligible_sessions(clock())
            or _failed_turn(session) != failure
            or session in _managed_sessions(bridge_path)
            or stop_requested()
        )

    def before_send():
        nonlocal claimed
        if not _still_eligible():
            return False

        def _release_claim():
            nonlocal claimed
            if not claimed:
                return
            with patrol_engine.write_transaction(db):
                db.execute(
                    """UPDATE session_error_recoveries
                    SET status='pending', attempts=0, updated_at=?
                    WHERE session_id=? AND turn_id=? AND status='dispatching'""",
                    (clock(), session, turn_id),
                )
            claimed = False

        with patrol_engine.write_transaction(db):
            claimed = (
                db.execute(
                    """UPDATE session_error_recoveries
                SET status='dispatching', attempts=1, updated_at=?
                WHERE session_id=? AND turn_id=? AND status='pending' AND attempts=0""",
                    (clock(), session, turn_id),
                ).rowcount
                == 1
            )
        if not claimed:
            return False
        try:
            switch = surge_switch.maybe_switch_node(
                reason=failure[1],
                state_dir=Path(bridge_path).parent,
                service="sentinel",
                clock=clock,
            )
            if switch.switched and report is not None:
                report["surge_switches"] += 1
            if switch.status != "disabled" and not _still_eligible():
                _release_claim()
                return False
        except BaseException:
            _release_claim()
            raise
        return True

    status = "send_unconfirmed"
    try:
        windows.send_recovery(session, RETRY_TEXT, request_id, timeout=12, before_send=before_send)
        status = "retried"
        return True
    except windows.RecoverySendCancelled:
        return False
    finally:
        if claimed:
            with patrol_engine.write_transaction(db):
                db.execute(
                    """UPDATE session_error_recoveries SET status=?, updated_at=?
                    WHERE session_id=? AND turn_id=? AND status='dispatching'""",
                    (status, clock(), session, turn_id),
                )


def scan(db, bridge_path, *, now=None, stop_requested=lambda: False):
    clock = time.time if now is None else lambda: now
    db.execute("PRAGMA synchronous=FULL")
    managed = _managed_sessions(bridge_path)
    report = {"checked": 0, "retried": 0, "alerts": 0, "surge_switches": 0, "errors": []}
    for session in _eligible_sessions(clock()):
        if stop_requested():
            break
        if session in managed:
            continue
        report["checked"] += 1
        try:
            failure = _failed_turn(session)
            if not failure or stop_requested():
                continue
            if failure[2] and session in _managed_sessions(bridge_path):
                continue
            observed_at = clock()
            decision = _observe(db, session, failure, observed_at)
            if decision == "retry":
                report["retried"] += _send_retry(
                    db, bridge_path, session, failure, clock, stop_requested, report=report
                )
            elif decision == "alert":
                approval_cards._send_message(
                    "--chat-id",
                    approval_cards.OWNER_CHAT_ID,
                    approval_cards._key(LOCATION_ALERT, observed_at),
                    "--msg-type",
                    "text",
                    "--content",
                    approval_cards._json({"text": ALERT_TEXT}),
                )
                report["alerts"] += 1
        except Exception as exc:
            report["errors"].append(type(exc).__name__)
    return report
