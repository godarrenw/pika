"""Keep one neutral, natively launched Orca chat ready for Feishu delivery."""

from contextlib import closing, contextmanager
import fcntl
import json
import logging
import os
from dataclasses import dataclass
from pathlib import Path
import sqlite3
import subprocess
import threading
import time
import uuid

import orca_runtime
import windows

POOL_SIZE = 1
MAX_AGE_SEC = 14400
NULL_LAUNCH_MAX_AGE_SEC = 300
MAX_NOT_READY_RETRIES = 3
SQLITE_BUSY_TIMEOUT_MS = 15000
_LOG = logging.getLogger(__name__)
_ERRORS = (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError, subprocess.SubprocessError)
_UNCERTAIN_CODES = {
    "unknown",
    "runtime_error",
    "runtime_unavailable",
    "agent_session_operation_unknown",
    "agent_session_operation_expired",
    "agent_launch_pane_already_live",
    "agent_launch_session_already_exists",
}
_ASYNC_LOCK = threading.Lock()
_JOBS = {}
_MEMORY_LOCK = threading.Lock()


@dataclass
class _ReplenishJob:
    thread: threading.Thread
    needs_recheck: bool = False


def _configure_sqlite(db):
    try:
        db.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
        db.execute("PRAGMA temp_store=MEMORY")
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
    except sqlite3.Error:
        pass


def schema(db):
    _configure_sqlite(db)
    db.execute("""CREATE TABLE IF NOT EXISTS warm_windows(
        session TEXT PRIMARY KEY, agent TEXT, model TEXT, effort TEXT, created INTEGER, state TEXT)""")
    db.execute("""CREATE TABLE IF NOT EXISTS warm_window_probes(
        session TEXT PRIMARY KEY, not_ready_count INTEGER NOT NULL DEFAULT 0)""")
    db.execute("""CREATE TABLE IF NOT EXISTS warm_window_claims(
        session TEXT PRIMARY KEY, claimed_at INTEGER NOT NULL)""")
    db.execute("""CREATE TABLE IF NOT EXISTS warm_launch(
        slot INTEGER PRIMARY KEY CHECK(slot=1), request TEXT NOT NULL,
        session TEXT, created INTEGER NOT NULL)""")


def _local_cli(*args, timeout):
    result = subprocess.run(
        [windows.ORCA, *args, "--environment", "local", "--json"],
        cwd=windows.HOME,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    data = json.loads(result.stdout)
    if data.get("ok") is not True:
        raise windows.CliFailure(data.get("error") or {})
    return data["result"]


def acquire(db, target_label=None, cli_fn=None, *, runtime_fn=None):
    """Claim a single candidate on a connection with no open transaction.

    Confirmed invalid candidates are retired. An inconclusive check releases
    the claim so the caller can fall back and a later request can retry.
    """
    now = int(time.time())
    with db:
        db.execute("BEGIN IMMEDIATE")
        schema(db)
        row = db.execute(
            """SELECT session,agent,model,effort FROM warm_windows
            WHERE state='ready' AND created>=? ORDER BY created,session LIMIT 1""",
            (now - MAX_AGE_SEC,),
        ).fetchone()
        if not row:
            return None
        session, agent, model, effort = row
        db.execute("UPDATE warm_windows SET state='claimed' WHERE session=?", (session,))
        db.execute("INSERT OR REPLACE INTO warm_window_claims VALUES (?,?)", (session, now))

    cli = cli_fn or (lambda *args: _local_cli(*args, timeout=5.0))
    rpc = runtime_fn or (lambda method, params: orca_runtime.call(method, params, timeout=3.0))
    validated_not_ready = False
    try:
        state = _validate(session, agent, model, effort, cli, rpc)
        if state == "ready":
            validated_not_ready = True
        if state == "claimed" and target_label:
            cli("chat", "rename", "--session", session, "--name", target_label)
    except _ERRORS as exc:
        _LOG.debug("Orca warm window validation deferred: %s", type(exc).__name__)
        state = "ready"
    if state != "claimed":
        with db:
            db.execute("DELETE FROM warm_window_claims WHERE session=?", (session,))
            if state == "ready" and validated_not_ready:
                row_nr = db.execute(
                    "SELECT not_ready_count FROM warm_window_probes WHERE session=?", (session,)
                ).fetchone()
                next_count = (row_nr[0] if row_nr else 0) + 1
                next_state = "retired" if next_count >= MAX_NOT_READY_RETRIES else "ready"
                db.execute(
                    "INSERT INTO warm_window_probes VALUES (?,?) ON CONFLICT(session) DO UPDATE SET not_ready_count=excluded.not_ready_count",
                    (session, next_count),
                )
                db.execute(
                    "UPDATE warm_windows SET state=? WHERE session=? AND state='claimed'",
                    (next_state, session),
                )
            else:
                db.execute("UPDATE warm_windows SET state=? WHERE session=? AND state='claimed'", (state, session))
        return None
    return session


def _validate(session, agent, model, effort, cli, rpc):
    expected_model = {
        windows.QUICK_AGENT: windows.QUICK_MODEL,
        windows.FALLBACK_AGENT: windows.FALLBACK_MODEL,
    }.get(agent)
    if expected_model is None or model != expected_model or effort != windows.QUICK_EFFORT:
        return "retired"

    try:
        current = rpc("agentSession.options", {"sessionId": session})["current"]
    except RuntimeError as exc:
        if str(exc) != "agentSession.options: agent_session_identity_required":
            raise
        current = None

    if current is not None and (
        current["model"] != model or current["effort"] != effort or "serviceTier" in current or "fastMode" in current
    ):
        return "retired"

    chats = cli("bot", "chats", "--bot", "pika", "--all")["chats"]
    chat = next((chat for chat in chats if chat["id"] == session), None)
    if chat is None or chat.get("closed") or (chat.get("agent") or agent) != agent:
        return "retired"
    if current is None:
        return "ready"

    page = rpc("agentSession.history", {"sessionId": session, "direction": "tail", "limit": 5})["page"]
    if page.get("working") is True or page.get("queuedMessages") or page.get("actionablePromptIds"):
        return "retired"
    users = [
        (item.get("itemId"), item["body"])
        for item in page.get("items", ())
        if (item.get("body") or {}).get("role") == "user"
    ]
    if len(users) > 1:
        return "retired"
    if not users:
        return "ready"
    item_id, message = users[0]
    if [block.get("text") for block in message["blocks"]] not in ([prompt] for prompt in windows.ACCEPTED_INIT_PROMPTS):
        return "retired"
    turn_user = ((page.get("latestTurn") or {}).get("turn") or {}).get("userItemId")
    if item_id and turn_user and item_id != turn_user:
        return "retired"
    if page.get("working") is not False or page.get("hasOlder"):
        return "ready"
    return "claimed"


def prune_stale(db, max_age_sec=MAX_AGE_SEC):
    """Retire unused inventory. Reaper checks room and ticket links before closing claims."""
    schema(db)
    with db:
        return db.execute(
            """UPDATE warm_windows SET state='retired'
            WHERE state='ready' AND created<?""",
            (int(time.time()) - max_age_sec,),
        ).rowcount


@contextmanager
def _pool_lock(db):
    path = db.execute("PRAGMA database_list").fetchone()[2]
    if not path:
        locked = _MEMORY_LOCK.acquire(blocking=False)
        try:
            yield locked
        finally:
            if locked:
                _MEMORY_LOCK.release()
        return
    # Keep the lock file in place so every process always locks the same inode.
    lock_path = str(Path(path).resolve()) + ".warm.lock"
    with os.fdopen(os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600), "rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def _new_request(cli):
    workspace = cli("worktree", "show", "--worktree", "path:" + str(windows.HOME))
    target = workspace["worktree"]
    if not workspace.get("botOwned") or Path(target["path"]).resolve() != windows.HOME:
        raise ValueError("Orca did not resolve Pika's workspace")
    return {
        "operationId": orca_runtime.operation_id(),
        "agent": windows.QUICK_AGENT,
        "surface": "chat",
        "target": {"kind": "existing", "worktree": target["id"]},
        "presentation": "background",
        "launchSource": "cli",
        "sessionOptions": {"model": windows.QUICK_MODEL, "effort": windows.QUICK_EFFORT},
        "prompt": {"text": windows.INIT_PROMPT, "delivery": "submit"},
    }


def _launch(db, rpc, request, allow_codex_fallback):
    try:
        outcome = rpc("agent.launchReplay", request)["outcome"]
    except RuntimeError as exc:
        # orca_runtime uses this prefix for a runtime rejection. Receipt and
        # transport errors retain the original request for replay.
        prefix = "agent.launchReplay: "
        if not str(exc).startswith(prefix) or str(exc)[len(prefix) :] in _UNCERTAIN_CODES:
            raise
        outcome = {"kind": "rejected"}
    if outcome.get("kind") == "structured":
        session = str(uuid.UUID(outcome["sessionId"]))
        with db:
            db.execute("UPDATE warm_launch SET session=? WHERE slot=1", (session,))
        return session
    if allow_codex_fallback and request["agent"] == windows.QUICK_AGENT:
        fallback = {
            **request,
            "agent": windows.FALLBACK_AGENT,
            "operationId": orca_runtime.operation_id(),
            "sessionOptions": {"model": windows.FALLBACK_MODEL, "effort": windows.QUICK_EFFORT},
        }
        with db:
            db.execute("UPDATE warm_launch SET request=? WHERE slot=1", (json.dumps(fallback),))
        return _launch(db, rpc, fallback, False)
    with db:
        db.execute("DELETE FROM warm_launch WHERE slot=1")
    return None


def replenish_one(db, *, cli_fn=None, runtime_fn=None, allow_codex_fallback=False, pool_size=POOL_SIZE):
    """Start or reconcile one initializer. Return its session when it becomes ready.

    A later call resumes a pending initializer using the same local replay ID.
    Calls on the same database coordinate via a nonblocking file lock.
    """
    cli = cli_fn or (lambda *args: _local_cli(*args, timeout=5))
    rpc = runtime_fn or orca_runtime.call
    try:
        with _pool_lock(db) as locked:
            if not locked:
                return None
            prune_stale(db)
            count = db.execute("SELECT count(*) FROM warm_windows WHERE state='ready'").fetchone()[0]
            if count >= pool_size:
                return None
            pending = db.execute("SELECT request,session,created FROM warm_launch WHERE slot=1").fetchone()
            if pending is not None:
                raw, session, created = pending
                max_age = MAX_AGE_SEC if session else NULL_LAUNCH_MAX_AGE_SEC
                if int(time.time()) - created > max_age:
                    with db:
                        db.execute("DELETE FROM warm_launch WHERE slot=1")
                    pending = None
            if pending is None:
                request = _new_request(cli)
                with db:
                    db.execute("INSERT INTO warm_launch VALUES (1,?,NULL,?)", (json.dumps(request), int(time.time())))
                session = None
            else:
                raw, session, created = pending
                request = json.loads(raw)
            session = session or _launch(db, rpc, request, allow_codex_fallback)
            if not session:
                return None
            # Reload in case this launch used the configured fallback.
            request = json.loads(db.execute("SELECT request FROM warm_launch WHERE slot=1").fetchone()[0])
            page = rpc("agentSession.history", {"sessionId": session, "direction": "tail", "limit": 1})["page"]
            if page.get("working") is not False or page.get("queuedMessages") or page.get("actionablePromptIds"):
                return None
            options = request["sessionOptions"]
            current = rpc("agentSession.options", {"sessionId": session})["current"]
            with db:
                db.execute("DELETE FROM warm_launch WHERE slot=1")
                if current.get("model") != options["model"] or current.get("effort") != options["effort"]:
                    return None
                inserted = db.execute(
                    "INSERT OR IGNORE INTO warm_windows VALUES (?,?,?,?,?,'ready')",
                    (session, request["agent"], options["model"], options["effort"], int(time.time())),
                ).rowcount
            return session if inserted else None
    except _ERRORS as exc:
        _LOG.debug("Orca warm window unavailable: %s", type(exc).__name__)
        return None


def replenish_async(db_path, **kwargs):
    """Return the per-database background thread, sharing it with concurrent callers."""
    if os.environ.get("PIKA_HOTPOOL") == "0":
        return None
    path = Path(db_path).resolve()

    def run():
        try:
            while True:
                try:
                    with closing(sqlite3.connect(path, timeout=15.0)) as db:
                        _configure_sqlite(db)
                        # Initialization can still be running when launchReplay returns.
                        end = time.monotonic() + 30
                        while replenish_one(db, **kwargs) is None:
                            pending = db.execute("SELECT session FROM warm_launch WHERE slot=1").fetchone()
                            if not pending or not pending[0] or time.monotonic() >= end:
                                break
                            time.sleep(0.25)
                except sqlite3.Error as exc:
                    _LOG.debug("Orca warm inventory unavailable: %s", type(exc).__name__)
                with _ASYNC_LOCK:
                    if not job.needs_recheck:
                        del _JOBS[path]
                        return
                    job.needs_recheck = False
        finally:
            with _ASYNC_LOCK:
                if _JOBS.get(path) is job:
                    del _JOBS[path]

    with _ASYNC_LOCK:
        if path in _JOBS:
            job = _JOBS[path]
            job.needs_recheck = True
            return job.thread
        thread = threading.Thread(target=run, name="orca-warm-window", daemon=True)
        job = _JOBS[path] = _ReplenishJob(thread)
        thread.start()
        return thread
