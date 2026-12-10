"""Route authorized Feishu messages, card callbacks and ticket-scoped replies."""

if __name__ == "__main__":
    from bridge_cli import entrypoint
    import sys

    if sys.argv[1:2] == ["listen"]:
        from bridge import listen_entrypoint

        listen_entrypoint(sys.argv[2:])
    else:
        entrypoint()
    raise SystemExit(0)

import atexit
import contextlib
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
import fcntl
from functools import partial
import gc as gc
import getpass
import hashlib
import json
import os
from pathlib import Path
import queue
import re
import secrets
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import warnings
import bridge_cli
from bridge_cli import ARTIFACT_COMMANDS, BundleAttachment as BundleAttachment, JOINED, matches_hook

BASE = Path(__file__).resolve().parent
if str(BASE.parent) not in sys.path:
    sys.path.insert(0, str(BASE.parent))
import card_callbacks
import conversation
import delivery
import delivery_retry
import choices
import media
import message_spool
import progress
import progress_monitor
import progress_translation
import session_background
import telemetry
import triage
import model_switch
import topic_ledger
import windows
import control_cards
import doc_comment_access
import doc_comments
import emoji_totems
import feishu_direct
import hotpool as hotpool
import slash_router
import task_goal as task_goal
from feishu_card import extract_message_text as _feishu_extract_message_text, notation as notation
from feishu_markdown import find_forbidden_terms, sanitize_for_feishu_card, strip_markdown_for_plain_text


from tools import approval_cards, inbox_cards, open_loops as open_loops
import bridge_store
from bridge_store import is_lock_error as is_sqlite_lock_error
from tools import pika_observability, sqlite_utils, state_files
import control_status
import fastpath

from bridge_settings import APP, BOT, COMMAND_CHAT, DELEGATE, HOME, HOOK_ID as HOOK_ID, OWNER, OWNER_DM_CHAT, PRIVATE
from bridge_settings import OPEN_AUTO_TOPIC_GROUPS, OPEN_MENTION_GROUPS

_DEFAULT_PRIVATE = PRIVATE
CONFIG = PRIVATE / "bridge.json"
AUTO_TOPIC_GROUPS = frozenset(filter(None, (COMMAND_CHAT, inbox_cards.INBOX_CHAT_ID)))
EVENT = "im.message.receive_v1"
CARD_EVENT = "card.action.trigger"
UNSUPPORTED_NOTICE = "bridge.unsupported_notice"
AUXILIARY_EVENTS = (
    feishu_direct.REACTION_EVENT,
    feishu_direct.MENU_EVENT,
    feishu_direct.RECALL_EVENT,
    feishu_direct.DOC_COMMENT_EVENT,
)
NATIVE_EVENTS = (EVENT, CARD_EVENT, *AUXILIARY_EVENTS)
CLI = "/opt/homebrew/bin/lark-cli"
OWNER_SCOPE = json.dumps(["p2p", OWNER])
PRIVATE_RECEIPT = "已经私聊发你了"
CARD_REPLAY_MS = 15_000
IDENTITY_TTL = 3600
IDENTITY_RETRY_SECONDS = 60
IDENTITY_GRACE_SECONDS = 1800
PROGRESS_PHASE_SECONDS = 20
_MAINTENANCE_SECONDS = 30 * 60
_MEMORY_CACHE_LIMIT = 256
_WORK_PACKET_TIMEOUT = 0.12
_WORK_PACKET_SLOT = threading.BoundedSemaphore(1)
_WORK_PACKET_FIELDS = (
    "project_root",
    "worktree_selector",
    "project_type",
    "launch_mode",
    "matched_files",
    "icloud_dataless_files",
)
_identity_verified_until = {}
_identity_grace_until = {}
_identity_refreshing = set()
_identity_lock = threading.Lock()
_identity_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="feishu-identity")
_user_identity_cache = {"expires": float("-inf"), "open_id": None}
_user_identity_lock = threading.Lock()
_health_lock = threading.Lock()
_health = dict(
    ready_keys=[],
    warnings=[],
    last_event_ts=0,
    pump_heartbeat_ts=0,
    pump_cycles=0,
    processed_count=0,
    progress_counters={"pump": 0, "progress": 0},
)
# Progress counters follow the heartbeat cadence even when work arrives in bursts.
progress_monitor._HEARTBEAT_FIELDS.update(("pump_cycles", "processed_count", "progress_counters"))
_acks = ThreadPoolExecutor(max_workers=4, thread_name_prefix="receipts")
_callbacks = ThreadPoolExecutor(max_workers=4, thread_name_prefix="card")
_media_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="media")
_media_slots = threading.BoundedSemaphore(2)
_MEDIA_LEASE_SECONDS = 300
# Allow enough time for SQLite WAL synchronous=FULL commits and background progress_monitor writes
# while staying well within Feishu's WebSocket callback safety window.
_FRAME_DEADLINE = 0.35
_NATIVE_START_TIMEOUT = 45
_FRAME_BACKLOG = 128
_AUX_MAX_ATTEMPTS = 9
_AUX_DEAD_LETTER_RETENTION = 7 * 86400
DELIVERY_FAILURE_NOTICE = delivery_retry.DELIVERY_FAILURE_NOTICE
_card_locks = tuple(threading.Lock() for _ in range(32))
_aux_wake = threading.Event()
_listener = None
_memory_guard = threading.RLock()
_runtime_wake = None
_progress_wake = threading.Event()
_progress_translations = progress_translation.TranslationCache(_progress_wake.set)


def migrate_columns(db, table, columns):
    known = {row[1] for row in db.execute("PRAGMA table_info(" + table + ")")}
    for name, declaration in columns.items():
        if name not in known:
            db.execute("ALTER TABLE " + table + " ADD COLUMN " + name + " " + declaration)


def run_with_sqlite_retry(fn, *, db=None, retries=4, base_delay=0.15, sleep_fn=time.sleep, deadline=None):
    bounded = deadline is not None
    connection = isinstance(db, bridge_store.Connection)
    original = db.deadline if connection else None
    if original is not None:
        deadline = original if deadline is None else min(original, deadline)
    if connection:
        timeout_ms = db.execute("PRAGMA busy_timeout").fetchone()[0]
    if deadline is None:
        deadline = time.monotonic() + (timeout_ms / 1000 if connection else 15)
    try:
        for attempt in range(retries + 1):
            try:
                if connection and (attempt or bounded):
                    # One pump pass may include network work. Once it hits contention,
                    # subsequent lock waits share the budget left by the first attempt.
                    db.deadline = deadline
                return fn()
            except sqlite3.OperationalError as exc:
                if not is_sqlite_lock_error(exc):
                    raise
                if db is not None:
                    with contextlib.suppress(sqlite3.Error):
                        db.rollback()
                delay = base_delay * (2**attempt)
                if attempt == retries or time.monotonic() + delay >= deadline:
                    raise
                sleep_fn(delay)
    finally:
        if connection:
            db.deadline = original
            if original is None:
                db.execute(f"PRAGMA busy_timeout={timeout_ms}")


BRIDGE_SCHEMA_VERSION = 20261212
_store = bridge_store.ResidentStore()
_config_cache = bridge_store.ConfigCache()
_runtime_log = None


def runtime_span(event, *, payload=None, **fields):
    if _runtime_log is None:
        return contextlib.nullcontext({})
    if isinstance(payload, dict):
        event_id, message_id = frame_identity(payload), payload.get("message_id")
        fields = {"trace_id": event_id or message_id, "event_id": event_id, "message_id": message_id, **fields}
    return _runtime_log.span(event, **fields)


def migrate_bridge_base(db):
    db.execute("CREATE TABLE IF NOT EXISTS inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE,event TEXT,state TEXT)")
    migrate_columns(db, "inbox", dict(attempts="INTEGER DEFAULT 0", next_retry_at="REAL DEFAULT 0", last_error="TEXT"))
    progress.schema(db)
    progress_columns(db)
    db.execute("""CREATE TABLE IF NOT EXISTS progress_retry_pickers(
        mid TEXT PRIMARY KEY, ticket TEXT NOT NULL, source_card TEXT NOT NULL, selected TEXT)""")
    progress_monitor.recovery_schema(db)


def migrate_bridge_intake(db):
    migrate_columns(db, "inbox", dict(media_owner="TEXT", media_lease_until="REAL"))
    intake_schema(db)
    migrate_private_tickets(db)


def migrate_bridge_progress_actions(db):
    progress.schema(db)
    progress_columns(db)
    db.execute("""UPDATE progress_cards SET translation_pending=1
        WHERE finish_color IS NOT NULL AND EXISTS
        (SELECT 1 FROM progress_live WHERE progress_live.ticket=progress_cards.ticket)""")


def open_bridge(*, busy_timeout=15, deadline=None):
    return bridge_store.open_database(
        PRIVATE / "bridge.sqlite",
        BRIDGE_SCHEMA_VERSION,
        {
            20261209: migrate_bridge_base,
            20261210: migrate_bridge_intake,
            20261211: intake_schema,
            BRIDGE_SCHEMA_VERSION: migrate_bridge_progress_actions,
        },
        timeout=busy_timeout,
        deadline=deadline,
    )


def resident_bridge(*, deadline=None):
    return _store.borrow(PRIVATE / "bridge.sqlite", open_bridge, BRIDGE_SCHEMA_VERSION, deadline=deadline)


@atexit.register
def _close_thread_databases():
    _store.close()
    readers = getattr(slash_router._FOOTER_READERS, "connections", None)
    if readers is not None:
        while readers:
            _, (_, reader, _) = readers.popitem()
            reader.close()


def progress_columns(db):
    migrate_columns(
        db,
        "progress_cards",
        dict(
            finish_pending="INTEGER DEFAULT 0",
            version="INTEGER DEFAULT 0",
            finish_color="TEXT",
            message_count="INTEGER DEFAULT 0",
            finish_replacement="TEXT",
            task_title="TEXT",
            task_summary="TEXT",
            task_origin="TEXT",
            live_translation="TEXT",
            actions_text="TEXT",
            translation_pending="INTEGER DEFAULT 0",
        ),
    )


@contextlib.contextmanager
def ticket_guard(db, ticket, *, blocking=True):
    path = db.execute("PRAGMA database_list").fetchone()[2]
    if not path:
        acquired = _memory_guard.acquire(blocking=blocking)
        try:
            yield acquired
        finally:
            if acquired:
                _memory_guard.release()
        return
    directory = Path(path).parent / ".ticket-locks"
    directory.mkdir(mode=0o700, exist_ok=True)
    with state_files.open_private_append(directory / progress.digest(ticket)) as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        except BlockingIOError:
            if blocking:
                raise
            yield False
        else:
            yield True


def health(*, ready=None, warning=None, **fields):
    progress_monitor.write_bridge_health(sys.modules[__name__], ready=ready, warning=warning, **fields)


def stop_consumer(proc):
    if getattr(proc, "stdin", None) is not None:
        try:
            proc.stdin.close()
        except OSError:
            pass
    proc.terminate()
    try:
        proc.wait(5)
    except subprocess.TimeoutExpired:
        proc.kill()
        try:
            proc.wait(2)
        except subprocess.TimeoutExpired:
            pass


class IntakeBusy(RuntimeError):
    pass


class ListenerStopped(Exception):
    pass


class BoundedExecutor(ThreadPoolExecutor):
    """Reserve capacity before submitting, including tasks waiting to start."""

    def __init__(self, workers, capacity, prefix):
        super().__init__(max_workers=workers, thread_name_prefix=prefix)
        self.slots = threading.BoundedSemaphore(capacity)

    def submit(self, fn, /, *args, **kwargs):
        if not self.slots.acquire(blocking=False):
            raise IntakeBusy("Feishu executor backlog full")
        try:
            future = super().submit(fn, *args, **kwargs)
        except BaseException:
            self.slots.release()
            raise
        future.add_done_callback(lambda _: self.slots.release())
        return future


class ListenerRuntime:
    def __init__(self):
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.children = set()
        self.card_gates = set()
        self.card_intake = BoundedExecutor(1, 1, "native-card-intake")
        self.spool_cleanup: set[str] = set()
        self.threads = set()
        self.runner = None

    def interrupt(self):
        self.stop.wait()
        with self.lock:
            children = tuple(self.children)
            self.children.clear()
            runner = self.runner
        if runner is not None:
            runner.stop()
        _aux_wake.set()
        _progress_wake.set()
        if _runtime_wake is not None:
            _runtime_wake.set()
        for proc in children:
            stop_consumer(proc)


def stopping():
    return _listener is not None and _listener.stop.is_set()


def check_intake():
    if stopping():
        raise ListenerStopped("Feishu listener draining")


def start_listener_thread(target, *args):
    runtime = _listener

    def run():
        try:
            target(*args)
        except ListenerStopped:
            pass
        finally:
            _close_thread_databases()
            with runtime.lock:
                runtime.threads.discard(threading.current_thread())

    thread = threading.Thread(target=run, daemon=True, name=target.__name__)
    with runtime.lock:
        check_intake()
        runtime.threads.add(thread)
        thread.start()


@contextlib.contextmanager
def owned_consumer(argv, **kwargs):
    runtime = _listener
    with runtime.lock:
        check_intake()
        proc = subprocess.Popen(argv, **kwargs)
        runtime.children.add(proc)
    try:
        with contextlib.ExitStack() as streams:
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    streams.callback(stream.close)
            try:
                yield proc
            finally:
                with runtime.lock:
                    owns = proc in runtime.children
                    runtime.children.discard(proc)
                if owns:
                    stop_consumer(proc)
    finally:
        # interrupt() can own termination while the consumer exits its read loop.
        proc.wait()


@contextlib.contextmanager
def listener_lifecycle():
    global _listener, _runtime_wake, _acks, _callbacks, _media_pool, _identity_executor, _progress_translations
    runtime = ListenerRuntime()
    _listener = runtime
    old_pools = (_media_pool, _callbacks, _acks, _identity_executor, _progress_translations)
    _media_pool = BoundedExecutor(2, 2, "media")
    _callbacks = BoundedExecutor(4, 32, "card")
    _acks = BoundedExecutor(4, 64, "receipts")
    _identity_executor = BoundedExecutor(1, 2, "feishu-identity")
    _progress_translations = progress_translation.TranslationCache(_progress_wake.set)
    stopper = threading.Thread(target=runtime.interrupt, name="feishu-shutdown", daemon=True)
    stopper.start()
    main = threading.current_thread() is threading.main_thread()
    if main:
        previous = signal.signal(signal.SIGTERM, lambda *_: runtime.stop.set())
    try:
        yield runtime
    except ListenerStopped:
        if not runtime.stop.is_set():
            raise
    finally:
        runtime.stop.set()
        stopper.join()
        with runtime.lock:
            threads = tuple(runtime.threads)
        for thread in threads:
            thread.join()
        runtime.card_intake.shutdown(wait=True)
        # A connection can close after a card commits but before the post-response hook.
        with runtime.lock:
            for gate in runtime.card_gates:
                gate.set()
        try:
            for pool in (_media_pool, _callbacks, _acks, _identity_executor, _progress_translations.executor):
                pool.shutdown(wait=True)
            feishu_direct.reset_default_client()
            _close_thread_databases()
        finally:
            if main:
                signal.signal(signal.SIGTERM, previous)
            _media_pool, _callbacks, _acks, _identity_executor, _progress_translations = old_pools
            _listener = _runtime_wake = None


def lark(*args):
    return [CLI, *args, "--profile", "pika", "--as", "bot"]


def user_lark(*args):
    return [CLI, *args, "--as", "user"]


def environment():
    env = dict(
        os.environ,
        LARKSUITE_CLI_CONFIG_DIR=str(PRIVATE),
        PATH="/opt/homebrew/bin:" + os.environ.get("PATH", "/usr/bin:/bin"),
    )
    return feishu_direct.rest_cli_env(env)


def user_environment():
    env = dict(os.environ)
    env.pop("LARKSUITE_CLI_CONFIG_DIR", None)
    env["PATH"] = "/opt/homebrew/bin:" + env.get("PATH", "/usr/bin:/bin")
    return env


def _user_scope_open_id(env=None):
    now = time.monotonic()
    with _user_identity_lock:
        if now < _user_identity_cache["expires"]:
            return _user_identity_cache["open_id"]
    env = env if env is not None else user_environment()
    open_id = None
    ttl = 60
    try:
        raw = feishu_direct.cli_check_output(user_lark("whoami"), env, timeout=4)
        identity = json.loads(raw)
        if identity.get("identity") == "user" and identity.get("available") is True:
            candidate = (identity.get("onBehalfOf") or {}).get("openId")
            if isinstance(candidate, str) and candidate.startswith("ou_"):
                open_id = candidate
                ttl = IDENTITY_TTL
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        open_id = None
    with _user_identity_lock:
        _user_identity_cache["open_id"] = open_id
        _user_identity_cache["expires"] = time.monotonic() + ttl
    return open_id


def _refresh_identity(key, env, previous, *, background=False):
    expires = None
    grace = None
    try:
        identity = json.loads(feishu_direct.cli_check_output(lark("whoami"), env, timeout=5))
        if identity.get("identity") != "bot" or identity.get("appId") != key[1]:
            raise ValueError("Pika profile 身份不匹配")
        expires = time.monotonic() + IDENTITY_TTL
        grace = expires + IDENTITY_GRACE_SECONDS
    except Exception as exc:
        now = time.monotonic()
        with _identity_lock:
            limit = _identity_grace_until.get(key, 0)
        if previous is not None and now < limit and feishu_direct.cli_network_failure(exc):
            grace = limit
            expires = min(now + IDENTITY_RETRY_SECONDS, limit)
            print("Feishu identity refresh deferred:", type(exc).__name__, file=sys.stderr, flush=True)
        elif background:
            print("Feishu identity refresh failed:", type(exc).__name__, file=sys.stderr, flush=True)
        else:
            raise
    finally:
        with _identity_lock:
            if _identity_verified_until.get(key) == previous and (not background or key in _identity_refreshing):
                _identity_verified_until.pop(key, None)
                _identity_grace_until.pop(key, None)
                if expires is not None:
                    _identity_verified_until[key] = expires
                    _identity_grace_until[key] = grace
            if background:
                _identity_refreshing.discard(key)


def verify_identity():
    if not all((APP, BOT, OWNER)):
        raise ValueError("Set PIKA_FEISHU_APP_ID, PIKA_BOT_OPEN_ID and PIKA_OWNER_OPEN_ID")
    env = environment()
    key = (env["LARKSUITE_CLI_CONFIG_DIR"], APP, BOT)
    with _identity_lock:
        previous = _identity_verified_until.get(key)
        now = time.monotonic()
        if previous is not None and now < previous:
            return
        if previous is not None and now < _identity_grace_until.get(key, 0) and _runtime_wake is not None:
            if key in _identity_refreshing:
                return
            _identity_refreshing.add(key)
            try:
                _identity_executor.submit(_refresh_identity, key, env, previous, background=True)
            except RuntimeError:
                _identity_refreshing.discard(key)
            else:
                return
    _refresh_identity(key, env, previous)


def clear_identity_cache():
    with _identity_lock:
        _identity_verified_until.clear()
        _identity_grace_until.clear()
        _identity_refreshing.clear()
    with _user_identity_lock:
        _user_identity_cache["expires"] = float("-inf")
        _user_identity_cache["open_id"] = None


def config():
    return _config_cache.read(CONFIG)


def validate_group(group):
    if not re.fullmatch(r"oc_[0-9a-zA-Z]+", group):
        raise ValueError("需要主人明确指定的群 ID")


def validate_url(url):
    if not matches_hook(url):
        raise ValueError("未绑定。请从 Pika 自动化卡片重新复制地址。")
    return url


def bind_url():
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        url = getpass.getpass("Pika webhook | hidden input | paste now: ")
    return validate_url(url)


def update_config(**changes):
    with state_files.open_private_append(CONFIG.with_suffix(".lock")) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        cfg = config()
        cfg.update(changes)
        state_files.atomic_write_json(CONFIG, cfg, mode=0o600)


def accepts(event, group, owner_dm=False, active_topic=False):
    if not (
        isinstance(event, dict)
        and bool(OWNER and event.get("sender_id"))
        and isinstance(event.get("chat_id"), str)
        and re.fullmatch(r"oc_[0-9a-zA-Z]+", event["chat_id"])
        and event.get("type") == EVENT
        and isinstance(event.get("message_type"), str)
        and event["message_type"] in media.SUPPORTED_TYPES
        and event.get("sender_type") == "user"
        and isinstance(event.get("message_id"), str)
        and re.fullmatch(r"om_[0-9a-zA-Z]+", event["message_id"])
        and (event["message_type"] != "text" or (isinstance(event.get("content"), str) and event["content"].strip()))
    ):
        return False
    owner = event.get("sender_id") == OWNER
    if event.get("chat_type") == "p2p":
        return owner and owner_dm is True
    if event.get("chat_type") != "group" or (group != JOINED and event["chat_id"] != group):
        return False
    if event["chat_id"] in AUTO_TOPIC_GROUPS:
        return owner
    return can_activate_topic(event) or (owner and active_topic) or bool(event.get("_verified_topic"))


def can_activate_topic(event):
    sender = event.get("sender_id")
    if not sender or event.get("chat_type") != "group":
        return False
    chat_id = event.get("chat_id")
    if chat_id in AUTO_TOPIC_GROUPS:
        return sender == OWNER
    if chat_id in OPEN_AUTO_TOPIC_GROUPS:
        return event.get("sender_type") == "user"
    if chat_id in OPEN_MENTION_GROUPS:
        return event.get("sender_type") == "user" and mentioned(event)
    return sender in (OWNER, DELEGATE) and mentioned(event)


def looks_directed_elsewhere(text, mentions=None):
    text = re.sub(r"(?<!`)(`+)(?!`).*?(?<!`)\1(?!`)", "", text, flags=re.S)
    if isinstance(mentions, list):
        for mention in mentions:
            if isinstance(mention, dict) and mention.get("id") == BOT:
                key = mention.get("key")
                if isinstance(key, str) and key:
                    text = re.sub(rf"{re.escape(key)}(?![a-zA-Z0-9_])", "", text)
    text = re.sub(r"(?<![a-z0-9_.])@\s*pika(?![a-z0-9_.])", "", text, flags=re.I)
    return bool(
        re.search(
            r"@|转问|改问|请.{1,12}(?:老师|同学|经理|先生|女士).{0,4}(?:答|看|确认)|^.{1,8}(?:老师|同学|经理)[，,：:]",
            text,
        )
    )


def resolve_sender_identity(sender_id, event=None) -> dict:
    if OWNER and sender_id == OWNER:
        name = os.environ.get("PIKA_OWNER_NAME") or "主人"
        return {"requester_role": "owner", "sender_name": name, "sender_address_hint": "请直接称呼「你」"}
    if DELEGATE and sender_id == DELEGATE:
        name = os.environ.get("PIKA_DELEGATE_NAME") or "授权成员"
        return {"requester_role": "delegate", "sender_name": name, "sender_address_hint": "请直接称呼「你」"}
    name = (event.get("sender_name") if isinstance(event, dict) else None) or "群成员"
    return {
        "requester_role": "topic_member",
        "sender_name": name,
        "sender_address_hint": f"群成员（{name}），请按实际发送人称呼",
    }


def verified_topic_root(db, event):
    if event.get("chat_type") != "group":
        return None
    root = event.get("root_id")
    if not isinstance(root, str) or not re.fullmatch(r"om_[A-Za-z0-9]+", root) or root == event.get("message_id"):
        root = None
    thread = event.get("thread_id")
    if not isinstance(thread, str) or not re.fullmatch(r"omt_[A-Za-z0-9]+", thread):
        thread = None
    if (root or thread) and db.execute(
        "SELECT 1 FROM active_topics WHERE chat=? AND alias IN (?,?)",
        (event.get("chat_id"), root, thread),
    ).fetchone():
        if root:
            return root
        known = db.execute(
            "SELECT root FROM thread_roots WHERE chat=? AND alias=?", (event.get("chat_id"), thread)
        ).fetchone()
        return known[0] if known else thread
    return None


def mentioned(event):
    mentions = event.get("mentions")
    return (
        bool(BOT) and isinstance(mentions, list) and any(isinstance(m, dict) and m.get("id") == BOT for m in mentions)
    )


def subscribe_filter(start_ms, owner_dm):
    if not OWNER or not BOT:
        return "select(false)"
    principals = ", ".join(map(json.dumps, filter(None, (OWNER, DELEGATE))))
    dm = f'(.chat_type == "p2p" and .sender_id == "{OWNER}")' if owner_dm is True else "false"
    auto_groups = ", ".join(map(json.dumps, sorted(AUTO_TOPIC_GROUPS)))
    auto = f'(.sender_id == "{OWNER}" and (.chat_id | IN({auto_groups})))' if AUTO_TOPIC_GROUPS else "false"
    open_auto_groups = ", ".join(map(json.dumps, sorted(OPEN_AUTO_TOPIC_GROUPS - AUTO_TOPIC_GROUPS)))
    open_auto = f"(.chat_id | IN({open_auto_groups}))" if open_auto_groups else "false"
    open_groups = ", ".join(map(json.dumps, sorted(OPEN_MENTION_GROUPS - AUTO_TOPIC_GROUPS - OPEN_AUTO_TOPIC_GROUPS)))
    open_mention = f'((.chat_id | IN({open_groups})) and any(.mentions[]?; .id == "{BOT}"))' if open_groups else "false"
    types = ", ".join(
        map(
            json.dumps,
            sorted(set(media.SUPPORTED_TYPES) | {"media", "sticker", "interactive", "share_chat", "share_user"}),
        )
    )
    return (
        f'select(.type == "{EVENT}" and (.message_type | IN({types})) and .sender_type == "user" '
        f'and ({dm} or (.chat_type == "group" and ('
        f"{auto} or "
        f"{open_auto} or "
        f"((.sender_id | IN({principals})) "
        f'and any(.mentions[]?; .id == "{BOT}")) '
        f"or {open_mention} "
        'or ((.thread_id // "")!="") '
        'or ((.root_id // "")!="")))) '
        f"and (.create_time | tonumber?) >= {start_ms})"
    )


def record_live(db, event, group, start_ms, owner_dm=False, staging=False, *, recovery=False, received_ms=None):
    if not isinstance(event, dict) or event.get("sender_type") != "user":
        return False
    event = {key: value for key, value in event.items() if not key.startswith("_")}
    pika_observability.bind_context(message_id=event.get("message_id"))
    if not isinstance(event.get("message_type"), str) or event["message_type"] not in media.SUPPORTED_TYPES:
        return False
    if event["message_type"] != "text" and not isinstance(event.get("content"), str):
        # Preserve structured resources in the string-based legacy inbox.
        body = event.get("content")
        event["content"] = json.dumps(body, ensure_ascii=False) if body is not None else ""
    conversation.schema(db)
    created = event.get("create_time")
    now = time.time_ns() // 1_000_000 if received_ms is None else received_ms
    if not isinstance(created, str) or not re.fullmatch("[0-9]{13}", created):
        return False
    recovered_dm = recovery and event.get("chat_type") == "p2p" and event.get("chat_id") == OWNER_DM_CHAT
    lower_bound = start_ms if recovered_dm else max(start_ms, now - 300_000)
    if not lower_bound <= int(created) <= now + 30_000:
        return False
    active_topic = False
    if group == JOINED or event.get("chat_id") == group:
        root = verified_topic_root(db, event)
        if root:
            if event.get("sender_id") == OWNER:
                active_topic = not mentioned(event)
            else:
                event["_verified_topic"] = root
    if not accepts(event, group, owner_dm, active_topic):
        return False
    if event["sender_id"] != OWNER:
        text = media.extract_post_text(event) if event["message_type"] == "post" else event["content"]
        if slash_router.is_control(re.sub(r"^\s*@(?:_user_\d+|Pika)\s*", "", text or "", flags=re.I)):
            return False
    fields = (
        "type",
        "chat_type",
        "chat_id",
        "message_type",
        "message_id",
        "sender_type",
        "sender_id",
        "content",
        "create_time",
    )
    saved = {k: event[k] for k in fields}
    saved["mentions"] = [entry for entry in event.get("mentions") or [] if isinstance(entry, dict)]
    saved["mentions_other"] = any(
        isinstance(entry, dict) and entry.get("id") != BOT for entry in event.get("mentions") or []
    )
    saved["_active_topic"] = active_topic
    if event.get("_verified_topic"):
        saved["_verified_topic"] = event["_verified_topic"]
    for key in ("thread_id", "root_id", "reply_to", "chat_name"):
        if isinstance(event.get(key), str):
            saved[key] = event[key]
    if not saved.get("reply_to") and isinstance(event.get("parent_id"), str):
        saved["reply_to"] = event["parent_id"]
    if saved["chat_id"] == inbox_cards.INBOX_CHAT_ID and not saved.get("root_id") and saved.get("reply_to"):
        saved["root_id"] = saved["reply_to"]
    trace_id = pika_observability.current_trace_id() or frame_identity(event) or event.get("message_id")
    if isinstance(trace_id, str) and trace_id:
        saved["_trace_id"] = trace_id
    with db:
        ticket = secrets.token_hex(24)
        added = db.execute(
            "INSERT OR IGNORE INTO inbox(ticket,mid,event,state) VALUES (?, ?, ?, ?)",
            (ticket, event["message_id"], json.dumps(saved), "intake" if staging else "queued"),
        )
        if added.rowcount:
            pika_observability.bind_context(message_id=event.get("message_id"), ticket=ticket)
            conversation.register(db, ticket, saved, OWNER_SCOPE)
            if can_activate_topic(event):
                conversation.activate(db, saved)
            if staging and not recovery and event["chat_type"] == "p2p":
                db.execute(
                    """UPDATE progress_cards SET message_count=message_count+1 WHERE mode='card'
                    AND ticket IN (SELECT ticket FROM inbox WHERE state='claimed' AND
                    json_extract(event,'$.chat_id')=?)""",
                    (event["chat_id"],),
                )
    return added.rowcount == 1


def quoted_message(event):
    if event.get("_inbox_button"):
        return None
    mid = event.get("reply_to") or event.get("parent_id")
    if not isinstance(mid, str) or not re.fullmatch(r"om_[a-zA-Z0-9]+", mid):
        return None
    missing = {"message_id": mid, "available": False}
    try:
        raw = feishu_direct.cli_check_output(
            lark("im", "+messages-mget", "--message-ids", mid, "--no-reactions"), environment(), timeout=5
        )
        messages = json.loads(raw)["data"]["messages"]
        for message in messages:
            if (
                message.get("message_id") == mid
                and message.get("chat_id") == event["chat_id"]
                and not message.get("deleted")
            ):
                content = message.get("content")
                if not isinstance(content, str):
                    content = json.dumps(content, ensure_ascii=False) if content is not None else ""
                result = dict(
                    message_id=mid,
                    available=True,
                    msg_type=message.get("msg_type"),
                    sender=(message.get("sender") or {}).get("name"),
                    content=content[:12000],
                    truncated=len(content) > 12000,
                )
                if message.get("msg_type") in ("image", "file", "audio", "post", "merge_forward"):
                    result["media"] = media.extract_media_event(
                        dict(event, message_id=mid, message_type=message["msg_type"], content=content),
                        media_dir=PRIVATE / "media",
                    )
                return result
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        pass
    return missing


def _live_direct_client(direct_client=None):
    if direct_client is False:
        return None
    if direct_client is not None:
        return direct_client
    if _runtime_wake is None or os.environ.get("PIKA_FEISHU_DIRECT") == "0":
        return None
    return feishu_direct.get_default_client(config_dir=PRIVATE)


def reconcile_owner_dm(db, cfg, now_ms, *, direct_client=None):
    if not (cfg.get("owner_dm") and OWNER and OWNER_DM_CHAT):
        return 0
    db.execute("""CREATE TABLE IF NOT EXISTS dm_recovery(
        chat TEXT PRIMARY KEY, through_ms INTEGER NOT NULL)""")
    row = db.execute("SELECT through_ms FROM dm_recovery WHERE chat=?", (OWNER_DM_CHAT,)).fetchone()
    end = now_ms // 1000 * 1000
    start = min(row[0], end) if row else end - 300_000
    params = dict(
        container_id_type="chat",
        container_id=OWNER_DM_CHAT,
        start_time=str(start // 1000),
        end_time=str(end // 1000),
        sort_type="ByCreateTimeAsc",
        page_size=50,
    )
    added = 0
    tokens = set()
    client = _live_direct_client(direct_client)
    while True:
        if client is not None:
            try:
                page = client.list_messages(**params)
            except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
                client = None
        if client is None:
            raw = feishu_direct.cli_check_output(
                lark("api", "GET", "/open-apis/im/v1/messages", "--params", json.dumps(params)),
                environment(),
                timeout=20,
            )
            page = json.loads(raw)["data"]
        for msg in page["items"]:
            sender = msg.get("sender") or {}
            if (
                msg.get("chat_id") != OWNER_DM_CHAT
                or sender.get("id") != OWNER
                or sender.get("sender_type") != "user"
                or msg.get("msg_type") not in media.SUPPORTED_TYPES
                or msg.get("deleted")
            ):
                continue
            content = (msg.get("body") or {}).get("content", "")
            if msg["msg_type"] == "text":
                content = json.loads(content).get("text")
            event = dict(
                type=EVENT,
                sender_id=OWNER,
                sender_type="user",
                chat_type="p2p",
                chat_id=OWNER_DM_CHAT,
                message_type=msg["msg_type"],
                message_id=msg["message_id"],
                content=content,
                create_time=msg["create_time"],
                reply_to=msg.get("parent_id"),
                root_id=msg.get("root_id"),
            )
            added += record_live(db, event, cfg.get("group"), start, True, staging=True, recovery=True)
        if not page.get("has_more"):
            with db:
                db.execute(
                    """INSERT INTO dm_recovery VALUES (?,?)
                    ON CONFLICT(chat) DO UPDATE SET through_ms=MAX(through_ms, excluded.through_ms)""",
                    (OWNER_DM_CHAT, end),
                )
            return added
        token = page.get("page_token")
        if not token or token in tokens:
            raise ValueError("私聊补收分页失效")
        tokens.add(token)
        params["page_token"] = token


def ensure_orca_for_queue(db):
    if not db.execute("SELECT 1 FROM inbox WHERE state IN ('queued','intake') LIMIT 1").fetchone():
        return
    status = windows.cli("status", "--environment", "local")
    if status["app"].get("running") is False:
        windows.cli("open", "--environment", "local")


def recover_owner_dm(wake):
    with contextlib.closing(open_bridge()) as db:
        while not stopping():
            try:
                if reconcile_owner_dm(db, config(), time.time_ns() // 1_000_000):
                    wake.set()
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, sqlite3.Error) as exc:
                db.rollback()
                print("Feishu DM recovery:", type(exc).__name__, file=sys.stderr, flush=True)
            try:
                ensure_orca_for_queue(db)
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, RuntimeError, sqlite3.Error) as exc:
                print("Orca runtime check:", type(exc).__name__, file=sys.stderr, flush=True)
            _listener.stop.wait(60)


def log_health(stream, ready=None, key=EVENT):
    for line in stream:
        line = line.strip()
        if line in (f"[event] ready event_key={key}", "[source] feishu-websocket: connected"):
            print(f"{os.getpid()} {line}", file=sys.stderr, flush=True)
            if ready is not None and line.startswith("[event] ready"):
                ready.set()
            if line.startswith("[event] ready") and _runtime_wake is not None:
                health(ready=key)
            elif line.startswith("[source]") and _runtime_wake is not None and key in _health["warnings"]:
                health(ready=key)
        elif "disconnect" in line.lower() or "warn" in line.lower():
            if _runtime_wake is not None:
                health(warning=key)
            print("Feishu event stream warning", file=sys.stderr, flush=True)


def receipt_schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS receipts(mid TEXT PRIMARY KEY, attempted INTEGER, confirmed INTEGER)")


def reaction_receipt_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS reaction_receipts(
        mid TEXT, emoji TEXT, state TEXT NOT NULL, PRIMARY KEY(mid,emoji))""")


def quiet_owner_shortcut(event):
    if event.get("sender_id") != OWNER or event.get("message_type") != "text":
        return False
    text = event["content"].strip()
    if mentioned(event):
        text = re.sub(r"^@(?:_user_\d+|Pika)\s*", "", text, flags=re.I)
    intent = slash_router.parse_slash_command(text, llm_guess_fn=lambda *_: None, sender_is_owner=True)
    if not intent:
        switch = model_switch.parse_switch_request(text, sender_id=OWNER, allow_llm=False)
        return bool(switch and switch.get("pure_switch"))
    if intent.needs_picker or intent.command in (
        "footer",
        "focus",
        "watch",
        "stop",
        "model",
        "reasoning",
        "restart",
        "title",
        "resume",
        "memory",
        "retry",
    ):
        return True
    return intent.command == "status" or intent.command == ("catchup" if event["chat_type"] == "group" else "topics")


def acknowledge(db, event, cfg):
    if event.get("_inbox_button") or event.get("_totem_retrigger"):
        return
    if not accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True):
        return
    if quiet_owner_shortcut(event):
        return
    mid = event["message_id"]
    with db:
        receipt_schema(db)
        previous = db.execute("SELECT confirmed FROM receipts WHERE mid=?", (mid,)).fetchone()
        reserved = db.execute(
            """INSERT INTO receipts SELECT mid,?,NULL FROM inbox
            WHERE mid=? AND state IN ('intake','queued','sent','claimed')
            ON CONFLICT(mid) DO UPDATE SET attempted=excluded.attempted WHERE receipts.confirmed IS NOT 1""",
            (time.time_ns() // 1_000_000, mid),
        )
        if not reserved.rowcount:
            return
    confirmed = react(mid, "Typing", db=db, reconcile_first=previous is not None)
    with db:
        db.execute("UPDATE receipts SET confirmed=max(coalesce(confirmed,0),?) WHERE mid=?", (int(confirmed), mid))
    if confirmed:
        finished = db.execute(
            "SELECT ticket FROM inbox WHERE mid=? AND state IN ('done','linked','dead_letter')", (event["message_id"],)
        ).fetchone()
        if finished:
            finish_typing(db, finished[0])


def _send_reaction(mid, emoji):
    with feishu_direct.operation_budget("unkeyed_write", 4, cli_fallback=True) as operation:
        client = feishu_direct.get_default_client()
        if client:
            try:
                client.add_reaction(mid, emoji)
                return "confirmed"
            except feishu_direct.DirectRejected:
                return "rejected"
            except (feishu_direct.DirectUnavailable, feishu_direct.CircuitOpen):
                if not operation.remaining:
                    return "uncertain"
            except (feishu_direct.DirectFeishuError, OSError, subprocess.SubprocessError, ValueError):
                return "uncertain"
        try:
            progress.request(
                lark(
                    "im",
                    "reactions",
                    "create",
                    "--message-id",
                    mid,
                    "--data",
                    json.dumps({"reaction_type": {"emoji_type": emoji}}, separators=(",", ":")),
                ),
                environment(),
                timeout=3,
            )
            return "confirmed"
        except progress.Rejected:
            return "rejected"
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            return "uncertain"


def react(mid, emoji, *, db=None, reconcile_first=False):
    if db is None:
        with contextlib.closing(open_bridge()) as writer:
            return react(mid, emoji, db=writer, reconcile_first=reconcile_first)
    with ticket_guard(db, "reaction:" + mid + ":" + emoji, blocking=False) as acquired:
        if not acquired:
            return False
        with db:
            reaction_receipt_schema(db)
            row = db.execute("SELECT state FROM reaction_receipts WHERE mid=? AND emoji=?", (mid, emoji)).fetchone()
        if row == ("confirmed",):
            return True
        if row == ("uncertain",) or (row is None and reconcile_first):
            try:
                existing = lookup_bot_reaction(mid, emoji)
            except (OSError, ValueError, TypeError, KeyError, RuntimeError, subprocess.SubprocessError):
                return False
            if existing:
                with db:
                    db.execute("INSERT OR REPLACE INTO reaction_receipts VALUES (?,?,'confirmed')", (mid, emoji))
                return True
        if row is not None and row != ("rejected",):
            return False
        with db:
            db.execute("INSERT OR REPLACE INTO reaction_receipts VALUES (?,?,'uncertain')", (mid, emoji))
        state = _send_reaction(mid, emoji)
        with db:
            db.execute("UPDATE reaction_receipts SET state=? WHERE mid=? AND emoji=?", (state, mid, emoji))
        return state == "confirmed"


def acknowledge_queued(db, event, cfg):
    if _runtime_wake is None:
        return acknowledge(db, event, cfg)
    receipt_schema(db)
    if db.execute(
        """SELECT 1 FROM receipts WHERE mid=? AND (confirmed=1 OR attempted>?)""",
        (event["message_id"], time.time_ns() // 1_000_000 - 4000),
    ).fetchone():
        return

    def send():
        with resident_bridge() as conn:
            acknowledge(conn, event, cfg)

    with contextlib.suppress(IntakeBusy):
        _acks.submit(send)


def clear_typing(db, ticket):
    receipt_schema(db)
    origin = db.execute(
        """SELECT inbox.mid FROM inbox JOIN receipts USING(mid)
                           WHERE inbox.ticket=? AND inbox.state IN ('done','linked','dead_letter')""",
        (ticket,),
    ).fetchone()
    if not origin:
        return
    mid = origin[0]
    client = feishu_direct.get_default_client()
    if client:
        try:
            reaction_id = find_typing_reaction(lambda token: client.list_reactions(mid, page_token=token))
        except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError, KeyError, TypeError, ValueError):
            pass
        else:
            if reaction_id:
                client.delete_reaction(mid, reaction_id)
            return
    args = lark("im", "reactions", "list", "--message-id", mid, "--reaction-type", "Typing", "--page-size", "50")

    def list_cli(token):
        page_args = ["--page-token", token] if token else []
        raw = feishu_direct.cli_check_output(args + page_args, environment(), timeout=5)
        page = json.loads(raw)
        if page.get("ok") is not True:
            raise ValueError("飞书未确认表情查询")
        return page["data"]

    reaction_id = find_typing_reaction(list_cli)
    if reaction_id:
        remove = lark("im", "reactions", "delete", "--message-id", mid, "--reaction-id", reaction_id)
        result = feishu_direct.cli_check_output(remove, environment(), timeout=5)
        if json.loads(result).get("ok") is not True:
            raise ValueError("飞书未确认撤除表情")


def lookup_bot_reaction(mid, emoji):
    client = feishu_direct.get_default_client()
    if client:
        try:
            return find_typing_reaction(lambda token: client.list_reactions(mid, emoji, page_token=token), emoji)
        except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError, KeyError, TypeError, ValueError):
            pass
    args = lark("im", "reactions", "list", "--message-id", mid, "--reaction-type", emoji, "--page-size", "50")

    def list_cli(token):
        page_args = ["--page-token", token] if token else []
        return progress.request(args + page_args, environment(), timeout=5)

    return find_typing_reaction(list_cli, emoji)


def find_typing_reaction(list_page, emoji="Typing"):
    seen_tokens = set()
    token = None
    while True:
        data = list_page(token)
        for reaction in data["items"]:
            operator = reaction.get("operator") or {}
            if (
                operator.get("operator_type") == "app"
                and operator.get("operator_id") == APP
                and (reaction.get("reaction_type") or {}).get("emoji_type") == emoji
            ):
                reaction_id = reaction["reaction_id"]
                if not isinstance(reaction_id, str) or not reaction_id:
                    raise ValueError("缺少 Pika 的 Typing 表情记录 ID")
                return reaction_id
        if not data.get("has_more"):
            return None
        token = data["page_token"]
        if not isinstance(token, str) or not token or token in seen_tokens:
            raise ValueError("飞书表情分页失效")
        seen_tokens.add(token)


def remember_thread(db, chat, mid, root):
    # Read only the previously verified original message, never the whole thread.
    db.commit()
    try:
        path = "/open-apis/im/v1/messages/" + mid
        client = _reply_direct_client()
        if client is None:
            read = subprocess.run(
                lark("api", "GET", path, "--params", '{"user_id_type":"open_id"}'),
                env=environment(),
                capture_output=True,
                timeout=4,
                check=True,
            )
            data = json.loads(read.stdout)["data"]
        else:
            data = client._request_json("GET", path + "?user_id_type=open_id", None, timeout=4)
        origin = data["items"][0]
        thread = origin["thread_id"]
        if origin["message_id"] == mid and origin["chat_id"] == chat and origin["sender"]["id"] == OWNER and thread:
            conversation.activate(db, dict(chat_id=chat, message_id=mid, thread_id=thread))
            db.execute("INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)", (chat, thread, root))
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError, feishu_direct.DirectFeishuError):
        pass


def preclaim_schema(db):
    db.execute("CREATE INDEX IF NOT EXISTS inbox_state ON inbox(state)")
    db.execute("""CREATE TABLE IF NOT EXISTS preclaim_dispatch(
        ticket TEXT PRIMARY KEY, payload TEXT NOT NULL, delivered INTEGER DEFAULT 0,
        legacy_read INTEGER DEFAULT 0)""")
    db.execute("""CREATE INDEX IF NOT EXISTS preclaim_pending ON preclaim_dispatch(delivered, ticket)
        WHERE delivered=0""")
    db.execute("""CREATE TRIGGER IF NOT EXISTS clear_preclaim AFTER UPDATE OF state ON inbox
        WHEN NEW.state IN ('done','linked','await_choice','owner_only')
        BEGIN DELETE FROM preclaim_dispatch WHERE ticket=NEW.ticket; END""")
    db.execute("""CREATE TABLE IF NOT EXISTS switch_requests(ticket TEXT PRIMARY KEY,
               target_ticket TEXT,result TEXT)""")


class DispatchTransaction(contextlib.nullcontext):
    """Let the caller commit fastpath's BEGIN IMMEDIATE together with its dispatch record."""

    def __init__(self, db):
        super().__init__(self)
        self.execute = db.execute


def shortcut_command(event):
    words = event["content"].strip().lower().split(maxsplit=1)
    return words[0] if words else ""


def inbox_lark(args):
    return {"ok": True, "data": progress.request(lark(*args), environment())}


def approval_lark(args):
    try:
        return inbox_lark(args)
    except progress.Rejected as exc:
        raise approval_cards.ExplicitRejectionError(str(exc)) from exc


def inbox_context_text(context):
    evidence = {
        "来源": context["source_key"],
        "原始事件": context["events"],
        "期间新增消息": context["latest_messages"],
        "历史卡片评论": context["comments"],
    }
    draft_instruction = ""
    if "approved_draft_text" in context:
        evidence = {"主人最新核准正文": context["approved_draft_text"], **evidence}
        draft_instruction = "核实唯一收件目标后，以「主人最新核准正文」字段的完整内容为准发出。\n"
    return (
        f"收件箱卡片 · {context['title']}\n{context['summary']}\n\n"
        "以下是待核实的来源资料。以主人本次操作为准，在本卡片话题内回复。\n"
        + draft_instruction
        + json.dumps(evidence, ensure_ascii=False, indent=2)
    )


def serve_inbox_comment(db, ticket, event, loc, *, routing=None):
    root = next(
        (
            mid
            for mid in (loc[2], event.get("root_id"), event.get("reply_to"))
            if isinstance(mid, str) and delivery.MESSAGE_ID.fullmatch(mid)
        ),
        None,
    )
    if (
        event["chat_id"] != inbox_cards.INBOX_CHAT_ID
        or event["sender_id"] != OWNER
        or event["message_type"] != "text"
        or not root
        or event.get("_inbox_button")
        or event.get("_totem_retrigger")
    ):
        return False
    request_id = "comment:" + event["message_id"]
    with contextlib.closing(inbox_cards.open_db()) as ndb:
        pending = inbox_cards.pending_takeovers(ndb, request_id)
        if event.get("_inbox_handoff"):
            if pending:
                inbox_cards.finish_takeover(ndb, request_id)
            return False
        receipt = db.execute("SELECT 1 FROM progress_posts WHERE ticket=? AND kind='inbox-light'", (ticket,)).fetchone()
        context = pending[0][1] if pending else None
        if not receipt and context is None:
            card = inbox_cards.get_card_by_message(ndb, root)
            if not card or card["message_id"] != root:
                return False
            if card["status"] not in ("active", "snoozed"):
                if not event.get("_archive_context"):
                    event.update(
                        _archive_context=True,
                        _progress_reply_to=root,
                        content=event["content"]
                        + "\n\n已归档卡片背景（只读）\n"
                        + card["title"]
                        + "\n"
                        + card["summary"],
                    )
                    with db:
                        db.execute("UPDATE inbox SET event=? WHERE ticket=?", (json.dumps(event), ticket))
                return False
            comment = event["content"]
            switch = comment_model_switch(event, ticket=ticket, routing=routing)
            if switch:
                verdict = {"decision": "escalate_to_orca"}
            elif routing is None:
                verdict = inbox_cards.classify_card_comment(card, comment)
            else:
                verdict = routing.result(ticket, inbox_cards.classify_card_comment, card, comment)
            if verdict["decision"] == "light_discuss":
                updated = inbox_cards.record_card_comment(
                    ndb,
                    card["card_id"],
                    comment,
                    updated_summary=verdict.get("updated_summary"),
                    comment_id=event["message_id"],
                    lark_runner=inbox_lark,
                )
                if not updated:
                    return False
                if verdict.get("reply"):
                    progress.prepare(db, ticket, [("inbox-light", verdict["reply"])])
                    receipt = True
            else:
                context = inbox_cards.build_takeover_context(
                    ndb,
                    card["card_id"],
                    trigger_comment=comment,
                    request_id=request_id,
                    switch=switch,
                    lark_runner=inbox_lark,
                )
                if context is None:
                    return False
        if context is not None:
            queue_inbox_takeover(db, ndb, request_id, context, comment_event=event)
            return False
    if receipt:
        with db:
            acknowledge_message(db, ticket, event, "inbox-light")
    with db:
        db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (ticket,))
    finish_typing(db, ticket)
    return True


MEMORY_SKILL_TIPS = (
    "飞书消息与文档 · 查历史优先走 lark-brain",
    "论文查找与精读 · paper-search、paper-lens",
    "桌面文件与项目 · 先查工作区索引",
    "跨项目跟进 · 在 Orca 事项里查任务和交付进度",
)
CONTROL_ACTIVE_STATES = ("preprocessing", "intake", "queued", "claimed", "await_choice")
CONTROL_GROUP_LABELS = {k: v for k, v in ((inbox_cards.INBOX_CHAT_ID, "情报匣"), (COMMAND_CHAT, "指挥舱")) if k}
CONTROL_EFFORT_LABELS = {"low": "低", "medium": "中", "high": "高", "xhigh": "极高"}


def collect_live_status(db):
    return card_callbacks.collect_live_status(sys.modules[__name__], db)


def recent_control_memories(path, limit):
    return card_callbacks.recent_control_memories(sys.modules[__name__], path, limit)


def control_tasks(db, event, *, ticket=None):
    return card_callbacks.control_tasks(sys.modules[__name__], db, event, ticket=ticket)


def control_model_context(db, event):
    return card_callbacks.control_model_context(sys.modules[__name__], db, event)


def control_view_card(db, event, intent, view=None):
    return card_callbacks.control_view_card(sys.modules[__name__], db, event, intent, view)


def replace_control_card(mid, card):
    return card_callbacks.replace_control_card(sys.modules[__name__], mid, card)


def remember_control_origin(db, mid, event):
    return card_callbacks.remember_control_origin(sys.modules[__name__], db, mid, event)


def send_control_view(db, ticket, event, card):
    return card_callbacks.send_control_view(sys.modules[__name__], db, ticket, event, card)


def record_shortcut_history(db, event, command, summary, *, ticket=None):
    return card_callbacks.record_shortcut_history(
        sys.modules[__name__],
        db,
        event,
        command,
        summary,
        ticket=ticket,
    )


def complete_shortcut(db, ticket, *, event=None, command=None, summary=None):
    return card_callbacks.complete_shortcut(
        sys.modules[__name__],
        db,
        ticket,
        event=event,
        command=command,
        summary=summary,
    )


def schedule_typing_cleanup(db, ticket):
    if _runtime_wake is None:
        finish_typing(db, ticket)
    else:

        def clear():
            with contextlib.closing(open_bridge()) as conn:
                finish_typing(conn, ticket)

        _acks.submit(clear)


def refresh_control_atlas(mid):
    return card_callbacks.refresh_control_atlas(sys.modules[__name__], mid)


def schedule_bridge_restart(delay=1.0):
    uid = os.getuid()

    def _deferred():
        time.sleep(delay)
        try:
            subprocess.run(
                ["launchctl", "kickstart", "-k", f"gui/{uid}/local.pika.feishu"],
                capture_output=True,
                text=True,
                timeout=8,
                check=False,
            )
        except Exception:
            pass

    threading.Thread(target=_deferred, daemon=True, name="restart-bridge").start()


def restart_services(target):
    labels = {
        "bridge": ("local.pika.feishu",),
        "sentinel": ("local.pika.sentinel",),
        "all": ("local.pika.feishu", "local.pika.sentinel"),
    }.get(target)
    if not labels:
        return False, "仅支持重启 bridge、sentinel 或 all。", False
    uid = os.getuid()

    def _kick(label):
        return (
            subprocess.run(
                ["launchctl", "kickstart", "-k", f"gui/{uid}/{label}"],
                capture_output=True,
                text=True,
                timeout=8,
                check=False,
            ).returncode
            == 0
        )

    if "local.pika.feishu" in labels:
        others = [lbl for lbl in labels if lbl != "local.pika.feishu"]
        failed = [lbl for lbl in others if not _kick(lbl)]
        if failed:
            return False, f"已安排重启 bridge，但 {', '.join(failed)} 重启失败。", True
        return True, f"已安排平滑重启 {target}，预计 2–3 秒恢复。", True
    ok = all(_kick(lbl) for lbl in labels)
    return (True, f"已重启 {target}。", False) if ok else (False, f"重启 {target} 失败，请检查 launchd 状态。", False)


def handle_memory_command(arg, *, memory_path=None):
    match = re.match(r"^(查|删)\s*(\S[\s\S]*)$", (arg or "").strip())
    if not match:
        return False, "用法：/memory 查 <关键词> 或 /memory 删 <关键词>"
    action, query = match.group(1), match.group(2).strip()
    path = Path(memory_path) if memory_path else (HOME / "MEMORY.md")
    if not path.is_file():
        return False, "未找到 MEMORY.md。"
    lines = [
        line.strip()
        for line in path.read_text(encoding="utf-8", errors="ignore").splitlines()
        if line.strip().startswith("- ")
    ]
    q_low = query.casefold()
    matched = [line for line in lines if q_low in line.casefold()]

    def _safe_excerpt(line, limit=100):
        raw = line[2:].split(" · from:", 1)[0].strip()
        return control_status.display_text(strip_markdown_for_plain_text(raw), limit) or raw[:limit]

    if action == "查":
        if not matched:
            return True, f"未找到包含「{query}」的记忆。"
        shown = "\n".join(f"{idx}. {_safe_excerpt(line, 120)}" for idx, line in enumerate(matched[:8], 1))
        extra = f"\n（共命中 {len(matched)} 条，仅显示前 8 条）" if len(matched) > 8 else ""
        return True, f"匹配到 {len(matched)} 条记忆：\n{shown}{extra}"
    if not matched:
        return False, f"未找到包含「{query}」的记忆，未做删除。"
    if len(matched) > 1:
        shown = "\n".join(f"{idx}. {_safe_excerpt(line, 80)}" for idx, line in enumerate(matched[:5], 1))
        return False, f"命中 {len(matched)} 条记忆，请提供更精确关键词避免误删：\n{shown}"
    fact = matched[0][2:].strip()
    proc = subprocess.run(
        [windows.ORCA, "bot", "memory", "forget", "--bot", "pika", "--fact", fact],
        cwd=str(HOME),
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    if proc.returncode != 0:
        return False, "删除记忆失败，请稍后重试。"
    return True, f"已移除记忆：{_safe_excerpt(matched[0], 100)}"


def resolve_current_topic_window(db, event, *, ticket=None):
    windows.schema(db)
    conversation.schema(db)
    group = event["chat_type"] == "group"
    room = event["chat_type"] + "/" + event["chat_id"]
    loc = conversation.location(db, event, OWNER_SCOPE)
    candidate_rooms = [room]
    if group and loc[2]:
        candidate_rooms.insert(0, room + "/delegated/" + loc[2])
    marker = None
    for candidate_room in candidate_rooms:
        marker = windows._anchor(db, candidate_room, event, group=group)
        if marker:
            break
    if not marker and ticket:
        marker = windows.ticket_marker(db, ticket)
    if not marker and windows._has_table(db, "resume_pins"):
        pin = db.execute(
            """SELECT rp.marker FROM resume_pins rp JOIN rooms r USING(marker)
               WHERE rp.chat IN (?,?) AND NULLIF(r.session,'') IS NOT NULL
               ORDER BY (rp.chat=?) DESC, rp.pinned_at DESC LIMIT 1""",
            (candidate_rooms[0], room, candidate_rooms[0]),
        ).fetchone()
        marker = pin[0] if pin else None
    if not marker and group and loc[2]:
        row = db.execute(
            """SELECT r.marker FROM routes rt JOIN rooms r USING(marker) LEFT JOIN work w USING(ticket)
               WHERE (r.room=? OR (r.room=? AND (w.scope=? OR (w.scope=? AND w.mid=?))))
               AND NOT EXISTS(SELECT 1 FROM private_sessions p WHERE p.session=r.session)
               ORDER BY rt.created DESC, rt.rowid DESC LIMIT 1""",
            (room + "/delegated/" + loc[2], room, loc[0], loc[1], loc[2]),
        ).fetchone()
        marker = row[0] if row else None
    if not marker:
        recent = windows.list_chat_windows(db, event["chat_type"], event["chat_id"], limit=1)
        marker = recent[0]["marker"] if recent else None
    if not marker:
        return None, None, None
    row = db.execute("SELECT session, title FROM rooms WHERE marker=?", (marker,)).fetchone()
    return (marker, row[0], row[1]) if row else (None, None, None)


def _valid_origin_dict(parsed):
    if not isinstance(parsed, dict) or not parsed.get("message_id") or not parsed.get("chat_id"):
        return False
    text = str(parsed.get("content") or "").strip()
    if parsed.get("message_type", "text") == "text" and (not text or text.startswith("/")):
        return False
    return True


def reconstruct_ticket_origin(db, target_ticket):
    row = db.execute("SELECT mid, event FROM inbox WHERE ticket=?", (target_ticket,)).fetchone()
    if row and row[1]:
        try:
            parsed = json.loads(row[1])
            if _valid_origin_dict(parsed):
                return parsed
        except ValueError:
            pass
    if windows._has_table(db, "progress_cards"):
        progress_columns(db)
        card_row = db.execute("SELECT task_origin FROM progress_cards WHERE ticket=?", (target_ticket,)).fetchone()
        if card_row and card_row[0]:
            try:
                parsed = json.loads(card_row[0])
                if _valid_origin_dict(parsed):
                    return parsed
            except ValueError:
                pass
    work_row = (
        db.execute("SELECT mid, scope, created, question FROM work WHERE ticket=?", (target_ticket,)).fetchone()
        if windows._has_table(db, "work")
        else None
    )
    if not work_row:
        return None
    w_mid, w_scope, w_created, w_question = work_row
    text = str(w_question or "").strip()
    if not text or text.startswith("/"):
        return None
    origin_row = (
        db.execute("SELECT sender, chat, chat_type FROM fastpath_origins WHERE ticket=?", (target_ticket,)).fetchone()
        if windows._has_table(db, "fastpath_origins")
        else None
    )
    chat_type = chat_id = root_id = sender = None
    if origin_row:
        sender, chat_id, chat_type = origin_row
    if w_scope:
        try:
            parts = json.loads(w_scope)
            if isinstance(parts, list) and parts:
                chat_type = chat_type or parts[0]
                if parts[0] == "group" and len(parts) >= 2:
                    chat_id = chat_id or parts[1]
                    if len(parts) >= 3 and parts[2]:
                        root_id = parts[2]
                elif parts[0] == "p2p":
                    chat_id = chat_id or OWNER_DM_CHAT
                    sender = sender or (parts[1] if len(parts) >= 2 else OWNER)
        except ValueError:
            pass
    mid = w_mid or (row[0] if row else None)
    if not (chat_type and chat_id and mid):
        return None
    rebuilt = {
        "type": EVENT,
        "chat_type": chat_type,
        "chat_id": chat_id,
        "sender_type": "user",
        "sender_id": sender or OWNER,
        "message_type": "text",
        "message_id": mid,
        "content": text,
        "create_time": str(w_created or (time.time_ns() // 1_000_000)),
    }
    if root_id and chat_type == "group":
        rebuilt["root_id"] = root_id
    return rebuilt


def _resolve_retry_target(db, ticket, event, loc):
    reply_mid = event.get("reply_to")
    if isinstance(reply_mid, str) and delivery.MESSAGE_ID.fullmatch(reply_mid):
        for sql in (
            "SELECT ticket FROM sent_messages WHERE message_id=? AND chat_id=? LIMIT 1",
            "SELECT c.ticket FROM progress_cards c JOIN work w USING(ticket) WHERE c.card=? AND w.scope=? LIMIT 1",
            "SELECT p.ticket FROM progress_posts p JOIN work w USING(ticket) WHERE p.mid=? AND w.scope=? LIMIT 1",
            "SELECT i.ticket FROM inbox i JOIN work w USING(ticket) WHERE i.mid=? AND w.scope=? LIMIT 1",
        ):
            params = (reply_mid, event["chat_id"]) if "sent_messages" in sql else (reply_mid, loc[0])
            row = db.execute(sql, params).fetchone()
            if row and row[0] != ticket:
                origin = reconstruct_ticket_origin(db, row[0])
                if origin and origin.get("chat_id") == event["chat_id"]:
                    return row[0], origin
    marker = windows.ticket_marker(db, ticket)
    if not marker:
        _, marker, _, _, _ = control_model_context(db, event)
    parent = switch_parent(db, ticket, event, loc, marker)
    if parent and parent[0] != ticket:
        origin = reconstruct_ticket_origin(db, parent[0])
        if origin and origin.get("chat_id") == event["chat_id"]:
            return parent[0], origin
    if event["chat_type"] == "group":
        rows = db.execute(
            """SELECT w.ticket FROM work w WHERE w.ticket!=? AND w.parent IS NULL
               AND (w.scope=? OR (w.scope=? AND w.mid=?))
               ORDER BY w.created DESC, w.rowid DESC LIMIT 15""",
            (ticket, loc[0], loc[1], loc[2]),
        ).fetchall()
    else:
        rows = db.execute(
            """SELECT w.ticket FROM work w WHERE w.ticket!=? AND w.parent IS NULL
               AND json_extract(w.scope,'$[0]')='p2p'
               ORDER BY w.created DESC, w.rowid DESC LIMIT 15""",
            (ticket,),
        ).fetchall()
    for (cand_ticket,) in rows:
        origin = reconstruct_ticket_origin(db, cand_ticket)
        if origin and origin.get("chat_id") == event["chat_id"]:
            return cand_ticket, origin
    return None, None


def _default_retry_model(db, origin_ticket, origin, event, loc):
    if origin.get("_progress_retry_model"):
        return origin["_progress_retry_model"]
    pref = ticket_model_preference(db, origin_ticket, origin, loc)
    if pref and pref.get("model"):
        agent = pref.get("agent") or next(
            (entry[0] for entry in model_switch._MODELS.values() if entry[1] == pref["model"]),
            windows.QUICK_AGENT,
        )
        return {"agent": agent, "model": pref["model"], "effort": pref.get("effort") or windows.QUICK_EFFORT}
    _, _, cur_model, cur_effort, _ = control_model_context(db, event)
    if cur_model:
        agent = next(
            (entry[0] for entry in model_switch._MODELS.values() if entry[1] == cur_model),
            windows.QUICK_AGENT,
        )
        return {"agent": agent, "model": cur_model, "effort": cur_effort or windows.QUICK_EFFORT}
    return dict(model_switch.DEFAULT_ROUTE)


RETRY_STOP_UNCONFIRMED = "暂未确认原任务已停止，请稍后再点换模型重试。"


def queue_slash_retry(db, ticket, event, model_arg="", *, explicit_origin_ticket=None):
    windows.schema(db)
    conversation.schema(db)
    progress.schema(db)
    choices.schema(db)
    progress_columns(db)
    sent_schema(db)
    stamp = str(event.get("create_time") or (time.time_ns() // 1_000_000))
    eval_event = dict(event, create_time=stamp)
    with db:
        loc = conversation.location(db, eval_event, OWNER_SCOPE)
    origin_ticket = explicit_origin_ticket
    origin = reconstruct_ticket_origin(db, origin_ticket) if origin_ticket else None
    if origin is None:
        origin_ticket, origin = _resolve_retry_target(db, ticket, eval_event, loc)
    if not origin or not origin_ticket:
        return False, "当前话题没有可重试的上一条任务。"
    label = ""
    if model_arg:
        model = model_switch.parse_switch_request("切换到 " + model_arg, sender_id=OWNER, allow_llm=False)
        if not model:
            return False, f"无法识别重试模型：{model_arg}"
        retry_model = {key: model[key] for key in ("agent", "model", "effort")}
        label = f"（{model['label']}）"
    else:
        retry_model = _default_retry_model(db, origin_ticket, origin, eval_event, loc)
    new_ticket = secrets.token_hex(24)
    new_mid = "om_" + progress.digest("slash-retry:" + ticket)
    original_mid = origin.get("_original_message_id", origin["message_id"])
    incoming = {
        k: v
        for k, v in origin.items()
        if k
        not in (
            "_control_mid",
            "_control_view",
            "_control_stop_ticket",
            "_control_stop_page",
            "_control_model_marker",
            "_inbox_button",
            "_inbox_switch",
            "_inline_switch",
        )
    }
    incoming.update(
        message_id=new_mid,
        create_time=str(time.time_ns() // 1_000_000),
        _progress_reply_to=origin.get("_progress_reply_to") or original_mid,
        _original_message_id=original_mid,
        _progress_retry_model=retry_model,
    )
    if origin.get("chat_type") == "group":
        incoming["root_id"] = origin.get("root_id") or origin.get("_verified_topic") or original_mid
    with ticket_guard(db, origin_ticket):
        if not db.execute("SELECT 1 FROM inbox WHERE mid=?", (new_mid,)).fetchone():
            if not stop_before_retry(db, origin_ticket):
                return False, RETRY_STOP_UNCONFIRMED
            with db:
                progress_monitor.invalidate_recovery(sys.modules[__name__], db, origin_ticket)
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                    (new_ticket, new_mid, json.dumps(incoming, ensure_ascii=False)),
                )
                conversation.register(db, new_ticket, incoming, OWNER_SCOPE)
    if _runtime_wake:
        _runtime_wake.set()
    return True, f"已提交重试上一条任务{label}。"


def serve_shortcut(db, ticket, event, *, routing=None):
    text = event["content"].strip()
    if mentioned(event):
        text = re.sub(r"^@(?:_user_\d+|Pika)\s*", "", text, flags=re.I)
    if not text.startswith("/"):
        return False
    if event["sender_id"] != OWNER:
        if not slash_router.is_control(text):
            return False
        complete_shortcut(db, ticket)
        return True
    if routing is None:
        intent = slash_router.parse_slash_command(text, sender_is_owner=True)
    else:
        # The router calls this hook only after all deterministic aliases have missed.
        fuzzy = []
        intent = slash_router.parse_slash_command(
            text, sender_is_owner=True, llm_guess_fn=lambda name, arg: fuzzy.append((name, arg))
        )
        if fuzzy:
            intent = routing.result(ticket, slash_router.parse_slash_command, text, sender_is_owner=True)
    inline = slash_router.parse_inline_directives(text) if intent is None else None
    if inline and (inline.model_alias or inline.effort):
        spec = "切换到 " + " ".join(filter(None, (inline.model_alias, inline.effort)))
        target = model_switch.parse_switch_request(spec, sender_id=OWNER, allow_llm=False)
        if not target:
            raise ValueError("无法识别本次模型或推理档位")
        event.update(
            _inline_switch=dict(target, scope="task", pure_switch=False, remainder=inline.cleaned_text),
            content=inline.cleaned_text,
        )
        with db:
            db.execute("UPDATE inbox SET event=? WHERE ticket=?", (json.dumps(event), ticket))
        return False
    mid = event.get("_control_mid")
    owner_private = event["chat_type"] == "p2p" and event["chat_id"] == OWNER_DM_CHAT
    if mid and intent and intent.command == "stop" and not intent.argument:
        target = event.get("_control_stop_ticket")
        if target:
            tasks = control_tasks(db, event, ticket=target)
            success = bool(tasks and interrupt_ticket(db, target, "主人已要求停止本项任务。"))
            if success:
                task = tasks[0]
                text = f"已停止：[{task['where']}] {task['title']}"
            else:
                text = "这项任务已结束或不在当前操作范围。"
            card = control_cards.build_control_result_card(text, success=success)
        else:
            tasks = control_tasks(db, event)
            last_page = max(0, (len(tasks) - 1) // control_cards.STOP_PAGE_SIZE)
            card = control_cards.build_stop_selector_card(tasks, min(event.get("_control_stop_page", 0), last_page))
        replace_control_card(mid, card)
        complete_shortcut(db, ticket, event=event, command="stop", summary=text if target else "已显示待停止任务列表。")
        return True
    memory_home = intent and intent.command == "memory" and text.casefold() == "/memory"
    if intent and intent.command == "memory" and not owner_private:
        text = (
            "请在 Pika 私聊中使用 /memory 查看记忆与技能。"
            if memory_home
            else "请在 Pika 私聊中使用 /memory 查/删记忆。"
        )
        if mid:
            replace_control_card(mid, control_cards.build_control_result_card(text, success=False))
        else:
            notice(event, text, "memory-private")
        complete_shortcut(db, ticket, event=event, command="memory", summary=text)
        return True
    view = event.get("_control_view", "recent") if memory_home else None
    if view == "atlas" and mid:
        replace_control_card(
            mid,
            control_cards.build_control_result_card("正在刷新 Orca 工作区和本地文件索引。", pending=True, back=False),
        )
        _callbacks.submit(refresh_control_atlas, mid)
        complete_shortcut(db, ticket, event=event, command="memory", summary="正在刷新 Orca 工作区和本地文件索引。")
        return True
    if intent and (intent.needs_picker or (owner_private and intent.command == "status" and mid)):
        card = control_view_card(db, event, intent, view)
        send_control_view(db, ticket, event, card)
        complete_shortcut(db, ticket, event=event, command=intent.command, summary=card["header"]["title"]["content"])
        return True
    if intent and intent.command in ("status", "catchup") and event["chat_type"] == "group":
        scope = conversation.location(db, event, OWNER_SCOPE)
        if intent.command == "status":
            pending = conversation.lookup(db, scope, event["message_id"], pending=True)
            answer = "本话题有 %d 项正在处理。" % len(pending)
        else:
            rows = conversation.lookup(db, scope, event["message_id"])
            answer = (
                "\n".join(str(row.get("question", ""))[:160] for row in rows[-5:]).strip()
                or "本话题还没有已记录的对话。"
            )
        if mid:
            replace_control_card(mid, control_cards.build_control_result_card(answer))
        else:
            notice(event, answer, intent.command)
        complete_shortcut(db, ticket, event=event, command=intent.command, summary=answer)
        return True
    if intent and intent.command in (
        "footer",
        "focus",
        "watch",
        "new",
        "stop",
        "model",
        "reasoning",
        "restart",
        "title",
        "resume",
        "memory",
        "retry",
    ):
        command = intent.command
        if command in ("model", "reasoning"):
            event["_switch_shortcut"] = {"command": command, "content": event["content"]}
            event["content"] = "切换到 " + intent.argument
            with db:
                db.execute("UPDATE inbox SET event=? WHERE ticket=?", (json.dumps(event), ticket))
            return False
        success = True
        restart_bridge = False
        if command == "new" and owner_private:
            windows.open_window_for_target(
                db,
                room="p2p/" + event["chat_id"],
                title="新话题",
                stamp=int(event["create_time"]),
                marker=progress.digest("control-new:" + ticket)[:24],
            )
            text = "已打开新话题，可以直接发送下一条消息。"
        elif command == "footer":
            slash_router.FooterPreferences(PRIVATE / "footer.sqlite").set_enabled(
                "chat:" + event["chat_id"], intent.argument == "on"
            )
            text = "已开启回复底栏。" if intent.argument == "on" else "已关闭回复底栏。"
        elif command == "focus":
            from tools import open_loops

            open_loops.handle_focus_command(inbox_cards.LOOPS_DB, "/focus " + intent.argument)
            text = "已开启专注 " + intent.argument + "。"
        elif command == "watch":
            from tools import open_loops

            open_loops.add_loop(
                inbox_cards.LOOPS_DB,
                kind="waiting_reply",
                chat_id=event["chat_id"],
                source_message_id=event.get("reply_to") or progress.reply_message_id(event),
                topic_summary=intent.argument,
                allow_excluded=True,
                context={"explicit_watch": True},
            )
            text = "已开始跟进：" + intent.argument
        elif command == "stop":
            choices.schema(db)
            loc = conversation.location(db, event, OWNER_SCOPE)
            marker = windows.ticket_marker(db, ticket)
            if event["chat_type"] == "p2p" and not marker:
                marker = windows.route(db, ticket, event, owner_id=OWNER)
            parent = switch_parent(db, ticket, event, loc, marker)
            if parent and parent[3] != "done" and interrupt_ticket(db, parent[0], "主人已要求停止本项任务。"):
                text = "已取消这项任务。"
            else:
                text = "当前话题没有正在执行的任务。"
        elif command == "restart":
            success, text, restart_bridge = restart_services(intent.argument)
        elif command == "title":
            new_title = " ".join((intent.argument or "").split())[:60]
            marker, session, _ = resolve_current_topic_window(db, event, ticket=ticket)
            if marker and new_title:
                stored_title = (
                    new_title
                    if event["chat_type"] != "p2p" or new_title.startswith("飞书私聊")
                    else "飞书私聊 · " + new_title
                )
                with db:
                    db.execute("UPDATE rooms SET title=? WHERE marker=?", (stored_title, marker))
                if session:
                    try:
                        windows.cli("chat", "rename", "--session", session, "--name", stored_title)
                    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError):
                        pass
                text = f"已将当前话题标题改为：{new_title}"
            else:
                success, text = False, "当前还没有已绑定的话题窗口，发送首条消息后再改标题。"
        elif command == "resume":
            query = (intent.argument or "").strip()
            windows.schema(db)
            rows = windows.list_chat_windows(db, event["chat_type"], event["chat_id"], limit=20)
            chosen = None
            if query.isdigit():
                idx = int(query) - 1
                if 0 <= idx < len(rows):
                    chosen = rows[idx]
            if chosen is None and query:
                q_low = query.casefold()
                for item in rows:
                    raw_title = (item.get("title") or "").removeprefix("飞书私聊 · ")
                    display = control_status.display_text(raw_title, 28)
                    if (
                        q_low == raw_title.casefold()
                        or q_low == display.casefold()
                        or q_low in (item.get("title") or "").casefold()
                        or q_low in raw_title.casefold()
                        or q_low in (item.get("brief") or "").casefold()
                        or item["marker"].startswith(query)
                    ):
                        chosen = item
                        break
            if chosen:
                now_ms = time.time_ns() // 1_000_000
                base_room = ("p2p/" if event["chat_type"] == "p2p" else "group/") + event["chat_id"]
                windows.pin_resume(db, base_room, chosen["marker"], now_ms)
                if event["chat_type"] == "group":
                    loc = conversation.location(db, event, OWNER_SCOPE)
                    if loc[2]:
                        windows.pin_resume(db, base_room + "/delegated/" + loc[2], chosen["marker"], now_ms)
                label = (chosen.get("title") or chosen["marker"]).removeprefix("飞书私聊 · ")
                text = f"已切回话题「{label}」，下一条消息将继续在该窗口处理。"
            else:
                success, text = False, f"未找到匹配「{query}」的历史话题。"
        elif command == "memory":
            if not owner_private:
                success, text = False, "请在 Pika 私聊中使用 /memory 查/删记忆。"
            else:
                success, text = handle_memory_command(intent.argument)
        elif command == "retry":
            success, text = queue_slash_retry(db, ticket, event, intent.argument)
        else:
            text = "请在私聊中使用 /new。"
            success = False
        if mid:
            replace_control_card(mid, control_cards.build_control_result_card(text, success=success))
        else:
            notice(event, text, "slash")
        complete_shortcut(db, ticket, event=event, command=command, summary=text)
        if restart_bridge:
            schedule_bridge_restart()
        return True
    if (
        event["chat_type"] != "p2p"
        or event["chat_id"] != OWNER_DM_CHAT
        or event["sender_id"] != OWNER
        or event["message_type"] != "text"
        or not shortcut_command(event).startswith("/")
    ):
        return False
    row = db.execute("SELECT body FROM progress_posts WHERE ticket=? AND kind='instant'", (ticket,)).fetchone()
    if not row:
        # Intake commands should not count themselves among the owner's pending tasks.
        with db:
            db.execute("UPDATE inbox SET state='intake' WHERE ticket=? AND state='queued'", (ticket,))
        answer = fastpath.handle_instant_action(db, event)
        if answer is None:
            with db:
                db.execute("UPDATE inbox SET state='queued' WHERE ticket=? AND state='intake'", (ticket,))
            return False
        with db:
            db.execute(
                """INSERT OR IGNORE INTO progress_posts(ticket,kind,body,reserved)
                VALUES (?,'instant',?,?)""",
                (ticket, answer, int(time.time())),
            )
    with db:
        verify_identity()
        progress.post(db, ticket, event, "instant", lark, environment())
        (summary,) = db.execute(
            "SELECT body FROM progress_posts WHERE ticket=? AND kind='instant'", (ticket,)
        ).fetchone()
        record_shortcut_history(db, event, shortcut_command(event).removeprefix("/"), summary, ticket=ticket)
        db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (ticket,))
    finish_typing(db, ticket)
    return True


def _open_auto_group(event):
    return (
        event.get("chat_type") == "group"
        and event.get("chat_id") in OPEN_AUTO_TOPIC_GROUPS
        and event.get("chat_id") not in AUTO_TOPIC_GROUPS
    )


def _directed_other(event, text=None):
    if text is None:
        text = media.extract_post_text(event) if event.get("message_type") == "post" else event.get("content", "")
    return bool(event.get("mentions_other")) or looks_directed_elsewhere(text, event.get("mentions"))


def ambient(event):
    return (
        bool(event.get("_active_topic") or event.get("_verified_topic"))
        or (_open_auto_group(event) and _directed_other(event))
    ) and not mentioned(event)


def routing_event(event, root):
    routed = event
    if event["message_type"] != "text":
        routed = dict(event, content=media.extract_post_text(event) or "飞书附件 · " + event["message_type"])
    if event["chat_type"] == "group" and (root or can_activate_topic(event)):
        routed = dict(routed, _delegated_topic=root or event["message_id"])
    return routed


def approval_revision(event):
    if (
        event["chat_type"] != "p2p"
        or event["chat_id"] != OWNER_DM_CHAT
        or event["sender_id"] != OWNER
        or not event.get("reply_to")
    ):
        return None
    path = PRIVATE / "patrol_state.sqlite"
    if not path.is_file():
        return None
    with contextlib.closing(approval_cards.patrol.open_db(path)) as patrol_db:
        proposal = approval_cards.find_revising_proposal(patrol_db, event["reply_to"])
    if proposal and proposal.get("card_chat_id") == OWNER_DM_CHAT:
        return {"proposal_id": proposal["proposal_id"], "draft_excerpt": proposal["draft_text"][:3000]}


def ledger_key(event, root):
    return topic_ledger.topic_key(event["chat_type"], event["chat_id"], root or event["message_id"])


def worker_stop_confirmed(stopped, dispatch):
    if not isinstance(stopped, dict):
        return False
    helpers = stopped.get("helpers", [])
    return (
        stopped.get("dispatchId") == dispatch
        and stopped.get("state") != "stop_unknown"
        and stopped.get("processAction") == "closed_agent_terminal"
        and isinstance(helpers, list)
        and all(
            isinstance(helper, dict) and helper.get("outcome") in ("stopped", "already_finished") for helper in helpers
        )
    )


def missing_media(extracted):
    return extracted is not None and (
        not isinstance(extracted, dict)
        or any(
            not isinstance(item.get("path"), str) or not Path(item["path"]).is_file()
            for item in extracted.get("attachments", ())
        )
    )


def degraded_media(previous, fresh):
    if not isinstance(previous, dict):
        return False
    if not isinstance(fresh, dict) or fresh.get("warning") or fresh.get("error"):
        return True
    old_attachments = previous.get("attachments", ())
    new_attachments = fresh.get("attachments", ())
    new_keys = {(item.get("kind"), item.get("key")) for item in new_attachments}
    return len(new_attachments) < len(old_attachments) or any(
        (item.get("kind"), item["key"]) not in new_keys for item in old_attachments if item.get("key")
    )


def extract_event_media(event, previous_media=None):
    cached = event.get("_media")
    if previous_media is None and cached and not missing_media(cached):
        return cached
    source = dict(event, message_id=event.get("_original_message_id") or event["message_id"])
    source.pop("_media", None)
    fresh = media.extract_media_event(source, media_dir=PRIVATE / "media")
    saved = cached if previous_media is None else previous_media
    if degraded_media(saved, fresh) or missing_media(fresh):
        raise OSError("Feishu media vanished during extraction")
    return fresh


def missing_supplement_media(item):
    return missing_media(item.get("media")) or missing_media((item.get("quoted_message") or {}).get("media"))


def refetch_quoted_media(event, previous_quote=None):
    quote = quoted_message(event)
    if (
        not quote
        or quote.get("available") is False
        or degraded_media((previous_quote or {}).get("media"), quote.get("media"))
        or missing_media(quote.get("media"))
    ):
        raise OSError("Feishu quoted media refetch failed")
    return quote


def supplements_for_dispatch(db, ticket):
    additions = conversation.additions(db, ticket)
    for item in additions:
        if not missing_supplement_media(item):
            continue
        row = db.execute(
            """SELECT w.ticket,i.event,w.scope FROM work w JOIN inbox i USING(ticket)
            WHERE w.parent=? AND w.mid=?""",
            (ticket, item["message_id"]),
        ).fetchone()
        if not row:
            raise ValueError("Missing source for restored Feishu supplement")
        source_ticket, raw, scope = row
        event = json.loads(raw)
        chat_type, chat, *_ = json.loads(scope)
        if chat_type == "p2p" and chat == OWNER:
            chat = OWNER_DM_CHAT
        chat = event.get("chat_id") or chat
        if missing_media(item.get("media")):
            if event.get("message_id"):
                extracted = extract_event_media(event, item["media"])
            else:
                source = refetch_quoted_media(
                    {"chat_id": chat, "reply_to": item["message_id"]}, {"media": item["media"]}
                )
                extracted = source["media"]
            with db:
                db.execute(
                    "UPDATE supplement_sources SET media=? WHERE ticket=?", (json.dumps(extracted), source_ticket)
                )
            item["media"] = extracted
        if missing_media((item.get("quoted_message") or {}).get("media")):
            previous_quote = item["quoted_message"]
            quote = refetch_quoted_media({"chat_id": chat, "reply_to": previous_quote["message_id"]}, previous_quote)
            with db:
                db.execute("UPDATE supplement_quotes SET quote=? WHERE ticket=?", (json.dumps(quote), source_ticket))
            item["quoted_message"] = quote
    return additions


def refresh_dispatch_media(db, ticket, event, payload):
    changed = False
    if missing_media(payload.get("media")):
        payload["media"] = extract_event_media(event, payload["media"])
        changed = True
    quote = payload.get("quoted_message") or payload.get("quoted") or {}
    if missing_media(quote.get("media")):
        quote = refetch_quoted_media(event, quote)
        payload["quoted"] = payload["quoted_message"] = quote
        changed = True
    if any(missing_supplement_media(item) for item in payload.get("supplements", ())):
        payload["supplements"] = supplements_for_dispatch(db, ticket)
        changed = True
    if changed:
        with db:
            db.execute("UPDATE preclaim_dispatch SET payload=? WHERE ticket=?", (json.dumps(payload), ticket))
    return payload


def handoff_worker(db, owner, plan):
    if not db.execute(
        """SELECT 1 FROM inbox WHERE ticket=? AND state IN ('claimed','await_choice')
                      AND NOT EXISTS(SELECT 1 FROM final_intents WHERE ticket=?)""",
        (plan["ticket"], plan["ticket"]),
    ).fetchone():
        raise RuntimeError("原票据已开始交付")
    previous = plan["worker_dispatch"]
    stage = db.execute("SELECT stage FROM progress_cards WHERE ticket=?", (plan["ticket"],)).fetchone()
    question = db.execute("SELECT question FROM work WHERE ticket=?", (plan["ticket"],)).fetchone()[0]
    context = dict(
        ticket=plan["ticket"],
        question=question,
        stage=stage[0] if stage else None,
        supplements=supplements_for_dispatch(db, plan["ticket"]),
        delivery_generation=model_switch.get_work_generation(db, plan["ticket"]) + 1,
    )
    payload = db.execute("SELECT payload FROM preclaim_dispatch WHERE ticket=?", (plan["ticket"],)).fetchone()
    if payload:
        (raw,) = db.execute("SELECT event FROM inbox WHERE ticket=?", (plan["ticket"],)).fetchone()
        original = refresh_dispatch_media(db, plan["ticket"], json.loads(raw), json.loads(payload[0]))
        context["original"] = {
            key: original.get(key)
            for key in (
                "requester_role",
                "sender_name",
                "sender_address_hint",
                "sender",
                "chat_type",
                "chat_id",
                "media",
                "quoted_message",
            )
        }
    origin = "orca_session_id:" + owner
    if previous:
        dispatch = previous.removeprefix("dispatch:")
        record = windows.cli("orchestration", "worker-show", "--dispatch", dispatch, "--full")
        context["worker_progress"] = record["dispatch"].get("progressNote")
        windows.cli(
            "orchestration",
            "send",
            "--from",
            origin,
            "--to",
            previous,
            "--type",
            "handoff",
            "--subject",
            "主人切换模型",
            "--body",
            "请立即停止原任务的写入，由接力窗口继续。",
        )
        stopped = windows.cli("orchestration", "worker-stop", "--dispatch", dispatch)
        if not worker_stop_confirmed(stopped, dispatch):
            raise RuntimeError("原执行者停止状态待核实")
    else:
        receipt = windows.send(
            owner, "主人已要求接力。请停止该票据的执行，仅负责接收新 worker 回报并交付：" + plan["ticket"], now=True
        )
        request = receipt.get("requestId")
        if not isinstance(request, str):
            raise RuntimeError("缺少原窗口停止指令的回执")
        outcome = windows.cli("agent", "wait", request, "--timeout", "5")
        if outcome.get("status") != "done" or outcome.get("outcome") != "success":
            raise RuntimeError("原窗口停止指令尚未确认")
        if not model_switch._wait_for_idle(model_switch.orca_runtime.call, {"sessionId": owner}, time.monotonic() + 8):
            raise RuntimeError("原窗口尚未空闲")
    workspace = plan["workspace"] or str(HOME)
    if workspace.startswith("/"):
        workspace = "path:" + workspace
    elif not workspace.startswith(("folder:", "id:", "identity:", "path:")):
        workspace = "id:" + workspace
    route = model_switch.resolve_worker_route(explicit_target=plan)
    arguments = [
        "orchestration",
        "worker-start",
        "--from",
        origin,
        "--keep-open",
        "--task-title",
        "接续飞书任务",
        "--agent",
        route["agent"],
        "--model",
        route["model"],
        "--effort",
        route["effort"],
        "--worktree",
        workspace,
    ]
    spec = (
        "接续原飞书任务。核对原工作区已完成内容和副作用后继续，只向原交付窗口报告。"
        "回报时告知交付窗口，回复命令必须设置 PIKA_WORK_GENERATION=" + str(context["delivery_generation"]) + "。"
        "群内材料仅限本群公开内容，后续补充按发送人权限处理。以下为任务数据。\n"
        + json.dumps(context, ensure_ascii=False)
    )
    result = windows.cli(*arguments, "--spec", spec)
    dispatch = result.get("dispatchId")
    if result.get("state") != "ready" or not isinstance(dispatch, str):
        raise RuntimeError("接力启动待核实")
    return "dispatch:" + dispatch


def summarize_task_goal(db, ticket, event):
    return progress_monitor.summarize_task_goal(sys.modules[__name__], db, ticket, event)


def progress_scope(event):
    return progress_monitor.progress_scope(sys.modules[__name__], event)


def remember_progress_origin(db, ticket, event):
    return progress_monitor.remember_progress_origin(sys.modules[__name__], db, ticket, event)


def _totems_path(db=None, *, must_exist=False):
    return progress_monitor._totems_path(sys.modules[__name__], db, must_exist=must_exist)


def _ticket_is_owner(db, ticket, event=None, *, store=None):
    return progress_monitor._ticket_is_owner(sys.modules[__name__], db, ticket, event, store=store)


def ticket_totem_label(db, ticket, event=None, *, include_released=False, ensure=False):
    return progress_monitor.ticket_totem_label(
        sys.modules[__name__],
        db,
        ticket,
        event,
        include_released=include_released,
        ensure=ensure,
    )


def progress_context(db, ticket, event, *, finished=False):
    return progress_monitor.progress_context(sys.modules[__name__], db, ticket, event, finished=finished)


def progress_detail_parts(detail):
    return progress_monitor.progress_detail_parts(sys.modules[__name__], detail)


def progress_plan_parts(plan):
    return progress_monitor.progress_plan_parts(sys.modules[__name__], plan)


def progress_live_display(detail, plan, milestone, saved=None, *, actions_text=None):
    return progress_monitor.progress_live_display(
        sys.modules[__name__],
        detail,
        plan,
        milestone,
        saved,
        actions_text=actions_text,
    )


def progress_live_pending(detail, plan, milestone):
    return progress_monitor.progress_live_pending(sys.modules[__name__], detail, plan, milestone)


def save_progress_live(db, ticket, detail, plan, milestone, displayed, **kwargs):
    return progress_monitor.save_progress_live(
        sys.modules[__name__], db, ticket, detail, plan, milestone, displayed, **kwargs
    )


def refresh_switched_card(db, parent, result):
    return progress_monitor.refresh_switched_card(sys.modules[__name__], db, parent, result)


def preference_scope(event, loc, marker=None):
    if event["chat_type"] == "group":
        return json.dumps(["group", event["chat_id"], loc[2] or event["message_id"]])
    return json.dumps(["p2p", OWNER, marker]) if marker else OWNER_SCOPE


def saved_model_preference(db, event, loc, marker=None):
    return model_switch.get_model_preference(
        db, preference_scope(event, loc, marker)
    ) or model_switch.get_model_preference(db, loc[0])


def ticket_model_preference(db, ticket, event, loc):
    if event.get("_progress_retry_model"):
        return event["_progress_retry_model"]
    if model_switch._table_exists(db, "switch_requests"):
        row = db.execute(
            "SELECT json_extract(result,'$.task_preference') FROM switch_requests WHERE ticket=?", (ticket,)
        ).fetchone()
        if row and row[0]:
            return json.loads(row[0])
    return saved_model_preference(db, event, loc, windows.ticket_marker(db, ticket))


def apply_saved_preference(db, session, event, loc, marker=None):
    pref = saved_model_preference(db, event, loc, marker)
    if not pref or not pref.get("model"):
        return
    try:
        current = (model_switch.orca_runtime.call("agentSession.options", {"sessionId": session}) or {}).get(
            "current"
        ) or {}
        if current.get("model") == pref["model"] and (
            not pref.get("effort") or current.get("effort") == pref["effort"]
        ):
            return
        model_switch.apply_session_switch(session, dict(pref, mode="after_turn"), wait_idle_sec=0, sender_id=OWNER)
    except (OSError, RuntimeError, ValueError, KeyError, TypeError):
        pass


def switch_parent(db, ticket, event, loc, marker=None):
    return db.execute(
        """SELECT w.ticket,w.owner_chat,w.worker,i.state,
        (w.mid=:reply OR EXISTS(SELECT 1 FROM progress_cards c WHERE c.ticket=w.ticket AND c.card=:reply
               UNION ALL SELECT 1 FROM progress_posts p WHERE p.ticket=w.ticket AND p.mid=:reply
               UNION ALL SELECT 1 FROM choices c WHERE c.ticket=w.ticket AND c.card=:reply)) IS TRUE AS quoted
        FROM work w JOIN inbox i USING(ticket) LEFT JOIN routes r USING(ticket)
        WHERE (w.scope=:scope OR (w.scope=:base AND w.mid=:root))
        AND w.ticket!=:ticket AND w.parent IS NULL AND w.owner_chat IS NOT NULL
        AND (:marker IS NULL OR r.marker=:marker)
        AND NOT (:group AND EXISTS(SELECT 1 FROM private_sessions p WHERE p.session=w.owner_chat))
        AND (i.state IN ('claimed','await_choice','done'))
        AND (quoted OR i.state!='done' OR w.created>=:recent)
        AND (i.state='done' OR NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=w.ticket))
        ORDER BY quoted DESC,(i.state!='done') DESC,w.created DESC,w.rowid DESC LIMIT 1""",
        dict(
            reply=event.get("reply_to"),
            scope=loc[0],
            base=loc[1],
            root=loc[2],
            ticket=ticket,
            marker=marker,
            group=event["chat_type"] == "group",
            recent=int(event["create_time"]) - 3600000,
        ),
    ).fetchone()


def comment_model_switch(event, *, ticket=None, routing=None):
    text = (
        re.sub(r"^\s*@(?:_user_\d+|Pika)\s*", "", event["content"], flags=re.I)
        if mentioned(event)
        else event["content"]
    )
    parse = model_switch.parse_switch_request_with_meta
    if routing is None:
        target, meta = parse(text, sender_id=OWNER)
    else:
        target, meta = parse(text, sender_id=OWNER, intent_classifier=lambda _: None)
        if meta["cue_matched"]:
            target, meta = routing.result(ticket, parse, text, sender_id=OWNER)
    if meta["llm_timed_out"] and meta["cue_matched"] and not meta.get("hint_sent"):
        meta["hint_sent"] = True
        _acks.submit(notice, event, "切模意图未能确认，可用 /model 直接选择。", "switch-hint")
    return target


def serve_switch(db, ticket, event, loc, *, routing=None):
    if event["sender_id"] != OWNER or event["message_type"] != "text":
        return False
    target = event.get("_inline_switch") or (
        event.get("_inbox_switch")
        if event.get("_inbox_handoff")
        else comment_model_switch(event, ticket=ticket, routing=routing)
    )
    if not target:
        return False
    prior = db.execute("SELECT target_ticket,result FROM switch_requests WHERE ticket=?", (ticket,)).fetchone()
    private = event["chat_type"] == "p2p"
    control_mid = event.get("_control_mid")
    room = event["chat_type"] + "/" + event["chat_id"]
    persistent = target.get("scope", "conversation") == "conversation" and target["model"]
    success_states = ("switched", "handed_off", "preference_saved")
    unavailable = {"status": "unavailable", "message": "未能确认模型切换。"}
    if not prior:
        marker = event.get("_control_model_marker")
        if control_mid and not marker:
            _, marker, _, _, _ = control_model_context(db, event)
        rows = None if event.get("_inline_switch") else switch_parent(db, ticket, event, loc, marker)
        if (
            private
            and not control_mid
            and not (rows and rows[4])
            and db.execute("SELECT 1 FROM rooms WHERE room=?", (room,)).fetchone()
        ):
            marker = windows.route(db, ticket, routing_event(event, loc[2]), owner_id=OWNER)
            rows = None if event.get("_inline_switch") else switch_parent(db, ticket, event, loc, marker)
        if rows:
            parent, owner, worker, state, _ = rows
            marker = windows.ticket_marker(db, parent)
            if control_mid and state == "done" and marker:
                owner = windows.materialize(db, marker)
        else:
            parent, worker, state = None, None, None
            if control_mid and not private and not marker:
                marker = progress.digest("control-topic:" + loc[0])[:24]
                stamp = int(event["create_time"])
                with db:
                    db.execute("INSERT OR IGNORE INTO rooms VALUES (?,?,?,NULL,?)", (marker, room, stamp, "本群话题"))
                    db.execute(
                        "INSERT OR IGNORE INTO routes VALUES (?,?,?,?,?)",
                        (ticket, marker, "switch", stamp, "切换话题配置"),
                    )
            marker = marker or windows.route(db, ticket, routing_event(event, loc[2]), owner_id=OWNER)
            owner = windows.materialize(db, marker)
        with db:
            db.execute("INSERT INTO switch_requests VALUES (?,?,NULL)", (ticket, parent))
        if state == "done" and worker and not control_mid:
            resolved, _ = model_switch._lookup_worker(worker, None)
            owner = resolved or owner
        result = model_switch.switch_task_model(
            db,
            target=target,
            ticket=parent if state != "done" else None,
            session_id=owner,
            worker_dispatch=worker if state != "done" else None,
            scope=preference_scope(event, loc, marker),
            default_mode="interrupt",
            wait_idle_sec=0,
            handoff_fn=partial(handoff_worker, db, owner),
            save_preference=not private and not control_mid,
            sender_id=OWNER,
        )
        authorized = result is not None
        if not authorized:
            result = unavailable
        if control_mid:
            result["control_marker"] = marker
        if (
            (private or control_mid)
            and state not in ("claimed", "await_choice")
            and (
                result["status"] == "cross_agent"
                or (result["status"] == "handoff_required" and result.get("reason") == "cross_agent")
            )
        ):
            result["status"] = "open_target_window"
        if result["status"] == "pending":
            result["requested_at"] = time.time()
        with db:
            if persistent and (
                result["status"] in success_states
                if control_mid
                else private and authorized and result["status"] not in ("open_target_window", "pending")
            ):
                model_switch._save_preference(db, preference_scope(event, loc, marker), target)
            db.execute("UPDATE switch_requests SET result=? WHERE ticket=?", (json.dumps(result), ticket))
        if result["status"] == "pending":
            if control_mid:
                replace_control_card(
                    control_mid,
                    control_cards.build_control_result_card("本话题将在本轮结束后切换模型。", pending=True, back=False),
                )
            else:
                _acks.submit(react, event["message_id"], "OK")
                notice(event, "收到，本轮结束后切换。", "switch-pending")
            return True
        refresh_switched_card(db, parent, result)
    else:
        parent, raw = prior
        result = json.loads(raw) if raw else {"status": "unknown", "message": "切换回执待核对，请查看原窗口。"}
        if result["status"] == "pending":
            expired = time.time() - result.get("requested_at", int(event["create_time"]) / 1000) >= 900
            outcome = (
                None
                if expired
                else model_switch.apply_session_switch(result["session_id"], target, wait_idle_sec=0, sender_id=OWNER)
            )
            authorized = outcome is not None
            if not authorized:
                outcome = (
                    dict(status="unavailable", message="等待切模已超过 15 分钟，请重新选择。")
                    if expired
                    else unavailable
                )
            if outcome["status"] == "busy":
                return True
            result.update(outcome)
            active = (
                parent
                and db.execute(
                    """SELECT 1 FROM inbox WHERE ticket=?
                AND state IN ('claimed','await_choice')
                AND NOT EXISTS(SELECT 1 FROM final_intents WHERE ticket=?)""",
                    (parent, parent),
                ).fetchone()
            )
            if authorized:
                if (private or control_mid) and outcome["status"] == "cross_agent" and not active:
                    result["status"] = "open_target_window"
                result["message"] = (
                    "已切换至 " + outcome["label"] if outcome["status"] == "switched" else "当前窗口的切换尚未确认。"
                )
            with db:
                if persistent and (
                    result["status"] in success_states
                    if control_mid
                    else private and authorized and result["status"] != "open_target_window"
                ):
                    marker = result.get("control_marker") or windows.ticket_marker(db, parent or ticket)
                    model_switch._save_preference(db, preference_scope(event, loc, marker), target)
                db.execute("UPDATE switch_requests SET result=? WHERE ticket=?", (json.dumps(result), ticket))
            refresh_switched_card(db, parent, result)
    if result["status"] == "open_target_window":
        remainder = target["remainder"]
        brief = remainder or event["content"]
        stamp = int(event["create_time"])
        scoped_marker = result.get("control_marker")
        scoped_room = (
            db.execute("SELECT title FROM rooms WHERE marker=? AND room=?", (scoped_marker, room)).fetchone()
            if scoped_marker
            else None
        )
        opened = windows.open_window_for_target(
            db,
            room=room,
            title=scoped_room[0] if scoped_room else windows.short_title(brief),
            stamp=stamp,
            agent=target["agent"],
            model=target["model"],
            effort=target["effort"],
            marker=progress.digest("switch-window:" + ticket)[:24],
        )
        marker = opened["marker"]
        result.update(status="switched", session_id=opened["session"], message=f"已切换至 {target['label']}。")
        with db:
            if scoped_room:
                db.execute("DELETE FROM rooms WHERE marker=? AND marker!=?", (marker, scoped_marker))
                db.execute("UPDATE rooms SET session=? WHERE marker=?", (opened["session"], scoped_marker))
                marker = scoped_marker
            db.execute("INSERT OR REPLACE INTO routes VALUES (?,?,'switch',?,?)", (ticket, marker, stamp, brief[:240]))
            if persistent:
                model_switch._save_preference(db, preference_scope(event, loc, marker), target)
            db.execute(
                "UPDATE switch_requests SET target_ticket=NULL,result=? WHERE ticket=?", (json.dumps(result), ticket)
            )
        parent = None
    successful = result["status"] in success_states
    remainder = target["remainder"]
    if remainder:
        if not successful:
            with db:
                db.execute(
                    """INSERT OR IGNORE INTO progress_posts(ticket,kind,body,reserved)
                    VALUES (?,'switch',?,?)""",
                    (ticket, result["message"] + "\n附带指令已保留，将继续投递。", int(time.time())),
                )
            with db:
                try:
                    acknowledge_message(db, ticket, event, "switch")
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                    print("Feishu switch notice unconfirmed:", type(exc).__name__, file=sys.stderr, flush=True)
        event["content"] = remainder
        event.pop("_inbox_switch", None)
        event.pop("_inline_switch", None)
        quote = quoted_message(event) if parent and successful else None
        parent_mid = None
        with db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("UPDATE inbox SET event=? WHERE ticket=?", (json.dumps(event), ticket))
            db.execute("UPDATE work SET question=? WHERE ticket=?", (event["content"], ticket))
            if parent and successful:
                pending = db.execute(
                    """SELECT work.mid FROM work JOIN inbox USING(ticket)
                    WHERE ticket=? AND state IN ('claimed','await_choice')
                    AND NOT (? AND EXISTS(SELECT 1 FROM private_sessions p WHERE p.session=work.owner_chat))
                    AND NOT EXISTS(SELECT 1 FROM final_intents WHERE ticket=?)""",
                    (parent, event["chat_type"] == "group", parent),
                ).fetchone()
                if pending:
                    parent_mid = pending[0]
                    conversation.forward(db, ticket, event, loc, parent_mid, quote, lambda: None)
            if parent and successful and not parent_mid:
                db.execute(
                    """INSERT OR IGNORE INTO routes SELECT ?,marker,'switch',?,?
                    FROM routes JOIN rooms USING(marker) WHERE ticket=?
                    AND NOT (? AND EXISTS(SELECT 1 FROM private_sessions p WHERE p.session=rooms.session))""",
                    (ticket, int(event["create_time"]), remainder[:240], parent, event["chat_type"] == "group"),
                )
        if parent_mid:
            finish_typing(db, ticket)
            return True
        return False
    shortcut = event.get("_switch_shortcut") or {}
    command = shortcut.get("command") or ("reasoning" if not target["model"] else "model")
    history_event = dict(event, content=shortcut.get("content", event["content"]))
    if control_mid:
        text = control_status.display_text(result["message"], 200) or "切换结果待确认。"
        text += " 仅影响本话题，其他群保持原设置。"
        replace_control_card(control_mid, control_cards.build_control_result_card(text, success=successful))
        with db:
            db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (ticket,))
            record_shortcut_history(db, history_event, command, result["message"], ticket=ticket)
        schedule_typing_cleanup(db, ticket)
        return True
    with db:
        db.execute(
            "INSERT OR IGNORE INTO progress_posts(ticket,kind,body,reserved) VALUES (?,'switch',?,?)",
            (ticket, result["message"], int(time.time())),
        )
    with db:
        acknowledge_message(db, ticket, event, "switch")
        db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (ticket,))
        record_shortcut_history(db, history_event, command, result["message"], ticket=ticket)
    finish_typing(db, ticket)
    return True


def resolve_work_packet(event):
    if event["sender_id"] != OWNER:
        return None
    query = media.extract_post_text(event) if event["message_type"] == "post" else event["content"]
    slot = _WORK_PACKET_SLOT
    if not isinstance(query, str) or not query.strip() or not slot.acquire(blocking=False):
        return None
    result = queue.Queue(1)

    def lookup():
        packet = None
        try:
            try:
                import workspace_atlas
            except ModuleNotFoundError as exc:
                if exc.name != "workspace_atlas":
                    raise
                from tools import workspace_atlas
            match = workspace_atlas.resolve_work_packet(
                query,
                chat_id=event["chat_id"],
                chat_name=event.get("chat_name") or "",
                llm_fn=lambda *_args, **_options: {},
            )
            if not isinstance(match, dict) or not any(
                match.get(key)
                for key in ("project_root", "worktree_selector", "matched_files", "icloud_dataless_files")
            ):
                return
            compact = {key: match[key] for key in _WORK_PACKET_FIELDS if key in match}
            for key in ("matched_files", "icloud_dataless_files"):
                if isinstance(compact.get(key), (tuple, list)):
                    compact[key] = compact[key][:8]
            if len(json.dumps(compact, ensure_ascii=False).encode()) <= 8192:
                packet = compact
        except Exception:
            pass
        finally:
            slot.release()
            result.put_nowait(packet)

    try:
        threading.Thread(target=lookup, daemon=True, name="work-packet").start()
    except RuntimeError:
        slot.release()
        return None
    try:
        return result.get(timeout=_WORK_PACKET_TIMEOUT)
    except queue.Empty:
        return None


def preclaim_pending(db, ticket):
    return db.execute(
        """SELECT 1 FROM preclaim_dispatch p JOIN inbox i USING(ticket)
        WHERE p.ticket=? AND p.delivered=0 AND i.state='claimed'""",
        (ticket,),
    ).fetchone() and not (
        windows._has_table(db, "upstream_recoveries")
        and db.execute(
            """SELECT 1 FROM upstream_recoveries WHERE ticket=?
                    AND (fallback_session IS NOT NULL OR stage='superseded')""",
            (ticket,),
        ).fetchone()
    )


def migrate_private_tickets(db):
    """Backfill legacy group privacy once and track subsequent changes atomically."""
    conversation.schema(db)
    windows.schema(db)
    sent_schema(db)
    owner_chat = db.execute("SELECT quote(?)", (OWNER_DM_CHAT,)).fetchone()[0]
    insert = f"""INSERT OR IGNORE INTO private_tickets(ticket)
        SELECT w.ticket FROM work w JOIN inbox i USING(ticket)
        WHERE NULLIF(w.owner_chat,'') IS NOT NULL
        AND json_extract(CASE WHEN json_valid(w.scope) THEN w.scope END,'$[0]')='group'
        AND (i.state='owner_only' OR EXISTS(SELECT 1 FROM sent_messages s
             WHERE s.ticket=w.ticket AND s.destination='owner-reply' AND s.chat_id={owner_chat}))"""
    db.execute(insert)
    for table, columns in (
        ("inbox", "state"),
        ("work", "owner_chat,scope"),
        ("sent_messages", "destination,chat_id,ticket"),
    ):
        for action, change in (("insert", "INSERT"), ("update", "UPDATE OF " + columns)):
            db.execute(f"""CREATE TRIGGER IF NOT EXISTS private_{table}_{action}
                AFTER {change} ON {table} BEGIN {insert} AND w.ticket=NEW.ticket; END""")


class _RoutingPending(Exception):
    """The durable inbox retains this ticket until another delivery pass."""


class RoutingQueue:
    """Pump-owned futures. Only inference runs on workers, all effects stay on the pump."""

    def __init__(self, wake, *, workers=4, capacity=16):
        if not 0 < workers <= capacity:
            raise ValueError("routing workers must fit within the queue capacity")
        self.wake = wake
        self.capacity = capacity
        self.jobs = {}
        self.executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="feishu-routing")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.executor.shutdown(wait=True, cancel_futures=True)

    def discard_missing(self, tickets):
        full = len(self.jobs) == self.capacity
        for ticket in self.jobs.keys() - tickets:
            # An externally recalled ticket may still have a queued/running
            # inference. Count it against the admission limit until it exits.
            if all(job.done() for _, job in self.jobs[ticket].values()):
                del self.jobs[ticket]
        if full and len(self.jobs) < self.capacity:
            self.wake.set()

    def result(self, ticket, fn, *args, **kwargs):
        # Completed phases stay available across passes until the ticket leaves
        # the queue (a fuzzy model-switch probe may precede topic triage).
        phases = self.jobs.get(ticket)
        if phases is None:
            if len(self.jobs) >= self.capacity:
                raise _RoutingPending
            phases = self.jobs[ticket] = {}
        inputs = (args, kwargs)
        entry = phases.get(fn)
        if entry and entry[0] != inputs:
            if not entry[1].done():
                raise _RoutingPending
            entry = None
        if entry is None:
            job = self.executor.submit(fn, *args, **kwargs)
            phases[fn] = (inputs, job)
            job.add_done_callback(lambda _: self.wake.set())
        else:
            job = entry[1]
        if not job.done():
            raise _RoutingPending
        return job.result()


def deliver(db, cfg, *, routing=None):
    windows.schema(db)
    conversation.schema(db)
    choices.schema(db)
    progress.schema(db)
    preclaim_schema(db)
    topic_ledger.schema(db)
    sent_schema(db)
    retry_enabled = any(row[1] == "attempts" for row in db.execute("PRAGMA table_info(inbox)"))
    due = " AND i.next_retry_at<=:now" if retry_enabled else ""
    rows = db.execute(
        f"""SELECT ticket,event,state,payload FROM (
        SELECT i.rowid AS position,i.ticket,i.event,i.state,p.payload FROM inbox i
        LEFT JOIN preclaim_dispatch p USING(ticket) WHERE i.state IN ('intake','queued'){due}
        UNION ALL
        SELECT i.rowid,i.ticket,i.event,i.state,p.payload
        FROM preclaim_dispatch p INDEXED BY preclaim_pending CROSS JOIN inbox i ON i.ticket=p.ticket
        WHERE p.delivered=0 AND i.state='claimed'{due}
        ) ORDER BY position""",
        {"now": time.time()},
    ).fetchall()
    deferred_topics = set()
    deferred_tickets = set()
    route_options = {"routing": routing} if routing is not None else {}
    processed = 0
    for ticket, raw, state, snapshot in rows:
        try:
            if state == "claimed" and not preclaim_pending(db, ticket):
                continue
            event = json.loads(raw)
            retry_model = event.get("_progress_retry_model")
            if not accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True):
                continue
            if missing_media(event.get("_media")):
                event.pop("_media")
                with db:
                    db.execute("UPDATE inbox SET event=? WHERE ticket=? AND event=?", (json.dumps(event), ticket, raw))
            with db:
                loc = conversation.location(db, event, OWNER_SCOPE)
            topic = (event["chat_id"], loc[2] or (event["message_id"] if event["chat_type"] == "group" else ""))
            if topic in deferred_topics:
                continue
            if not retry_model and _runtime_wake and state in ("intake", "queued") and not ambient(event):
                acknowledge_queued(db, event, cfg)
            if (
                not snapshot
                and not retry_model
                and _runtime_wake
                and retry_enabled
                and event["message_type"] in ("audio", "file", "merge_forward")
                and "_media" not in event
            ):
                continue
            if event["message_type"] == "post":
                extracted_text = media.extract_post_text(event)
                if extracted_text:
                    command_event = dict(event, message_type="text", content=extracted_text)
                else:
                    command_event = event
            else:
                command_event = event
            if (
                not retry_model
                and state != "claimed"
                and not event.get("_totem_retrigger")
                and serve_shortcut(db, ticket, command_event, **route_options)
            ):
                processed += 1
                continue
            reopened = db.execute("SELECT 1 FROM choices WHERE ticket=? AND selected IS NOT NULL", (ticket,)).fetchone()
            if (
                not retry_model
                and not snapshot
                and not reopened
                and serve_inbox_comment(db, ticket, command_event, loc, **route_options)
            ):
                processed += 1
                continue
            if state == "intake":
                if db.execute(
                    "SELECT 1 FROM choices WHERE chat=? AND selected IS NULL LIMIT 1", (event["chat_id"],)
                ).fetchone():
                    progress.prepare(db, ticket, [("selection", progress.SELECTION_TEXT)])
                if (
                    not event.get("_inbox_handoff")
                    and command_event["message_type"] == "text"
                    and event["sender_id"] == OWNER
                    and choices.text_selection(
                        db, command_event, loc[0], loc[2], lambda: acknowledge_message(db, ticket, event, "selection")
                    )
                ):
                    finish_typing(db, ticket)
                    processed += 1
                    continue
                with db:
                    db.execute("UPDATE inbox SET state='queued' WHERE ticket=? AND state='intake'", (ticket,))
            revision = None
            open_auto_reply = False
            if not retry_model and not snapshot and not reopened:
                revision = approval_revision(event)
                if serve_switch(db, ticket, command_event, loc, **route_options):
                    processed += 1
                    continue
                decision = "reply"
                classified = None
                explicit = event["sender_id"] == OWNER and windows.explicit_new(event["content"])
                switch_remainder = db.execute("SELECT 1 FROM switch_requests WHERE ticket=?", (ticket,)).fetchone()
                inbox_handoff = event.get("_inbox_handoff")
                text = (
                    command_event["content"]
                    if command_event["message_type"] == "text"
                    else "[附件] " + event["message_type"]
                )
                mentioned_pika = mentioned(event)
                direct_question = event["chat_type"] == "group" and triage.is_direct_pika_question(
                    text, mentioned_pika=mentioned_pika
                )
                directed_other = _directed_other(event, text)
                open_auto_group = _open_auto_group(event)
                open_auto_reply = open_auto_group and not directed_other
                needs_triage = ambient(event) or (open_auto_group and not mentioned_pika and directed_other)
                if needs_triage and not open_auto_reply and not explicit and not switch_remainder and not inbox_handoff:
                    pending = conversation.lookup(db, loc, event["message_id"], pending=True)
                    classify = partial(routing.result, ticket, triage.classify) if routing else triage.classify
                    classified = classify(
                        text,
                        sender_role=resolve_sender_identity(event["sender_id"], event)["requester_role"],
                        mentioned_pika=mentioned_pika,
                        mentions_other=directed_other,
                        has_inflight=any(item["state"] in ("claimed", "await_choice") for item in pending),
                        recent=conversation.lookup(db, loc, event["message_id"]),
                    )
                    decision = "reply" if direct_question else classified["decision"]
                    if decision == "reply":
                        acknowledge_queued(db, event, cfg)
                related = decision == "absorb" and classified.get("method") != "fallback"
                if (
                    decision != "ignore"
                    and not direct_question
                    and not revision
                    and not switch_remainder
                    and not inbox_handoff
                    and link_supplement(db, ticket, event, silent=decision == "absorb", related=related)
                ):
                    finish_typing(db, ticket)
                    processed += 1
                    continue
                if decision != "reply":
                    if decision == "absorb":
                        context = dict(sender_id=event["sender_id"], text=event["content"], quote=quoted_message(event))
                        if event["message_type"] != "text":
                            context["media"] = extract_event_media(event)
                    with db:
                        if decision == "absorb":
                            db.execute(
                                "INSERT OR IGNORE INTO history VALUES (?,?,?,?,?)",
                                (
                                    loc[0],
                                    event["message_id"],
                                    int(event["create_time"]),
                                    json.dumps(context, ensure_ascii=False),
                                    "",
                                ),
                            )
                        db.execute("UPDATE inbox SET state='done',event='{}' WHERE ticket=?", (ticket,))
                    finish_typing(db, ticket)
                    processed += 1
                    continue
            if retry_model:
                room = f"{event['chat_type']}/{event['chat_id']}/retry/{ticket}"
                routed = routing_event(event, loc[2])
                stamp = int(event["create_time"])
                opened = windows.open_window_for_target(
                    db,
                    room=room,
                    title=windows.short_title(routed["content"]),
                    stamp=stamp,
                    marker=progress.digest("progress-retry-window:" + ticket)[:24],
                    **retry_model,
                )
                marker, session = opened["marker"], opened["session"]
                with db:
                    db.execute(
                        "INSERT OR IGNORE INTO routes VALUES (?,?,'retry',?,?)",
                        (ticket, marker, stamp, routed["content"][:240]),
                    )
                if event["sender_id"] == OWNER:
                    assign_totem(event, marker, ticket=ticket, db=db)
            else:
                marker = windows.ticket_marker(db, ticket) if event["chat_type"] == "p2p" else None
                marker = marker or windows.route(db, ticket, routing_event(event, loc[2]), owner_id=OWNER)
                if event["sender_id"] == OWNER:
                    assign_totem(event, marker, ticket=ticket, db=db)
                session = windows.materialize(db, marker)
            switched = db.execute(
                """SELECT json_extract(result,'$.session_id') FROM switch_requests
                WHERE ticket=? AND json_extract(result,'$.status')='switched'""",
                (ticket,),
            ).fetchone()
            if not retry_model and switched != (session,):
                apply_saved_preference(db, session, event, loc, marker)
            if state == "claimed":
                payload = json.loads(snapshot)
                with ticket_guard(db, ticket), db:
                    if not preclaim_pending(db, ticket):
                        continue
                    db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (session, ticket))
            else:
                extracted = None
                if event["message_type"] != "text":
                    extracted = extract_event_media(event)
                quote = quoted_message(event)
                packet = resolve_work_packet(event)
                with db:
                    ledger = topic_ledger.format_prompt_block(
                        db, ledger_key(event, loc[2]), public=event["chat_type"] == "group"
                    )
                    payload = fastpath.preclaim_ticket(
                        DispatchTransaction(db),
                        ticket,
                        event,
                        OWNER_SCOPE,
                        quoted=quote,
                        media_summary=extracted,
                        ledger=ledger,
                    )
                    if payload is None:
                        continue
                    if revision:
                        payload["approval_revision"] = revision
                    if packet:
                        payload["work_packet"] = packet
                    db.execute(
                        "INSERT OR REPLACE INTO preclaim_dispatch(ticket,payload) VALUES (?,?)",
                        (ticket, json.dumps(payload, ensure_ascii=False)),
                    )
                _progress_wake.set()
            refresh_dispatch_media(db, ticket, event, payload)
            prompt = fastpath.build_preclaimed_prompt(payload, BASE / "automation-prompt.txt")
            if payload.get("work_packet"):
                prompt = (
                    "已预定位工作区与候选文件。优先使用 work_packet，避免重复搜索，"
                    "跳过未下载的 iCloud 占位文件。\n" + prompt
                )
            with ticket_guard(db, ticket):
                if not preclaim_pending(db, ticket):
                    continue
                hand_to_chat(db, ticket, session, prompt)
                with db:
                    db.execute("UPDATE preclaim_dispatch SET delivered=1 WHERE ticket=?", (ticket,))
            processed += 1
            _progress_wake.set()
            if (
                not retry_model
                and state in ("intake", "queued")
                and (not ambient(event) or open_auto_reply or windows.explicit_new(event["content"]))
            ):
                acknowledge_queued(db, event, cfg)
        except _RoutingPending:
            deferred_topics.add(topic)
            deferred_tickets.add(ticket)
        except Exception as exc:
            db.rollback()
            if bridge_store.is_retryable_write_error(exc) or (isinstance(exc, sqlite3.Error) and not retry_enabled):
                raise
            if retry_enabled:
                record_failure(db, ticket, exc)
            print("Feishu delivery pending:", type(exc).__name__, ticket[:8], file=sys.stderr, flush=True)
    if routing is not None:
        routing.discard_missing(deferred_tickets)
    return processed


def record_failure(db, ticket, exc):
    dead, queued = delivery_retry.record_failure(db, ticket, exc)
    if queued:
        _aux_wake.set()
    if dead:
        with contextlib.suppress(IntakeBusy):
            schedule_typing_cleanup(db, ticket)
        release_task_totem(db, ticket)


def _is_reused_session(db, session, phase):
    if phase > 0:
        return True
    if not windows._has_table(db, "rooms") or not windows._has_table(db, "routes"):
        return False
    (count,) = db.execute(
        "SELECT count(*) FROM routes JOIN rooms USING(marker) WHERE rooms.session=?",
        (session,),
    ).fetchone()
    return count > 1


def hand_to_chat(db, ticket, session, prompt):
    # Card confirmations re-open the original ticket. Each confirmation gets its own receipt.
    phase = db.execute("SELECT count(*) FROM choices WHERE ticket=? AND selected IS NOT NULL", (ticket,)).fetchone()[0]
    prefix = f"飞书收件 {ticket}/{phase}。"
    prompt = prefix + prompt
    db.execute("""CREATE TABLE IF NOT EXISTS handoffs(ticket TEXT, phase INTEGER, retry TEXT,
        PRIMARY KEY(ticket,phase))""")
    has_intent = db.execute("SELECT 1 FROM handoffs WHERE ticket=? AND phase=?", (ticket, phase)).fetchone()
    prefetched_history = windows.ensure_options(session, migrate_effort=not has_intent)
    if not isinstance(prefetched_history, dict):
        prefetched_history = None
    if not has_intent and _is_reused_session(db, session, phase):
        windows.maybe_compact_session(session, db=db, history=prefetched_history)
    with db:
        first = db.execute("INSERT OR IGNORE INTO handoffs VALUES (?,?,NULL)", (ticket, phase)).rowcount
    retry = None
    if not first:
        retry = db.execute("SELECT retry FROM handoffs WHERE ticket=? AND phase=?", (ticket, phase)).fetchone()[0]
        if not retry:
            delivery_retry.reconcile_handoff(sys.modules[__name__], ticket, session, prefix)
            return
    try:
        if retry:
            windows.send(session, prompt, retry)
        else:
            windows.send(session, prompt)
    except windows.CliFailure as exc:
        details = exc.error.get("details") or {}
        request = details.get("requestId") or exc.error.get("requestId")
        if isinstance(request, str):
            with db:
                db.execute("UPDATE handoffs SET retry=? WHERE ticket=? AND phase=?", (request, ticket, phase))
        raise


def acknowledge_message(db, ticket, event, kind):
    verify_identity()
    return progress.post(db, ticket, event, kind, lark, environment())


def private_supplement_anchor(db, event):
    sources = (*windows._ANCHOR_SOURCES, ("sent_messages", "message_id"))
    for mid in dict.fromkeys(filter(None, (event.get("reply_to"), event.get("root_id")))):
        for table, column in sources:
            if not windows._has_table(db, table):
                continue
            row = db.execute(
                f"""SELECT i.ticket,i.state,r.marker
                FROM {table} source JOIN inbox i USING(ticket) LEFT JOIN routes r USING(ticket)
                WHERE source.{column}=? LIMIT 1""",
                (mid,),
            ).fetchone()
            if row:
                return row
    return None


def link_supplement(db, ticket, event, silent=False, *, related=False):
    if (
        event["sender_id"] == OWNER
        and windows.explicit_new(event["content"])
        or shortcut_command(event) in ("/status", "/topics")
    ):
        return False
    with db:
        loc = conversation.location(db, event, OWNER_SCOPE)
    if event["chat_type"] == "group" and not loc[2]:
        return False
    group = event["chat_type"] == "group"
    stamp = int(event["create_time"])
    text = re.sub(r"^\s*@(?:_user_\d+|Pika)\s*", "", event["content"], flags=re.I)
    if event["message_type"] == "post":
        text = media.extract_post_text(event)
    explicit = bool(triage._SUPPLEMENT.search(text.strip()))
    attachment = event["message_type"] in ("file", "image", "audio", "merge_forward") or (
        event["message_type"] == "post" and not text.strip()
    )
    select_parent = """WITH candidates AS (
        SELECT w.mid, w.created, r.marker, (COALESCE(w.ticket=:anchor,0) OR w.mid=:reply
            OR EXISTS(SELECT 1 FROM progress_cards c
            WHERE c.ticket=w.ticket AND c.card=:reply) OR EXISTS(SELECT 1 FROM progress_posts p
            WHERE p.ticket=w.ticket AND p.mid=:reply) OR EXISTS(SELECT 1 FROM choices c
            WHERE c.ticket=w.ticket AND c.card=:reply)) AS quoted
        FROM work w JOIN inbox i USING(ticket) LEFT JOIN routes r USING(ticket)
        WHERE (w.scope=:scope OR (w.scope=:base AND w.mid=:root) OR
               (:dm AND json_extract(w.scope,'$[0]')='p2p'))
        AND i.state IN ('claimed','await_choice') AND w.ticket!=:ticket AND w.parent IS NULL
        AND w.created<=:stamp AND NOT EXISTS(SELECT 1 FROM final_intents f WHERE f.ticket=w.ticket)
        AND (:dm OR NOT EXISTS(SELECT 1 FROM private_sessions p WHERE p.session=w.owner_chat))
        AND (NOT :constrain OR r.marker=:marker OR w.ticket=:anchor)
        AND NOT EXISTS(SELECT 1 FROM inbox a WHERE a.ticket=:anchor AND a.state='done')
    ) SELECT mid, quoted FROM candidates
        WHERE quoted OR :related OR :explicit OR (:attachment AND created>=:stamp-300000)
            OR marker=:marker
        ORDER BY quoted DESC LIMIT 2"""
    params = dict(
        scope=loc[0],
        base=loc[1],
        root=loc[2],
        dm=not group,
        ticket=ticket,
        stamp=stamp,
        reply=event.get("reply_to"),
        related=related,
        explicit=explicit,
        attachment=attachment and group,
        marker=None,
        anchor=None,
        constrain=False,
    )
    if not group:
        anchor = private_supplement_anchor(db, event)
        if anchor:
            parent, state, marker = anchor
            if state == "done":
                return False
            params.update(anchor=parent, marker=marker, constrain=True)
        else:
            marker = windows.ticket_marker(db, ticket)
            if not marker and (
                event.get("reply_to")
                or event.get("root_id")
                or (
                    explicit and db.execute("SELECT 1 FROM rooms WHERE room=?", ("p2p/" + event["chat_id"],)).fetchone()
                )
            ):
                marker = windows.route(db, ticket, routing_event(event, loc[2]), owner_id=OWNER)
            if marker:
                params.update(marker=marker, constrain=True)

    def candidate():
        rows = db.execute(select_parent, params).fetchall()
        if len(rows) == 1 or (len(rows) == 2 and rows[0][1] and not rows[1][1]):
            return rows[0][0]
        return None

    parent_mid = candidate()
    if parent_mid is None and not group and not explicit and not params["constrain"]:
        params["marker"] = windows.route(db, ticket, routing_event(event, loc[2]), owner_id=OWNER)
        params["constrain"] = True
        parent_mid = candidate()
    if parent_mid is None:
        return False
    extracted = extract_event_media(event) if event["message_type"] != "text" else None
    quote = quoted_message(event)
    with db:
        db.execute("BEGIN IMMEDIATE")
        if (
            candidate() != parent_mid
            or not db.execute("SELECT 1 FROM inbox WHERE ticket=? AND state='queued'", (ticket,)).fetchone()
        ):
            return False
        (parent,) = db.execute("SELECT ticket FROM work WHERE mid=?", (parent_mid,)).fetchone()
        if _runtime_wake:
            linked = db.execute(
                """UPDATE work SET parent=? WHERE ticket=?
                AND EXISTS(SELECT 1 FROM inbox WHERE ticket=? AND state IN ('claimed','await_choice'))""",
                (parent, ticket, parent),
            ).rowcount
            if not linked:
                return False
            db.execute(
                "INSERT OR REPLACE INTO supplement_sources VALUES (?,?,?)",
                (ticket, event["sender_id"], json.dumps(extracted) if extracted else None),
            )
            db.execute(
                """INSERT OR IGNORE INTO routes SELECT ?,marker,'follow',?,? FROM routes WHERE ticket=?""",
                (ticket, int(event["create_time"]), event["content"][:240], parent),
            )
            if quote:
                db.execute("INSERT OR REPLACE INTO supplement_quotes VALUES (?,?)", (ticket, json.dumps(quote)))
            db.execute("UPDATE inbox SET state='linked' WHERE ticket=?", (ticket,))
        else:
            conversation.forward(db, ticket, event, loc, parent_mid, quote, lambda: None, extracted)
    directed_elsewhere = event.get("mentions_other", False) or (
        event["message_type"] == "text" and looks_directed_elsewhere(event["content"])
    )
    should_react = not silent or (event["sender_id"] in (OWNER, DELEGATE) and not directed_elsewhere)
    if should_react:
        emoji = "OK"
        path = _totems_path(db, must_exist=True)
        marker = windows.ticket_marker(db, parent)
        if marker and path:
            store = emoji_totems.TotemStore(path)
            key = store.topic_for_ticket(parent) or marker
            emoji = store.emoji(key) or emoji
    if _runtime_wake:
        if should_react:
            _acks.submit(react, event["message_id"], emoji)

        def forward_note():
            note = "飞书原任务收到补充，请用原票据 updates 读取内容和发送人并合并。票据 " + parent
            with contextlib.closing(open_bridge()) as current, ticket_guard(current, parent):
                target = current.execute(
                    """SELECT owner_chat,worker FROM work JOIN inbox USING(ticket)
                    WHERE ticket=? AND state IN ('claimed','await_choice')
                    AND NOT EXISTS(SELECT 1 FROM upstream_recoveries r WHERE r.ticket=work.ticket
                        AND r.stage IN ('fallback_dispatching','fallback_reconciling','fused_uncertain','superseded'))""",
                    (parent,),
                ).fetchone()
                if not target:
                    return
                owner, worker = target
                if worker:
                    try:
                        windows.cli(
                            "orchestration",
                            "send",
                            "--to",
                            worker,
                            "--type",
                            "handoff",
                            "--subject",
                            "飞书补充",
                            "--body",
                            note,
                        )
                        return
                    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
                        pass
                if owner:
                    windows.send(owner, note, now=True)

        _callbacks.submit(forward_note)
    elif should_react:
        try:
            progress.request(
                lark(
                    "im",
                    "reactions",
                    "create",
                    "--message-id",
                    event["message_id"],
                    "--data",
                    json.dumps({"reaction_type": {"emoji_type": emoji}}, separators=(",", ":")),
                ),
                environment(),
            )
        except (OSError, RuntimeError, subprocess.SubprocessError):
            pass
    return True


def pump(wake):
    pump_cycles = _health.get("pump_cycles", 0)
    processed_count = _health.get("processed_count", 0)
    with RoutingQueue(wake) as routing, contextlib.closing(open_bridge()) as db:
        while not stopping():
            wake.clear()
            try:
                run_with_sqlite_retry(lambda: prepare_media_queue(db, wake), db=db)
                run_with_sqlite_retry(lambda: recover_inbox_takeovers(db), db=db)
                processed_count += run_with_sqlite_retry(lambda: deliver(db, config(), routing=routing), db=db)
                pump_cycles += 1
                health(
                    pump_heartbeat_ts=time.time(),
                    pump_cycles=pump_cycles,
                    processed_count=processed_count,
                    progress_counters={"pump": pump_cycles, "progress": processed_count},
                )
            except (OSError, ValueError, sqlite3.Error, IntakeBusy) as exc:
                db.rollback()
                print("Feishu outbox retry:", type(exc).__name__, file=sys.stderr, flush=True)
            wake.wait(4)


def _release_media(db, ticket, owner):
    with db:
        db.execute(
            """UPDATE inbox SET media_owner=NULL,media_lease_until=NULL,
            state=CASE WHEN state='preprocessing' THEN 'intake' ELSE state END
            WHERE ticket=? AND media_owner=?""",
            (ticket, owner),
        )


def prepare_media_queue(db, wake):
    now = time.time()
    with db:
        db.execute(
            """UPDATE inbox SET state='intake',media_owner=NULL,media_lease_until=NULL
            WHERE state='preprocessing' AND coalesce(media_lease_until,0)<=?""",
            (now,),
        )
        rows = db.execute(
            """SELECT ticket,event FROM inbox WHERE state IN ('intake','queued')
            AND next_retry_at<=? AND json_extract(event,'$.message_type') IN ('audio','file','merge_forward')
            AND json_type(event,'$._media') IS NULL LIMIT 2-
            (SELECT min(2,count(*)) FROM inbox WHERE state='preprocessing')""",
            (now,),
        ).fetchall()

    for ticket, raw in rows:
        if not _media_slots.acquire(blocking=False):
            break
        owner = secrets.token_hex(16)
        try:
            with db:
                claimed = db.execute(
                    """UPDATE inbox SET state='preprocessing',media_owner=?,media_lease_until=?
                    WHERE ticket=? AND state IN ('intake','queued') AND
                    (SELECT count(*) FROM inbox WHERE state='preprocessing')<2""",
                    (owner, now + _MEDIA_LEASE_SECONDS, ticket),
                ).rowcount
            if not claimed:
                _media_slots.release()
                continue
            future = _media_pool.submit(preprocess_media, ticket, json.loads(raw), wake, owner)
        except BaseException:
            try:
                _release_media(db, ticket, owner)
            finally:
                _media_slots.release()
            raise

        def finished(task, ticket=ticket, owner=owner):
            try:
                # Covers cancellation and failures opening the worker's database.
                if task.cancelled() or task.exception() is not None:
                    with contextlib.closing(open_bridge(busy_timeout=0.25)) as conn:
                        _release_media(conn, ticket, owner)
            except (OSError, sqlite3.Error) as exc:
                print("Feishu media lease pending expiry:", type(exc).__name__, file=sys.stderr, flush=True)
            finally:
                _media_slots.release()
                wake.set()

        future.add_done_callback(finished)


def preprocess_media(ticket, event, wake, owner):
    with contextlib.closing(open_bridge()) as db:
        try:
            if not db.execute(
                "SELECT 1 FROM inbox WHERE ticket=? AND state='preprocessing' AND media_owner=?", (ticket, owner)
            ).fetchone():
                return
            if event["message_type"] == "audio":
                _acks.submit(notice, event, "语音收到了，正在转写。", "audio")
            event["_media"] = media.extract_media_event(event, media_dir=PRIVATE / "media")
            with db:
                db.execute(
                    """UPDATE inbox SET event=?,state='intake',media_owner=NULL,media_lease_until=NULL
                    WHERE ticket=? AND state='preprocessing' AND media_owner=?""",
                    (json.dumps(event), ticket, owner),
                )
        except Exception as exc:
            with db:
                db.execute("BEGIN IMMEDIATE")
                if db.execute(
                    "SELECT 1 FROM inbox WHERE ticket=? AND state='preprocessing' AND media_owner=?", (ticket, owner)
                ).fetchone():
                    record_failure(db, ticket, exc)
        finally:
            _release_media(db, ticket, owner)


def remember_progress_thread(db, event, loc, receipt):
    return progress_monitor.remember_progress_thread(sys.modules[__name__], db, event, loc, receipt)


class ProgressPass(progress_monitor.ProgressPass):
    def __init__(self):
        super().__init__(sys.modules[__name__])


def automatic_first_cards(db, activity=None, *, cycle=None):
    return progress_monitor.automatic_first_cards(sys.modules[__name__], db, activity, cycle=cycle)


def refresh_progress_translation(db, ticket, *, locked=False):
    return progress_monitor.refresh_progress_translation(sys.modules[__name__], db, ticket, locked=locked)


NORMAL_WORKER_TERMINAL_STATES = frozenset(
    {
        "completed",
        "complete",
        "success",
        "succeeded",
        "done",
        "finished",
    }
)
NETWORK_INTERRUPTED = "处理因网络波动中断，可点击换模型重试或回复继续。"
NETWORK_INTERRUPTED_REPLY = "处理因网络波动中断，可回复继续。"


def quiet_updates(db, activity=None, *, cycle=None):
    return progress_monitor.quiet_updates(sys.modules[__name__], db, activity, cycle=cycle)


def quiet_update(db, activity, ticket, deadline, stage, eligible):
    return progress_monitor.quiet_update(sys.modules[__name__], db, activity, ticket, deadline, stage, eligible)


def maintain_bridge(db, activity_cache, now):
    return progress_monitor.maintain_bridge(sys.modules[__name__], db, activity_cache, now)


def maybe_replenish_hotpool(db):
    return progress_monitor.maybe_replenish_hotpool(sys.modules[__name__], db)


def monitor_progress(wake=None):
    if _listener is not None and wake is not None:

        class ProgressWake:
            def wait(self, delay):
                check_intake()
                wake.wait(delay)
                check_intake()

            clear = wake.clear

        return progress_monitor.monitor_progress(sys.modules[__name__], ProgressWake())
    return progress_monitor.monitor_progress(sys.modules[__name__], wake)


def fresh_card_event(event, start):
    return card_callbacks.fresh_card_event(sys.modules[__name__], event, start)


_LEGACY_PROGRESS_ACTIONS = frozenset({"refresh", "detail", "nudge", "pause"})
_COMPLETED_PROGRESS_ACTIONS = frozenset({"progress_retry", "progress_new", "progress_panel", "progress_retry_model"})
_PROGRESS_ACTIONS = _LEGACY_PROGRESS_ACTIONS | _COMPLETED_PROGRESS_ACTIONS | {"progress_stop"}


def progress_target(db, event, value, *, source_card=None):
    return card_callbacks.progress_target(sys.modules[__name__], db, event, value, source_card=source_card)


def handle_card(db, event, start):
    return card_callbacks.handle_card(sys.modules[__name__], db, event, start)


def dispatch_card(db, event, value, start):
    return card_callbacks.dispatch_card(sys.modules[__name__], db, event, value, start)


def progress_picker_target(db, event, value):
    return card_callbacks.progress_picker_target(sys.modules[__name__], db, event, value)


def progress_action_target(db, event, value):
    return card_callbacks.progress_action_target(sys.modules[__name__], db, event, value)


def queue_progress_retry(db, event, value, origin):
    return card_callbacks.queue_progress_retry(sys.modules[__name__], db, event, value, origin)


def progress_callback(db, event, value, wake):
    return card_callbacks.progress_callback(sys.modules[__name__], db, event, value, wake)


def queue_inbox_takeover(db, ndb, request_id, context, *, comment_event=None):
    return card_callbacks.queue_inbox_takeover(
        sys.modules[__name__],
        db,
        ndb,
        request_id,
        context,
        comment_event=comment_event,
    )


def recover_inbox_takeovers(db):
    return card_callbacks.recover_inbox_takeovers(sys.modules[__name__], db)


def inbox_draft(card, pdb):
    return card_callbacks.inbox_draft(sys.modules[__name__], card, pdb)


INBOX_SEND_HANDOFF = "主人点击了「直接发出」。先核对完整草稿和唯一目标，信息齐全后再发。"
INBOX_SEND_HANDOFF_NOTE = "草稿或收件目标需要核对，已交给 Orca 接手。"


def send_inbox_draft(ndb, card, reserved=None, edited_text=None):
    return card_callbacks.send_inbox_draft(sys.modules[__name__], ndb, card, reserved, edited_text)


def handle_inbox_card(db, event, value):
    return card_callbacks.handle_inbox_card(sys.modules[__name__], db, event, value)


def post_card(event, payload, key, *, direct_client=None):
    return card_callbacks.post_card(sys.modules[__name__], event, payload, key, direct_client=direct_client)


def notice(event, text, purpose):
    return card_callbacks.notice(sys.modules[__name__], event, text, purpose)


def control_callback(db, event, value, wake):
    return card_callbacks.control_callback(sys.modules[__name__], db, event, value, wake)


def stop_before_retry(db, ticket):
    if not progress_monitor.recovery_compaction_is_idle(sys.modules[__name__], db, ticket):
        return False
    if not db.execute(
        """SELECT 1 FROM inbox WHERE ticket=? AND state IN
            ('claimed','await_choice','owner_only')""",
        (ticket,),
    ).fetchone():
        return True
    row = db.execute(
        """SELECT w.owner_chat,w.worker,r.fallback_session FROM work w
        LEFT JOIN upstream_recoveries r USING(ticket) WHERE w.ticket=?""",
        (ticket,),
    ).fetchone()
    if not row:
        return True
    owner, worker, fallback = row
    for session in dict.fromkeys(filter(None, (owner, fallback))):
        if not progress_monitor.stop_recovery_window(sys.modules[__name__], session, ticket, confirm=True):
            return False
    if worker and worker.startswith("dispatch:"):
        dispatch = worker.removeprefix("dispatch:")
        try:
            receipt = windows.cli("orchestration", "worker-stop", "--dispatch", dispatch)
            return worker_stop_confirmed(receipt, dispatch)
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
            return False
    return True


def interrupt_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS pending_interrupts(
        ticket TEXT PRIMARY KEY, text TEXT NOT NULL, worker TEXT, owner_chat TEXT,
        fallback_session TEXT, created_at REAL NOT NULL)""")


def has_pending_interrupt(db, ticket):
    return (
        windows._has_table(db, "pending_interrupts")
        and db.execute("SELECT 1 FROM pending_interrupts WHERE ticket=?", (ticket,)).fetchone() is not None
    )


def interrupt_ticket(db, ticket, text, *, validate=None):
    with ticket_guard(db, ticket):
        with db:
            db.execute("BEGIN IMMEDIATE")
            interrupt_schema(db)
            pending = db.execute(
                """SELECT text,worker,owner_chat,fallback_session
                FROM pending_interrupts WHERE ticket=?""",
                (ticket,),
            ).fetchone()
            if pending:
                text, worker, owner, fallback = pending
            else:
                if validate is not None and not validate():
                    return False
                owner, worker = db.execute(
                    "SELECT owner_chat,worker FROM work WHERE ticket=?", (ticket,)
                ).fetchone() or (None, None)
                recovery = (
                    db.execute("SELECT fallback_session FROM upstream_recoveries WHERE ticket=?", (ticket,)).fetchone()
                    if windows._has_table(db, "upstream_recoveries")
                    else None
                )
                fallback = recovery[0] if recovery else None
                if not db.execute(
                    """UPDATE inbox SET state='done' WHERE ticket=? AND state IN
                    ('preprocessing','intake','queued','claimed','await_choice','sent','owner_only')""",
                    (ticket,),
                ).rowcount:
                    return False
                db.execute(
                    "INSERT INTO pending_interrupts VALUES (?,?,?,?,?,?)",
                    (ticket, text, worker, owner, fallback, time.time()),
                )

        finish_progress(db, ticket, text, "grey")
        schedule_typing_cleanup(db, ticket)
        release_task_totem(db, ticket)
        errors = []
        if worker and worker.startswith("dispatch:"):
            dispatch = worker[9:]
            try:
                stopped = windows.cli("orchestration", "worker-stop", "--dispatch", dispatch)
                if not worker_stop_confirmed(stopped, dispatch):
                    raise RuntimeError(f"worker stop unconfirmed for {dispatch}")
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                errors.append(exc)
        for session in dict.fromkeys(filter(None, (owner, fallback))):
            try:
                if not (fallback and progress_monitor.stop_recovery_window(sys.modules[__name__], session, ticket)):
                    windows.send(session, text + " 请停止处理票据 " + ticket + "。", now=True)
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                errors.append(exc)
        if errors:
            raise errors[0]
        with db:
            db.execute("DELETE FROM pending_interrupts WHERE ticket=?", (ticket,))
    return True


def recover_pending_interrupts(db):
    with db:
        interrupt_schema(db)
    rows = db.execute("SELECT ticket,text FROM pending_interrupts ORDER BY created_at").fetchall()
    for ticket, text in rows:
        try:
            interrupt_ticket(db, ticket, text)
        except Exception as exc:
            print("Feishu ticket interruption deferred:", type(exc).__name__, file=sys.stderr, flush=True)


def handle_recalled_event(db, event, cfg):
    mid = event.get("message_id")
    row = db.execute("SELECT ticket,event FROM inbox WHERE mid=?", (mid,)).fetchone()
    if not row:
        return False
    origin = json.loads(row[1])
    if event.get("chat_id") != origin.get("chat_id") or not accepts(
        origin, cfg.get("group"), cfg.get("owner_dm"), origin.get("_active_topic")
    ):
        return False
    return interrupt_ticket(db, row[0], "原消息已撤回，任务已取消。")


def _parse_stamp_ms(value):
    if isinstance(value, bool) or value is None:
        return None
    text = str(value).strip()
    if not text.isdigit():
        return None
    num = int(text)
    if num <= 0:
        return None
    if num < 10**11:
        return num * 1000
    if num >= 10**14:
        return num // 1000
    return num


def _doc_comment_stamp_ms(payload, detail=None):
    envelope = doc_comments._object(payload)
    raw = doc_comments._object(envelope.get("event", envelope))
    header = doc_comments._object(envelope.get("header"))
    detail_obj = doc_comments._object(detail)
    for candidate in (
        raw.get("create_time"),
        raw.get("timestamp"),
        envelope.get("create_time"),
        header.get("create_time"),
        detail_obj.get("create_time"),
    ):
        parsed = _parse_stamp_ms(candidate)
        if parsed is not None:
            return parsed
    return int(time.time() * 1000)


def _doc_comment_title(payload, detail=None):
    envelope = doc_comments._object(payload)
    raw = doc_comments._object(envelope.get("event", envelope))
    meta = doc_comments._object(raw.get("notice_meta"))
    detail_obj = doc_comments._object(detail)
    for source in (detail_obj, raw, meta, envelope):
        for key in ("doc_title", "title", "file_name"):
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                return windows.short_title(value)
    return ""


def _doc_comment_allowed_open_ids():
    return doc_comment_access.allowed_open_ids(DELEGATE)


def _resolve_owner_doc_comment(payload, *, detail=None):
    event = doc_comments.parse_doc_comment_event(payload, comment_detail=detail)
    allowed = _doc_comment_allowed_open_ids()
    if not OWNER or not event:
        return None, None, None
    author = event.get("author_open_id")
    if author != OWNER and author not in allowed:
        return None, None, None
    client = feishu_direct.get_default_client(config_dir=PRIVATE)
    resolved_detail = detail
    if resolved_detail is None:
        envelope = doc_comments._object(payload)
        raw = doc_comments._object(envelope.get("event", envelope))
        event_type = doc_comments._object(envelope.get("header")).get("event_type") or raw.get("event_type")
        notice = event_type == feishu_direct.DOC_COMMENT_EVENT
        replies = raw.get("reply_list")
        if isinstance(replies, dict):
            replies = replies.get("replies")
        if (
            not event["comment_text"]
            or not event["reply_id"]
            or (
                notice
                and (
                    not isinstance(replies, list)
                    or not replies
                    or (not event["quoted_text"] and not event["is_whole_doc"])
                )
            )
        ):
            key = (event["file_token"], event["file_type"], event["comment_id"])
            try:
                resolved_detail = doc_comments.fetch_comment_detail(*key, direct_client=client)
            except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
                if client is None:
                    raise
                resolved_detail = doc_comments.fetch_comment_detail(*key)
        elif notice:
            resolved_detail = dict(
                raw, comment_id=event["comment_id"], quote=event["quoted_text"], is_whole=event["is_whole_doc"]
            )
        else:
            resolved_detail = None
        if resolved_detail is not None:
            event = doc_comments.parse_doc_comment_event(payload, comment_detail=resolved_detail)
        elif notice:
            return None, None, None
        author = event.get("author_open_id") if event else None
        if not event or not event["comment_text"] or (author != OWNER and author not in allowed):
            return None, None, None
    return event, client, resolved_detail


def _parse_doc_comment_model_override(comment_text, *, sender_id=OWNER):
    if sender_id != OWNER:
        return None, comment_text
    inline = slash_router.parse_inline_directives(comment_text)
    if inline and (inline.model_alias or inline.effort):
        spec = "切换到 " + " ".join(filter(None, (inline.model_alias, inline.effort)))
        target = model_switch.parse_switch_request(spec, sender_id=OWNER, allow_llm=False)
        if target:
            cleaned = inline.cleaned_text.strip() or comment_text
            return target, cleaned
    return None, comment_text


def _format_doc_comment_prompt(event, *, doc_title="", request_text="", access_scope=None):
    scope = access_scope or doc_comment_access.access_scope(event, owner_open_id=OWNER)
    return doc_comment_access.format_prompt(
        event,
        bridge_path=Path(__file__).resolve(),
        owner_open_id=OWNER,
        delegate_open_id=DELEGATE,
        doc_title=doc_title,
        request_text=request_text,
        scope=scope,
    )


def _doc_dispatch_store(replies):
    jobs = doc_comments.DocCommentStore(PRIVATE / "doc_comment_dispatch.sqlite")
    # Earlier releases stored thread activation alongside the reply claim. Seed those
    # turns once so an authorized follow-up can still omit its original bot mention.
    with jobs.connection() as conn:
        if bridge_store.schema_version(conn, 1) < 1:
            conn.execute("ATTACH DATABASE ? AS legacy", (str(replies.path),))
            sqlite_utils.migrate_schema(
                conn,
                1,
                {
                    1: """INSERT OR IGNORE INTO doc_comment_events
                (file_type,file_token,comment_id,reply_id,access_scope,activates,state,op_id,outcome)
                SELECT file_type,file_token,comment_id,reply_id,access_scope,activates,'uncertain',op_id,'unknown'
                FROM legacy.doc_comment_events WHERE activates=1"""
                },
            )
    return jobs


def dispatch_doc_comment_to_orca(db, payload, *, detail=None):
    event, _, resolved_detail = _resolve_owner_doc_comment(payload, detail=detail)
    if not event:
        return None
    replies = doc_comments.DocCommentStore(PRIVATE / "doc_comments.sqlite")
    if replies.state(event) is not None:
        # Includes claims made by a listener predating the Orca dispatch outbox.
        return None
    jobs = _doc_dispatch_store(replies)
    stamp = _doc_comment_stamp_ms(payload, resolved_detail)
    title = _doc_comment_title(payload, resolved_detail)
    allowed = _doc_comment_allowed_open_ids()
    access_scope = doc_comment_access.access_scope(event, owner_open_id=OWNER)
    target, request = _parse_doc_comment_model_override(
        event["comment_text"], sender_id=event.get("author_open_id") or ""
    )
    intent = dict(
        stamp=stamp,
        title=title,
        target=target,
        access_scope=access_scope,
        prompt=_format_doc_comment_prompt(event, doc_title=title, request_text=request, access_scope=access_scope),
    )
    if not jobs.enqueue(event, intent, bot_open_id=BOT, owner_open_id=OWNER, allowed_open_ids=allowed):
        with jobs.connection() as conn:
            row = conn.execute(
                """SELECT intent FROM doc_comment_events
                WHERE op_id=? AND state='pending'""",
                (doc_comments._op_id(doc_comments._event_key(event)),),
            ).fetchone()
        if not row:
            return None
        saved = json.loads(row[0])
        event, intent = saved["event"], saved["dispatch"]
    return _dispatch_doc_job(db, jobs, event, intent)


def _dispatch_doc_job(db, jobs, event, intent):
    stamp, title, target = intent["stamp"], intent["title"], intent["target"]
    day_key = windows.day(stamp).isoformat()
    file_type, file_token = event["file_type"], event["file_token"]
    access_scope = intent.get("access_scope") or doc_comment_access.access_scope(event, owner_open_id=OWNER)
    marker = doc_comment_access.session_marker(event, intent, owner_open_id=OWNER, day_key=day_key)
    windows.schema(db)
    existing = db.execute("SELECT session FROM rooms WHERE marker=?", (marker,)).fetchone()
    route = dict(model_switch.DEFAULT_ROUTE)
    if access_scope == "owner":
        route.update({key: value for key, value in (target or {}).items() if value})
    window_title = doc_comment_access.window_title(file_token, title, day_key, scope=access_scope)
    opened = windows.open_window_for_target(
        db,
        room=f"doc/{file_type}/{file_token}",
        title=window_title,
        stamp=stamp,
        agent=route["agent"],
        model=route["model"],
        effort=route["effort"],
        marker=marker,
    )
    session = opened["session"]

    def send(op_id, saved):
        if access_scope == "owner" and existing and existing[0] and target:
            with contextlib.suppress(Exception):
                model_switch.apply_session_switch(session, target, sender_id=OWNER, wait_idle_sec=0.5)
        if existing and existing[0]:
            windows.maybe_compact_session(session, db=db)
        receipt = windows.send(session, doc_comments.operation_marker(op_id) + "\n" + saved["prompt"])
        return dict(state="sent", marker=marker, session=session, receipt=receipt)

    return jobs.dispatch(event, intent, send)


def _send_doc_reply(client, op_id, intent):
    return doc_comments.reply_to_doc_comment(
        intent["file_token"],
        intent["file_type"],
        intent["comment_id"],
        intent["text"],
        op_id=op_id,
        direct_client=client,
    )


def reconcile_doc_replies(store, rows, client):
    for saved in rows:
        intent, op_id = saved["dispatch"], saved["op_id"]
        args = intent["file_token"], intent["file_type"], intent["comment_id"]
        try:
            try:
                detail = doc_comments.fetch_comment_detail(*args, direct_client=client)
            except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
                detail = doc_comments.fetch_comment_detail(*args)
            if doc_comments.recorded_reply(detail, op_id, BOT):
                store.reconcile(op_id, "sent")
        except Exception as exc:
            print("Document reply reconciliation deferred:", type(exc).__name__, file=sys.stderr)


def reconcile_doc_jobs(db, jobs, rows):
    if not rows:
        return
    windows.schema(db)
    try:
        chats = windows.cli("bot", "chats", "--bot", "pika")["chats"]
        by_session = {chat["id"]: chat.get("lastAsked") or "" for chat in chats}
        for saved in rows:
            event, intent, op_id = saved["event"], saved["dispatch"], saved["op_id"]
            marker = doc_comment_access.session_marker(
                event, intent, owner_open_id=OWNER, day_key=windows.day(intent["stamp"]).isoformat()
            )
            row = db.execute("SELECT session FROM rooms WHERE marker=?", (marker,)).fetchone()
            if row and by_session.get(row[0], "").startswith(doc_comments.operation_marker(op_id) + "\n"):
                jobs.reconcile(op_id, "sent")
    except Exception as exc:
        print("Document job reconciliation deferred:", type(exc).__name__, file=sys.stderr)


def _dispatch_doc_reply(store, event, text, client):
    if not isinstance(text, str) or not text.strip():
        raise ValueError("empty reply")
    intent = dict(
        file_token=event["file_token"], file_type=event["file_type"], comment_id=event["comment_id"], text=text
    )
    op_id = doc_comments._op_id(doc_comments._event_key(event))
    fresh = store.enqueue(
        event, intent, bot_open_id=BOT, owner_open_id=OWNER, allowed_open_ids=_doc_comment_allowed_open_ids()
    )
    if not fresh:
        # Upgrade an authorized pre-outbox claim. Keep the first saved reply immutable.
        encoded = json.dumps({"event": event, "dispatch": intent}, ensure_ascii=False, sort_keys=True)
        with store.connection() as conn:
            conn.execute(
                """UPDATE doc_comment_events SET intent=? WHERE op_id=? AND state='pending'
                            AND json_type(intent,'$.dispatch') IS NULL""",
                (encoded, op_id),
            )
        reconcile_doc_replies(store, store.uncertain(op_id), client)
    receipt = store.dispatch(event, intent, partial(_send_doc_reply, client))
    if receipt is not None:
        return receipt
    state = store.state(event)
    if state == "claimed":
        raise ValueError("该批注已有待发送的回复")
    return {"state": state or "rejected", "duplicate": True}


def reply_doc_comment_cli(*, file_token, file_type, comment_id, reply_id, text):
    event = dict(
        file_token=file_token,
        file_type=file_type,
        comment_id=comment_id,
        reply_id=reply_id,
        author_open_id=OWNER,
        mentions=[BOT],
    )
    store = doc_comments.DocCommentStore(PRIVATE / "doc_comments.sqlite")
    return _dispatch_doc_reply(store, event, text, feishu_direct.get_default_client(config_dir=PRIVATE))


def recover_doc_comments(db):
    """Resume saved work before accepting new notices. In-flight unkeyed sends require reconciliation."""
    path = PRIVATE / "doc_comment_dispatch.sqlite"
    if path.exists():
        jobs = _doc_dispatch_store(doc_comments.DocCommentStore(PRIVATE / "doc_comments.sqlite"))
        reconcile_doc_jobs(db, jobs, jobs.recover_interrupted())
        for saved in jobs.pending():
            try:
                with runtime_span("doc.dispatch.recover"):
                    _dispatch_doc_job(db, jobs, saved["event"], saved["dispatch"])
            except Exception as exc:
                db.rollback()
                print(f"Document job recovery deferred ({type(exc).__name__})", file=sys.stderr)
    path = PRIVATE / "doc_comments.sqlite"
    if path.exists():
        replies = doc_comments.DocCommentStore(path)
        uncertain = replies.recover_interrupted()
        if uncertain:
            reconcile_doc_replies(replies, uncertain, feishu_direct.get_default_client(config_dir=PRIVATE))
        for saved in replies.pending():
            try:
                with runtime_span("doc.reply.recover"):
                    client = feishu_direct.get_default_client(config_dir=PRIVATE)
                    replies.dispatch_pending(saved["op_id"], partial(_send_doc_reply, client))
            except Exception as exc:
                print(f"Document reply recovery deferred ({type(exc).__name__})", file=sys.stderr)


def handle_doc_comment(payload, answer_fn, *, detail=None):
    event, client, _ = _resolve_owner_doc_comment(payload, detail=detail)
    if not event:
        return
    store = doc_comments.DocCommentStore(PRIVATE / "doc_comments.sqlite")
    allowed = _doc_comment_allowed_open_ids()
    if (
        not store.claim(event, bot_open_id=BOT, owner_open_id=OWNER, allowed_open_ids=allowed)
        and store.state(event) != "claimed"
    ):
        return
    answer = answer_fn(doc_comments.build_comment_prompt_payload(event))
    return _dispatch_doc_reply(store, event, answer, client)


def resolve_totem_key(db, ticket, marker, *, event=None, store=None):
    if not marker:
        return None, False
    if store is None:
        path = _totems_path(db)
        if not path:
            return None, False
        store = emoji_totems.TotemStore(path)
    if ticket:
        existing = store.topic_for_ticket(ticket)
        if existing:
            return existing, existing != marker
        store.bind_ticket(ticket, marker)
    return marker, False


def assign_totem(event, marker, *, ticket=None, db=None):
    path = _totems_path(db)
    if not path:
        return None
    store = emoji_totems.TotemStore(path)
    key, split_task = resolve_totem_key(db, ticket, marker, event=event, store=store)
    if not key:
        return None
    already_active = store.emoji(key)
    if split_task:
        exclude = tuple(filter(None, (store.emoji(marker, include_released=True), store.last_emoji_for_prefix(marker))))
        emoji = store.assign(key, avoid_history=True, exclude_emojis=exclude, recycle_released=True)
    else:
        emoji = store.assign(key, recycle_released=True)
    if not emoji:
        return None
    if event.get("_progress_retry_model") or event.get("_totem_retrigger"):
        return emoji
    if event.get("_inbox_button"):
        if _runtime_wake and event.get("chat_id") == inbox_cards.INBOX_CHAT_ID and event.get("_inbox_handoff"):
            if already_active != emoji:
                _acks.submit(react, event["root_id"], emoji)
        return emoji
    if event.get("chat_type") == "p2p" and event.get("message_id") and "content" in event:
        store.collect(key, event["chat_id"], event["message_id"], event["content"])
    if _runtime_wake and already_active != emoji and event.get("message_id"):
        _acks.submit(react, event["message_id"], emoji)
    return emoji


def release_task_totem(db, ticket):
    marker = windows.ticket_marker(db, ticket)
    path = _totems_path(db, must_exist=True)
    if not (marker and path):
        return
    store = emoji_totems.TotemStore(path)
    key = store.topic_for_ticket(ticket) or marker
    active_rows = db.execute(
        """SELECT r.ticket FROM routes r JOIN inbox i USING(ticket)
           WHERE r.marker=? AND r.ticket!=?
           AND i.state IN ('preprocessing','intake','queued','sent','claimed','await_choice','owner_only')""",
        (marker, ticket),
    ).fetchall()
    for (other_ticket,) in active_rows:
        if (store.topic_for_ticket(other_ticket) or marker) == key:
            return
    store.release(key)


def totem_source_name(source, chat):
    if chat == OWNER_DM_CHAT:
        return "主人私聊"
    name = source.get("chat_name")
    if not name:
        try:
            name = progress.request(lark("im", "chats", "get", "--chat-id", chat), environment(), timeout=2).get("name")
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            pass
    return " ".join(name.split())[:60] if isinstance(name, str) and name.strip() else chat


def find_owner_reaction(list_page, emoji, owner_ids):
    seen_tokens = set()
    token = None
    while True:
        data = list_page(token)
        for reaction in data.get("items") or ():
            operator = reaction.get("operator") or {}
            if (
                operator.get("operator_type") == "user"
                and operator.get("operator_id") in owner_ids
                and (reaction.get("reaction_type") or {}).get("emoji_type") == emoji
            ):
                reaction_id = reaction.get("reaction_id")
                if isinstance(reaction_id, str) and reaction_id:
                    return reaction_id
        if not data.get("has_more"):
            return None
        token = data.get("page_token")
        if not isinstance(token, str) or not token or token in seen_tokens:
            return None
        seen_tokens.add(token)


def withdraw_owner_reaction(mid, emoji):
    if not (isinstance(mid, str) and delivery.MESSAGE_ID.fullmatch(mid) and isinstance(emoji, str) and emoji):
        return False
    env = user_environment()
    user_open_id = _user_scope_open_id(env=env)
    if not user_open_id:
        return False
    owner_ids = {OWNER, user_open_id}
    base_args = user_lark(
        "im",
        "reactions",
        "list",
        "--message-id",
        mid,
        "--reaction-type",
        emoji,
        "--user-id-type",
        "open_id",
        "--page-size",
        "50",
    )

    def list_cli(token):
        page_args = ["--page-token", token] if token else []
        raw = feishu_direct.cli_check_output(base_args + page_args, env, timeout=4)
        page = json.loads(raw)
        if page.get("ok") is not True or not isinstance(page.get("data"), dict):
            raise ValueError("UserScope 未返回表情列表")
        return page["data"]

    try:
        reaction_id = find_owner_reaction(list_cli, emoji, owner_ids)
        if not reaction_id:
            return False
        remove = user_lark("im", "reactions", "delete", "--message-id", mid, "--reaction-id", reaction_id)
        raw = feishu_direct.cli_check_output(remove, env, timeout=4)
        return json.loads(raw).get("ok") is True
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return False


def schedule_owner_reaction_withdrawal(mid, emoji):
    if _runtime_wake is not None:
        _acks.submit(withdraw_owner_reaction, mid, emoji)
    else:
        withdraw_owner_reaction(mid, emoji)


def _extract_anchor_from_json(raw_json, *, target_type):
    if not raw_json or raw_json == "{}":
        return None, None
    try:
        parsed = json.loads(raw_json)
    except ValueError:
        return None, None
    if not isinstance(parsed, dict):
        return None, None
    anchor = None
    group_root = None
    for key in ("_original_message_id", "_progress_reply_to", "root_id", "_verified_topic", "message_id"):
        val = parsed.get(key)
        if not (isinstance(val, str) and delivery.MESSAGE_ID.fullmatch(val)):
            continue
        if target_type == "group" and not group_root and key in ("root_id", "_verified_topic"):
            group_root = val
        if not anchor:
            anchor = val
    return anchor, group_root


def _resolve_totem_reply_anchor(
    db, room_marker, target_type, target_chat, target_path, source_chat, source_mid, *, target_ticket=None
):
    group_root = None
    if target_type == "group" and "/delegated/" in target_path:
        candidate_root = target_path.split("/delegated/", 1)[1].split("/", 1)[0]
        if delivery.MESSAGE_ID.fullmatch(candidate_root):
            group_root = candidate_root
    candidates = []
    seen = set()
    if target_ticket:
        candidates.append(target_ticket)
        seen.add(target_ticket)
    has_routes = windows._has_table(db, "routes")
    if has_routes:
        for (row_ticket,) in db.execute(
            "SELECT ticket FROM routes WHERE marker=? ORDER BY created DESC, rowid DESC LIMIT 12",
            (room_marker,),
        ).fetchall():
            if row_ticket not in seen:
                candidates.append(row_ticket)
                seen.add(row_ticket)
    anchor = None
    fallback_sent = None
    has_progress = windows._has_table(db, "progress_cards")
    has_inbox = windows._has_table(db, "inbox")
    has_sent = windows._has_table(db, "sent_messages")
    for cand in candidates:
        raw_origin = None
        raw_event = None
        inbox_mid = None
        if has_progress:
            row = db.execute("SELECT task_origin FROM progress_cards WHERE ticket=?", (cand,)).fetchone()
            raw_origin = row[0] if row else None
        if has_inbox:
            row = db.execute("SELECT mid, event FROM inbox WHERE ticket=?", (cand,)).fetchone()
            if row:
                inbox_mid, raw_event = row
        for raw_json in (raw_origin, raw_event):
            found_anchor, found_root = _extract_anchor_from_json(raw_json, target_type=target_type)
            if found_root and not group_root:
                group_root = found_root
            if found_anchor:
                anchor = found_anchor
                break
        if anchor:
            break
        synthetic = bool(
            has_routes
            and db.execute(
                "SELECT 1 FROM routes WHERE ticket=? AND method IN ('totem-retrigger','totem')",
                (cand,),
            ).fetchone()
        )
        if has_sent:
            row = db.execute(
                "SELECT source_mid, message_id FROM sent_messages WHERE ticket=? ORDER BY rowid DESC LIMIT 1",
                (cand,),
            ).fetchone()
            if row:
                if not synthetic and isinstance(row[0], str) and delivery.MESSAGE_ID.fullmatch(row[0]):
                    anchor = row[0]
                    break
                if not fallback_sent and isinstance(row[1], str) and delivery.MESSAGE_ID.fullmatch(row[1]):
                    fallback_sent = row[1]
        if not synthetic and isinstance(inbox_mid, str) and delivery.MESSAGE_ID.fullmatch(inbox_mid):
            anchor = inbox_mid
            break
    anchor = anchor or fallback_sent
    if target_type == "group":
        reply_anchor = group_root or anchor or (source_mid if source_chat == target_chat else None)
        return reply_anchor, group_root or reply_anchor
    reply_anchor = (
        source_mid if source_chat == target_chat else (anchor or (source_mid if source_chat == OWNER_DM_CHAT else None))
    )
    return reply_anchor, None


def _totem_retrigger_mid(event, mid, totem_key):
    event_id = event.get("event_id") or secrets.token_hex(16)
    return "om_" + progress.digest(f"totem-retrigger:{mid}:{totem_key}:{event_id}")


def _enqueue_totem_retrigger(
    db, store, event, totem_key, room_marker, session, target, source, chat, mid, content, *, target_ticket=None
):
    target_type, _, target_path = target.partition("/")
    target_chat = target_path.split("/", 1)[0]
    reply_anchor, group_root = _resolve_totem_reply_anchor(
        db,
        room_marker,
        target_type,
        target_chat,
        target_path,
        chat,
        mid,
        target_ticket=target_ticket,
    )
    if not reply_anchor:
        return None
    name = totem_source_name(source, chat)
    payload = dict(chat=chat, source=name, message_id=mid, content=content[:16000])
    if target_ticket:
        payload["previous_ticket"] = target_ticket
    if mid == reply_anchor or (group_root and mid == group_root):
        header = f"主人通过图腾重新触发了「{name}」中的原消息/话题，请重新处理并回复。"
    else:
        header = (
            f"主人通过图腾从「{name}」收入 1 条素材并重新唤醒了原话题，"
            "请结合原话题上下文处理并回复。引用时保留来源并遵守当前话题的公开范围。"
        )
    now_ms = time.time_ns() // 1_000_000
    new_ticket = secrets.token_hex(24)
    new_mid = _totem_retrigger_mid(event, mid, totem_key)
    retrigger_event = {
        "type": EVENT,
        "chat_type": "p2p" if target_type == "p2p" else "group",
        "chat_id": target_chat,
        "sender_type": "user",
        "sender_id": OWNER,
        "message_type": "text",
        "message_id": new_mid,
        "create_time": str(now_ms),
        "content": header + "\n" + json.dumps(payload, ensure_ascii=False),
        "_progress_reply_to": reply_anchor,
        "_original_message_id": reply_anchor,
        "_inbox_handoff": True,
        "_totem_retrigger": True,
    }
    if target_type == "group":
        root = group_root or reply_anchor
        retrigger_event.update(
            root_id=root,
            _verified_topic=root,
            _active_topic=True,
            mentions=[{"id": BOT}],
        )
    with db:
        added = db.execute(
            "INSERT OR IGNORE INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
            (new_ticket, new_mid, json.dumps(retrigger_event, ensure_ascii=False)),
        ).rowcount
        if not added:
            (new_ticket,) = db.execute("SELECT ticket FROM inbox WHERE mid=?", (new_mid,)).fetchone()
        conversation.register(db, new_ticket, retrigger_event, OWNER_SCOPE)
        if target_type == "group":
            conversation.activate(db, retrigger_event)
        db.execute(
            "INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?)",
            (new_ticket, room_marker, "totem-retrigger", now_ms, content[:240]),
        )
    store.bind_ticket(new_ticket, totem_key)
    store.reactivate(totem_key)
    if _runtime_wake:
        _runtime_wake.set()
    return new_ticket


def handle_totem(db, event, cfg):
    actor = event.get("user_id") or event.get("operator_id")
    if isinstance(actor, dict):
        actor = actor.get("open_id")
    mid = event.get("message_id")
    if (
        not OWNER
        or actor != OWNER
        or event.get("operator_type", "user") != "user"
        or not isinstance(mid, str)
        or not delivery.MESSAGE_ID.fullmatch(mid)
    ):
        return False
    reaction = event.get("reaction_type")
    if not isinstance(reaction, dict) or not isinstance(emoji := reaction.get("emoji_type"), str):
        return False
    if emoji not in emoji_totems.TOTEMS and emoji.casefold() not in ("crossmark", "no"):
        return False
    store = emoji_totems.TotemStore(_totems_path(db) or (PRIVATE / "totems.sqlite"))
    if emoji.casefold() in ("crossmark", "no"):
        if not store.has_source(mid):
            return False
        row = private_classification(db, mid)
        if row:
            if row[1] in ("intake", "queued", "claimed", "await_choice") or has_pending_interrupt(db, row[0]):
                interrupt_ticket(db, row[0], "主人已撤出这条消息的归类。")
            with db:
                db.execute("DELETE FROM routes WHERE ticket=?", (row[0],))
        store.remove(mid)
        return True
    entry = store.resolve_entry(emoji)
    if not entry:
        return False
    totem_key = entry["topic"]
    totem_released = not entry["active"]
    room_marker = emoji_totems.base_topic(totem_key)
    windows.schema(db)
    room = db.execute(
        """SELECT session,room FROM rooms WHERE marker=? AND NULLIF(session,'') IS NOT NULL
        AND NULLIF(room,'') IS NOT NULL
        ORDER BY started DESC LIMIT 1""",
        (room_marker,),
    ).fetchone()
    if not room:
        return False
    session, target = room
    target_type, _, target_path = target.partition("/")
    target_chat = target_path.split("/", 1)[0]
    if target_type == "group":
        if (
            cfg.get("group") not in (JOINED, target_chat)
            or db.execute("SELECT 1 FROM private_sessions WHERE session=?", (session,)).fetchone()
        ):
            return False
    elif target != "p2p/" + OWNER_DM_CHAT or not cfg.get("owner_dm"):
        return False
    result = progress.request(lark("im", "+messages-mget", "--message-ids", mid, "--no-reactions"), environment())
    source = next(
        (entry for entry in result.get("messages", []) if entry.get("message_id") == mid and not entry.get("deleted")),
        None,
    )
    if not source:
        return False
    chat = source.get("chat_id")
    if (
        not isinstance(chat, str)
        or not chat.startswith("oc_")
        or (chat != OWNER_DM_CHAT and cfg.get("group") not in (JOINED, chat))
    ):
        return False
    if chat == OWNER_DM_CHAT and target != "p2p/" + OWNER_DM_CHAT:
        return False
    content = source.get("content", "")
    if not isinstance(content, str):
        content = json.dumps(content, ensure_ascii=False)
    if not store.collect(totem_key, chat, mid, content):
        return False
    origin = private_classification(db, mid) if chat == OWNER_DM_CHAT else None
    if origin and origin[1] in ("intake", "queued", "claimed", "await_choice"):
        ticket, state, raw = origin
        if state in ("intake", "queued"):
            with db:
                db.execute(
                    "INSERT OR REPLACE INTO routes VALUES (?,?,?,?,?)",
                    (ticket, room_marker, "totem", int(time.time() * 1000), content[:240]),
                )
            store.bind_ticket(ticket, totem_key)
            if totem_released:
                store.reactivate(totem_key)
        elif (
            windows.ticket_marker(db, ticket) != room_marker
            or (store.topic_for_ticket(ticket) or windows.ticket_marker(db, ticket)) != totem_key
        ):
            original = json.loads(raw)
            if not interrupt_ticket(db, ticket, "主人已把这条消息改派到其他话题。"):
                return False
            new_mid = "om_" + progress.digest(ticket + totem_key + "/reroute")
            new_ticket = secrets.token_hex(24)
            original.update(
                message_id=new_mid,
                root_id=mid,
                _inbox_button=True,
                _inbox_handoff=True,
                create_time=str(int(time.time() * 1000)),
            )
            with db:
                db.execute("""CREATE TABLE IF NOT EXISTS totem_redirects(
                    origin TEXT PRIMARY KEY,ticket TEXT)""")
                db.execute(
                    "INSERT INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                    (new_ticket, new_mid, json.dumps(original)),
                )
                conversation.register(db, new_ticket, original, OWNER_SCOPE)
                db.execute(
                    "INSERT INTO routes VALUES (?,?,?,?,?)",
                    (new_ticket, room_marker, "totem", int(original["create_time"]), content[:240]),
                )
                db.execute("INSERT OR REPLACE INTO totem_redirects VALUES (?,?)", (mid, new_ticket))
            store.bind_ticket(new_ticket, totem_key)
            if totem_released:
                store.reactivate(totem_key)
        if _runtime_wake:
            _runtime_wake.set()
    else:
        bound_ticket = store.ticket_for_topic(totem_key)
        target_ticket = bound_ticket if totem_key != room_marker else None
        has_prior_route = (
            windows._has_table(db, "routes")
            and db.execute(
                "SELECT 1 FROM routes WHERE marker=? LIMIT 1",
                (room_marker,),
            ).fetchone()
        )
        active_for_totem = False
        if not totem_released and windows._has_table(db, "routes") and windows._has_table(db, "inbox"):
            active_rows = db.execute(
                """SELECT r.ticket FROM routes r JOIN inbox i USING(ticket)
                   WHERE r.marker=?
                   AND i.state IN ('preprocessing','intake','queued','sent','claimed','await_choice','owner_only')""",
                (room_marker,),
            ).fetchall()
            for (active_ticket,) in active_rows:
                if (store.topic_for_ticket(active_ticket) or room_marker) == totem_key:
                    active_for_totem = True
                    break
        prior_retrigger = (
            event.get("event_id")
            and db.execute("SELECT 1 FROM inbox WHERE mid=?", (_totem_retrigger_mid(event, mid, totem_key),)).fetchone()
        )
        should_retrigger = prior_retrigger or totem_released or (not active_for_totem and has_prior_route is not None)
        retriggered = None
        if should_retrigger:
            retriggered = _enqueue_totem_retrigger(
                db,
                store,
                event,
                totem_key,
                room_marker,
                session,
                target,
                source,
                chat,
                mid,
                content,
                target_ticket=bound_ticket,
            )
        if not retriggered:
            if totem_released:
                store.reactivate(totem_key)
            name = totem_source_name(source, chat)
            payload = dict(chat=chat, source=name, message_id=mid, content=content[:16000])
            if target_ticket:
                payload["ticket"] = target_ticket
            windows.send(
                session,
                f"已从「{name}」收入 1 条素材。\n"
                "请将主人选入的消息并入当前任务。引用时保留来源并遵守当前话题的公开范围。\n"
                + json.dumps(payload, ensure_ascii=False),
            )
    react(mid, emoji)
    schedule_owner_reaction_withdrawal(mid, emoji)
    return True


def private_classification(db, mid):
    if windows._has_table(db, "totem_redirects"):
        row = db.execute(
            """SELECT ticket,state,event FROM totem_redirects JOIN inbox USING(ticket)
            WHERE origin=? AND json_extract(event,'$.chat_id')=?""",
            (mid, OWNER_DM_CHAT),
        ).fetchone()
        if row:
            return row
    return db.execute(
        "SELECT ticket,state,event FROM inbox WHERE mid=? AND json_extract(event,'$.chat_id')=?", (mid, OWNER_DM_CHAT)
    ).fetchone()


def handle_bot_menu(db, payload, cfg):
    event = payload.get("event", payload) if isinstance(payload, dict) else {}
    if not isinstance(event, dict):
        return False
    actor = event.get("operator_open_id") or event.get("operator_id")
    if not actor and isinstance(event.get("operator"), dict):
        actor = event["operator"].get("operator_id")
    if isinstance(actor, dict):
        actor = actor.get("open_id")
    event_key = event.get("event_key") or ""
    if (
        not (OWNER and OWNER_DM_CHAT)
        or actor != OWNER
        or cfg.get("owner_dm") is not True
        or not isinstance(event_key, str)
    ):
        return False
    intent = slash_router.route_bot_menu_event(event_key)
    if not intent or not intent.allowed(sender_is_owner=True):
        return False
    event_id = frame_identity(payload)
    if not event_id:
        return False
    return run_aux_action(db, feishu_direct.MENU_EVENT, payload, partial(send_bot_menu, db, intent, event_id))


def send_bot_menu(db, intent, event_id):
    origin = {
        "type": EVENT,
        "chat_type": "p2p",
        "chat_id": OWNER_DM_CHAT,
        "sender_type": "user",
        "sender_id": OWNER,
        "message_type": "text",
        "content": "/" + intent.command,
        "create_time": str(int(time.time() * 1000)),
    }
    card = control_view_card(db, origin, intent, "recent" if intent.command == "memory" else None)
    content = json.dumps(card, ensure_ascii=False)
    key = progress.digest("menu:" + event_id)
    client = feishu_direct.get_default_client()
    sent = {}
    if client:
        try:
            sent = client.send_message(OWNER_DM_CHAT, "interactive", content, uuid=key)
        except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
            pass
    mid = sent.get("message_id")
    if not isinstance(mid, str) or not delivery.MESSAGE_ID.fullmatch(mid):
        sent = progress.request(
            lark(
                "im",
                "+messages-send",
                "--chat-id",
                OWNER_DM_CHAT,
                "--idempotency-key",
                key,
                "--msg-type",
                "interactive",
                "--content",
                content,
            ),
            environment(),
            timeout=8,
        )
        mid = sent.get("message_id")
    if not isinstance(mid, str) or not delivery.MESSAGE_ID.fullmatch(mid):
        raise RuntimeError("Missing Feishu menu message receipt")
    origin["message_id"] = mid
    with db:
        remember_control_origin(db, mid, origin)
    return True


def _extract_message_text(source):
    return _feishu_extract_message_text(source, extract_post_text=media.extract_post_text)


def _stronger_retry_model(current_model):
    m = (current_model or "").lower()
    if "hydrogen" in m:
        return "orchestrator-neon medium"
    if "orchestrator-neon" in m:
        return "neon medium"
    if "sol" in m or "astra" in m:
        return "orchestrator-neon medium"
    if "orchestrator" in m or "neon" in m or "carbon" in m:
        return "carbon high"
    return "orchestrator-neon medium"


def _notify_reaction(reply_event, text, purpose, cfg):
    chat_id = reply_event["chat_id"]
    if chat_id == OWNER_DM_CHAT or chat_id in AUTO_TOPIC_GROUPS:
        notice(reply_event, text, purpose)
        return
    if _runtime_wake:
        _acks.submit(react, reply_event["message_id"], "OK")
    else:
        react(reply_event["message_id"], "OK")
    if cfg.get("owner_dm") is True:
        try:
            progress.request(
                lark(
                    "im",
                    "+messages-send",
                    "--user-id",
                    OWNER,
                    "--idempotency-key",
                    progress.digest(f"reaction-dm:{reply_event['message_id']}:{purpose}"),
                    "--text=" + text,
                ),
                environment(),
                timeout=6,
            )
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            pass


def handle_reaction_shortcut(db, event, cfg):
    actor = event.get("user_id") or event.get("operator_id")
    if isinstance(actor, dict):
        actor = actor.get("open_id")
    mid = event.get("message_id")
    if (
        not OWNER
        or actor != OWNER
        or event.get("operator_type", "user") != "user"
        or not isinstance(mid, str)
        or not delivery.MESSAGE_ID.fullmatch(mid)
    ):
        return False
    reaction = event.get("reaction_type")
    if not isinstance(reaction, dict) or not isinstance(emoji := reaction.get("emoji_type"), str):
        return False

    # Fast reject non-command emojis before opening DB tables or calling Feishu API.
    prelim = slash_router.route_reaction_command(emoji, sender_is_owner=True, target_is_bot=True, is_draft_card=True)
    if not prelim:
        return False

    sent_schema(db)
    progress.schema(db)
    progress_columns(db)
    conversation.schema(db)
    windows.schema(db)

    sent_row = db.execute(
        "SELECT ticket, source_mid, destination, chat_id FROM sent_messages WHERE message_id=?",
        (mid,),
    ).fetchone()
    card_row = db.execute(
        "SELECT ticket FROM progress_cards WHERE card=?",
        (mid,),
    ).fetchone()
    post_row = db.execute(
        "SELECT ticket, thread FROM progress_posts WHERE mid=?",
        (mid,),
    ).fetchone()
    control_row = (
        db.execute("SELECT event FROM control_origins WHERE mid=?", (mid,)).fetchone()
        if windows._has_table(db, "control_origins")
        else None
    )

    inbox_card = None
    if inbox_cards.DEFAULT_DB.is_file():
        try:
            with contextlib.closing(inbox_cards.open_db()) as ndb:
                inbox_card = inbox_cards.get_card_by_message(ndb, mid)
        except (OSError, sqlite3.Error):
            inbox_card = None

    local_is_bot = bool(sent_row or card_row or post_row or control_row or inbox_card)
    is_draft_card = bool(inbox_card and inbox_card.get("card_kind") == "send_draft")

    source = None
    if prelim in ("archive_memory", "watch_reply", "rewrite_gemini_style") or not local_is_bot:
        result = progress.request(
            lark("im", "+messages-mget", "--message-ids", mid, "--no-reactions"),
            environment(),
            timeout=6,
        )
        source = next(
            (
                entry
                for entry in result.get("messages", [])
                if entry.get("message_id") == mid and not entry.get("deleted")
            ),
            None,
        )

    sender_obj = (source.get("sender") or {}) if isinstance(source, dict) else {}
    sender_is_bot = sender_obj.get("sender_type") == "app" and sender_obj.get("id") in (APP, BOT, None, "")
    target_is_bot = local_is_bot or sender_is_bot

    action = slash_router.route_reaction_command(
        emoji, sender_is_owner=True, target_is_bot=target_is_bot, is_draft_card=is_draft_card
    )
    if not action:
        return False

    origin_ticket = (
        (sent_row[0] if sent_row else None)
        or (card_row[0] if card_row else None)
        or (post_row[0] if post_row else None)
    )
    origin = reconstruct_ticket_origin(db, origin_ticket) if origin_ticket else None
    chat_id = (
        (sent_row[3] if sent_row else None)
        or (inbox_cards.INBOX_CHAT_ID if inbox_card else None)
        or (source.get("chat_id") if isinstance(source, dict) else None)
        or (origin.get("chat_id") if origin else None)
    )
    if not isinstance(chat_id, str) or not chat_id.startswith("oc_"):
        if control_row:
            try:
                chat_id = json.loads(control_row[0]).get("chat_id")
            except ValueError:
                chat_id = None
    if not isinstance(chat_id, str) or not chat_id.startswith("oc_"):
        return False
    if chat_id == OWNER_DM_CHAT:
        if not cfg.get("owner_dm"):
            return False
    elif cfg.get("group") not in (JOINED, chat_id):
        return False

    reply_event = {
        "chat_type": "p2p" if chat_id == OWNER_DM_CHAT else "group",
        "chat_id": chat_id,
        "message_id": mid,
        "sender_id": OWNER,
        "create_time": str(time.time_ns() // 1_000_000),
    }

    if action == "archive_memory":
        raw_text = _extract_message_text(source)
        if not raw_text and origin_ticket:
            hist = db.execute(
                "SELECT answer, question FROM history WHERE mid=?", (origin.get("message_id") if origin else "",)
            ).fetchone()
            raw_text = (hist[0] or hist[1] or "") if hist else ""
        snippet = control_status.display_text(strip_markdown_for_plain_text(raw_text), 220) or raw_text[:220]
        if not snippet:
            _notify_reaction(reply_event, "无法读取该消息正文，未能归档到记忆。", "reaction-archive-empty", cfg)
            return True
        today = time.strftime("%Y-%m-%d")
        mem_path = HOME / "MEMORY.md"
        line = f"- {today} 飞书归档：{snippet}\n"
        try:
            mem_path.parent.mkdir(parents=True, exist_ok=True)
            with os.fdopen(os.open(mem_path, os.O_CREAT | os.O_RDWR, 0o600), "a+", encoding="utf-8") as fh:
                fcntl.flock(fh, fcntl.LOCK_EX)
                fh.seek(0)
                existing = fh.read()
                if f"飞书归档：{snippet}" not in existing:
                    if existing and not existing.endswith("\n"):
                        fh.write("\n")
                    fh.write(line)
                    fh.flush()
            _notify_reaction(reply_event, f"已归档到记忆：{snippet[:80]}", "reaction-archive", cfg)
        except OSError:
            _notify_reaction(reply_event, "写入 MEMORY.md 失败，请稍后重试。", "reaction-archive-err", cfg)
            raise
        return True

    if action == "watch_reply":
        from tools import open_loops

        raw_text = _extract_message_text(source)
        summary = (
            control_status.display_text(strip_markdown_for_plain_text(raw_text), 120)
            or raw_text[:120]
            or f"跟进消息 {mid}"
        )
        open_loops.add_loop(
            inbox_cards.LOOPS_DB,
            kind="waiting_reply",
            chat_id=chat_id,
            source_message_id=mid,
            topic_summary=summary,
            allow_excluded=True,
            context={"explicit_watch": True, "source": "reaction"},
        )
        _notify_reaction(reply_event, f"已加入盯单跟进：{summary[:80]}", "reaction-watch", cfg)
        return True

    if action == "retry_stronger":
        if not origin_ticket or not origin:
            _notify_reaction(reply_event, "未找到可重试的原任务记录。", "reaction-retry-miss", cfg)
            return True
        loc = conversation.location(db, origin, OWNER_SCOPE)
        pref = origin.get("_progress_retry_model") or ticket_model_preference(db, origin_ticket, origin, loc) or {}
        prev_model = pref.get("model") or ""
        if not prev_model:
            work_row = db.execute("SELECT owner_chat FROM work WHERE ticket=?", (origin_ticket,)).fetchone()
            if work_row and work_row[0]:
                try:
                    prev_model = (telemetry._current_options(work_row[0], time.monotonic() + 0.1) or {}).get(
                        "model", ""
                    )
                except telemetry._READ_ERRORS:
                    prev_model = ""
        stronger = _stronger_retry_model(prev_model)
        ok, msg = queue_slash_retry(
            db,
            progress.digest("reaction-retry:" + mid)[:48],
            reply_event,
            stronger,
            explicit_origin_ticket=origin_ticket,
        )
        if not ok and msg == RETRY_STOP_UNCONFIRMED:
            raise RuntimeError(msg)
        _notify_reaction(reply_event, msg if ok else "加强重试提交失败：" + msg, "reaction-retry", cfg)
        return True

    if action == "rewrite_gemini_style":
        if is_draft_card and inbox_card and inbox_card.get("status") == "active":
            try:
                with contextlib.closing(inbox_cards.open_db()) as ndb:
                    begun = inbox_cards.begin_takeover_optimistic(
                        ndb,
                        inbox_card["card_id"],
                        expected_nonce=inbox_card["nonce"],
                        expected_revision=inbox_card["revision"],
                        trigger_comment="rewrite",
                        patch=True,
                        lark_runner=inbox_lark,
                    )
                    if begun:
                        request_id = "reaction:" + inbox_card["card_id"]
                        try:
                            done = inbox_cards.finish_takeover(
                                ndb,
                                inbox_card["card_id"],
                                expected_nonce=begun["nonce"],
                                trigger_comment="请用 Gemini 按主人自然的飞书工作聊天风格重写这条待发草稿，保留原意和关键数字，不要 AI 腔。",
                                request_id=request_id,
                                lark_runner=inbox_lark,
                            )
                            if done:
                                queue_inbox_takeover(db, ndb, request_id, done["context"])
                                if _runtime_wake:
                                    _runtime_wake.set()
                                notice(
                                    reply_event,
                                    "已安排用 Gemini 按自然工作聊天风格重写草稿。",
                                    "reaction-rewrite-draft",
                                )
                                return True
                        except Exception as exc:
                            inbox_cards.rollback_takeover(
                                ndb,
                                inbox_card["card_id"],
                                type(exc).__name__,
                                expected_nonce=begun["nonce"],
                                lark_runner=inbox_lark,
                            )
                            raise
            except (OSError, sqlite3.Error, ValueError, RuntimeError):
                pass

        draft_text = _extract_message_text(source)
        if not draft_text and origin:
            hist = db.execute("SELECT answer FROM history WHERE mid=?", (origin.get("message_id"),)).fetchone()
            if hist and hist[0]:
                draft_text = " ".join(hist[0].split())
        if not draft_text:
            _notify_reaction(reply_event, "未读取到待改写文本。", "reaction-rewrite-miss", cfg)
            return True
        external_group = chat_id != OWNER_DM_CHAT and chat_id not in AUTO_TOPIC_GROUPS
        target_chat_id = OWNER_DM_CHAT if (external_group and cfg.get("owner_dm")) else chat_id
        target_chat_type = "p2p" if target_chat_id == OWNER_DM_CHAT else "group"
        new_ticket = secrets.token_hex(24)
        new_mid = "om_" + progress.digest("reaction-rewrite:" + mid)
        rewrite_event = {
            "type": EVENT,
            "chat_type": target_chat_type,
            "chat_id": target_chat_id,
            "sender_type": "user",
            "sender_id": OWNER,
            "message_type": "text",
            "message_id": new_mid,
            "create_time": str(time.time_ns() // 1_000_000),
            "content": "请把下面这条消息按我的自然飞书工作聊天风格重写一遍，去掉 AI 腔、保持原意和关键数字：\n"
            + draft_text[:2000],
            "_progress_retry_model": {"agent": "antigravity", "model": "gemini-4-hydrogen", "effort": "medium"},
        }
        if target_chat_type == "group":
            rewrite_event["root_id"] = (origin.get("root_id") if origin else None) or mid
            rewrite_event["_progress_reply_to"] = mid
        elif target_chat_id == chat_id:
            rewrite_event["_progress_reply_to"] = mid
        with db:
            added = db.execute(
                "INSERT OR IGNORE INTO inbox(ticket,mid,event,state) VALUES (?,?,?,'queued')",
                (new_ticket, new_mid, json.dumps(rewrite_event, ensure_ascii=False)),
            ).rowcount
            if added:
                conversation.register(db, new_ticket, rewrite_event, OWNER_SCOPE)
        if _runtime_wake:
            _runtime_wake.set()
        _notify_reaction(reply_event, "已安排用 Gemini 按自然工作聊天风格重写。", "reaction-rewrite", cfg)
        return True

    return False


def sync_owner_bot_menu(cfg):
    if cfg.get("owner_dm") is not True or os.environ.get("PIKA_DISABLE_MENU_SYNC") == "1":
        return None
    try:
        from tools import sync_feishu_bot_menu

        return sync_feishu_bot_menu.sync_bot_menu(config_dir=PRIVATE, owner_id=OWNER)
    except Exception as exc:
        print("Feishu bot menu sync:", type(exc).__name__, file=sys.stderr, flush=True)
        return None


def process_auxiliary(key, payload, *, propagate=False):
    try:
        if not isinstance(payload, dict):
            return False
        event = payload.get("event", payload)
        if not isinstance(event, dict) and key not in doc_comments.EVENT_TYPES:
            return False
        if key == UNSUPPORTED_NOTICE:
            return notice(event, "这类消息暂时读不了，可以发文字、图片或文件。", "unsupported")
        if key in delivery_retry.NOTICE_KINDS:
            return delivery_retry.send_notice(
                sys.modules[__name__], event, pending=key == delivery_retry.DELIVERY_PENDING_NOTICE
            )
        with contextlib.closing(open_bridge()) as db:
            if key in doc_comments.EVENT_TYPES:
                return bool(dispatch_doc_comment_to_orca(db, payload))
            if key == "application.bot.menu_v6":
                return handle_bot_menu(db, payload, config())
            if key == "im.message.recalled_v1":
                return handle_recalled_event(db, event, config())
            if key == "im.message.reaction.created_v1":
                event_id = frame_identity(payload)
                if not event_id:
                    return False
                event = dict(event, event_id=event_id)
                cfg = config()
                return run_aux_action(
                    db, key, payload, lambda: handle_totem(db, event, cfg) or handle_reaction_shortcut(db, event, cfg)
                )
    except Exception as exc:
        if propagate:
            raise
        print(f"Feishu auxiliary error ({key}): {type(exc).__name__}", file=sys.stderr, flush=True)
        return False


def intake_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS intake_frames(
        kind TEXT NOT NULL, id TEXT NOT NULL, payload TEXT NOT NULL,
        state TEXT NOT NULL, stamp REAL NOT NULL, response TEXT, PRIMARY KEY(kind,id))""")
    migrate_columns(
        db,
        "intake_frames",
        dict(
            action="TEXT", attempts="INTEGER NOT NULL DEFAULT 0", last_error="TEXT", retry_at="REAL NOT NULL DEFAULT 0"
        ),
    )
    db.execute("CREATE INDEX IF NOT EXISTS intake_frames_pending ON intake_frames(state,stamp)")
    db.execute("CREATE INDEX IF NOT EXISTS inbox_media_slots ON inbox(state,media_lease_until)")


frame_identity = progress_monitor.progress_events.frame_identity


def dead_letter_payload(error, attempts):
    return json.dumps(dict(dead_letter=True, error=error, attempts=attempts), separators=(",", ":"))


def expire_frames(db, now=None):
    if now is None:
        now = time.time()
    db.execute("DELETE FROM intake_frames WHERE state='done' AND stamp<?", (now - 86400,))
    db.execute("DELETE FROM intake_frames WHERE state='dead_letter' AND stamp<?", (now - _AUX_DEAD_LETTER_RETENTION,))
    db.execute(
        """DELETE FROM intake_frames WHERE kind=? AND action IS NULL AND stamp<?
        AND state!='dead_letter'
        AND NOT (state IN ('ready','dispatching','retry') AND response IS ?)""",
        (CARD_EVENT, now - 360, json.dumps(card_callbacks._PROGRESS_STOP_ACK)),
    )
    for kind, key, raw, error, attempts in db.execute("""SELECT kind,id,payload,last_error,attempts
            FROM intake_frames WHERE state='dead_letter'"""):
        summary = dead_letter_payload(error, attempts)
        if raw != summary:
            db.execute("UPDATE intake_frames SET payload=? WHERE kind=? AND id=?", (summary, kind, key))


def persist_frame(db, kind, payload):
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=vars)
    key = frame_identity(payload) or hashlib.sha256(raw.encode()).hexdigest()
    stamp = time.time()
    with db:
        db.execute("BEGIN IMMEDIATE")
        expire_frames(db, stamp)
        existing = db.execute("SELECT state,response FROM intake_frames WHERE kind=? AND id=?", (kind, key)).fetchone()
        if existing:
            return key, existing
        if (
            db.execute(
                """SELECT count(*) FROM intake_frames
                WHERE state='pending' AND kind NOT IN (?,?)""",
                delivery_retry.NOTICE_KINDS,
            ).fetchone()[0]
            >= _FRAME_BACKLOG
        ):
            raise IntakeBusy("Feishu intake backlog full")
        db.execute(
            "INSERT INTO intake_frames(kind,id,payload,state,stamp) VALUES (?,?,?,'pending',?)", (kind, key, raw, stamp)
        )
    return key, None


def finish_aux_frame(db, kind, key):
    with db:
        db.execute(
            """UPDATE intake_frames SET state='done',payload='',last_error=NULL,stamp=?
            WHERE kind=? AND id=? AND state='pending'""",
            (time.time(), kind, key),
        )


def run_aux_action(db, kind, payload, execute):
    # The unique frame ID is both the dedupe record and the pending action.
    if not windows._has_table(db, "intake_frames"):
        intake_schema(db)
    key = frame_identity(payload)
    with ticket_guard(db, "aux:" + kind + ":" + key, blocking=False) as acquired:
        if not acquired:
            raise IntakeBusy("Feishu auxiliary action in progress")
        row = db.execute("SELECT state FROM intake_frames WHERE kind=? AND id=?", (kind, key)).fetchone()
        if row is None:
            persist_frame(db, kind, payload)
        elif row != ("pending",):
            return False
        result = execute()
        finish_aux_frame(db, kind, key)
        return result


def receive_message_frame(event, start, wake):
    check_intake()
    with runtime_span("message", payload=event), resident_bridge(deadline=time.monotonic() + _FRAME_DEADLINE) as conn:
        accept_message(conn, event, start, wake)


def accept_aux_frame(kind, payload):
    check_intake()
    with (
        runtime_span("aux_intake", payload=payload),
        resident_bridge(deadline=time.monotonic() + _FRAME_DEADLINE) as conn,
    ):
        persist_frame(conn, kind, payload)
    _aux_wake.set()


def drain_auxiliary(wake=None):
    # A single resident consumer keeps heap use fixed and resumes committed frames after restart.
    with contextlib.closing(open_bridge()) as db:
        next_expiry = time.monotonic()
        cleanup_pending = _listener.spool_cleanup if _listener is not None else set()
        while True:
            _aux_wake.clear()
            try:
                buffered = wake is not None and message_spool.drain(sys.modules[__name__], db, wake, cleanup_pending)
                now = time.monotonic()
                if now >= next_expiry:
                    with db:
                        expire_frames(db)
                    next_expiry = now + 3600
                if drain_auxiliary_frame(db) or buffered:
                    continue
            except sqlite3.OperationalError as exc:
                if not bridge_store.is_retryable_write_error(exc):
                    raise
                db.rollback()
                if not is_sqlite_lock_error(exc):
                    print("Feishu intake replay deferred:", exc.sqlite_errorname, file=sys.stderr, flush=True)
            if stopping():
                return
            _aux_wake.wait(4)


def drain_auxiliary_frame(db):
    now = time.time()
    stop = db.execute(
        """SELECT id FROM intake_frames WHERE state='retry' AND kind=?
        AND retry_at<=? ORDER BY retry_at LIMIT 1""",
        (CARD_EVENT, now),
    ).fetchone()
    if stop:
        run_progress_stop_frame(db, stop[0])
    row = db.execute(
        """SELECT kind,id,payload,attempts FROM intake_frames WHERE state='pending'
        AND kind!=? AND stamp<=? AND retry_at<=? ORDER BY stamp,rowid LIMIT 1""",
        (CARD_EVENT, now, now),
    ).fetchone()
    if row is None:
        return stop is not None
    kind, key, raw, attempts = row
    try:
        with runtime_span("aux_dispatch", trace_id=key):
            process_auxiliary(kind, json.loads(raw), propagate=True)
    except Exception as exc:
        attempts += 1
        alert = kind in delivery_retry.NOTICE_KINDS
        limit, delay = delivery_retry.notice_retry(attempts) if alert else (_AUX_MAX_ATTEMPTS, 4)
        dead = attempts >= limit or isinstance(exc, (json.JSONDecodeError, progress.Rejected))
        error = type(exc).__name__
        now = time.time()
        diagnostics = dead_letter_payload(error, attempts) if dead else None
        with db:
            db.execute(
                """UPDATE intake_frames SET state=?,attempts=?,last_error=?,retry_at=?,
                stamp=coalesce(?,stamp),payload=coalesce(?,payload)
                WHERE kind=? AND id=? AND state='pending'""",
                (
                    "dead_letter" if dead else "pending",
                    attempts,
                    error,
                    0 if dead else now + delay,
                    now if dead else None,
                    diagnostics,
                    kind,
                    key,
                ),
            )
        print(
            f"Feishu {'delivery alert' if alert else 'auxiliary frame'} {'dead-lettered' if dead else 'deferred'}:",
            type(exc).__name__,
            file=sys.stderr,
            flush=True,
        )
    else:
        finish_aux_frame(db, kind, key)
    return True


def launch_auxiliary():
    def consume(key):
        while not stopping():
            try:
                with owned_consumer(
                    lark("event", "consume", key),
                    stdin=subprocess.PIPE,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    env=environment(),
                    text=True,
                ) as proc:
                    start_listener_thread(log_health, proc.stderr, None, key)
                    for line in proc.stdout:
                        persist_cli_frame(accept_aux_frame, key, json.loads(line))
            except (OSError, ValueError, RuntimeError):
                pass
            health(warning=key)
            _listener.stop.wait(60)

    for key in AUXILIARY_EVENTS:
        check_intake()
        if key in (feishu_direct.RECALL_EVENT, feishu_direct.DOC_COMMENT_EVENT):
            try:
                subprocess.run(
                    [CLI, "event", "schema", key],
                    env=environment(),
                    timeout=3,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=True,
                )
            except (OSError, subprocess.SubprocessError):
                health(warning=key)
                print(f"Feishu CLI event unavailable: {key}", file=sys.stderr, flush=True)
                continue
        start_listener_thread(consume, key)


def persist_cli_frame(fn, *args):
    # The CLI owns its WS ACK. Apply backpressure to its stdout until SQLite commits.
    while True:
        try:
            return fn(*args)
        except (sqlite3.OperationalError, TimeoutError, IntakeBusy) as exc:
            if isinstance(exc, sqlite3.OperationalError) and not is_sqlite_lock_error(exc):
                raise
            _listener.stop.wait(0.05)
            check_intake()


def bufferable_message(event, start, received_ms, cfg):
    stamp = event.get("create_time")
    if not isinstance(stamp, str) or not re.fullmatch(r"[0-9]{13}", stamp):
        return False
    if not max(start, received_ms - 300000) <= int(stamp) <= received_ms + 30000:
        return False
    if event.get("message_type") in UNSUPPORTED_TYPES:
        return unsupported_message(event, cfg)
    # Topic membership is verified against SQLite when replaying the frame.
    candidate = dict(event, _verified_topic=bool(event.get("root_id") or event.get("thread_id")))
    return accepts(candidate, cfg.get("group"), cfg.get("owner_dm"))


UNSUPPORTED_TYPES = ("media", "sticker", "interactive", "share_chat", "share_user")


def unsupported_message(event, cfg):
    return (
        event.get("sender_id") == OWNER
        and (event.get("chat_id") == OWNER_DM_CHAT or event.get("chat_id") in AUTO_TOPIC_GROUPS)
        and accepts(dict(event, message_type="text", content="附件"), cfg.get("group"), cfg.get("owner_dm"))
    )


def accept_message(db, event, start, wake, *, received_ms=None):
    cfg = config()
    kind = event.get("message_type")
    health(last_event_ts=time.time())
    if kind in UNSUPPORTED_TYPES:
        now = time.time_ns() // 1_000_000 if received_ms is None else received_ms
        if bufferable_message(event, start, now, cfg):
            # The notice uses a stable message-derived key and can resume after restart.
            reference = {field: event[field] for field in ("message_id", "chat_id", "chat_type")}
            persist_frame(db, UNSUPPORTED_NOTICE, reference)
            _aux_wake.set()
        return
    if not record_live(db, event, cfg.get("group"), start, cfg.get("owner_dm"), staging=True, received_ms=received_ms):
        return
    wake.set()
    _progress_wake.set()
    if (
        event["chat_type"] == "p2p"
        or mentioned(event)
        or event["chat_id"] in AUTO_TOPIC_GROUPS
        or (_open_auto_group(event) and not _directed_other(event))
    ):

        def ack():
            with contextlib.closing(open_bridge()) as conn:
                acknowledge(conn, event, cfg)

        with contextlib.suppress(IntakeBusy):
            _acks.submit(ack)


class FrameCallbacks:
    """Capture the leaf handler's follow-up so the listener reserves it before ACK."""

    def __init__(self):
        self.jobs = []

    def submit(self, fn, *args):
        self.jobs.append(partial(fn, *args))

    @property
    def _callbacks(self):
        return self

    def __getattr__(self, name):
        return getattr(sys.modules[__name__], name)


def receive_card(db, event, start, wake, native=False, after_response=None, busy_timeout=None, *, callbacks=None):
    return card_callbacks.receive_card(
        callbacks or sys.modules[__name__],
        db,
        event,
        start,
        wake,
        native,
        after_response,
        busy_timeout,
    )


def receive_card_frame(
    event, start, wake, after_response=None, *, recovering=False, native_intake=False, deadline=None
):
    check_intake()
    if deadline is None:
        deadline = time.monotonic() + _FRAME_DEADLINE
    if not fresh_card_event(event, start):
        return None
    event_id = frame_identity(event)
    lock = _card_locks[hash(event_id or event.get("message_id")) % len(_card_locks)]
    if not lock.acquire(blocking=False):
        raise IntakeBusy("Feishu card in progress")
    try:
        # The native handler records ACK timing off-thread.
        span = contextlib.nullcontext() if native_intake else runtime_span("card", trace_id=event_id)
        with span:
            return _persist_card_action(event, start, wake, after_response, recovering, native_intake, deadline)
    finally:
        lock.release()


def _persist_card_action(event, start, wake, after_response, recovering, native_intake, deadline):
    with contextlib.ExitStack() as stack:
        callbacks = FrameCallbacks()
        callbacks.ack_deadline = deadline
        gate = threading.Event()
        committed = False
        db = key = previous = replay = future = None
        durable_stop = False

        def persist_progress_stop(writer, saved_event, value, version):
            nonlocal durable_stop
            action = json.dumps(dict(event=saved_event, value=value, version=version))
            writer.execute(
                """UPDATE intake_frames SET state='ready',response=?,action=?
                WHERE kind=? AND id=?""",
                (json.dumps(card_callbacks._PROGRESS_STOP_ACK), action, CARD_EVENT, key),
            )
            durable_stop = True

        callbacks.persist_progress_stop = persist_progress_stop

        def followup():
            gate.wait()
            if not committed:
                return
            with runtime_span("card_followup", trace_id=key), contextlib.closing(open_bridge()) as writer:
                if durable_stop:
                    run_progress_stop_frame(writer, key)
                    return
                if not callbacks.jobs:
                    return
                # A crash after this point leaves potentially unkeyed side effects uncertain.
                with writer:
                    changed = writer.execute(
                        """UPDATE intake_frames SET state='dispatching'
                        WHERE kind=? AND id=? AND state='ready'""",
                        (CARD_EVENT, key),
                    ).rowcount
                if changed:
                    for job in callbacks.jobs:
                        job()
                    with writer:
                        writer.execute(
                            "UPDATE intake_frames SET state='done',payload='' WHERE kind=? AND id=?", (CARD_EVENT, key)
                        )

        def open_frame():
            nonlocal db, key, previous, replay, future
            if native_intake:
                path = PRIVATE / "bridge.sqlite"
                # The listener migrates the database at startup. Reuse the leaf's
                # existing, zero-wait ACK connection for intake and action writes.
                db = card_callbacks._cached_db("bridge", path, partial(card_callbacks._connect_existing, path, 0))
                with card_callbacks._ack_budget(db, deadline):
                    key, existing = persist_frame(db, CARD_EVENT, event)
            else:
                db = stack.enter_context(resident_bridge(deadline=deadline))
                key, existing = persist_frame(db, CARD_EVENT, event)
            previous = existing[1] if existing else None
            if previous is not None and not (recovering and existing[0] == "ready"):
                replay = previous
                return False
            # Reserve worker capacity before mutating any approval or starting any side effect.
            future = _callbacks.submit(followup)
            runtime = _listener
            if runtime is not None:
                with runtime.lock:
                    runtime.card_gates.add(gate)

                def forget(_):
                    with runtime.lock:
                        runtime.card_gates.discard(gate)

                future.add_done_callback(forget)
            return True

        def prepare_native(raw, start):
            checked = fresh_card_event(raw, start)
            return checked if checked and open_frame() else None

        handed_off = False
        try:
            response = None
            if native_intake:
                # The leaf starts its ACK timer before invoking the freshness check and opening SQLite.
                callbacks.fresh_card_event = prepare_native
                response = card_callbacks.receive_native_card(callbacks, event, start, wake)
            elif open_frame():
                response = receive_card(
                    db,
                    event,
                    start,
                    wake,
                    native=after_response is not None,
                    callbacks=callbacks,
                    busy_timeout=max(0, deadline - time.monotonic()),
                )
            if replay is not None:
                card_callbacks._check_ack_deadline(deadline)
                return json.loads(replay)
            if future is None:
                return response
            if response is card_callbacks._CARD_BUSY:
                raise card_callbacks.CardAckExpired("Card ACK reservation unavailable")
            encoded = previous or json.dumps(response)
            if not durable_stop:
                with card_callbacks._ack_budget(db, deadline), db:
                    db.execute(
                        """UPDATE intake_frames SET state=?,response=? WHERE kind=? AND id=?""",
                        ("ready" if callbacks.jobs else "done", encoded, CARD_EVENT, key),
                    )
            committed = True
            if after_response is not None and (durable_stop or callbacks.jobs):
                after_response(gate.set)
                handed_off = True
            card_callbacks._check_ack_deadline(deadline)
            return json.loads(encoded)
        finally:
            if not handed_off:
                gate.set()
            if not committed and future is not None:
                future.cancel()


def run_progress_stop_frame(db, key):
    with db:
        row = db.execute(
            """UPDATE intake_frames SET state='dispatching'
            WHERE kind=? AND id=? AND action IS NOT NULL AND state IN ('ready','retry')
            RETURNING action""",
            (CARD_EVENT, key),
        ).fetchone()
    if not row:
        return
    saved = json.loads(row[0])
    value, version = saved["value"], saved["version"]
    try:
        card_callbacks._stop_progress(sys.modules[__name__], db, saved["event"], value, version, frame_key=key)
    except Exception as exc:
        with db:
            db.execute(
                """UPDATE intake_frames SET state='retry',retry_at=?,last_error=?
                WHERE kind=? AND id=?""",
                (time.time() + 4, type(exc).__name__, CARD_EVENT, key),
            )
        _aux_wake.set()
        print("Feishu progress stop deferred:", type(exc).__name__, file=sys.stderr, flush=True)
        return
    with db:
        db.execute(
            "UPDATE progress_card_operations SET expires_at=0 WHERE ticket=? AND version=?", (value["ticket"], version)
        )
        db.execute(
            """UPDATE intake_frames SET state='done',payload='',action=NULL,last_error=NULL,stamp=?
            WHERE kind=? AND id=?""",
            (time.time(), CARD_EVENT, key),
        )


def recover_card_frames(db, start, wake):
    # The old worker could commit dispatching, then exit before stopping the ticket.
    with db:
        db.execute("BEGIN IMMEDIATE")
        legacy = db.execute(
            """SELECT id,payload,stamp FROM intake_frames
            WHERE kind=? AND state IN ('ready','dispatching','retry') AND action IS NULL AND response=?
            ORDER BY stamp,rowid""",
            (CARD_EVENT, json.dumps(card_callbacks._PROGRESS_STOP_ACK)),
        ).fetchall()
        if legacy:
            card_callbacks.progress_operation_schema(db)
        for key, raw, stamp in legacy:
            event = json.loads(raw)
            value = event.get("action_value")
            if isinstance(value, str):
                value = json.loads(value)
            if isinstance(value, dict) and value.get("action") == "progress_stop":
                ticket = value.get("ticket")
                row = db.execute(
                    """UPDATE progress_card_operations SET expires_at=?
                    WHERE ticket=? AND expires_at BETWEEN ? AND ? RETURNING version""",
                    (float("inf"), ticket, stamp, stamp + card_callbacks._OPERATION_LEASE_SECONDS + 1),
                ).fetchone()
                if row is None and progress_target(db, event, value):
                    # An infinite lease already belongs to a durable stop.
                    row = db.execute(
                        """INSERT INTO progress_card_operations VALUES (?,1,?)
                        ON CONFLICT(ticket) DO UPDATE SET expires_at=excluded.expires_at,version=version+1
                        WHERE expires_at<excluded.expires_at RETURNING version""",
                        (ticket, float("inf")),
                    ).fetchone()
                if row is not None:
                    action = json.dumps(dict(event=event, value=value, version=row[0]))
                    db.execute("UPDATE intake_frames SET action=? WHERE kind=? AND id=?", (action, CARD_EVENT, key))
                    continue
            db.execute(
                "UPDATE intake_frames SET state='done',payload='',stamp=? WHERE kind=? AND id=?",
                (time.time(), CARD_EVENT, key),
            )
        db.execute(
            """UPDATE intake_frames SET state='retry',retry_at=0 WHERE kind=?
            AND action IS NOT NULL AND state IN ('ready','dispatching','retry')""",
            (CARD_EVENT,),
        )
        expire_frames(db, time.time())
    rows = db.execute(
        """SELECT payload FROM intake_frames WHERE kind=? AND action IS NULL
        AND state IN ('pending','ready')
        AND stamp>=? ORDER BY rowid""",
        (CARD_EVENT, time.time() - 300),
    ).fetchall()
    for (raw,) in rows:
        # The original platform callback is gone. Recheck freshness and all action authorization.
        persist_cli_frame(
            partial(receive_card_frame, recovering=True), json.loads(raw), start, wake, lambda complete: complete()
        )


def listen_cards(ready, wake):
    deadline = time.monotonic() + 45
    while not ready.wait(timeout=0.25):
        check_intake()
        if time.monotonic() >= deadline:
            health(warning=EVENT)
            break
    key = CARD_EVENT
    start = time.time_ns() // 1_000_000
    while not stopping():
        try:
            with owned_consumer(
                lark("event", "consume", key),
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=environment(),
                text=True,
            ) as proc:
                start_listener_thread(log_health, proc.stderr, None, key)
                for line in proc.stdout:
                    try:
                        persist_cli_frame(receive_card_frame, json.loads(line), start, wake)
                    except (OSError, ValueError, RuntimeError, sqlite3.Error, subprocess.SubprocessError) as exc:
                        print("Feishu card callback:", type(exc).__name__, file=sys.stderr, flush=True)
        except (OSError, ValueError, sqlite3.Error):
            print("Card listener interrupted", file=sys.stderr, flush=True)
        health(warning=key)
        _listener.stop.wait(30)


def release_cli_bus(env):
    status = subprocess.run(
        [CLI, "event", "status", "--current", "--profile", "pika", "--json"],
        env=env,
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    )
    apps = json.loads(status.stdout)["apps"]
    if not any(app.get("app_id") == APP and app.get("running") for app in apps or ()):
        return
    subprocess.run(
        [CLI, "event", "stop", "--app-id", APP, "--profile", "pika", "--json"],
        env=env,
        capture_output=True,
        text=True,
        timeout=8,
        check=True,
    )


def receive_native_card_frame(event, start, wake, after_response):
    runtime = _listener
    if runtime is None:
        return receive_card_frame(event, start, wake, after_response, native_intake=True)
    # SQLite cannot interrupt a filesystem sync already in progress. Keep that wait
    # off the WebSocket thread and let a late commit retain its durable receipt.
    deadline = time.monotonic() + card_callbacks._ACK_SECONDS
    gates = []
    future = runtime.card_intake.submit(
        receive_card_frame, event, start, wake, gates.append, native_intake=True, deadline=deadline
    )
    try:
        response = future.result(timeout=max(0, deadline - time.monotonic()))
    except FutureTimeout as exc:
        if not future.cancel():

            def finish_late(_):
                for gate in gates:
                    gate()

            future.add_done_callback(finish_late)
        # A retry can replay a late durable receipt if the worker has already started.
        raise IntakeBusy("Feishu card intake deadline exceeded") from exc
    for gate in gates:
        after_response(gate)
    return response


def listen_native(creds, start, wake, env):
    restore_loop_hooks = None
    ready = threading.Event()
    startup_timer = None

    def connection_status(state, **fields):
        nonlocal restore_loop_hooks
        if state == "connected":
            ready.set()
        # The SDK creates its private event loop inside runner.start().
        if _runtime_log is not None and restore_loop_hooks is None:
            import asyncio

            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                pass
            else:
                restore_loop_hooks = pika_observability.install_exception_hooks(_runtime_log, loop=loop)
        health(
            **({"ready": NATIVE_EVENTS} if state == "connected" else {"warning": NATIVE_EVENTS}),
            ws_state=state,
            event_transport="native",
            pre_ack_durability=True,
            **fields,
        )

    runner = None
    try:
        cleanup_pending = _listener.spool_cleanup if _listener is not None else None
        receive = message_spool.MessageIntake(sys.modules[__name__], start, wake, cleanup_pending).receive
        runner = feishu_direct.NativeFeishuWSRunner(
            creds,
            on_message=receive,
            on_card_action=lambda event: receive_native_card_frame(event, start, wake, runner.after_response),
            on_recalled=partial(receive, recall=True),
            on_reaction=partial(accept_aux_frame, feishu_direct.REACTION_EVENT),
            on_menu=partial(accept_aux_frame, feishu_direct.MENU_EVENT),
            on_doc_comment=partial(accept_aux_frame, feishu_direct.DOC_COMMENT_EVENT),
            on_connection=connection_status,
        )
        if _listener is not None:
            with _listener.lock:
                check_intake()
                _listener.runner = runner
        release_cli_bus(env)
        check_intake()

        def stop_unstarted():
            if not ready.is_set():
                runner.stop()

        startup_timer = threading.Timer(_NATIVE_START_TIMEOUT, stop_unstarted)
        startup_timer.daemon = True
        startup_timer.start()
        runner.start()
    finally:
        if startup_timer is not None:
            startup_timer.cancel()
            startup_timer.join()
        if runner is not None:
            runner.stop()
        if _listener is not None:
            with _listener.lock:
                _listener.runner = None
        connection_status("reconnecting")
        if restore_loop_hooks is not None:
            restore_loop_hooks()


def listen(db, *, allow_cli_fallback=False):
    with state_files.open_private_append(PRIVATE / "listener.lock") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with listener_lifecycle():
            listen_locked(db, allow_cli_fallback=allow_cli_fallback)


def listen_locked(db, *, allow_cli_fallback=False):
    global _runtime_wake
    start_ms = time.time_ns() // 1_000_000 - 300_000
    cfg = config()
    if not cfg.get("group"):
        raise ValueError("请先在本机指定群")
    if cfg.get("owner_dm") and not OWNER_DM_CHAT:
        raise ValueError("Set PIKA_OWNER_DM_CHAT_ID for private delivery")
    native_required = (
        "Feishu native SDK WebSocket is required for durable intake. "
        "Use listen --allow-cli-fallback to opt in to best-effort CLI intake."
    )
    try:
        creds = feishu_direct.load_bot_credentials(PRIVATE)
        native = (
            creds
            and creds.app_id == APP
            and os.getenv("PIKA_FORCE_LARK_CLI") != "1"
            and feishu_direct.lark_oapi_available()
        )
    except Exception as exc:
        native = False
        print("Feishu native listener setup failed:", type(exc).__name__, file=sys.stderr, flush=True)
    if not native and not allow_cli_fallback:
        health(warning=NATIVE_EVENTS, event_transport="unavailable", pre_ack_durability=False)
        raise ValueError(native_required)
    env = environment()
    verify_identity()
    choices.schema(db)
    wake = threading.Event()
    _runtime_wake = wake
    recover_pending_interrupts(db)
    recover_doc_comments(db)
    recover_card_frames(db, start_ms, wake)
    start_listener_thread(pump, wake)
    start_listener_thread(recover_owner_dm, wake)
    start_listener_thread(monitor_progress, _progress_wake)
    message_spool.prepare(sys.modules[__name__])
    start_listener_thread(drain_auxiliary, wake)
    start_listener_thread(sync_owner_bot_menu, cfg)
    if native:
        try:
            listen_native(creds, start_ms, wake, env)
        except ListenerStopped:
            raise
        except Exception as exc:
            print("Feishu native listener failed:", type(exc).__name__, file=sys.stderr, flush=True)
    check_intake()
    if not allow_cli_fallback:
        health(warning=NATIVE_EVENTS, event_transport="unavailable", pre_ack_durability=False)
        raise ValueError(native_required)
    health(warning=NATIVE_EVENTS, event_transport="cli", pre_ack_durability=False, ws_state="best_effort")
    launch_auxiliary()
    args = lark("event", "consume", EVENT, "--jq", subscribe_filter(start_ms, cfg.get("owner_dm")))
    with owned_consumer(
        args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env
    ) as proc:
        ready = threading.Event()
        start_listener_thread(log_health, proc.stderr, ready)
        start_listener_thread(listen_cards, ready, wake)
        try:
            for line in proc.stdout:
                persist_cli_frame(receive_message_frame, json.loads(line), start_ms, wake)
        finally:
            health(warning=EVENT)
    if stopping():
        return
    raise RuntimeError("飞书事件连接已退出")


def sent_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS sent_messages(
        message_id TEXT PRIMARY KEY,ticket TEXT,source_mid TEXT,destination TEXT,chat_id TEXT)""")
    db.execute("""CREATE INDEX IF NOT EXISTS sent_owner_reply ON sent_messages(ticket, chat_id)
        WHERE destination='owner-reply'""")


def private_receipt_route(db, ticket):
    session = os.environ.get("ORCA_AGENT_SESSION_ID", "")
    if not re.fullmatch("[0-9a-f-]{36}", session):
        raise ValueError("固定回执须由原收件窗口发送")
    route = db.execute(
        """SELECT i.mid,json_extract(w.scope,'$[1]'),json_extract(w.scope,'$[2]')
        FROM inbox i JOIN work w ON w.ticket=i.ticket AND w.mid=i.mid
        JOIN sent_messages s ON s.ticket=i.ticket AND s.source_mid=i.mid
        LEFT JOIN routes r ON r.ticket=i.ticket LEFT JOIN rooms rm ON rm.marker=r.marker
        WHERE i.ticket=? AND i.state='done' AND json_extract(w.scope,'$[0]')='group'
        AND s.destination='owner-reply' AND s.chat_id=?
        AND COALESCE(NULLIF(w.owner_chat,''),rm.session)=? AND (rm.session IS NULL OR rm.session=?)""",
        (ticket, OWNER_DM_CHAT, session, session),
    ).fetchone()
    if not route or config().get("group") not in (JOINED, route[1]):
        raise ValueError("缺少原窗口、原群授权或主人私聊回执")
    return route


def confirm_private_reply(db, ticket):
    conversation.schema(db)
    windows.schema(db)
    sent_schema(db)
    source_mid, group, root = private_receipt_route(db, ticket)
    inserted = db.execute(
        """INSERT OR IGNORE INTO progress_posts(ticket,kind,body,reserved)
        VALUES (?,'private-receipt',?,?)""",
        (ticket, PRIVATE_RECEIPT, int(time.time())),
    ).rowcount
    if inserted:
        db.commit()
        source_mid, group, root = private_receipt_route(db, ticket)
    if not db.execute(
        "SELECT 1 FROM progress_posts WHERE ticket=? AND kind='private-receipt' AND body=?", (ticket, PRIVATE_RECEIPT)
    ).fetchone():
        raise ValueError("固定回执内容不匹配")
    verify_identity()
    reply_mid = root if group == inbox_cards.INBOX_CHAT_ID and root else source_mid
    mid, thread = progress.post(
        db, ticket, {"message_id": reply_mid, "chat_type": "group"}, "private-receipt", lark, environment()
    )
    for alias in filter(None, (mid, thread)):
        db.execute("INSERT OR IGNORE INTO active_topics VALUES (?,?)", (group, alias))
        db.execute("INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)", (group, alias, root or source_mid))


def document_arguments(event, args, state="claimed"):
    audience = (
        "owner" if state == "owner_only" else args.audience or ("group" if event["chat_type"] == "group" else "owner")
    )
    if audience != "group" and event["sender_id"] != OWNER:
        raise ValueError("此群请求仅可向原群交付文档")
    if audience == "group" and event["chat_type"] != "group":
        raise ValueError("群受众需要来自原群的票据")
    if (audience == "users") != (args.users is not None):
        raise ValueError("--audience users 需要配合 --users 使用")
    if audience == "users":
        users = sorted(set(value.strip() for value in args.users.split(",")))
        return {"audience_user_ids": users}
    if audience == "owner":
        return {"audience_user_ids": [OWNER]}
    return {"audience_chat_id": event["chat_id"]}


def document_runner(db, ticket, kind, checkpoint):
    db.execute("""CREATE TABLE IF NOT EXISTS document_steps(
        ticket TEXT,kind TEXT,step TEXT,receipt TEXT,PRIMARY KEY(ticket,kind,step))""")

    def run(command, **options):
        if command[2] not in ("+create", "+member-add"):
            return subprocess.run(command, **options)
        # Doc creation has no Feishu idempotency key. Keep its confirmed receipt
        # and each completed grant so retrying verification never creates another doc.
        step = "create" if command[2] == "+create" else command[command.index("--member-id") + 1]
        row = db.execute(
            """SELECT receipt FROM document_steps
            WHERE ticket=? AND kind=? AND step=?""",
            (ticket, kind, step),
        ).fetchone()
        if row:
            if not row[0]:
                raise ValueError("建文档回执待核对，请先检查飞书云空间")
            return json.loads(row[0])
        if command[2] == "+create":
            db.execute("INSERT INTO document_steps VALUES (?,?,?,NULL)", (ticket, kind, step))
            checkpoint()
        result = subprocess.run(command, **options)
        try:
            receipt = json.loads(result.stdout)
        except (ValueError, TypeError):
            return result
        if (
            isinstance(receipt, dict)
            and receipt.get("ok") is True
            and not result.returncode
            and isinstance(receipt.get("data"), dict)
            and not receipt.get("dry_run")
        ):
            data = receipt["data"]
            if command[2] == "+member-add" and any(
                data.get(key) for key in ("partial", "missing_member_ids", "mismatched_member_ids")
            ):
                return result
            db.execute(
                "INSERT OR REPLACE INTO document_steps VALUES (?,?,?,?)", (ticket, kind, step, json.dumps(receipt))
            )
            checkpoint()
        return result

    return run


def send_artifact(db, ticket, event, args, state="claimed"):
    """Run with the ticket write lock held. Recheck it after durable checkpoints."""
    if not args.final and db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (ticket,)).fetchone():
        raise ValueError("最终回复已开始交付，请先核对原会话")
    mid = progress.reply_message_id(event)
    in_group = event["chat_type"] == "group"
    document = args.cmd == "publish-doc"
    private_document = document and in_group and (args.audience == "owner" or state == "owner_only")
    if document:
        audience = document_arguments(event, args, state)
        body = args.body if args.body is not None else args.body_file.read_text(encoding="utf-8")
        perform = partial(delivery.publish_feishu_doc, args.title, body, **audience)
        fingerprint = progress.digest(
            json.dumps([args.title, body, audience, *([OWNER_DM_CHAT] if private_document else [])], ensure_ascii=False)
        )
        description = "飞书文档"
    else:
        if args.cmd == "send-image":
            perform = partial(delivery.send_image_reply, mid, args.path)
            description = "图片"
        else:
            perform = partial(delivery.send_file_reply, mid, args.path, file_type=args.file_type)
            description = "文件"
    plan = perform(dry_run=True)
    if not plan["ok"]:
        raise ValueError(plan["error"])
    if not document:
        fingerprint = plan["idempotency_key"]
    kind = args.cmd + "-" + fingerprint
    if document:
        target = (
            ("+messages-send", "--user-id", OWNER) if private_document else ("+messages-reply", "--message-id", mid)
        )
        plan["commands"].append(
            lark(
                "im",
                *target,
                "--text=<verified_doc_url>",
                "--idempotency-key",
                progress.digest(ticket + ":" + kind),
                "--dry-run",
            )
        )
    if in_group and not private_document:
        plan["commands"][-1].append("--reply-in-thread")
    if args.dry_run:
        plan["final"] = args.final
        print(json.dumps(plan, ensure_ascii=False))
        return None

    def checkpoint():
        db.commit()
        if not db.execute(
            """SELECT 1 FROM inbox WHERE ticket=? AND state=?
                AND NOT EXISTS(SELECT 1 FROM work WHERE parent=? AND seen=0)""",
            (ticket, state, ticket),
        ).fetchone():
            raise ValueError("票据状态或补充已变化，请先核对")
        if not args.final and db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (ticket,)).fetchone():
            raise ValueError("最终回复已开始交付，请先核对原会话")

    verify_identity()
    if private_document:
        windows.mark_private(db, ticket, scope="ticket")
        if state == "claimed":
            db.execute("UPDATE inbox SET state='owner_only' WHERE ticket=?", (ticket,))
            state = "owner_only"
    if args.final:
        progress.reserve_final(db, ticket, state, args.cmd, OWNER_DM_CHAT if private_document else None, fingerprint)
    db.execute(
        """INSERT OR IGNORE INTO progress_posts(ticket,kind,body,reserved)
        VALUES (?,?,?,?)""",
        (ticket, kind, description, int(time.time())),
    )
    checkpoint()
    text, reserved, sent, thread = db.execute(
        """SELECT body,reserved,mid,thread FROM progress_posts
        WHERE ticket=? AND kind=?""",
        (ticket, kind),
    ).fetchone()
    if sent:
        return sent, thread, text
    if not 0 <= time.time() - reserved < progress.RETRY_WINDOW:
        raise ValueError("已过飞书去重窗口，请核对原消息回执")

    def upload_runner(command, **options):
        if command[1:3] == ["im", "+messages-reply"]:
            if command[command.index("--idempotency-key") + 1] != fingerprint:
                raise ValueError("文件在投递过程中已改变")
            if in_group:
                command = [*command, "--reply-in-thread"]
        return subprocess.run(command, **options)

    run = document_runner(db, ticket, kind, checkpoint) if document else upload_runner
    result = perform(lark_runner=run)
    if not result["ok"]:
        # The collaborator list is authoritative if it disagrees with a grant receipt.
        missing = result.get("diagnostics", {}).get("member_id")
        if document and result["stage"] == "verify_permissions" and missing:
            db.execute("DELETE FROM document_steps WHERE ticket=? AND kind=? AND step=?", (ticket, kind, missing))
            db.commit()
        raise ValueError(f"{result['stage']} · {result['error']}")
    if document:
        url = result["url"]
        if not url or not result["verified_permissions"]:
            raise ValueError("缺少已核验的文档链接或权限")
        db.execute("UPDATE progress_posts SET body=? WHERE ticket=? AND kind=?", (url, ticket, kind))
        db.commit()
        sent, thread = (
            progress.post(db, ticket, event, kind, lark, environment(), user_id=OWNER, expected_chat=OWNER_DM_CHAT)
            if private_document
            else (progress.post(db, ticket, event, kind, lark, environment()))
        )
        return sent, thread, url
    sent = result.get("message_id")
    if not isinstance(sent, str) or not delivery.MESSAGE_ID.fullmatch(sent):
        raise ValueError("缺少附件回复回执，请核对原消息")
    db.execute("UPDATE progress_posts SET mid=? WHERE ticket=? AND kind=?", (sent, ticket, kind))
    return sent, result.get("thread_id"), description


def _reply_direct_client():
    if os.environ.get("PIKA_FEISHU_DIRECT") == "0":
        return None
    client = feishu_direct.get_default_client(config_dir=PRIVATE)
    if client is not None and client.app_id != APP:
        raise ValueError("Pika direct 身份不匹配")
    return client


def _send_final_message(client, target, reply_in_thread, key, reply_format, text):
    if client is not None:
        if reply_format == "card":
            msg_type, content = "interactive", text
        elif reply_format == "markdown":
            msg_type, content = "post", {"zh_cn": {"content": [[{"tag": "md", "text": text}]]}}
        else:
            msg_type, content = "text", {"text": text}
        try:
            if target[0] == "+messages-reply":
                return client.reply_message(
                    target[2], msg_type, content, uuid=key, reply_in_thread=reply_in_thread, timeout=45
                )
            id_type = "open_id" if target[1] == "--user-id" else "chat_id"
            return client.send_message(target[2], msg_type, content, receive_id_type=id_type, uuid=key, timeout=45)
        except feishu_direct.DirectRejected as exc:
            raise progress.Rejected(exc.diagnostic) from exc
        except feishu_direct.DirectFeishuError as exc:
            if exc.code == feishu_direct.RATE_LIMIT_CODE or exc.http_status == 429:
                raise progress.RateLimited(exc.diagnostic) from exc
            raise progress.RequestError(exc.diagnostic) from exc
    payload = (
        ["--msg-type", "interactive", "--content", text]
        if reply_format == "card"
        else ["--" + reply_format + "=" + text]
    )
    args = lark("im", *target, "--idempotency-key", key, *payload)
    if reply_in_thread:
        args.append("--reply-in-thread")
    return progress.request(args, environment(), timeout=45)


def _check_final_receipt(data, destination):
    mid = data.get("message_id") if isinstance(data, dict) else None
    if not isinstance(mid, str) or not delivery.MESSAGE_ID.fullmatch(mid):
        raise RuntimeError("缺少飞书发送回执，请核对原会话")
    if destination == "owner-reply" and data.get("chat_id") not in (None, OWNER_DM_CHAT):
        raise RuntimeError("私聊回执的会话与已核验的主人私聊不符")


def send_final_text(db, ticket, state, event, destination, target_group, answer):
    if not answer:
        raise ValueError("回复不能为空")
    generation = os.environ.get("PIKA_WORK_GENERATION", "0")
    if not model_switch.check_work_generation(db, ticket, generation):
        raise ValueError("执行者已变更，请由接手窗口交付")
    client = _reply_direct_client()
    if client is None:
        verify_identity()
    db.execute("BEGIN IMMEDIATE")
    if not model_switch.check_work_generation(db, ticket, generation):
        raise ValueError("执行者已变更，请由接手窗口交付")
    if (
        windows._has_table(db, "handoff_leases")
        and db.execute("SELECT 1 FROM handoff_leases WHERE ticket=?", (ticket,)).fetchone()
    ):
        raise ValueError("模型接力正在进行，请由新执行者交付")
    digest = hashlib.sha256((ticket + answer).encode()).hexdigest()[:48]
    db.execute("CREATE TABLE IF NOT EXISTS notices(ticket TEXT, digest TEXT, PRIMARY KEY(ticket,digest))")
    if db.execute("SELECT 1 FROM notices WHERE ticket=? AND digest=?", (ticket, digest)).fetchone():
        raise ValueError("该内容已在原话题发送")
    if destination == "owner-reply":
        target = ("+messages-send", "--user-id", OWNER)
    elif destination == "group-result":
        target = ("+messages-send", "--chat-id", target_group or event["chat_id"])
    else:
        target = ("+messages-reply", "--message-id", progress.reply_message_id(event))
    reply_format = progress.classify_reply_format(answer)
    first_attempt = progress.reserve_final(
        db, ticket, state, destination, target_group, answer, reply_format=reply_format
    )
    stored = db.execute("SELECT format,attempt FROM final_text_formats WHERE ticket=?", (ticket,)).fetchone()
    if first_attempt:
        if stored != (reply_format, 0):
            raise ValueError("另一进程已接手回复，请核对发送情况")
    else:
        reply_format = stored[0] if stored else "text"
        progress.checkpoint_final_text(db, ticket, state, destination, target_group, answer, reply_format)

    hits = find_forbidden_terms(answer)
    if hits:
        with contextlib.suppress(OSError, ValueError):
            print("Feishu style warning: forbidden terms=" + ",".join(hits), file=sys.stderr, flush=True)
    fallback = {"card": "markdown", "markdown": "text"}
    reply_in_thread = event["chat_type"] == "group" and destination in ("reply", "reply-bundle")
    clean = sanitize_for_feishu_card(answer)
    plain = strip_markdown_for_plain_text(answer)
    oversize = progress.is_oversize_reply(answer)
    while True:
        generation = os.environ.get("PIKA_WORK_GENERATION", "0")
        if not model_switch.check_work_generation(db, ticket, generation):
            raise ValueError("执行者已变更，请由接手窗口交付")
        db.commit()
        if oversize or reply_format == "parts":
            data = send_text_parts(
                answer, ticket, target, event, destination, force_split=not oversize, db=db, client=client
            )
            break
        payload = progress.reply_card(clean) if reply_format == "card" else (plain if reply_format == "text" else clean)
        try:
            data = _send_final_message(client, target, reply_in_thread, ticket, reply_format, payload)
            break
        except progress.Rejected:
            if reply_format == "text" and len(plain) < 2:
                raise
            reply_format = fallback.get(reply_format, "parts")
            progress.checkpoint_final_text(db, ticket, state, destination, target_group, answer, reply_format)
    _check_final_receipt(data, destination)
    return answer, data


def send_text_parts(answer, ticket, target, event, destination, force_split=False, *, db=None, client=None):
    plain = strip_markdown_for_plain_text(answer)
    width = min(3500, (len(plain) + 1) // 2) if force_split else 3500
    if not plain.strip():
        raise ValueError("缺少可分段的正文")
    parts = []
    while plain:
        cut = min(width, len(plain))
        if cut < len(plain):
            cut = plain.rfind("\n", 1, cut) + 1 or cut
        parts.append(plain[:cut])
        plain = plain[cut:]
    reply_in_thread = event["chat_type"] == "group" and destination in ("reply", "reply-bundle")
    for index, part in enumerate(parts):
        kind = f"final-part-{index}"
        if db is not None:
            row = db.execute(
                "SELECT body,mid,thread FROM progress_posts WHERE ticket=? AND kind=?", (ticket, kind)
            ).fetchone()
            if row:
                if row[0] != part:
                    raise ValueError("分段内容与已发送记录不符")
                data = {"message_id": row[1], "thread_id": row[2]}
                continue
        key = progress.digest(f"{ticket}/part/{index}")
        data = _send_final_message(client, target, reply_in_thread, key, "text", part)
        _check_final_receipt(data, destination)
        if db is not None:
            with db:
                db.execute(
                    """INSERT INTO progress_posts(ticket,kind,body,reserved,mid,thread)
                              VALUES (?,?,?,?,?,?)""",
                    (ticket, kind, part, int(time.time()), data["message_id"], data.get("thread_id")),
                )
    return data


def active_ticket_worker(db, ticket):
    if not windows._has_table(db, "work"):
        return None
    row = db.execute("SELECT worker, owner_chat FROM work WHERE ticket=?", (ticket,)).fetchone()
    if not row:
        return None
    worker, owner_chat = row
    if worker:
        active = telemetry.is_worker_active(worker)
        if active is None:
            raise ValueError("暂无法核对绑定 worker 的状态，请稍后重试。")
        if active:
            return worker
    if owner_chat:
        bg_tasks = telemetry.active_background_tasks(owner_chat, ticket=ticket, detailed=True)
        if bg_tasks:
            return "background:" + (bg_tasks[0].get("id") or "working")
    return None


def act(
    db,
    ticket,
    reply,
    private=False,
    destination="reply",
    target_group=None,
    target_name=None,
    argument=None,
    *,
    final=False,
):
    if not re.fullmatch("[a-f0-9]{48}", ticket):
        raise ValueError("无效回执")
    body = (
        sys.stdin.read().strip()
        if reply
        and destination in ("update", "choice", "group-result", "reply", "owner-reply", "reply-bundle")
        and not private
        else ""
    )
    with ticket_guard(db, ticket):
        return act_locked(
            db, ticket, reply, private, destination, target_group, target_name, argument, body, final=final
        )


def act_locked(db, ticket, reply, private, destination, target_group, target_name, argument, body, *, final=False):
    progress.schema(db)
    progress_columns(db)
    with db:
        db.execute("BEGIN IMMEDIATE")
        if destination == "private-receipt":
            db.commit()
            confirm_private_reply(db, ticket)
            return
        row = db.execute("SELECT event, state FROM inbox WHERE ticket=?", (ticket,)).fetchone()
        if not row:
            raise ValueError("找不到已核验的飞书事件")
        event, state = json.loads(row[0]), row[1]
        cfg = config()
        if not accepts(event, cfg.get("group"), cfg.get("owner_dm"), event.get("_active_topic") is True):
            raise ValueError("当前对话未授权")
        loc = conversation.register(db, ticket, event, OWNER_SCOPE)
        choices.schema(db)
        windows.schema(db)
        scope = loc[0]
        created = int(event.get("create_time", 0))
        fenced = (
            windows._has_table(db, "upstream_recoveries")
            and db.execute(
                "SELECT 1 FROM upstream_recoveries WHERE ticket=? AND delivery_generation IS NOT NULL", (ticket,)
            ).fetchone()
        )
        if not reply:
            preclaim_schema(db)
            assigned = db.execute(
                "SELECT session FROM routes JOIN rooms USING(marker) WHERE ticket=?", (ticket,)
            ).fetchone()
            if (assigned and assigned[0] != os.environ.get("ORCA_AGENT_SESSION_ID")) or fenced:
                raise ValueError("收件窗口不匹配")
            preclaimed = (
                state == "claimed"
                and db.execute("SELECT 1 FROM preclaim_dispatch WHERE ticket=? AND legacy_read=0", (ticket,)).fetchone()
                is not None
            )
            if state not in ("sent", "queued") and not preclaimed:
                raise ValueError("事件已领取")
            if preclaimed:
                db.execute("UPDATE preclaim_dispatch SET legacy_read=1 WHERE ticket=?", (ticket,))
            else:
                db.execute("UPDATE inbox SET state='claimed' WHERE ticket=?", (ticket,))
            owner_chat = os.environ.get("ORCA_AGENT_SESSION_ID", "")
            if re.fullmatch("[0-9a-f-]{36}", owner_chat):
                db.execute("UPDATE work SET owner_chat=? WHERE ticket=?", (owner_chat, ticket))
            confirmed = db.execute(
                "SELECT question,options,selected FROM choices WHERE ticket=? AND selected IS NOT NULL ORDER BY rowid",
                (ticket,),
            ).fetchall()
            db.commit()
            _progress_wake.set()
            print(
                json.dumps(
                    {
                        "text": event["content"],
                        "chat_id": event["chat_id"],
                        "chat_type": event["chat_type"],
                        "ambient_topic_comment": bool(event.get("_verified_topic") and not mentioned(event)),
                        **resolve_sender_identity(event["sender_id"], event),
                        "quoted_message": quoted_message(event),
                        "confirmed_choices": [
                            {"question": q, "selected": json.loads(opts)[i]} for q, opts, i in confirmed
                        ],
                        "recent": conversation.lookup(db, loc, event["message_id"]),
                        "model_preference": ticket_model_preference(db, ticket, event, loc),
                        "inflight": conversation.lookup(db, loc, event["message_id"], pending=True),
                        "supplements": supplements_for_dispatch(db, ticket),
                        "message_id": event["message_id"],
                    },
                    ensure_ascii=False,
                )
            )
            return
        if state not in ("claimed", "owner_only"):
            raise ValueError("请先领取请求或查看已完成结果")
        current_executor = not fenced or model_switch.check_work_generation(
            db, ticket, os.environ.get("PIKA_WORK_GENERATION", "0")
        )
        if not current_executor and destination not in ("recall", "updates", "preference"):
            raise ValueError("执行者已变更，请由接手窗口交付")
        if destination == "dismiss":
            text = media.extract_post_text(event) if event["message_type"] == "post" else event.get("content", "")
            mentioned_pika = mentioned(event)
            directed_other = event.get("mentions_other", False) or looks_directed_elsewhere(text, event.get("mentions"))
            if (
                mentioned_pika
                or triage.is_direct_pika_question(text, mentioned_pika=mentioned_pika)
                or triage._CALLED.search(text or "")
                or (
                    event.get("chat_id") in OPEN_AUTO_TOPIC_GROUPS
                    and event.get("chat_id") not in AUTO_TOPIC_GROUPS
                    and not directed_other
                )
            ):
                raise ValueError("明确@Pika或直接向Pika提问的消息禁止静默结束，必须回复")
            if (
                event["chat_type"] != "group"
                or not event.get("_verified_topic")
                or state != "claimed"
                or db.execute("SELECT 1 FROM progress_posts WHERE ticket=?", (ticket,)).fetchone()
            ):
                raise ValueError("只有尚未回应的免点名话题评论可静默结束")
            db.execute("UPDATE inbox SET state='done' WHERE ticket=?", (ticket,))
            db.commit()
            clear_typing(db, ticket)
            release_task_totem(db, ticket)
            return
        if event["sender_id"] != OWNER and (
            private
            or destination
            not in ("updates", "preference", "attach", "update", "reply", "reply-bundle", *ARTIFACT_COMMANDS)
        ):
            raise ValueError("此群请求仅可在原话题更新及答复")
        if destination == "recall":
            if not argument or not argument.strip():
                raise ValueError("需要要查找的事项关键词")
            print(json.dumps(conversation.lookup(db, loc, event["message_id"], argument), ensure_ascii=False))
            return
        if destination == "updates":
            additions = supplements_for_dispatch(db, ticket)
            totem_path = _totems_path(db, must_exist=True)
            if event["sender_id"] == OWNER and totem_path:
                marker = windows.ticket_marker(db, ticket)
                if marker:
                    store = emoji_totems.TotemStore(totem_path)
                    key = store.topic_for_ticket(ticket) or marker
                    sources = store.sources(key)
                    additions.extend(
                        dict(source_chat=source["chat"], message_id=source["message_id"], text=source["content"])
                        for source in sources
                        if source["chat"] != OWNER_DM_CHAT and source["message_id"] != event["message_id"]
                    )
            print(json.dumps(additions, ensure_ascii=False))
            if current_executor:
                db.execute("UPDATE work SET seen=1 WHERE parent=?", (ticket,))
            return
        if destination == "preference":
            print(json.dumps(ticket_model_preference(db, ticket, event, loc)))
            return
        if destination == "attach":
            if not re.fullmatch(r"dispatch:[A-Za-z0-9_-]+", argument or ""):
                raise ValueError("需要实际 worker 的 dispatch 引用")
            db.execute("UPDATE work SET worker=? WHERE ticket=?", (argument, ticket))
            key = ledger_key(event, loc[2]) if state == "claimed" else topic_ledger.topic_key("p2p", OWNER_DM_CHAT)
            topic_ledger.schema(db)
            topic_ledger.record(db, key, "worker", event["message_id"], argument)
            return
        if destination == "follow":
            if state != "claimed":
                raise ValueError("仅主人可见的事项不能在原群确认")
            db.commit()
            print(conversation.forward(db, ticket, event, loc, argument, quoted_message(event), lambda: None))
            finish_progress(db, ticket, "已并入原任务处理。")
            finish_typing(db, ticket)
            release_task_totem(db, ticket)
            return
        if private:
            if state not in ("claimed", "owner_only"):
                raise ValueError("需要先领取事件")
            if event["chat_type"] == "group":
                windows.mark_private(db, ticket, scope="ticket")
            db.execute("UPDATE inbox SET state='owner_only' WHERE ticket=?", (ticket,))
            return
        if state == "owner_only" and destination not in ("owner-reply", "publish-doc"):
            raise ValueError("已转为仅向主人私聊交付")
        if state not in ("claimed", "owner_only"):
            raise ValueError("需要先领取事件")
        if db.execute("SELECT 1 FROM work WHERE parent=? AND seen=0", (ticket,)).fetchone():
            raise ValueError("有新的补充，请先用 updates 读取并合并")
        db.commit()
        downgraded_from_reply = False
        if (
            destination == "reply"
            and not final
            and not db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (ticket,)).fetchone()
        ):
            active_worker = active_ticket_worker(db, ticket)
            if active_worker:
                if not body:
                    raise ValueError("回复不能为空")
                destination = "update"
                downgraded_from_reply = True
                payload = session_background.reply_downgrade_payload(active_worker)
                print(json.dumps(payload, ensure_ascii=False), file=sys.stderr, flush=True)
        if destination == "update":
            stage = sanitize_for_feishu_card(body)
            if downgraded_from_reply:
                if not stage:
                    stage = "已派发处理，正在执行中。"
                elif len(stage) > 1600:
                    stage = stage[:1599].rstrip() + "…"
            if db.execute("SELECT 1 FROM final_intents WHERE ticket=?", (ticket,)).fetchone():
                raise ValueError("最终回复已开始交付，请先核对原会话")
            legacy = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='notices'").fetchone()
            if (
                legacy
                and db.execute(
                    "SELECT 1 FROM notices WHERE ticket=? AND digest=?", (ticket, progress.digest(ticket + stage))
                ).fetchone()
            ):
                return
            verify_identity()
            progress.prepare_stage(db, ticket, stage)
            if not db.execute(
                """SELECT 1 FROM inbox WHERE ticket=? AND state='claimed'
                    AND NOT EXISTS(SELECT 1 FROM work WHERE parent=? AND seen=0)""",
                (ticket, ticket),
            ).fetchone():
                raise ValueError("任务状态已变更，请核对后再更新")
            receipt = update_stage(db, ticket, event, stage)
            remember_progress_thread(db, event, loc, receipt)
            return
        if destination == "choice":
            nonce, question, options, card = choices.prepare(ticket, body)
            if db.execute("SELECT 1 FROM choices WHERE nonce=?", (nonce,)).fetchone():
                raise ValueError("本项确认已经发起或处理")
            with db:
                db.execute("CREATE TABLE IF NOT EXISTS choice_intents(ticket TEXT PRIMARY KEY,nonce TEXT,created REAL)")
                db.execute("INSERT OR IGNORE INTO choice_intents VALUES (?,?,?)", (ticket, nonce, time.time()))
                current, stamp = db.execute(
                    "SELECT nonce,created FROM choice_intents WHERE ticket=?", (ticket,)
                ).fetchone()
                if current != nonce or time.time() - stamp >= progress.RETRY_WINDOW:
                    raise ValueError("前次确认卡的发送结果待核对")
            verify_identity()
            args = lark(
                "im",
                "+messages-reply",
                "--message-id",
                progress.reply_message_id(event),
                "--msg-type",
                "interactive",
                "--content",
                json.dumps(card, ensure_ascii=False),
                "--idempotency-key",
                nonce,
            )
            if event["chat_type"] == "group":
                args.append("--reply-in-thread")
            sent = json.loads(feishu_direct.cli_check_output(args, environment(), timeout=15))
            card_id = (sent.get("data") or {}).get("message_id")
            if (
                sent.get("ok") is not True
                or not isinstance(card_id, str)
                or not re.fullmatch("om_[a-zA-Z0-9]+", card_id)
            ):
                raise ValueError("飞书未确认卡片消息 ID，请核对发送状态")
            db.execute(
                "INSERT INTO choices VALUES (?,?,?,?,?,?,NULL)",
                (nonce, ticket, event["chat_id"], card_id, question, json.dumps(options)),
            )
            db.execute("DELETE FROM choice_intents WHERE ticket=? AND nonce=?", (ticket, nonce))
            if event["chat_type"] == "group":
                db.execute(
                    "INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)",
                    (event["chat_id"], card_id, loc[2] or event["message_id"]),
                )
                remember_thread(db, event["chat_id"], progress.reply_message_id(event), loc[2] or event["message_id"])
            db.execute("UPDATE inbox SET state='await_choice' WHERE ticket=?", (ticket,))
            stage = "请确认下方选项。"
            db.execute("UPDATE progress_cards SET ping_at=NULL,stage=? WHERE ticket=?", (stage, ticket))
            db.commit()
            active = db.execute(
                """SELECT card,live_detail,plan_text,milestone,live_translation,actions_text
                FROM progress_cards LEFT JOIN progress_live USING(ticket)
                WHERE ticket=? AND mode='card'""",
                (ticket,),
            ).fetchone()
            if active:
                progress.patch_card(
                    active[0],
                    stage,
                    lark,
                    environment(),
                    ticket=ticket,
                    state="needs_confirm",
                    **progress_live_display(*active[1:5], actions_text=active[5]),
                    **progress_context(db, ticket, event),
                )
            return
        if destination == "group-result":
            if inbox_cards.INBOX_CHAT_ID in (event["chat_id"], target_group):
                raise ValueError("收件箱成果请用 reply 交付到原卡片话题")
            if db.execute("SELECT 1 FROM progress_posts WHERE ticket=? AND kind='card'", (ticket,)).fetchone():
                raise ValueError("这项工作的结果请用 reply 回原话题")
            if not target_group and event["chat_type"] != "group":
                raise ValueError("需要核对目标群及公开范围")
            if target_group:
                validate_group(target_group)
                if target_group != event["chat_id"]:
                    verify_identity()
                    raw = feishu_direct.cli_check_output(
                        lark("im", "chats", "get", "--chat-id", target_group), environment(), timeout=15
                    )
                    info = json.loads(raw)
                    name = (info.get("data") or {}).get("name")
                    if not (
                        info.get("ok") is True
                        and name
                        and target_name == name
                        and info["data"].get("chat_mode") in ("group", "topic")
                    ):
                        raise ValueError("目标群身份未核对")
        artifact = destination in ARTIFACT_COMMANDS
        private_document = (
            destination == "publish-doc"
            and event["chat_type"] == "group"
            and (state == "owner_only" or argument.audience == "owner")
        )
        private_delivery = destination == "owner-reply" or private_document
        if artifact:
            assigned = db.execute(
                """SELECT COALESCE(NULLIF(w.owner_chat,''),rm.session)
                FROM work w LEFT JOIN routes r USING(ticket)
                LEFT JOIN rooms rm USING(marker) WHERE w.ticket=?""",
                (ticket,),
            ).fetchone()
            if assigned and assigned[0] and assigned[0] != os.environ.get("ORCA_AGENT_SESSION_ID"):
                raise ValueError("收件窗口不匹配")
            result = send_artifact(db, ticket, event, argument, state)
            if argument.dry_run:
                return
            sent_mid, thread, answer = result
            data = {"thread_id": thread, "message_id": sent_mid}
        else:
            if private_delivery and event["chat_type"] == "group":
                windows.mark_private(db, ticket, scope="ticket")
                db.commit()
            if destination == "reply-bundle":
                answer, data = reply_bundle(db, ticket, state, event, body, argument.attachments)
            else:
                answer, data = send_final_text(db, ticket, state, event, destination, target_group, body)
            sent_mid = data["message_id"]
        sent_schema(db)
        sent_chat = OWNER_DM_CHAT if private_delivery else (target_group or event["chat_id"])
        db.execute(
            "INSERT OR IGNORE INTO sent_messages VALUES (?,?,?,?,?)",
            (sent_mid, ticket, event["message_id"], destination, data.get("chat_id") or sent_chat),
        )
        if event["chat_type"] == "group" and destination != "group-result" and not private_delivery:
            for alias in (data.get("thread_id"), data.get("message_id")):
                if alias:
                    db.execute("INSERT OR IGNORE INTO active_topics VALUES (?,?)", (event["chat_id"], alias))
                    db.execute(
                        "INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)",
                        (event["chat_id"], alias, loc[2] or event["message_id"]),
                    )
            if not (data.get("thread_id") or event.get("thread_id")):
                remember_thread(db, event["chat_id"], progress.reply_message_id(event), loc[2] or event["message_id"])
        if artifact:
            if destination == "publish-doc" and (
                private_document or event["chat_type"] != "group" or argument.audience in (None, "group")
            ):
                label, value = argument.title, answer
            elif destination == "publish-doc":
                label, value = "受限飞书文档", sent_mid
            else:
                label, value = argument.path.name, sent_mid
            topic_ledger.schema(db)
            key = topic_ledger.topic_key("p2p", OWNER_DM_CHAT) if private_document else ledger_key(event, loc[2])
            topic_ledger.record(db, key, "artifact", label, value)
            print(
                json.dumps(
                    {
                        "ok": True,
                        "message_id": sent_mid,
                        "final": argument.final,
                        **({"url": answer} if destination == "publish-doc" else {}),
                    },
                    ensure_ascii=False,
                )
            )
            if not argument.final:
                return
        else:
            db.execute("DELETE FROM notices WHERE ticket=?", (ticket,))
        if private_delivery:
            scope = OWNER_SCOPE
        if destination != "group-result" or not target_group or target_group == event["chat_id"]:
            db.execute(
                "INSERT OR REPLACE INTO history VALUES (?,?,?,?,?)",
                (scope, event["message_id"], created, event["content"][:3000], answer[:3000]),
            )
        controls = remember_progress_origin(db, ticket, event)
        if not db.execute(
            "UPDATE inbox SET state='done', event='{}' WHERE ticket=? AND state IN ('claimed','owner_only')", (ticket,)
        ).rowcount:
            raise ValueError("交付期间票据已变更，请核对发送回执")
        active_card = db.execute(
            "SELECT card,message_count FROM progress_cards WHERE ticket=? AND mode='card'", (ticket,)
        ).fetchone()
        text = "已通过私聊回复。" if private_delivery else "结果已在本对话回复。"
        floated = active_card and event["chat_type"] == "p2p" and active_card[1] >= 8 and not controls
        if floated:
            text = "⬆️ 任务进展已跟进到聊天底部"
        db.execute(
            """UPDATE progress_cards SET ping_at=NULL,finish_pending=1,version=version+1,
            stage=?,finish_color=?,finish_replacement=? WHERE ticket=? AND mode='card'""",
            (text, "grey" if floated else "green", sent_mid if floated else None, ticket),
        )
    finish_typing(db, ticket)
    if active_card:
        flush_finish(db, ticket)
    release_task_totem(db, ticket)


def footer_enabled(event):
    return slash_router.FooterPreferences(PRIVATE / "footer.sqlite").enabled_for(event["chat_id"], OWNER)


def float_progress(db, ticket, event, stage, live_detail, plan_text, milestone, actions_text=None):
    return progress_monitor.float_progress(
        sys.modules[__name__],
        db,
        ticket,
        event,
        stage,
        live_detail,
        plan_text,
        milestone,
        actions_text,
    )


def reply_bundle(db, ticket, state, event, body, attachments):
    if not attachments:
        raise ValueError("请指定至少一个附件")
    verify_identity()
    uploaded = delivery.upload_attachments_parallel(attachments)
    if not all(item["ok"] for item in uploaded):
        raise ValueError("附件上传未完成")
    manifest = progress.digest(
        json.dumps(
            [(item["kind"], item["digest"], item["metadata"]) for item in uploaded], ensure_ascii=False, sort_keys=True
        )
    )
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS bundle_intents(ticket TEXT PRIMARY KEY,manifest TEXT)")
        db.execute("INSERT OR IGNORE INTO bundle_intents VALUES (?,?)", (ticket, manifest))
        if db.execute("SELECT manifest FROM bundle_intents WHERE ticket=?", (ticket,)).fetchone() != (manifest,):
            raise ValueError("本次附件与已预留的交付不一致")
    answer, data = send_final_text(db, ticket, state, event, "reply-bundle", None, body)

    def runner(command, **options):
        if event["chat_type"] == "group":
            command = [*command, "--reply-in-thread"]
        return subprocess.run(command, **options)

    for item in uploaded:
        result = delivery.send_uploaded_reply(progress.reply_message_id(event), item, lark_runner=runner)
        if not result["ok"]:
            raise ValueError("附件投递待核对")
        with db:
            sent_schema(db)
            db.execute(
                "INSERT OR IGNORE INTO sent_messages VALUES (?,?,?,?,?)",
                (result["message_id"], ticket, event["message_id"], "reply-bundle", event["chat_id"]),
            )
            if result.get("thread_id"):
                data["thread_id"] = result["thread_id"]
                db.execute(
                    "INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)",
                    (event["chat_id"], result["thread_id"], event.get("root_id") or event["message_id"]),
                )
    return answer, data


def finish_progress(db, ticket, text, color="green"):
    return progress_monitor.finish_progress(sys.modules[__name__], db, ticket, text, color)


def flush_finish(db, ticket):
    return progress_monitor.flush_finish(sys.modules[__name__], db, ticket)


def update_stage(db, ticket, event, stage):
    return progress_monitor.update_stage(sys.modules[__name__], db, ticket, event, stage)


def finish_typing(db, ticket):
    try:
        clear_typing(db, ticket)
    except (
        OSError,
        subprocess.SubprocessError,
        sqlite3.Error,
        KeyError,
        TypeError,
        ValueError,
        feishu_direct.DirectFeishuError,
    ) as exc:
        print(f"回复已送达，Typing 撤除待确认（{type(exc).__name__}）。可用 clear-typing 单独重试。", file=sys.stderr)


def main():
    os.umask(0o077)
    return run_command(bridge_cli.parse_args())


def listen_entrypoint(argv):
    import argparse

    os.umask(0o077)
    parser = argparse.ArgumentParser(prog="bridge.py listen")
    parser.add_argument(
        "--allow-cli-fallback",
        action="store_true",
        help="Allow best-effort CLI intake if native WebSocket is unavailable",
    )
    args = parser.parse_args(argv)
    args.cmd = "listen"
    try:
        return run_command(args)
    except (KeyboardInterrupt, BrokenPipeError):
        sys.exit(1)
    except Exception as exc:
        print(str(exc) if type(exc) is ValueError else type(exc).__name__, file=sys.stderr)
        sys.exit(1)


def run_command(args):
    global _runtime_log
    if args.cmd == "all-joined":
        update_config(group=JOINED, owner_dm=args.owner_dm)
        return
    if args.cmd == "bind-from-panel":
        if sys.stdin.isatty():
            raise ValueError("需要 Pika 隐藏输入框")
        update_config(url=validate_url(sys.stdin.read(8193)))
        return
    if args.cmd in ("configure", "set-group", "bind-url"):
        changes = {}
        if args.cmd != "bind-url":
            validate_group(args.group)
            changes["group"] = args.group
        if args.cmd != "set-group":
            changes["url"] = bind_url()
        update_config(**changes)
        return
    if args.cmd == "status":
        return bridge_cli.print_status(CONFIG, config(), windows.MODEL)
    if args.cmd == "reply-doc-comment":
        body = args.text if args.text is not None else args.text_file.read_text(encoding="utf-8")
        result = reply_doc_comment_cli(
            file_token=args.file_token,
            file_type=args.file_type,
            comment_id=args.comment_id,
            reply_id=args.reply_id,
            text=body,
        )
        print(json.dumps(result, ensure_ascii=False))
        if result.get("state") != "sent":
            sys.exit(1)
        return
    if args.cmd in ARTIFACT_COMMANDS and args.dry_run:
        # Legacy tickets may need schema migration during authorization. Run it on a copy.
        uri = (PRIVATE / "bridge.sqlite").resolve().as_uri() + "?mode=ro"
        with (
            contextlib.closing(sqlite3.connect(uri, uri=True)) as source,
            contextlib.closing(sqlite3.connect(":memory:")) as preview,
        ):
            source.backup(preview)
            act(preview, args.ticket, True, destination=args.cmd, argument=args)
        return
    with contextlib.closing(open_bridge()) as db:
        db.execute("CREATE TABLE IF NOT EXISTS inbox(ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, event TEXT, state TEXT)")
        if args.cmd == "listen":
            _runtime_log = pika_observability.Observability("bridge", private_dir=PRIVATE)
            restore = pika_observability.install_exception_hooks(_runtime_log)
            try:
                with runtime_span("listener.run"):
                    listen(db, allow_cli_fallback=getattr(args, "allow_cli_fallback", False))
            finally:
                restore()
                _runtime_log = None
        elif args.cmd == "clear-typing":
            verify_identity()
            clear_typing(db, args.ticket)
        elif args.cmd in (*ARTIFACT_COMMANDS, "reply-bundle"):
            act(db, args.ticket, True, destination=args.cmd, argument=args)
        else:
            act(
                db,
                args.ticket,
                args.cmd != "claim",
                args.cmd == "private",
                args.cmd,
                getattr(args, "target_group", None),
                getattr(args, "target_name", None),
                getattr(args, "argument", None),
                final=getattr(args, "final", False),
            )
