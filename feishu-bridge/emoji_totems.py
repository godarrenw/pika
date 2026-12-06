"""Persist task totems and explicitly collected message references."""

import contextlib
import datetime
from pathlib import Path
import random
import sqlite3
import threading
import time


RETENTION_SECONDS = 7200
_INIT_LOCKS = {}
_INIT_LOCKS_GUARD = threading.Lock()
_WAL_INIT_ATTEMPTS = 8

PRIMARY_TOTEM_LABELS = {
    "StatusEnjoyLife": "🏖️ 享受生活",
    "GeneralTravellingCar": "🚗 出行",
    "StatusBus": "🚌 公交",
    "StatusInFlight": "✈️ 飞行中",
    "GeneralSun": "☀️ 晴天",
    "GeneralMoonRest": "🌙 休息",
    "GeneralWorkFromHome": "🏠 居家办公",
    "GeneralBusinessTrip": "🧳 出差",
}
EXTENDED_TOTEM_LABELS = {
    "Coffee": "☕ 咖啡",
    "Trophy": "🏆 奖杯",
    "Fire": "🔥 火苗",
    "HEART": "❤️ 爱心",
    "THUMBSUP": "👍 点赞",
    "APPLAUSE": "👏 鼓掌",
    "GIFT": "🎁 礼物",
    "Music": "🎵 音乐",
    "Alarm": "⏰ 闹钟",
    "BubbleTea": "🧋 奶茶",
    "StatusFlashOfInspiration": "💡 灵光一闪",
    "StatusReading": "📖 阅读",
    "CheckMark": "✅ 勾选",
    "ROSE": "🌹 玫瑰",
    "CAKE": "🎂 蛋糕",
    "BEER": "🍺 啤酒",
    "PARTY": "🎉 派对",
    "FIREWORKS": "🎆 烟花",
    "MoonRabbit": "🐇 玉兔",
    "Soccer": "⚽ 足球",
    "Basketball": "🏀 篮球",
    "Loudspeaker": "📢 喇叭",
    "Lemon": "🍋 柠檬",
    "TV": "📺 电视",
    "Movie": "🎬 电影",
    "Pumpkin": "🎃 南瓜",
    "XmasTree": "🎄 圣诞树",
    "Snowman": "⛄ 雪人",
}
TOTEM_LABELS = {**PRIMARY_TOTEM_LABELS, **EXTENDED_TOTEM_LABELS}
PRIMARY_TOTEMS = tuple(PRIMARY_TOTEM_LABELS)
EXTENDED_TOTEMS = tuple(EXTENDED_TOTEM_LABELS)
TOTEMS = tuple(TOTEM_LABELS)
TASK_SEP = "#t:"


def base_topic(topic):
    return topic.partition(TASK_SEP)[0] if isinstance(topic, str) else topic


class TotemStore:
    def __init__(self, db_path, *, retention_seconds=RETENTION_SECONDS):
        self.path = Path(db_path)
        self.retention_seconds = retention_seconds
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        resolved_path = self.path.resolve()
        with _INIT_LOCKS_GUARD:
            if resolved_path not in _INIT_LOCKS:
                _INIT_LOCKS[resolved_path] = threading.Lock()
            init_lock = _INIT_LOCKS[resolved_path]
        with init_lock, self.connection() as db:
            # Another process can contend for the WAL transition despite busy_timeout.
            for attempt in range(1, _WAL_INIT_ATTEMPTS + 1):
                try:
                    db.execute("PRAGMA journal_mode=WAL").fetchone()
                    break
                except sqlite3.OperationalError as error:
                    message = str(error).lower()
                    if attempt == _WAL_INIT_ATTEMPTS or ("locked" not in message and "busy" not in message):
                        raise
                    time.sleep(0.05 * attempt)
            db.execute("BEGIN IMMEDIATE")
            db.execute("""CREATE TABLE IF NOT EXISTS totems(
                topic TEXT PRIMARY KEY, emoji TEXT UNIQUE, day TEXT NOT NULL, released_at REAL)""")
            cols = {row[1] for row in db.execute("PRAGMA table_info(totems)")}
            if "released_at" not in cols:
                db.execute("ALTER TABLE totems ADD COLUMN released_at REAL")
            db.execute("""CREATE TABLE IF NOT EXISTS totem_sources(
                mid TEXT PRIMARY KEY, chat TEXT, topic TEXT, content TEXT)""")
            db.execute("""CREATE TABLE IF NOT EXISTS totem_days(
                day TEXT,emoji TEXT,PRIMARY KEY(day,emoji))""")
            db.execute("""CREATE TABLE IF NOT EXISTS totem_history(
                topic TEXT PRIMARY KEY, emoji TEXT NOT NULL, day TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS task_totems(
                ticket TEXT PRIMARY KEY, topic TEXT NOT NULL)""")

    @contextlib.contextmanager
    def connection(self):
        with contextlib.closing(sqlite3.connect(self.path, timeout=15)) as db, db:
            db.execute("PRAGMA busy_timeout=15000")
            db.execute("PRAGMA temp_store=MEMORY")
            yield db

    def _purge_expired(self, db, now):
        cutoff = now - self.retention_seconds
        if db.execute(
            "SELECT 1 FROM totems WHERE released_at IS NOT NULL AND released_at <= ? LIMIT 1",
            (cutoff,),
        ).fetchone():
            db.execute(
                "DELETE FROM totems WHERE released_at IS NOT NULL AND released_at <= ?",
                (cutoff,),
            )

    def bind_ticket(self, ticket, topic):
        if not ticket or not topic:
            return
        with self.connection() as db:
            db.execute("INSERT OR REPLACE INTO task_totems VALUES (?,?)", (ticket, topic))

    def topic_for_ticket(self, ticket):
        if not ticket:
            return None
        with self.connection() as db:
            row = db.execute("SELECT topic FROM task_totems WHERE ticket=?", (ticket,)).fetchone()
            return row[0] if row else None

    def ticket_for_topic(self, topic):
        if not topic:
            return None
        with self.connection() as db:
            row = db.execute(
                "SELECT ticket FROM task_totems WHERE topic=? ORDER BY rowid DESC LIMIT 1",
                (topic,),
            ).fetchone()
            return row[0] if row else None

    def last_emoji_for_prefix(self, base):
        if not base:
            return None
        with self.connection() as db:
            row = db.execute(
                """SELECT emoji FROM (
                    SELECT rowid AS ord, emoji FROM totems WHERE topic=? OR topic LIKE ?
                    UNION ALL
                    SELECT rowid AS ord, emoji FROM totem_history WHERE topic=? OR topic LIKE ?
                ) ORDER BY ord DESC LIMIT 1""",
                (base, base + TASK_SEP + "%", base, base + TASK_SEP + "%"),
            ).fetchone()
            return row[0] if row and row[0] in TOTEM_LABELS else None

    def assign(self, topic, *, avoid_history=False, exclude_emojis=(), recycle_released=False):
        excluded = {e for e in exclude_emojis if e in TOTEM_LABELS}
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            today = datetime.date.today().isoformat()
            self._purge_expired(db, now)
            current = db.execute("SELECT emoji, released_at FROM totems WHERE topic=?", (topic,)).fetchone()
            if current and current[0] in TOTEM_LABELS:
                if current[1] is not None:
                    db.execute("UPDATE totems SET day=?, released_at=NULL WHERE topic=?", (today, topic))
                db.execute("INSERT OR REPLACE INTO totem_history VALUES (?,?,?)", (topic, current[0], today))
                return current[0]
            if current:
                db.execute("DELETE FROM totems WHERE topic=?", (topic,))
            occupied = {row[0] for row in db.execute("SELECT emoji FROM totems")}
            # Keep the topic’s familiar emoji when it is still available.
            prev = (
                None
                if avoid_history
                else db.execute("SELECT emoji FROM totem_history WHERE topic=?", (topic,)).fetchone()
            )
            if prev and prev[0] in TOTEM_LABELS and prev[0] not in occupied and prev[0] not in excluded:
                emoji = prev[0]
            else:
                available = [name for name in PRIMARY_TOTEMS if name not in occupied and name not in excluded]
                if not available:
                    available = [name for name in EXTENDED_TOTEMS if name not in occupied and name not in excluded]
                if not available and excluded:
                    available = [name for name in PRIMARY_TOTEMS if name not in occupied]
                    if not available:
                        available = [name for name in EXTENDED_TOTEMS if name not in occupied]
                emoji = random.choice(available) if available else None
            if emoji:
                db.execute(
                    "INSERT INTO totems(topic, emoji, day, released_at) VALUES (?,?,?,NULL)", (topic, emoji, today)
                )
                db.execute("INSERT OR REPLACE INTO totem_history VALUES (?,?,?)", (topic, emoji, today))
            return emoji

    def resolve_entry(self, emoji):
        if not emoji or emoji not in TOTEM_LABELS:
            return None
        with self.connection() as db:
            now = time.time()
            cutoff = now - self.retention_seconds
            row = db.execute(
                "SELECT topic, emoji, released_at FROM totems WHERE emoji=? AND (released_at IS NULL OR released_at > ?)",
                (emoji, cutoff),
            ).fetchone()
            if db.execute(
                "SELECT 1 FROM totems WHERE released_at IS NOT NULL AND released_at <= ? LIMIT 1",
                (cutoff,),
            ).fetchone():
                db.execute("BEGIN IMMEDIATE")
                self._purge_expired(db, now)
            if row and row[1] in TOTEM_LABELS:
                return {
                    "topic": row[0],
                    "emoji": row[1],
                    "released_at": row[2],
                    "active": row[2] is None,
                }
            return None

    def resolve(self, emoji):
        entry = self.resolve_entry(emoji)
        return entry["topic"] if entry else None

    def emoji(self, topic, *, include_released=False):
        if not topic:
            return None
        with self.connection() as db:
            now = time.time()
            cutoff = now - self.retention_seconds
            if include_released:
                row = db.execute(
                    "SELECT emoji FROM totems WHERE topic=? AND (released_at IS NULL OR released_at > ?)",
                    (topic, cutoff),
                ).fetchone()
            else:
                row = db.execute(
                    "SELECT emoji FROM totems WHERE topic=? AND released_at IS NULL",
                    (topic,),
                ).fetchone()
            if db.execute(
                "SELECT 1 FROM totems WHERE released_at IS NOT NULL AND released_at <= ? LIMIT 1",
                (cutoff,),
            ).fetchone():
                db.execute("BEGIN IMMEDIATE")
                self._purge_expired(db, now)
            return row[0] if row and row[0] in TOTEM_LABELS else None

    def label(self, topic, *, include_released=False):
        return TOTEM_LABELS.get(self.emoji(topic, include_released=include_released))

    def release(self, topic):
        if not topic:
            return
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            self._purge_expired(db, now)
            db.execute(
                "UPDATE totems SET released_at=? WHERE topic=? AND released_at IS NULL",
                (now, topic),
            )

    def reactivate(self, topic):
        if not topic:
            return None
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            today = datetime.date.today().isoformat()
            self._purge_expired(db, now)
            row = db.execute("SELECT emoji FROM totems WHERE topic=?", (topic,)).fetchone()
            if not row or row[0] not in TOTEM_LABELS:
                return None
            db.execute("UPDATE totems SET released_at=NULL, day=? WHERE topic=?", (today, topic))
            db.execute("INSERT OR REPLACE INTO totem_history VALUES (?,?,?)", (topic, row[0], today))
            return row[0]

    def collect(self, topic, chat, mid, content):
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            now = time.time()
            cutoff = now - self.retention_seconds
            self._purge_expired(db, now)
            return (
                db.execute(
                    """INSERT OR REPLACE INTO totem_sources
                   SELECT ?,?,?,? WHERE EXISTS(
                       SELECT 1 FROM totems WHERE topic=? AND (released_at IS NULL OR released_at > ?)
                   )""",
                    (mid, chat, topic, content, topic, cutoff),
                ).rowcount
                == 1
            )

    def has_source(self, mid):
        with self.connection() as db:
            return db.execute("SELECT 1 FROM totem_sources WHERE mid=?", (mid,)).fetchone() is not None

    def remove(self, mid):
        with self.connection() as db:
            return db.execute("DELETE FROM totem_sources WHERE mid=?", (mid,)).rowcount == 1

    def sources(self, topic):
        if not topic:
            return []
        with self.connection() as db:
            rows = db.execute(
                "SELECT chat,mid,content FROM totem_sources WHERE topic=? ORDER BY rowid",
                (topic,),
            )
            return [dict(chat=chat, message_id=mid, content=content) for chat, mid, content in rows]
