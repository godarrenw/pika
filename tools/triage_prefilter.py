"""Deterministic pre-filters for inbox triage noise and open-loop chat lookup."""

from __future__ import annotations

from contextlib import closing
from inspect import Parameter, signature
import math
from pathlib import Path
import re
import sqlite3
import unicodedata

if __package__:
    from . import private_config
else:
    import private_config

_ACTION_CUES = (
    r"https?://|截止|最后期限|deadline|due\s+(?:by|on)|请|麻烦|辛苦了?让|帮我|发我|给我|"
    r"确认|安排|跟进|处理|提交|完成|整理|回复|待办|交办"
)
_BLOCKING_CUE_RE = re.compile(r"[?？]|" + _ACTION_CUES, re.I)
_MENTION_RE = re.compile(
    rf"(?<![A-Za-z0-9_@])@(?:_user_\d+(?!\d)|{private_config.names_pattern(private_config.OWNER_NAMES + private_config.IMPORTANT_CONTACTS)}|Pika(?![a-zA-Z0-9_]))"
    r"|(?<![A-Za-z0-9_@])@[^\s@，。！!？?,.:：；;]+(?=\s)",
    re.I,
)
_AT_TOKEN_RE = re.compile(r"""(?<![A-Za-z0-9_@])@([^\s@，。！!？?,.:：；;、（）()\[\]【】"'“”‘’]+)""")
_PUNCT_EDGE_RE = re.compile(
    r"^[\s，。！!~～…、,.·:：;；'\"“”‘’()（）\[\]【】]+|[\s，。！!~～…、,.·:：;；'\"“”‘’()（）\[\]【】]+$"
)
_REPEAT_FILLER_RE = re.compile(r"^[哈哦嗯噢呵嘿呀呐哇啦]+$")
_ACK_PARTS = tuple(
    "谢谢你 谢谢 感谢 多谢啦 多谢 辛苦了 辛苦啦 辛苦 好的 好哒 好嘞 好呀 好哦 收到 明白 了解 知道了 "
    "可以 没问题 真不错 太棒了 不错 嗯哼 嗯呢 哈哈哈 哈哈 哦哦 噢 嗯嗯 哦 嗯 好 行 牛 赞 棒 "
    "okay thanks ok thx np +1 👌 👍 🙏 🤝 👏".split()
)
_ACK_PHRASE_RE = re.compile(
    r"^(?:(?:" + "|".join(re.escape(p) for p in _ACK_PARTS) + r")[\s啦啊呀哦呢嘛!！,.，。~～]*)+$",
    re.I,
)
_MEDIA_PLACEHOLDER_RE = re.compile(
    r"^(?:图片|文件|视频|音频|语音|合并转发|附件|位置|名片|链接|photo|image|file|video|audio|voice)$",
    re.I,
)
_FEISHU_EMOJI_RE = re.compile(r"\[([^\s\[\]]{1,12})\]")
_SHORT_ACTION_OR_QUESTION_RE = re.compile(
    r"(?:"
    r"(?:吗|呢|啥|谁|哪[里儿个天]?|几点|几号|多少|怎么|咋|行不行|可否|是否)[？?\s!！。,.，]*$|"
    r"(?:^|[\s，,])(?:谁|哪[里儿个天]?|几点|几号|多少|怎么|咋)|"
    r"附件|图片|文件|视频|音频|语音|合并转发|位置|名片|截图|表格|文档|链接|紧急|加急|日志|报错|故障|异常|看看|图|"
    r"(?:今天|明天|后天|今晚|明早|本周|下周|周[一二三四五六日天]|\d{1,2}[点号日/.-])(?:之?前|交|发|给|回|完)|"
    r"(?:前|尽快|马上)(?:交|发|给|回|看|改|审|批|签)|"
    r"(?:看|发|传|改|查|回|催|转|写|建|拉|开|签|批|审|测|修|核|跑)(?:一下|下|个)|"
    r"(?:帮|替)(?:我|他|她|大家)|"
    r"\b(?:pls|plz|asap|urgent|help|send|check|fix|call|meet)\b"
    r")",
    re.I,
)
_CASUAL_CHATTER_RE = re.compile(
    r"^(?:"
    r"(?:抓紧|马上|很快|快|刚|正|准备|先|一会|等会)?(?:来|到|去|回|走|出去|回来|在路上|路上|出门|进门|下楼|上楼)"
    r"(?:他|她|我|你)?(?:办公室|教室|实验室|会议室|食堂|楼下|楼上)?[了啦呀啊呢去中]*|"
    r"(?:等一下|稍等|等会|一会回|吃饭去|去吃饭|午休了?|睡了|起床了?|开完会了?|开会中|忙完了?)|"
    r"(?:我看看|我去问问|我问问|没事了?|没啥事|不用了?|算了|好吧|行吧|随便|都行|可以的|打扰了|先这样|就这样)"
    r")[\s啦啊呀哦呢嘛!！,.，。~～]*$",
    re.I,
)


def _strip_emojis(text: str) -> str:
    """Strip Feishu [emoji] tokens (excluding media placeholders) and Unicode emoji symbols."""
    stripped = _FEISHU_EMOJI_RE.sub(
        lambda m: m.group(0) if _MEDIA_PLACEHOLDER_RE.fullmatch(m.group(1)) else " ",
        text,
    )
    chars = []
    for ch in stripped:
        if ch in "\ufe0e\ufe0f\u200d\u20e3" or "\U0001f3fb" <= ch <= "\U0001f3ff":
            continue
        if unicodedata.category(ch) == "So":
            chars.append(" ")
        else:
            chars.append(ch)
    return " ".join("".join(chars).split())


def is_low_info_ack(text: str) -> bool:
    """Return True if a message is clearly a bare emoji, short acknowledgement, or casual chatter."""
    if not isinstance(text, str) or not text.strip():
        return False
    raw = text.strip()
    if _BLOCKING_CUE_RE.search(raw):
        return False
    has_mention = bool(_MENTION_RE.search(raw) or _AT_TOKEN_RE.search(raw))
    without_mentions = _MENTION_RE.sub(" ", raw)
    normalized = " ".join(without_mentions.split())
    if not _PUNCT_EDGE_RE.sub("", normalized):
        return not _MENTION_RE.search(raw)
    without_emojis = _strip_emojis(normalized)
    core = _PUNCT_EDGE_RE.sub("", without_emojis).lower()
    if _SHORT_ACTION_OR_QUESTION_RE.search(raw):
        return False
    if not core:
        return True
    if _MEDIA_PLACEHOLDER_RE.fullmatch(core):
        return False
    if _SHORT_ACTION_OR_QUESTION_RE.search(core):
        return False
    if not has_mention and _CASUAL_CHATTER_RE.fullmatch(core):
        return True
    if len(core) > 12:
        return False
    return bool(_ACK_PHRASE_RE.fullmatch(core) or _REPEAT_FILLER_RE.fullmatch(core))


def open_tracked_chats(
    inbox_db: Path | str | None = None,
    loops_db: Path | str | None = None,
    *,
    inbox_statuses: tuple[str, ...] = ("open", "awaiting_reply", "focus_held"),
) -> set[str]:
    """Return chat IDs that currently have an open inbox card or tracked open loop."""
    chats: set[str] = set()
    for path, table, statuses in (
        (inbox_db, "inbox_cards", inbox_statuses),
        (loops_db, "open_loops", ("open", "nudged")),
    ):
        if not path:
            continue
        db_path = Path(path)
        if not db_path.exists() or db_path.stat().st_size == 0:
            continue
        try:
            con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=1.0)
            with closing(con):
                placeholders = ",".join("?" for _ in statuses)
                rows = con.execute(
                    f"SELECT DISTINCT chat_id FROM {table} WHERE status IN ({placeholders}) AND chat_id IS NOT NULL",
                    statuses,
                ).fetchall()
                chats.update(row[0] for row in rows if row[0])
        except (OSError, sqlite3.Error):
            continue
    return chats


def mark_open_loops(
    live: list[dict],
    inbox_db: Path | str | None,
    loops_db: Path | str | None,
    inbox_statuses: tuple[str, ...],
    *,
    open_chats: set[str] | None = None,
    digest_fn=None,
) -> None:
    """Tag live triage candidates with current open-loop state and update cache keys."""
    if not any(r.get("options") is not None for r in live):
        return
    chats = (
        open_chats if open_chats is not None else open_tracked_chats(inbox_db, loops_db, inbox_statuses=inbox_statuses)
    )
    for record in live:
        if record.get("options") is None:
            continue
        has_open = record["item"].get("chat_id") in chats
        record["options"] = {**record["options"], "has_open_loop": has_open}
        if digest_fn is not None:
            base_key = record.setdefault("base_cache_key", record["cache_key"])
            record["cache_key"] = digest_fn((base_key, has_open))
        if has_open:
            record["item"] = {**record["item"], "has_open_loop": True}
        elif "has_open_loop" in record["item"]:
            record["item"] = {k: v for k, v in record["item"].items() if k != "has_open_loop"}


def adapt_triage_client(triage_fn, default_fn):
    """Adapt an injected triage callable so older signatures ignore newer optional kwargs."""
    if triage_fn is None:
        return default_fn
    params = signature(triage_fn).parameters
    if any(param.kind == Parameter.VAR_KEYWORD for param in params.values()):
        return triage_fn
    return lambda **kwargs: triage_fn(**{name: value for name, value in kwargs.items() if name in params})


def is_low_info_lark_event(item, body_text_fn) -> bool:
    """Return True if an inbox event is a low-info lark message with no media attachments or open loop."""
    return (
        isinstance(item, dict)
        and item.get("kind") == "lark_update"
        and not (item.get("media_parts") or item.get("attachments"))
        and not item.get("has_open_loop")
        and is_low_info_ack(body_text_fn(item))
    )


def build_chat_context_index(entries, *, chat_key_fn, timestamp_fn, text_fn, recent_limit: int):
    """Build per-chat message timeline and reply lookup index for recent triage context."""
    by_chat = {}
    by_message_id = {}
    for seq, (_, row, group) in enumerate(entries):
        key = chat_key_fn(row.get("chat_id") or group.get("chat_id"), row.get("chat_name") or group.get("chat_name"))
        message_id = row.get("message_id")
        stamp = timestamp_fn(row.get("ts"))
        sender = text_fn(row.get("sender"))
        body = text_fn(row.get("text") or row.get("title"), 120)
        entry_key = ("id", message_id) if message_id else ("content", stamp, sender, body)
        timeline = by_chat.setdefault(key, {})
        entry = timeline.setdefault(
            entry_key,
            {"message_id": message_id, "sender": sender, "body": body, "chat_key": key, "stamp": stamp, "seq": seq},
        )
        if sender and not entry["sender"]:
            entry["sender"] = sender
        if body and not entry["body"]:
            entry["body"] = body
        if message_id:
            by_message_id[message_id] = entry
    positions = {}
    for key, chat_entries in by_chat.items():
        by_key = positions[key] = {}
        recent: tuple[str, ...] = ()
        position = 0
        for entry in sorted(
            chat_entries.values(), key=lambda e: (e["stamp"] if e["stamp"] is not None else math.inf, e["seq"])
        ):
            entry["context"] = (recent, None)
            entry["position"] = position
            if entry["message_id"]:
                by_key[entry["message_id"]] = entry
            by_key.setdefault((entry["stamp"], entry["sender"], entry["body"]), entry)
            if entry["body"]:
                line = f"{entry['sender']}: {entry['body']}" if entry["sender"] else entry["body"]
                entry["line"] = line
                recent = (*recent, line)[-recent_limit:]
                position += 1
    return positions, by_message_id


def recent_context_for(
    index,
    *,
    chat_key,
    message_id,
    stamp,
    sender_name,
    body,
    reply_to_id,
    body_preview: str,
    recent_limit: int,
):
    """Return (recent_context_tuple, reply_to_sender) for a message entry."""
    positions, by_message_id = index
    chat = positions.get(chat_key)
    entry = chat.get(message_id or (stamp, sender_name, body_preview)) if chat else None
    context = entry["context"] if entry else ((), None)
    if not reply_to_id:
        return context
    recent = context[0]
    reply = by_message_id.get(reply_to_id)
    reply_to_sender = None
    if reply and reply_to_id != message_id and (not chat_key or not reply["chat_key"] or reply["chat_key"] == chat_key):
        reply_to_sender = reply["sender"] or None
        in_context = (
            entry is not None
            and reply["chat_key"] == entry["chat_key"]
            and 0 < entry["position"] - reply["position"] <= recent_limit
        )
        if reply["body"] and not in_context:
            recent = (reply["line"], *(recent[-(recent_limit - 1) :] if recent_limit > 1 else ()))
    return recent, reply_to_sender
