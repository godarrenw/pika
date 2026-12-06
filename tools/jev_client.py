#!/usr/bin/env python3
"""Low-latency SystemOne decision gate backed by opencode-go/jev-1.14 via Magpie."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import urllib.error
import urllib.request


if __package__:
    from . import private_config
else:
    import private_config


SYSTEMONE_URL = os.environ.get("PIKA_JEV_URL", "http://127.0.0.1:3425/v1/systemone")
JEV_MODEL = os.environ.get("PIKA_JEV_MODEL", "opencode-go/jev-1.14")
DEFAULT_TIMEOUT = 2.0
diagnostic_hook = None

_ACTION_CUES = (
    r"https?://|截止|最后期限|deadline|due\s+(?:by|on)|请|麻烦|辛苦了?让|帮我|发我|给我|"
    r"确认|安排|跟进|处理|提交|完成|整理|回复|待办|交办"
)
_BLOCKING_CUE_RE = re.compile(r"[?？]|" + _ACTION_CUES, re.I)
_DIRECT_ACTION_CUE_RE = re.compile(_ACTION_CUES, re.I)
_REPORTED_OR_RHETORICAL_RE = re.compile(
    r"(?:(?:我|他|她|别人|有人)问(?:他|她|它|我|过)|这不就是.+?[吗嘛][?？]?$|难道.+?[?？]?$)"
)
_MENTION_RE = re.compile(
    rf"(?<![A-Za-z0-9_@])@(?:_user_\d+(?!\d)|{private_config.names_pattern(private_config.OWNER_NAMES + private_config.IMPORTANT_CONTACTS)}|Pika(?![a-zA-Z0-9_]))"
    r"|(?<![A-Za-z0-9_@])@[^\s@，。！!？?,.:：；;]+(?=\s)",
    re.I,
)
OWNER_IDS = private_config.OWNER_IDS
OWNER_NAME_TOKENS = private_config.OWNER_NAMES
DEFAULT_KNOWN_BOT_NAMES = frozenset(
    {
        "pika",
        "bot",
        "agent",
        "assistant",
        "hermes",
        "openclaw",
        "codex",
        "claude",
        "gemini",
        "grok",
        "doubao",
        "豆包",
        "豆包工作伙伴",
        "飞书机器人助手",
        "飞书智能助手",
        "智能纪要助手",
    }
)
VALID_CATEGORIES = ("actionable", "maybe_relevant", "directed_to_other", "already_bot_task", "casual_ack")
_BROADCAST_NAMES = frozenset({"所有人", "all", "全体成员", "everyone"})
_OWNER_MENTION_RE = private_config.OWNER_MENTION
_AT_TOKEN_RE = re.compile(r"""(?<![A-Za-z0-9_@])@([^\s@，。！!？?,.:：；;、（）()\[\]【】"'“”‘’]+)""")
_ASCII_BOT_SUFFIX_RE = re.compile(r"^[A-Za-z0-9_-]+(?:bot|agent|assistant)(?![A-Za-z0-9_])", re.I)
_CHINESE_BOT_SUFFIX_RE = re.compile(r"^[\u4e00-\u9fffA-Za-z0-9_-]{0,24}(?:机器人|智能体|小助手|助手)")
_PUNCT_EDGE_RE = re.compile(
    r"^[\s，。！!~～…、,.·:：;；'\"“”‘’()（）\[\]【】]+|[\s，。！!~～…、,.·:：;；'\"“”‘’()（）\[\]【】]+$"
)
_REPEAT_FILLER_RE = re.compile(r"^[哈哦嗯噢呵嘿呀呐哇啦]+$")
_ACK_PARTS = (
    "谢谢你",
    "谢谢",
    "感谢",
    "多谢啦",
    "多谢",
    "辛苦了",
    "辛苦啦",
    "辛苦",
    "好的",
    "好哒",
    "好嘞",
    "好呀",
    "好哦",
    "收到",
    "明白",
    "了解",
    "知道了",
    "可以",
    "没问题",
    "真不错",
    "太棒了",
    "不错",
    "嗯哼",
    "嗯呢",
    "哈哈哈",
    "哈哈",
    "哦哦",
    "噢",
    "嗯嗯",
    "哦",
    "嗯",
    "好",
    "行",
    "牛",
    "赞",
    "棒",
    "okay",
    "thanks",
    "ok",
    "thx",
    "np",
    "+1",
    "👌",
    "👍",
    "🙏",
    "🤝",
    "👏",
)
_ACK_PHRASE_RE = re.compile(
    r"^(?:(?:" + "|".join(re.escape(p) for p in _ACK_PARTS) + r")[\s啦啊呀哦呢嘛!！,.，。~～]*)+$",
    re.I,
)


def is_low_info_ack(text: str) -> bool:
    """Return True if a message is clearly a short acknowledgement or banter."""
    if not isinstance(text, str) or not text.strip():
        return False
    raw = text.strip()
    if _BLOCKING_CUE_RE.search(raw):
        return False
    without_mentions = _MENTION_RE.sub(" ", raw)
    normalized = " ".join(without_mentions.split())
    core = _PUNCT_EDGE_RE.sub("", normalized).lower()
    if not core:
        return not _MENTION_RE.search(raw)
    if len(core) > 12:
        return False
    return bool(_ACK_PHRASE_RE.fullmatch(core) or _REPEAT_FILLER_RE.fullmatch(core))


def _known_bot_names():
    return DEFAULT_KNOWN_BOT_NAMES | {
        name.strip().lower() for name in os.environ.get("PIKA_KNOWN_BOTS", "").split(",") if name.strip()
    }


def _extract_at_tokens(text):
    return _AT_TOKEN_RE.findall(text)


def _is_bot_name(name, known_names):
    return bool(
        name in known_names
        or any(bot.isascii() and re.match(re.escape(bot) + r"(?![A-Za-z0-9_])", name) for bot in known_names)
        or any(not bot.isascii() and name.startswith(bot) for bot in known_names)
        or _ASCII_BOT_SUFFIX_RE.match(name)
        or _CHINESE_BOT_SUFFIX_RE.match(name)
    )


def _mention_metadata_kind(mention, name, known_names):
    ids = [mention.get(field) for field in ("id", "open_id", "user_id")]
    if any(isinstance(value, dict) for value in ids):
        ids = [nested for value in ids for nested in (value.values() if isinstance(value, dict) else (value,))]
    ids = {value for value in ids if isinstance(value, str)}
    if ids & OWNER_IDS or name in {token.casefold() for token in OWNER_NAME_TOKENS}:
        return "owner_mentioned"
    if "all" in ids or mention.get("key") == "@_all" or name in _BROADCAST_NAMES:
        return None
    if (
        mention.get("is_bot") is True
        or any(
            str(mention.get(field) or "").strip().lower() in {"bot", "app"}
            for field in ("type", "sender_type", "mention_type")
        )
        or any(value.startswith(("cli_", "ou_bot")) for value in ids)
        or _is_bot_name(name, known_names)
    ):
        return "pika_mentioned" if name == "pika" else "other_bot_mentioned"
    return "other_person_mentioned"


def _parse_mentions(text, mentions):
    known_names = _known_bot_names()
    flags = dict.fromkeys(("owner_mentioned", "pika_mentioned", "other_bot_mentioned", "other_person_mentioned"), False)
    resolved = set()
    for mention in mentions if isinstance(mentions, (list, tuple)) else ():
        if isinstance(mention, str):
            mention = {"name": mention.strip().lstrip("@"), "id": mention.strip()}
        if not isinstance(mention, dict):
            continue
        name = str(mention.get("name") or "").strip().casefold()
        key = str(mention.get("key") or "").strip().lstrip("@").casefold()
        resolved.update(token for token in (name, key) if token)
        kind = _mention_metadata_kind(mention, name, known_names)
        if kind:
            flags[kind] = True

    flags["owner_mentioned"] |= bool(_OWNER_MENTION_RE.search(text))
    for token in _extract_at_tokens(text):
        name = token.casefold()
        if (
            name in resolved
            or name in _BROADCAST_NAMES
            or re.fullmatch(r"_user_\d+", name)
            or any(name.startswith(token.casefold()) for token in OWNER_NAME_TOKENS)
            or name == "我"
        ):
            continue
        if re.match(r"pika(?![A-Za-z0-9_])", name):
            flags["pika_mentioned"] = True
        elif _is_bot_name(name, known_names):
            flags["other_bot_mentioned"] = True
        else:
            flags["other_person_mentioned"] = True
    return flags


def _normalize_recent_context(recent_context):
    lines = (" ".join(item.split())[:160] for item in (recent_context or ()) if isinstance(item, str) and item.strip())
    return tuple(lines)[-5:]


def _blocks_casual_ack(text):
    return bool(
        _DIRECT_ACTION_CUE_RE.search(text)
        or (re.search(r"[?？]", text) and not _REPORTED_OR_RHETORICAL_RE.search(text))
    )


def _diagnostic(event, **fields):
    if diagnostic_hook is not None:
        diagnostic_hook(event, **fields)
    else:
        print(event, *fields.values(), file=sys.stderr, flush=True)


def decide(
    state,
    questions: dict,
    *,
    model: str | None = None,
    url: str | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict | None:
    """Call Magpie /v1/systemone bypassing system proxies; fail open (return None) on errors."""
    target_url = url or SYSTEMONE_URL
    target_model = model or JEV_MODEL
    payload = json.dumps(
        {"model": target_model, "state": state, "questions": questions},
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        target_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
        parsed = json.loads(raw)
        if not isinstance(parsed, dict) or not isinstance(parsed.get("answers"), dict):
            return None
        return parsed
    except urllib.error.HTTPError as exc:
        exc.close()
        _diagnostic("jev.http", http_status=exc.code)
        return None
    except (OSError, ValueError, TypeError, urllib.error.URLError) as exc:
        _diagnostic("jev.error", error_type=type(exc).__name__)
        return None


def _probability(value):
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if 0 <= number <= 1 else None


def triage_inbox_message(
    *,
    sender: str,
    chat_name: str,
    text: str,
    reasons: list[str] | tuple[str, ...],
    chat_type: str | None = None,
    decide_fn=None,
    timeout: float | None = None,
    bot_handled: bool | None = None,
    recent_context: list[str] | tuple[str, ...] | None = None,
    mentions: list | tuple | None = None,
    sender_type: str | None = None,
    reply_to_sender: str | None = None,
) -> dict:
    """Decide whether an incoming chat message warrants an inbox card."""
    if is_low_info_ack(text):
        return {"actionable": False, "category": "casual_ack", "source": "rule"}

    if decide_fn is None and os.environ.get("PIKA_JEV_TRIAGE", "1") == "0":
        return {"actionable": True, "category": "disabled", "source": "disabled"}

    is_group = (chat_type or "group") != "p2p"
    reason_set = set(reasons or ())
    parsed = _parse_mentions(text or "", mentions)
    owner_mentioned = parsed["owner_mentioned"] or "直接点名" in reason_set
    owner_named_in_text = owner_mentioned or any(tok in (text or "") for tok in OWNER_NAME_TOKENS)
    context_items = _normalize_recent_context(recent_context)
    owner_in_context = any(tok in item for item in context_items for tok in OWNER_NAME_TOKENS)
    reply_sender = reply_to_sender.strip() if isinstance(reply_to_sender, str) else ""
    replied_to_other = (
        is_group and reply_sender and reply_sender not in {*OWNER_NAME_TOKENS, "我"} and not owner_named_in_text
    )
    if (
        is_group
        and not owner_mentioned
        and (
            (parsed["other_bot_mentioned"] and not parsed["pika_mentioned"])
            or str(sender_type or "").strip().lower() in {"bot", "app"}
        )
    ):
        return {"actionable": False, "category": "already_bot_task", "source": "rule"}

    directed_to_other = is_group and parsed["other_person_mentioned"] and not owner_named_in_text
    if directed_to_other and not owner_in_context:
        return {"actionable": False, "category": "directed_to_other", "source": "rule"}

    pure_pika_mention = is_group and parsed["pika_mentioned"] and not owner_mentioned
    skip_explicit_rule = (
        pure_pika_mention or parsed["other_bot_mentioned"] or parsed["other_person_mentioned"] or replied_to_other
    )
    explicit_reason = bool({"截止日", "明确交办"} & reason_set)
    if explicit_reason and not skip_explicit_rule:
        return {"actionable": True, "category": "explicit_rule", "source": "rule"}

    state = {
        "chat": chat_name or "",
        "chat_type": chat_type or "group",
        "sender": sender or "",
        "text": text,
    }
    if private_config.OWNER_NAME:
        state["owner"] = private_config.OWNER_NAME
    if context_items:
        state["recent_context"] = list(context_items)
    if reply_sender:
        state["reply_to_sender"] = reply_sender[:40]
    questions = {
        "needs_owner_action": {
            "type": "noul",
            "instructions": (
                "Does this message require follow-up action, an answer, or a decision from the owner? "
                "Reply false if it is casual chat, reaction, praise, general group commentary/venting/sharing "
                "(e.g. '大家以后都这么用吧', '想不明白', '一堆空壳', recounting a story or rhetorical question), "
                "addressed to another person, or assigned to any bot/agent (e.g. @Pika, @bot). "
                "Reply true only when someone is expecting the owner to reply, decide, or do something."
            ),
        },
        "category": {
            "type": "choice",
            "instructions": "Classify this message for the owner's inbox triage using text and recent_context.",
            "criteria": {
                "actionable": (
                    "Directly addresses the owner (owner mention, DM asking them something, or clearly following up on "
                    "the owner's own message/project in recent_context) and expects them to reply, decide, or act"
                ),
                "maybe_relevant": (
                    "Group message with no @mention that asks a real unresolved question or raises a work issue "
                    "potentially needing the owner's input (not mere commentary, venting, or story-telling)"
                ),
                "directed_to_other": (
                    "Clearly addressed to or replying to another person in the group "
                    "(e.g. @someone else) rather than the owner"
                ),
                "already_bot_task": "Directed at any bot or AI agent (e.g. @Pika, @bot, @agent) without asking the owner to act",
                "casual_ack": (
                    "Casual ack, praise, laughter, general group remarks/sharing/venting, or narrating "
                    "an anecdote/rhetorical remark with no real request for action"
                ),
            },
        },
    }

    try:
        if decide_fn is None:
            resp = decide(state, questions, timeout=DEFAULT_TIMEOUT if timeout is None else max(0.1, float(timeout)))
        else:
            resp = decide_fn(state, questions)
    except Exception as exc:
        _diagnostic("jev.triage_error", error_type=type(exc).__name__)
        resp = None

    answers = resp.get("answers") if isinstance(resp, dict) else None
    fallback = {"actionable": True, "category": "fallback", "source": "fallback"}
    if directed_to_other and not explicit_reason:
        fallback = {"actionable": False, "category": "directed_to_other", "source": "rule"}
    if not isinstance(answers, dict):
        return fallback
    needs = answers.get("needs_owner_action")
    cat = answers.get("category")
    if not isinstance(needs, dict) or not isinstance(cat, dict):
        return fallback
    choice = cat.get("choice")
    conf = _probability(cat.get("confidence"))
    noul = _probability(needs.get("noul"))
    if choice not in VALID_CATEGORIES or conf is None or noul is None:
        return fallback

    unmentioned_group = is_group and not owner_mentioned
    drop = False
    if choice == "casual_ack" and not _blocks_casual_ack(text or ""):
        if unmentioned_group:
            drop = (conf >= 0.30 and noul < 0.25) or (conf >= 0.70 and noul < 0.35) or (conf >= 0.95 and noul < 0.45)
        else:
            drop = (conf >= 0.80 and noul < 0.25) or (conf >= 0.95 and noul < 0.45)
    elif choice == "already_bot_task":
        drop = (bot_handled is True and conf >= 0.70 and noul < 0.50) or (
            bot_handled is not True and unmentioned_group and conf >= 0.65 and noul < 0.45
        )
    elif choice == "directed_to_other":
        drop = unmentioned_group and ((conf >= 0.55 and noul < 0.45) or (conf >= 0.35 and noul < 0.20))
    elif choice == "maybe_relevant":
        if not unmentioned_group:
            choice = "actionable"
        elif not _blocks_casual_ack(text or "") and noul < 0.15:
            choice = "casual_ack"
            drop = True
    return {
        "actionable": not drop,
        "category": choice,
        "confidence": conf,
        "noul": noul,
        "source": "jev",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sender", default="")
    parser.add_argument("--chat", default="")
    parser.add_argument("--chat-type", default="group")
    parser.add_argument("--reasons", nargs="*", default=["重要联系人"])
    parser.add_argument("--text", required=True)
    parser.add_argument("--context", action="append", default=[])
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args(argv)
    result = triage_inbox_message(
        sender=args.sender,
        chat_name=args.chat,
        text=args.text,
        reasons=args.reasons,
        chat_type=args.chat_type,
        recent_context=args.context,
    )
    if args.json:
        print(json.dumps(result, ensure_ascii=False))
    else:
        print(f"actionable={result['actionable']} category={result['category']} source={result['source']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
