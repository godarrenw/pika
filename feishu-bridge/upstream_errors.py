"""Detect upstream Antigravity/Orca turn failures and transient error banners."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
import re
from typing import Any


UPSTREAM_NETWORK_ERROR_TEXT = "There was a network issue connecting to the server, please try again."
UPSTREAM_LOCATION_ERROR_TEXT = "FAILED_PRECONDITION (code 400): User location is not supported for the API use."
UPSTREAM_PLAN_MODEL_ERROR_TEXT = (
    "failed to construct executor: plan model not specified; you must specify a valid model"
)
ANTIGRAVITY_NETWORK_BANNER = "⚠ " + UPSTREAM_NETWORK_ERROR_TEXT
ANTIGRAVITY_LOCATION_BANNER = "⚠ " + UPSTREAM_LOCATION_ERROR_TEXT
ANTIGRAVITY_PLAN_MODEL_BANNER = "⚠ " + UPSTREAM_PLAN_MODEL_ERROR_TEXT

_UPSTREAM_NETWORK_ERROR = re.compile(
    r"There was a network issue connecting to the server(?:, please try again\.)?|"
    r"There was a network issue connecting to the server[.!]"
)
_UPSTREAM_LOCATION_ERROR = re.compile(
    r"FAILED_PRECONDITION \(code 400\): User location is not supported(?: for the API use)?\.?"
)
_UPSTREAM_PLAN_MODEL_ERROR = re.compile(
    r"failed to construct executor:\s*plan model not specified(?:;\s*you must specify a valid model)?\.?"
)
_ECHO_REQUEST = re.compile(
    r"(?i)^(?:(?:please|can you|could you)\s+)*(?:repeat|echo|quote|recite|reproduce|copy)\b"
    r"[^:。？！?]{0,70}\b(?:network|error|sentence|line|verbatim|exactly)\b"
    r"|^(?:请|帮我|能否|能不能|把|将|\s)*(?:逐字|原样|原封不动|一字不差)?"
    r"(?:复述|重复|照抄|照读|念出)[^。？！?]{0,50}(?:报错|错误|句|这段|这行)"
    r"|^(?:请|帮我|\s)*(?:把|将)[^。？！?]{0,30}(?:报错|错误|那句|这句话)"
    r"[^。？！?]{0,15}(?:原样|逐字|原封不动)(?:回复|输出|复述|写出)"
)
_ECHO_LITERAL = re.compile(
    r"(?i)^(?:(?:please|can you|could you)\s+)*"
    r"(?:repeat|echo|quote|say|output|print|return|write|respond|reply|recite|reproduce|copy|display|type|show)"
    r"(?:\s+(?:with|exactly|verbatim|only|the following|this|the sentence|the line))*\s*[:：]?\s*[\"'`“「]?$"
    r"|^(?:请|帮我|\s)*(?:(?:逐字|原样|只|仅|原封不动)\s*)?"
    r"(?:复述|重复|照抄|输出|回复|念出|回一句|写出|打印)(?:下面|以下|这句|这一句)?\s*[:：]?\s*[\"'`“「]?$"
)
_NETWORK_ERROR_CODES = frozenset(
    {
        "network_error",
        "network_issue",
        "network_connection_error",
        "upstream_network_error",
        "transient_network_error",
        "econnreset",
        "econnrefused",
        "enetunreach",
        "ehostunreach",
        "eai_again",
    }
)
_CANCELLED_VERDICTS = frozenset({"cancellation", "cancelled", "canceled", "interruption", "interrupted"})
_FAILED_VERDICTS = frozenset({"failure", "failed"})
_STRUCTURED_ERROR_KEYS = ("code", "kind", "type", "reason", "message", "error", "detail", "text")


def visible_text_block(block: Any, *, legacy: bool = False) -> bool:
    """Return True if a message block carries visible text."""
    if not isinstance(block, dict):
        return False
    block_type, kind = block.get("type"), block.get("kind")
    return (
        (block_type == "text" or kind == "text" or legacy)
        and block_type in (None, "text")
        and kind in (None, "text")
        and block.get("visibility") in (None, "public", "visible")
        and block.get("hidden") is not True
    )


def visible_message_text(body: Mapping[str, Any]) -> str:
    """Extract concatenated visible text blocks from a message or item body."""
    if body.get("visibility") not in (None, "public", "visible") or body.get("hidden") is True:
        return ""
    return "".join(
        block["text"]
        for block in body.get("blocks", ())
        if visible_text_block(block, legacy=True) and isinstance(block.get("text"), str)
    ).strip()


def status_error_text(body: Mapping[str, Any]) -> str:
    """Extract visible error text from a status/error item body."""
    if body.get("visibility") not in (None, "public", "visible") or body.get("hidden") is True:
        return ""
    for key in ("text", "message"):
        val = body.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return visible_message_text(body)


def _strip_warning_prefix(text: str) -> str:
    return re.sub(r"^⚠\ufe0f?\s*", "", " ".join(text.split()), count=1)


def network_error_text(text: str) -> bool:
    """Return True if text matches the transient upstream network connection banner."""
    return bool(_UPSTREAM_NETWORK_ERROR.fullmatch(_strip_warning_prefix(text)))


def recoverable_error_kind(text: str) -> str:
    """Classify a single upstream banner string into a recoverable error kind, or ''."""
    if not text:
        return ""
    clean = _strip_warning_prefix(text)
    if _UPSTREAM_NETWORK_ERROR.fullmatch(clean):
        return "network_error"
    if _UPSTREAM_LOCATION_ERROR.fullmatch(clean):
        return "location_400"
    if _UPSTREAM_PLAN_MODEL_ERROR.fullmatch(clean):
        return "plan_model_not_specified"
    return ""


def structured_error_kind(error: Any) -> str:
    """Classify a structured turn/item error dict or string into a recoverable kind."""
    if isinstance(error, str):
        kind = recoverable_error_kind(error)
        if kind:
            return kind
        code = re.sub(r"(?<=[a-z])(?=[A-Z])", "_", error.strip()).replace("-", "_").lower()
        return "network_error" if code in _NETWORK_ERROR_CODES else ""
    if isinstance(error, dict):
        for key in _STRUCTURED_ERROR_KEYS:
            kind = structured_error_kind(error.get(key))
            if kind:
                return kind
    return ""


def structured_network_error(error: Any) -> bool:
    """Return True if a structured error object represents a recoverable upstream failure."""
    return bool(structured_error_kind(error))


def network_request_text(text: str) -> str:
    """Normalize a user message or wrapped Feishu intake payload for quote checking."""
    if text.startswith("飞书收件 "):
        for line in reversed(text.splitlines()):
            if line.startswith("{"):
                try:
                    payload = json.loads(line)
                except ValueError:
                    continue
                if isinstance(payload, dict) and "content" in payload:
                    additions = payload.get("supplements")
                    supplements = [
                        item.get("text", "")
                        for item in (additions if isinstance(additions, list) else [])
                        if isinstance(item, dict)
                    ]
                    text = "\n".join(str(part or "") for part in (payload["content"], *supplements))
                    break
    return " ".join(text.split())


def literal_upstream_error(answer: str, user: str) -> str:
    """Match an assistant warning banner while guarding against user-quoted prompts."""
    banner = " ".join(answer.split())
    match = re.match(r"^⚠\ufe0f?\s+(.+)$", banner)
    if not match:
        return ""
    core = match.group(1)
    normalized = "⚠ " + core
    if normalized == ANTIGRAVITY_NETWORK_BANNER:
        kind = "network_error"
    elif _UPSTREAM_LOCATION_ERROR.fullmatch(core):
        kind = "location_400"
    elif _UPSTREAM_PLAN_MODEL_ERROR.fullmatch(core):
        kind = "plan_model_not_specified"
    else:
        return ""
    user_req = " ".join(re.sub(r"⚠\ufe0f?\s*", "", network_request_text(user)).split())
    if kind == "plan_model_not_specified":
        needles: tuple[str, ...] = (core, "failed to construct executor: plan model not specified")
    elif kind == "location_400":
        needles = (core, "FAILED_PRECONDITION (code 400): User location is not supported")
    else:
        needles = (core,)
    return "" if any(needle in user_req for needle in needles) else kind


def requested_network_message(text: str) -> bool:
    """Return True if the user explicitly asked the model to repeat/quote the error text."""
    prefix, separator, literal = text.partition("There was a network issue connecting to the server")
    if (
        separator
        and network_error_text(separator + literal.rstrip("\"'`”」"))
        and (not prefix.strip() or _ECHO_LITERAL.fullmatch(prefix.strip()))
    ):
        return True
    return network_error_text(text) or bool(_ECHO_REQUEST.search(text))


def turn_bodies(items: Sequence[Any], turn_id: str, user_id: str | None = None) -> list[dict[str, Any]]:
    """Collect item bodies belonging to turn_id, including trailing unscoped status/error items."""
    if not turn_id:
        return []
    anchor_indices = [
        idx
        for idx, item in enumerate(items)
        if isinstance(item, dict)
        and not item.get("agentId")
        and (
            item.get("itemId") == turn_id
            or (bool(user_id) and item.get("itemId") == user_id)
            or (item.get("turnScope") or {}).get("turnItemId") == turn_id
        )
    ]
    unscoped_in_turn: set[int] = set()
    if anchor_indices:
        for idx in range(min(anchor_indices) + 1, len(items)):
            item = items[idx]
            if not isinstance(item, dict) or item.get("agentId"):
                continue
            scope_turn = (item.get("turnScope") or {}).get("turnItemId")
            body = item.get("body")
            body = body if isinstance(body, dict) else {}
            if (
                item.get("itemId") == turn_id
                or (bool(user_id) and item.get("itemId") == user_id)
                or scope_turn == turn_id
            ):
                continue
            if scope_turn or body.get("kind") in ("turn", "compact", "compaction"):
                break
            if body.get("kind") == "message" and body.get("role") == "user":
                break
            if body.get("kind") in ("status", "error", "turn-error") or body.get("failure") or body.get("error"):
                unscoped_in_turn.add(idx)

    bodies: list[dict[str, Any]] = []
    for idx, item in enumerate(items):
        if not isinstance(item, dict) or item.get("agentId"):
            continue
        scope_turn = (item.get("turnScope") or {}).get("turnItemId")
        if scope_turn == turn_id or idx in unscoped_in_turn:
            body = item.get("body")
            bodies.append(body if isinstance(body, dict) else {})
    return bodies


def _turn_verdict(turn: Mapping[str, Any], latest: Mapping[str, Any] | None = None) -> Any:
    outcome = turn.get("outcome") or (latest.get("outcome") if latest else None)
    return outcome.get("status", outcome.get("kind")) if isinstance(outcome, dict) else outcome


def is_cancelled_or_running(turn: Mapping[str, Any], verdict: Any) -> bool:
    """Return True if a turn is running or ended via cancellation/interruption."""
    state = turn.get("state")
    norm_state = state.strip().lower() if isinstance(state, str) else ""
    norm_verdict = verdict.strip().lower() if isinstance(verdict, str) else ""
    return norm_state == "running" or norm_state in _CANCELLED_VERDICTS or norm_verdict in _CANCELLED_VERDICTS


def upstream_failure_turn(history: Mapping[str, Any], *, terminal: bool = False) -> str:
    """Return latestTurn itemId if the turn ended with a recoverable upstream error."""
    if history.get("working") is not False and not (terminal and history.get("working") is not True):
        return ""
    latest = history.get("latestTurn") or {}
    turn_id = latest.get("itemId")
    if not isinstance(turn_id, str) or not turn_id:
        return ""
    turn = latest.get("turn") or {}
    outcome = turn.get("outcome") or latest.get("outcome")
    verdict = _turn_verdict(turn, latest)
    if is_cancelled_or_running(turn, verdict):
        return ""
    failed = verdict in _FAILED_VERDICTS or (not verdict and turn.get("state") in _FAILED_VERDICTS)
    items = history.get("items", ())
    user_id = turn.get("userItemId")
    bodies = turn_bodies(items, turn_id, user_id if isinstance(user_id, str) else None)
    error = turn.get("error") or latest.get("error")
    if verdict != "success":
        if structured_network_error(error) or structured_network_error(outcome):
            return turn_id
        if error:
            return ""
    user = next(
        (
            item.get("body") or {}
            for item in items
            if isinstance(item, dict) and user_id and item.get("itemId") == user_id
        ),
        {},
    )
    fallback_text = ""
    for body in reversed(bodies):
        fact = body.get("failure") or body.get("error")
        if isinstance(fact, dict) and fact.get("kind") == "providerRetrying":
            continue
        if body.get("kind") == "status" and body.get("tone") == "error":
            if verdict != "success" or not fallback_text:
                status_text = status_error_text(body)
                if recoverable_error_kind(status_text):
                    return turn_id
                if verdict != "success" and fact:
                    return turn_id if structured_network_error(fact) else ""
                if status_text:
                    return ""
                continue
        if verdict != "success" and (fact or body.get("kind") in ("error", "turn-error")):
            return turn_id if structured_network_error(fact or body) else ""
        if not fallback_text and body.get("kind") == "message" and body.get("role") == "assistant":
            fallback_text = visible_message_text(body)
            if fallback_text and not failed:
                break
    user_message = visible_message_text(user)
    literal = literal_upstream_error(fallback_text, user_message)
    if literal in ("location_400", "plan_model_not_specified"):
        return turn_id
    native_banner = verdict in (None, "", "success") and literal == "network_error"
    legacy_error = failed and network_error_text(fallback_text)
    if not (native_banner or legacy_error):
        return ""
    user_text = network_request_text(user_message)
    if ANTIGRAVITY_NETWORK_BANNER in user_text:
        return ""
    return turn_id if native_banner or not requested_network_message(user_text) else ""


def turn_error_kind(items: Sequence[Any], turn_item_id: str, turn: Mapping[str, Any]) -> str:
    """Classify a finished turn in Orca history for sentinel error recovery."""
    verdict = _turn_verdict(turn)
    if is_cancelled_or_running(turn, verdict):
        return ""
    user_id = turn.get("userItemId")
    user = next(
        (
            item["body"]
            for item in items
            if isinstance(item, dict)
            and user_id
            and item.get("itemId") == user_id
            and (item.get("body") or {}).get("role") == "user"
        ),
        None,
    )
    if user is None:
        return ""
    if verdict != "success" and turn.get("error"):
        return structured_error_kind(turn["error"])
    bodies = turn_bodies(items, turn_item_id, user_id if isinstance(user_id, str) else None)
    failed = verdict in _FAILED_VERDICTS or (not verdict and turn.get("state") in _FAILED_VERDICTS)
    saw_assistant_after = False
    for body in reversed(bodies):
        if body.get("kind") == "message" and body.get("role") == "assistant" and visible_message_text(body):
            saw_assistant_after = True
            if not failed:
                break
        fact = body.get("failure") or body.get("error")
        if isinstance(fact, dict) and fact.get("kind") == "providerRetrying":
            continue
        if body.get("kind") == "status" and body.get("tone") == "error":
            if verdict != "success" or not saw_assistant_after:
                status_text = status_error_text(body)
                kind = recoverable_error_kind(status_text)
                if kind:
                    return kind
                if verdict != "success" and fact:
                    return structured_error_kind(fact)
                if status_text:
                    return ""
                continue
        if verdict != "success" and (fact or body.get("kind") in ("error", "turn-error")):
            return structured_error_kind(fact or body)
    answer = "\n".join(
        filter(
            None,
            (
                visible_message_text(item["body"])
                for item in items
                if isinstance(item, dict)
                and not item.get("agentId")
                and (item.get("turnScope") or {}).get("turnItemId") == turn_item_id
                and (item.get("body") or {}).get("role") == "assistant"
            ),
        )
    )
    return literal_upstream_error(answer, visible_message_text(user))
