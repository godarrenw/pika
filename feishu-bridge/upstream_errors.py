"""Detect upstream Antigravity network, location, and 503 capacity errors."""

import json
import re

_UPSTREAM_NETWORK_ERROR = re.compile(
    r"There was a network issue connecting to the server(?:, please try again\.)?|"
    r"There was a network issue connecting to the server[.!]"
)
_UPSTREAM_CAPACITY_ERROR = re.compile(
    r"(?:Our servers are experiencing high traffic right now, please try again in a minute\."
    r"(?:\s*\(UNAVAILABLE \(code 503\):[^)]*\))?"
    r"|UNAVAILABLE \(code 503\):\s*No capacity available(?:\s+for model\s+\S+)?)"
)
_QUOTED_CAPACITY_BANNER = re.compile(rf"⚠\ufe0f?\s*(?:{_UPSTREAM_CAPACITY_ERROR.pattern})")
UPSTREAM_NETWORK_ERROR_TEXT = "There was a network issue connecting to the server, please try again."
_ANTIGRAVITY_NETWORK_BANNER = "⚠ " + UPSTREAM_NETWORK_ERROR_TEXT
_ANTIGRAVITY_LOCATION_BANNER = "⚠ FAILED_PRECONDITION (code 400): User location is not supported for the API use."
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
        "service_unavailable",
        "unavailable",
        "model_capacity_exhausted",
        "capacity_exhausted",
        "503",
        "econnreset",
        "econnrefused",
        "enetunreach",
        "ehostunreach",
        "eai_again",
    }
)


def _network_error_text(text):
    clean = " ".join(text.split())
    clean = re.sub(r"^⚠\ufe0f?\s*", "", clean, count=1)
    return bool(_UPSTREAM_NETWORK_ERROR.fullmatch(clean) or _UPSTREAM_CAPACITY_ERROR.fullmatch(clean))


def _structured_network_error(error):
    if isinstance(error, int) and not isinstance(error, bool):
        return error == 503
    if isinstance(error, str):
        clean = " ".join(error.split())
        code = re.sub(r"(?<=[a-z])(?=[A-Z])", "_", clean).replace("-", "_").lower()
        return (
            code in _NETWORK_ERROR_CODES or _network_error_text(clean) or bool(_UPSTREAM_CAPACITY_ERROR.search(clean))
        )
    if isinstance(error, dict):
        return any(
            _structured_network_error(error.get(key))
            for key in (
                "code",
                "kind",
                "type",
                "reason",
                "message",
                "error",
                "detail",
                "text",
                "http_status",
                "httpStatus",
                "statusCode",
            )
        )
    return False


def _network_request_text(text):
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


def literal_upstream_error(answer, user):
    banner = " ".join(answer.split())
    if banner == _ANTIGRAVITY_LOCATION_BANNER:
        kind = "location_400"
    elif banner == _ANTIGRAVITY_NETWORK_BANNER or (
        banner.startswith("⚠") and _UPSTREAM_CAPACITY_ERROR.fullmatch(re.sub(r"^⚠\ufe0f?\s*", "", banner, count=1))
    ):
        kind = "network_error"
    else:
        return ""
    if banner in _network_request_text(user):
        return ""
    return kind


def _quoted_upstream_banner(user_text, answer=""):
    if _ANTIGRAVITY_NETWORK_BANNER in user_text:
        return True
    clean = re.sub(r"^⚠\ufe0f?\s*", "", " ".join(answer.split()), count=1)
    return bool(_UPSTREAM_CAPACITY_ERROR.fullmatch(clean) and _QUOTED_CAPACITY_BANNER.search(user_text))


def _requested_network_message(text):
    prefix, separator, literal = text.partition("There was a network issue connecting to the server")
    if (
        separator
        and _network_error_text(separator + literal.rstrip("\"'`”」"))
        and (not prefix.strip() or _ECHO_LITERAL.fullmatch(prefix.strip()))
    ):
        return True
    return _network_error_text(text) or bool(_ECHO_REQUEST.search(text))
