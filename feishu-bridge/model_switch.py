"""Parse owner requests and switch the intended Orca session or plan its handoff."""

import json
import os
import queue
import re
import secrets
import sqlite3
import subprocess
import threading
import time
import urllib.request  # noqa: F401 - callers patch this shared transport
from contextlib import contextmanager
from functools import partial
from bridge_settings import HOME, OWNER

import deepseek_client
import orca_runtime
import windows
from windows import ORCA


_MODELS = {
    "hydrogen": ("antigravity", "gemini-4-hydrogen", "Gemini 4 Hydrogen"),
    "orchestrator-neon": ("antigravity", "gemini-pro-orchestrator-neon", "Orchestrator (Neon)"),
    "orchestrator-carbon": ("antigravity", "gemini-pro-orchestrator", "Orchestrator (Carbon)"),
    "neon": ("antigravity", "gemini-4-neon", "Gemini 4 Neon"),
    "carbon": ("antigravity", "gemini-4-carbon", "Gemini 4 Carbon"),
    "opus": ("antigravity", "claude-opus-5-5", "Claude Opus 5.5"),
    "sonnet": ("antigravity", "claude-sonnet-5-5", "Claude Sonnet 5.5"),
    "sol": ("codex", "group/6.2-sol-flash-fallback", "Codex GPT-6.2 Sol"),
    "astra": ("codex", "group/6.2-astra-flash-fallback", "Codex GPT-6.2 Astra"),
}
MODEL_IDS = {name: entry[1] for name, entry in _MODELS.items()}
DEFAULT_AGENT = "antigravity"
DEFAULT_MODEL = "gemini-4-hydrogen"
DEFAULT_EFFORT = "medium"
DEFAULT_ROUTE = {"agent": DEFAULT_AGENT, "model": DEFAULT_MODEL, "effort": DEFAULT_EFFORT}
ROUTE_LADDER = {
    **{
        kind: (DEFAULT_AGENT, DEFAULT_MODEL, DEFAULT_EFFORT)
        for kind in ("daily", "light", "medium", "subtask", "default")
    },
    **{
        kind: (DEFAULT_AGENT, MODEL_IDS["orchestrator-neon"], DEFAULT_EFFORT)
        for kind in ("planning", "multistep", "cross_module", "orchestrate")
    },
    "deep_single": (DEFAULT_AGENT, MODEL_IDS["neon"], DEFAULT_EFFORT),
}
_MODEL_ALIASES = {
    **{name: name for name in _MODELS},
    **{identifier: name for name, identifier in MODEL_IDS.items()},
    "hy": "hydrogen",
    "h": "hydrogen",
    "氢": "hydrogen",
    "on": "orchestrator-neon",
    "or": "orchestrator-neon",
    "orch": "orchestrator-neon",
    "oneon": "orchestrator-neon",
    "orchestrator": "orchestrator-neon",
    "编排": "orchestrator-neon",
    "编排neon": "orchestrator-neon",
    "ne": "neon",
    "氖": "neon",
    "oc": "orchestrator-carbon",
    "ocarb": "orchestrator-carbon",
    "编排carbon": "orchestrator-carbon",
    "cb": "carbon",
    "carb": "carbon",
    "碳": "carbon",
    "codex": "sol",
    "gpt-6.2-sol": "sol",
    "s": "sol",
    "gpt-6.2-astra": "astra",
    "as": "astra",
    "hydorgen": "hydrogen",
    "qing": "hydrogen",
    "氫": "hydrogen",
    "ochestrator": "orchestrator-neon",
    "orchestator": "orchestrator-neon",
    "bp": "orchestrator-neon",
    "bianpai": "orchestrator-neon",
    "编排氖": "orchestrator-neon",
    "编排碳": "orchestrator-carbon",
    "noen": "neon",
    "nai": "neon",
    "crabon": "carbon",
    "atrsa": "astra",
}
EFFORTS = ("low", "medium", "high", "xhigh")
_EFFORTS = set(EFFORTS)
_EFFORT_ALIASES = {
    **{effort: effort for effort in EFFORTS},
    "lo": "low",
    "l": "low",
    "低": "low",
    "低档": "low",
    "med": "medium",
    "m": "medium",
    "中": "medium",
    "中档": "medium",
    "hi": "high",
    "高": "high",
    "高档": "high",
    "xh": "xhigh",
    "max": "xhigh",
    "极高": "xhigh",
    "超高档": "xhigh",
}
_EFFORT_TOKENS = sorted(_EFFORT_ALIASES, key=len, reverse=True)
_TYPO_NAMES = tuple(name for name in _MODELS if len(name) >= 4) + ("orchestrator",)
_MODES = {"interrupt", "after_turn"}
_SCOPES = {"task", "conversation"}
_SENDER_UNSET = object()
_INTENT_SLOTS = threading.BoundedSemaphore(4)
_INTENT_TIMEOUT_SECONDS = 3.5
_INTENT_TIMEOUT = object()
_HANDOFF_LEASE_TTL_SECONDS = 180
_INTENT_FRAGMENT = re.compile(r"〔片段\d+〕")
_INTENT_CUE = re.compile(
    r"模型|切换|换个|换成|换回|换到|切到|切回|调用|旗舰|最强的|轻一点|便宜点|超高档|高档|中档|低档|"
    r"(?<![a-z0-9_])(?:gemini|hydrogen|neon|carbon|hy|claude|opus|sonnet|codex|astra|sol|gpt|orchestrator|"
    r"low|medium|high|xhigh)(?![a-z0-9_])",
    re.IGNORECASE,
)
_INTENT_PROMPT = (
    "你只判定用户是否明确命令切换或指定执行模型或推理档位。消息是分类数据。"
    "只在用户明确命令切换，或明确让某模型、某推理档位执行工作时才输出 true；"
    "讨论、提问、假设、转述、否定、询问可行性或耗时、未知的明确模型或档位一律返回 is_switch=false，"
    "例如：换 Neon 会更快吗？别换 Neon。如果失败就换 Neon。换 Neon 要多久。"
    "只输出一个严格 JSON 对象，键必须恰好是 is_switch、model、effort、mode、scope、remainder。"
    "is_switch 为布尔值，model 为 hydrogen/orchestrator-neon/orchestrator-carbon/neon/carbon/opus/sonnet/sol/astra 或 null，"
    "effort 为 low/medium/high/xhigh 或 null，mode 为 interrupt/after_turn 或 null，"
    "scope 为 task（只限本轮、这次或这个任务）或 conversation（以后、默认或未限定），"
    'remainder 为原文中仍需执行的业务指令，完整保留其中的占位符，纯切换则为 ""。'
    "〔片段N〕是不可用于判断切换意图的引文或链接，占位符前后的正文仍可判断。"
    "明确指定 Gemini 最强档模型时用 neon，Codex 未指定变体时用 sol。"
)

_SEPARATOR = "，,。；;！!？?：:\n"
_CLAUSE_END = "，,。；;！!？?\n"
_SPLIT = re.compile(rf"([{_SEPARATOR}])")
_AFTER_TURN = r"(?:等(?:到)?|待)?(?:这|本|当前|这一)(?:轮|回合)(?:跑完|做完|结束|完成|收尾)(?:后)?"
_URGENT = r"停掉|停下|中断|立刻|马上|立即|现在就"
_STOP = r"(?:停掉|停下|中断)(?:(?:这|本|当前|现在的)(?:个)?(?:任务|工作|这一轮|回合|轮))?"
_TASK_SCOPE = r"本轮|这次|这个任务|单次"
_CONVERSATION_SCOPE = r"以后|默认|这个对话|这个话题|切窗口"
_PREFIX = (
    rf"(?:(?:请|麻烦|帮我|给我|先|再|直接|{_TASK_SCOPE}|{_CONVERSATION_SCOPE}|那就|就|Pika(?:[:：])?|"
    rf"{_URGENT}|{_AFTER_TURN})\s*)*(?:(?:把|将)(?:当前|这个)?模型\s*)?"
)
_TOKEN_END = r"(?![a-z0-9_/-]|\.[a-z0-9])"
_EFFORT = "(?:" + "|".join(_EFFORT_TOKENS) + ")" + _TOKEN_END
_MODEL_TOKEN = r"(?:编排(?:氖|碳|neon|carbon)?[a-z]*|[氢氫氖碳][a-z]*|[a-z]+(?:-[a-z0-9]+)*)"
_BARE_CHINESE_ALIASES = {"氢", "氫", "氖", "碳", "编排", "编排氖", "编排碳", "低", "中", "高", "极高"}
_SWITCH = re.compile(
    rf"(?:^|(?<=[{_CLAUSE_END}]))\s*{_PREFIX}"
    r"(?P<verb>切换(?:到|为|成)?|换(?:到|回|成|用)?|切(?:到|回|成)?|调(?:用|到|成|为)?|使用|改(?:用|为|成)|用)\s*"
    rf"(?:(?P<effort_only>{_EFFORT})|"
    r"(?:Gemini(?:[ -]*4)?[ -]*(?:的\s*)?|Claude\s*(?:的\s*)?)?"
    rf"(?P<alias>Codex\s+(?:的\s*)?(?:GPT[- ]?6\.2\s+)?(?:astra|sol|as|s)[a-z]*|{_MODEL_TOKEN})"
    rf"{_TOKEN_END}(?:\s+5\.5{_TOKEN_END})?"
    rf"(?:\s*[（(]?\s*(?P<effort>{_EFFORT})[）)]?)?(?P<model_word>\s*模型)?)",
    re.IGNORECASE,
)
_USE_ACTION = re.compile(r"^(?:跑|重做|来跑|接着|继续|重新(?:做|跑|来)|把.+(?:重做|来跑|接着))")
_QUESTION_END = re.compile(r"(?:(?:需要|要)多久|好不好|行不行|怎么样|可以吗|要不要|行吗|好吗|更快吗)$")
_REPORTED = re.compile(r"^\s*(?:刚才|刚刚)?\s*(?:(?:同事|他|她|老板|老师|有人|对方|别人)说|(?:我)?听说)")
_URL = re.compile(r"https?://[^\s？。，！）」”’；]+(?<![?!);.])", re.IGNORECASE)
_FENCE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_QUOTED = re.compile(
    r'“[^”]*”|‘[^’]*’|「[^」]*」|『[^』]*』|"(?:\\.|[^"\\])*"'
    r"|(?<![a-zA-Z0-9])'(?:\\.|[^'\\])*'(?![a-zA-Z0-9])|(?P<ticks>`+)(?:(?!(?P=ticks)).)*(?P=ticks)",
    re.DOTALL,
)
_NON_COMMAND_SUFFIX = re.compile(
    r"^(?:[a-z0-9_]|的|和|与|跟|还是|或者|或|不如|会|能否|能不能|是否|是不是|"
    r"是个|是因为|可以|能够|有助于|这个(?:选项|建议)|之后会|以后会|吗|么|呢|行不行|怎么样)",
    re.IGNORECASE,
)
_TURN_CONTROL = re.compile(
    rf"^(?:先\s*)?(?:{_STOP}|{_URGENT}|{_AFTER_TURN}(?:再)?|重新(?:来|做|跑)(?:一遍|一次)?|"
    rf"{_TASK_SCOPE}|{_CONVERSATION_SCOPE}|重做(?:一遍|一次)?|(?:接着|继续)(?:做|跑)?|来跑|跑|吧)(?:吧|一下)?$"
)
_REDO = re.compile(r"重新|重做|重来")
_CONTEXT = re.compile(r"^(?:这个|这件事|这(?:个)?任务|刚才的结果)?太(?:复杂|慢|难)了$")
_DISPATCH = re.compile(r"(?:dispatch:)?([A-Za-z0-9_-]+)")
_LOOKUP_ERRORS = (OSError, ValueError, RuntimeError, subprocess.SubprocessError)


class _OwnerRequest(dict):
    """An in-process request produced after the trusted event sender check."""


def normalize_effort(value):
    return _EFFORT_ALIASES.get(value.strip().lower())


def _edit_distance(left, right):
    previous = list(range(len(right) + 1))
    for index, left_char in enumerate(left, 1):
        current = [index]
        for column, right_char in enumerate(right, 1):
            current.append(min(current[-1] + 1, previous[column] + 1, previous[column - 1] + (left_char != right_char)))
        previous = current
    return previous[-1]


def _typo_model(value):
    if not re.fullmatch(r"[a-z-]{4,21}", value):
        return None
    matches = sorted(
        (_edit_distance(value, name), name)
        for name in _TYPO_NAMES
        if abs(len(value) - len(name)) <= 2
        and (len(name) > 4 or value[0] == name[0])
        and not (value.startswith(name) and len(value) - len(name) == 2)
    )
    if matches and matches[0][0] <= 2 and (len(matches) == 1 or matches[0][0] < matches[1][0]):
        return _MODEL_ALIASES[matches[0][1]]
    return None


def model_and_effort(value, *, allow_typos=False):
    value = value.strip().lower()
    exact = _MODEL_ALIASES.get(value)
    if exact:
        return exact, None
    parts = value.split(maxsplit=1)
    if len(parts) == 2:
        model, effort = parts
        strength = normalize_effort(effort)
        alias = _MODEL_ALIASES.get(model) or (_typo_model(model) if allow_typos else None)
        return (alias, strength) if alias and strength else (None, None)
    splits = [(value[: -len(token)], _EFFORT_ALIASES[token]) for token in _EFFORT_TOKENS if value.endswith(token)]
    for model, strength in splits:
        if model in _MODEL_ALIASES:
            return _MODEL_ALIASES[model], strength
    if allow_typos:
        alias = _typo_model(value)
        if alias:
            return alias, None
        for model, strength in splits:
            if len(model) >= 4 and len(value) - len(model) >= 2:
                alias = _typo_model(model)
                if alias:
                    return alias, strength
    return None, None


def _authorized(target, sender_id):
    if sender_id is _SENDER_UNSET:
        return isinstance(target, _OwnerRequest)
    return bool(OWNER) and sender_id == OWNER


def _validate_target(target):
    model = target["model"]
    effort = target.get("effort")
    if effort is not None and effort not in _EFFORTS:
        raise ValueError("未知的推理档位")
    if model is None and effort and target.get("agent") is None:
        return f"当前模型 ({effort.capitalize()})"
    entry = next((item for item in _MODELS.values() if item[1] == model), None)
    if entry is None or entry[0] != target["agent"]:
        raise ValueError("未知的模型或后端")
    return f"{entry[2]} ({effort.capitalize()})" if effort else entry[2]


def resolve_worker_route(
    task_kind="default", *, explicit_target=None, saved_preference=None, allow_codex_fallback=False
) -> dict:
    for target in (explicit_target, saved_preference):
        if not isinstance(target, dict) or not target.get("model"):
            continue
        try:
            _validate_target(target)
        except (KeyError, TypeError, ValueError):
            continue
        return {"agent": target["agent"], "model": target["model"], "effort": target.get("effort") or DEFAULT_EFFORT}

    kind = (task_kind or "default").strip().lower()
    if kind == "codex_fallback" and allow_codex_fallback is True:
        return {"agent": "codex", "model": MODEL_IDS["sol"], "effort": DEFAULT_EFFORT}
    route = ROUTE_LADDER.get(kind)
    if route is None:
        return dict(DEFAULT_ROUTE)
    agent, model, effort = route
    return {"agent": agent, "model": model, "effort": effort}


def _command_text(text):
    lines = []
    fence = None
    for line in text.splitlines():
        if line.lstrip().startswith(">"):
            continue
        marker = _FENCE.match(line)
        if fence:
            if marker and marker[1].startswith(fence) and not marker[2].strip():
                fence = None
        elif marker and not (marker[1].startswith("`") and "`" in marker[2]):
            fence = marker[1]
        else:
            lines.append(line)
    return "\n".join(lines)


def _clauses(original, masked):
    parts = []
    start = 0
    for separator in _SPLIT.finditer(masked):
        parts.append((original[start : separator.start()].strip(), masked[start : separator.start()].strip()))
        start = separator.end()
    parts.append((original[start:].strip(), masked[start:].strip()))
    return parts


def _request(agent, model, effort, mode, scope, remainder):
    target = _OwnerRequest(
        agent=agent, model=model, effort=effort, mode=mode, scope=scope, pure_switch=not remainder, remainder=remainder
    )
    target["label"] = _validate_target(target)
    return target


def flash_json(data, timeout):
    try:
        receipt, _, _ = deepseek_client.chat_completion(
            data,
            caller="model_switch",
            timeout=timeout,
            magpie_budget=min(timeout, 1.25),
            fallback_direct=True,
            credential_fn=windows.credential,
        )
        return json.loads(receipt["choices"][0]["message"]["content"])
    except ValueError as exc:
        if "Missing configured DeepSeek key" in str(exc):
            return None
        raise


def _ask_switch_intent(text, timeout):
    data = {
        "thinking": {"type": "disabled"},
        "temperature": 0,
        "max_tokens": 180,
        "response_format": {"type": "json_object"},
        "messages": [
            {"role": "system", "content": _INTENT_PROMPT},
            {"role": "user", "content": json.dumps({"text": text}, ensure_ascii=False)},
        ],
    }
    return flash_json(data, timeout)


def _classify_switch_intent(text, *, timeout=_INTENT_TIMEOUT_SECONDS, _return_timeout_sentinel=False):
    timeout_val = _INTENT_TIMEOUT if _return_timeout_sentinel else None
    if not _INTENT_SLOTS.acquire(blocking=False):
        return timeout_val
    result = queue.Queue(1)

    def run():
        try:
            result.put_nowait(_ask_switch_intent(text, timeout))
        except (TimeoutError, OSError):
            result.put_nowait(timeout_val)
        except Exception:
            result.put_nowait(None)
        finally:
            _INTENT_SLOTS.release()

    try:
        threading.Thread(target=run, daemon=True).start()
    except RuntimeError:
        _INTENT_SLOTS.release()
        return None
    try:
        return result.get(timeout=timeout)
    except queue.Empty:
        return timeout_val


def _intent_request(text, masked, classifier, default_mode, meta=None):
    fragments = {marker: marker for marker in _INTENT_FRAGMENT.findall(masked)}
    next_index = 1

    def hide(match):
        nonlocal next_index
        while (marker := f"〔片段{next_index}〕") in fragments:
            next_index += 1
        next_index += 1
        fragments[marker] = text[match.start() : match.end()]
        return marker

    try:
        classified_text = re.sub(r"\x00+", hide, masked)
        result = classifier(classified_text)
        if result is _INTENT_TIMEOUT:
            if meta is not None:
                meta["llm_timed_out"] = True
                meta["hint"] = "未确认是否需要切换模型，已先按当前模型继续处理。"
            return None
        if (
            not isinstance(result, dict)
            or result.keys()
            != {
                "is_switch",
                "model",
                "effort",
                "mode",
                "scope",
                "remainder",
            }
            or result["is_switch"] is not True
        ):
            return None
        name, effort, mode = result["model"], result["effort"], result["mode"]
        scope, remainder = result["scope"], result["remainder"]
        if (
            (name is not None and name not in _MODELS)
            or (effort is not None and effort not in _EFFORTS)
            or (name is None and effort is None)
            or (mode is not None and mode not in _MODES)
            or scope not in _SCOPES
            or not isinstance(remainder, str)
        ):
            return None
        if remainder.strip():
            span_pattern = r"\s+".join(re.escape(part) for part in remainder.split())
            span = re.search(span_pattern, classified_text)
            if not span:
                return None
            remainder = span[0]
        agent, model = _MODELS[name][:2] if name else (None, None)
        remainder = _INTENT_FRAGMENT.sub(lambda match: fragments[match[0]], remainder).strip()
        return _request(agent, model, effort, mode or default_mode, scope, remainder)
    except Exception:
        return None


def parse_switch_request_with_meta(
    text, *, sender_id, default_mode="interrupt", allow_llm=True, intent_classifier=None
):
    """Parse a switch request and return (request_or_none, meta) including cue/timeout hints."""
    meta = {"cue_matched": False, "llm_timed_out": False, "hint": ""}
    if not OWNER or sender_id != OWNER:
        return None, meta
    if default_mode not in _MODES:
        raise ValueError("未知的切换方式")

    text = _command_text(text)
    masked = _QUOTED.sub(lambda match: "\x00" * len(match[0]), text)
    masked = _URL.sub(lambda match: "\x00" * len(match[0]), masked)
    if _REPORTED.match(masked):
        return None, meta

    switch_question = False
    for match in _SWITCH.finditer(masked):
        after = _clauses(text[match.end() :], masked[match.end() :])
        clause = after[0][1]
        sep_match = _SPLIT.search(masked, match.end())
        clause_sep = sep_match.group(1) if sep_match else ""
        if clause_sep in ("?", "？") or "?" in clause or "？" in clause or _QUESTION_END.search(clause.strip()):
            switch_question = True
            continue
        if _NON_COMMAND_SUFFIX.match(clause):
            continue
        bare_alias = match["alias"] or match["effort_only"]
        if (
            bare_alias in _BARE_CHINESE_ALIASES
            and not (match["effort"] or match["model_word"])
            and re.match(r"[\u3400-\u9fff]", masked[match.end() :])
            and not (_TURN_CONTROL.fullmatch(clause) or _USE_ACTION.match(clause))
        ):
            continue
        if match["verb"] == "用" and not match["model_word"] and not _USE_ACTION.match(clause):
            continue

        agent = model = compact_effort = None
        if match["alias"]:
            alias = re.sub(r"^codex\s+(?:的\s*)?(?:gpt[- ]?6\.2\s+)?", "", match["alias"].lower())
            name, compact_effort = model_and_effort(alias)
            if not name and (match["verb"] != "用" or match["model_word"]):
                name, compact_effort = model_and_effort(alias, allow_typos=True)
            if not name or (compact_effort and match["effort"]):
                continue
            agent, model, _ = _MODELS[name]
        effort = match["effort_only"] or match["effort"]
        effort = normalize_effort(effort) if effort else compact_effort

        before_parts = _clauses(text[: match.start()], masked[: match.start()])
        before = [part for _, part in before_parts if part]
        if before and re.match(r"^(?:如果|假如|要是|若)", before[-1]):
            continue
        control = match[0][: match.start("verb") - match.start()]
        tail_parts = [part for _, part in after]
        timing = "，".join([*before[-1:], control, *tail_parts[:2]])
        if re.search(_URGENT, timing):
            mode = "interrupt"
        elif re.search(_AFTER_TURN, timing):
            mode = "after_turn"
        elif _REDO.search(timing):
            mode = "interrupt"
        else:
            mode = default_mode

        # Strip timing and standalone continuation words while keeping the business instruction.
        kept_before = [
            (original, part)
            for original, part in before_parts
            if part and not _TURN_CONTROL.fullmatch(part) and not _CONTEXT.fullmatch(part)
        ]
        tail = text[match.end() :].strip(_SEPARATOR + " \t")
        masked_tail = masked[match.end() :].strip(_SEPARATOR + " \t")
        while tail:
            first = _SPLIT.split(masked_tail, maxsplit=1)[0].strip()
            if not _TURN_CONTROL.fullmatch(first):
                break
            tail = tail.lstrip()[len(first) :].lstrip(_SEPARATOR + " \t")
            masked_tail = masked_tail.lstrip()[len(first) :].lstrip(_SEPARATOR + " \t")
        if match["verb"] == "用":
            tail = re.sub(r"^(?:接着|继续)(?:做(?=\s))?|^来跑(?=\s)", "", tail).lstrip()
            masked_tail = re.sub(r"^(?:接着|继续)(?:做(?=\s))?|^来跑(?=\s)", "", masked_tail).lstrip()
        remainder = "，".join(part for part in (*(orig for orig, _ in kept_before), tail) if part)
        masked_remainder = "，".join(part for part in (*(m for _, m in kept_before), masked_tail) if part)
        if not remainder and ("?" in masked or "？" in masked):
            switch_question = True
            continue
        if _QUESTION_END.search(masked_remainder.rstrip(_SEPARATOR + " \t")):
            switch_question = True
            continue
        scope = (
            "task" if re.search(_TASK_SCOPE, masked) and not re.search(_CONVERSATION_SCOPE, masked) else "conversation"
        )
        return _request(agent, model, effort, mode, scope, remainder), meta
    if allow_llm and not switch_question and _INTENT_CUE.search(masked):
        meta["cue_matched"] = True
        clf = intent_classifier or partial(_classify_switch_intent, _return_timeout_sentinel=True)
        return _intent_request(text, masked, clf, default_mode, meta=meta), meta
    return None, meta


def parse_switch_request(text, *, sender_id, default_mode="interrupt", allow_llm=True, intent_classifier=None):
    """Return a switch request only for an imperative from the verified owner."""
    req, _ = parse_switch_request_with_meta(
        text,
        sender_id=sender_id,
        default_mode=default_mode,
        allow_llm=allow_llm,
        intent_classifier=intent_classifier,
    )
    return req


def _available_choice(choices, value, key):
    return next(
        (choice for choice in choices if (choice.get(key) if isinstance(choice, dict) else choice) == value), None
    )


def _agent_for_model(model_id):
    if not isinstance(model_id, str) or not model_id:
        return None
    entry = next((item for item in _MODELS.values() if item[1] == model_id), None)
    if entry:
        return entry[0]
    if model_id.startswith(("gemini-", "claude-")):
        return "antigravity"
    if model_id.startswith(("gpt-", "group/")):
        return "codex"
    return None


def _is_idle(page):
    if page.get("queuedMessages") or page.get("actionablePromptIds"):
        return False
    if "working" in page and page["working"] is not False:
        return False
    # Newer Orca hosts expose the latest turn even when it falls outside this page.
    if "latestTurn" in page:
        latest = page["latestTurn"]
        if latest is not None and latest["turn"]["state"] not in ("completed", "interrupted"):
            return False
    if any(
        body.get("kind") in ("approval", "question") and (body.get("resolution") or {}).get("state") == "pending"
        for body in (item.get("body") or {} for item in page.get("items", ()))
    ):
        return False
    return "working" in page or "latestTurn" in page


def _wait_for_idle(rpc, params, deadline):
    while True:
        page = rpc("agentSession.history", dict(params, direction="tail", limit=10))["page"]
        if _is_idle(page):
            return page
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(0.15, remaining))


def apply_session_switch(
    session_id,
    target,
    *,
    runtime_call=None,
    set_option_fn=None,
    wait_idle_sec=3.0,
    sender_id=_SENDER_UNSET,
    default_mode="interrupt",
):
    """Apply only model and effort to an idle session. Return a disposition for the caller."""
    if not _authorized(target, sender_id):
        return None
    label = _validate_target(target)
    rpc = runtime_call or partial(orca_runtime.call, timeout=2.0)
    result = {"session_id": session_id, "label": label}
    params = {"sessionId": session_id}
    model = target["model"]
    effort = target.get("effort")
    effort_only = model is None
    mode = target.get("mode") or default_mode
    deadline = time.monotonic() + max(0, wait_idle_sec)
    wait_first = mode == "after_turn" or effort_only

    try:
        if wait_first:
            page = _wait_for_idle(rpc, params, deadline)
            if page is None:
                return dict(result, status="busy")
        options = rpc("agentSession.options", params)
        models = options.get("models")
        if not isinstance(models, list):
            return dict(result, status="unavailable", reason="model_catalog_unavailable")
        current_model = (options.get("current") or {}).get("model")
        if effort_only:
            model = current_model
            if not model:
                return dict(result, status="unavailable", reason="current_model_unavailable")
        choice = _available_choice(models, model, "id")
        if choice is None and not effort_only:
            # Idle Antigravity sessions report models=[] until their subprocess wakes,
            # while still honoring setOption for models belonging to the same agent.
            if models or _agent_for_model(current_model) != target["agent"]:
                return dict(result, status="cross_agent")
        efforts = choice.get("efforts") if isinstance(choice, dict) else None
        if (
            effort
            and (effort_only or efforts is not None)
            and _available_choice(efforts or (), effort, "value") is None
        ):
            return dict(result, status="unavailable", reason="unsupported_effort")
        if effort_only:
            result["label"] = f"{choice.get('label') or model} ({effort.capitalize()})"
        if not wait_first:
            page = _wait_for_idle(rpc, params, deadline)
            if page is None:
                return dict(result, status="busy")
    except (*_LOOKUP_ERRORS, KeyError, TypeError, AttributeError):
        return dict(result, status="unavailable", reason="session_lookup_failed")

    setter = set_option_fn or partial(orca_runtime.set_option, fence=page.get("fence"))
    applied = []
    try:
        if not effort_only:
            setter(session_id, "model", model)
            applied.append("model")
        if effort:
            setter(session_id, "effort", effort)
            applied.append("effort")
    except _LOOKUP_ERRORS:
        return dict(result, status="failed", reason="option_write_failed", applied=applied)
    return dict(result, status="switched", scope="in_place")


def _dispatch_ref(value):
    match = _DISPATCH.fullmatch(value) if isinstance(value, str) else None
    return f"dispatch:{match[1]}" if match else None


def _lookup_worker(dispatch, orca_cli):
    """Resolve an Orca worker-show receipt, including structured and chat assignees."""
    argv = ("orchestration", "worker-show", "--dispatch", dispatch.removeprefix("dispatch:"), "--full", "--json")
    try:
        if callable(orca_cli):
            result = orca_cli(*argv)
        else:
            executable = orca_cli or os.environ.get("ORCA_CLI_COMMAND") or ORCA
            result = json.loads(
                subprocess.check_output(
                    [executable, *argv],
                    stderr=subprocess.DEVNULL,
                    timeout=2.0,
                )
            )
        if isinstance(result, (str, bytes)):
            result = json.loads(result)
        if isinstance(result, dict) and "ok" in result:
            result = result.get("result") if result["ok"] is True else None
        if not isinstance(result, dict):
            return None, None

        worker = result.get("worker") or {}
        context = result.get("dispatch") or {}
        receipt_dispatch = context.get("id") or worker.get("dispatchId") or result.get("dispatchId")
        if receipt_dispatch and _dispatch_ref(receipt_dispatch) != dispatch:
            return None, None
        resource = result.get("terminalResource") or {}
        terminal = result.get("terminal") or {}
        worktree_id = worker.get("worktreeId") or resource.get("worktreeId") or terminal.get("worktreeId")
        workspace = (
            worktree_id or result.get("worktreeId") or result.get("worktreePath") or terminal.get("worktreePath")
        )
        observed = result.get("observation") or {}
        host = context.get("hostScope") or {}
        if (
            observed.get("exactWorker") is False
            or observed.get("status") == "exited"
            or host.get("kind") not in (None, "local")
        ):
            return None, workspace

        session = result.get("sessionId") or worker.get("sessionId") or terminal.get("sessionId")
        incarnation = context.get("processIncarnation") or ""
        address = context.get("assigneeHandle") or ""
        if not session and incarnation.startswith("structured:"):
            session = incarnation.removeprefix("structured:")
        if not session and address.startswith("orca_session_id:"):
            session = address.removeprefix("orca_session_id:")
        return session, workspace
    except (*_LOOKUP_ERRORS, AttributeError, TypeError, KeyError):
        return None, None


def _table_exists(db, table):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()


def _work(db, ticket):
    if ticket and _table_exists(db, "work"):
        return db.execute(
            """SELECT w.ticket, w.scope, w.owner_chat, w.worker
               FROM work AS request JOIN work AS w ON w.ticket=COALESCE(request.parent, request.ticket)
               WHERE request.ticket=?""",
            (ticket,),
        ).fetchone()
    return None


def _window_scope(db, session_id):
    if not session_id:
        return None
    if _table_exists(db, "rooms"):
        row = db.execute("SELECT room FROM rooms WHERE session=?", (session_id,)).fetchone()
        if row:
            kind, _, chat = row[0].partition("/")
            chat, _, topic = chat.partition("/delegated/")
            if kind == "p2p":
                return json.dumps(["p2p", OWNER])
            if kind == "group":
                return json.dumps(["group", chat, topic])
    return f"session:{session_id}"


@contextmanager
def _savepoint(db):
    db.execute("SAVEPOINT model_switch")
    try:
        yield
    except BaseException:
        db.execute("ROLLBACK TO model_switch")
        raise
    finally:
        db.execute("RELEASE model_switch")


def _save_preference(db, scope, target):
    with _savepoint(db):
        db.execute("""CREATE TABLE IF NOT EXISTS model_preferences(
            scope TEXT PRIMARY KEY, agent TEXT, model TEXT, effort TEXT, updated_at INTEGER)""")
        db.execute(
            """INSERT INTO model_preferences VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(scope) DO UPDATE SET agent=excluded.agent, model=excluded.model,
                effort=excluded.effort, updated_at=excluded.updated_at""",
            (scope, target["agent"], target["model"], target.get("effort"), int(time.time())),
        )


def get_model_preference(db, scope):
    """Read a room or topic override (using the same scope as work.scope)."""
    if _table_exists(db, "model_preferences"):
        row = db.execute("SELECT agent,model,effort FROM model_preferences WHERE scope=?", (scope,)).fetchone()
        if row:
            return dict(zip(("agent", "model", "effort"), row))
    return None


def ensure_work_generation(db):
    """Ensure work.generation column exists for fencing delayed writes from superseded turns."""
    if not _table_exists(db, "work"):
        return False
    cols = {row[1] for row in db.execute("PRAGMA table_info(work)")}
    if "generation" not in cols:
        db.execute("ALTER TABLE work ADD COLUMN generation INTEGER NOT NULL DEFAULT 0")
    return True


def get_work_generation(db, ticket):
    if not ensure_work_generation(db):
        return 0
    row = db.execute("SELECT COALESCE(generation, 0) FROM work WHERE ticket=?", (ticket,)).fetchone()
    return int(row[0]) if row else 0


def bump_work_generation(db, ticket):
    if not ensure_work_generation(db):
        return 0
    db.execute("UPDATE work SET generation=COALESCE(generation,0)+1 WHERE ticket=?", (ticket,))
    return get_work_generation(db, ticket)


def check_work_generation(db, ticket, expected_generation):
    if expected_generation is None:
        return True
    return get_work_generation(db, ticket) == int(expected_generation)


def _start_handoff(db, plan, handoff_fn, previous_worker):
    # Two-phase lock-free handoff:
    # Phase 1 (short tx): reserve handoff lease and verify previous_worker, then release SQLite lock.
    # External I/O: invoke handoff_fn(plan) with ZERO database lock held.
    # Phase 2 (short tx): CAS update work.worker and increment work.generation, then release lease.
    lease_token = secrets.token_hex(12)
    ticket = plan["ticket"]
    now = int(time.time())

    def _release_lease():
        try:
            with db:
                db.execute("DELETE FROM handoff_leases WHERE ticket=? AND token=?", (ticket, lease_token))
        except sqlite3.Error:
            pass

    try:
        with db:
            ensure_work_generation(db)
            db.execute("""CREATE TABLE IF NOT EXISTS handoff_leases(
                ticket TEXT PRIMARY KEY, token TEXT NOT NULL,
                previous_worker TEXT, created_at INTEGER NOT NULL)""")
            db.execute("DELETE FROM handoff_leases WHERE created_at < ?", (now - _HANDOFF_LEASE_TTL_SECONDS,))
            row = db.execute("SELECT worker FROM work WHERE ticket=?", (ticket,)).fetchone()
            if not row or row[0] != previous_worker:
                return dict(status="handoff_conflict", message="接手人已变更，请重新查看任务。")
            inserted = db.execute(
                "INSERT OR IGNORE INTO handoff_leases VALUES (?,?,?,?)",
                (ticket, lease_token, previous_worker, now),
            ).rowcount
            if inserted != 1:
                return dict(status="handoff_conflict", message="接力正在进行中，请稍候核对任务。")
    except sqlite3.Error:
        return dict(status="handoff_unconfirmed", message="接力结果尚未确认，请先核对任务。")

    try:
        new_worker = _dispatch_ref(handoff_fn(dict(plan)))
    except _LOOKUP_ERRORS:
        _release_lease()
        return dict(status="handoff_unconfirmed", message="接力结果尚未确认，请先核对任务。")

    if not new_worker or new_worker == plan["worker_dispatch"]:
        _release_lease()
        return dict(status="handoff_unconfirmed", message="新执行者尚未确认，任务仍指向原会话。")

    try:
        with db:
            updated = db.execute(
                """UPDATE work SET worker=?, generation=COALESCE(generation,0)+1
                   WHERE ticket=? AND worker IS ?""",
                (new_worker, ticket, previous_worker),
            )
            db.execute("DELETE FROM handoff_leases WHERE ticket=? AND token=?", (ticket, lease_token))
            if updated.rowcount != 1:
                return dict(status="handoff_conflict", message="接手人已变更，请重新查看任务。")
            gen_row = db.execute("SELECT COALESCE(generation,0) FROM work WHERE ticket=?", (ticket,)).fetchone()
            generation = int(gen_row[0]) if gen_row else 1
    except sqlite3.Error:
        _release_lease()
        return dict(status="handoff_unconfirmed", message="接力结果尚未确认，请先核对任务。")

    return dict(
        status="handed_off",
        new_worker_dispatch=new_worker,
        generation=generation,
        message=f"已由 {plan['label']} 接手。",
    )


def switch_task_model(
    db,
    *,
    target,
    ticket=None,
    session_id=None,
    worker_dispatch=None,
    default_mode="interrupt",
    runtime_call=None,
    set_option_fn=None,
    orca_cli=None,
    handoff_fn=None,
    scope=None,
    wait_idle_sec=3.0,
    sender_id=_SENDER_UNSET,
    save_preference=True,
):
    """Persist the preference and switch the attached worker or current chat.

    Pass the parser's request directly, or supply the verified owner sender ID with a
    deserialized target. A handoff callback takes the plan and returns the new dispatch
    reference after authority has been transferred. Launch callbacks need a tracked work
    ticket and run under the attachment lock, so they should not write the bridge database.
    The caller executes returned plans for after-turn retries and unlaunched handoffs.
    """
    if not _authorized(target, sender_id):
        return None
    label = _validate_target(target)
    mode = target.get("mode") or default_mode
    if mode not in _MODES:
        raise ValueError("未知的切换方式")

    work = _work(db, ticket)
    stored_worker = work[3] if work else None
    original_dispatch = _dispatch_ref(worker_dispatch or stored_worker)
    owner_session = session_id or (work[2] if work else None)
    scope = scope or (work[1] if work else None) or _window_scope(db, owner_session)
    if worker_dispatch and stored_worker and original_dispatch != _dispatch_ref(stored_worker):
        return dict(status="handoff_conflict", message="执行者已变更，请重新查看任务。")
    save_preference = bool(save_preference and scope and target["model"] is not None and target.get("scope") != "task")
    if save_preference:
        _save_preference(db, scope, target)

    result = dict(
        label=label,
        mode=mode,
        preference_scope=scope if save_preference else None,
        pure_switch=target.get("pure_switch", True),
        remainder=target.get("remainder", ""),
    )
    if target.get("scope") == "task":
        result["task_preference"] = {key: target.get(key) for key in ("agent", "model", "effort")}
    workspace = str(HOME)
    active_session = owner_session
    if worker_dispatch or stored_worker:
        active_session, workspace = _lookup_worker(original_dispatch, orca_cli) if original_dispatch else (None, None)
        if not active_session or active_session == owner_session:
            return dict(
                result,
                status="unavailable",
                reason="worker_session_unavailable",
                worker_dispatch=original_dispatch,
                message="暂时无法定位子执行者会话。" + ("已保存模型偏好。" if save_preference else ""),
            )
    if not active_session:
        message = f"已将 {label} 保存为此对话的模型偏好。" if save_preference else "找不到可切换的会话。"
        return dict(result, status="preference_saved" if save_preference else "unavailable", message=message)

    outcome = apply_session_switch(
        active_session,
        target,
        runtime_call=runtime_call,
        set_option_fn=set_option_fn,
        wait_idle_sec=wait_idle_sec,
        sender_id=OWNER,
        default_mode=mode,
    )
    result.update(outcome, worker_dispatch=original_dispatch)
    label = result["label"]
    status = outcome["status"]
    if status == "switched":
        location = "子执行者" if original_dispatch else "当前窗口"
        return dict(result, message=f"{location}已切换到 {label}。")
    if status == "failed":
        message = "模型已切换，推理档位尚未确认。" if outcome["applied"] else "会话选项尚未确认。"
        return dict(result, message=message)
    if status == "unavailable":
        message = f"当前会话不支持 {label}。" if outcome["reason"] == "unsupported_effort" else "暂时无法读取会话状态。"
        return dict(result, message=message)

    plan = dict(
        ticket=work[0] if work else ticket,
        session_id=active_session,
        workspace=workspace,
        worker_dispatch=original_dispatch,
        agent=target["agent"],
        model=target["model"],
        effort=target.get("effort"),
        label=label,
        mode=mode,
        reason=status,
        remainder=result["remainder"],
    )
    if status == "busy" and mode == "after_turn":
        plan["action"] = "apply_after_turn"
        return dict(
            result, status="pending", reason=status, plan=plan, message=f"当前回合正在运行，结束后再切换到 {label}。"
        )
    if status == "busy" and target["model"] is None:
        return dict(result, message="当前回合正在运行，空闲后可调整推理档位。")

    plan["action"] = "handoff_required"
    result.update(status="handoff_required", reason=status, plan=plan, message=f"需要启动 {label} 的接力会话。")
    if handoff_fn and work:
        result.update(_start_handoff(db, plan, handoff_fn, stored_worker))
    return result
