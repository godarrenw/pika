"""Schema builders, sanitization, and typed answer parsers for gemini-decision-1."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import math
from typing import Any

SCORE_MIN_LEVELS = 2
SCORE_MAX_LEVELS = 255
CHOICE_MIN_OPTIONS = 2
CHOICE_MAX_OPTIONS = 255


@dataclass(frozen=True)
class NoulAnswer:
    """Calibrated boolean decision answer from gemini-decision-1."""

    probability: float
    confidence: float


@dataclass(frozen=True)
class ChoiceAnswer:
    """Single-select categorical decision answer from gemini-decision-1."""

    choice: str
    probabilities: dict[str, float]
    confidence: float


@dataclass(frozen=True)
class ScoreAnswer:
    """Ordinal rubric rating answer with expected score and per-level probabilities."""

    expected_score: float
    probabilities: tuple[float, ...]
    level_probabilities: dict[int, float]
    legend: dict[int, str]
    confidence: float
    max_level: int
    normalized_score: float


DecisionAnswer = NoulAnswer | ChoiceAnswer | ScoreAnswer


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except OverflowError:
        return None
    return number if math.isfinite(number) else None


def _parse_nonneg_int_key(raw_key: Any) -> int | None:
    if isinstance(raw_key, bool):
        return None
    if isinstance(raw_key, int):
        return raw_key if raw_key >= 0 else None
    if isinstance(raw_key, str) and raw_key.isascii() and raw_key.isdigit():
        return int(raw_key)
    return None


def _valid_prob(value: Any) -> float | None:
    number = _finite_number(value)
    if number is None or not (0.0 <= number <= 1.0):
        return None
    return number


def _normalize_score_criteria(criteria: Any) -> list[str] | None:
    raw_items: list[Any]
    if isinstance(criteria, Mapping):
        parsed: dict[int, str] = {}
        for raw_key, raw_val in criteria.items():
            if isinstance(raw_key, bool):
                return None
            try:
                idx = int(raw_key)
            except (TypeError, ValueError):
                return None
            if idx < 0 or not isinstance(raw_val, str) or not raw_val.strip():
                return None
            parsed[idx] = raw_val.strip()
        if len(parsed) < SCORE_MIN_LEVELS or len(parsed) > SCORE_MAX_LEVELS:
            return None
        if set(parsed) != set(range(len(parsed))):
            return None
        return [parsed[i] for i in range(len(parsed))]

    if isinstance(criteria, Sequence) and not isinstance(criteria, (str, bytes, bytearray)):
        raw_items = list(criteria)
    else:
        return None

    if not (SCORE_MIN_LEVELS <= len(raw_items) <= SCORE_MAX_LEVELS):
        return None
    cleaned: list[str] = []
    for item in raw_items:
        if not isinstance(item, str) or not item.strip():
            return None
        cleaned.append(item.strip())
    return cleaned


def build_noul_question(instructions: str) -> dict[str, Any]:
    """Build a validated noul (boolean probability) question spec."""
    text = instructions.strip() if isinstance(instructions, str) else ""
    if not text:
        raise ValueError("noul question instructions must be non-empty")
    return {"type": "noul", "instructions": text}


def build_choice_question(instructions: str, criteria: Mapping[str, str]) -> dict[str, Any]:
    """Build a validated single-select choice question spec (2..255 options)."""
    text = instructions.strip() if isinstance(instructions, str) else ""
    if not text:
        raise ValueError("choice question instructions must be non-empty")
    if not isinstance(criteria, Mapping) or not (CHOICE_MIN_OPTIONS <= len(criteria) <= CHOICE_MAX_OPTIONS):
        raise ValueError(f"choice criteria must contain {CHOICE_MIN_OPTIONS}..{CHOICE_MAX_OPTIONS} options")
    cleaned: dict[str, str] = {}
    for key, desc in criteria.items():
        if not isinstance(key, str) or not key.strip() or not isinstance(desc, str) or not desc.strip():
            raise ValueError("choice criteria keys and descriptions must be non-empty strings")
        norm_key = key.strip()
        if norm_key in cleaned:
            raise ValueError(f"duplicate choice criteria key after stripping: {norm_key!r}")
        cleaned[norm_key] = desc.strip()
    return {"type": "choice", "instructions": text, "criteria": cleaned}


def build_score_question(
    instructions: str,
    criteria: Sequence[str] | Mapping[str, str] | Mapping[int, str],
) -> dict[str, Any]:
    """Build a validated ordinal score rubric question spec (2..255 ordered levels)."""
    text = instructions.strip() if isinstance(instructions, str) else ""
    if not text:
        raise ValueError("score question instructions must be non-empty")
    levels = _normalize_score_criteria(criteria)
    if levels is None:
        raise ValueError(
            f"score criteria must have {SCORE_MIN_LEVELS}..{SCORE_MAX_LEVELS} non-empty ordered level descriptions"
        )
    return {"type": "score", "instructions": text, "criteria": levels}


def sanitize_questions_for_gemini(questions: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Keep gemini-decision-1 compatible noul/choice/score questions and strip unsupported fields."""
    sanitized: dict[str, dict[str, Any]] = {}
    for qid, spec in questions.items():
        if not isinstance(qid, str) or not qid or not isinstance(spec, Mapping):
            continue
        qtype = spec.get("type")
        instructions = str(spec.get("instructions") or "")
        if qtype == "noul":
            sanitized[qid] = {"type": "noul", "instructions": instructions}
        elif qtype == "choice":
            criteria = spec.get("criteria")
            if not isinstance(criteria, Mapping) or not criteria or len(criteria) > CHOICE_MAX_OPTIONS:
                continue
            sanitized[qid] = {
                "type": "choice",
                "instructions": instructions,
                "criteria": {str(k): str(v) for k, v in criteria.items()},
            }
        elif qtype == "score":
            levels = _normalize_score_criteria(spec.get("criteria"))
            if levels is None:
                continue
            sanitized[qid] = {
                "type": "score",
                "instructions": instructions,
                "criteria": levels,
            }
    return sanitized


def parse_noul_answer(answer: Mapping[str, Any]) -> NoulAnswer | None:
    """Parse a noul answer entry from a Decisions API response."""
    if not isinstance(answer, Mapping):
        return None
    prob = _valid_prob(answer.get("noul"))
    if prob is None:
        return None
    conf = _valid_prob(answer.get("confidence"))
    if conf is None:
        conf = max(prob, 1.0 - prob)
    return NoulAnswer(probability=prob, confidence=conf)


def parse_choice_answer(answer: Mapping[str, Any]) -> ChoiceAnswer | None:
    """Parse a choice answer entry from a Decisions API response."""
    if not isinstance(answer, Mapping):
        return None
    choice = answer.get("choice")
    if not isinstance(choice, str) or not choice:
        return None
    probs: dict[str, float] = {}
    raw_probs = answer.get("probabilities")
    if isinstance(raw_probs, Mapping):
        for key, raw_val in raw_probs.items():
            prob = _valid_prob(raw_val)
            if prob is None:
                return None
            probs[str(key)] = prob
    conf = _valid_prob(answer.get("confidence"))
    if conf is None:
        if choice in probs:
            conf = probs[choice]
        elif probs:
            conf = max(probs.values())
        else:
            return None
    return ChoiceAnswer(choice=choice, probabilities=probs, confidence=conf)


def _parse_legend(raw_legend: Any, criteria: Sequence[str] | None, num_levels: int) -> dict[int, str]:
    legend: dict[int, str] = {}
    if criteria is not None:
        for idx, label in enumerate(criteria[:num_levels]):
            legend[idx] = str(label)
    if isinstance(raw_legend, Mapping):
        for raw_key, raw_val in raw_legend.items():
            legend_idx = _parse_nonneg_int_key(raw_key)
            if legend_idx is not None and 0 <= legend_idx < num_levels and isinstance(raw_val, str):
                legend[legend_idx] = raw_val
    return legend


def parse_score_answer(
    answer: Mapping[str, Any],
    *,
    criteria: Sequence[str] | None = None,
) -> ScoreAnswer | None:
    """Parse a score answer entry, supporting both REST dict and SDK list probability formats."""
    if not isinstance(answer, Mapping):
        return None
    if criteria is not None and not (SCORE_MIN_LEVELS <= len(criteria) <= SCORE_MAX_LEVELS):
        return None
    raw_probs = answer.get("probabilities")
    raw_legend = answer.get("legend")
    ordered_probs: list[float]

    if isinstance(raw_probs, Mapping):
        parsed_map: dict[int, float] = {}
        for raw_key, raw_val in raw_probs.items():
            idx = _parse_nonneg_int_key(raw_key)
            prob = _valid_prob(raw_val)
            if idx is None or idx >= SCORE_MAX_LEVELS or prob is None:
                return None
            if criteria is not None and idx >= len(criteria):
                return None
            parsed_map[idx] = prob
        if not parsed_map:
            return None
        legend_max = -1
        if isinstance(raw_legend, Mapping):
            for raw_key in raw_legend:
                idx = _parse_nonneg_int_key(raw_key)
                if idx is None or (criteria is not None and idx >= len(criteria)):
                    return None
                legend_max = max(legend_max, idx)
        num_levels = len(criteria) if criteria is not None else max(max(parsed_map) + 1, legend_max + 1)
        if not (SCORE_MIN_LEVELS <= num_levels <= SCORE_MAX_LEVELS):
            return None
        ordered_probs = [parsed_map.get(i, 0.0) for i in range(num_levels)]
    elif isinstance(raw_probs, Sequence) and not isinstance(raw_probs, (str, bytes, bytearray)):
        if not (SCORE_MIN_LEVELS <= len(raw_probs) <= SCORE_MAX_LEVELS):
            return None
        if criteria is not None and len(raw_probs) != len(criteria):
            return None
        if isinstance(raw_legend, Mapping):
            for raw_key in raw_legend:
                idx = _parse_nonneg_int_key(raw_key)
                if idx is None or idx >= len(raw_probs):
                    return None
        ordered_probs = []
        for raw_val in raw_probs:
            prob = _valid_prob(raw_val)
            if prob is None:
                return None
            ordered_probs.append(prob)
    else:
        return None

    total_prob = sum(ordered_probs)
    if total_prob <= 0.0:
        return None
    max_level = len(ordered_probs) - 1

    raw_score: Any = None
    for key in ("score", "expectedScore", "expected_score"):
        if key in answer and answer[key] is not None:
            raw_score = answer[key]
            break

    if raw_score is not None:
        expected = _finite_number(raw_score)
        if expected is None or expected < -1e-6 or expected > max_level + 1e-6:
            return None
        expected = min(float(max_level), max(0.0, expected))
    else:
        weighted = sum(idx * p for idx, p in enumerate(ordered_probs))
        expected = weighted if abs(total_prob - 1.0) <= 1e-4 else weighted / total_prob

    conf = _valid_prob(answer.get("confidence"))
    if conf is None:
        conf = max(ordered_probs)

    level_probs = {idx: p for idx, p in enumerate(ordered_probs)}
    legend = _parse_legend(raw_legend, criteria, len(ordered_probs))
    return ScoreAnswer(
        expected_score=expected,
        probabilities=tuple(ordered_probs),
        level_probabilities=level_probs,
        legend=legend,
        confidence=conf,
        max_level=max_level,
        normalized_score=expected / max_level,
    )


def parse_decision_answers(
    response: Mapping[str, Any],
    *,
    questions: Mapping[str, Any] | None = None,
) -> dict[str, DecisionAnswer]:
    """Parse all typed answers (noul, choice, score) from a Decisions API response."""
    raw_answers = response.get("answers")
    if not isinstance(raw_answers, Mapping):
        return {}
    parsed: dict[str, DecisionAnswer] = {}
    for qid, raw_ans in raw_answers.items():
        if not isinstance(qid, str) or not isinstance(raw_ans, Mapping):
            continue
        spec = questions.get(qid) if isinstance(questions, Mapping) else None
        qtype = raw_ans.get("type") or (spec.get("type") if isinstance(spec, Mapping) else None)
        criteria = spec.get("criteria") if isinstance(spec, Mapping) else None

        result: DecisionAnswer | None = None
        if qtype == "score" or (
            qtype is None and any(k in raw_ans for k in ("score", "expectedScore", "expected_score"))
        ):
            score_criteria = (
                criteria if isinstance(criteria, Sequence) and not isinstance(criteria, (str, bytes)) else None
            )
            result = parse_score_answer(raw_ans, criteria=score_criteria)
        elif qtype == "choice" or (qtype is None and "choice" in raw_ans):
            result = parse_choice_answer(raw_ans)
        elif qtype == "noul" or (qtype is None and "noul" in raw_ans):
            result = parse_noul_answer(raw_ans)
        elif qtype is None and isinstance(raw_ans.get("probabilities"), (list, tuple)):
            result = parse_score_answer(raw_ans)

        if result is not None:
            parsed[qid] = result
    return parsed
