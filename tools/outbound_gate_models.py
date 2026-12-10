"""Data models for the 3-layer outbound quality gate."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
import math
from pathlib import Path
from typing import Any, Literal

if __package__:
    from . import outbound_gate_checks as checks
else:
    import outbound_gate_checks as checks

TrackType = Literal["adhoc", "project"]
SurfaceType = Literal["doc", "card", "message"]
GateDecision = Literal["PASS", "REJECT", "ESCALATE"]
StopLayer = Literal["layer1_deterministic", "layer2_gemini_decision", "layer3_escalation"]
ItemVerdict = Literal["PASS", "REJECT", "GRAY"]


@dataclass(frozen=True)
class OutboundArtifact:
    """Payload submitted to the 3-layer outbound quality gate."""

    content: str
    track: TrackType | None = None
    surface: SurfaceType = "doc"
    file_paths: tuple[Path, ...] = ()
    media_paths: tuple[Path, ...] = ()
    workspace_dir: Path | None = None
    rework_count: int = 0
    action_tags: tuple[str, ...] = ()
    recipient: str = ""
    chat: str = ""
    scene: str = "feishu-doc"
    title: str = ""
    allow_local_paths: bool = False

    def __post_init__(self) -> None:
        if self.rework_count < 0:
            raise ValueError(f"rework_count must be >= 0, got {self.rework_count}")


@dataclass(frozen=True)
class GateThresholds:
    """Three-band confidence and rubric thresholds for Layer 2 routing."""

    noul_pass_min: float = 0.80
    noul_reject_max: float = 0.25
    score_pass_min: float = 0.75
    score_reject_max: float = 0.40
    score_min_confidence: float = 0.60
    max_rework_attempts: int = 2

    def __post_init__(self) -> None:
        for field_name in (
            "noul_pass_min",
            "noul_reject_max",
            "score_pass_min",
            "score_reject_max",
            "score_min_confidence",
        ):
            val = getattr(self, field_name)
            if (
                isinstance(val, bool)
                or not isinstance(val, (int, float))
                or not math.isfinite(val)
                or not (0.0 <= val <= 1.0)
            ):
                raise ValueError(f"GateThresholds.{field_name} must be finite in [0.0, 1.0], got {val!r}")
        if self.noul_reject_max >= self.noul_pass_min:
            raise ValueError(
                f"GateThresholds.noul_reject_max ({self.noul_reject_max}) must be < noul_pass_min ({self.noul_pass_min})"
            )
        if self.score_reject_max >= self.score_pass_min:
            raise ValueError(
                f"GateThresholds.score_reject_max ({self.score_reject_max}) must be < score_pass_min ({self.score_pass_min})"
            )
        if isinstance(self.max_rework_attempts, bool) or not (0 <= self.max_rework_attempts <= 2):
            raise ValueError(f"GateThresholds.max_rework_attempts must be in 0..2, got {self.max_rework_attempts!r}")

    @classmethod
    def from_mapping(cls, data: Mapping[str, Any] | None, base: GateThresholds | None = None) -> GateThresholds:
        ref = base or cls()
        if not isinstance(data, Mapping):
            return ref
        return cls(
            noul_pass_min=float(data.get("noul_pass_min", ref.noul_pass_min)),
            noul_reject_max=float(data.get("noul_reject_max", ref.noul_reject_max)),
            score_pass_min=float(data.get("score_pass_min", ref.score_pass_min)),
            score_reject_max=float(data.get("score_reject_max", ref.score_reject_max)),
            score_min_confidence=float(data.get("score_min_confidence", ref.score_min_confidence)),
            max_rework_attempts=int(data.get("max_rework_attempts", ref.max_rework_attempts)),
        )


@dataclass(frozen=True)
class QuestionEvaluation:
    """Evaluated verdict for a single Layer 2 noul or score question."""

    question_id: str
    question_type: Literal["noul", "score", "choice"]
    verdict: ItemVerdict
    instructions: str
    score_value: float | None = None
    normalized_score: float | None = None
    probability: float | None = None
    confidence: float | None = None
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RedFlag:
    """Highlighted escalation risk, gray-zone dispute, or rework exhaustion marker."""

    kind: Literal["gray_zone", "rework_limit", "high_risk", "api_unavailable"]
    item_id: str
    summary: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class EscalationVerdict:
    """Structured Layer 3 handoff package for heavy-model review or owner sign-off."""

    recommended_reviewer: Literal["heavy_model", "human_owner"]
    suggested_model: str
    escalation_reasons: tuple[str, ...]
    red_flags: tuple[RedFlag, ...]
    summary_markdown: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "recommended_reviewer": self.recommended_reviewer,
            "suggested_model": self.suggested_model,
            "escalation_reasons": list(self.escalation_reasons),
            "red_flags": [flag.to_dict() for flag in self.red_flags],
            "summary_markdown": self.summary_markdown,
        }


@dataclass(frozen=True)
class GateResult:
    """Complete result returned by the 3-layer outbound quality funnel."""

    decision: GateDecision
    stopped_at: StopLayer
    track: TrackType
    rework_count: int
    layer1: checks.Layer1Report
    evaluations: tuple[QuestionEvaluation, ...] = ()
    rework_feedback: tuple[str, ...] = ()
    escalation: EscalationVerdict | None = None
    raw_decision_response: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "decision": self.decision,
            "stopped_at": self.stopped_at,
            "track": self.track,
            "rework_count": self.rework_count,
            "layer1": self.layer1.to_dict(),
            "evaluations": [item.to_dict() for item in self.evaluations],
            "rework_feedback": list(self.rework_feedback),
            "escalation": self.escalation.to_dict() if self.escalation else None,
        }


def build_escalation_verdict(
    *,
    gray_items: Sequence[QuestionEvaluation],
    rejected_items: Sequence[QuestionEvaluation],
    risk_signals: Sequence[checks.RiskSignal],
    rework_count: int,
    rework_limit_reached: bool,
    api_unavailable: bool,
    skipped_media: Sequence[str] = (),
) -> EscalationVerdict:
    """Assemble structured Layer 3 escalation payload with highlighted red flags."""
    red_flags: list[RedFlag] = []
    reasons: list[str] = []

    if skipped_media:
        reasons.append("unverified_media_attachment")
        for media_name in skipped_media:
            red_flags.append(
                RedFlag(
                    kind="api_unavailable",
                    item_id="visual_alignment",
                    summary=f"Media attachment skipped before inspection: {media_name}",
                    detail="Attachment exceeds inline limit or has unsupported MIME; requires manual or heavy review.",
                )
            )
    if api_unavailable:
        reasons.append("layer2_api_unavailable")
        red_flags.append(
            RedFlag(
                kind="api_unavailable",
                item_id="gemini-decision-1",
                summary="Layer 2 decision service unavailable or returned invalid payload",
                detail="Escalate to heavy model review or manual inspection.",
            )
        )
    if risk_signals:
        reasons.append("high_risk_signal")
        red_flags.extend(
            RedFlag(
                kind="high_risk",
                item_id=sig.category,
                summary=f"High-risk signal ({sig.category}): {sig.trigger}",
                detail=sig.description,
            )
            for sig in risk_signals
        )
    if rejected_items:
        reasons.append("rework_limit_reached" if rework_limit_reached else "quality_failure")
        flag_kind: Literal["rework_limit", "gray_zone"] = "rework_limit" if rework_limit_reached else "gray_zone"
        prefix = (
            f"Still failing after {rework_count} rework attempts"
            if rework_limit_reached
            else "Failed check requiring escalation"
        )
        red_flags.extend(
            RedFlag(
                kind=flag_kind,
                item_id=item.question_id,
                summary=f"{prefix}: {item.question_id}",
                detail=f"{item.instructions} [{item.detail}]",
            )
            for item in rejected_items
        )
    if gray_items:
        reasons.append("gray_zone_dispute")
        red_flags.extend(
            RedFlag(
                kind="gray_zone",
                item_id=item.question_id,
                summary=f"Gray-zone uncertainty on {item.question_id}",
                detail=f"{item.instructions} [{item.detail}]",
            )
            for item in gray_items
        )

    needs_human = bool(risk_signals)
    reviewer: Literal["heavy_model", "human_owner"] = "human_owner" if needs_human else "heavy_model"
    suggested_model = "gemini-pro-orchestrator-neon"
    lines = [
        f"### Layer 3 Escalation ({'Owner Sign-off' if needs_human else suggested_model})",
        "",
        *[f"- 🔴 **{flag.summary}**: {flag.detail}" for flag in red_flags],
    ]
    return EscalationVerdict(
        recommended_reviewer=reviewer,
        suggested_model=suggested_model,
        escalation_reasons=tuple(reasons),
        red_flags=tuple(red_flags),
        summary_markdown="\n".join(lines),
    )
