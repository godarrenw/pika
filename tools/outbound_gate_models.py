"""Data models for the 3-layer outbound quality gate."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import asdict, dataclass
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


@dataclass(frozen=True)
class GateThresholds:
    """Three-band confidence and rubric thresholds for Layer 2 routing."""

    noul_pass_min: float = 0.80
    noul_reject_max: float = 0.25
    score_pass_min: float = 0.75
    score_reject_max: float = 0.40
    score_min_confidence: float = 0.60
    max_rework_attempts: int = 2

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
