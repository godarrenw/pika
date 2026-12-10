"""Three-layer outbound quality gate with gemini-decision-1 routing and escalation."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
import inspect
import json
from pathlib import Path
import sys
from typing import Any, Literal

if __package__:
    from . import (
        gemini_decision,
        gemini_decision_schema as schema,
        outbound_gate_checks as checks,
        outbound_gate_models as models,
        workspace_starter as starter,
        workspace_tracks as tracks,
    )
else:
    import gemini_decision
    import gemini_decision_schema as schema
    import outbound_gate_checks as checks
    import outbound_gate_models as models
    import workspace_starter as starter
    import workspace_tracks as tracks

TrackType = models.TrackType
SurfaceType = models.SurfaceType
GateDecision = models.GateDecision
StopLayer = models.StopLayer
ItemVerdict = models.ItemVerdict
OutboundArtifact = models.OutboundArtifact
GateThresholds = models.GateThresholds
QuestionEvaluation = models.QuestionEvaluation
RedFlag = models.RedFlag
EscalationVerdict = models.EscalationVerdict
GateResult = models.GateResult


def _load_workspace_context(
    artifact: OutboundArtifact,
) -> tuple[TrackType, dict[str, Any] | None, Path | None, Path | None]:
    resolved_track: TrackType = artifact.track or "adhoc"
    project_rules: dict[str, Any] | None = None
    glossary_path: Path | None = None
    precedents_path: Path | None = None
    if artifact.workspace_dir is None:
        return resolved_track, project_rules, glossary_path, precedents_path

    ws_root = Path(artifact.workspace_dir)
    manifest_file = ws_root / tracks.MANIFEST_FILENAME
    if artifact.track is None and manifest_file.is_file():
        resolved_track = tracks.load_workspace_manifest(ws_root).track

    rules_file = ws_root / "rules" / "project_rules.json"
    if rules_file.is_file():
        loaded = json.loads(rules_file.read_text(encoding="utf-8"))
        if isinstance(loaded, dict):
            project_rules = loaded

    if (cand_glossary := ws_root / "rules" / "glossary.json").is_file():
        glossary_path = cand_glossary
    if (cand_precedents := ws_root / "rules" / "precedents.json").is_file():
        precedents_path = cand_precedents
    return resolved_track, project_rules, glossary_path, precedents_path


def build_layer2_questions(
    artifact: OutboundArtifact,
    *,
    resolved_track: TrackType,
    project_rules: Mapping[str, Any] | None = None,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Assemble track-appropriate Layer 2 noul and score questions."""
    api_questions: dict[str, dict[str, Any]] = {}
    meta: dict[str, dict[str, Any]] = {}

    noul_specs: list[Mapping[str, Any]] = [*starter.BASE_NOUL_CHECKS]
    if artifact.media_paths:
        noul_specs.append(starter.MULTIMODAL_NOUL_CHECK)

    if resolved_track == "project":
        raw_noul = project_rules.get("noul_checks") if isinstance(project_rules, Mapping) else None
        extra_noul: list[Any] = raw_noul if isinstance(raw_noul, list) else list(starter.DEFAULT_PROJECT_NOUL_CHECKS)
        noul_specs.extend(item for item in extra_noul if isinstance(item, Mapping))

    for item in noul_specs:
        qid = str(item.get("id") or "").strip()
        instr = str(item.get("instructions") or "").strip()
        if qid and instr:
            api_questions[qid] = schema.build_noul_question(instr)
            meta[qid] = {"type": "noul", "expect": str(item.get("expect") or "true").lower(), "instructions": instr}

    if resolved_track == "project":
        raw_rubrics = project_rules.get("score_rubrics") if isinstance(project_rules, Mapping) else None
        rubrics: list[Any] = (
            raw_rubrics if isinstance(raw_rubrics, list) else list(starter.DEFAULT_PROJECT_SCORE_RUBRICS)
        )
        for item in rubrics:
            if not isinstance(item, Mapping):
                continue
            qid = str(item.get("id") or "").strip()
            instr = str(item.get("instructions") or "").strip()
            criteria = item.get("criteria")
            if qid and instr and criteria:
                qspec = schema.build_score_question(instr, criteria)
                api_questions[qid] = qspec
                meta[qid] = {"type": "score", "instructions": instr, "criteria": qspec["criteria"]}

    return api_questions, meta


def evaluate_layer2_answers(
    answers: Mapping[str, Any],
    meta_by_qid: Mapping[str, Mapping[str, Any]],
    thresholds: GateThresholds,
) -> list[QuestionEvaluation]:
    """Classify each Layer 2 answer into PASS, REJECT, or GRAY using three-band thresholds."""
    evaluations: list[QuestionEvaluation] = []
    for qid, qmeta in meta_by_qid.items():
        qtype = qmeta["type"]
        instructions = str(qmeta.get("instructions") or "")
        raw_ans = answers.get(qid)
        if not isinstance(raw_ans, Mapping):
            evaluations.append(
                QuestionEvaluation(
                    question_id=qid,
                    question_type=qtype,
                    verdict="GRAY",
                    instructions=instructions,
                    detail="Missing or invalid decision answer",
                )
            )
            continue

        if qtype == "noul":
            noul_ans = schema.parse_noul_answer(raw_ans)
            if noul_ans is None:
                evaluations.append(
                    QuestionEvaluation(
                        question_id=qid,
                        question_type="noul",
                        verdict="GRAY",
                        instructions=instructions,
                        detail="Unparseable noul probability",
                    )
                )
                continue
            pass_prob = noul_ans.probability if qmeta.get("expect", "true") != "false" else (1.0 - noul_ans.probability)
            verdict: ItemVerdict = (
                "PASS"
                if pass_prob >= thresholds.noul_pass_min
                else ("REJECT" if pass_prob <= thresholds.noul_reject_max else "GRAY")
            )
            evaluations.append(
                QuestionEvaluation(
                    question_id=qid,
                    question_type="noul",
                    verdict=verdict,
                    instructions=instructions,
                    probability=pass_prob,
                    confidence=noul_ans.confidence,
                    detail=f"pass_prob={pass_prob:.2f}",
                )
            )
        elif qtype == "score":
            criteria = qmeta.get("criteria")
            score_ans = schema.parse_score_answer(
                raw_ans, criteria=criteria if isinstance(criteria, Sequence) else None
            )
            if score_ans is None:
                evaluations.append(
                    QuestionEvaluation(
                        question_id=qid,
                        question_type="score",
                        verdict="GRAY",
                        instructions=instructions,
                        detail="Unparseable score response",
                    )
                )
                continue
            norm, conf = score_ans.normalized_score, score_ans.confidence
            if conf >= thresholds.score_min_confidence and norm >= thresholds.score_pass_min:
                verdict = "PASS"
            elif conf >= thresholds.score_min_confidence and norm <= thresholds.score_reject_max:
                verdict = "REJECT"
            else:
                verdict = "GRAY"
            evaluations.append(
                QuestionEvaluation(
                    question_id=qid,
                    question_type="score",
                    verdict=verdict,
                    instructions=instructions,
                    score_value=score_ans.expected_score,
                    normalized_score=norm,
                    confidence=conf,
                    detail=f"score={score_ans.expected_score:.2f}/{score_ans.max_level} (norm={norm:.2f}, conf={conf:.2f})",
                )
            )
    return evaluations


def _invoke_decide_fn(
    decide_fn: Callable[..., dict[str, Any] | None],
    state: dict[str, Any],
    questions: dict[str, dict[str, Any]],
    *,
    media_parts: Sequence[Path],
    timeout: float,
) -> dict[str, Any] | None:
    params = inspect.signature(decide_fn).parameters
    accepts_kwargs = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
    kwargs: dict[str, Any] = {}
    if (accepts_kwargs or "media_parts" in params) and media_parts:
        kwargs["media_parts"] = list(media_parts)
    if accepts_kwargs or "timeout" in params:
        kwargs["timeout"] = timeout
    return decide_fn(state, questions, **kwargs)


def _build_escalation_verdict(
    *,
    gray_items: Sequence[QuestionEvaluation],
    rejected_items: Sequence[QuestionEvaluation],
    risk_signals: Sequence[checks.RiskSignal],
    rework_count: int,
    rework_limit_reached: bool,
    api_unavailable: bool,
) -> EscalationVerdict:
    red_flags: list[RedFlag] = []
    reasons: list[str] = []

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
            else "Failed check on high-risk item"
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


def run_outbound_gate(
    artifact: OutboundArtifact,
    *,
    thresholds: GateThresholds | None = None,
    decide_fn: Callable[..., dict[str, Any] | None] | None = None,
    reviewer_hook: Callable[[EscalationVerdict, OutboundArtifact], GateDecision | None] | None = None,
    timeout: float = 8.0,
    dqg_kwargs: Mapping[str, Any] | None = None,
) -> GateResult:
    """Run the 3-layer outbound quality funnel (deterministic -> gemini-decision-1 -> escalation)."""
    resolved_track, project_rules, glossary_path, precedents_path = _load_workspace_context(artifact)
    effective_thresholds = thresholds or GateThresholds.from_mapping(
        project_rules.get("thresholds") if isinstance(project_rules, Mapping) else None
    )
    scene = str(project_rules.get("scene") or artifact.scene) if isinstance(project_rules, Mapping) else artifact.scene
    extra_forbidden = (
        tuple(str(t) for t in project_rules.get("extra_forbidden_terms", []) if str(t).strip())
        if isinstance(project_rules, Mapping)
        else ()
    )
    extra_risk_kw = (
        tuple(str(t) for t in project_rules.get("high_risk_keywords", []) if str(t).strip())
        if isinstance(project_rules, Mapping)
        else ()
    )

    layer1 = checks.run_layer1(
        artifact.content,
        file_paths=artifact.file_paths,
        media_paths=artifact.media_paths,
        surface=artifact.surface,
        scene=scene,
        glossary_path=glossary_path,
        precedents_path=precedents_path,
        extra_forbidden_terms=extra_forbidden,
        allow_local_paths=artifact.allow_local_paths,
        **dict(dqg_kwargs or {}),
    )
    if not layer1.ok:
        feedback = tuple(f"[{f.rule_id}] {f.message}" for f in layer1.findings if f.severity == "error")
        return GateResult(
            decision="REJECT",
            stopped_at="layer1_deterministic",
            track=resolved_track,
            rework_count=artifact.rework_count,
            layer1=layer1,
            rework_feedback=feedback,
        )

    questions, meta_by_qid = build_layer2_questions(
        artifact,
        resolved_track=resolved_track,
        project_rules=project_rules,
    )
    state: dict[str, Any] = {
        "track": resolved_track,
        "surface": artifact.surface,
        "title": artifact.title,
        "recipient": artifact.recipient,
        "chat": artifact.chat,
        "content": artifact.content,
    }
    caller = decide_fn or gemini_decision.decide_gemini
    raw_resp = _invoke_decide_fn(caller, state, questions, media_parts=artifact.media_paths, timeout=timeout)
    risk_signals = checks.detect_high_risk_signals(
        artifact.content,
        action_tags=artifact.action_tags,
        extra_keywords=extra_risk_kw,
    )

    if not isinstance(raw_resp, dict) or not isinstance(raw_resp.get("answers"), Mapping):
        escalation = _build_escalation_verdict(
            gray_items=(),
            rejected_items=(),
            risk_signals=risk_signals,
            rework_count=artifact.rework_count,
            rework_limit_reached=False,
            api_unavailable=True,
        )
        hook_decision = reviewer_hook(escalation, artifact) if reviewer_hook is not None else None
        final_decision: GateDecision = hook_decision if hook_decision in ("PASS", "REJECT", "ESCALATE") else "ESCALATE"
        return GateResult(
            decision=final_decision,
            stopped_at="layer3_escalation",
            track=resolved_track,
            rework_count=artifact.rework_count,
            layer1=layer1,
            escalation=escalation,
            raw_decision_response=raw_resp if isinstance(raw_resp, dict) else None,
        )

    evaluations = tuple(evaluate_layer2_answers(raw_resp["answers"], meta_by_qid, effective_thresholds))
    rejected = [item for item in evaluations if item.verdict == "REJECT"]
    gray = [item for item in evaluations if item.verdict == "GRAY"]

    if rejected and not risk_signals and artifact.rework_count < effective_thresholds.max_rework_attempts:
        feedback = tuple(f"[{item.question_id}] {item.instructions} ({item.detail})" for item in [*rejected, *gray])
        return GateResult(
            decision="REJECT",
            stopped_at="layer2_gemini_decision",
            track=resolved_track,
            rework_count=artifact.rework_count,
            layer1=layer1,
            evaluations=evaluations,
            rework_feedback=feedback,
            raw_decision_response=raw_resp,
        )

    if rejected or gray or risk_signals:
        escalation = _build_escalation_verdict(
            gray_items=gray,
            rejected_items=rejected,
            risk_signals=risk_signals,
            rework_count=artifact.rework_count,
            rework_limit_reached=bool(rejected) and artifact.rework_count >= effective_thresholds.max_rework_attempts,
            api_unavailable=False,
        )
        hook_decision = reviewer_hook(escalation, artifact) if reviewer_hook is not None else None
        final_decision = hook_decision if hook_decision in ("PASS", "REJECT", "ESCALATE") else "ESCALATE"
        feedback = tuple(f"[{item.question_id}] {item.instructions} ({item.detail})" for item in [*rejected, *gray])
        return GateResult(
            decision=final_decision,
            stopped_at="layer3_escalation",
            track=resolved_track,
            rework_count=artifact.rework_count,
            layer1=layer1,
            evaluations=evaluations,
            rework_feedback=feedback,
            escalation=escalation,
            raw_decision_response=raw_resp,
        )

    return GateResult(
        decision="PASS",
        stopped_at="layer2_gemini_decision",
        track=resolved_track,
        rework_count=artifact.rework_count,
        layer1=layer1,
        evaluations=evaluations,
        raw_decision_response=raw_resp,
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p_check = sub.add_parser("check", help="Run the 3-layer outbound quality gate")
    src = p_check.add_mutually_exclusive_group(required=True)
    src.add_argument("--file", type=Path)
    src.add_argument("--content")
    p_check.add_argument("--track", choices=("adhoc", "project"), default=None)
    p_check.add_argument("--workspace", type=Path, default=None)
    p_check.add_argument("--surface", choices=("doc", "card", "message"), default="doc")
    p_check.add_argument("--media", type=Path, action="append", default=[])
    p_check.add_argument("--deliverable", type=Path, action="append", default=[])
    p_check.add_argument("--rework-count", type=int, default=0)
    p_check.add_argument("--tag", action="append", default=[])
    p_check.add_argument("--allow-local-paths", action="store_true")
    p_check.add_argument("--timeout", type=float, default=8.0)
    p_check.add_argument("--json", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    text = args.file.read_text(encoding="utf-8") if args.file is not None else str(args.content)
    artifact = OutboundArtifact(
        content=text,
        track=args.track,
        surface=args.surface,
        file_paths=tuple(args.deliverable),
        media_paths=tuple(args.media),
        workspace_dir=args.workspace,
        rework_count=args.rework_count,
        action_tags=tuple(args.tag),
        title=args.file.name if args.file is not None else "",
        allow_local_paths=args.allow_local_paths,
    )
    result = run_outbound_gate(artifact, timeout=args.timeout)
    print(json.dumps(result.to_dict(), ensure_ascii=False, indent=2 if args.json else None))
    return 0 if result.decision == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
