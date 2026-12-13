"""Deterministic confidence for planner decisions. The LLM never reports confidence.

Tier = the lowest of: evidence tier, coverage tier, competing-candidates tier, and (for timestamp and unit
decisions that the data does not declare) the policy's ``undeclared_max_tier``. Thresholds and the kinds that
always need a human come from the rule pack's ``approval_policy``.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import ApprovalPolicy, DecisionKind, EvidenceKind, RulePack, Tier
from pipelineiq.spec import (
    Decision,
    DecisionDraft,
    DecisionStatus,
    PlannerOutput,
    TransformOp,
    linked_decision,
)

# An alternative that merely declines to act is not a competing interpretation.
_NO_OP = re.compile(
    r"^\W*(do(es)? nothing|no[- ](op|change|action|transform\w*|conversion|shift|mapping)|none|n/a|"
    r"leave\b.*\b(as[- ]is|unchanged|alone)|keep\b.*\b(as[- ]is|unchanged)|(as[- ]is|unchanged|ignore|skip)\b)",
    re.IGNORECASE,
)
_ORDER = [Tier.LOW, Tier.MEDIUM, Tier.HIGH]
UNDECLARED_SENSITIVE_KINDS = {DecisionKind.TIMESTAMP_SEMANTICS, DecisionKind.UNIT_HANDLING}


@dataclass(frozen=True)
class Confidence:
    tier: Tier
    coverage: float | None
    approval_required: bool
    reasons: list[str] = field(default_factory=list)


def _lowest(*tiers: Tier) -> Tier:
    return min(tiers, key=_ORDER.index)


def column_stats(profile: Mapping[str, Any], inventory: Inventory, column_id: str) -> Mapping[str, Any] | None:
    entry = inventory.column_by_id.get(column_id)
    if entry is None:
        return None
    for f in profile["files"]:
        if f["file_name"] == entry.source_file:
            return f["tables"][entry.table]["columns"].get(entry.column)
    return None


def decision_coverage(
    draft: DecisionDraft, output: PlannerOutput, profile: Mapping[str, Any], inventory: Inventory
) -> float | None:
    """Share of non-blank values that the chosen parse or cast handles; None when nothing is measurable."""
    shares: list[float] = []
    formats: dict[str, set[str]] = {}  # column id -> formats the decision parses it with
    for source in output.sources:
        for t in source.transformations:
            link = linked_decision(output.decisions, t)
            if link is None or link.id != draft.id:
                continue
            stats = column_stats(profile, inventory, t.column_id)
            if stats is None:
                continue
            if t.op is TransformOp.PARSE_DATETIME:
                formats.setdefault(t.column_id, set()).add(t.format or "")
            elif t.op is TransformOp.CAST_NUMBER:
                shares.append(float(stats.get("numeric_share", 0.0)))
    for column_id, used in formats.items():  # several formats of one column add up
        stats = column_stats(profile, inventory, column_id) or {}
        non_blank = stats["row_count"] - stats["null_count"] - stats["blank_count"]
        if non_blank > 0:
            handled = sum(stats.get("datetime_formats", {}).get(f, 0) for f in used)
            shares.append(min(1.0, handled / non_blank))
    return round(min(shares), 6) if shares else None


def score_decision(draft: DecisionDraft, policy: ApprovalPolicy, coverage: float | None) -> Confidence:
    reasons: list[str] = []
    evidence_tier = policy.evidence_tiers[draft.evidence_kind]
    reasons.append(f"evidence {draft.evidence_kind.value} -> {evidence_tier.value}")

    coverage_tier = Tier.HIGH
    if coverage is not None:
        if coverage >= policy.min_coverage_high:
            coverage_tier = Tier.HIGH
        elif coverage >= policy.min_coverage_medium:
            coverage_tier = Tier.MEDIUM
        else:
            coverage_tier = Tier.LOW
        reasons.append(f"coverage {coverage:.1%} -> {coverage_tier.value}")

    competing = len([a for a in draft.alternatives if not _NO_OP.match(a.strip())])
    declared = draft.evidence_kind is EvidenceKind.DECLARED_IN_DATA
    if declared and (coverage is None or coverage >= policy.min_coverage_high):
        competing_tier = Tier.HIGH  # the data itself states it; rejected readings do not weaken it
    elif competing <= policy.max_competing_high:
        competing_tier = Tier.HIGH
    elif competing <= policy.max_competing_medium:
        competing_tier = Tier.MEDIUM
    else:
        competing_tier = Tier.LOW
    if competing and competing_tier is not Tier.HIGH:
        reasons.append(f"{competing} competing alternative(s) -> {competing_tier.value}")

    tiers = [evidence_tier, coverage_tier, competing_tier]
    if not declared and draft.kind in UNDECLARED_SENSITIVE_KINDS:
        tiers.append(policy.undeclared_max_tier)
        reasons.append(f"{draft.kind.value} not declared in the data -> at most {policy.undeclared_max_tier.value}")
    tier = _lowest(*tiers)

    forced = not declared and draft.kind in policy.always_require_when_not_declared
    if forced:
        reasons.append(f"policy: {draft.kind.value} needs approval when not declared in the data")
    return Confidence(tier, coverage, tier in policy.approval_tiers or forced, reasons)


_COLUMN_REF = re.compile(r"^(?:value:)?(C\d+)(?:=|$)")


def cited_columns(draft: DecisionDraft) -> set[str]:
    return {m.group(1) for ref in draft.evidence_refs if (m := _COLUMN_REF.match(ref.strip()))}


def targets_interval_timestamp(draft: DecisionDraft, output: PlannerOutput, pack: RulePack) -> bool:
    """True when a cited column feeds a pack field marked ``interval`` or carries a shift_interval transformation."""
    cited = cited_columns(draft)
    for source in output.sources:
        if source.entity not in pack.entities:
            continue
        for m in source.mappings:
            entity, _, name = m.field.partition(".")
            field = pack.entities[entity].fields.get(name)
            if m.column_id in cited and field is not None and field.interval:
                return True
        if any(t.op is TransformOp.SHIFT_INTERVAL and t.column_id in cited for t in source.transformations):
            return True
    return False


POINT_IN_TIME_NOTE = "on a point-in-time field"  # marker in the reasons of a decision the policy scope auto-accepts


def apply_scope(conf: Confidence, draft: DecisionDraft, output: PlannerOutput, pack: RulePack) -> Confidence:
    """Policy scope: decisions of ``interval_only_kinds`` need a human only for interval timestamps."""
    if draft.kind in pack.approval_policy.interval_only_kinds and not targets_interval_timestamp(draft, output, pack):
        reasons = [*conf.reasons, f"{draft.kind.value} {POINT_IN_TIME_NOTE}: policy applies to interval timestamps only; auto-accepted"]
        return Confidence(conf.tier, conf.coverage, False, reasons)
    return conf


def score_plan(
    output: PlannerOutput, pack: RulePack, profile: Mapping[str, Any], inventory: Inventory
) -> list[Decision]:
    decisions = []
    for draft in output.decisions:
        conf = score_decision(draft, pack.approval_policy, decision_coverage(draft, output, profile, inventory))
        conf = apply_scope(conf, draft, output, pack)
        decisions.append(Decision(
            **draft.model_dump(), tier=conf.tier, coverage=conf.coverage, approval_required=conf.approval_required,
            reasons=conf.reasons,
            status=DecisionStatus.PENDING_APPROVAL if conf.approval_required else DecisionStatus.AUTO_ACCEPTED,
        ))
    return decisions
