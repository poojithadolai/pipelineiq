from pipelineiq.confidence import score_decision
from pipelineiq.rulepack import ApprovalPolicy, DecisionKind, EvidenceKind, Tier
from pipelineiq.spec import DecisionDraft

POLICY = ApprovalPolicy(always_require_when_not_declared=[DecisionKind.TIMESTAMP_SEMANTICS])


def draft(kind=DecisionKind.FIELD_MAPPING, evidence=EvidenceKind.DECLARED_IN_DATA, alternatives=()) -> DecisionDraft:
    return DecisionDraft(id="D01", kind=kind, summary="s", chosen="c", alternatives=list(alternatives),
                         evidence_kind=evidence, evidence_refs=["C001"])


def test_declared_full_coverage_no_alternatives_is_high_and_automatic() -> None:
    result = score_decision(draft(), POLICY, 1.0)
    assert result.tier is Tier.HIGH and not result.approval_required


def test_evidence_kind_sets_the_ceiling() -> None:
    assert score_decision(draft(evidence=EvidenceKind.STATED_IN_DOMAIN_BRIEF), POLICY, None).tier is Tier.MEDIUM
    inferred = score_decision(draft(evidence=EvidenceKind.INFERRED), POLICY, None)
    assert inferred.tier is Tier.LOW and inferred.approval_required


def test_coverage_thresholds() -> None:
    assert score_decision(draft(), POLICY, 0.98).tier is Tier.HIGH
    assert score_decision(draft(), POLICY, 0.95).tier is Tier.MEDIUM
    low = score_decision(draft(), POLICY, 0.5)
    assert low.tier is Tier.LOW and low.approval_required and "coverage 50.0%" in " ".join(low.reasons)


def test_competing_alternatives_lower_the_tier() -> None:
    assert score_decision(draft(alternatives=["a"]), POLICY, None).tier is Tier.MEDIUM
    assert score_decision(draft(alternatives=["a", "b", "c"]), POLICY, None).tier is Tier.LOW


def test_policy_forces_approval_when_not_declared_but_not_when_declared() -> None:
    brief = score_decision(draft(DecisionKind.TIMESTAMP_SEMANTICS, EvidenceKind.STATED_IN_DOMAIN_BRIEF), POLICY, None)
    assert brief.tier is Tier.MEDIUM and brief.approval_required
    declared = score_decision(draft(DecisionKind.TIMESTAMP_SEMANTICS, EvidenceKind.DECLARED_IN_DATA), POLICY, None)
    assert declared.tier is Tier.HIGH and not declared.approval_required


def test_undeclared_unit_or_timestamp_is_capped() -> None:
    policy = ApprovalPolicy(undeclared_max_tier=Tier.LOW, evidence_tiers={
        EvidenceKind.DECLARED_IN_DATA: Tier.HIGH, EvidenceKind.STATED_IN_DOMAIN_BRIEF: Tier.HIGH,
        EvidenceKind.INFERRED: Tier.HIGH})
    assert score_decision(draft(DecisionKind.UNIT_HANDLING, EvidenceKind.STATED_IN_DOMAIN_BRIEF), policy, None
                          ).tier is Tier.LOW
    assert score_decision(draft(DecisionKind.FIELD_MAPPING, EvidenceKind.STATED_IN_DOMAIN_BRIEF), policy, None
                          ).tier is Tier.HIGH
