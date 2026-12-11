import json
import shutil
from pathlib import Path

import pytest
from conftest import FIXTURES, FakeOps
from test_planner_agent import FMT, plan

from pipelineiq.agents.planner_agent import build_spec
from pipelineiq.confidence import score_plan, targets_interval_timestamp
from pipelineiq.profile_inventory import Inventory
from pipelineiq.rescore import rescore_spec
from pipelineiq.rulepack import (
    FLAG_SEMANTICS,
    Action,
    FlagCondition,
    RulePack,
    RulePackError,
    load_rule_pack,
)
from pipelineiq.settings import Settings
from pipelineiq.spec import (
    ORDER_OF_OPERATIONS,
    PlannerOutput,
    TransformOp,
    plan_from_document,
    resolve_spec,
    stage_of,
)

UTILITIES = Path(__file__).resolve().parents[1] / "rulepacks" / "utilities_smart_meter"


def pack_with(tmp_path: Path, interval: bool, only_kinds: bool = True) -> Path:
    """A copy of the telecom proof pack where call_start may be an interval timestamp."""
    dest = tmp_path / "project" / "rulepacks" / "telecom_min"
    shutil.copytree(FIXTURES / "rulepacks" / "telecom_min", dest)
    text = (dest / "rule_pack.yaml").read_text()
    if interval:
        text = text.replace("call_start: {role: event_timestamp, type: timestamp}",
                            "call_start: {role: event_timestamp, type: timestamp, interval: true}")
    if only_kinds:
        text = text.replace("always_require_when_not_declared: [timestamp_semantics]",
                            "always_require_when_not_declared: [timestamp_semantics]\n  interval_only_kinds: [timestamp_semantics]")
    (dest / "rule_pack.yaml").write_text(text)
    return dest


def scored(make_telecom_profile, pack_dir: Path, mutate=None):
    profile = make_telecom_profile().profile
    pack = load_rule_pack(pack_dir)
    output = PlannerOutput.model_validate(plan(mutate))
    return {d.id: d for d in score_plan(output, pack, profile, Inventory(profile))}, output, pack


# ---------------------------------------------------------------- policy scope
def test_inferred_interval_timestamp_still_needs_approval(make_telecom_profile, tmp_path) -> None:
    decisions, output, pack = scored(make_telecom_profile, pack_with(tmp_path, interval=True))
    assert decisions["D02"].approval_required and decisions["D02"].tier.value == "LOW"
    assert targets_interval_timestamp(output.decisions[1], output, pack)


def test_point_in_time_timestamp_is_auto_accepted_and_says_why(make_telecom_profile, tmp_path) -> None:
    decisions, output, pack = scored(make_telecom_profile, pack_with(tmp_path, interval=False))
    d02 = decisions["D02"]
    assert not d02.approval_required and d02.status.value == "auto_accepted" and d02.tier.value == "LOW"
    assert "point-in-time field" in d02.reasons[-1] and not targets_interval_timestamp(output.decisions[1], output, pack)


def test_a_shift_marks_the_timestamp_as_interval_even_without_the_field_flag(make_telecom_profile, tmp_path) -> None:
    def shift(p):
        p["sources"][0]["transformations"].append({"op": "shift_interval", "column_id": "C003", "minutes": -30})
    decisions, _, _ = scored(make_telecom_profile, pack_with(tmp_path, interval=False), shift)
    assert decisions["D02"].approval_required


def test_declared_high_interval_timestamp_needs_no_approval(make_telecom_profile, tmp_path) -> None:
    def declared(p):
        p["decisions"][1].update(evidence_kind="declared_in_data", evidence_refs=["C003", f"value:C003={FMT}"])
    decisions, _, _ = scored(make_telecom_profile, pack_with(tmp_path, interval=True), declared)
    assert decisions["D02"].tier.value == "HIGH" and not decisions["D02"].approval_required


def test_other_kinds_are_not_affected_by_the_interval_scope(make_telecom_profile, tmp_path) -> None:
    def mutate(p):
        p["decisions"][2].update(kind="reference_binding", evidence_kind="inferred", evidence_refs=["C002"])
    decisions, _, _ = scored(make_telecom_profile, pack_with(tmp_path, interval=False), mutate)
    assert decisions["D03"].approval_required  # inferred -> LOW -> approval, regardless of the scope setting


def test_without_the_policy_key_behaviour_is_unchanged(make_telecom_profile, tmp_path) -> None:
    decisions, _, _ = scored(make_telecom_profile, pack_with(tmp_path, interval=False, only_kinds=False))
    assert decisions["D02"].approval_required


def test_utilities_pack_marks_interval_fields_only() -> None:
    pack = load_rule_pack(UTILITIES)
    marked = sorted(f"{e}.{n}" for e, ent in pack.entities.items() for n, f in ent.fields.items() if f.interval)
    assert marked == ["meter_reading.interval_start", "voltage_reading.interval_start"]
    assert [k.value for k in pack.approval_policy.interval_only_kinds] == ["timestamp_semantics"]


# ---------------------------------------------------------------- rescore without the LLM
@pytest.fixture
def stored(make_telecom_profile, telecom_settings, tmp_path):
    profile = make_telecom_profile().profile
    pack = load_rule_pack(FIXTURES / "rulepacks" / "telecom_min")
    spec = build_spec(PlannerOutput.model_validate(plan()), "run_t", pack, profile)
    folder = telecom_settings.storage_root / "spec" / "run_id=run_t"
    folder.mkdir(parents=True)
    (folder / "pipeline_spec.json").write_text(json.dumps(resolve_spec(spec, Inventory(profile))))
    ops = FakeOps()
    for d in spec.pending_decisions():
        ops.create_approval_request("dsn", "run_t", d.id, d.summary, [], {}, d.alternatives)
    return ops, telecom_settings, folder


def settings_for(project: Path, base: Settings) -> Settings:
    return Settings(project_root=project, storage_root=base.storage_root)


def test_rescore_withdraws_requests_that_no_longer_need_a_human(stored, tmp_path) -> None:
    ops, base, folder = stored
    settings = settings_for(pack_with(tmp_path, interval=False).parents[1], base)
    report = rescore_spec(settings, "run_t", ops)
    assert report.now_auto == ["D02"] and report.withdrawn == ["D02"] and report.required == []
    assert ops.approvals == {} and report.approved_spec is None
    doc = json.loads((folder / "pipeline_spec.json").read_text())
    d02 = next(d for d in doc["decisions"] if d["id"] == "D02")
    assert not d02["approval_required"] and d02["status"] == "auto_accepted"
    assert any(a[1] == "auto_accepted_decision" for a in ops.actions)


def test_rescore_keeps_interval_decisions_pending_and_decided_requests(stored, tmp_path) -> None:
    ops, base, folder = stored
    settings = settings_for(pack_with(tmp_path, interval=True).parents[1], base)
    report = rescore_spec(settings, "run_t", ops)
    assert [r["id"] for r in report.required] == ["D02"] and report.pending == ["D02"] and not report.withdrawn
    ops.decide_approval("dsn", 1, "approved", "ann", "ok")
    (folder / "pipeline_spec.approved.json").write_text("{}")
    again = rescore_spec(settings, "run_t", ops)
    assert again.pending == [] and again.required[0]["request"] == "approved"
    assert again.approved_spec is not None and json.loads(again.approved_spec.read_text())["approval"]["approvers"]


def test_rescore_opens_requests_the_policy_now_requires(stored, tmp_path) -> None:
    ops, base, folder = stored
    doc = json.loads((folder / "pipeline_spec.json").read_text())
    for d in doc["decisions"]:  # pretend the stored scoring was done under an older, laxer policy
        d["approval_required"], d["status"] = False, "auto_accepted"
    (folder / "pipeline_spec.json").write_text(json.dumps(doc))
    ops.approvals.clear()
    report = rescore_spec(settings_for(pack_with(tmp_path, interval=True).parents[1], base), "run_t", ops)
    assert report.opened == ["D02"] and report.pending == ["D02"] and ops.approvals[1]["status"] == "pending"


def test_plan_from_document_roundtrips_a_saved_spec(stored) -> None:
    _, _, folder = stored
    doc = json.loads((folder / "pipeline_spec.json").read_text())
    assert plan_from_document(doc).model_dump(mode="json") == PlannerOutput.model_validate(plan()).model_dump(mode="json")


# ---------------------------------------------------------------- flag semantics and precedence in the pack
def pack_yaml(tmp_path: Path, extra_codes: str = "", extra: str = "") -> Path:
    dest = tmp_path / "p"
    shutil.copytree(FIXTURES / "rulepacks" / "telecom_min", dest, dirs_exist_ok=True)
    text = (dest / "rule_pack.yaml").read_text().replace("rules:\n", extra_codes + "rules:\n", 1)
    (dest / "rule_pack.yaml").write_text(text.replace("reason_codes:\n", "reason_codes:\n" + extra, 1) if extra else text)
    return dest


def test_flag_reason_codes_need_a_defined_condition(tmp_path) -> None:
    with pytest.raises(RulePackError, match="needs a flag_condition"):
        load_rule_pack(pack_yaml(tmp_path, extra="  - {code: ODD, action: FLAG, description: x}\n"))
    with pytest.raises(RulePackError, match="must not declare flag_condition"):
        load_rule_pack(pack_yaml(tmp_path, extra="  - {code: ODD, action: QUARANTINE, flag_condition: conversion_applied, description: x}\n"))
    with pytest.raises(RulePackError, match="flag_roles only applies"):
        load_rule_pack(pack_yaml(tmp_path, extra="  - {code: ODD, action: FLAG, flag_condition: conversion_applied, flag_roles: [free_text], description: x}\n"))
    ok = load_rule_pack(pack_yaml(tmp_path, extra="  - {code: MASKED, action: FLAG, flag_condition: masking_changed_value, flag_roles: [free_text], description: x}\n"))
    assert ok.reason_code("MASKED").flag_condition is FlagCondition.MASKING_CHANGED_VALUE


def test_every_flag_condition_has_one_definition_and_the_utilities_flags_use_them() -> None:
    assert set(FLAG_SEMANTICS) == set(FlagCondition)
    pack = load_rule_pack(UTILITIES)
    flags = {rc.code: rc for rc in pack.reason_codes if rc.action is Action.FLAG}
    assert {c: rc.flag_condition.value for c, rc in flags.items()} == {
        "UNIT_CONVERTED": "conversion_applied", "SCHEMA_MAPPED": "source_name_mapped",
        "DATE_PARSED": "non_default_date_format", "PII_MASKED": "masking_changed_value"}
    assert [r.value for r in flags["PII_MASKED"].flag_roles] == ["free_text"]
    assert "actually applied" in FLAG_SEMANTICS[FlagCondition.CONVERSION_APPLIED]
    assert "CHANGED" in FLAG_SEMANTICS[FlagCondition.MASKING_CHANGED_VALUE]


def test_quarantine_precedence_is_validated_and_completed(tmp_path) -> None:
    pack = load_rule_pack(UTILITIES)
    assert pack.precedence()[0] == "BAD_TIMESTAMP" and pack.precedence()[-1] == "DUP_EXACT"
    assert set(pack.precedence()) == {rc.code for rc in pack.reason_codes if rc.action is Action.QUARANTINE}
    base = RulePack.model_validate(json.loads(load_rule_pack(UTILITIES).model_dump_json()))
    with pytest.raises(ValueError, match="not a QUARANTINE reason code"):
        RulePack.model_validate({**base.model_dump(mode="json"), "quarantine_precedence": ["UNIT_CONVERTED"]})
    with pytest.raises(ValueError, match="twice"):
        RulePack.model_validate({**base.model_dump(mode="json"), "quarantine_precedence": ["DUP_EXACT", "DUP_EXACT"]})
    partial = RulePack.model_validate({**base.model_dump(mode="json"), "quarantine_precedence": ["DUP_EXACT"]})
    assert partial.precedence()[0] == "DUP_EXACT" and len(partial.precedence()) == len(base.precedence())


def test_order_of_operations_is_fixed() -> None:
    assert stage_of(TransformOp.RENAME_VARIANT) < stage_of(TransformOp.TRIM) == stage_of(TransformOp.CAST_NUMBER) \
        < stage_of(TransformOp.UNIT_CONVERT) < stage_of(TransformOp.PARSE_DATETIME) == stage_of(TransformOp.SHIFT_INTERVAL)
    assert ORDER_OF_OPERATIONS.index("unit conversion") < ORDER_OF_OPERATIONS.index("timestamp parse/shift") < ORDER_OF_OPERATIONS.index("rule evaluation")
