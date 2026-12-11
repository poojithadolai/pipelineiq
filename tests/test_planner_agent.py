import copy
import json
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import FakeOps
from test_agent_loop import ScriptedResponses

from pipelineiq.agents.planner_agent import PlannerTools, build_spec, run_planner_agent, validate_plan
from pipelineiq.credentials import LLMCredentials
from pipelineiq.guarded_llm import AgentOutputError, GuardedLLM
from pipelineiq.llm import LLMClient
from pipelineiq.profile_inventory import Inventory
from pipelineiq.rulepack import Convention, FieldRole, load_rule_pack
from pipelineiq.spec import PlannerOutput

CREDS = LLMCredentials(endpoint="https://e", api_key="k", model="gpt-6-luna")
FMT = "%Y-%m-%d %H:%M:%S%.f"
BRIEF_QUOTE = "Every call must belong to a known subscriber."

# telecom ids: T01 calls (C001 call_id, C002 subscriber_id, C003 call_start, C004 duration_sec, C005 exported_at),
# T02 subscribers (C006 subscriber_id, C007 subscriber_name, C008 plan)
PLAN: dict[str, Any] = {
    "sources": [
        {"table_id": "T01", "entity": "call_record",
         "mappings": [{"column_id": "C002", "field": "call_record.subscriber_id"},
                      {"column_id": "C003", "field": "call_record.call_start"},
                      {"column_id": "C004", "field": "call_record.duration_sec"}],
         "transformations": [{"op": "trim", "column_id": "C004"}, {"op": "cast_number", "column_id": "C004"},
                             {"op": "parse_datetime", "column_id": "C003", "format": FMT}]},
        {"table_id": "T02", "entity": "subscriber",
         "mappings": [{"column_id": "C006", "field": "subscriber.subscriber_id"},
                      {"column_id": "C007", "field": "subscriber.subscriber_name"},
                      {"column_id": "C008", "field": "subscriber.plan"}]},
    ],
    "rule_bindings": [
        {"rule_id": "duration_present", "columns": {"call_record.duration_sec": ["C004"]}},
        {"rule_id": "duration_non_negative", "columns": {"call_record.duration_sec": ["C004"]}},
        {"rule_id": "subscriber_exists",
         "columns": {"call_record.subscriber_id": ["C002"], "subscriber.subscriber_id": ["C006"]}},
    ],
    "decisions": [
        {"id": "D01", "kind": "date_format", "summary": "Call start uses one timestamp format",
         "chosen": FMT, "alternatives": [], "evidence_kind": "declared_in_data",
         "evidence_refs": ["C003", f"value:C003={FMT}"]},
        {"id": "D02", "kind": "timestamp_semantics", "summary": "Call start marks the start of the call",
         "chosen": "call_start is the start", "alternatives": ["call_start is the end"],
         "evidence_kind": "inferred", "evidence_refs": ["C003"]},
        {"id": "D03", "kind": "reference_binding", "summary": "Calls belong to known subscribers",
         "chosen": "call_record.subscriber_id references subscriber.subscriber_id", "alternatives": [],
         "evidence_kind": "stated_in_domain_brief", "evidence_refs": [f'"{BRIEF_QUOTE}"']},
    ],
}


def plan(mutate=None) -> dict[str, Any]:
    out = copy.deepcopy(PLAN)
    if mutate:
        mutate(out)
    return out


def final(output: dict[str, Any]) -> dict[str, Any]:
    return {"action": "final", "output": output}


@pytest.fixture
def setup(make_telecom_profile, telecom_settings, telecom_gate):
    profile = make_telecom_profile().profile
    roles = {("calls.csv", "call_id"): "entity_id", ("calls.csv", "subscriber_id"): "reference_key",
             ("calls.csv", "call_start"): "event_timestamp", ("calls.csv", "duration_sec"): "measurement",
             ("calls.csv", "exported_at"): "other", ("subscribers.csv", "subscriber_id"): "entity_id",
             ("subscribers.csv", "subscriber_name"): "personal_data", ("subscribers.csv", "plan"): "status"}
    findings = {"column_roles": [{"source_file": f, "table": "data", "column": c, "inferred_role": r, "rationale": "x"}
                                 for (f, c), r in roles.items()],
                "findings": [{"signal_ids": ["S001"], "source_file": "calls.csv", "table": "data",
                              "column": "call_start", "issue_type": "invalid_dates", "evidence": "1 bad date",
                              "proposed_treatment": "quarantine", "severity": "medium"}],
                "dismissed_signals": []}
    folder = telecom_settings.storage_root / "findings" / "run_id=run_t"
    folder.mkdir(parents=True)
    (folder / "findings.json").write_text(json.dumps(findings))
    pack = load_rule_pack(telecom_settings.project_root / "rulepacks" / "telecom_min")

    def build(*replies: Any) -> tuple[GuardedLLM, ScriptedResponses, FakeOps]:
        fake, ops = ScriptedResponses(list(replies)), FakeOps()
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return llm, fake, ops

    return profile, pack, build, telecom_settings


def findings_of(setup) -> dict[str, Any]:
    return json.loads((setup[3].storage_root / "findings" / "run_id=run_t" / "findings.json").read_text())


def problems(setup, mutate, pack=None) -> str:
    profile, default_pack, _, _ = setup
    return "; ".join(validate_plan(PlannerOutput.model_validate(plan(mutate)), profile, pack or default_pack,
                                   findings_of(setup)))


def test_valid_plan_has_no_problems(setup) -> None:
    assert problems(setup, None) == ""


def test_unknown_ids_and_fields_are_rejected(setup) -> None:
    def mutate(p):
        p["sources"][0]["mappings"][0]["column_id"] = "C999"
        p["sources"][1]["mappings"][2]["field"] = "subscriber.ghost"
    text = problems(setup, mutate)
    assert "unknown column_id 'C999'" in text and "valid column ids are C001..C008" in text
    assert "'subscriber.ghost' is not a field of entity subscriber" in text


def test_unmapped_field_with_a_candidate_column_is_rejected_unless_absent_or_optional(setup) -> None:
    def drop(p):
        del p["sources"][1]["mappings"][2]
    assert "map these fields" in problems(setup, drop) and (
        "subscriber.plan (unmapped column(s) with role status: C008)" in problems(setup, drop))

    def declare_absent(p):
        drop(p)
        p["sources"][1]["absent_fields"] = ["subscriber.plan"]
    assert problems(setup, declare_absent) == ""

    pack = setup[1].model_copy(deep=True)
    pack.entities["subscriber"].fields["plan"] = pack.entities["subscriber"].fields["plan"].model_copy(
        update={"optional": True})
    assert problems(setup, drop, pack) == ""


def test_field_without_any_candidate_column_is_marked_absent_by_code(setup) -> None:
    profile, pack, _, _ = setup
    output = PlannerOutput.model_validate(plan(lambda p: p["sources"][1]["mappings"].pop(2)))
    assert validate_plan(output, profile, pack) == []  # no roles known: nothing can supply the field
    spec = build_spec(output, "run_t", pack, profile)
    assert spec.sources[1].absent_fields == ["subscriber.plan"]
    assert spec.sources[0].absent_fields == []


def test_planner_answers_without_decision_ids_and_links_by_column_and_kind(setup) -> None:
    from pipelineiq.spec import Transformation, linked_decision
    out = PlannerOutput.model_validate(plan())
    t = Transformation.model_validate({"op": "parse_datetime", "column_id": "C003", "format": FMT, "decision_id": "D09"})
    assert not hasattr(t, "decision_id")
    assert linked_decision(out.decisions, t).id == "D01"  # date_format decision citing C003
    shift = Transformation(op="shift_interval", column_id="C003", minutes=-30)
    assert linked_decision(out.decisions, shift).id == "D02"  # timestamp_semantics decision citing C003
    assert linked_decision(out.decisions, Transformation(op="shift_interval", column_id="C004", minutes=-30)) is None


def test_unbound_rule_and_bad_binding_are_rejected(setup) -> None:
    assert "add an entry for rule subscriber_exists with columns" in problems(
        setup, lambda p: p["rule_bindings"].pop())

    def bad(p):
        p["rule_bindings"][0]["columns"]["call_record.duration_sec"] = ["C003"]
    assert "C003 is not mapped to call_record.duration_sec; use one of ['C004']" in problems(setup, bad)

    def missing_ref_side(p):
        p["rule_bindings"][2]["columns"].pop("subscriber.subscriber_id")
    assert "add columns for subscriber.subscriber_id" in problems(setup, missing_ref_side)


def test_datetime_format_must_be_detected_for_the_column(setup) -> None:
    def mutate(p):
        p["sources"][0]["transformations"][2]["format"] = "%d/%m/%Y"
    assert "set format to one of the formats detected for C003" in problems(setup, mutate)


def test_shift_interval_needs_a_pack_interval_and_minutes(setup) -> None:
    def mutate(p):
        p["sources"][0]["transformations"].append({"op": "shift_interval", "column_id": "C003", "minutes": -30})
    assert "remove it; the rule pack declares no interval_minutes" in problems(setup, mutate)
    with pytest.raises(ValueError, match="needs"):
        PlannerOutput.model_validate(plan(lambda p: p["sources"][0]["transformations"].append(
            {"op": "shift_interval", "column_id": "C003"})))


def test_shift_interval_must_be_a_multiple_of_the_interval(setup) -> None:
    profile, pack, _, _ = setup
    pack = pack.model_copy(update={"conventions": [Convention(id="grain", description="x", params={"interval_minutes": 30})]})

    def shift(minutes):
        def mutate(p):
            p["sources"][0]["transformations"].append(
                {"op": "shift_interval", "column_id": "C003", "minutes": minutes})
        return PlannerOutput.model_validate(plan(mutate))

    assert validate_plan(shift(-30), profile, pack) == []
    assert any("non-zero multiple of 30" in x for x in validate_plan(shift(-20), profile, pack))
    missing = plan(lambda p: (p["sources"][0]["transformations"].append(
        {"op": "shift_interval", "column_id": "C003", "minutes": -30}), p["decisions"].pop(1)))
    assert any("add a timestamp_semantics decision with C003" in x
               for x in validate_plan(PlannerOutput.model_validate(missing), profile, pack))


def test_unit_convert_is_linked_to_a_unit_decision_by_column(setup) -> None:
    def convert(kind="stated_in_domain_brief", refs=None, source=None, decision=True):
        def mutate(p):
            if decision:
                p["decisions"].append({"id": "D04", "kind": "unit_handling", "summary": "s", "chosen": "c",
                                       "evidence_kind": kind, "evidence_refs": refs or ["C004", f'"{BRIEF_QUOTE}"']})
            p["sources"][0]["transformations"].append(
                {"op": "unit_convert", "column_id": "C004", "factor": 0.001, "unit_source": source})
        return mutate
    assert "add a unit_handling decision with C004" in problems(setup, convert(decision=False))
    assert "cannot be declared_in_data" in problems(setup, convert("declared_in_data", ["C004", "value:C004=30"]))
    assert "unit_source 'C777' is unknown" in problems(setup, convert(source="C777"))
    assert problems(setup, convert()) == ""
    # a decision citing only the declaring column also links
    assert problems(setup, convert("declared_in_data", ["C005", "value:C005=2024-05-02"], source="C005")) == ""


def test_shift_without_a_timestamp_decision_citing_its_column_is_rejected(setup) -> None:
    def mutate(p):
        p["sources"][0]["transformations"].append({"op": "shift_interval", "column_id": "C003", "minutes": -30})
        p["decisions"][1]["evidence_refs"] = ["C002"]
    assert "add a timestamp_semantics decision with C003 in evidence_refs" in problems(setup, mutate)


def test_evidence_is_checked_against_brief_and_profile(setup) -> None:
    def quote(p):
        p["decisions"][2]["evidence_refs"] = ['"Calls always belong to a subscriber."']
    assert "is not in the domain brief, the rule pack file or the rule pack summary" in problems(setup, quote)

    def value(p):
        p["decisions"][0]["evidence_refs"] = ["value:C003=%d/%m/%Y"]
    assert "does not occur in the profile of C003" in problems(setup, value)

    def undeclared(p):
        p["decisions"][0]["evidence_refs"] = ["C003"]
    assert "declared_in_data needs a value" in problems(setup, undeclared)

    def unquoted(p):
        p["decisions"][2]["evidence_refs"] = ["C002"]
    assert "stated_in_domain_brief needs a verbatim quote" in problems(setup, unquoted)

    def ghost(p):
        p["decisions"][1]["evidence_refs"] = ["C555", "S999", "nonsense"]
    text = problems(setup, ghost)
    assert "unknown column id 'C555'" in text and "unknown signal id 'S999'" in text and "unrecognised" in text


def test_tools_serve_findings_rule_pack_and_logical_fields(setup) -> None:
    profile, pack, _, settings = setup
    findings = json.loads((settings.storage_root / "findings" / "run_id=run_t" / "findings.json").read_text())
    tools = PlannerTools(profile, findings, pack)
    assert tools.get_findings()["findings"][0]["id"] == "C003"
    assert tools.get_rule_pack_section("rules")[0]["id"] == "duration_present"
    assert "call_record.call_start event_timestamp timestamp" in tools.list_logical_fields()
    with pytest.raises(ValueError, match="unknown section"):
        tools.get_rule_pack_section("nope")
    assert {"get_findings", "get_rule_pack_section", "list_logical_fields", "get_relationships"} <= set(
        tools.registry().names())


def test_full_plan_on_the_telecom_fixture(setup) -> None:
    profile, pack, build, settings = setup
    llm, fake, ops = build(
        {"action": "tool", "tool": "get_findings", "args": {}},
        {"action": "tool", "tool": "get_rule_pack_section", "args": {"name": "rules"}},
        final(plan()),
    )
    result = run_planner_agent(llm, settings, "run_t")
    assert result.steps == 3
    first = fake.calls[0]["input"]
    assert "call_record.call_start event_timestamp timestamp" in first and "duration_present" in first
    assert "C004 duration_sec number role=measurement" in first and "invalid_dates C003" in first
    assert "Ann Lee" not in "".join(c["input"] for c in fake.calls)

    by_id = {d.id: d for d in result.spec.decisions}
    assert by_id["D01"].tier.value == "HIGH" and by_id["D01"].coverage == pytest.approx(23 / 24, abs=1e-5)
    assert not by_id["D01"].approval_required
    assert by_id["D02"].tier.value == "LOW" and by_id["D02"].approval_required  # inferred + policy
    assert by_id["D03"].tier.value == "MEDIUM" and not by_id["D03"].approval_required
    assert result.approval_ids == {"D02": 1} and ops.approvals[1]["status"] == "pending"
    assert result.spec.targets == ["call_record", "subscriber"]

    saved = json.loads(result.spec_path.read_text())
    mapping = saved["sources"][0]["mappings"][0]
    assert mapping["column"] == "subscriber_id" and saved["sources"][0]["source_file"] == "calls.csv"
    assert saved["rule_bindings"][2]["column_names"]["subscriber.subscriber_id"] == ["subscribers.csv/data.subscriber_id"]
    assert ops.actions[-1][1] == "save_spec"


def test_invalid_plan_is_rejected_then_recovers(setup) -> None:
    _, _, build, settings = setup
    bad = plan(lambda p: p["rule_bindings"].pop())
    llm, fake, _ = build(final(bad), final(plan()))
    assert run_planner_agent(llm, settings, "run_t").steps == 2
    assert "rule subscriber_exists" in fake.calls[1]["input"]


def test_persistent_bad_plan_writes_no_spec_but_a_debug_transcript(setup) -> None:
    _, _, build, settings = setup
    bad = plan(lambda p: p["rule_bindings"].pop())
    llm, _, ops = build(final(bad), final(bad))
    with pytest.raises(AgentOutputError) as info:
        run_planner_agent(llm, settings, "run_t")
    assert not (settings.storage_root / "spec").exists() and ops.approvals == {}
    assert info.value.debug_path is not None  # type: ignore[attr-defined]


def test_build_spec_resolves_inventory(setup) -> None:
    profile, pack, _, _ = setup
    spec = build_spec(PlannerOutput.model_validate(plan()), "run_t", pack, profile)
    assert spec.rule_pack == "telecom_min" and Inventory(profile).column_id("calls.csv", "data", "call_start") == "C003"


def test_every_mapped_timestamp_needs_a_timestamp_semantics_decision(setup) -> None:
    def mutate(p):
        p["decisions"][1]["kind"] = "field_mapping"
    assert "add a timestamp_semantics decision with C003 in evidence_refs" in problems(setup, mutate)


def test_declared_unit_column_forces_declared_in_data_evidence(setup) -> None:
    profile, pack, _, _ = setup
    unit_pack = pack.model_copy(deep=True)
    unit_pack.entities["call_record"].fields["duration_unit"] = unit_pack.entities["call_record"].fields[
        "duration_sec"].model_copy(update={"role": FieldRole.UNIT})

    def with_unit(evidence_kind, refs):
        def mutate(p):
            src = p["sources"][0]
            src["mappings"].append({"column_id": "C001", "field": "call_record.duration_unit"})
            p["decisions"].append({"id": "D04", "kind": "unit_handling", "summary": "unit", "chosen": "seconds",
                                   "evidence_kind": evidence_kind, "evidence_refs": refs})
        return PlannerOutput.model_validate(plan(mutate))

    wrong = validate_plan(with_unit("inferred", ["C001"]), profile, unit_pack, findings_of(setup))
    assert any("because C001 declares the unit" in x and "declared_in_data" in x for x in wrong)
    assert validate_plan(with_unit("declared_in_data", ["C001", "value:C001=C001"]), profile, unit_pack, findings_of(setup)) == []


def test_declared_timestamp_basis_column_forces_declared_in_data(setup) -> None:
    profile, pack, _, _ = setup
    profile = copy.deepcopy(profile)
    basis = profile["files"][0]["tables"]["data"]["columns"]["exported_at"]
    basis.update(distinct_count=1, top_values=[{"value": "interval start", "count": 24}])

    def decision(kind, refs):
        def mutate(p):
            p["decisions"][1].update(evidence_kind=kind, evidence_refs=refs)
        return PlannerOutput.model_validate(plan(mutate))

    bad = validate_plan(decision("inferred", ["C003"]), profile, pack, findings_of(setup))
    assert any("C005 declares the timestamp basis" in x for x in bad)
    assert validate_plan(decision("declared_in_data", ["C003", "value:C005=interval start"]), profile, pack, findings_of(setup)) == []


def test_pack_default_unit_requires_an_approved_style_decision_for_sources_without_a_unit_column(setup) -> None:
    profile, pack, _, _ = setup
    unit_pack = pack.model_copy(deep=True, update={"default_unit": "sec"})
    unit_pack.entities["call_record"].fields["duration_unit"] = unit_pack.entities["call_record"].fields[
        "duration_sec"].model_copy(update={"role": FieldRole.UNIT, "optional": True})
    text = problems(setup, None, unit_pack)
    assert ("no column declares the unit (call_record.duration_unit is absent); add a unit_handling decision "
            "choosing the pack default unit sec") in text and "T01" in text

    def decided(p):
        p["decisions"].append({"id": "D04", "kind": "unit_handling", "summary": "assume the default unit",
                               "chosen": "sec", "evidence_kind": "stated_in_domain_brief",
                               "evidence_refs": ["T01", f'"{BRIEF_QUOTE}"']})
    assert problems(setup, decided, unit_pack) == ""


def test_retries_continue_while_errors_shrink_and_stop_when_they_do_not(setup) -> None:
    _, _, build, settings = setup
    two = plan(lambda p: (p["rule_bindings"].pop(), p["rule_bindings"].pop()))
    one = plan(lambda p: p["rule_bindings"].pop())
    llm, fake, _ = build(final(two), final(one), final(plan()))
    assert run_planner_agent(llm, settings, "run_t").steps == 3
    llm, fake, _ = build(final(one), final(one), final(plan()))
    with pytest.raises(AgentOutputError):
        run_planner_agent(llm, settings, "run_t")
    assert len(fake.calls) == 2  # second list was not shorter: no third attempt


def test_goal_carries_everything_needed_for_mappings(setup) -> None:
    _, _, build, settings = setup
    llm, fake, _ = build(final(plan()))
    assert run_planner_agent(llm, settings, "run_t").steps == 1
    goal = fake.calls[0]["input"]
    assert "C003 call_start timestamp role=event_timestamp  formats=" in goal and "%Y-%m-%d %H:%M:%S%.f" in goal
    assert "# Signals" in goal and "# Relationships" in goal and "C002 -> C006" in goal
    assert "Pack default unit (for sources without a unit column): none" in goal


def test_basis_words_match_snake_case_values() -> None:
    from pipelineiq.agents.planner_agent import _BASIS_WORDS
    assert all(_BASIS_WORDS.search(v) for v in ("interval_start", "interval end", "START", "period-ending"))
    assert not any(_BASIS_WORDS.search(v) for v in ("restart_count", "friend", "kWh"))


def test_quotes_are_normalised_and_may_come_from_brief_rule_pack_file_or_summary(setup) -> None:
    def quoted(ref):
        return lambda p: p["decisions"][2].update(evidence_refs=[ref])
    sentence = "every   call must belong to a KNOWN subscriber."
    for ref in (f'"{sentence}"', f'""{sentence}""', f'  "{sentence}"  ', f"“{sentence}”",
                '"Pack default unit (for sources without a unit column): none"',  # line built into the goal
                '"Reason codes: MISSING_DURATION, NEGATIVE_DURATION, UNKNOWN_SUBSCRIBER"',
                '"NEGATIVE_DURATION, action: QUARANTINE"',  # from rule_pack.yaml
                ):
        assert problems(setup, quoted(ref)) == "", ref
    assert "is not in the domain brief" in problems(setup, quoted('"Pack default unit: kWh"'))


def test_pack_text_reaches_the_model_unmasked_but_data_stays_masked(setup, monkeypatch) -> None:
    profile, pack, build, settings = setup
    brief = pack.domain_brief
    pack_with_name = pack.model_copy(update={"domain_brief": brief + "\nContact Ann Lee for questions.\n"})
    monkeypatch.setattr("pipelineiq.agents.planner_agent.load_rule_pack", lambda _: pack_with_name)
    llm, fake, ops = build(final(plan()))
    run_planner_agent(llm, settings, "run_t")
    sent = fake.calls[0]["input"]
    assert "Contact Ann Lee for questions." in sent  # trusted static brief is untouched
    assert ops.trusted_flags[0] is True
    assert "TRUSTEDBLOCK" not in sent and "Pack default unit (for sources without a unit column): none" in sent
