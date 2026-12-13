import datetime as dt
from types import SimpleNamespace
from typing import Any

import gold_samples as samples
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import FakeOps
from gold_support import DAY1, DAY2, ROOT, at, inputs_for, timestamp_assignment_pack, world
from test_agent_loop import ScriptedResponses
from test_bronze_loop import CREDS, code_reply, reply_tests

from pipelineiq.agents.agent_spec import load_agent_spec
from pipelineiq.agents.gold_agents import GoldCodeGeneratorAgent, GoldHealerAgent, GoldTestGeneratorAgent
from pipelineiq.codegen.gold_gates import output_problems
from pipelineiq.codegen.gold_loop import GOLD_STAGE
from pipelineiq.codegen.gold_plan import gold_fingerprint
from pipelineiq.codegen.registry import Registry
from pipelineiq.codegen.silver_loop import MAX_HEAL, SilverContext, run_entity
from pipelineiq.codegen.static_check import check_code
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.llm import LLMClient
from pipelineiq.settings import Settings


@pytest.fixture
def env(tmp_path, telecom_gate):
    pack, plans, tables = world()
    ops = FakeOps()
    settings = Settings(project_root=ROOT, storage_root=tmp_path / "lake")

    def build(*replies: Any):
        fake = ScriptedResponses(list(replies))
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        ctx = SilverContext(settings, "run_t", {}, lambda: llm, ops, Registry(settings.storage_root), agent="gold_loop")
        return ctx, fake

    def run(output: str, *replies: Any, data: dict | None = None):
        ctx, fake = build(*replies)
        plan = plans[output]
        res = run_entity(ctx, plan, inputs_for(plan, data or tables), {}, GOLD_STAGE)
        return ctx, fake, res

    return SimpleNamespace(build=build, run=run, ops=ops, plans=plans, tables=tables, settings=settings, pack=pack)


def rows(res) -> list[dict[str, Any]]:
    return pq.read_table(res.outputs["gold"]).to_pylist()


def good(*extra: Any) -> tuple[Any, ...]:
    return (code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS), *extra)


def test_agent_definitions_load_and_match_their_output_models() -> None:
    for name, cls in (("gold_code_generator", GoldCodeGeneratorAgent), ("gold_test_generator", GoldTestGeneratorAgent),
                      ("gold_healer", GoldHealerAgent)):
        assert load_agent_spec(name).output_model == cls.output_model.__name__
    assert load_agent_spec("gold_test_generator").allowed_tools == () and load_agent_spec("gold_healer").allowed_tools == ()
    assert load_agent_spec("gold_code_generator").allowed_tools == ("list_inputs", "get_input_sample")


def test_static_check_knows_the_gold_entry_point_and_imports() -> None:
    assert check_code(samples.GOOD_CODE, gold=True) == []
    assert check_code(samples.GOOD_TESTS, entrypoint=False, tests=True, gold=True) == []
    wrong = samples.GOOD_CODE.replace("def transform_gold(inputs: dict, plan: dict, ctx: dict) -> dict:",
                                      "def transform_gold(inputs, plan) -> dict:")
    assert any(v.rule == "entrypoint" for v in check_code(wrong, gold=True))
    assert any(v.rule == "import" for v in check_code("import os\n" + samples.GOOD_CODE, gold=True))
    assert any(v.rule == "path" for v in check_code(samples.GOOD_CODE + "\nx = open('f').read()\n", gold=True))


def test_daily_consumption_passes_first_time_with_an_incomplete_day(env) -> None:
    ctx, fake, res = env.run("daily_consumption", *good())
    assert res.status == "passed" and res.attempts == 0 and res.llm_calls == 2
    assert res.outputs["gold"] == env.settings.storage_root / "gold" / "run_id=run_t" / "daily_consumption.parquet"
    got = [(r["meter_id"], r["day"], r["total_kwh"], r["intervals_present"], r["intervals_expected"], r["is_complete"])
           for r in rows(res)]
    assert got == [("M1", DAY1, 22.5, 45, 48, False), ("M1", DAY2, 23.5, 47, 48, False),
                   ("M2", DAY1, 24.0, 24, 24, True), ("M2", DAY2, 48.0, 48, 48, True)]  # M2 installed at noon
    version = ctx.registry.approved(gold_fingerprint(env.plans["daily_consumption"]))
    assert version.meta["kind"] == "gold" and version.meta["table_id"] == "daily_consumption"
    assert ("gold_loop", "gold_written") in [(a, b) for a, b, _, _ in env.ops.actions]


def test_daily_charge_prices_versions_time_of_day_and_a_tariff_change_across_days(env) -> None:
    _, _, res = env.run("daily_charge", *good())
    assert res.status == "passed"
    by = {(r["meter_id"], r["day"]): r for r in rows(res)}
    m1d1 = by[("M1", DAY1)]  # 12 off-peak slots at 0.05, 33 peak at 0.10, standing 0.24
    assert m1d1["energy_charge_gbp"] == pytest.approx(1.95) and m1d1["standing_charge_gbp"] == pytest.approx(0.24)
    assert m1d1["charge_gbp"] == pytest.approx(2.19) and m1d1["tariff_codes"] == ["T1"]
    m1d2 = by[("M1", DAY2)]  # the new version of T1: rates and standing charge doubled; 05:00 missing
    assert m1d2["charge_gbp"] == pytest.approx(0.55 + 3.6 + 0.48) and not m1d2["is_complete"]
    m2d1 = by[("M2", DAY1)]  # installed at noon: half the standing charge
    assert m2d1["charge_gbp"] == pytest.approx(2.4 + 0.12) and m2d1["is_complete"]
    m2d2 = by[("M2", DAY2)]  # C2 moved from T1 to T2 at the day boundary
    assert m2d2["tariff_codes"] == ["T2"] and m2d2["charge_gbp"] == pytest.approx(14.4)
    assert m2d2["intervals_priced"] == 48


def test_a_tariff_change_inside_a_day_splits_the_day_by_label(env, tmp_path) -> None:
    pack_dir = timestamp_assignment_pack(tmp_path / "pack")
    _, plans, tables = world(pack_dir, change_at=at(DAY2, 12))
    ctx, fake = env.build(*good())
    plan = plans["daily_charge"]
    res = run_entity(ctx, plan, inputs_for(plan, tables), {}, GOLD_STAGE)
    assert res.status == "passed"
    m2d2 = next(r for r in rows(res) if (r["meter_id"], r["day"]) == ("M2", DAY2))
    assert m2d2["tariff_codes"] == ["T1", "T2"]
    # T1 until noon: 12 off-peak slots at 0.10 + 12 peak at 0.20 + half of 0.48; T2 after noon: 24 slots at 0.30
    assert m2d2["charge_by_tariff_gbp"] == pytest.approx([1.2 + 2.4 + 0.24, 7.2])
    assert m2d2["charge_gbp"] == pytest.approx(11.04)


def test_gap_report_gives_every_missing_slot_exactly_one_reason(env) -> None:
    _, _, res = env.run("gap_report", *good())
    assert res.status == "passed"
    assert [(r["meter_id"], r["interval_start"], r["reason"]) for r in rows(res)] == [
        ("M1", at(DAY1, 10), "QUARANTINED:MISSING_VALUE"),
        ("M1", at(DAY1, 11), "EXPLAINED_BY_EVENT"), ("M1", at(DAY1, 11, 30), "EXPLAINED_BY_EVENT"),
        ("M1", at(DAY2, 5), "UNEXPLAINED")]


def test_a_gate_failure_is_healed(env) -> None:
    _, fake, res = env.run("daily_consumption", code_reply(samples.DROPS_A_DAY), reply_tests(samples.GOOD_TESTS),
                           code_reply(samples.GOOD_CODE))
    assert res.status == "passed" and res.attempts == 1 and res.llm_calls == 3
    healer = fake.calls[2]["input"]
    assert "Platform gate failures" in healer and "one per (key, day)" in healer and "def test_" not in healer


def _execute(code: str, plan: dict, inputs: dict) -> pa.Table:
    namespace: dict[str, Any] = {}
    exec(compile(code, "generated", "exec"), namespace)  # noqa: S102 - test-only, sample code from this repo
    return namespace["transform_gold"](inputs, plan, {"run_id": "run_t"})["gold"]


def test_energy_conservation_and_the_grid_are_platform_gates(env) -> None:
    plan = env.plans["daily_consumption"]
    inputs = inputs_for(plan, env.tables)
    assert output_problems(plan, inputs, _execute(samples.GOOD_CODE, plan, inputs)) == []
    problems = output_problems(plan, inputs, _execute(samples.COUNTS_EVERYTHING, plan, inputs))
    assert len(problems) == 1 and "energy conservation broken for 2 keys" in problems[0]
    problems = output_problems(plan, inputs, _execute(samples.DROPS_A_DAY, plan, inputs))
    assert "one per (key, day)" in problems[0] and "missing" in problems[0]


def test_gap_report_gates_check_the_grid_and_quarantined_reasons(env) -> None:
    plan = env.plans["gap_report"]
    inputs = inputs_for(plan, env.tables)
    gold = _execute(samples.GOOD_CODE, plan, inputs)
    assert output_problems(plan, inputs, gold) == []
    wrong = gold.set_column(3, "reason", pa.array(["UNEXPLAINED", "EXPLAINED_BY_EVENT", "EXPLAINED_BY_EVENT",
                                                   "QUARANTINED:NOT_A_CODE"]))
    problems = output_problems(plan, inputs, wrong)
    assert "2 gap rows break the reason rules" in problems[0]
    assert "a quarantined record (MISSING_VALUE) exists" in problems[0] and "NOT_A_CODE" in problems[0]
    assert "gap rows must be exactly" in output_problems(plan, inputs, gold.slice(1))[0]


def test_the_independent_charge_recheck_catches_what_the_gates_cannot(env) -> None:
    bad = code_reply(samples.NO_WINDOW_RATE)
    _, _, res = env.run("daily_charge", bad, reply_tests(samples.GOOD_TESTS), bad, bad,
                        reply_tests(samples.GOOD_TESTS), bad)  # same failure after two heals: tests regenerated once
    assert res.status == "failed" and res.attempts == MAX_HEAL
    assert "test_charge_independent_recheck" in res.diagnosis
    actions = [b for _, b, _, _ in env.ops.actions]
    assert "same_failure_twice" in actions and "tests_regenerated" in actions


def test_three_failed_heals_open_a_gold_approval_request(env) -> None:
    _, fake, res = env.run("gap_report", code_reply(samples.NOT_PYTHON), reply_tests(samples.GOOD_TESTS),
                           *(code_reply(samples.NOT_PYTHON) for _ in range(MAX_HEAL)))
    assert res.status == "failed" and res.attempts == MAX_HEAL and res.llm_calls == 2 + MAX_HEAL
    request = next(iter(env.ops.approvals.values()))
    assert request["decision_id"] == "GOLD_gap_report" and request["proposed"]["kind"] == "gold_generation_failed"
    assert "Static check violations" in res.diagnosis
    assert not (env.settings.storage_root / "gold" / "run_id=run_t" / "gap_report.parquet").exists()


def test_weak_tests_are_rejected_and_regenerated(env) -> None:
    _, fake, res = env.run("daily_consumption", code_reply(samples.GOOD_CODE), reply_tests(samples.WEAK_TESTS),
                           reply_tests(samples.GOOD_TESTS))
    assert res.status == "passed" and res.llm_calls == 3
    assert "one row had been removed" in fake.calls[2]["input"]


def test_reuse_makes_zero_llm_calls_and_the_same_output(env) -> None:
    _, _, first = env.run("gap_report", *good())

    def forbidden() -> GuardedLLM:
        raise AssertionError("no LLM may be created on reuse")

    ctx = SilverContext(env.settings, "run_t", {}, forbidden, env.ops, Registry(env.settings.storage_root),
                        agent="gold_loop")
    plan = env.plans["gap_report"]
    before = rows(first)
    again = run_entity(ctx, plan, inputs_for(plan, env.tables), {}, GOLD_STAGE)
    assert again.status == "reused" and again.llm_calls == 0 and rows(again) == before


def test_blindness_each_agent_sees_only_its_own_inputs(env) -> None:
    _, fake, _ = env.run("daily_consumption", code_reply(samples.DROPS_A_DAY), reply_tests(samples.GOOD_TESTS),
                         code_reply(samples.GOOD_CODE))
    generator, tester, healer = (c["input"] for c in fake.calls)
    assert "def test_" not in generator and "assert " not in generator
    assert "def transform_gold(inputs: dict, plan: dict, ctx: dict) -> dict:\n" not in tester
    assert "_day_slots" in healer and "def test_" not in healer
    everything = "".join(c["input"] + c["instructions"] for c in fake.calls)
    assert "ground_truth" not in everything and "expected_gold" not in everything


def test_the_code_generator_sample_tool_is_masked(env) -> None:
    probe = {"action": "tool", "tool": "get_input_sample", "args": {"name": "meter_registry", "n": 2}}
    ctx, fake = env.build(probe, *good())
    plan = env.plans["daily_consumption"]
    registry = env.tables["meter_registry"]
    named = registry.set_column(registry.column_names.index("status"), "status",
                                pa.array(["Call Ann Lee", "Call Bob Ray"]))  # personal data where none is expected
    tables = env.tables | {"meter_registry": named}
    res = run_entity(ctx, plan, inputs_for(plan, tables), {}, GOLD_STAGE)
    assert res.status == "passed"
    after_tool = fake.calls[1]["input"]
    assert "M1" in after_tool and "Ann Lee" not in after_tool and "<PERSON>" in after_tool


def test_a_different_gold_definition_runs_on_the_same_engine(tmp_path, telecom_gate) -> None:
    """Telecom: India Standard Time days, an hourly grid, talk time per subscriber; no pricing, no gap report."""
    from pipelineiq.codegen.gold_plan import build_gold_plans, silver_entity_schema
    from pipelineiq.rulepack import load_rule_pack

    pack = load_rule_pack(ROOT / "tests" / "fixtures" / "rulepacks" / "telecom_min")
    plan = build_gold_plans(pack)["daily_talk_time"]
    assert plan["output"][2] == ["total_duration_sec", "double"]

    def silver(entity: str, items: list[dict[str, Any]]) -> pa.Table:
        schema = silver_entity_schema(pack, entity)
        return pa.Table.from_pylist([{f.name: r.get(f.name) for f in schema} | {"record_ref": f"r{i}", "flags": []}
                                     for i, r in enumerate(items)], schema=schema)

    utc = dt.UTC
    calls = [  # 18:30 UTC is midnight in India: the second call opens the next local day
        {"subscriber_id": "S1", "call_start": dt.datetime(2024, 5, 1, 17, 30, tzinfo=utc), "duration_sec": 30.0},
        {"subscriber_id": "S1", "call_start": dt.datetime(2024, 5, 1, 18, 30, tzinfo=utc), "duration_sec": 40.0},
        {"subscriber_id": "S1", "call_start": dt.datetime(2024, 5, 1, 18, 45, tzinfo=utc), "duration_sec": 5.0}]
    inputs = {"call_record": silver("call_record", calls), "subscriber": silver("subscriber", [{"subscriber_id": "S1"}])}
    settings = Settings(project_root=ROOT, storage_root=tmp_path / "lake")
    fake = ScriptedResponses(list(good()))
    ops = FakeOps()
    llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
    ctx = SilverContext(settings, "run_t", {}, lambda: llm, ops, Registry(settings.storage_root), agent="gold_loop")
    res = run_entity(ctx, plan, inputs, {}, GOLD_STAGE)
    assert res.status == "passed"
    got = [(r["day"], r["total_duration_sec"], r["intervals_present"], r["intervals_expected"]) for r in rows(res)]
    # the 18:45 call is not on the hourly grid (India is UTC+5:30): it counts nowhere and the reconciliation reports it
    assert got == [(dt.date(2024, 5, 1), 30.0, 1, 24), (dt.date(2024, 5, 2), 40.0, 1, 24)]
