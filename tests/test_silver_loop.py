from types import SimpleNamespace
from typing import Any

import pyarrow.parquet as pq
import pytest
import silver_samples as samples
from conftest import FakeOps
from silver_support import RUN_CTX, oracle_tables, silver_refs, telecom_spec
from test_agent_loop import ScriptedResponses
from test_bronze_loop import CREDS, code_reply, reply_tests

from pipelineiq.agents.agent_spec import load_agent_spec
from pipelineiq.agents.silver_agents import SilverCodeGeneratorAgent, SilverHealerAgent, SilverTestGeneratorAgent
from pipelineiq.codegen.registry import Registry
from pipelineiq.codegen.silver_loop import MAX_HEAL, SilverContext, failure_signature, run_entity, summary_line
from pipelineiq.codegen.silver_plan import build_silver_plans, plan_fingerprint
from pipelineiq.codegen.silver_prepare import prepare_inputs
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.llm import LLMClient
from pipelineiq.rulepack import load_rule_pack


@pytest.fixture
def env(make_telecom_profile, telecom_settings, telecom_gate):
    profile = make_telecom_profile().profile
    ops = FakeOps()
    pack = load_rule_pack(telecom_settings.project_root / "rulepacks" / "telecom_min")
    plans = build_silver_plans(telecom_spec(), pack, profile)
    bronze = oracle_tables()
    inputs = {e: prepare_inputs(p, {s["table_id"]: bronze[s["table_id"]] for s in p["sources"]}, telecom_gate)
              for e, p in plans.items()}
    known = silver_refs(plans, "subscriber", {"subscriber_id": [f"S00{i}" for i in range(1, 7)]})

    def build(*replies: Any):
        fake = ScriptedResponses(list(replies))
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        ctx = SilverContext(telecom_settings, "run_t", profile, lambda: llm, ops, Registry(telecom_settings.storage_root))
        return ctx, fake

    return SimpleNamespace(build=build, ops=ops, plans=plans, inputs=inputs, known=known, settings=telecom_settings,
                           profile=profile, gate=telecom_gate)


def run_calls(env, *replies):
    ctx, fake = env.build(*replies)
    res = run_entity(ctx, env.plans["call_record"], env.inputs["call_record"], {"subscriber": env.known})
    return ctx, fake, res


def test_agent_definitions_load_and_match_their_output_models() -> None:
    for name, cls in (("silver_code_generator", SilverCodeGeneratorAgent), ("silver_test_generator", SilverTestGeneratorAgent),
                      ("silver_healer", SilverHealerAgent)):
        assert load_agent_spec(name).output_model == cls.output_model.__name__
    assert load_agent_spec("silver_test_generator").allowed_tools == () and load_agent_spec("silver_healer").allowed_tools == ()


def test_pass_first_time_and_outputs_are_written(env) -> None:
    ctx, fake, res = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    assert res.status == "passed" and res.attempts == 0 and res.llm_calls == 2 and res.tokens == 20
    assert (res.input_rows, res.silver_rows, res.quarantine_rows) == (24, 22, 2)
    assert res.silver_path == env.settings.storage_root / "silver" / "run_id=run_t" / "call_record.parquet"
    assert res.quarantine_path == env.settings.storage_root / "quarantine" / "run_id=run_t" / "call_record.parquet"
    quarantine = {r["record_ref"]: r for r in pq.read_table(res.quarantine_path).to_pylist()}
    assert {r["reason_code"] for r in quarantine.values()} == {"MISSING_DURATION", "NEGATIVE_DURATION"}
    missing = quarantine["calls.csv|row=23"]  # S999 is unknown too: ONE primary reason, every fired rule listed
    assert missing["reason_code"] == "MISSING_DURATION"
    assert missing["rule_ids"] == ["duration_present", "subscriber_exists"]
    silver = pq.read_table(res.silver_path)
    assert silver.column_names[:3] == ["record_ref", "source_table", "subscriber_id"]
    assert silver.column("duration_sec")[0].as_py() == 30.0  # " 30 " trimmed and cast
    version = ctx.registry.approved(plan_fingerprint(env.plans["call_record"]))
    assert version.status == "tests_passed" and version.meta["kind"] == "silver" and version.meta["table_id"] == "call_record"
    assert ("silver_loop", "silver_written") in [(a, b) for a, b, _, _ in env.ops.actions]
    assert env.ops.approvals == {}


def test_cross_table_rule_uses_the_reference_tables_given_at_run_time(env) -> None:
    only_s001 = silver_refs(env.plans, "subscriber", {"subscriber_id": ["S001"]})
    ctx, fake = env.build(code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    res = run_entity(ctx, env.plans["call_record"], env.inputs["call_record"], {"subscriber": only_s001})
    assert res.status == "passed"
    unknown = [r for r in pq.read_table(res.quarantine_path).to_pylist() if r["reason_code"] == "UNKNOWN_SUBSCRIBER"]
    assert len(unknown) == 17 and all(r["rule_ids"] == ["subscriber_exists"] for r in unknown)
    assert res.silver_rows == 5  # the valid calls of S001: C001, C006, C011, C016, C021


def test_blindness_each_agent_only_sees_its_own_inputs(env) -> None:
    ctx, fake, _ = run_calls(env, code_reply(samples.DROPS_A_RECORD), reply_tests(samples.GOOD_TESTS),
                             code_reply(samples.GOOD_CODE))
    generator, tester, healer = (c["input"] for c in fake.calls)
    assert "def test_" not in generator and "assert " not in generator
    assert "pa.Table.from_pylist" not in tester and "silver.equals" not in tester
    assert "def test_" not in healer and "pa.Table.from_pylist" in healer and "Platform gate failures" in healer
    everything = "".join(c["input"] + c["instructions"] for c in fake.calls)
    for value in ("Ann Lee", "Bob Ray", "2024-05-01 08:03:00"):
        assert value not in everything
    assert "ground_truth" not in everything
    assert all(flag for (agent, _, _), flag in zip(env.ops.prompts, env.ops.trusted_flags, strict=True)
               if agent.startswith("silver_"))


def test_conservation_violation_is_detected_and_healed(env) -> None:
    ctx, fake, res = run_calls(env, code_reply(samples.DROPS_A_RECORD), reply_tests(samples.GOOD_TESTS),
                               code_reply(samples.GOOD_CODE))
    assert res.status == "passed" and res.attempts == 1 and res.llm_calls == 3 and res.silver_rows == 22
    diagnosis = fake.calls[2]["input"]
    assert "input records are in neither silver nor quarantine" in diagnosis
    versions = ctx.registry.versions(plan_fingerprint(env.plans["call_record"]))
    assert [(v.number, v.meta["attempt"], v.meta["parent_version"], v.status) for v in versions] == [
        (1, 0, None, "generated"), (2, 1, 1, "tests_passed")]
    assert env.ops.approvals == {}


@pytest.mark.parametrize("code, fragment", [
    (samples.WRONG_PRECEDENCE, "primary reason_code"),
    (samples.ADDS_A_FLAG, "silver rows carry flags that do not apply"),
    (samples.WRONG_TYPE, "silver schema differs from plan"),
    (samples.USES_OPEN, "[path]"),
    (samples.CRASHES, "Transform failed in the sandbox"),
])
def test_platform_gates_and_static_checks_feed_the_healer(env, code, fragment) -> None:
    ctx, fake, res = run_calls(env, code_reply(code), reply_tests(samples.GOOD_TESTS), code_reply(samples.GOOD_CODE))
    assert res.status == "passed" and res.attempts == 1
    assert fragment in fake.calls[2]["input"]


def test_three_failed_heals_open_an_approval_request_and_stop(env) -> None:
    bad = code_reply(samples.DROPS_A_RECORD)
    ctx, fake, res = run_calls(env, bad, reply_tests(samples.GOOD_TESTS), bad, bad, bad)
    assert res.status == "failed" and res.attempts == MAX_HEAL == 3 and res.llm_calls == 5
    assert res.silver_path is None and not (env.settings.storage_root / "silver" / "run_id=run_t" / "call_record.parquet").exists()
    request = env.ops.approvals[res.approval_id]
    assert request["decision_id"] == "SILVER_call_record" and request["status"] == "pending"
    assert request["summary"].startswith("silver_generation_failed: call_record")
    assert request["proposed"]["kind"] == "silver_generation_failed"
    assert "neither silver nor quarantine" in request["evidence"][0]
    assert "review the generated tests (a test may be wrong)" in request["alternatives"]
    versions = ctx.registry.versions(plan_fingerprint(env.plans["call_record"]))
    assert len(versions) == 4 and versions[-1].status == "failed"
    assert ctx.registry.approved(plan_fingerprint(env.plans["call_record"])) is None


def test_the_healer_never_changes_the_tests_even_when_they_are_wrong(env) -> None:
    wrong, good = reply_tests(samples.WRONG_TESTS), code_reply(samples.GOOD_CODE)
    # heal 1 and heal 2 hit the same assertion -> tests regenerated once (still wrong) -> heal 3 -> gate
    ctx, fake, res = run_calls(env, good, wrong, good, good, wrong, good)
    assert res.status == "failed" and res.attempts == 3 and res.llm_calls == 6
    request = env.ops.approvals[res.approval_id]
    assert "Tests failed" in request["evidence"][0]
    tests = {v.tests for v in ctx.registry.versions(plan_fingerprint(env.plans["call_record"]))}
    assert tests == {samples.WRONG_TESTS}  # only the Test Generator ever writes tests; the Healer never does


def test_same_failure_after_two_heals_regenerates_the_tests_once_blind_to_code(env) -> None:
    good = code_reply(samples.GOOD_CODE)
    ctx, fake, res = run_calls(env, good, reply_tests(samples.WRONG_TESTS), good, good, reply_tests(samples.GOOD_TESTS))
    assert res.status == "passed" and res.attempts == 2 and res.llm_calls == 5
    regen = fake.calls[4]["input"]
    assert "same test failed with the same assertion" in regen and "test_wrong" in regen
    assert "pa.Table.from_pylist" not in regen  # the Test Generator still never sees the code
    actions = [(a, d, o) for agent, a, d, o in env.ops.actions if agent == "silver_loop"]
    same = next(d for a, d, _ in actions if a == "same_failure_twice")
    assert same["attempt"] == 2 and "test_wrong" in same["signature"] and "test_silver.py:" in same["signature"]
    assert ("tests_regenerated", True) in [(a, d.get("passed")) for a, d, _ in actions]
    assert ctx.registry.approved(plan_fingerprint(env.plans["call_record"])).tests == samples.GOOD_TESTS


def test_different_failures_do_not_trigger_test_regeneration(env) -> None:
    ctx, fake, res = run_calls(env, code_reply(samples.DROPS_A_RECORD), reply_tests(samples.GOOD_TESTS),
                               code_reply(samples.WRONG_PRECEDENCE), code_reply(samples.GOOD_CODE))
    assert res.status == "passed" and res.attempts == 2 and res.llm_calls == 4
    assert "same_failure_twice" not in [a for _, a, _, _ in env.ops.actions]


def test_failure_signature_names_test_and_assertion_not_values() -> None:
    first = ("Tests failed:\n__ test_dates __\ntest_silver.py:368: in test_dates\n    assert out == expected\n"
             "E   assert None == 1\nFAILED test_silver.py::test_dates - assert None == 1\n")
    second = first.replace("None == 1", "2 == 1")
    assert failure_signature(first) == failure_signature(second) == "test_dates | test_silver.py:368 assert out == expected"
    assert failure_signature("Platform gate failures:\n- x") is None
    assert summary_line(first) == "failing test test_dates: assert None == 1"
    assert summary_line("Platform gate failures:\n- 2 rows break X") == "Platform gate failures: 2 rows break X"


def test_the_gate_summary_names_the_failing_test(env) -> None:
    good = code_reply(samples.GOOD_CODE)
    wrong = reply_tests(samples.WRONG_TESTS)
    ctx, fake, res = run_calls(env, good, wrong, good, good, wrong, good)
    summary = env.ops.approvals[res.approval_id]["summary"]
    assert summary.startswith("silver_generation_failed: call_record (still failing after 3 heal attempts; "
                              "failing test test_wrong")
    bad = code_reply(samples.DROPS_A_RECORD)
    ctx, fake, res = run_calls(env, bad, reply_tests(samples.GOOD_TESTS), bad, bad, bad)
    assert "Platform gate failures: 1 input records are in neither" in env.ops.approvals[res.approval_id]["summary"]


def test_a_passing_entity_closes_its_stale_pending_gate(env) -> None:
    stale = env.ops.create_approval_request("dsn", "run_t", "SILVER_call_record", "silver_generation_failed: old",
                                            [], {}, [])
    other = env.ops.create_approval_request("dsn", "run_t", "SILVER_subscriber", "still open", [], {}, [])
    ctx, fake, res = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    assert res.status == "passed" and stale not in env.ops.approvals and other in env.ops.approvals
    closed = [d for _, a, d, _ in env.ops.actions if a == "stale_gate_closed"]
    assert closed == [{"entity": "call_record", "approval_id": stale, "summary": "silver_generation_failed: old"}]
    # also on a registry reuse (the case of entities that passed in a later run)
    again = env.ops.create_approval_request("dsn", "run_t", "SILVER_call_record", "older", [], {}, [])
    ctx2, _ = env.build()
    assert run_entity(ctx2, env.plans["call_record"], env.inputs["call_record"], {"subscriber": env.known}).status == "reused"
    assert again not in env.ops.approvals


def test_weak_tests_are_rejected_and_regenerated_once(env) -> None:
    ctx, fake, res = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.WEAK_TESTS),
                               reply_tests(samples.GOOD_TESTS))
    assert res.status == "passed" and res.attempts == 0 and res.llm_calls == 3
    assert "PASSED on an output from which one record had been removed" in fake.calls[2]["input"]
    version = ctx.registry.approved(plan_fingerprint(env.plans["call_record"]))
    assert version.tests == samples.GOOD_TESTS


def test_weak_tests_twice_stop_the_entity(env) -> None:
    ctx, fake, res = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.WEAK_TESTS),
                               reply_tests(samples.WEAK_TESTS))
    assert res.status == "failed" and "too weak" in env.ops.approvals[res.approval_id]["summary"]


def test_invalid_test_code_is_rejected_by_the_agent_before_it_is_used(env) -> None:
    bad_tests = "import os\n\ndef test_x(inputs, plan, silver, quarantine, silver_rerun):\n    assert os.getcwd()\n"
    ctx, fake, res = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(bad_tests), reply_tests(samples.GOOD_TESTS))
    assert res.status == "passed" and "import" in fake.calls[2]["input"]


def test_second_run_reuses_the_registry_with_zero_llm_calls(env) -> None:
    ctx, _, first = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    assert first.status == "passed"

    def no_llm() -> GuardedLLM:
        raise AssertionError("the LLM must not be created or called on a registry hit")

    again = SilverContext(env.settings, "run_t", env.profile, no_llm, env.ops, Registry(env.settings.storage_root))
    second = run_entity(again, env.plans["call_record"], env.inputs["call_record"], {"subscriber": env.known})
    assert second.status == "reused" and second.llm_calls == 0 and second.tokens == 0
    assert (second.silver_rows, second.quarantine_rows) == (first.silver_rows, first.quarantine_rows)
    assert second.version == first.version


def test_reuse_that_no_longer_passes_is_healed(env) -> None:
    ctx, _, _ = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    fp = plan_fingerprint(env.plans["call_record"])
    broken = ctx.registry.add(fp, samples.DROPS_A_RECORD, samples.GOOD_TESTS, 0, None, kind="silver")
    ctx.registry.set_status(broken, "tests_passed")
    ctx2, fake = env.build(code_reply(samples.GOOD_CODE))
    res = run_entity(ctx2, env.plans["call_record"], env.inputs["call_record"], {"subscriber": env.known})
    assert res.status == "passed" and res.attempts == 1 and res.llm_calls == 1 and res.version == broken.number + 1


def test_swapping_the_rule_pack_changes_the_behaviour_without_touching_src(env, tmp_path) -> None:
    """The same generic transform and the same loop run a different pack: only the plan (from the pack) differs."""
    import shutil

    pack_dir = tmp_path / "rulepacks" / "telecom_min"
    shutil.copytree(env.settings.project_root / "rulepacks" / "telecom_min", pack_dir)
    text = (pack_dir / "rule_pack.yaml").read_text()
    stricter = text.replace("min: 0,", "min: 40,")  # calls shorter than 40 s are now invalid
    assert stricter != text
    (pack_dir / "rule_pack.yaml").write_text(stricter)
    plans = build_silver_plans(telecom_spec(), load_rule_pack(pack_dir), env.profile)
    assert plan_fingerprint(plans["call_record"]) != plan_fingerprint(env.plans["call_record"])
    bronze = oracle_tables()
    inputs = prepare_inputs(plans["call_record"], {"T01": bronze["T01"]}, env.gate)
    ctx, fake = env.build(code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    res = run_entity(ctx, plans["call_record"], inputs, {"subscriber": env.known})
    assert res.status == "passed" and (res.silver_rows, res.quarantine_rows) == (11, 13)  # was (22, 2)
    assert RUN_CTX["run_id"] == "run_t"


# ---- evolution: a changed plan starts from the previous approved version ------------------------------------------

def _changed_plan(env):
    """The same entity under a different plan (one rule fewer), so its fingerprint differs from the first run's."""
    pack = load_rule_pack(env.settings.project_root / "rulepacks" / "telecom_min")
    plans = build_silver_plans(telecom_spec(rules=("duration_present", "duration_non_negative")), pack, env.profile)
    assert plan_fingerprint(plans["call_record"]) != plan_fingerprint(env.plans["call_record"])
    return plans["call_record"]


def test_a_changed_plan_evolves_the_previous_code_with_new_blind_tests(env) -> None:
    ctx, _, first = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    plan = _changed_plan(env)
    ctx2, fake = env.build(reply_tests(samples.GOOD_TESTS))
    res = run_entity(ctx2, plan, env.inputs["call_record"], {"subscriber": env.known})
    assert res.status == "evolved" and res.llm_calls == 1 and res.attempts == 0
    assert "def _timestamps" not in fake.calls[0]["input"]  # the test generator never sees code
    actions = [a for _, a, _, _ in env.ops.actions]
    assert actions.count("generate_code") == 1 and "evolve_start" in actions
    version = ctx2.registry.approved(plan_fingerprint(plan))
    assert version.meta["mode"] == "evolved" and version.meta["parent_fingerprint"] == plan_fingerprint(env.plans["call_record"])
    assert version.meta["logical_id"] == "call_record" and version.meta["uses"] == {"run_t": "evolved"}
    assert (version.path / "code.diff").is_file()

    def no_llm() -> GuardedLLM:
        raise AssertionError("no LLM call is allowed on a registry hit")

    again = SilverContext(env.settings, "run_t", env.profile, no_llm, env.ops, Registry(env.settings.storage_root))
    assert run_entity(again, plan, env.inputs["call_record"], {"subscriber": env.known}).status == "reused"


def test_silver_evolution_heals_the_previous_code(env) -> None:
    ctx, _, _ = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    plan = _changed_plan(env)
    parent = ctx.registry.approved(plan_fingerprint(env.plans["call_record"]))
    ctx.registry.set_status(ctx.registry.add(plan_fingerprint(env.plans["call_record"]), samples.DROPS_A_RECORD, samples.GOOD_TESTS, 0,
                                             None, table_id="call_record", kind="silver", logical_id="call_record"), "tests_passed")
    assert ctx.registry.approved(plan_fingerprint(env.plans["call_record"])).number == parent.number + 1
    ctx2, fake = env.build(reply_tests(samples.GOOD_TESTS), code_reply(samples.GOOD_CODE))
    res = run_entity(ctx2, plan, env.inputs["call_record"], {"subscriber": env.known})
    assert res.status == "evolved" and res.attempts == 1 and res.llm_calls == 2
    assert "Platform gate failures" in fake.calls[1]["input"]
    meta = ctx2.registry.approved(plan_fingerprint(plan)).meta
    assert meta["mode"] == "evolved" and meta["diff_lines"]["added"] + meta["diff_lines"]["removed"] > 0


def test_failed_silver_evolution_falls_back_to_fresh_generation(env) -> None:
    ctx, _, _ = run_calls(env, code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))
    plan = _changed_plan(env)
    fp_old = plan_fingerprint(env.plans["call_record"])
    ctx.registry.set_status(ctx.registry.add(fp_old, samples.DROPS_A_RECORD, samples.GOOD_TESTS, 0, None, table_id="call_record",
                                             kind="silver", logical_id="call_record"), "tests_passed")
    bad = code_reply(samples.DROPS_A_RECORD)
    ctx2, _ = env.build(reply_tests(samples.GOOD_TESTS), bad, bad, bad, code_reply(samples.GOOD_CODE))
    res = run_entity(ctx2, plan, env.inputs["call_record"], {"subscriber": env.known})
    assert res.status == "passed" and res.attempts == 0 and res.llm_calls == 5
    actions = [a for _, a, _, _ in env.ops.actions]
    assert actions.count("heal") == MAX_HEAL and "evolution_failed_fallback" in actions
    meta = ctx2.registry.approved(plan_fingerprint(plan)).meta
    assert meta["mode"] == "generated" and meta["parent_fingerprint"] is None
