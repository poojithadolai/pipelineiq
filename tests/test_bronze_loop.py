import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow.parquet as pq
import pytest
from codegen_samples import (
    DROPS_LAST_ROW,
    GOOD_CODE,
    GOOD_TESTS,
    SYNTAX_ERROR,
    TRIMS_VALUES,
    USES_OS,
    WRONG_TESTS,
)
from conftest import FakeOps
from test_agent_loop import ScriptedResponses

from pipelineiq.agents.agent_spec import load_agent_spec
from pipelineiq.agents.codegen_agents import CodeGeneratorAgent, HealerAgent, TestGeneratorAgent
from pipelineiq.codegen.bronze_loop import MAX_HEAL, BronzeContext, run_table
from pipelineiq.codegen.registry import Registry, fingerprint, table_schema
from pipelineiq.credentials import LLMCredentials
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.llm import LLMClient

CREDS = LLMCredentials(endpoint="https://e", api_key="k", model="gpt-6-luna")


def code_reply(code: str) -> dict[str, Any]:
    return {"action": "final", "output": {"code": code, "notes": "n"}}


def reply_tests(tests: str) -> dict[str, Any]:
    return {"action": "final", "output": {"tests": tests}}


@pytest.fixture
def env(make_telecom_profile, telecom_settings, telecom_gate):
    profile = make_telecom_profile().profile
    ops = FakeOps()

    def build(*replies: Any):
        fake = ScriptedResponses(list(replies))
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        ctx = BronzeContext(telecom_settings, "run_t", profile, lambda: llm, ops, Registry(telecom_settings.storage_root))
        return ctx, fake

    return build, ops, profile, telecom_settings


def test_agent_definitions_load_and_match_their_output_models() -> None:
    for name, cls in (("code_generator", CodeGeneratorAgent), ("test_generator", TestGeneratorAgent),
                      ("healer", HealerAgent)):
        assert load_agent_spec(name).output_model == cls.output_model.__name__
    assert load_agent_spec("test_generator").allowed_tools == () and load_agent_spec("healer").allowed_tools == ()


def test_pass_first_time(env) -> None:
    build, ops, profile, settings = env
    ctx, fake = build(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "passed" and res.attempts == 0 and res.llm_calls == 2 and res.tokens == 20
    assert res.rows == 24 and res.bronze_path == settings.storage_root / "bronze" / "run_id=run_t" / "T01.parquet"
    table = pq.read_table(res.bronze_path)
    assert table.column_names[:5] == ["record_ref", "source_file", "locator", "load_ts", "run_id"]
    assert table.column("duration_sec")[0].as_py() == " 30 "  # raw: not trimmed
    version = ctx.registry.approved(fingerprint(table_schema(profile, "calls.csv", "data")))
    assert version.status == "tests_passed" and version.meta["table_id"] == "T01"
    assert ("bronze_loop", "bronze_written") in [(a, b) for a, b, _, _ in ops.actions]
    assert ops.approvals == {}


def test_blindness_each_agent_only_sees_its_own_inputs(env) -> None:
    build, _, _, _ = env
    ctx, fake = build(code_reply(DROPS_LAST_ROW), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE))
    run_table(ctx, "T01", "calls.csv", "data")
    generator, tester, healer = (c["input"] for c in fake.calls)
    assert "def test_" not in generator and "assert " not in generator
    assert "pl.read_csv" not in tester and "def test_" in healer or "def test_" not in healer
    assert "def test_" not in healer and "pl.read_csv" in healer and "Tests failed" in healer
    assert "Ann Lee" not in "".join(c["input"] for c in fake.calls)


def test_fail_then_heal_then_pass(env) -> None:
    build, ops, profile, _ = env
    ctx, fake = build(code_reply(DROPS_LAST_ROW), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE))
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "passed" and res.attempts == 1 and res.llm_calls == 3 and res.rows == 24
    assert "Tests failed" in fake.calls[2]["input"] and "assert 23 == 24" in fake.calls[2]["input"]
    versions = ctx.registry.versions(fingerprint(table_schema(profile, "calls.csv", "data")))
    assert [(v.number, v.meta["attempt"], v.meta["parent_version"], v.status) for v in versions] == [
        (1, 0, None, "generated"), (2, 1, 1, "tests_passed")]
    assert ops.approvals == {}


def test_static_violations_feed_the_healer(env) -> None:
    build, _, _, _ = env
    ctx, fake = build(code_reply(USES_OS), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE))
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "passed" and res.attempts == 1
    assert "Static check violations" in fake.calls[2]["input"] and "[import]" in fake.calls[2]["input"]


def test_a_loader_crash_feeds_the_healer(env) -> None:
    build, _, _, _ = env
    ctx, fake = build(code_reply(GOOD_CODE.replace("df.height", "df.height_typo")), reply_tests(GOOD_TESTS),
                      code_reply(GOOD_CODE))
    assert run_table(ctx, "T01", "calls.csv", "data").status == "passed"
    assert "Loader failed in the sandbox" in fake.calls[2]["input"] and "height_typo" in fake.calls[2]["input"]


def test_three_failed_heals_open_an_approval_request_and_stop(env) -> None:
    build, ops, profile, settings = env
    bad = code_reply(TRIMS_VALUES)  # trimming violates "raw values equal the landed values"
    ctx, fake = build(bad, reply_tests(GOOD_TESTS), bad, bad, bad)
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "failed" and res.attempts == MAX_HEAL == 3 and res.llm_calls == 5
    assert res.rows == 0 and res.bronze_path is None
    assert not (settings.storage_root / "bronze" / "run_id=run_t" / "T01.parquet").exists()
    request = ops.approvals[res.approval_id]
    assert request["decision_id"] == "BRONZE_T01" and request["status"] == "pending"
    assert request["summary"].startswith("bronze_generation_failed: T01")
    assert request["proposed"]["kind"] == "bronze_generation_failed" and "Tests failed" in request["evidence"][0]
    versions = ctx.registry.versions(fingerprint(table_schema(profile, "calls.csv", "data")))
    assert len(versions) == 4 and versions[-1].status == "failed"
    assert ctx.registry.approved(fingerprint(table_schema(profile, "calls.csv", "data"))) is None


def test_tests_that_fail_on_the_expected_output_are_regenerated_once(env) -> None:
    build, _, _, _ = env
    ctx, fake = build(code_reply(GOOD_CODE), reply_tests(WRONG_TESTS), reply_tests(GOOD_TESTS))
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "passed" and res.llm_calls == 3 and res.attempts == 0
    assert "previous tests failed" in fake.calls[2]["input"] and "999" in fake.calls[2]["input"]


def test_tests_wrong_twice_stop_the_table_without_healing(env) -> None:
    build, ops, _, _ = env
    ctx, _ = build(code_reply(GOOD_CODE), reply_tests(WRONG_TESTS), reply_tests(WRONG_TESTS))
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "failed" and res.attempts == 0 and "generated tests are wrong" in ops.approvals[res.approval_id]["summary"]


def test_invalid_test_code_is_rejected_by_the_agent_before_it_is_used(env) -> None:
    build, _, _, _ = env
    bad_tests = "import os\n\ndef test_x(bronze, landed):\n    assert os.getcwd()\n"
    ctx, fake = build(code_reply(GOOD_CODE), reply_tests(bad_tests), reply_tests(GOOD_TESTS))
    res = run_table(ctx, "T01", "calls.csv", "data")
    assert res.status == "passed" and "import" in fake.calls[2]["input"]


def test_unparseable_code_is_healed(env) -> None:
    build, _, _, _ = env
    ctx, fake = build(code_reply(SYNTAX_ERROR), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE))
    assert run_table(ctx, "T01", "calls.csv", "data").status == "passed"
    assert "[syntax]" in fake.calls[2]["input"]


def test_second_run_reuses_the_registry_with_zero_llm_calls(env, telecom_gate) -> None:
    build, ops, profile, settings = env
    ctx, _ = build(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    first = run_table(ctx, "T01", "calls.csv", "data")
    assert first.status == "passed"

    def no_llm() -> GuardedLLM:
        raise AssertionError("the LLM must not be created or called on a registry hit")

    again = BronzeContext(settings, "run_t", profile, no_llm, ops, Registry(settings.storage_root))
    second = run_table(again, "T01", "calls.csv", "data")
    assert second.status == "reused" and second.llm_calls == 0 and second.tokens == 0 and second.rows == 24
    assert second.version == first.version


def test_reuse_that_no_longer_passes_is_healed(env) -> None:
    build, ops, profile, settings = env
    ctx, _ = build(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    run_table(ctx, "T01", "calls.csv", "data")
    # the same schema arrives as a different file where the stored loader no longer works: simulate by a bad stored code
    fp = fingerprint(table_schema(profile, "calls.csv", "data"))
    broken = ctx.registry.add(fp, DROPS_LAST_ROW, GOOD_TESTS, 0, None)
    ctx.registry.set_status(broken, "tests_passed")
    ctx2, fake = build(code_reply(GOOD_CODE))
    res = run_table(ctx2, "T01", "calls.csv", "data")
    assert res.status == "passed" and res.attempts == 1 and res.llm_calls == 1 and res.version == broken.number + 1


# ---- evolution: a changed schema starts from the previous approved version -----------------------------------------

def _drifted(env, telecom_gate):
    """The previous run's table (generated normally), the drifted delivery as run_b, and a context factory for it."""
    from drift_support import land_and_profile, renamed

    build, ops, profile, settings = env
    drifted = land_and_profile(settings, telecom_gate, "run_b", {"calls.csv": renamed("calls.csv", {"duration_sec": "call_seconds"})})
    fp_old, fp_new = (fingerprint(table_schema(p, "calls.csv", "data")) for p in (profile, drifted))
    assert fp_old != fp_new

    def build_b(*replies: Any):
        fake = ScriptedResponses(list(replies))
        llm = GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_b", "dsn", ops)
        return BronzeContext(settings, "run_b", drifted, lambda: llm, ops, Registry(settings.storage_root)), fake

    return build, build_b, ops, settings, fp_old, fp_new


def _parent(settings, fp, code):
    from pipelineiq.table_identity import logical_table_id

    registry = Registry(settings.storage_root)
    v = registry.add(fp, code, GOOD_TESTS, 0, None, table_id="T01", logical_id=logical_table_id("calls.csv", "data"))
    return registry.set_status(v, "tests_passed")


def test_a_changed_schema_evolves_the_previous_code_and_only_generates_new_blind_tests(env, telecom_gate) -> None:
    build, build_b, ops, settings, fp_old, fp_new = _drifted(env, telecom_gate)
    ctx, _ = build(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    assert run_table(ctx, "T01", "calls.csv", "data").status == "passed"
    ctx_b, fake = build_b(reply_tests(GOOD_TESTS))
    res = run_table(ctx_b, "T01", "calls.csv", "data")
    assert res.status == "evolved" and res.llm_calls == 1 and res.attempts == 0 and res.rows == 24
    assert "pl.read_csv(source_path" not in fake.calls[0]["input"]  # the test generator never sees code
    actions = [a for _, a, _, _ in ops.actions]
    assert "evolve_start" in actions and actions.count("generate_code") == 1  # only run_a generated
    version = ctx_b.registry.approved(fp_new)
    assert version.meta["mode"] == "evolved" and version.meta["parent_fingerprint"] == fp_old
    assert version.meta["evolved_from"] == {"fingerprint": fp_old, "version": 1}
    assert version.meta["uses"] == {"run_b": "evolved"} and version.meta["diff_lines"] == {"added": 0, "removed": 0}
    assert (version.path / "code.diff").is_file()


def test_evolution_heals_the_previous_code_and_stores_the_diff(env, telecom_gate) -> None:
    build, build_b, ops, settings, fp_old, fp_new = _drifted(env, telecom_gate)
    _parent(settings, fp_old, DROPS_LAST_ROW)
    ctx_b, fake = build_b(reply_tests(GOOD_TESTS), code_reply(GOOD_CODE))
    res = run_table(ctx_b, "T01", "calls.csv", "data")
    assert res.status == "evolved" and res.attempts == 1 and res.llm_calls == 2
    assert "Tests failed" in fake.calls[1]["input"] and "assert 23 == 24" in fake.calls[1]["input"]
    version = ctx_b.registry.approved(fp_new)
    assert version.meta["mode"] == "evolved" and version.meta["parent_fingerprint"] == fp_old  # also after a heal
    assert version.meta["diff_lines"]["added"] + version.meta["diff_lines"]["removed"] > 0
    assert "df.head" in (version.path / "code.diff").read_text()


def test_failed_evolution_falls_back_to_fresh_generation_after_three_heals(env, telecom_gate) -> None:
    build, build_b, ops, settings, fp_old, fp_new = _drifted(env, telecom_gate)
    _parent(settings, fp_old, DROPS_LAST_ROW)
    bad = code_reply(DROPS_LAST_ROW)
    ctx_b, fake = build_b(reply_tests(GOOD_TESTS), bad, bad, bad, code_reply(GOOD_CODE))
    res = run_table(ctx_b, "T01", "calls.csv", "data")
    assert res.status == "passed" and res.attempts == 0 and res.llm_calls == 5  # tests + 3 heals + a fresh generation
    assert [a for _, a, _, _ in ops.actions].count("heal") == MAX_HEAL
    assert "evolution_failed_fallback" in [a for _, a, _, _ in ops.actions]
    version = ctx_b.registry.approved(fp_new)
    assert version.meta["mode"] == "generated" and version.meta["parent_fingerprint"] is None
    assert "failed" in [v.status for v in ctx_b.registry.versions(fp_new)]
    assert version.meta["uses"] == {"run_b": "generated"}


def test_after_an_evolution_the_next_run_reuses_everything_with_zero_llm_calls(env, telecom_gate) -> None:
    build, build_b, ops, settings, fp_old, fp_new = _drifted(env, telecom_gate)
    ctx, _ = build(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    run_table(ctx, "T01", "calls.csv", "data")
    ctx_b, _ = build_b(reply_tests(GOOD_TESTS))
    assert run_table(ctx_b, "T01", "calls.csv", "data").status == "evolved"

    def no_llm() -> GuardedLLM:
        raise AssertionError("no LLM call is allowed on a registry hit")

    for run_id, profile in (("run_t", ctx.profile), ("run_b", ctx_b.profile)):
        again = run_table(BronzeContext(settings, run_id, profile, no_llm, ops, Registry(settings.storage_root)), "T01", "calls.csv", "data")
        assert again.status == "reused" and again.llm_calls == 0 and again.tokens == 0


def test_a_lineage_hint_finds_the_parent_of_versions_stored_without_a_logical_id(env, telecom_gate) -> None:
    from pipelineiq.table_identity import logical_table_id

    build, build_b, ops, settings, fp_old, fp_new = _drifted(env, telecom_gate)
    registry = Registry(settings.storage_root)
    registry.set_status(registry.add(fp_old, GOOD_CODE, GOOD_TESTS, 0, None, table_id="T01"), "tests_passed")  # pre-drift entry
    ctx_b, _ = build_b(reply_tests(GOOD_TESTS), code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    assert run_table(ctx_b, "T01", "calls.csv", "data").status == "passed"  # no logical id and no hint: generated fresh
    ctx_c, _ = build_b(reply_tests(GOOD_TESTS))
    ctx_c.lineage = {"bronze": {logical_table_id("calls.csv", "data"): fp_old}}
    ctx_c.registry.set_status(ctx_c.registry.versions(fp_new)[-1], "failed")  # forget the fresh version
    assert run_table(ctx_c, "T01", "calls.csv", "data").status == "evolved"
