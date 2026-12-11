import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow.parquet as pq
import pytest
import silver_samples as samples
from conftest import FakeOps
from silver_support import telecom_spec, write_approved_spec, write_green_bronze
from test_agent_loop import ScriptedResponses
from test_bronze_loop import CREDS, code_reply, reply_tests

from pipelineiq.codegen import silver as silver_module
from pipelineiq.codegen.silver import (
    BronzeNotReconciled,
    ConservationError,
    SpecNotApproved,
    reconcile_silver,
    require_green_bronze,
    run_silver,
)
from pipelineiq.codegen.silver_loop import EntityResult
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.llm import LLMClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "pipeline"))
import run_silver as run_silver_script  # noqa: E402


@pytest.fixture
def setup(make_telecom_profile, telecom_settings, telecom_gate):
    make_telecom_profile()
    ops = FakeOps()

    def factory(*replies: Any):
        fake = ScriptedResponses(list(replies))
        made: list[int] = []

        def make() -> GuardedLLM:
            made.append(1)
            return GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return make, fake, made

    return telecom_settings, ops, factory, telecom_gate


def good_run(*extra: Any):
    # entity order: subscriber (referenced) first, then call_record
    return (code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS),
            code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS), *extra)


def test_an_unapproved_spec_stops_before_anything_else(setup) -> None:
    settings, ops, factory, gate = setup
    make, _, made = factory()
    with pytest.raises(SpecNotApproved, match="run_planner.py first"):
        run_silver(settings, "run_t", make, lambda: gate, ops)
    assert made == []


def test_bronze_must_be_green_for_this_run_and_never_falls_back(setup) -> None:
    settings, ops, factory, gate = setup
    write_approved_spec(settings, telecom_spec())
    make, _, made = factory()
    with pytest.raises(BronzeNotReconciled, match="run_bronze.py first"):
        run_silver(settings, "run_t", make, lambda: gate, ops)
    write_green_bronze(settings, "run_older")  # another run's Bronze is never used
    with pytest.raises(BronzeNotReconciled, match="run_bronze.py first"):
        run_silver(settings, "run_t", make, lambda: gate, ops)
    folder = write_green_bronze(settings, "run_t")
    rec = json.loads((folder / "reconciliation.json").read_text())
    for change, message in ((lambda r: r.update(status="mismatch"), "status is 'mismatch'"),
                            (lambda r: r["tables"][0].update(ok=False), "T01 is not reconciled"),
                            (lambda r: r["tables"].pop(), "T02 is not reconciled"),
                            (lambda r: r["tables"][0].update(bronze_rows=5), "no longer matches the reconciliation")):
        broken = json.loads(json.dumps(rec))
        change(broken)
        (folder / "reconciliation.json").write_text(json.dumps(broken))
        with pytest.raises(BronzeNotReconciled, match=message):
            require_green_bronze(settings, "run_t", telecom_spec())
    assert made == []


def test_all_entities_pass_reconcile_and_a_second_run_makes_no_llm_calls(setup) -> None:
    settings, ops, factory, gate = setup
    write_approved_spec(settings, telecom_spec())
    write_green_bronze(settings)
    make, fake, made = factory(*good_run())
    seen: list[EntityResult] = []
    result = run_silver(settings, "run_t", make, lambda: gate, ops, on_entity=seen.append)
    assert result.ok and [e.entity for e in result.entities] == ["subscriber", "call_record"] == [e.entity for e in seen]
    assert [e.status for e in result.entities] == ["passed", "passed"] and result.llm_calls == 4 and len(fake.calls) == 4
    rec = json.loads(result.reconciliation_path.read_text())
    assert result.reconciliation_path == settings.storage_root / "silver" / "run_id=run_t" / "reconciliation.json"
    assert rec["status"] == "ok" and rec["problems"] == []
    assert (rec["total_bronze_rows"], rec["total_silver_rows"], rec["total_quarantine_rows"]) == (30, 28, 2)
    by_entity = {e["entity"]: e for e in rec["entities"]}
    assert by_entity["call_record"]["tables"] == [
        {"table_id": "T01", "source_file": "calls.csv", "table": "data", "bronze_rows": 24, "silver_rows": 22,
         "quarantine_rows": 2, "ok": True}]
    assert by_entity["subscriber"]["silver_rows"] == 6 and by_entity["subscriber"]["quarantine_rows"] == 0
    assert rec["reason_codes"] == {"MISSING_DURATION": 1, "NEGATIVE_DURATION": 1} and rec["flags"] == {}
    silver = settings.storage_root / "silver" / "run_id=run_t"
    quarantine = settings.storage_root / "quarantine" / "run_id=run_t"
    assert sorted(p.name for p in silver.glob("*.parquet")) == ["call_record.parquet", "subscriber.parquet"]
    assert sorted(p.name for p in quarantine.glob("*.parquet")) == ["call_record.parquet", "subscriber.parquet"]
    names = pq.read_table(silver / "subscriber.parquet").column("subscriber_name").to_pylist()
    assert set(names) == {"<PERSON>"}  # masked before the transform ever saw it
    assert "Ann Lee" not in "".join(c["input"] for c in fake.calls)
    # the cross-table rule used the validated subscribers of THIS run: S999 is unknown, so C023 also fires it
    c023 = next(r for r in pq.read_table(quarantine / "call_record.parquet").to_pylist() if r["record_ref"].endswith("row=23"))
    assert c023["rule_ids"] == ["duration_present", "subscriber_exists"] and c023["reason_code"] == "MISSING_DURATION"
    assert ("silver_loop", "reconciliation") in [(a, b) for a, b, _, _ in ops.actions]

    def forbidden() -> GuardedLLM:
        raise AssertionError("no LLM may be created on the second run")

    again = run_silver(settings, "run_t", forbidden, lambda: gate, ops)
    assert again.ok and again.llm_calls == 0 and again.tokens == 0
    assert [e.status for e in again.entities] == ["reused", "reused"]
    drop_generation = lambda r: [{k: v for k, v in e.items() if k != "generation"} for e in r["entities"]]  # noqa: E731
    assert drop_generation(again.reconciliation) == drop_generation(rec)
    assert {k: v for k, v in again.reconciliation.items() if k != "entities"} == {k: v for k, v in rec.items() if k != "entities"}


def test_a_failed_entity_skips_its_dependants_and_fails_loudly(setup) -> None:
    settings, ops, factory, gate = setup
    write_approved_spec(settings, telecom_spec())
    write_green_bronze(settings)
    bad = code_reply(samples.DROPS_A_RECORD)
    make, _, _ = factory(bad, reply_tests(samples.GOOD_TESTS), bad, bad, bad)
    result = run_silver(settings, "run_t", make, lambda: gate, ops)
    assert not result.ok and [(e.entity, e.status) for e in result.entities] == [("subscriber", "failed"), ("call_record", "skipped")]
    assert "depends on ['subscriber']" in result.entities[1].diagnosis
    assert ops.approvals[result.entities[0].approval_id]["decision_id"] == "SILVER_subscriber"
    rec = result.reconciliation
    assert rec["status"] == "mismatch" and rec["problems"] == []  # incomplete, but nothing in it breaks conservation
    assert [e["problem"] for e in rec["entities"]] == ["no output (failed)", "no output (skipped)"]
    assert not list((settings.storage_root / "silver" / "run_id=run_t").glob("*.parquet"))


def test_reconciliation_detects_records_removed_after_the_fact(setup) -> None:
    settings, ops, factory, gate = setup
    write_approved_spec(settings, telecom_spec())
    write_green_bronze(settings)
    make, _, _ = factory(*good_run())
    result = run_silver(settings, "run_t", make, lambda: gate, ops)
    spec = telecom_spec()
    from pipelineiq.agents.profiler_agent import load_profile
    from pipelineiq.codegen.silver_plan import build_silver_plans
    from pipelineiq.rulepack import load_rule_pack
    plans = build_silver_plans(spec, load_rule_pack(settings.project_root / "rulepacks" / "telecom_min"),
                               load_profile(settings, "run_t"))
    path = result.entities[1].silver_path
    table = pq.read_table(path)
    pq.write_table(table.slice(1), path)
    rec = reconcile_silver(settings, "run_t", spec, plans, result.entities)
    assert rec["status"] == "mismatch"
    assert any("input records are in neither silver nor quarantine" in p for p in rec["problems"])
    assert any("T01: bronze 24 != silver 21 + quarantine 2" in p for p in rec["problems"])


def test_run_silver_raises_when_conservation_breaks(setup, monkeypatch) -> None:
    settings, ops, factory, gate = setup
    write_approved_spec(settings, telecom_spec())
    write_green_bronze(settings)
    make, _, _ = factory(*good_run())
    original = silver_module.run_entity

    def lossy(ctx, plan, inputs, refs):
        result = original(ctx, plan, inputs, refs)
        if plan["entity"] == "call_record":
            pq.write_table(pq.read_table(result.silver_path).slice(2), result.silver_path)
        return result

    monkeypatch.setattr(silver_module, "run_entity", lossy)
    with pytest.raises(ConservationError, match="Silver conservation broken"):
        run_silver(settings, "run_t", make, lambda: gate, ops)
    written = json.loads((settings.storage_root / "silver" / "run_id=run_t" / "reconciliation.json").read_text())
    assert written["status"] == "mismatch" and written["problems"]  # the evidence is on disk


def test_a_masking_gate_is_only_built_when_a_column_needs_masking(setup) -> None:
    settings, ops, factory, gate = setup
    spec = telecom_spec()
    spec["sources"][1]["entity"] = None  # a table the pipeline does not use
    spec["rule_bindings"] = [b for b in spec["rule_bindings"] if b["rule_id"] != "subscriber_exists"]
    write_approved_spec(settings, spec)
    write_green_bronze(settings)
    make, _, _ = factory(code_reply(samples.GOOD_CODE), reply_tests(samples.GOOD_TESTS))

    def no_gate() -> Any:
        raise AssertionError("no column needs masking")

    result = run_silver(settings, "run_t", make, no_gate, ops)
    assert result.ok and [e.entity for e in result.entities] == ["call_record"]
    assert result.reconciliation["unused_tables"] == ["T02"]


def test_script_refuses_a_run_without_spec_or_bronze(setup, monkeypatch, capsys) -> None:
    settings, ops, factory, gate = setup
    monkeypatch.setattr(run_silver_script, "load_settings", lambda: settings)
    assert run_silver_script.main(["run_silver.py"]) == 1  # latest landed run is run_t, which has no spec
    assert "run run_t has no approved spec" in capsys.readouterr().out
    write_approved_spec(settings, telecom_spec())
    assert run_silver_script.main(["run_silver.py", "run_t"]) == 1
    assert "run_bronze.py first" in capsys.readouterr().out


def test_script_runs_without_an_llm_when_everything_is_in_the_registry(setup, monkeypatch, capsys) -> None:
    settings, ops, factory, gate = setup
    write_approved_spec(settings, telecom_spec())
    write_green_bronze(settings)
    make, _, _ = factory(*good_run())
    run_silver(settings, "run_t", make, lambda: gate, ops)
    monkeypatch.setattr(run_silver_script, "load_settings", lambda: settings)
    monkeypatch.setattr(run_silver_script, "ops_store", ops)
    monkeypatch.setattr(run_silver_script, "LLMClient", lambda: (_ for _ in ()).throw(AssertionError("LLM used")))
    assert run_silver_script.main(["run_silver.py", "run_t"]) == 0
    out = capsys.readouterr().out
    assert "LLM calls: 0  tokens: 0" in out and "reconciliation: ok" in out and "reused" in out
    assert "bronze 30 = silver 28 + quarantine 2" in out
