import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from codegen_samples import DROPS_LAST_ROW, GOOD_CODE, GOOD_TESTS
from conftest import FakeOps
from test_agent_loop import ScriptedResponses
from test_bronze_loop import CREDS, code_reply, reply_tests

from pipelineiq.codegen.bronze import (
    ReconciliationError,
    SpecNotApproved,
    load_approved_spec,
    reconcile,
    require_reconciled,
    run_bronze,
)
from pipelineiq.codegen.bronze_loop import TableResult
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.llm import LLMClient
from pipelineiq.spec import content_hash

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "pipeline"))
import run_bronze as run_bronze_script  # noqa: E402

SOURCES = [{"table_id": "T01", "source_file": "calls.csv", "table": "data"},
           {"table_id": "T02", "source_file": "subscribers.csv", "table": "data"}]


def write_spec(settings, run_id: str, approved: bool = True, sources=SOURCES, tamper: bool = False) -> None:
    folder = settings.storage_root / "spec" / f"run_id={run_id}"
    folder.mkdir(parents=True, exist_ok=True)
    body = {"run_id": run_id, "rule_pack": "telecom_min", "targets": [], "sources": sources, "rule_bindings": [],
            "decisions": []}
    (folder / "pipeline_spec.json").write_text(json.dumps(body))
    if approved:
        doc = {**body, "approval": {"content_hash": content_hash(body), "approvers": [], "finalized_at": "x"}}
        if tamper:
            doc["sources"] = doc["sources"][:1]
        (folder / "pipeline_spec.approved.json").write_text(json.dumps(doc))


@pytest.fixture
def setup(make_telecom_profile, telecom_settings, telecom_gate):
    make_telecom_profile()
    ops = FakeOps()

    def factory(*replies: Any):
        fake = ScriptedResponses(list(replies))
        made = []

        def make() -> GuardedLLM:
            made.append(1)
            return GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return make, fake, made

    return telecom_settings, ops, factory


def test_a_draft_spec_alone_is_not_enough(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t", approved=False)
    make, _, made = factory()
    with pytest.raises(SpecNotApproved, match="only the draft spec exists.*approvals.py finalize run_t"):
        run_bronze(settings, "run_t", make, ops)
    assert made == []


def test_an_older_runs_approved_spec_is_never_used(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_older")
    with pytest.raises(SpecNotApproved, match="run_planner.py first"):
        load_approved_spec(settings, "run_t")


def test_a_modified_approved_spec_is_rejected(setup) -> None:
    settings, _, _ = setup
    write_spec(settings, "run_t", tamper=True)
    with pytest.raises(SpecNotApproved, match="content hash mismatch"):
        load_approved_spec(settings, "run_t")


def test_spec_that_does_not_match_the_profile_is_rejected(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t", sources=[{"table_id": "T01", "source_file": "subscribers.csv", "table": "data"}])
    with pytest.raises(SpecNotApproved, match="does not match the profile"):
        run_bronze(settings, "run_t", factory()[0], ops)


def test_all_tables_pass_reconcile_and_a_second_run_makes_no_llm_calls(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t")
    make, fake, made = factory(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    seen = []
    result = run_bronze(settings, "run_t", make, ops, on_table=seen.append)
    assert result.ok and [t.status for t in result.tables] == ["passed", "passed"] and len(seen) == 2
    rec = json.loads(result.reconciliation_path.read_text())
    assert rec["status"] == "ok" and rec["total_bronze_rows"] == rec["total_landed_rows"] == 30
    assert [(t["table_id"], t["bronze_rows"], t["landed_rows"], t["profile_rows"], t["ok"]) for t in rec["tables"]] == [
        ("T01", 24, 24, 24, True), ("T02", 6, 6, 6, True)]
    assert result.llm_calls == 4 and result.tokens == 40 and len(fake.calls) == 4
    require_reconciled(result)
    bronze = settings.storage_root / "bronze" / "run_id=run_t"
    assert (bronze / "T01.parquet").is_file() and (bronze / "T02.parquet").is_file()
    assert ("bronze_loop", "reconciliation") in [(a, b) for a, b, _, _ in ops.actions]

    def forbidden() -> GuardedLLM:
        raise AssertionError("no LLM may be created on the second run")

    again = run_bronze(settings, "run_t", forbidden, ops)
    assert again.ok and again.llm_calls == 0 and again.tokens == 0
    assert [t.status for t in again.tables] == ["reused", "reused"]
    assert again.reconciliation["status"] == "ok"


def test_a_failed_table_makes_the_run_incomplete_and_fails_loudly(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t")
    bad = code_reply(DROPS_LAST_ROW)
    make, _, _ = factory(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS), bad, reply_tests(GOOD_TESTS), bad, bad, bad)
    result = run_bronze(settings, "run_t", make, ops)
    assert not result.ok and [t.status for t in result.tables] == ["passed", "failed"]
    assert result.reconciliation["status"] == "mismatch" and result.reconciliation["tables"][1]["bronze_rows"] is None
    assert result.tables[1].approval_id in ops.approvals
    with pytest.raises(ReconciliationError, match="T02: no Bronze output"):
        require_reconciled(result)


def test_reconciliation_detects_missing_extra_and_duplicate_records(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t")
    make, _, _ = factory(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    result = run_bronze(settings, "run_t", make, ops)
    from pipelineiq.agents.profiler_agent import load_profile
    profile = load_profile(settings, "run_t")
    path = result.tables[0].bronze_path
    table = pq.read_table(path)

    def check(modified: pa.Table) -> dict[str, Any]:
        pq.write_table(modified, path)
        return reconcile(settings, "run_t", profile, result.tables)["tables"][0]

    assert check(table)["ok"] is True
    short = check(table.slice(0, 23))
    assert not short["ok"] and short["missing_in_bronze"] == 1 and "23 rows, landed 24" in short["problem"]
    refs = table.column("record_ref").to_pylist()
    refs[3] = "calls.csv|row=999"
    swapped = table.set_column(0, "record_ref", pa.array(refs, type=pa.string()))
    wrong = check(swapped)
    assert not wrong["ok"] and wrong["missing_in_bronze"] == 1 and wrong["extra_in_bronze"] == 1
    refs[3] = refs[4]
    dup = check(table.set_column(0, "record_ref", pa.array(refs, type=pa.string())))
    assert not dup["ok"] and "duplicate record_ref" in dup["problem"]
    result.reconciliation = reconcile(settings, "run_t", profile, result.tables)
    with pytest.raises(ReconciliationError):
        require_reconciled(result)


def test_profile_row_count_disagreement_is_reported(setup) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t")
    make, _, _ = factory(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    result = run_bronze(settings, "run_t", make, ops)
    from pipelineiq.agents.profiler_agent import load_profile
    profile = load_profile(settings, "run_t")
    profile["files"][0]["tables"]["data"]["row_count"] = 25
    entry = reconcile(settings, "run_t", profile, result.tables)["tables"][0]
    assert not entry["ok"] and "profile counted 25 rows" in entry["problem"]


def test_script_refuses_a_draft_only_run_and_a_missing_run(setup, monkeypatch, capsys) -> None:
    settings, _, _ = setup
    monkeypatch.setattr(run_bronze_script, "load_settings", lambda: settings)
    assert run_bronze_script.main(["run_bronze.py"]) == 1  # a landed run exists (run_t) but has no spec
    assert "run run_t has no approved spec" in capsys.readouterr().out
    write_spec(settings, "run_t", approved=False)
    assert run_bronze_script.main(["run_bronze.py", "run_t"]) == 1
    assert "only the draft spec exists" in capsys.readouterr().out


def test_script_runs_without_an_llm_when_everything_is_in_the_registry(setup, monkeypatch, capsys) -> None:
    settings, ops, factory = setup
    write_spec(settings, "run_t")
    make, _, _ = factory(code_reply(GOOD_CODE), reply_tests(GOOD_TESTS), code_reply(GOOD_CODE), reply_tests(GOOD_TESTS))
    run_bronze(settings, "run_t", make, ops)
    monkeypatch.setattr(run_bronze_script, "load_settings", lambda: settings)
    monkeypatch.setattr(run_bronze_script, "ops_store", ops)
    monkeypatch.setattr(run_bronze_script, "LLMClient", lambda: (_ for _ in ()).throw(AssertionError("LLM used")))
    assert run_bronze_script.main(["run_bronze.py", "run_t"]) == 0
    out = capsys.readouterr().out
    assert "LLM calls: 0  tokens: 0" in out and "reconciliation: ok" in out and "reused" in out
