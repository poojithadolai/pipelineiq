import json
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import gold_samples
import pyarrow.parquet as pq
import pytest
import silver_samples
from conftest import FakeOps
from silver_support import telecom_spec, write_approved_spec, write_green_bronze
from test_agent_loop import ScriptedResponses
from test_bronze_loop import CREDS, code_reply, reply_tests

from pipelineiq.codegen.bronze import SpecNotApproved
from pipelineiq.codegen.gold import SilverNotReconciled, run_gold
from pipelineiq.codegen.silver import BronzeNotReconciled, run_silver
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.llm import LLMClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "pipeline"))
import run_gold as run_gold_script  # noqa: E402


@pytest.fixture
def setup(make_telecom_profile, telecom_settings, telecom_gate):
    make_telecom_profile()
    ops = FakeOps()

    def factory(*replies: Any):
        fake = ScriptedResponses(list(replies))

        def make() -> GuardedLLM:
            return GuardedLLM(LLMClient(CREDS, client=SimpleNamespace(responses=fake)), telecom_gate, "run_t", "dsn", ops)
        return make, fake

    def green_silver() -> None:
        write_approved_spec(telecom_settings, telecom_spec())
        write_green_bronze(telecom_settings)
        make, _ = factory(*(r for _ in range(2) for r in (code_reply(silver_samples.GOOD_CODE),
                                                          reply_tests(silver_samples.GOOD_TESTS))))
        assert run_silver(telecom_settings, "run_t", make, lambda: telecom_gate, ops).ok

    return SimpleNamespace(settings=telecom_settings, ops=ops, factory=factory, green_silver=green_silver)


def forbidden() -> GuardedLLM:
    raise AssertionError("no LLM may be created")


def test_every_precondition_is_this_runs_own_and_there_is_no_fallback(setup) -> None:
    s = setup.settings
    with pytest.raises(SpecNotApproved):
        run_gold(s, "run_t", forbidden, setup.ops)
    write_approved_spec(s, telecom_spec())
    with pytest.raises(BronzeNotReconciled):
        run_gold(s, "run_t", forbidden, setup.ops)
    write_green_bronze(s)
    with pytest.raises(SilverNotReconciled, match="run_silver.py first"):
        run_gold(s, "run_t", forbidden, setup.ops)
    setup.green_silver()
    older = s.storage_root / "silver" / "run_id=run_t"
    older.rename(s.storage_root / "silver" / "run_id=run_older")  # another run's Silver never counts
    with pytest.raises(SilverNotReconciled, match="has no Silver reconciliation"):
        run_gold(s, "run_t", forbidden, setup.ops)
    (s.storage_root / "silver" / "run_id=run_older").rename(older)
    calls = pq.read_table(older / "call_record.parquet")
    pq.write_table(calls.slice(1), older / "call_record.parquet")  # changed after the reconciliation
    with pytest.raises(SilverNotReconciled, match="no longer matches"):
        run_gold(s, "run_t", forbidden, setup.ops)


def test_gold_runs_reconciles_and_a_second_run_makes_no_llm_calls(setup) -> None:
    setup.green_silver()
    make, fake = setup.factory(code_reply(gold_samples.GOOD_CODE), reply_tests(gold_samples.GOOD_TESTS))
    result = run_gold(setup.settings, "run_t", make, setup.ops)
    assert result.ok and [o.entity for o in result.outputs] == ["daily_talk_time"] and result.llm_calls == 2
    gold_dir = setup.settings.storage_root / "gold" / "run_id=run_t"
    assert result.reconciliation_path == gold_dir / "reconciliation.json"
    assert sorted(p.name for p in gold_dir.iterdir()) == ["daily_talk_time.parquet", "reconciliation.json"]
    rec = json.loads(result.reconciliation_path.read_text())
    assert rec["status"] == "ok" and rec["problems"] == []
    assert rec["calendar"] == {"timezone": "Asia/Kolkata", "interval_minutes": 60}
    assert rec["expected_slots"] == rec["present_slots"] + rec["missing_slots"]
    # the fixture's calls start every 3 minutes: off the hourly India grid, so they are reported, never estimated
    assert 0 < rec["silver_rows_outside_grid"] < rec["silver_rows"]
    assert rec["silver_total"] == pytest.approx(rec["silver_total_on_grid"] + rec["silver_total_outside_grid"])
    out = rec["outputs"]["daily_talk_time"]
    assert out["days"] == out["days_complete"] + out["days_incomplete"]
    assert out["total"] == pytest.approx(rec["silver_total_on_grid"])
    assert all(row["daily_talk_time_total"] == pytest.approx(row["silver_total"]) for row in rec["per_key"])
    assert ("gold_loop", "reconciliation") in [(a, b) for a, b, _, _ in setup.ops.actions]
    assert "ground_truth" not in "".join(c["input"] for c in fake.calls)

    again = run_gold(setup.settings, "run_t", forbidden, setup.ops)
    assert again.ok and again.llm_calls == 0 and [o.status for o in again.outputs] == ["reused"]
    assert {k: v for k, v in again.reconciliation.items() if k != "outputs"} == \
        {k: v for k, v in rec.items() if k != "outputs"}


def test_script_refuses_without_silver_and_runs_without_an_llm_on_reuse(setup, monkeypatch, capsys) -> None:
    monkeypatch.setattr(run_gold_script, "load_settings", lambda: setup.settings)
    monkeypatch.setattr(run_gold_script, "ops_store", setup.ops)
    write_approved_spec(setup.settings, telecom_spec())
    write_green_bronze(setup.settings)
    assert run_gold_script.main(["run_gold.py", "run_t"]) == 1
    assert "run_silver.py first" in capsys.readouterr().out
    setup.green_silver()
    make, _ = setup.factory(code_reply(gold_samples.GOOD_CODE), reply_tests(gold_samples.GOOD_TESTS))
    run_gold(setup.settings, "run_t", make, setup.ops)
    monkeypatch.setattr(run_gold_script, "LLMClient", lambda: (_ for _ in ()).throw(AssertionError("LLM used")))
    assert run_gold_script.main(["run_gold.py", "run_t"]) == 0
    out = capsys.readouterr().out
    assert "LLM calls: 0  tokens: 0" in out and "reconciliation: ok" in out and "reused" in out
