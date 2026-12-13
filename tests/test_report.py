"""Step 9: the run report on a tiny fixture run: sections present, totals equal the reconciliation files, masking applied."""

import json
import re
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import FakeOps

from pipelineiq.report import collect, render_html, stage_of_agent, write_report
from pipelineiq.settings import Settings

RUN = "run_rep"
BRONZE = {"run_id": RUN, "status": "ok", "total_landed_rows": 10, "total_bronze_rows": 10, "tables": [
    {"table_id": "T01", "source_file": "a.csv", "table": "data", "landed_rows": 6, "bronze_rows": 6, "generation": "reused"},
    {"table_id": "T02", "source_file": "b.csv", "table": "data", "landed_rows": 4, "bronze_rows": 4, "generation": "passed"}]}
SILVER = {"run_id": RUN, "status": "ok", "total_silver_rows": 8, "total_quarantine_rows": 2,
          "flags": {"MASKED": 3, "MAPPED": 5}, "entities": [
              {"entity": "obs", "generation": "reused", "tables": [
                  {"table_id": "T01", "silver_rows": 5, "quarantine_rows": 1, "bronze_rows": 6}]},
              {"entity": "note", "generation": "passed", "tables": [
                  {"table_id": "T02", "silver_rows": 3, "quarantine_rows": 1, "bronze_rows": 4}]}]}
GOLD = {"run_id": RUN, "status": "ok", "period": ["2020-01-01", "2020-01-02"], "silver_total": 12.5,
        "silver_total_on_grid": 12.5, "silver_rows_outside_grid": 0, "expected_slots": 10, "present_slots": 8,
        "missing_slots": 2, "problems": [], "outputs": {
            "daily_usage": {"generation": "reused", "rows": 4, "days": 4, "days_complete": 3, "days_incomplete": 1,
                            "intervals_expected": 10, "intervals_present": 8, "total": 12.5},
            "daily_cost": {"generation": "reused", "rows": 4, "days": 4, "days_complete": 2, "days_incomplete": 2,
                           "intervals_expected": 10, "intervals_present": 8, "energy": 3.0, "fixed": 1.0, "total": 4.0},
            "gap_report": {"generation": "reused", "rows": 2, "by_reason": {"QUARANTINED:BAD": 1, "UNEXPLAINED": 1}}}}
SPEC = {"run_id": RUN, "rule_pack": "toy", "approval": {"content_hash": "abcdef0123456789ffff", "approvers": [
    {"decision_id": "D03", "status": "approved", "decided_by": "alice", "decided_at": "2026-12-11 11:27:50"}]},
        "decisions": [{"id": "D01", "kind": "unit", "summary": "units are declared", "tier": "HIGH", "status": "auto_accepted",
                       "approval_required": False, "reasons": ["declared in data -> HIGH"]},
                      {"id": "D03", "kind": "time", "summary": "time basis", "tier": "LOW", "status": "approved", "approval_required": True, "reasons": []}]}


class ReportOps(FakeOps):
    def __init__(self) -> None:
        super().__init__()
        self.rows: list[dict[str, Any]] = []

    def list_agent_actions(self, dsn: str, run_id: str) -> list[dict[str, Any]]:
        return self.rows

    def list_source_files(self, dsn: str, run_id: str) -> list[dict[str, Any]]:
        return [{"file_name": "a.csv", "role": "source", "sha256": "f" * 64, "size_bytes": 1234, "checksum_ok": True}]


def action(agent: str, name: str, detail: dict[str, Any], outcome: str = "ok") -> dict[str, Any]:
    return {"agent": agent, "action": name, "detail": detail, "outcome": outcome}


@pytest.fixture
def run(tmp_path: Path) -> tuple[Settings, ReportOps]:
    settings = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    for layer, data in (("bronze", BRONZE), ("silver", SILVER), ("gold", GOLD)):
        folder = settings.storage_root / layer / f"run_id={RUN}"
        folder.mkdir(parents=True)
        (folder / "reconciliation.json").write_text(json.dumps(data))
    spec = settings.storage_root / "spec" / f"run_id={RUN}"
    spec.mkdir(parents=True)
    (spec / "pipeline_spec.approved.json").write_text(json.dumps(SPEC))
    quarantine = settings.storage_root / "quarantine" / f"run_id={RUN}"
    quarantine.mkdir(parents=True)
    pq.write_table(pa.Table.from_pylist([
        {"record_ref": f"a.csv|row={i}", "source_table": "T01", "reason_code": "BAD", "rule_ids": ["r1"],
         "raw_values": f'{{"who": "Ann Lee", "row": {i}}}'} for i in range(3)] + [
        {"record_ref": "b.csv|row=1", "source_table": "T02", "reason_code": "MISSING", "rule_ids": [], "raw_values": "{}"}]),
        quarantine / "obs.parquet")
    ops = ReportOps()
    ops.rows = [action("profiler", "agent_step", {"tokens": 100}), action("profiler", "agent_step", {"tokens": 50}),
                action("planner", "llm_call", {"tokens": 300}), action("code_generator", "agent_step", {"tokens": 10}),
                action("silver_code_generator", "llm_call", {"tokens": 7}), action("gold_healer", "llm_call", {"tokens": 5}),
                action("gold_healer", "llm_call", {"error": "x"}, "error"),
                action("silver_loop", "silver_written", {"entity": "obs", "version": 3, "attempts": 1, "llm_calls": 2}),
                action("bronze_loop", "bronze_written", {"table_id": "T01", "version": 1, "attempts": 0, "llm_calls": 0}),
                action("gold_loop", "gold_written", {"entity": "daily_usage", "version": 2, "attempts": 0, "llm_calls": 0})]
    ops.create_approval_request("dsn", RUN, "D03", "time basis for Ann Lee", [], {}, [])
    ops.decide_approval("dsn", 1, "approved", "alice", "ok by Ann Lee")
    return settings, ops


def mask(text: str) -> str:
    return text.replace("Ann Lee", "<PERSON>")


def test_stage_of_agent() -> None:
    assert [stage_of_agent(a) for a in ("profiler", "planner", "code_generator", "silver_healer", "gold_loop", "zzz")] == [
        "profiler_agent", "planner", "bronze", "silver", "gold", "other"]


def test_report_sections_and_totals_equal_the_reconciliation_files(run) -> None:
    settings, ops = run
    d = collect(settings, ops, RUN, mask)
    rec = d["reconciliation"]
    assert (rec["landed"], rec["bronze"], rec["silver"], rec["quarantine"]) == (10, 10, 8, 2)
    assert [r["balanced"] for r in rec["rows"]] == [True, True] and sum(r["landed"] for r in rec["rows"]) == rec["landed"]
    assert d["gold"]["silver_total"] == 12.5 and d["gold"]["output_totals"] == {"daily_usage": 12.5}
    assert d["gold"]["gap_reasons"] == {"QUARANTINED:BAD": 1, "UNEXPLAINED": 1}
    assert d["gold"]["quality"]["daily_cost"] == {"days": 4, "complete": 2, "incomplete": 2}
    assert d["flags"] == {"MASKED": 3, "MAPPED": 5}
    assert d["llm"] == {"profiler_agent": {"calls": 2, "tokens": 150}, "planner": {"calls": 1, "tokens": 300},
                        "bronze": {"calls": 1, "tokens": 10}, "silver": {"calls": 1, "tokens": 7},
                        "gold": {"calls": 1, "tokens": 5}}  # the errored call is not counted
    assert {(v["stage"], v["unit"], v["version"], v["generation"]) for v in d["versions"]} == {
        ("silver", "obs", 3, "reused"), ("bronze", "T01", 1, "reused"), ("gold", "daily_usage", 2, "reused")}
    assert d["quarantine"]["counts"] == {"BAD": 3, "MISSING": 1}
    assert len(d["quarantine"]["examples"]["BAD"]) == 2  # two examples per reason, masked
    assert all("Ann Lee" not in e["raw"] and "<PERSON>" in e["raw"] for e in d["quarantine"]["examples"]["BAD"])


def test_html_is_self_contained_masked_and_has_every_section(run) -> None:
    settings, ops = run
    path = write_report(settings, ops, RUN, mask)
    assert path == settings.storage_root / "report" / f"run_id={RUN}" / "report.html"
    html = path.read_text(encoding="utf-8")
    for heading in ("Run summary", "Reconciliation", "Quarantine", "Flags", "Human decisions",
                    "Data quality: complete vs incomplete days", "Gap report", "Auto-accepted decisions"):
        assert f"{heading}" in html, heading
    assert "Ann Lee" not in html and "&lt;PERSON&gt;" in html  # raw values, summary and comment all masked
    assert not re.search(r"(src|href)\s*=|https?://|@import|url\(", html)  # no external requests
    assert 'name="viewport"' in html and "<style>" in html
    text = re.sub(r"<[^>]+>", " ", html)
    for number in ("12.500000", "alice", "abcdef0123456789", "declared in data -> HIGH", "QUARANTINED:BAD"):
        assert number in text or number.replace(">", "&gt;") in html, number
    assert d_total(html) == "10"


def d_total(html: str) -> str:
    """The landed total cell of the reconciliation table's total row."""
    return re.search(r"<td>total</td><td></td><td></td><td class=\"n\">(\d+)</td>", html).group(1)


def test_report_without_gold_or_spec_still_renders(tmp_path: Path) -> None:
    settings = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    html = render_html(collect(settings, ReportOps(), "run_empty", mask))
    assert "no approved spec" in html and "no Gold reconciliation" in html and "not available" in html


def test_script_fails_clearly_without_a_landed_run(telecom_settings, monkeypatch, capsys) -> None:
    import sys as _sys

    _sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "pipeline"))
    import build_run_report

    monkeypatch.setattr(build_run_report, "load_settings", lambda: telecom_settings)
    assert build_run_report.main(["build_run_report.py"]) == 1
    assert "run_landing_and_profile.py first" in capsys.readouterr().out


def test_human_decisions_list_only_those_that_required_approval(run) -> None:
    settings, ops = run
    ops.create_approval_request("dsn", RUN, "D01", "stale request of an auto-accepted decision", [], {}, [])
    d = collect(settings, ops, RUN, mask)["decisions"]
    assert [r["decision_id"] for r in d["log"]] == ["D03"]
    assert d["log"][0]["summary"] == "time basis for <PERSON>" and d["log"][0]["comment"] == "ok by <PERSON>"
    assert [a["id"] for a in d["auto_accepted"]] == ["D01"]


def test_point_in_time_auto_accepted_decisions_show_not_applicable_instead_of_low(run) -> None:
    from pipelineiq.confidence import POINT_IN_TIME_NOTE
    from pipelineiq.report import POINT_IN_TIME_LABEL

    settings, ops = run
    spec_path = settings.storage_root / "spec" / f"run_id={RUN}" / "pipeline_spec.approved.json"
    spec = json.loads(spec_path.read_text())
    reasons = ["evidence inferred -> LOW", f"time {POINT_IN_TIME_NOTE}: policy applies to interval timestamps only; auto-accepted"]
    spec["decisions"].append({"id": "D04", "kind": "time", "summary": "event instants", "tier": "LOW",
                              "status": "auto_accepted", "reasons": reasons})
    spec["decisions"].append({"id": "D09", "kind": "time", "summary": "inferred only", "tier": "LOW",
                              "status": "auto_accepted", "reasons": ["evidence inferred -> LOW"]})
    spec_path.write_text(json.dumps(spec))
    auto = {a["id"]: a for a in collect(settings, ops, RUN, mask)["decisions"]["auto_accepted"]}
    assert auto["D04"]["tier"] == POINT_IN_TIME_LABEL == "not applicable (point-in-time field)"
    assert auto["D04"]["reason"] == reasons[-1]  # the reason text is kept
    assert auto["D01"]["tier"] == "HIGH" and auto["D09"]["tier"] == "LOW"  # only point-in-time ones are relabelled
    html = render_html(collect(settings, ops, RUN, mask))
    assert "not applicable (point-in-time field)" in html and "version (incl. failed attempts)" in html


def test_generation_cost_counts_only_the_generating_invocation_of_versions_in_use(run) -> None:
    from pipelineiq.codegen.registry import Registry

    settings, ops = run
    registry = Registry(settings.storage_root)
    ok = registry.add("fpA", "code", "tests", 0, None, table_id="E1", status="tests_passed", kind="silver")
    registry.add("fpB", "code", "tests", 0, None, table_id="E2", status="generated", kind="silver")  # never passed
    ops.rows = [
        # an abandoned first attempt of E1: spent tokens, never written
        action("silver_code_generator", "agent_step", {"tokens": 1000}),
        action("silver_loop", "generate_code", {"entity": "E1", "fingerprint": "fpA"}),
        action("silver_loop", "silver_generation_failed", {"entity": "E1"}, "failed"),
        # the generating invocation of the version in use: code, tests, one heal (one test call was rejected)
        action("silver_code_generator", "agent_step", {"tokens": 100}),
        action("silver_loop", "generate_code", {"entity": "E1", "fingerprint": "fpA"}),
        action("silver_test_generator", "agent_step", {"tokens": 50}, "rejected"),
        action("silver_healer", "agent_step", {"tokens": 30}),
        action("silver_loop", "silver_written", {"entity": "E1", "version": ok.number, "attempts": 1, "llm_calls": 3}),
        # E2's version is not held as passed by the registry: not counted
        action("silver_code_generator", "agent_step", {"tokens": 7}),
        action("silver_loop", "generate_code", {"entity": "E2", "fingerprint": "fpB"}),
        action("silver_loop", "silver_written", {"entity": "E2", "version": 1, "attempts": 0, "llm_calls": 1}),
        # a later invocation reuses E1: no new calls, same version
        action("silver_loop", "registry_reuse", {"entity": "E1", "fingerprint": "fpA", "version": ok.number}),
        action("silver_loop", "silver_written", {"entity": "E1", "version": ok.number, "attempts": 0, "llm_calls": 0}),
    ]
    d = collect(settings, ops, RUN, mask)
    assert d["llm"]["silver"] == {"calls": 5, "tokens": 1187}  # every call that spent tokens, failed attempts too
    cost = d["generation_cost"]
    assert cost["tokens"] == 180 and cost["calls"] == 3 and cost["per_stage"] == {"silver": {"calls": 3, "tokens": 180}}
    assert cost["not_in_log"] == ["silver/E2"]
    html = render_html(d)
    assert "all attempts including failed ones" in html and "one-time generation cost of the versions now in use" in html


# ---- schema drift section ------------------------------------------------------------------------------------------

def _drift_world(settings: Settings, ops: ReportOps) -> None:
    from pipelineiq.codegen.registry import Registry

    drift = settings.storage_root / "drift" / f"run_id={RUN}"
    drift.mkdir(parents=True)
    finding = {"type": "COLUMN_RENAMED_CANDIDATE", "from": "kwh", "to": "reading", "score": 0.9, "type_hint": "number",
               "evidence": {}, "touches_spec": True, "requires_approval": True}
    added = {"type": "COLUMN_ADDED", "column": "quality", "type_hint": "text", "touches_spec": False, "requires_approval": False}
    (drift / "drift_report.json").write_text(json.dumps({
        "run_id": RUN, "previous_run_id": "run_prev", "mode": "inherit", "totals": {},
        "tables": [{"logical_id": "a|csv|data", "previous": {"source_file": "a.csv", "table": "data"},
                    "current": {"source_file": "a.csv", "table": "data"}, "findings": [finding, added], "needs_approval": True}]}))
    spec = settings.storage_root / "spec" / f"run_id={RUN}"
    (spec / "spec_diff.json").write_text(json.dumps({
        "tables": [{"table_id": "T01", "mappings_changed": [{"field": "obs.value", "from": "kwh", "to": "reading"}],
                    "columns_added": ["quality"], "columns_removed": []}],
        "decisions": {"inherited": ["D01", "D02"], "new": ["DR_T01", "DX_T01"], "requiring_approval": ["DR_T01"]}}))
    approved = json.loads((spec / "pipeline_spec.approved.json").read_text())
    approved.update(version=2, parent={"run_id": "run_prev", "version": 1, "content_hash": "x"})
    approved["decisions"].append({"id": "DR_T01", "kind": "schema_drift_mapping", "summary": "T01 schema drift: kwh -> reading",
                                  "tier": "MEDIUM", "status": "approved", "approval_required": True, "reasons": []})
    (spec / "pipeline_spec.approved.json").write_text(json.dumps(approved))
    ops.create_approval_request("dsn", RUN, "DR_T01", "T01 schema drift: kwh -> reading", [], {}, [])
    ops.decide_approval("dsn", 2, "approved", "alice", None)
    registry = Registry(settings.storage_root)
    v = registry.set_status(registry.add("fpnew", "x = 2\n", "t", 0, None, table_id="T01", logical_id="a|csv|data"), "tests_passed")
    registry.record_lineage(v, "x = 1\n", "fpold/v1")
    ops.rows = [action("bronze_loop", "evolve_start", {"table_id": "T01", "fingerprint": "fpnew", "parent_fingerprint": "fpold", "parent_version": 1}),
                action("test_generator", "llm_call", {"tokens": 30}),
                action("bronze_loop", "bronze_written", {"table_id": "T01", "version": 1, "attempts": 0, "llm_calls": 1}),
                action("bronze_loop", "registry_reuse", {"table_id": "T02", "fingerprint": "other", "version": 1}),
                action("bronze_loop", "bronze_written", {"table_id": "T02", "version": 1, "attempts": 0, "llm_calls": 0})]
    ops.previous = [action("bronze_loop", "generate_code", {"table_id": "T01", "fingerprint": "fpold"}),
                    action("code_generator", "llm_call", {"tokens": 400}), action("test_generator", "llm_call", {"tokens": 100}),
                    action("bronze_loop", "bronze_written", {"table_id": "T01", "version": 1, "attempts": 0, "llm_calls": 2})]


def test_drift_section_reports_findings_decisions_code_diff_and_tokens_against_fresh_generation(run, monkeypatch) -> None:
    settings, ops = run
    monkeypatch.setattr(ReportOps, "list_agent_actions", lambda self, dsn, run_id: self.previous if run_id == "run_prev" else self.rows)
    _drift_world(settings, ops)
    d = collect(settings, ops, RUN, mask)["drift"]
    assert d["mode"] == "inherit" and d["previous_run"] == "run_prev" and d["spec_version"] == 2
    assert [(f["type"], f["approval"]) for f in d["findings"]] == [("COLUMN_RENAMED_CANDIDATE", True), ("COLUMN_ADDED", False)]
    assert d["decisions"]["inherited"] == 2 and d["decisions"]["new"] == ["DR_T01", "DX_T01"]
    assert [(c["id"], c["status"], c["by"]) for c in d["decisions"]["changed"]] == [("D03", "approved", "alice"), ("DR_T01", "approved", "alice")]
    (e,) = d["evolution"]
    assert (e["stage"], e["unit"], e["parent"], e["heals"], e["mode"]) == ("bronze", "T01", "fpold/v1", 0, "evolved")
    assert e["diff"] == {"added": 1, "removed": 1} and e["tokens"] == 30 and e["fresh_estimate"] == 500
    html = render_html(collect(settings, ops, RUN, mask))
    for needle in ("Schema drift", "kwh -&gt; reading (score 0.9", "COLUMN_ADDED", "+1 / -1", "2 inherited unchanged"):
        assert needle in html


def test_a_run_without_a_drift_report_says_so(run) -> None:
    settings, ops = run
    d = collect(settings, ops, RUN, mask)
    assert d["drift"] is None and "no drift analysis for this run" in render_html(d)
