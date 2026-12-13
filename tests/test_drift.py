import json

import pytest
from conftest import FakeOps
from drift_support import USED, edit_csv, land_and_profile, renamed, two_runs

from pipelineiq.agents.planner_agent import spec_path
from pipelineiq.codegen.lineage import DRIFT_REPORT, drift_dir, load_lineage
from pipelineiq.drift import (
    ADDED,
    FORMAT_CHANGED,
    REMOVED,
    RENAMED,
    ROWCOUNT_CHANGED,
    TYPE_CHANGED,
    detect_drift,
    detect_table,
    used_columns,
)
from pipelineiq.drift_plan import SPEC_DIFF, plan_drift, previous_approved_run
from pipelineiq.spec_approval import decide, finalize_spec
from pipelineiq.table_identity import logical_table_id, match_tables, normalize_stem


def kinds(report: dict) -> list[str]:
    return sorted(f["type"] for t in report["tables"] for f in t["findings"])


def findings_of(report: dict, file: str = "calls.csv") -> list[dict]:
    return next(t for t in report["tables"] if t["current"]["source_file"] == file)["findings"]


# ---- table identity ----------------------------------------------------------------------------------------------

def test_normalize_stem_drops_digit_only_parts_and_keeps_the_rest() -> None:
    assert normalize_stem("Readings_20130327_20130405.CSV") == "readings"
    assert normalize_stem("a-b 2024 c.csv") == "a_b_c"
    assert normalize_stem("2024.csv") == "2024"  # a name made only of digits stays as it is
    assert logical_table_id("calls_20240501.csv", "data") == logical_table_id("calls_20240601.csv", "data") == "calls|csv|data"
    assert logical_table_id("calls.csv", "data") != logical_table_id("calls.csv", "other")
    assert logical_table_id("calls.csv", "data") != logical_table_id("calls.json", "data")


def test_match_tables_pairs_unique_identities_and_never_guesses_on_ambiguity() -> None:
    m = match_tables([("calls_1.csv", "data"), ("subs.csv", "data")], [("calls_2.csv", "data"), ("new.csv", "data")])
    assert m["pairs"] == {"calls|csv|data": (("calls_1.csv", "data"), ("calls_2.csv", "data"))}
    assert set(m["only_previous"]) == {"subs|csv|data"} and set(m["only_current"]) == {"new|csv|data"}
    ambiguous = match_tables([("calls_1.csv", "data"), ("calls_2.csv", "data")], [("calls_3.csv", "data")])
    assert ambiguous["pairs"] == {} and set(ambiguous["only_previous"]) == {"calls|csv|data"}


# ---- detector ----------------------------------------------------------------------------------------------------

def test_detector_finds_a_rename_with_evidence_and_a_computed_score(telecom_settings, telecom_gate) -> None:
    previous, current = two_runs(telecom_settings, telecom_gate, {"calls.csv": renamed("calls.csv", {"duration_sec": "call_seconds"})})
    report = detect_drift(previous, current, USED)
    assert report["mode"] == "inherit"
    (rename,) = [f for f in findings_of(report) if f["type"] == RENAMED]
    assert (rename["from"], rename["to"]) == ("duration_sec", "call_seconds") and rename["type_hint"] == "number"
    assert 0.6 <= rename["score"] <= 1 and rename["touches_spec"] and rename["requires_approval"]
    assert set(rename["evidence"]) >= {"range", "name"}
    assert kinds(report) == [RENAMED] and report["totals"]["tables_needing_approval"] == 1


def test_detector_finds_added_removed_type_format_and_rowcount_changes(telecom_settings, telecom_gate) -> None:
    def change(header, rows):
        keep = [i for i, h in enumerate(header) if h != "exported_at"]  # one column gone
        out = []
        for r in rows * 2:  # doubled row count
            r = [r[i] for i in keep]
            r[2] = r[2].replace("2024-05-01 ", "01/05/2024 ")  # another date format
            r[3] = "slow"  # numbers become text
            out.append([*r, "E"])  # and one new column
        return [header[i] for i in keep] + ["quality"], out

    previous, current = two_runs(telecom_settings, telecom_gate, {"calls.csv": edit_csv("calls.csv", change)})
    found = {f["type"]: f for f in findings_of(detect_drift(previous, current, USED))}
    assert {ADDED, REMOVED, TYPE_CHANGED, FORMAT_CHANGED, ROWCOUNT_CHANGED} <= set(found)
    assert found[ADDED]["column"] == "quality" and found[ADDED]["requires_approval"] is False
    assert found[REMOVED]["column"] == "exported_at" and found[REMOVED]["touches_spec"] is False
    assert found[TYPE_CHANGED]["column"] == "duration_sec" and (found[TYPE_CHANGED]["from"], found[TYPE_CHANGED]["to"]) == ("number", "text")
    assert found[FORMAT_CHANGED]["column"] == "call_start" and found[FORMAT_CHANGED]["requires_approval"] is True
    assert found[ROWCOUNT_CHANGED]["from"] == 24 and found[ROWCOUNT_CHANGED]["to"] == 48


def test_a_removed_column_the_spec_used_needs_approval_and_an_unused_one_does_not() -> None:
    old = {"row_count": 5, "columns": {"a": {"numeric_share": 1.0, "numeric_min": 1, "numeric_max": 9}, "b": {"blank_share": 0.0}}}
    new = {"row_count": 5, "columns": {}}
    used = {f["column"]: f["requires_approval"] for f in
            [{**f, "requires_approval": f["touches_spec"]} for f in detect_table(old, new, {"a"})]}
    assert used == {"a": True, "b": False}


def test_an_identical_delivery_has_zero_findings_and_zero_approvals(telecom_settings, telecom_gate) -> None:
    previous, current = two_runs(telecom_settings, telecom_gate)
    report = detect_drift(previous, current, USED)
    assert report["mode"] == "inherit" and report["totals"]["findings"] == 0 and kinds(report) == []
    ops = FakeOps()
    out = plan_drift(telecom_settings, ops, "run_b", emit=lambda _l: None)
    assert out.mode == "inherit" and out.approval_ids == {} and ops.approvals == {}
    approved = json.loads(out.finalized.read_text())  # nothing to decide: finalized at once
    assert approved["version"] == 2 and approved["parent"]["run_id"] == "run_a"
    assert all(d["status"] == "inherited" and not d["approval_required"] for d in approved["decisions"])


def test_a_table_that_disappears_means_full_planning(telecom_settings, telecom_gate) -> None:
    previous = land_and_profile(telecom_settings, telecom_gate, "run_a")
    current = json.loads(json.dumps(previous))
    current["files"] = [f for f in current["files"] if f["file_name"] != "subscribers.csv"]
    report = detect_drift(previous, current, USED)
    assert report["mode"] == "full_planning_required" and report["problems"]


def test_used_columns_come_from_mappings_transformations_and_rule_bindings(telecom_settings, telecom_gate) -> None:
    from drift_support import approved_previous_spec

    previous = land_and_profile(telecom_settings, telecom_gate, "run_a")
    assert used_columns(approved_previous_spec(telecom_settings, previous)) == USED


# ---- planner in drift mode ---------------------------------------------------------------------------------------

def rename_both(telecom_settings, telecom_gate):
    return two_runs(telecom_settings, telecom_gate, {
        "calls.csv": renamed("calls.csv", {"duration_sec": "call_seconds"}),
        "subscribers.csv": renamed("subscribers.csv", {"plan": "plan_type"})})


def test_one_approval_per_changed_table_inherits_the_rest_and_refers_to_column_ids(telecom_settings, telecom_gate) -> None:
    rename_both(telecom_settings, telecom_gate)
    ops = FakeOps()
    out = plan_drift(telecom_settings, ops, "run_b", emit=lambda _l: None)
    assert out.mode == "inherit" and out.finalized is None
    assert sorted(out.approval_ids) == ["DR_T01", "DR_T02"] and len(ops.approvals) == 2  # ONE request per table
    draft = json.loads(spec_path(telecom_settings, "run_b").read_text())
    by_id = {d["id"]: d for d in draft["decisions"]}
    assert by_id["D1"]["status"] == "inherited" and not by_id["D1"]["approval_required"]
    assert any("inherited from run run_a decision D1" in r for r in by_id["D1"]["reasons"])
    request = ops.approvals[out.approval_ids["DR_T01"]]
    assert request["summary"].startswith("T01 schema drift:") and "duration_sec -> call_seconds" in request["summary"]
    assert all(ref.startswith(("T", "C")) for ref in request["evidence"][:2])
    assert request["proposed"]["tier"] in ("MEDIUM", "LOW") and len(request["alternatives"]) == 2
    calls = next(s for s in draft["sources"] if s["source_file"] == "calls.csv")
    assert {m["field"]: m["column"] for m in calls["mappings"]}["call_record.duration_sec"] == "call_seconds"
    log = [(a, b) for a, b, _, _ in ops.actions]
    assert ("drift", "drift_detected") in log and ("drift", "decisions_inherited") in log


def test_approving_creates_version_two_with_a_diff_and_the_parent_hash(telecom_settings, telecom_gate) -> None:
    rename_both(telecom_settings, telecom_gate)
    ops = FakeOps()
    out = plan_drift(telecom_settings, ops, "run_b", emit=lambda _l: None)
    with pytest.raises(Exception, match="open decisions"):
        finalize_spec(ops, "dsn", telecom_settings, "run_b")
    for approval_id in out.approval_ids.values():
        decide(ops, "dsn", approval_id, "approve", "tester")
    approved = json.loads(finalize_spec(ops, "dsn", telecom_settings, "run_b").read_text())
    previous = json.loads(spec_path(telecom_settings, "run_a", approved=True).read_text())
    assert approved["version"] == 2 and approved["parent"] == {
        "run_id": "run_a", "version": 1, "content_hash": previous["approval"]["content_hash"]}
    diff = json.loads((spec_path(telecom_settings, "run_b").parent / SPEC_DIFF).read_text())
    assert diff["from"]["version"] == 1 and diff["to"]["version"] == 2
    calls = next(t for t in diff["tables"] if t["source_file"] == "calls.csv")
    assert calls["mappings_changed"] == [{"field": "call_record.duration_sec", "from": "duration_sec", "to": "call_seconds"}]
    assert sorted(diff["decisions"]["requiring_approval"]) == ["DR_T01", "DR_T02"] and "D1" in diff["decisions"]["inherited"]


def test_an_added_column_nothing_uses_is_ignored_and_logged_without_approval(telecom_settings, telecom_gate) -> None:
    two_runs(telecom_settings, telecom_gate, {"calls.csv": edit_csv("calls.csv", lambda h, r: ([*h, "quality"], [[*x, "E" if i % 5 == 0 else ""] for i, x in enumerate(r)]))})
    ops = FakeOps()
    out = plan_drift(telecom_settings, ops, "run_b", emit=lambda _l: None)
    assert out.approval_ids == {} and out.finalized is not None
    approved = json.loads(out.finalized.read_text())
    (extra,) = [d for d in approved["decisions"] if d["id"].startswith("DX_")]
    assert extra["status"] == "auto_accepted" and extra["tier"] == "HIGH" and "quality" in extra["summary"]
    ignored = [d for _, a, d, _ in ops.actions if a == "ignored_extra_column"]
    assert ignored and "kept in Bronze" in ignored[0]["treatment"]


def test_the_drift_report_is_saved_with_the_lineage_of_the_previous_versions(telecom_settings, telecom_gate) -> None:
    two_runs(telecom_settings, telecom_gate, {"calls.csv": renamed("calls.csv", {"duration_sec": "call_seconds"})})
    plan_drift(telecom_settings, FakeOps(), "run_b", emit=lambda _l: None)
    saved = json.loads((drift_dir(telecom_settings, "run_b") / DRIFT_REPORT).read_text())
    assert saved["previous_run_id"] == "run_a" and saved["mode"] == "inherit"
    lineage = load_lineage(telecom_settings, "run_b")
    assert set(lineage["bronze"]) == {"calls|csv|data", "subscribers|csv|data"} and set(lineage["silver"]) == {"call_record", "subscriber"}
    assert load_lineage(telecom_settings, "run_a") == {}


def test_no_earlier_approved_run_means_full_planning(telecom_settings, telecom_gate) -> None:
    land_and_profile(telecom_settings, telecom_gate, "run_a")
    out = plan_drift(telecom_settings, FakeOps(), "run_a", emit=lambda _l: None)
    assert out.mode == "none" and previous_approved_run(telecom_settings, "run_a", "telecom_min") is None
    assert not spec_path(telecom_settings, "run_a").exists()
