"""Evaluator: the only reader of a dataset's answer key, never an input to generation."""

import json
import re
import subprocess
from datetime import UTC, date, datetime
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from pipelineiq.evaluation.evaluator import (
    ANSWER_KEY_DIR,
    evaluate,
    find_config,
    load_answer_key,
    load_run_outputs,
    render_markdown,
    run_evaluation,
)
from pipelineiq.settings import Settings

ROOT = Path(__file__).resolve().parents[1]
ALLOWED_READERS = {"src/pipelineiq/evaluation/evaluator.py", "scripts/pipeline/run_evaluation.py"}
RUN = "run_test"

CONFIG = {
    "dataset": "toy_v1", "dataset_dir": "data/toy", "rule_pack": "toy_pack", "manifest": "manifest.json",
    "outcomes": "outcomes.csv", "pii": "pii.csv", "gaps": "gaps.csv",
    "outcome_columns": {"record_ref": "ref", "entity": "kind", "status": "status", "reason_code": "reason",
                        "flag": "flag", "value": "value", "timestamp": "ts"},
    "status_values": {"silver": "KEEP", "quarantine": "DROP"},
    "pii_columns": {"source_file": "file", "locator": "loc", "column": "col", "entity_type": "type", "text": "text"},
    "gap_columns": {"cause": "cause"},
    "entities": {"obs": {"entity": "observation", "value_field": "amount", "timestamp_field": "at"}},
    "value_abs_tolerance": 1e-6,
}
OUTCOMES = """ref,kind,status,reason,flag,value,ts
a.csv|row=1,obs,KEEP,,,1.5,2020-01-01T00:00:00+00:00
a.csv|row=2,obs,KEEP,,CONVERTED,0.002,2020-01-01T00:30:00+00:00
a.csv|row=3,obs,DROP,BAD_TIME,,,
a.csv|row=4,obs,DROP,MISSING,,,
a.csv|row=5,obs,KEEP,,MASKED,7,2020-01-01T01:00:00+00:00
"""


def _parquet(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


@pytest.fixture
def world(tmp_path: Path) -> tuple[Path, Path]:
    key = tmp_path / "data" / "toy" / ANSWER_KEY_DIR
    key.mkdir(parents=True)
    (key / "outcomes.csv").write_text(OUTCOMES, encoding="utf-8")
    (key / "pii.csv").write_text("file,loc,col,type,text\na.csv,row=5,note,PERSON,Ann Lee\n", encoding="utf-8")
    (key / "gaps.csv").write_text("cause\noutage\noutage\nlate\n", encoding="utf-8")
    (tmp_path / "data" / "toy" / "manifest.json").write_text(json.dumps(
        {"reconciliation": {"landed": 5}, "expected_by_reason": {"BAD_TIME": 1, "MISSING": 1}}), encoding="utf-8")
    cfg_dir = tmp_path / "config" / "evaluation"
    cfg_dir.mkdir(parents=True)
    (cfg_dir / "toy_v1.yaml").write_text(yaml.safe_dump(CONFIG), encoding="utf-8")
    lake = tmp_path / "lake"
    _parquet(lake / "bronze" / f"run_id={RUN}" / "T01.parquet", [
        {"record_ref": f"a.csv|row={i}", "source_file": "a.csv", "locator": f"row={i}", "load_ts": "x", "run_id": RUN,
         "when": w, "amt": v, "note": n}
        for i, w, v, n in [(1, "2020-01-01 00:00", "1.5", None), (2, "2020-01-01 00:30", "2", None),
                           (3, "2099-01-01 00:00", "3", None), (4, "2020-01-01 00:00", "", None),
                           (5, "2020-01-01 01:00", "7", "call Ann Lee")]])
    ts = pa.timestamp("us", tz="UTC")
    silver = pa.table({
        "record_ref": ["a.csv|row=1", "a.csv|row=2", "a.csv|row=3", "a.csv|row=5"],
        "source_table": ["T01"] * 4,
        "at": pa.array([1577836800000000, 1577838600000000, 4070908800000000, 1577840400000000], ts),
        "amount": [1.5, 2.0, 3.0, 7.0],
        "note": [None, None, None, "call Ann Lee"],
        "flags": [[], [], [], ["MASKED", "EXTRA"]],
    })
    (lake / "silver" / f"run_id={RUN}").mkdir(parents=True)
    pq.write_table(silver, lake / "silver" / f"run_id={RUN}" / "observation.parquet")
    _parquet(lake / "quarantine" / f"run_id={RUN}" / "observation.parquet", [
        {"record_ref": "a.csv|row=4", "source_table": "T01", "reason_code": "MISSING", "rule_ids": ["r1"],
         "raw_values": "{}"}])
    (lake / "spec" / f"run_id={RUN}").mkdir(parents=True)
    (lake / "spec" / f"run_id={RUN}" / "pipeline_spec.approved.json").write_text(json.dumps({"rule_pack": "toy_pack"}))
    return tmp_path, lake


def _result(world: tuple[Path, Path]) -> dict:
    root, lake = world
    return evaluate(CONFIG, load_answer_key(root, CONFIG), load_run_outputs(lake, RUN), RUN)


def test_classification_confusion_and_reason_code_scores(world: tuple[Path, Path]) -> None:
    r = _result(world)
    assert r["headline"]["records"] == 5
    assert r["headline"]["status_accuracy"] == 0.8 and r["headline"]["classification_mismatches"] == 1
    per = r["reason_codes"]["per_code"]
    assert per["BAD_TIME"] == {"expected": 1, "actual": 0, "tp": 0, "precision": None, "recall": 0.0}
    assert per["MISSING"]["precision"] == 1.0 and per["MISSING"]["recall"] == 1.0
    assert per["SILVER"]["precision"] == 0.75 and per["SILVER"]["recall"] == 1.0
    assert {"expected": "BAD_TIME", "actual": "SILVER", "count": 1} in r["confusion"]
    example = r["classification_mismatches"]["examples"]["BAD_TIME -> SILVER"][0]
    assert example["record_ref"] == "a.csv|row=3"
    assert example["bronze_raw"]["when"] == "2099-01-01 00:00"  # Bronze raw values explain the mismatch


def test_flags_values_pii_counts_and_gaps(world: tuple[Path, Path]) -> None:
    r = _result(world)
    flags = r["flags"]["per_flag"]
    assert flags["CONVERTED"]["fn"] == 1 and flags["CONVERTED"]["recall"] == 0.0
    assert flags["MASKED"]["tp"] == 1 and flags["EXTRA"]["fp"] == 1
    assert r["values"]["value"] == {"compared": 3, "match": 2}  # 2.0 vs expected 0.002 (no unit conversion)
    assert r["values"]["timestamp"] == {"compared": 3, "match": 3}
    assert r["values"]["examples"]["value"][0]["bronze_raw"]["amt"] == "2"
    assert r["pii"]["leaked"] == 1 and r["headline"]["pii_spans_leaked"] == 1
    assert r["row_counts"]["silver"] == {"expected": 3, "actual": 4}
    assert r["row_counts"]["bronze_actual"] == 5 and r["row_counts"]["landed_expected"] == 5
    assert r["reason_codes"]["counts"]["BAD_TIME"] == {"expected": 1, "actual": 0}
    assert r["gaps"]["expected_by_cause"] == {"outage": 2, "late": 1} and r["gaps"]["actual"] is None
    md = render_markdown(r)
    assert "BAD_TIME -> SILVER" in md and "a.csv|row=3" in md and "2099-01-01 00:00" in md


def test_run_evaluation_finds_config_by_rule_pack_and_writes_reports(world: tuple[Path, Path]) -> None:
    root, lake = world
    assert find_config(root, "toy_pack").name == "toy_v1.yaml"
    result, json_path, md_path = run_evaluation(Settings(project_root=root, storage_root=lake), RUN)
    assert json_path == lake / "eval" / f"run_id={RUN}" / "evaluation.json" and md_path.is_file()
    assert json.loads(json_path.read_text())["headline"] == result["headline"]


def test_missing_answer_key_or_run_output_is_an_error(world: tuple[Path, Path], tmp_path: Path) -> None:
    root, lake = world
    with pytest.raises(FileNotFoundError):
        load_answer_key(tmp_path / "elsewhere", CONFIG)
    with pytest.raises(FileNotFoundError):
        load_run_outputs(lake, "run_other")


def test_only_the_evaluator_mentions_the_answer_key() -> None:
    offenders = []
    for folder in ("src", "scripts"):
        for path in (ROOT / folder).rglob("*"):
            if path.is_file() and path.suffix in {".py", ".md", ".sh", ".yaml", ".yml", ".json", ".txt"}:
                rel = path.relative_to(ROOT).as_posix()
                if "ground_truth" in path.read_text(encoding="utf-8", errors="ignore") and rel not in ALLOWED_READERS:
                    offenders.append(rel)
    assert offenders == []


def test_generation_code_never_imports_the_evaluation_package() -> None:
    pattern = re.compile(r"pipelineiq\.evaluation|from\s+\.+evaluation|import\s+evaluation\b")
    offenders = [p.relative_to(ROOT).as_posix() for p in (ROOT / "src" / "pipelineiq").rglob("*.py")
                 if "evaluation" not in p.relative_to(ROOT / "src" / "pipelineiq").parts
                 and pattern.search(p.read_text(encoding="utf-8"))]
    assert offenders == []
    for md in (ROOT / "src" / "pipelineiq" / "agents" / "definitions").glob("*.md"):
        text = md.read_text(encoding="utf-8")
        assert "evaluation.json" not in text and "lake/eval" not in text, md.name


def test_agents_planner_profiler_and_prompt_builders_load_without_the_evaluator() -> None:
    modules = ["pipelineiq.agents.planner_agent", "pipelineiq.agents.profiler_agent", "pipelineiq.codegen.silver_loop",
               "pipelineiq.codegen.silver", "pipelineiq.codegen.silver_contract", "pipelineiq.codegen.bronze_loop",
               "pipelineiq.guarded_llm", "pipelineiq.rulepack", "pipelineiq.profiler"]
    code = ("import sys\n" + "".join(f"import {m}\n" for m in modules)
            + "print(sorted(m for m in sys.modules if m.startswith('pipelineiq.evaluation')))")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True,
                         env={"PYTHONPATH": str(ROOT / "src"), "PATH": "/usr/bin:/bin"})
    assert out.stdout.strip() == "[]"


GOLD_CONFIG = CONFIG | {
    "gap_columns": {"key": "dev", "timestamp": "at", "cause": "cause"},
    "gap_reason_map": {"QUARANTINED": "{code}", "EXPLAINED_BY_EVENT": "GAP_EXPLAINED", "UNEXPLAINED": "GAP_UNEXPLAINED"},
    "gold": {
        "file": "gold.csv",
        "key_columns": {"group": "owner", "day": "date", "value": "total", "charge": "cost", "expected": "n_exp",
                        "present": "n_present", "label": "plan"},
        "outputs": {"measure": "usage", "charge": "cost", "gaps": "gaps"},
        "ours": {"key": "dev", "day": "day", "value": "total", "charge": "cost", "expected": "n_exp",
                 "present": "n_present", "labels": "plans", "label_amounts": "plan_amounts", "gap_timestamp": "at",
                 "reason": "reason"},
        "group_by": {"entity": "device", "key": "dev", "group": "owner"},
        "measure": {"entity": "reading", "key": "dev", "timestamp": "at", "value": "amount"},
        "assignments": {"entity": "plan_assignment", "group": "owner", "label": "plan"},
        "rates": {"entity": "price", "label": "plan"},
        "events": {"entity": "event", "key": "dev", "timestamp": "at"},
        "value_tolerance": 1e-6, "money_tolerance": 0.005,
    },
}


def _gold_world(world: tuple[Path, Path]) -> dict:
    root, lake = world
    key = root / "data" / "toy" / ANSWER_KEY_DIR
    (key / "gold.csv").write_text("owner,date,total,cost,n_exp,n_present,plan\nO1,2020-01-01,4.0,0.9,4,3,A\n"
                                  "O2,2020-01-01,1.0,0.1,2,2,B\n", encoding="utf-8")
    (key / "gaps.csv").write_text("dev,at,cause\nD2,2020-01-01T00:30:00Z,MISSING\nD1,2020-01-01T01:00:00Z,BAD_TIME\n"
                                  "D3,2020-01-01T00:00:00Z,GAP_EXPLAINED\n", encoding="utf-8")
    silver, gold = lake / "silver" / f"run_id={RUN}", lake / "gold" / f"run_id={RUN}"
    ts = lambda text: datetime.fromisoformat(text).replace(tzinfo=UTC)  # noqa: E731
    _parquet(silver / "device.parquet", [{"record_ref": f"d|{d}", "dev": d, "owner": "O1"} for d in ("D1", "D2")])
    _parquet(silver / "reading.parquet", [
        {"record_ref": f"r|{i}", "dev": d, "at": ts(t), "amount": v}
        for i, (d, t, v) in enumerate([("D1", "2020-01-01T00:00", 1.0), ("D1", "2020-01-01T00:30", 2.0),
                                       ("D2", "2020-01-01T00:00", 1.0)])])
    _parquet(silver / "plan_assignment.parquet", [{"record_ref": "p|1", "owner": "O1", "plan": "A", "from": "2019-01-01"}])
    _parquet(silver / "price.parquet", [{"record_ref": "x|1", "plan": "A", "rate": 0.2},
                                        {"record_ref": "x|2", "plan": "B", "rate": 9.0}])
    _parquet(silver / "event.parquet", [{"record_ref": "e|1", "dev": "D1", "at": ts("2020-01-01T00:55"), "type": "OFF"}])
    _parquet(lake / "quarantine" / f"run_id={RUN}" / "reading.parquet", [
        {"record_ref": "r|9", "source_table": "T02", "reason_code": "BAD_TIME", "rule_ids": ["r2"],
         "raw_values": '{"dev": "D1", "at": "2099-01-01 01:00"}'}])
    _parquet(gold / "usage.parquet", [
        {"dev": "D1", "day": date(2020, 1, 1), "total": 3.0, "n_exp": 2, "n_present": 2},
        {"dev": "D2", "day": date(2020, 1, 1), "total": 1.0, "n_exp": 2, "n_present": 1}])
    _parquet(gold / "cost.parquet", [
        {"dev": "D1", "day": date(2020, 1, 1), "cost": 0.6, "plans": ["A"], "plan_amounts": [0.6]},
        {"dev": "D2", "day": date(2020, 1, 1), "cost": 0.2, "plans": ["A"], "plan_amounts": [0.2]}])
    _parquet(gold / "gaps.parquet", [
        {"dev": "D2", "at": ts("2020-01-01T00:30"), "day": date(2020, 1, 1), "reason": "QUARANTINED:MISSING"},
        {"dev": "D1", "at": ts("2020-01-01T01:00"), "day": date(2020, 1, 1), "reason": "UNEXPLAINED"}])
    return evaluate(GOLD_CONFIG, load_answer_key(root, GOLD_CONFIG), load_run_outputs(lake, RUN), RUN)


def test_gold_values_and_charges_roll_up_to_the_key_grain_with_inputs(world: tuple[Path, Path]) -> None:
    r = _gold_world(world)
    g = r["gold"]
    m = g["metrics"]
    assert g["expected_rows"] == 2 and g["compared"] == 1 and g["mismatch_counts"]["missing"] == 1
    assert m["value_match"] == 1 and m["value_max_abs_diff"] == 0.0  # D1 3.0 + D2 1.0 == key 4.0
    assert m["charge_match"] == 0 and abs(m["charge_max_abs_diff"] - 0.1) < 1e-9
    assert m["counts_match"] == 1 and m["label_match"] == 1
    ex = g["examples"]["charge"][0]
    assert ex["id"] == "O1 2020-01-01" and abs(ex["actual"]["charge"] - 0.8) < 1e-9
    assert ex["inputs"]["keys"]["D1"]["silver_intervals"] == 2 and ex["inputs"]["keys"]["D1"]["silver_sum"] == 3.0
    assert ex["inputs"]["keys"]["D1"]["our_gap_reasons"] == {"UNEXPLAINED": 1}
    assert [a["plan"] for a in ex["inputs"]["assignments"]] == ["A"] and ex["inputs"]["rates"] == [{"plan": "A", "rate": 0.2}]
    assert r["headline"]["gold_charge_match_rate"] == 0.0 and r["headline"]["gold_value_match_rate"] == 1.0


def test_gap_report_per_interval_reason_mapping_and_evidence(world: tuple[Path, Path]) -> None:
    r = _gold_world(world)
    g = r["gaps"]
    assert g["actual"] == 2 and g["slots_in_both"] == 2 and g["only_in_key"] == 1 and g["only_in_ours"] == 0
    assert g["reason_accuracy"] == 0.5 and r["headline"]["gap_reason_accuracy"] == 0.5
    assert g["per_cause"]["MISSING"] == {"expected": 1, "actual": 1, "tp": 1, "precision": 1.0, "recall": 1.0}
    assert {"expected": "BAD_TIME", "actual": "UNEXPLAINED", "count": 1} in g["cross_tab"]
    ex = g["examples"]["BAD_TIME -> GAP_UNEXPLAINED"][0]
    assert ex["inputs"]["quarantined_records_of_key"][0]["reason_code"] == "BAD_TIME"  # why the key calls it BAD_TIME
    assert ex["inputs"]["events_that_day"][0]["type"] == "OFF"
    assert g["mismatch_counts"]["GAP_EXPLAINED -> NOT_A_GAP"] == 1
    md = render_markdown(r)
    assert "## Gold daily values and charges" in md and "BAD_TIME -> GAP_UNEXPLAINED" in md and "2099-01-01 01:00" in md


def test_gold_section_says_when_the_run_has_no_gold(world: tuple[Path, Path]) -> None:
    root, lake = world
    r = evaluate(GOLD_CONFIG, load_answer_key(root, GOLD_CONFIG), load_run_outputs(lake, RUN), RUN)
    assert "no gold output" in r["gold"]["note"] and r["gaps"]["actual"] is None
    assert "run run_gold.py" in render_markdown(r)
