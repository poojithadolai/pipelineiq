"""Evaluator: the only reader of a dataset's answer key, never an input to generation."""

import json
import re
import subprocess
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
