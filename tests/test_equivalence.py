import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_report import ReportOps, mask

from pipelineiq.equivalence import compare_runs, write_equivalence
from pipelineiq.report import collect, render_html
from pipelineiq.settings import Settings

SILVER = [{"record_ref": f"a.csv|row={i}", "source_table": "T01", "value": 1.5 * i, "label": f"x{i}", "flags": ["F"]} for i in range(1, 4)]
QUAR = [{"record_ref": "a.csv|row=9", "source_table": "T01", "reason_code": "BAD", "rule_ids": ["r1"], "raw_values": "{}"}]
GOLD = [{"meter": "m1", "day": "2020-01-01", "total": 3.0, "reason": "A"}, {"meter": "m2", "day": "2020-01-01", "total": 4.0, "reason": "B"}]


def put(settings: Settings, run: str, silver=SILVER, quarantine=QUAR, gold=GOLD, bronze_rows=3) -> None:
    for layer, name, rows in (("silver", "obs", silver), ("quarantine", "obs", quarantine), ("gold", "daily", gold),
                              ("bronze", "T01", [{"record_ref": f"a.csv|row={i}", "col_" + run[-1]: "v"} for i in range(bronze_rows)])):
        folder = settings.storage_root / layer / f"run_id={run}"
        folder.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows), folder / f"{name}.parquet")


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    s = Settings(project_root=tmp_path, storage_root=tmp_path / "lake")
    put(s, "run_a")
    return s


def verdict(settings: Settings, **kw):
    put(settings, "run_b", **kw)
    return compare_runs(settings, "run_a", "run_b")


def test_identical_runs_are_equivalent_even_with_different_run_lineage_and_float_noise(settings) -> None:
    noisy = [{**r, "value": r["value"] + 1e-12, "run_id": "run_b", "load_ts": "later"} for r in SILVER]
    r = verdict(settings, silver=noisy, gold=[{**g, "total": g["total"] + 1e-8} for g in GOLD])
    assert r["verdict"] == "EQUIVALENT" and r["difference_count"] == 0
    assert {(x["layer"], x["entity"]) for x in r["rows"]} == {("bronze", "T01"), ("silver", "obs"), ("quarantine", "obs"), ("gold", "daily")}


def test_one_value_differs(settings) -> None:
    r = verdict(settings, silver=[SILVER[0], {**SILVER[1], "label": "changed"}, SILVER[2]])
    assert r["verdict"] == "DIFFERENT" and r["differences"] == ["silver/obs: a.csv|row=2.label: 'x2' != 'changed'"]


def test_a_missing_record_and_changed_quarantine_reason_and_gold(settings) -> None:
    r = verdict(settings, silver=SILVER[:2], quarantine=[{**QUAR[0], "reason_code": "OTHER"}], gold=[GOLD[0], {**GOLD[1], "reason": "Z"}])
    text = "\n".join(r["differences"])
    assert "silver/obs: a.csv|row=3: missing in candidate" in text and "quarantine/obs: a.csv|row=9.reason_code" in text
    assert "gold/daily" in text and r["verdict"] == "DIFFERENT"


def test_bronze_is_only_compared_by_rows_and_refs(settings) -> None:
    assert verdict(settings)["verdict"] == "EQUIVALENT"  # bronze column names differ between the runs
    assert verdict(settings, bronze_rows=2)["verdict"] == "DIFFERENT"


def test_an_extra_candidate_column_is_reported_and_a_dropped_one_is_listed_with_its_reason(settings) -> None:
    spec = settings.storage_root / "spec" / "run_id=run_b"
    spec.mkdir(parents=True)
    (spec / "pipeline_spec.approved.json").write_text(json.dumps({"decisions": [
        {"id": "DX_T01", "summary": "T01: columns not used are ignored: quality", "reasons": ["COLUMN_ADDED quality: no rule uses it"],
         "chosen": "Keep in Bronze; dropped from Silver."}, {"id": "D1", "summary": "x", "reasons": []}]}))
    r = verdict(settings, silver=[{**x, "quality": "E"} for x in SILVER])
    assert r["silver_columns_only_in_candidate"] == {"obs": ["quality"]} and r["verdict"] == "DIFFERENT"
    assert [d["decision"] for d in r["dropped_columns"]] == ["DX_T01"] and "no rule uses it" in r["dropped_columns"][0]["reason"]
    clean = compare_runs(settings, "run_a", "run_b")  # same files: still flagged
    assert clean["difference_count"] == 1


def test_report_shows_the_equivalence_section_only_when_the_file_exists(settings) -> None:
    r = verdict(settings, silver=SILVER[:2])
    write_equivalence(settings, r)
    for layer in ("bronze", "silver", "gold"):
        (settings.storage_root / layer / "run_id=run_b" / "reconciliation.json").write_text(json.dumps({"status": "ok"}))
    d = collect(settings, ReportOps(), "run_b", mask)
    html = render_html(d)
    assert "Equivalence with the previous run" in html and "DIFFERENT" in html and "missing in candidate" in html
    assert "Equivalence with the previous run" not in render_html({**d, "equivalence": None})
