"""Gold orchestration for one run: approved spec + green Bronze + green Silver -> per-output loop -> reconciliation.

Gold reads only this run's validated silver tables (and, for the gap report, its quarantined records placed by the
platform). Every precondition is checked for THIS run; there is never a fallback to an older run.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from pipelineiq.agents.profiler_agent import load_profile
from pipelineiq.codegen.bronze import load_approved_spec
from pipelineiq.codegen.bronze_loop import OK_STATUSES
from pipelineiq.codegen.gold_contract import COMPLETE, EXPECTED, PRESENT, PRICED, QUARANTINE_INPUT_SUFFIX, REASON_COLUMN
from pipelineiq.codegen.gold_gates import close
from pipelineiq.codegen.gold_grid import build_grid
from pipelineiq.codegen.gold_loop import GOLD_STAGE
from pipelineiq.codegen.gold_plan import build_gold_plans
from pipelineiq.codegen.gold_prepare import quarantine_keys
from pipelineiq.codegen.registry import Registry
from pipelineiq.codegen.silver import require_green_bronze
from pipelineiq.codegen.silver_loop import EntityResult, SilverContext, run_entity
from pipelineiq.codegen.silver_plan import build_silver_plans
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.rulepack import RulePack, load_rule_pack
from pipelineiq.settings import Settings

AGENT = "gold_loop"


class SilverNotReconciled(RuntimeError):
    """The run has no green Silver reconciliation (never an older run's)."""


class GoldReconciliationError(RuntimeError):
    """The written Gold files break conservation or the grid identity."""


@dataclass
class GoldResult:
    run_id: str
    outputs: list[EntityResult]
    reconciliation: dict[str, Any]
    reconciliation_path: Path

    @property
    def ok(self) -> bool:
        return all(o.status in OK_STATUSES for o in self.outputs) and self.reconciliation["status"] == "ok"

    @property
    def tokens(self) -> int:
        return sum(o.tokens for o in self.outputs)

    @property
    def llm_calls(self) -> int:
        return sum(o.llm_calls for o in self.outputs)


def layer_dir(settings: Settings, layer: str, run_id: str) -> Path:
    return settings.storage_root / layer / f"run_id={run_id}"


def require_green_silver(settings: Settings, run_id: str, entities: list[str]) -> dict[str, Any]:
    """This run's Silver reconciliation is ok, covers ``entities`` and the files still match it."""
    path = layer_dir(settings, "silver", run_id) / "reconciliation.json"
    if not path.is_file():
        raise SilverNotReconciled(f"run {run_id} has no Silver reconciliation ({path}); run scripts/pipeline/run_silver.py first")
    rec = json.loads(path.read_text(encoding="utf-8"))
    by_entity = {e["entity"]: e for e in rec["entities"]}
    problems = [f"status is {rec['status']!r}"] if rec["status"] != "ok" else []
    for entity in entities:
        entry = by_entity.get(entity)
        if entry is None or not entry["ok"]:
            problems.append(f"{entity} is not reconciled")
            continue
        for layer, count in (("silver", entry["silver_rows"]), ("quarantine", entry["quarantine_rows"])):
            file = layer_dir(settings, layer, run_id) / f"{entity}.parquet"
            if not file.is_file() or pq.read_metadata(file).num_rows != count:
                problems.append(f"{layer}/{entity}.parquet no longer matches the Silver reconciliation")
    if problems:
        raise SilverNotReconciled(f"Silver of run {run_id} is not green: {'; '.join(problems)}; run run_silver.py again")
    return rec


def gold_inputs(settings: Settings, run_id: str, spec: dict[str, Any], pack: RulePack,
                profile: dict[str, Any]) -> dict[str, pa.Table]:
    """Every table any Gold plan needs: silver entities and the placed quarantine keys of the measure entity."""
    plans = build_gold_plans(pack)
    names = list(dict.fromkeys(n for p in plans.values() for n in p["inputs"]))
    tables: dict[str, pa.Table] = {}
    for name in names:
        entity = name.removesuffix(QUARANTINE_INPUT_SUFFIX)
        if name.endswith(QUARANTINE_INPUT_SUFFIX):
            silver_plan = build_silver_plans(spec, pack, profile)[entity]
            raw = pq.read_table(layer_dir(settings, "quarantine", run_id) / f"{entity}.parquet")
            tables[name] = quarantine_keys(pack, silver_plan, raw)
        else:
            tables[name] = pq.read_table(layer_dir(settings, "silver", run_id) / f"{entity}.parquet")
    return tables


def reconcile_gold(plans: dict[str, dict[str, Any]], results: list[EntityResult], tables: dict[str, pa.Table],
                   run_id: str) -> dict[str, Any]:
    """Silver vs Gold from the WRITTEN files: measure totals per key, grid identity, completeness, gap reasons."""
    any_plan = next(iter(plans.values()))
    m = any_plan["measure"]
    measure_rows = tables[m["entity"]].to_pylist()
    grid = build_grid(any_plan, measure_rows, tables[any_plan["population"]["entity"]].to_pylist())
    silver_total = sum(float(r[m["value"]] or 0.0) for r in measure_rows)
    on_grid = {k: sum(v.values()) for k, v in grid.values.items()}
    problems: list[str] = []
    rec: dict[str, Any] = {
        "run_id": run_id, "status": "ok", "measure": m, "calendar": any_plan["calendar"],
        "period": [str(grid.days[0]), str(grid.days[-1])] if grid.days else [],
        "silver_rows": len(measure_rows), "silver_total": silver_total,
        "silver_total_on_grid": sum(on_grid.values()),
        "silver_rows_outside_grid": len(grid.outside),
        "silver_total_outside_grid": sum(float(r.get(m["value"]) or 0.0) for r in grid.outside),
        "expected_slots": sum(len(v) for v in grid.expected.values()),
        "present_slots": sum(len(v) for v in grid.values.values()),
        "missing_slots": sum(len(grid.missing(k)) for k in grid.expected),
        "outputs": {}, "per_key": [], "problems": problems,
    }
    gold_by_key: dict[str, dict[Any, float]] = {}
    gaps_by_key: Counter[Any] = Counter()
    for r in results:
        plan = plans[r.entity]
        entry: dict[str, Any] = {"generation": r.status, "rows": r.output_rows.get("gold", 0)}
        rec["outputs"][r.entity] = entry
        path = r.outputs.get("gold")
        if path is None or not path.is_file():
            entry["problem"] = f"no output ({r.status})"
            problems.append(f"{r.entity}: no output ({r.status})")
            continue
        rows = pq.read_table(path).to_pylist()
        key = m["key"]
        if plan["kind"] in ("daily_measure", "daily_charge"):
            complete = sum(1 for x in rows if x[COMPLETE])
            entry.update(days=len(rows), days_complete=complete, days_incomplete=len(rows) - complete,
                         intervals_expected=sum(x[EXPECTED] for x in rows),
                         intervals_present=sum(x[PRESENT] for x in rows))
            if entry["intervals_expected"] != rec["expected_slots"] or entry["intervals_present"] != rec["present_slots"]:
                problems.append(f"{r.entity}: expected/present {entry['intervals_expected']}/{entry['intervals_present']} "
                                f"!= grid {rec['expected_slots']}/{rec['present_slots']}")
        if plan["kind"] == "daily_measure":
            value = plan["columns"]["value"]
            totals: dict[Any, float] = {}
            for x in rows:
                totals[x[key]] = totals.get(x[key], 0.0) + (x[value] or 0.0)
            gold_by_key[r.entity] = totals
            entry["total"] = sum(totals.values())
            if not close(entry["total"], rec["silver_total_on_grid"]):
                problems.append(f"{r.entity}: gold total {entry['total']!r} != silver total on grid "
                                f"{rec['silver_total_on_grid']!r}")
        elif plan["kind"] == "daily_charge":
            c = plan["columns"]
            for role in ("energy", "fixed", "total"):
                if c.get(role) in (rows[0] if rows else {}):
                    entry[role] = sum(x[c[role]] or 0.0 for x in rows)
            entry["intervals_priced"] = sum(x[PRICED] for x in rows)
            by_label: Counter[str] = Counter()
            for x in rows:
                for label, amount in zip(x[c["labels"]] or [], x[c["label_amounts"]] or [], strict=False):
                    by_label[label] += amount or 0.0
            entry["by_label"] = dict(sorted(by_label.items()))
        elif plan["kind"] == "gap_report":
            entry["by_reason"] = dict(sorted(Counter(x[REASON_COLUMN] for x in rows).items()))
            gaps_by_key.update(x[key] for x in rows)
            if len(rows) != rec["missing_slots"]:
                problems.append(f"{r.entity}: {len(rows)} gap rows != grid missing slots {rec['missing_slots']}")
    measure_outputs = list(gold_by_key)
    for k in sorted(set(grid.expected) | set(on_grid)):
        expected, present = len(grid.expected.get(k, [])), len(grid.values.get(k, {}))
        row = {"key": k, "silver_total": on_grid.get(k, 0.0), "expected": expected, "present": present,
               "missing": expected - present}
        for name in measure_outputs:
            row[f"{name}_total"] = gold_by_key[name].get(k, 0.0)
            if not close(row[f"{name}_total"], row["silver_total"]):
                problems.append(f"{name}: key {k} gold {row[f'{name}_total']!r} != silver {row['silver_total']!r}")
        if any(p["kind"] == "gap_report" for p in plans.values()) and gaps_by_key.get(k, 0) != row["missing"]:
            problems.append(f"key {k}: expected {expected} != present {present} + gap rows {gaps_by_key.get(k, 0)}")
        rec["per_key"].append(row)
    rec["status"] = "ok" if not problems else "mismatch"
    return rec


def run_gold(
    settings: Settings, run_id: str, llm_factory: Callable[[], GuardedLLM], ops: Any,
    on_step: Callable[[dict[str, Any]], None] | None = None,
    on_output: Callable[[EntityResult], None] | None = None,
) -> GoldResult:
    """Gold for every output of the pack's gold section. Raises on a missing approval, Bronze or Silver."""
    spec = load_approved_spec(settings, run_id)
    require_green_bronze(settings, run_id, spec)
    pack = load_rule_pack(settings.project_root / "rulepacks" / spec["rule_pack"])
    plans = build_gold_plans(pack)
    entities = sorted({p["inputs"][n]["entity"] for p in plans.values() for n in p["inputs"]})
    require_green_silver(settings, run_id, entities)
    profile = load_profile(settings, run_id)
    tables = gold_inputs(settings, run_id, spec, pack, profile)
    ctx = SilverContext(settings, run_id, profile, llm_factory, ops, Registry(settings.storage_root), on_step,
                        agent=AGENT)
    results: list[EntityResult] = []
    for name, plan in plans.items():
        result = run_entity(ctx, plan, {n: tables[n] for n in plan["inputs"]}, {}, GOLD_STAGE)
        results.append(result)
        if on_output:
            on_output(result)
    reconciliation = reconcile_gold(plans, results, tables, run_id)
    path = layer_dir(settings, "gold", run_id) / "reconciliation.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(reconciliation, indent=2, default=str), encoding="utf-8")
    ops.log_agent_action(settings.ops_db_dsn, run_id, AGENT, "reconciliation",
                         {k: reconciliation[k] for k in ("status", "silver_total", "expected_slots", "present_slots",
                                                         "missing_slots")}, reconciliation["status"])
    if reconciliation["problems"] and all(r.status in OK_STATUSES for r in results):
        raise GoldReconciliationError("Gold reconciliation broken: " + "; ".join(reconciliation["problems"][:5]))
    return GoldResult(run_id, results, reconciliation, path)
