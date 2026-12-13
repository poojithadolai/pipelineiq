"""Silver orchestration for one run: approved spec + green Bronze -> per-entity loop -> deterministic reconciliation."""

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
from pipelineiq.codegen.bronze import SpecNotApproved, load_approved_spec
from pipelineiq.codegen.bronze_loop import OK_STATUSES
from pipelineiq.codegen.lineage import load_lineage
from pipelineiq.codegen.registry import Registry
from pipelineiq.codegen.silver_gates import ConservationError, conservation_problems
from pipelineiq.codegen.silver_loop import EntityResult, SilverContext, run_entity
from pipelineiq.codegen.silver_plan import PlanError, build_silver_plans
from pipelineiq.codegen.silver_prepare import prepare_inputs
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.rulepack import load_rule_pack
from pipelineiq.settings import Settings

__all__ = ["BronzeNotReconciled", "ConservationError", "PlanError", "SilverResult", "SpecNotApproved", "reconcile_silver",
           "require_green_bronze", "run_silver"]


class BronzeNotReconciled(RuntimeError):
    """The run has no green Bronze reconciliation (never an older run's)."""


@dataclass
class SilverResult:
    run_id: str
    entities: list[EntityResult]
    reconciliation: dict[str, Any]
    reconciliation_path: Path

    @property
    def ok(self) -> bool:
        return all(e.status in OK_STATUSES for e in self.entities) and self.reconciliation["status"] == "ok"

    @property
    def tokens(self) -> int:
        return sum(e.tokens for e in self.entities)

    @property
    def llm_calls(self) -> int:
        return sum(e.llm_calls for e in self.entities)


class _LazyGate:
    """The masking gate loads a language model: build it only when some column really needs masking."""

    def __init__(self, factory: Callable[[], Any]) -> None:
        self._factory, self._gate = factory, None

    def _get(self) -> Any:
        if self._gate is None:
            self._gate = self._factory()
        return self._gate

    def mask_value(self, value: str | None, column: str | None = None) -> Any:
        return self._get().mask_value(value, column)

    def is_sensitive(self, column: str) -> bool:
        return self._get().is_sensitive(column)


def bronze_dir(settings: Settings, run_id: str) -> Path:
    return settings.storage_root / "bronze" / f"run_id={run_id}"


def require_green_bronze(settings: Settings, run_id: str, spec: dict[str, Any]) -> dict[str, Any]:
    """The run's own Bronze reconciliation must be ok for every spec table, and the files must still match it."""
    folder = bronze_dir(settings, run_id)
    path = folder / "reconciliation.json"
    if not path.is_file():
        raise BronzeNotReconciled(f"run {run_id} has no Bronze reconciliation ({path}); run scripts/pipeline/run_bronze.py first")
    rec = json.loads(path.read_text(encoding="utf-8"))
    by_id = {t["table_id"]: t for t in rec["tables"]}
    problems = []
    if rec["status"] != "ok":
        problems.append(f"status is {rec['status']!r}")
    for source in spec["sources"]:
        entry = by_id.get(source["table_id"])
        parquet = folder / f"{source['table_id']}.parquet"
        if entry is None or not entry["ok"]:
            problems.append(f"{source['table_id']} is not reconciled")
        elif not parquet.is_file() or pq.read_metadata(parquet).num_rows != entry["bronze_rows"]:
            problems.append(f"{source['table_id']}.parquet no longer matches the reconciliation")
    if problems:
        raise BronzeNotReconciled(f"Bronze of run {run_id} is not green: {'; '.join(problems)}; run run_bronze.py again")
    return rec


def reconcile_silver(settings: Settings, run_id: str, spec: dict[str, Any], plans: dict[str, dict[str, Any]],
                     results: list[EntityResult]) -> dict[str, Any]:
    """Bronze = silver + quarantine, per source table, per entity and in total; counts per reason code and flag.

    Reads the written files, not the loop's memory. ``problems`` lists every conservation break.
    """
    folder = bronze_dir(settings, run_id)
    entities: list[dict[str, Any]] = []
    reasons: Counter[str] = Counter()
    flags: Counter[str] = Counter()
    total_in = total_silver = total_quarantine = 0
    all_problems: list[str] = []
    for r in results:
        plan = plans[r.entity]
        entry: dict[str, Any] = {"entity": r.entity, "generation": r.status, "tables": [], "ok": False, "problem": "",
                                 "reason_codes": {}, "flags": {}}
        entities.append(entry)
        if r.silver_path is None or r.quarantine_path is None or not (r.silver_path.is_file() and r.quarantine_path.is_file()):
            entry["problem"] = f"no output ({r.status})"
            continue
        bronze = {s["table_id"]: pq.read_table(folder / f"{s['table_id']}.parquet", columns=["record_ref"])
                  for s in plan["sources"]}
        silver, quarantine = pq.read_table(r.silver_path), pq.read_table(r.quarantine_path)
        problems = conservation_problems(bronze, silver.select(["record_ref"]), quarantine.select(["record_ref"]))
        s_by, q_by = Counter(silver.column("source_table").to_pylist()), Counter(quarantine.column("source_table").to_pylist())
        for source in plan["sources"]:
            tid = source["table_id"]
            n_in = bronze[tid].num_rows
            row = {"table_id": tid, "source_file": source["source_file"], "table": source["table"], "bronze_rows": n_in,
                   "silver_rows": s_by.get(tid, 0), "quarantine_rows": q_by.get(tid, 0)}
            row["ok"] = row["silver_rows"] + row["quarantine_rows"] == n_in
            if not row["ok"]:
                problems.append(f"{tid}: bronze {n_in} != silver {row['silver_rows']} + quarantine {row['quarantine_rows']}")
            entry["tables"].append(row)
            total_in += n_in
        entry["reason_codes"] = dict(sorted(Counter(quarantine.column("reason_code").to_pylist()).items()))
        entry["flags"] = dict(sorted(Counter(f for fl in silver.column("flags").to_pylist() for f in fl or []).items()))
        entry.update(silver_rows=silver.num_rows, quarantine_rows=quarantine.num_rows,
                     bronze_rows=sum(t["bronze_rows"] for t in entry["tables"]), ok=not problems,
                     problem="; ".join(problems))
        reasons.update(entry["reason_codes"])
        flags.update(entry["flags"])
        total_silver += silver.num_rows
        total_quarantine += quarantine.num_rows
        all_problems += [f"{r.entity}: {p}" for p in problems]
    used = {s["table_id"] for p in plans.values() for s in p["sources"]}
    unused = [s["table_id"] for s in spec["sources"] if s["table_id"] not in used]
    ok = all(e["ok"] for e in entities) and total_in == total_silver + total_quarantine and not all_problems
    return {"run_id": run_id, "status": "ok" if ok else "mismatch", "entities": entities,
            "total_bronze_rows": total_in, "total_silver_rows": total_silver, "total_quarantine_rows": total_quarantine,
            "reason_codes": dict(sorted(reasons.items())), "flags": dict(sorted(flags.items())),
            "unused_tables": unused, "problems": all_problems}


def _read_bronze(settings: Settings, run_id: str, plan: dict[str, Any]) -> dict[str, pa.Table]:
    folder = bronze_dir(settings, run_id)
    return {s["table_id"]: pq.read_table(folder / f"{s['table_id']}.parquet") for s in plan["sources"]}


def run_silver(
    settings: Settings, run_id: str, llm_factory: Callable[[], GuardedLLM], gate_factory: Callable[[], Any], ops: Any,
    on_step: Callable[[dict[str, Any]], None] | None = None,
    on_entity: Callable[[EntityResult], None] | None = None,
) -> SilverResult:
    """Silver for every entity of the approved spec. Raises on a missing approval or Bronze, and on broken conservation."""
    spec = load_approved_spec(settings, run_id)
    require_green_bronze(settings, run_id, spec)
    profile = load_profile(settings, run_id)
    pack = load_rule_pack(settings.project_root / "rulepacks" / spec["rule_pack"])
    plans = build_silver_plans(spec, pack, profile)
    ctx = SilverContext(settings, run_id, profile, llm_factory, ops, Registry(settings.storage_root), on_step,
                        lineage=load_lineage(settings, run_id))
    gate = _LazyGate(gate_factory)
    produced: dict[str, pa.Table] = {}
    results: list[EntityResult] = []
    for entity, plan in plans.items():
        missing = [r for r in plan["refs"] if r not in produced]
        if missing:
            result = EntityResult(entity, "skipped", diagnosis=f"depends on {missing}, which did not complete")
            for path in (ctx.silver_dir / f"{entity}.parquet", ctx.quarantine_dir / f"{entity}.parquet"):
                path.unlink(missing_ok=True)
        else:
            inputs = prepare_inputs(plan, _read_bronze(settings, run_id, plan), gate)
            result = run_entity(ctx, plan, inputs, {r: produced[r] for r in plan["refs"]})
            if result.silver_path is not None:
                produced[entity] = pq.read_table(result.silver_path)
        results.append(result)
        if on_entity:
            on_entity(result)
    reconciliation = reconcile_silver(settings, run_id, spec, plans, results)
    path = ctx.silver_dir / "reconciliation.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(reconciliation, indent=2), encoding="utf-8")
    ops.log_agent_action(settings.ops_db_dsn, run_id, "silver_loop", "reconciliation",
                         {k: reconciliation[k] for k in ("status", "total_bronze_rows", "total_silver_rows",
                                                         "total_quarantine_rows")}, reconciliation["status"])
    if reconciliation["problems"]:
        raise ConservationError("Silver conservation broken: " + "; ".join(reconciliation["problems"][:5]))
    return SilverResult(run_id, results, reconciliation, path)
