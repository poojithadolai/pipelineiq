"""Bronze orchestration for one run: approved spec -> per-table loop -> deterministic reconciliation."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from pipelineiq.agents.planner_agent import spec_path
from pipelineiq.agents.profiler_agent import load_profile
from pipelineiq.codegen.bronze_loop import OK_STATUSES, BronzeContext, TableResult, run_table
from pipelineiq.codegen.landed import landed_facts
from pipelineiq.codegen.lineage import load_lineage
from pipelineiq.codegen.registry import Registry
from pipelineiq.guarded_llm import GuardedLLM
from pipelineiq.landing import landed_files
from pipelineiq.profile_inventory import Inventory
from pipelineiq.settings import Settings
from pipelineiq.spec import content_hash


class SpecNotApproved(RuntimeError):
    """The run has no approved pipeline spec (a draft alone is not enough; never an older run's spec)."""


class ReconciliationError(RuntimeError):
    """Bronze does not account for every landed record."""


def load_approved_spec(settings: Settings, run_id: str) -> dict[str, Any]:
    approved, draft = spec_path(settings, run_id, approved=True), spec_path(settings, run_id)
    if not approved.is_file():
        hint = ("only the draft spec exists; review it with show_spec.py, decide with approvals.py and run "
                f"`approvals.py finalize {run_id}`") if draft.is_file() else "run scripts/pipeline/run_planner.py first"
        raise SpecNotApproved(f"run {run_id} has no approved spec ({approved.name}); {hint}")
    doc = json.loads(approved.read_text(encoding="utf-8"))
    recorded = (doc.get("approval") or {}).get("content_hash")
    body = {k: v for k, v in doc.items() if k != "approval"}
    if recorded != content_hash(body):
        raise SpecNotApproved(f"{approved} was changed after approval (content hash mismatch); finalize it again")
    return doc


@dataclass
class BronzeResult:
    run_id: str
    tables: list[TableResult]
    reconciliation: dict[str, Any]
    reconciliation_path: Path

    @property
    def ok(self) -> bool:
        return all(t.status in OK_STATUSES for t in self.tables) and self.reconciliation["status"] == "ok"

    @property
    def tokens(self) -> int:
        return sum(t.tokens for t in self.tables)

    @property
    def llm_calls(self) -> int:
        return sum(t.llm_calls for t in self.tables)


def reconcile(settings: Settings, run_id: str, profile: Mapping[str, Any], results: list[TableResult]) -> dict[str, Any]:
    """Deterministic check: Bronze rows and record refs equal the landed ones, per table and in total."""
    files = landed_files(settings, run_id)
    tables, total_bronze, total_landed = [], 0, 0
    for r in results:
        facts = landed_facts(files[r.source_file], r.table)
        profile_rows = profile_row_count(profile, r.source_file, r.table)
        entry: dict[str, Any] = {"table_id": r.table_id, "source_file": r.source_file, "table": r.table,
                                 "landed_rows": facts["row_count"], "profile_rows": profile_rows,
                                 "generation": r.status}
        total_landed += facts["row_count"]
        if r.bronze_path is None or not r.bronze_path.is_file():
            entry.update(bronze_rows=None, ok=False, problem="no Bronze output (generation failed)")
        else:
            refs = pq.read_table(r.bronze_path, columns=["record_ref"]).column("record_ref").to_pylist()
            landed_refs = facts["record_refs"]
            missing, extra = set(landed_refs) - set(refs), set(refs) - set(landed_refs)
            problems = []
            if len(refs) != facts["row_count"]:
                problems.append(f"Bronze has {len(refs)} rows, landed {facts['row_count']}")
            if profile_rows != facts["row_count"]:
                problems.append(f"profile counted {profile_rows} rows, landed {facts['row_count']}")
            if len(set(refs)) != len(refs):
                problems.append("duplicate record_ref values")
            if missing or extra:
                problems.append(f"{len(missing)} landed records missing, {len(extra)} unknown records in Bronze")
            total_bronze += len(refs)
            entry.update(bronze_rows=len(refs), missing_in_bronze=len(missing), extra_in_bronze=len(extra),
                         ok=not problems, problem="; ".join(problems))
        tables.append(entry)
    ok = all(t["ok"] for t in tables) and total_bronze == total_landed
    return {"run_id": run_id, "status": "ok" if ok else "mismatch", "tables": tables,
            "total_bronze_rows": total_bronze, "total_landed_rows": total_landed}


def profile_row_count(profile: Mapping[str, Any], source_file: str, table: str) -> int:
    f = next(f for f in profile["files"] if f["file_name"] == source_file)
    return int(f["tables"][table]["row_count"])


def run_bronze(
    settings: Settings, run_id: str, llm_factory: Callable[[], GuardedLLM], ops: Any,
    on_step: Callable[[dict[str, Any]], None] | None = None,
    on_table: Callable[[TableResult], None] | None = None,
) -> BronzeResult:
    """Build Bronze for every table of the approved spec, then reconcile. Never raises for a failed table."""
    spec = load_approved_spec(settings, run_id)
    profile = load_profile(settings, run_id)
    inventory = Inventory(profile)
    ctx = BronzeContext(settings, run_id, profile, llm_factory, ops, Registry(settings.storage_root), on_step,
                        lineage=load_lineage(settings, run_id))
    results: list[TableResult] = []
    for source in spec["sources"]:
        entry = inventory.table_by_id.get(source["table_id"])
        if entry is None or (entry.source_file, entry.table) != (source["source_file"], source["table"]):
            raise SpecNotApproved(f"spec table {source['table_id']} does not match the profile of run {run_id}")
        result = run_table(ctx, source["table_id"], source["source_file"], source["table"])
        results.append(result)
        if on_table:
            on_table(result)
    reconciliation = reconcile(settings, run_id, profile, results)
    path = ctx.bronze_dir / "reconciliation.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(reconciliation, indent=2), encoding="utf-8")
    ops.log_agent_action(settings.ops_db_dsn, run_id, "bronze_loop", "reconciliation",
                         {k: reconciliation[k] for k in ("status", "total_bronze_rows", "total_landed_rows")},
                         reconciliation["status"])
    return BronzeResult(run_id, results, reconciliation, path)


def require_reconciled(result: BronzeResult) -> None:
    """Fail loudly: raise unless every table passed and Bronze balances against the landed files."""
    problems = [f"{t['table_id']}: {t['problem']}" for t in result.reconciliation["tables"] if not t["ok"]]
    if result.reconciliation["status"] != "ok" or problems:
        raise ReconciliationError("Bronze reconciliation failed: " + ("; ".join(problems) or "totals differ"))
