"""Build Bronze for a run from its APPROVED spec: generate, test, heal, then run without an LLM.

Usage: source scripts/env.sh && python scripts/pipeline/run_bronze.py [run_id]
Without a run_id the latest LANDED run is used (never an older one). The LLM (Vault) is only contacted when a table has
no approved generated loader in the registry; a second run on the same run makes zero LLM calls.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from pipelineiq import ops_store  # noqa: E402
from pipelineiq.agents.profiler_agent import load_profile  # noqa: E402
from pipelineiq.codegen.bronze import ReconciliationError, SpecNotApproved, require_reconciled, run_bronze  # noqa: E402
from pipelineiq.codegen.bronze_loop import TableResult  # noqa: E402
from pipelineiq.guarded_llm import GuardedLLM  # noqa: E402
from pipelineiq.landing import landed_files  # noqa: E402
from pipelineiq.llm import LLMClient  # noqa: E402
from pipelineiq.masking import MaskingGate  # noqa: E402
from pipelineiq.runs import latest_landed_run  # noqa: E402
from pipelineiq.settings import load_settings  # noqa: E402


def progress(info: dict) -> None:
    what = info.get("tool") or info["kind"]
    print(f"      step {info['step']:>2} {what:<14} {info['outcome']:<8} tokens={info['total_tokens']}", flush=True)


def table_line(r: TableResult) -> None:
    print(f"  {r.table_id} {r.source_file[:44]:<44} {r.table:<12} {r.status:<7} heals={r.attempts} rows={r.rows} "
          f"tokens={r.tokens}", flush=True)


def main(argv: list[str]) -> int:
    settings = load_settings()
    run_id = argv[1] if len(argv) > 1 else latest_landed_run(settings)
    if run_id is None:
        print("FAIL: no landed run found; run scripts/pipeline/run_landing_and_profile.py first")
        return 1
    print(f"bronze for run {run_id}")

    def make_llm() -> GuardedLLM:
        profile = load_profile(settings, run_id)
        gate = MaskingGate.from_rule_pack(settings.project_root / "rulepacks" / profile["rule_pack"],
                                          landed_files(settings, run_id))
        return GuardedLLM(LLMClient(), gate, run_id, settings.ops_db_dsn, ops_store)

    try:
        result = run_bronze(settings, run_id, make_llm, ops_store, on_step=progress, on_table=table_line)
    except (SpecNotApproved, FileNotFoundError) as exc:
        print(f"FAIL: {exc}")
        return 1
    print(f"\n{'T##':<4} {'source file':<44} {'table':<12} {'status':<7} heals rows tokens")
    for r in result.tables:
        print(f"{r.table_id:<4} {r.source_file[:44]:<44} {r.table:<12} {r.status:<7} {r.attempts:<5} {r.rows:<4} {r.tokens}")
        if r.status == "failed":
            print(f"     approval request #{r.approval_id}: {r.diagnosis.splitlines()[0][:100] if r.diagnosis else ''}")
    rec = result.reconciliation
    print(f"\nLLM calls: {result.llm_calls}  tokens: {result.tokens}")
    print(f"reconciliation: {rec['status']}  bronze rows {rec['total_bronze_rows']} / landed rows {rec['total_landed_rows']}"
          f"  ({result.reconciliation_path})")
    try:
        require_reconciled(result)
    except ReconciliationError as exc:
        print(f"FAIL: {exc}")
        print("Next: python scripts/pipeline/approvals.py list --status pending")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
